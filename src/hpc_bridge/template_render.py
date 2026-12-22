"""A facility's user endpoint template, rendered as its endpoint renders it ([[template_render]]).

The facility's endpoint renders its user endpoint template with Jinja for each config it is sent, then reads the YAML
(globus-compute-endpoint 4.18, endpoint/config/utils.py: `render_config_user_template`, `load_config_yaml`).
hpc-bridge renders it the same way to read the figures the terms stand on. The template is the facility's, so it is
untrusted:

- a sandboxed environment with no loader: an include, extends or import is refused, never read from disk;
- `_GC.user_runtime` (and the bare `user_runtime`) is the submitting CLIENT's Python, SDK and platform, sent with each
  batch: where hpc-bridge itself submits, the template is rendered with exactly what its SDK sends (`client_runtime`),
  `_GC.user_runtime` bound under a name no template can write or bind (`GC_RUNTIME`) and the bare name as the
  facility's endpoint version passes it (`bare_runtime`); rendered with no client runtime (`runtime=None`), both are
  names of the kind below;
- the other names the endpoint fills in itself (`_GC.env`, `parent_config`, `mapped_identity`) may only be printed as
  they are (`{{ _GC.env.HOME }}`), which renders a marker the figure reads call unread; any other use of them is
  refused, naming it (`_marked`, in the render). hpc-bridge ASSUMES such a printed value is a one-line plain scalar
  there: a facility environment value or identity field that carries YAML structure (a newline, a `,` in a flow
  mapping, a quote) could change what the endpoint renders, and is not seen here. The same holds for a printed
  `user_runtime` rendered with no client runtime: the submitting client's fills it, and a slice such as `[1:-1]` takes
  off its JSON quotes;
- a name the facility's endpoint version does not pass (`_GC` before 4.14, `_GC.env` before 4.16: `release`) renders
  otherwise there, and is refused here naming the version; one the template binds itself (a set, a for, a macro
  of that name) is refused, as the `_GC.user_runtime` rewrite would not see it;
- each render runs in a child Python process (this file, run with `python -I`), killed past `RENDER_TIMEOUT_S` or
  about `RENDER_MEMORY_MB` (read every `_POLL_S`, so a fast allocation can pass it before it is seen), and ending
  itself past its CPU limit where its server died (POSIX); its answer is kept per template, config and runtime.

The child imports only the standard library, jinja2 and yaml: never hpc_bridge.
"""
from __future__ import annotations

import dataclasses
import functools
import json
import math
import re
import shlex
import subprocess
import sys
import time
from typing import Any

import jinja2
import yaml
from jinja2 import meta, nodes
from jinja2.sandbox import SandboxedEnvironment
from jinja2.visitor import NodeTransformer

MARKER = "only-the-endpoint-knows-"   # how a value only the facility's endpoint knows renders here, so it can be told
# what globus-compute-endpoint passes the template itself (its RESERVED_USER_CONFIG_TEMPLATE_VARIABLES)
ENDPOINT_NAMES = ("user_runtime", "parent_config", "mapped_identity", "_GC")
RUNTIME = "user_runtime"       # the submitting client's: known where hpc-bridge submits (`client_runtime`)
# what `_GC.user_runtime` is rewritten to read: a context key with a dot, which no template can write or bind, so a
# template's own `user_runtime` (a set, a for, a macro parameter) never stands for it — as on the endpoint
GC_RUNTIME = "_GC.user_runtime"
# what the facility's endpoint passes, by its globus-compute-endpoint version (`release`)
GC_SINCE = (4, 14)             # `_GC`, and the bare names wrapped: its CHANGELOG, v4.14.0
GC_ENV_SINCE = (4, 16)         # `_GC.env`: read from the 4.15 and 4.16 wheels
# how the facility's endpoint passes the bare `user_runtime` (`bare_runtime`)
BARE_DICT = "dict"             # before 4.14: the runtime itself, a mapping; no `_GC`
BARE_WRAPPED = "deprecated"    # from 4.14: a DeprecatedTemplateVar over it (`_DeprecatedTemplateVar`)
RENDER_TIMEOUT_S = 10.0        # a facility template renders in milliseconds: one that takes longer is refused
RENDER_MEMORY_MB = 256         # about: the child's resident memory, read by this process (psutil) every _POLL_S
CONFIG_MAX_CHARS = 1_000_000   # the rendered config (as JSON) a template may give: a real one is a few KB
WORDS_MAX = 200                # facility text quoted in a refusal
RETRY_S = 60.0                 # a render a bound stopped is tried again after this long (a slow moment passes)
_POLL_S = 0.02
_PRIVATE: list[str] = []       # this machine's name and Python build (client_runtime): never quoted
_stopped: dict[str, tuple[float, str]] = {}   # request -> (when a bound stopped it, why)


class TemplateUnread(ValueError):
    """Why the facility's template cannot be read for a config: the words a refusal quotes. `name` and `line`: where
    it uses a name its endpoint fills in itself (`RUNTIME`: the client's runtime) other than to print it. `missing`:
    the config key it needs and the config does not send (its endpoint refuses such a config too)."""

    def __init__(self, why: str, *, name: str | None = None, line: int | None = None,
                 missing: str | None = None) -> None:
        super().__init__(why)
        self.name = name
        self.line = line
        self.missing = missing


class _NoAnswer(Exception):
    """The child gave no answer of its own: `keep`, a bound stopped it (kept RETRY_S); else it never ran or died."""

    def __init__(self, why: str, *, keep: bool) -> None:
        super().__init__(why)
        self.keep = keep


def _private_words(runtime: Any) -> list[str]:
    """What of a client runtime names this machine: its host name, Python build, compiler and platform — never quoted.
    Longest first, so a build string goes before the compiler inside it."""
    def get(*path: str) -> Any:
        node = runtime
        for p in path:
            node = node.get(p) if isinstance(node, dict) else None
        return node

    words = [get("platform", "node"), get("python_version"), get("python", "version_description"),
             get("python", "compiler"), get("platform", "platform")]
    return sorted({" ".join(w.split()) for w in words if isinstance(w, str) and len(w.strip()) >= 3}, key=len,
                  reverse=True)


def _scrub(text: str) -> str:
    for word in _PRIVATE:
        text = text.replace(word, "(this machine)")
    return text


def said(text: object) -> str:
    """Facility text quoted in a refusal: on one line, this machine's name and build scrubbed out first, then at most
    WORDS_MAX characters (the child scrubs too, before it cuts: it knows the words from the runtime it renders with)."""
    one = _scrub(" ".join(str(text).split()))
    return one if len(one) <= WORDS_MAX else one[:WORDS_MAX - 1] + "…"


@functools.cache
def client_runtime() -> dict[str, Any]:
    """What hpc-bridge's Globus Compute SDK sends as `user_runtime` with each batch it submits (`Client.create_batch`:
    `asdict(create_user_runtime())`), as the endpoint receives it (JSON: tuples arrive as lists). Computed once per
    process: the SDK computes it per batch, and of what it holds only the host name (`platform.node()`) can change
    while a process runs. Its host name, Python build, compiler and platform are never quoted (`said`)."""
    from globus_compute_sdk.sdk.batch import create_user_runtime

    rt: dict[str, Any] = json.loads(json.dumps(dataclasses.asdict(create_user_runtime())))
    _PRIVATE[:] = sorted({*_PRIVATE, *_private_words(rt)}, key=len, reverse=True)
    return rt


def release(endpoint_version: object) -> tuple[int, int] | None:
    """A facility endpoint's globus-compute-endpoint version (its metadata's `endpoint_version`) as (major, minor), or
    None where it is not known."""
    m = re.match(r"\s*v?(\d+)\.(\d+)", str(endpoint_version or ""))
    return (int(m.group(1)), int(m.group(2))) if m is not None else None


def bare_runtime(version: tuple[int, int] | None) -> str | None:
    """How a facility's endpoint of `version` (`release`) passes the bare `user_runtime` (globus-compute-endpoint
    endpoint/config/utils.py, `render_config_user_template`): BARE_DICT before 4.14 (the runtime itself; there is no
    `_GC`), BARE_WRAPPED from 4.14 (a DeprecatedTemplateVar; `_GC.user_runtime` is the mapping). None where the
    version is not known: the bare name may then only be printed (`_marked`)."""
    if version is None:
        return None
    return BARE_DICT if version < GC_SINCE else BARE_WRAPPED


def _shell_escape(value: Any) -> Any:
    """The endpoint's own `shell_escape` filter: a JSON-quoted string, shell-quoted inside its quotes."""
    if not isinstance(value, str):
        return value
    loaded = json.loads(value)
    return json.dumps(shlex.quote(loaded)) if isinstance(loaded, str) else value


def _environment(undefined: type[jinja2.Undefined]) -> SandboxedEnvironment:
    env = SandboxedEnvironment(undefined=undefined)
    env.filters["shell_escape"] = _shell_escape
    return env


_STRICT = _environment(jinja2.StrictUndefined)        # the endpoint's own: a name it needs and is not sent fails
_LENIENT = _environment(jinja2.ChainableUndefined)    # a name not sent renders as nothing


@functools.lru_cache(maxsize=32)
def names(text: str) -> frozenset[str]:
    """Every name the template looks up from its config (`jinja2.meta.find_undeclared_variables`): which of a config's
    keys it uses. It only collects them: what the template does with a name its endpoint fills in itself is checked in
    the render (`_marked`). Raises TemplateUnread where it does not parse (its endpoint could not render it either) or
    pulls in another file."""
    try:
        ast = _STRICT.parse(text)
        found = frozenset(meta.find_undeclared_variables(ast))
    except jinja2.TemplateSyntaxError as e:
        raise TemplateUnread(f"it does not parse as Jinja (line {e.lineno}: {said(e.message)})") from None
    except RecursionError:
        raise TemplateUnread("it nests too deeply to parse") from None
    except ValueError as e:   # a literal Python will not read (an integer of more than 4300 digits): its words only
        raise TemplateUnread(f"it holds a literal Python will not read ({said(str(e).split(';')[0])})") from None
    if next(ast.find_all((nodes.Extends, nodes.Include, nodes.Import, nodes.FromImport)), None) is not None:
        raise TemplateUnread("it includes, extends or imports another template file, which the facility does not "
                             "publish and hpc-bridge does not read")
    return found


def renders(text: str, key: str) -> bool:
    """Whether the template uses the config's `key` at all: a key it never looks up would be dropped on the way, and
    the record would not be the config that ran. Raises TemplateUnread."""
    return key in names(text)


def render(text: str, wire: dict[str, Any], *, strict: bool = True, runtime: dict[str, Any] | None = None,
           endpoint_version: object = None) -> dict[str, Any]:
    """The user endpoint config the facility's endpoint renders from its template for `wire`, rendered as it renders
    it (`_render_here`, in a child process: bounded, kept). `strict`, the endpoint's StrictUndefined: a name the
    template needs and the config does not send fails, as it fails there. `strict=False`: such a name renders as
    nothing — what the template gives a config that does not send it, for a choice or a notice's words, never a
    figure. `runtime`: the client runtime the config is submitted with (`client_runtime`, where hpc-bridge submits);
    None, it is a name only the endpoint knows. `endpoint_version`: the facility endpoint's, which decides what it
    passes (`_GC` from 4.14, `_GC.env` from 4.16) and how the bare `user_runtime` (`bare_runtime`). Raises
    TemplateUnread."""
    names(text)
    if taken := sorted(set(wire) & set(ENDPOINT_NAMES)):
        raise TemplateUnread(f"`{taken[0]}` is a name globus-compute-endpoint keeps for itself; no config sends it")
    try:
        request = json.dumps({"text": text, "wire": wire, "strict": strict, "runtime": runtime,
                              "version": release(endpoint_version)}, sort_keys=True)
    except (TypeError, ValueError):
        raise TemplateUnread("the config holds a value that is not JSON data") from None
    kept = _stopped.get(request)
    if kept is not None and time.monotonic() - kept[0] < RETRY_S:
        raise TemplateUnread(kept[1])
    try:
        answer = json.loads(_rendered(request))
    except _NoAnswer as e:
        if e.keep:
            if len(_stopped) > 64:
                _stopped.clear()
            _stopped[request] = (time.monotonic(), str(e))
        raise TemplateUnread(str(e)) from None
    _stopped.pop(request, None)
    if "unread" in answer:   # scrubbed in the child before it cut anything, and again here
        raise TemplateUnread(_scrub(answer["unread"]), name=answer.get("name"), line=answer.get("line"),
                             missing=answer.get("missing"))
    config: dict[str, Any] = answer["config"]
    return config


@functools.lru_cache(maxsize=64)
def _rendered(request: str) -> str:
    """The child's own answer to one render request (JSON), kept: the same template, config and runtime render once.
    No answer of its own (_NoAnswer: a bound, a process that never started or died) is never kept here."""
    return _child(request)


def _resident(pid: int) -> int:
    """The child's resident memory with its own children's (on Windows a venv's python.exe is a launcher whose child
    runs the render); 0 once it is gone. Its children are found through the whole process table, which psutil can fail
    to read on macOS while processes come and go fast (RuntimeError, "sysctl() buffer allocation retry limit
    exceeded": a loaded machine, 2026-12-08): that look counts the child alone, and the next one reads them again."""
    import psutil

    try:
        proc = psutil.Process(pid)
        rss = int(proc.memory_info().rss)
    except psutil.Error:
        return 0
    try:
        return rss + int(sum(c.memory_info().rss for c in proc.children(recursive=True)))
    except (psutil.Error, RuntimeError):
        return rss


def _kill(proc: subprocess.Popen[bytes]) -> None:
    import psutil

    try:
        for c in psutil.Process(proc.pid).children(recursive=True):
            c.kill()
    except (psutil.Error, RuntimeError):   # (the process table unread: `_resident`) the child itself is killed below
        pass
    proc.kill()
    proc.communicate()


def _child(request: str) -> str:
    """One render in a child Python process (`python -I` on this file), bounded: killed once it has run
    RENDER_TIMEOUT_S, or its resident memory with its children's passes about RENDER_MEMORY_MB (read with psutil every
    _POLL_S, the same on Linux, macOS and Windows); on POSIX it also ends itself past a CPU limit just above the
    timeout, should this process die first. Its own JSON answer; raises _NoAnswer where there is none."""
    cpu_s = math.ceil(RENDER_TIMEOUT_S) + 1
    try:
        proc = subprocess.Popen([sys.executable, "-I", __file__, str(cpu_s)], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    except OSError as e:
        raise _NoAnswer(f"no process could be started to render it ({type(e).__name__})", keep=False) from None
    started, data = time.monotonic(), request.encode("utf-8")
    while True:
        try:
            out, _ = proc.communicate(data, timeout=_POLL_S)
            break
        except subprocess.TimeoutExpired:
            data = b""   # sent once; a retry only reads on
        why = (f"rendering it took more than {RENDER_TIMEOUT_S:g} s" if time.monotonic() - started > RENDER_TIMEOUT_S
               else f"rendering it took more than {RENDER_MEMORY_MB} MB"
               if _resident(proc.pid) > RENDER_MEMORY_MB * 2 ** 20 else None)
        if why is not None:
            _kill(proc)
            raise _NoAnswer(why + " (hpc-bridge's bound: a facility's template renders in milliseconds)", keep=True)
    try:
        got = json.loads(out.decode("utf-8"))
    except ValueError:
        got = None
    if isinstance(got, dict) and ("config" in got or "unread" in got):
        return out.decode("utf-8")
    raise _NoAnswer(f"the render stopped (exit code {proc.returncode})", keep=False)


# ---- the child: one render, as the facility's endpoint renders it ----------------------------------------------------

def _quoted(value: Any) -> Any:
    """A config value as the endpoint hands it to the template (its `_sanitize_user_json`): every string JSON-quoted,
    so YAML reads it back as that string whatever it holds; numbers and booleans as they are; None as `null`."""
    if isinstance(value, dict):
        return {k: _quoted(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_quoted(v) for v in value]
    if isinstance(value, str):
        return json.dumps(value)
    return "null" if value is None else value


class _DeprecatedTemplateVar:
    """The bare `user_runtime` as globus-compute-endpoint passes it from 4.14: its `DeprecatedTemplateVar`
    (endpoint/config/utils.py, read from the 4.18.0 wheel; the same in 4.15 and 4.16), copied for how it behaves —
    an attribute gives the item (a missing one raises, as there), it is true where its data is, it prints as its data;
    no mapping, no length, no iteration. Its `warn` is there, as there, and does nothing (there: a log line)."""

    def __init__(self, name: str, data: Any) -> None:
        self.name = name
        self.data = data

    def warn(self) -> None:
        pass

    def __getattr__(self, key: str) -> Any:
        d = self.data
        val = None
        if d:
            try:
                val = d[key]
            except TypeError:
                val = getattr(d, key)
        return val

    def __bool__(self) -> bool:
        return bool(self.data)

    def __str__(self) -> str:
        return str(self.data)


def _client_ref(lineno: int | None) -> nodes.Getitem:
    """What `_GC.user_runtime` reads here: the context's GC_RUNTIME (`context['_GC.user_runtime']`), never a variable
    of the template's."""
    return nodes.Getitem(nodes.ContextReference(lineno=lineno), nodes.Const(GC_RUNTIME, lineno=lineno), "load",
                         lineno=lineno)


def _is_client_ref(node: nodes.Node) -> bool:
    return (isinstance(node, nodes.Getitem) and isinstance(node.node, nodes.ContextReference)
            and isinstance(node.arg, nodes.Const) and node.arg.value == GC_RUNTIME)


def _printed_as_is(node: nodes.Node, unseen: tuple[str, ...]) -> str | None:
    """The name in `unseen` an expression prints as it is — `_GC.env.HOME`, `user_runtime["v"]`,
    `_GC.user_runtime.globus_compute_sdk_version[1:-1]` — else None."""
    def literal(p: nodes.Expr | None) -> bool:   # `1`, `-1`, `"v"`
        return isinstance(p, nodes.Const) or (isinstance(p, nodes.Neg | nodes.Pos) and isinstance(p.node, nodes.Const))

    def plain(arg: nodes.Expr) -> bool:   # a literal key or a literal slice: no decision in it
        return literal(arg) or (isinstance(arg, nodes.Slice) and all(
            p is None or literal(p) for p in (arg.start, arg.stop, arg.step)))

    while not _is_client_ref(node) and (
            isinstance(node, nodes.Getattr) or (isinstance(node, nodes.Getitem) and plain(node.arg))):
        node = node.node
    if _is_client_ref(node):
        return GC_RUNTIME if GC_RUNTIME in unseen else None
    return node.name if isinstance(node, nodes.Name) and node.name in unseen else None


def _is_gc(node: nodes.Node) -> bool:
    return isinstance(node, nodes.Name) and node.name == "_GC" and node.ctx == "load"


def _gc_key(node: nodes.Node) -> str | None:
    """`key` of `_GC.key` or `_GC['key']` (a literal key), else None."""
    if isinstance(node, nodes.Getattr) and _is_gc(node.node):
        return node.attr
    if (isinstance(node, nodes.Getitem) and _is_gc(node.node) and isinstance(node.arg, nodes.Const)
            and isinstance(node.arg.value, str)):
        return node.arg.value
    return None


class _ClientRuntime(NodeTransformer):
    """`_GC.user_runtime` and `_GC['user_runtime']` (a literal key) read the client's runtime (`_client_ref`), which
    no binding of the template's can stand for. Every other `_GC` use is left as it is, for `_marked` to mark or
    refuse — a template that binds `_GC` itself among them."""

    def visit_Getattr(self, node: nodes.Getattr) -> nodes.Node:
        return _client_ref(node.lineno) if _gc_key(node) == RUNTIME else self.generic_visit(node)

    def visit_Getitem(self, node: nodes.Getitem) -> nodes.Node:
        return _client_ref(node.lineno) if _gc_key(node) == RUNTIME else self.generic_visit(node)


# where a printed value is not the document's text but a value the template goes on to use (a block's: `self.b()`)
_KEEPS = (nodes.AssignBlock, nodes.FilterBlock, nodes.Macro, nodes.CallBlock, nodes.Block)
_FILLS = {"_GC": "its environment, the user's identity mapping or its own config", "parent_config": "its own config",
          "mapped_identity": "the user's identity mapping"}


def _uses(name: str, line: int, runtime_known: bool) -> TemplateUnread:
    if name == GC_RUNTIME or (name == RUNTIME and not runtime_known):
        return TemplateUnread(f"it uses `user_runtime` (line {line}) beyond printing it: the Python, Globus Compute "
                              "SDK and platform of the client that submits", name=RUNTIME, line=line)
    if name == RUNTIME:   # the runtime is hpc-bridge's, but not how this endpoint passes the bare name
        return TemplateUnread(f"it uses the bare `user_runtime` (line {line}) beyond printing it, and how the "
                              "facility's endpoint passes that name (a mapping before globus-compute-endpoint 4.14, a "
                              "deprecated wrapper since) hangs on its version, which hpc-bridge has not read",
                              name=name, line=line)
    return TemplateUnread(f"it uses `{name}` (line {line}) beyond printing it: {_FILLS[name]}, which the facility's "
                          "endpoint fills in itself when it renders and hpc-bridge cannot see (hpc-bridge reads such "
                          "a value only where the template prints it as it is)", name=name, line=line)


def _not_passed(what: str, line: int, since: tuple[int, int], version: tuple[int, int]) -> TemplateUnread:
    return TemplateUnread(f"it uses `{what}` (line {line}), which globus-compute-endpoint passes a template only from "
                          f"{since[0]}.{since[1]}; the facility's endpoint runs {version[0]}.{version[1]}, so what "
                          "this template renders there cannot be read here")


def _marked(env: SandboxedEnvironment, text: str, runtime_known: bool, version: tuple[int, int] | None
            ) -> nodes.Template:
    """The template, each value it prints as it is (straight into the document) that only its endpoint knows printed
    as MARKER + its name. Raises TemplateUnread where it uses such a value any other way: what the endpoint renders
    from it there — a branch, a count, a stored or transformed value — cannot be told here. The client's runtime is
    such a value only where it is not known (`runtime_known` False: no client runtime given); the bare `user_runtime`
    also where the endpoint's `version` is not. Before 4.14 there is no `_GC` to rewrite."""
    ast: nodes.Template = env.parse(text)
    if version is None or version >= GC_SINCE:
        ast = _ClientRuntime().visit(ast)
    bare_known = runtime_known and version is not None
    unseen = tuple(n for n in ENDPOINT_NAMES if not (n == RUNTIME and bare_known)) + (
        () if runtime_known else (GC_RUNTIME,))
    # 1. such a name the template binds itself, which the rewrite above does not see: a Name it stores or takes as a
    # parameter, and a macro's own name — a string, not a Name (`{% macro _GC() %}`); an import's target is refused
    # before (`names`)
    for b in ast.find_all((nodes.Name, nodes.Macro)):
        bound = b.name if isinstance(b, nodes.Macro) or (isinstance(b, nodes.Name) and b.ctx != "load") else None
        if bound in unseen:
            raise _uses(bound, b.lineno, runtime_known)
    # 2. what the endpoint's version does not pass: what the template renders there (most often a StrictUndefined
    # failure, but `_GC is defined` is false there) is not what it renders here
    if version is not None and version < GC_ENV_SINCE:
        what, since = ("_GC", GC_SINCE) if version < GC_SINCE else ("_GC.env", GC_ENV_SINCE)
        for n in ast.find_all((nodes.Name, nodes.Getattr, nodes.Getitem)):
            if _is_gc(n) if what == "_GC" else _gc_key(n) == "env":
                raise _not_passed(what, n.lineno, since, version)

    def mark(node: nodes.Node, kept: bool) -> None:
        if isinstance(node, nodes.Output) and not kept:
            node.nodes = [nodes.Const(MARKER + name, lineno=c.lineno) if (name := _printed_as_is(c, unseen)) else c
                          for c in node.nodes]
        for child in node.iter_child_nodes():
            mark(child, kept or isinstance(node, _KEEPS))

    mark(ast, False)
    # 3. any other use: a lookup, a namespace assignment (`{% set _GC.x = 1 %}`: its name a string), the rewritten ref
    for n in ast.find_all((nodes.Name, nodes.NSRef, nodes.Getitem)):
        name = GC_RUNTIME if _is_client_ref(n) else n.name if isinstance(n, nodes.Name | nodes.NSRef) else None
        if name in unseen:
            raise _uses(name, n.lineno, runtime_known)
    ast.set_environment(env)
    return ast


def _render_here(text: str, wire: dict[str, Any], strict: bool, runtime: dict[str, Any] | None,
                 version: tuple[int, int] | None) -> dict[str, Any]:
    """The config the endpoint of `version` renders for `wire` (in the child): JSON-quoted strings, its `shell_escape`
    filter, its StrictUndefined (`strict`), the client's runtime where known — as `_GC.user_runtime` (from 4.14, or a
    version not known) and as the bare `user_runtime` that version passes (`bare_runtime`) — then `yaml.safe_load`.
    Raises TemplateUnread, naming the cause."""
    env = _STRICT if strict else _LENIENT
    context = _quoted(wire)
    bare = bare_runtime(version)
    if runtime is not None:
        rt = _quoted(runtime)
        if bare != BARE_DICT:
            context[GC_RUNTIME] = rt
        if bare == BARE_DICT:
            context[RUNTIME] = rt
        elif bare == BARE_WRAPPED:
            context[RUNTIME] = _DeprecatedTemplateVar(RUNTIME, rt)
    try:
        cfg = yaml.safe_load(env.from_string(_marked(env, text, runtime is not None, version)).render(context))
    except TemplateUnread:
        raise
    except jinja2.TemplateSyntaxError as e:
        raise TemplateUnread(f"it does not parse as Jinja (line {e.lineno}: {said(e.message)})") from None
    except jinja2.UndefinedError as e:   # StrictUndefined: a name the config does not send fails there too
        if m := re.fullmatch(r"'(\w+)' is undefined", e.message or ""):
            raise TemplateUnread(f"it needs `{said(m.group(1))}`, which the config does not send",
                                 missing=m.group(1)) from None
        raise TemplateUnread(f"rendering it fails ({said(e.message or 'undefined')}), as it does on its endpoint") \
            from None
    except jinja2.TemplateError as e:   # an unsafe access: what the endpoint itself raises
        raise TemplateUnread(f"rendering it fails ({said(e.message or type(e).__name__)}), as it does on its "
                             "endpoint") from None
    except yaml.MarkedYAMLError as e:   # its words and line only: the snippet may cut a value mid-way
        where = f"line {e.problem_mark.line + 1}: " if e.problem_mark is not None else ""
        raise TemplateUnread(f"it does not render as YAML ({where}{said(e.problem or e.context or 'invalid')})") \
            from None
    except yaml.YAMLError:
        raise TemplateUnread("it does not render as YAML") from None
    except RecursionError:
        raise TemplateUnread("it nests too deeply to render") from None
    except Exception as e:  # noqa: BLE001 - anything else a facility's template raises (1/0): unread, never guessed
        raise TemplateUnread(f"{type(e).__name__}: {said(e)}") from None
    if cfg is None:
        return {}
    if not isinstance(cfg, dict):
        raise TemplateUnread("it does not render as a YAML mapping")
    return cfg


def _main() -> None:
    """The child process: one render request (JSON) on stdin, its answer (JSON) on stdout. Its CPU limit (argv, POSIX)
    ends it should the server that started it die first."""
    if len(sys.argv) > 1 and sys.platform != "win32":
        import resource

        try:
            cpu = int(sys.argv[1])
            resource.setrlimit(resource.RLIMIT_CPU, (cpu, cpu))
        except (ValueError, OSError):
            pass
    req = json.loads(sys.stdin.buffer.read().decode("utf-8"))
    _PRIVATE[:] = _private_words(req.get("runtime"))   # scrubbed here, before any cut (`said`)
    version = req.get("version")
    try:
        out = json.dumps({"config": _render_here(req["text"], req["wire"], req["strict"], req.get("runtime"),
                                                 (version[0], version[1]) if version else None)}, default=str)
        if len(out) > CONFIG_MAX_CHARS:
            raise TemplateUnread(f"it renders more than {CONFIG_MAX_CHARS // 1000} KB of config")
    except TemplateUnread as e:
        out = json.dumps({"unread": str(e), "name": e.name, "line": e.line, "missing": e.missing})
    except (ValueError, RecursionError):   # YAML that refers to itself (an anchor inside its own value)
        out = json.dumps({"unread": "it renders a config that refers to itself"})
    sys.stdout.buffer.write(out.encode("utf-8"))


if __name__ == "__main__":
    _main()
