"""A facility's user endpoint template, rendered as its endpoint renders it ([[template_render]], [[handoff]] step 2).

The facility's endpoint renders its user endpoint template with Jinja for each config it is sent, then reads the YAML
(globus-compute-endpoint 4.18, endpoint/config/utils.py: `render_config_user_template`, `load_config_yaml`).
hpc-bridge renders it the same way to read the figures the terms stand on. The template is the facility's, so it is
untrusted:

- a sandboxed environment with no loader: an include, extends or import is refused, never read from disk;
- the names only the endpoint fills in (`ENDPOINT_NAMES`) may only be printed as they are (`{{ _GC.env.HOME }}`),
  which renders a marker the figure reads call unread; any other use of them is refused, naming it;
- each render runs in a child Python process (this file, run with `python -I`), killed past `RENDER_TIMEOUT_S` or
  `RENDER_MEMORY_MB`, and its answer is cached per template and config.

The child imports only the standard library, jinja2 and yaml: never hpc_bridge.
"""
from __future__ import annotations

import functools
import json
import shlex
import subprocess
import sys
import time
from typing import Any

import jinja2
import yaml
from jinja2 import meta, nodes
from jinja2.sandbox import SandboxedEnvironment

MARKER = "only-the-endpoint-knows-"   # how a value only the facility's endpoint knows renders here, so it can be told
# what globus-compute-endpoint passes the template itself (its RESERVED_USER_CONFIG_TEMPLATE_VARIABLES)
ENDPOINT_NAMES = ("user_runtime", "parent_config", "mapped_identity", "_GC")
RENDER_TIMEOUT_S = 10.0        # a facility template renders in milliseconds: one that takes longer is refused
RENDER_MEMORY_MB = 256         # the child's resident memory, read by this process (psutil) on every platform
CONFIG_MAX_CHARS = 1_000_000   # the rendered config (as JSON) a template may give: a real one is a few KB
WORDS_MAX = 200                # facility text quoted in a refusal
_POLL_S = 0.02


class TemplateUnread(ValueError):
    """Why the facility's template cannot be read for a config: the words a refusal quotes."""


def said(text: object) -> str:
    """Facility text quoted in a refusal: on one line, at most WORDS_MAX characters."""
    one = " ".join(str(text).split())
    return one if len(one) <= WORDS_MAX else one[:WORDS_MAX - 1] + "…"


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
    """Every name the template looks up from its config (`jinja2.meta.find_undeclared_variables`). Raises
    TemplateUnread where it does not parse (its endpoint could not render it either) or pulls in another file."""
    try:
        ast = _STRICT.parse(text)
        found = frozenset(meta.find_undeclared_variables(ast))
    except jinja2.TemplateSyntaxError as e:
        raise TemplateUnread(f"it does not parse as Jinja (line {e.lineno}: {said(e.message)})") from None
    except RecursionError:
        raise TemplateUnread("it nests too deeply to parse") from None
    if next(ast.find_all((nodes.Extends, nodes.Include, nodes.Import, nodes.FromImport)), None) is not None:
        raise TemplateUnread("it includes, extends or imports another template file, which only the facility's "
                             "endpoint can read")
    return found


def renders(text: str, key: str) -> bool:
    """Whether the template uses the config's `key` at all: a key it never looks up would be dropped on the way, and
    the record would not be the config that ran. Raises TemplateUnread."""
    return key in names(text)


def render(text: str, wire: dict[str, Any], *, strict: bool = True) -> dict[str, Any]:
    """The user endpoint config the facility's endpoint renders from its template for `wire`, rendered as it renders
    it (`_render_here`, in a child process: bounded, cached). `strict`, the endpoint's StrictUndefined: a name the
    template needs and the config does not send fails, as it fails there. `strict=False`: such a name renders as
    nothing — what the template gives a config that does not send it, for a choice or a notice's words, never a
    figure. Raises TemplateUnread."""
    names(text)
    if taken := sorted(set(wire) & set(ENDPOINT_NAMES)):
        raise TemplateUnread(f"`{taken[0]}` is a name globus-compute-endpoint keeps for itself; no config sends it")
    try:
        request = json.dumps({"text": text, "wire": wire, "strict": strict}, sort_keys=True)
    except (TypeError, ValueError):
        raise TemplateUnread("the config holds a value that is not JSON data") from None
    answer = json.loads(_rendered(request))
    if "unread" in answer:
        raise TemplateUnread(answer["unread"])
    config: dict[str, Any] = answer["config"]
    return config


@functools.lru_cache(maxsize=64)
def _rendered(request: str) -> str:
    """The child's answer to one render request (JSON), kept: the same template and config render once."""
    return _child(request)


def _child(request: str) -> str:
    """One render in a child Python process (`python -I` on this file), bounded: killed once it has run
    RENDER_TIMEOUT_S, or its resident memory passes RENDER_MEMORY_MB (read with psutil every _POLL_S, the same on Linux,
    macOS and Windows). Its JSON answer, or why there is none, in the same form."""
    import psutil

    def unread(why: str) -> str:
        return json.dumps({"unread": why})

    try:
        proc = subprocess.Popen([sys.executable, "-I", __file__], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL)
    except OSError as e:
        return unread(f"no process could be started to render it ({type(e).__name__})")
    started, data = time.monotonic(), request.encode("utf-8")
    while True:
        try:
            out, _ = proc.communicate(data, timeout=_POLL_S)
            break
        except subprocess.TimeoutExpired:
            data = b""   # sent once; a retry only reads on
        try:
            rss = psutil.Process(proc.pid).memory_info().rss
        except psutil.Error:
            rss = 0
        why = (f"rendering it took more than {RENDER_TIMEOUT_S:g} s" if time.monotonic() - started > RENDER_TIMEOUT_S
               else f"rendering it took more than {RENDER_MEMORY_MB} MB" if rss > RENDER_MEMORY_MB * 2 ** 20
               else None)
        if why is not None:
            proc.kill()
            proc.communicate()
            return unread(why + " (hpc-bridge's bound: a facility's template renders in milliseconds)")
    try:
        got = json.loads(out.decode("utf-8"))
    except ValueError:
        got = None
    if isinstance(got, dict) and ("config" in got or "unread" in got):
        return out.decode("utf-8")
    return unread(f"the render stopped (exit code {proc.returncode})")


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


def _printed_as_is(node: nodes.Node) -> str | None:
    """The endpoint-only name an expression prints as it is — `_GC.env.HOME`, `user_runtime["v"]`,
    `user_runtime.globus_compute_sdk_version[1:-1]` — else None."""
    def literal(p: nodes.Expr | None) -> bool:   # `1`, `-1`, `"v"`
        return isinstance(p, nodes.Const) or (isinstance(p, nodes.Neg | nodes.Pos) and isinstance(p.node, nodes.Const))

    def plain(arg: nodes.Expr) -> bool:   # a literal key or a literal slice: no decision in it
        return literal(arg) or (isinstance(arg, nodes.Slice) and all(
            p is None or literal(p) for p in (arg.start, arg.stop, arg.step)))

    while isinstance(node, nodes.Getattr) or (isinstance(node, nodes.Getitem) and plain(node.arg)):
        node = node.node
    return node.name if isinstance(node, nodes.Name) and node.name in ENDPOINT_NAMES else None


# where a printed value is not the document's text but a value the template goes on to use
_KEEPS = (nodes.AssignBlock, nodes.FilterBlock, nodes.Macro, nodes.CallBlock)


def _marked(env: SandboxedEnvironment, text: str) -> nodes.Template:
    """The template, each value only its endpoint knows that it prints as it is (straight into the document) printed as
    MARKER + its name. Raises TemplateUnread where it uses such a value any other way: what the endpoint renders from
    it there — a branch, a count, a stored or transformed value — cannot be told here."""
    ast = env.parse(text)

    def mark(node: nodes.Node, kept: bool) -> None:
        if isinstance(node, nodes.Output) and not kept:
            node.nodes = [nodes.Const(MARKER + name, lineno=c.lineno) if (name := _printed_as_is(c)) else c
                          for c in node.nodes]
        for child in node.iter_child_nodes():
            mark(child, kept or isinstance(node, _KEEPS))

    mark(ast, False)
    for n in ast.find_all(nodes.Name):
        if n.name in ENDPOINT_NAMES:
            raise TemplateUnread(
                f"it uses `{n.name}` (line {n.lineno}) in a condition, a test, a filter, a `set` or a calculation — a "
                "value only the facility's endpoint knows when it renders (the client's versions, the user's mapping, "
                "its environment), so what it renders from it there cannot be told here; hpc-bridge reads a template "
                f"only where it prints such a value as it is (`{{{{ {n.name}.… }}}}`)")
    ast.set_environment(env)
    return ast


def _render_here(text: str, wire: dict[str, Any], strict: bool) -> dict[str, Any]:
    """The config the endpoint renders for `wire` (in the child): JSON-quoted strings, its `shell_escape` filter, its
    StrictUndefined (`strict`), then `yaml.safe_load`. Raises TemplateUnread, naming the cause."""
    env = _STRICT if strict else _LENIENT
    try:
        cfg = yaml.safe_load(env.from_string(_marked(env, text)).render(_quoted(wire)))
    except TemplateUnread:
        raise
    except jinja2.TemplateSyntaxError as e:
        raise TemplateUnread(f"it does not parse as Jinja (line {e.lineno}: {said(e.message)})") from None
    except jinja2.TemplateError as e:   # an undefined name, an unsafe access: what the endpoint itself would raise
        raise TemplateUnread(f"{said(e.message or type(e).__name__)} — its endpoint would refuse this config the "
                             "same way") from None
    except yaml.YAMLError as e:
        raise TemplateUnread(f"it does not render as YAML ({said(e)})") from None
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
    """The child process: one render request (JSON) on stdin, its answer (JSON) on stdout."""
    req = json.loads(sys.stdin.buffer.read().decode("utf-8"))
    try:
        out = json.dumps({"config": _render_here(req["text"], req["wire"], req["strict"])}, default=str)
        if len(out) > CONFIG_MAX_CHARS:
            raise TemplateUnread(f"it renders more than {CONFIG_MAX_CHARS // 1000} KB of config")
    except TemplateUnread as e:
        out = json.dumps({"unread": str(e)})
    except (ValueError, RecursionError):   # YAML that refers to itself (an anchor inside its own value)
        out = json.dumps({"unread": "it renders a config that refers to itself"})
    sys.stdout.buffer.write(out.encode("utf-8"))


if __name__ == "__main__":
    _main()
