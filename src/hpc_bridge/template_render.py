"""A facility's user endpoint template, rendered as its endpoint renders it ([[handoff]] step 2).

The facility's endpoint renders its user endpoint template with Jinja for each config it is sent, then reads the YAML
(globus-compute-endpoint 4.18, endpoint/config/utils.py: `render_config_user_template`, `load_config_yaml`).
hpc-bridge renders it the same way to read the figures the terms stand on. The template is the facility's, so it is
untrusted: a sandboxed environment with no loader (an include, extends or import is refused, never read from disk).
"""
from __future__ import annotations

import functools
import json
import shlex
from typing import Any, NoReturn

import jinja2
import yaml
from jinja2 import meta, nodes
from jinja2.sandbox import SandboxedEnvironment

MARKER = "only-the-endpoint-knows-"   # how a value only the facility's endpoint knows renders here, so it can be told
# what globus-compute-endpoint passes the template itself (its RESERVED_USER_CONFIG_TEMPLATE_VARIABLES)
ENDPOINT_NAMES = ("user_runtime", "parent_config", "mapped_identity", "_GC")


class TemplateUnread(ValueError):
    """Why the facility's template cannot be read for a config: the words a refusal quotes."""


class _OnlyTheEndpointKnows:
    """A name the endpoint fills in itself when it renders: `user_runtime` (the CLIENT's Python and SDK versions — a
    consumer's are not hpc-bridge's), `parent_config`, `mapped_identity`, and `_GC` (all of them and the endpoint's
    environment). Unknown here: a value built from it renders as a marker, which `read` calls unread; anything that
    decides on it — a test, a comparison, a number, a loop, a call — fails the render, so no branch or count is
    guessed."""

    __slots__ = ("_name",)

    def __init__(self, name: str) -> None:
        self._name = name

    def __str__(self) -> str:
        return MARKER + self._name

    def __getattr__(self, attr: str) -> _OnlyTheEndpointKnows:
        if attr.startswith("_"):
            raise AttributeError(attr)
        return self

    def __getitem__(self, _key: object) -> _OnlyTheEndpointKnows:
        return self

    def _decides(self, *_args: object, **_kwargs: object) -> NoReturn:
        raise jinja2.UndefinedError(f"it decides on `{self._name}`, which only the facility's endpoint knows when it "
                                    "renders")

    __bool__ = __eq__ = __ne__ = __lt__ = __le__ = __gt__ = __ge__ = _decides
    __contains__ = __iter__ = __len__ = __int__ = __float__ = __call__ = _decides


def _quoted(value: Any) -> Any:
    """A config value as the endpoint hands it to the template (its `_sanitize_user_json`): every string JSON-quoted,
    so YAML reads it back as that string whatever it holds; numbers and booleans as they are; None as `null`."""
    if isinstance(value, dict):
        return {k: _quoted(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_quoted(v) for v in value]
    if isinstance(value, str):
        return json.dumps(value)
    if value is None:
        return "null"
    if isinstance(value, int | float):
        return value
    raise TemplateUnread(f"the config holds a {type(value).__name__}, which is not JSON data")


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
        raise TemplateUnread(f"it does not parse as Jinja (line {e.lineno}: {e.message})") from None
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
    it: every string JSON-quoted first, its own names (`_OnlyTheEndpointKnows`) and `shell_escape` filter, then the
    YAML read with `yaml.safe_load`. `strict`, the endpoint's StrictUndefined: a name the template needs and the config
    does not send fails, as it fails there. `strict=False`: such a name renders as nothing — what the template gives a
    config that does not send it, for a choice or a notice's words, never a figure. Raises TemplateUnread."""
    names(text)
    if taken := sorted(set(wire) & set(ENDPOINT_NAMES)):
        raise TemplateUnread(f"`{taken[0]}` is a name globus-compute-endpoint keeps for itself; no config sends it")
    context = {**_quoted(wire), **{n: _OnlyTheEndpointKnows(n) for n in ENDPOINT_NAMES}}
    try:
        cfg = yaml.safe_load((_STRICT if strict else _LENIENT).from_string(text).render(context))
    except TemplateUnread:
        raise
    except jinja2.TemplateError as e:   # an undefined name, an unsafe access: what the endpoint itself would raise
        raise TemplateUnread(f"{e.message} — its endpoint renders it the same way") from None
    except yaml.YAMLError as e:
        raise TemplateUnread(f"it does not render as YAML ({' '.join(str(e).split())[:200]})") from None
    except Exception as e:  # noqa: BLE001 - anything else a facility's template raises (1/0): unread, never guessed
        raise TemplateUnread(f"{type(e).__name__}: {e}") from None
    if cfg is None:
        return {}
    if not isinstance(cfg, dict):
        raise TemplateUnread("it does not render as a YAML mapping")
    return cfg
