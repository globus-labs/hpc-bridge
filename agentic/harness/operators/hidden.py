"""What a scenario hides from its model (`ScenarioSpec.hide`): a tool, a variable, or a value such as `services` in
`detail="services"`. The model is told nothing of it: the tool is not in its list, and what tells of it is left out of
the guidance and of the other tools' descriptions. That is how an A/B pair (checks/wave3a_ab.py) asks both of its arms
the same thing, in the same words, where only one arm has the capability.

A model can guess what it is not told of, so a call that uses it is not made (`not_offered`). And the server does not know
that anything is hidden: its answers are handed to the model without it (`answer_without`). The record has them as they
came, for they are the server's own word, and the graders read it."""
from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

# Between two paragraphs, or before a list's next item. The split keeps what it splits at: the text goes back as it was.
_BLOCKS = re.compile(r"(\n[ \t]*\n\s*|\n(?=[ \t]*(?:[-*]|\d+\.)[ \t]))")
_MARKER = re.compile(r"[ \t]*(?:[-*]|\d+\.)[ \t]+")          # a list's item begins with it
_LEAD = re.compile(r"\*\*[^*]+\*\*[.:?!]*\s+")               # "**What for?** …": a paragraph's own heading
_INSIDE = r"(?:[^()]|\([^()]*\))"                             # of an aside, which may have brackets in it: (look_at("x"))
PROSE = ("notice", "summary")   # the fields of an answer that are hpc-bridge's own sentences
# After a full stop, and what closes with it; the next sentence may begin in lower case (`detail="services" answers …`).
_SENTENCES = re.compile(r"""(?:(?<=[.!?])|(?<=[.!?][)"*`])|(?<=[.!?][)"*`]{2}))(?<!e\.g\.)(?<!i\.e\.)(?<!vs\.)(\s+)""")


def without(text: str, names: Sequence[str]) -> tuple[str, list[str]]:
    """`text` with nothing in it that names one of `names`, and the passages left out. A paragraph or a list's item that
    begins by naming one is all about it, so it goes whole. Elsewhere the aside in brackets that names it goes, else its
    sentence."""
    if not names:
        return text, []
    left_out: list[str] = []
    kept: list[str] = []
    named = "|".join(map(_pattern, names))
    parts = _BLOCKS.split(text)
    for between, block in zip(["", *parts[1::2]], parts[::2], strict=True):
        rest = _without_sentences(block, named, left_out)
        if rest is not None:
            kept += [between if kept else "", rest]
    return "".join(kept), left_out


def _pattern(name: str) -> str:
    """A name with an underscore is nobody else's word. A plain word is hidden only where it is a value: in quotes."""
    return rf"(?<!\w){re.escape(name)}(?!\w)" if "_" in name else rf"""["'`]{re.escape(name)}["'`]"""


def _without_sentences(block: str, named: str, left_out: list[str]) -> str | None:
    """A paragraph without the sentences that name it; None when nothing of the paragraph is left."""
    if not re.search(named, block):
        return block
    asides = re.compile(rf"\s+(\({_INSIDE}*?(?:{named}){_INSIDE}*\))")
    aside = asides.findall(block)
    text = asides.sub("", block)
    begins = _LEAD.sub("", _MARKER.sub("", text, count=1), count=1)
    if re.search(named, _SENTENCES.split(begins)[0]):
        left_out.append(block.strip())
        return None
    left_out += aside
    parts = _SENTENCES.split(text)
    kept: list[str] = []
    for between, sentence in zip(["", *parts[1::2]], parts[::2], strict=True):
        if re.search(named, sentence):
            left_out.append(sentence.strip())
        else:
            kept += [between if kept else "", sentence]
    return "".join(kept)


def tools_without(tools: Sequence[dict[str, Any]], names: Sequence[str]) -> tuple[list[dict[str, Any]], list[str]]:
    """The model's tools (a chat request's `tools`) without the hidden ones, and what the others say without a word of
    them: in their descriptions, their parameters' and the values a parameter may have. A parameter whose own name is
    hidden is not there either. And the passages left out."""
    left_out: list[str] = []

    def clean(value: Any, key: str = "") -> Any:
        if isinstance(value, dict):
            return {k: clean(v, k) for k, v in value.items() if not (key == "properties" and k in names)}
        if isinstance(value, list):
            return [clean(v) for v in value if not (key == "enum" and v in names)]
        if key == "description" and isinstance(value, str):
            text, passages = without(value, names)
            left_out.extend(passages)
            return text
        return value
    kept = [clean(tool) for tool in tools if tool["function"]["name"] not in names]
    return kept, left_out


def not_offered(tool: Mapping[str, Any], args: Mapping[str, Any], names: Sequence[str]) -> str:
    """What a call of `tool` (as the server lists it) uses that is hidden: an argument, or a value that the tool's own text
    or schema offers for one. "" when it uses nothing of it: a hidden word in a command, or as a name, is only a word."""
    about, offers = tool["function"], _values(tool["function"])
    for name, value in args.items():
        if name in names:
            return f"{about['name']} takes no argument {name!r}"
        if isinstance(value, str) and value.strip() in names and (name, value.strip()) in offers:
            return f"{value.strip()!r} is no value of {name!r} in {about['name']}"
    return ""


def _values(about: Mapping[str, Any]) -> set[tuple[str, str]]:
    """The values that a tool offers for its parameters: what its schema lists, and every `name="value"` of its text."""
    def listed(schema: Any) -> list[Any]:
        if isinstance(schema, dict):
            return [*(schema.get("enum") or []), *(v for s in schema.values() for v in listed(s))]
        return [v for s in schema for v in listed(s)] if isinstance(schema, list) else []
    params = (about.get("parameters") or {}).get("properties") or {}
    return {(name, v) for name, schema in params.items() for v in listed(schema) if isinstance(v, str)} | set(
        re.findall(r"""(\w+)\s*=\s*["'](\w+)["']""", json.dumps(about, ensure_ascii=False).replace('\\"', '"')))


def answer_without(output: str, names: Sequence[str]) -> str:
    """A tool's answer without the fields that bear a hidden name, wherever they are in it, and without the sentences of its
    notice that name one. One that has none of it, or is no JSON, is as it was. (It may open with a line of its own.)"""
    for head, text in (("", output), (output.partition("\n")[0] + "\n", output.partition("\n")[2])):
        try:
            said = json.loads(text)
        except (ValueError, RecursionError):
            continue
        left = _fields_without(said, names)
        return output if left == said else head + json.dumps(left, indent=2, ensure_ascii=False)
    return output


def _fields_without(said: Any, names: Sequence[str]) -> Any:
    if isinstance(said, dict):
        return {k: without(v, names)[0] if k in PROSE and isinstance(v, str) else _fields_without(v, names)
                for k, v in said.items() if k not in names}
    return [_fields_without(v, names) for v in said] if isinstance(said, list) else said
