"""What a scenario hides from its model (`ScenarioSpec.hide`): a tool, a variable, or a value such as `services` in
`detail="services"`. The model is told nothing of it: the tool is not in its list, and what tells of it is left out of
the guidance and of the other tools' descriptions. That is how an A/B pair (checks/wave3a_ab.py) asks both of its arms
the same thing, in the same words, where only one arm has the capability.

What the server answers is not changed: it is the server's own word, and the graders read it."""
from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

# Between two paragraphs, or before a list's next item. The split keeps what it splits at: the text goes back as it was.
_BLOCKS = re.compile(r"(\n[ \t]*\n\s*|\n(?=[ \t]*(?:[-*]|\d+\.)[ \t]))")
_MARKER = re.compile(r"[ \t]*(?:[-*]|\d+\.)[ \t]+")          # a list's item begins with it
_LEAD = re.compile(r"\*\*[^*]+\*\*[.:?!]*\s+")               # "**What for?** …": a paragraph's own heading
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
    asides = re.compile(rf"\s+(\([^()]*(?:{named})[^()]*\))")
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
