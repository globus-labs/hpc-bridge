"""The README's tile: one dark SVG tile, hpc-bridge's wordmark over one pill per facility known good (the 2026-12-12
design, board D; decision L33 of the vault's `Planned/Live facility testing.md`). Stdlib only, and nothing from the
rest of `live`: `status.render_tile` decides what each pill says, this only draws it.

A pill holds three depth chevrons (how far the deepest check went: connects, runs, full; the levels passed lit), the
facility's short name, and one mark per route: a dot for the facility's own endpoint, a block cursor for your own
endpoint over SSH. A mark shows its route's state in shape as well as colour (the encoding board): solid accent for a
pass within 30 days, solid and darker within 90, hollow when older, a coral cross when the last check failed, a dashed
outline when not checked yet.

The brand is the wordmark's (docs/media/wordmark.html): the navy tile with a faint edge, semibold monospace, the
chevron and block cursor in the accent. System fonts only (an <img> loads none): their widths differ by OS, so every
text run's width is fixed (`textLength`, `lengthAdjust="spacingAndGlyphs"`) and the layout is computed from those
widths alone; it never overflows. No external reference, script or foreignObject: the file is all there is.
"""
from __future__ import annotations

import html
from collections.abc import Sequence
from dataclasses import dataclass

# the brand (docs/media/wordmark.html) and the pills (the design's board D)
TILE = "#10233a"
INK = "#e6edf3"
ACCENT = "#56d0d6"
PILL = "#18324f"
DIM = "#2b4560"
FONT = "ui-monospace, 'SF Mono', Menlo, Consolas, 'DejaVu Sans Mono', monospace"
ADVANCE = 0.6   # a monospace glyph's advance, in em: what each text run's fixed width is computed from

# a mark per state (the design's encoding board)
FRESH, AGING, STALE, FAILED, UNCHECKED = "fresh", "aging", "stale", "failed", "unchecked"
STATES = (FRESH, AGING, STALE, FAILED, UNCHECKED)
SOLID = {FRESH: ACCENT, AGING: "#2e7f86"}
HOLLOW = "#7d8da0"
CROSS = "#ff7b72"
DASHED = "#5b6f86"
OUTLINE = 1.5

# the geometry, in px (board D)
WIDTH = 760
PAD_TOP, PAD_X, PAD_BOTTOM = 30, 32, 26
RADIUS = 18
WORD = "hpc-bridge"
WORD_SIZE = 56
WORD_TRACKING = -0.02        # em
WORD_CHEVRON = (27, 44)      # the chevron's box; the wordmark draws its path in a 34 x 56 box
WORD_CHEVRON_GAP = 16
WORD_CURSOR = (28, 52)
WORD_CURSOR_GAP = 9
WORD_GAP = 22                # between the wordmark and the pills
PILL_H = 32
PILL_PAD = 11
PILL_RADIUS = 8
PILL_PART_GAP = 8            # between a pill's chevrons, name and marks
PILL_GAP = 8                 # between pills, across and down
NAME_SIZE = 14
DEPTH = (7, 12)              # one depth chevron's box
DEPTH_GAP = 1
MARK_GAP = 4
DOT = 8
CURSOR = (6, 13)
CROSS_BOX = 9
BASELINE = 0.35              # em below a row's middle: where a line of monospace sits, centred as CSS centres it


@dataclass(frozen=True)
class Mark:
    route: str   # "facility" -> a dot; "personal" -> a block cursor
    state: str   # one of STATES


@dataclass(frozen=True)
class Pill:
    name: str
    depth: int                # how many levels passed (1 connects, 2 runs, 3 full)
    marks: tuple[Mark, ...]   # one per route, the facility's own endpoint first


def _n(v: float) -> str:
    """A number, short: at most two decimals, no trailing zeros."""
    s = f"{v:.2f}".rstrip("0").rstrip(".")
    return "0" if s == "-0" else s


def _el(tag: str, body: str | None = None, /, **attrs: object) -> str:
    """One element: `class_` is `class`, other underscores are dashes; None leaves an attribute out."""
    said = []
    for k, v in attrs.items():
        if v is not None:
            value = _n(v) if isinstance(v, int | float) else str(v)
            said.append(f'{k.rstrip("_").replace("_", "-")}="{html.escape(value)}"')
    head = f"<{tag} {' '.join(said)}"
    return f"{head}/>" if body is None else f"{head}>{html.escape(body)}</{tag}>"


def text_width(text: str, size: float, tracking: float = 0.0) -> float:
    """The width a text run is fixed at, whatever the font: its glyph count times the monospace advance."""
    return len(text) * (ADVANCE + tracking) * size


def _text(x: float, y: float, text: str, size: float, tracking: float = 0.0) -> str:
    return _el("text", text, x=x, y=y, font_family=FONT, font_weight=600, font_size=size, fill=INK,
               textLength=text_width(text, size, tracking), lengthAdjust="spacingAndGlyphs")


def _mark_width(m: Mark) -> float:
    if m.state == FAILED:
        return CROSS_BOX
    return DOT if m.route == "facility" else CURSOR[0]


def pill_width(p: Pill) -> float:
    marks = sum(_mark_width(m) for m in p.marks) + MARK_GAP * max(len(p.marks) - 1, 0)
    depth = 3 * DEPTH[0] + 2 * DEPTH_GAP
    return PILL_PAD + depth + PILL_PART_GAP + text_width(p.name, NAME_SIZE) + PILL_PART_GAP + marks + PILL_PAD


def rows(pills: Sequence[Pill], width: float = WIDTH - 2 * PAD_X) -> list[list[Pill]]:
    """The pills in order, in rows each as full as `width` allows (as flex-wrap lays them out)."""
    out: list[list[Pill]] = []
    used = 0.0
    for p in pills:
        w = pill_width(p)
        if out and used + PILL_GAP + w <= width:
            out[-1].append(p)
            used += PILL_GAP + w
        else:
            out.append([p])
            used = w
    return out


def _mark(m: Mark, x: float, cy: float) -> str:
    """One route's mark, its slot starting at `x`, centred on `cy`."""
    cls = f"mark {m.route} {m.state}"
    if m.state == FAILED:   # a cross, whichever the route: shape, not only colour
        a, b = x + 1.5, x + CROSS_BOX - 1.5
        d = f"M{_n(a)} {_n(cy - 3)} L{_n(b)} {_n(cy + 3)} M{_n(b)} {_n(cy - 3)} L{_n(a)} {_n(cy + 3)}"
        return _el("path", class_=cls, d=d, fill="none", stroke=CROSS, stroke_width=2.2, stroke_linecap="round")
    solid = m.state in SOLID
    paint: dict[str, object] = {"fill": SOLID[m.state]} if solid else {
        "fill": "none", "stroke": HOLLOW if m.state == STALE else DASHED, "stroke_width": OUTLINE,
        "stroke_dasharray": "2.2 1.6" if m.state == UNCHECKED else None}
    inset = 0.0 if solid else OUTLINE / 2   # an outline drawn inside the mark's box, as a CSS border is
    if m.route == "facility":
        return _el("circle", class_=cls, cx=x + DOT / 2, cy=cy, r=DOT / 2 - inset, **paint)
    w, h = CURSOR
    return _el("rect", class_=cls, x=x + inset, y=cy - h / 2 + inset, width=w - 2 * inset, height=h - 2 * inset,
               rx=2 - inset, **paint)


def _pill(p: Pill, x: float, y: float) -> list[str]:
    cy = y + PILL_H / 2
    out = ['<g class="pill">', _el("rect", x=x, y=y, width=pill_width(p), height=PILL_H, rx=PILL_RADIUS, fill=PILL)]
    cx = x + PILL_PAD
    for i in range(3):
        left = cx + i * (DEPTH[0] + DEPTH_GAP)
        d = f"M{_n(left + 1.5)} {_n(cy - 4.5)} L{_n(left + 5.5)} {_n(cy)} L{_n(left + 1.5)} {_n(cy + 4.5)}"
        out.append(_el("path", class_="depth", d=d, fill="none", stroke=ACCENT if i < p.depth else DIM,
                       stroke_width=2, stroke_linecap="round", stroke_linejoin="round"))
    cx += 3 * DEPTH[0] + 2 * DEPTH_GAP + PILL_PART_GAP
    out.append(_text(cx, cy + BASELINE * NAME_SIZE, p.name, NAME_SIZE))
    cx += text_width(p.name, NAME_SIZE) + PILL_PART_GAP
    for m in p.marks:
        out.append(_mark(m, cx, cy))
        cx += _mark_width(m) + MARK_GAP
    out.append("</g>")
    return out


def _wordmark(y: float) -> list[str]:
    """The chevron, `hpc-bridge` and the block cursor, centred across the tile; `y` is the row's top."""
    cy = y + WORD_SIZE / 2
    word = text_width(WORD, WORD_SIZE, WORD_TRACKING)
    (chev_w, chev_h), (cur_w, cur_h) = WORD_CHEVRON, WORD_CURSOR
    x = (WIDTH - (chev_w + WORD_CHEVRON_GAP + word + WORD_CURSOR_GAP + cur_w)) / 2
    s = chev_h / 56   # the wordmark's path, M 6 8 L 28 28 L 6 48 in a 34 x 56 box, scaled into the chevron's box
    left, top = x + (chev_w - 34 * s) / 2, cy - chev_h / 2
    d = " ".join(f"{c} {_n(left + px * s)} {_n(top + py * s)}" for c, px, py in (("M", 6, 8), ("L", 28, 28),
                                                                                  ("L", 6, 48)))
    out = [_el("path", class_="chevron", d=d, fill="none", stroke=ACCENT, stroke_width=8 * s, stroke_linecap="round",
               stroke_linejoin="round")]
    x += chev_w + WORD_CHEVRON_GAP
    out.append(_text(x, cy + BASELINE * WORD_SIZE, WORD, WORD_SIZE, WORD_TRACKING))
    x += word + WORD_CURSOR_GAP
    out.append(_el("rect", class_="cursor", x=x, y=cy - cur_h / 2, width=cur_w, height=cur_h, rx=3, fill=ACCENT,
                   opacity=0.85))
    return out


def draw(pills: Sequence[Pill], title: str) -> str:
    """The tile as an SVG document: the wordmark, then `pills` in centred rows. `title` says in words what it shows
    (its <title> and aria-label)."""
    laid = rows(pills)
    top = PAD_TOP + WORD_SIZE + WORD_GAP
    bottom = top + len(laid) * PILL_H + (len(laid) - 1) * PILL_GAP if laid else PAD_TOP + WORD_SIZE
    height = bottom + PAD_BOTTOM
    said = html.escape(title, quote=True)
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{_n(WIDTH)}" height="{_n(height)}" '
           f'viewBox="0 0 {_n(WIDTH)} {_n(height)}" role="img" aria-label="{said}">',
           f"<title>{said}</title>",
           _el("rect", x=0.5, y=0.5, width=WIDTH - 1, height=height - 1, rx=RADIUS, fill=TILE, stroke="#ffffff",
               stroke_opacity=0.1)]
    out += _wordmark(PAD_TOP)
    for i, row in enumerate(laid):
        used = sum(pill_width(p) for p in row) + PILL_GAP * (len(row) - 1)
        x, y = (WIDTH - used) / 2, top + i * (PILL_H + PILL_GAP)
        for p in row:
            out += _pill(p, x, y)
            x += pill_width(p) + PILL_GAP
    out.append("</svg>")
    return "\n".join(out) + "\n"
