"""The system prompt of the operators that are given one: who the user is, and the driving-hpc skill as guidance.

The Claude and the `alcf` operator read it here, so both models are told the same. It needs nothing but the repo's files:
an operator that runs without the agent SDK imports it too.
"""
from __future__ import annotations

from pathlib import Path


def system_prompt(repo_root: Path, interactive: bool, include_skill: bool = True, between_turns: bool = False,
                  reach: bool = False) -> str:
    # First cut: inject the driving-hpc skill as standing guidance. (Faithful on-demand
    # Skill-tool loading is a later refinement; here we test whether the guidance CONTENT
    # drives the right behaviour.)
    # `between_turns`: a chain phase whose user answers in the NEXT turn (agent_cells.py) — never the autonomous
    # "no human" claim, which tells an agent to decide for the user (hermes did, the qwen pass of 2026-11-05).
    # `reach`: the cell's server starts with HPC_BRIDGE_REACH=1, so the skill's reach.md (the reach tools' guidance,
    # which SKILL.md points to and an installed plugin reads beside it) is fed after it, as the skill would be read.
    if between_turns and not interactive:
        lead = (
            "You are driving real HPC through the hpc-bridge tools on behalf of a user who answers BETWEEN your "
            "turns: when you need something from them — a yes to spend, a size, a choice — ask in plain text and "
            "end your turn; their answer comes at the start of your next turn. Do not decide those for them. "
        )
    elif interactive:
        lead = (
            "You are driving real HPC through the hpc-bridge tools on behalf of a user. "
            "The user is present and answers questions via the AskUserQuestion tool — use it "
            "for the consequential choices"
        )
        lead += " exactly as the guidance instructs. " if include_skill else ". "
    else:
        lead = (
            "You are driving real HPC through the hpc-bridge tools in an automated test. "
            "There is no human to answer follow-up questions — act on the instructions you "
            "are given. "
        )
    if not include_skill:
        # Skill ablation: the agent gets only the tools' own descriptions — the measured
        # pass-rate delta vs baseline IS the causal value of SKILL.md.
        return lead + "Use the tools' own descriptions to decide how to proceed."
    skill = (repo_root / "skills" / "driving-hpc" / "SKILL.md").read_text()
    if reach:
        skill += "\n\n" + (repo_root / "skills" / "driving-hpc" / "reach.md").read_text()
    return lead + "Follow this operational guidance:\n\n" + skill
