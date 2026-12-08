"""The scheduler-submit reading's silent misses (the swarm review of 2026-12-08), each written failing first against
379d9c8.

While a swarm is open its doors refuse a command that submits a scheduler job by hand — run_shell's login shape and
login_shell (`server._swarm_door`), and a node's guard (`swarm_nodes.node_shell`): such a job bills outside the
swarm's budget. They decide with `scheduler_ops._submission`. Four forms read as "no submit", with no error, while
bash ran the submit (each checked in bash 5.2 with a fake qsub on PATH: `_BASH_SAYS` below):

1. Nesting past `_MAX_DEPTH`: seven levels of `$(…)` or `bash -c`. The reading now says it could not finish
   (`scheduler_ops.Unanalysable`); the doors refuse the command and ask for it written more simply. Outside a swarm
   it reads as no submit, as it always has: no advisory, nothing refused.
2. An UNQUOTED here-document's body: bash runs the `$(…)` and backticks in it. A quoted delimiter (`<<'EOF'`,
   `<<"EOF"`, `<<\\EOF`, `<<E"OF"`) runs nothing.
3. ANSI-C quoting, `$'qsub' a.sh` (and `$'\\x71sub'`, `$'\\161sub'`, …), decoded as bash does; `$"qsub"` too.
4. `coproc qsub a.sh`, `coproc NAME { qsub a.sh; }` (bash 4+).

No false refusals: a name in an argument, a quoted here-document's body, a `$'…'` argument, and the review's 35
hard-but-harmless commands still read as no submit, and run.
"""
from __future__ import annotations

import shlex

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, W1, _call, _fake_globus, _world
from tests.test_swarm_phase3 import _as, _assign, _on, _qsubs, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_pilot import _login_exec

pytestmark = _phase3_marks


def _nested(levels: int, inner: str = "qsub a.sh") -> str:
    for _ in range(levels):
        inner = f"echo $({inner})"
    return inner


def _bash_c(levels: int, inner: str = "qsub a.sh") -> str:
    for _ in range(levels):
        inner = f"bash -c {shlex.quote(inner)}"
    return inner


async def _swarm(tmp_path, monkeypatch):
    """A swarm running on a PBS facility, a node of it assigned: (the world, the node's handle)."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    return w, (await _assign(w, sid, "w1")).handle


async def _refused_at_every_door(w, handle: str, command: str, *words: str) -> None:
    """Refused at the login door (run_shell's login shape, login_shell over SSH) and by the node's guard, the refusal
    saying `words`; nothing ran or was sent anywhere."""
    sent, qsubs, calls = len(w.login.commands), len(_qsubs(w)), len(w.exchange.calls)
    ran = _login_exec(w)
    out = await _as(w.app, COORD, "run_shell", command=command, shape="login")
    assert out.phase == "refused" and out.reason == "swarm_open", (command, out)
    over_ssh = await _as(w.app, COORD, "login_shell", command=command)
    assert over_ssh.exit_code != 0 and ran == [], (command, over_ssh, ran)
    node = await _on(w, W1, handle, command)
    assert node.phase == "refused" and node.reason == "node_submit", (command, node)
    for notice in (out.notice or "", over_ssh.notice or "", node.notice or ""):
        assert all(x in notice for x in words), (command, words, notice)
    assert len(w.login.commands) == sent and len(_qsubs(w)) == qsubs, command
    assert not [c for c in w.exchange.calls[calls:] if c[1] == "run"], (command, w.exchange.calls[calls:])


# ================================================================================================================
# 1–4: each form refused at the login door and by the node's guard while a swarm is open (it ran, on 379d9c8)
# ================================================================================================================

_TOO_DEEP_WORDS = ("could not read", "more than 6 levels deep", "Write it more simply")


async def test_1_a_submit_nested_past_the_depth_limit_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in (_nested(7), _bash_c(7)):
        await _refused_at_every_door(w, h, command, *_TOO_DEEP_WORDS)


async def test_2_a_submit_in_an_unquoted_here_document_body_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("cat <<EOF\n$(qsub a.sh)\nEOF", "cat > note <<-EOF\n\t`qsub a.sh`\n\tEOF",
                    "cat <<EOF\ndon't $(qsub a.sh)\nEOF"):
        await _refused_at_every_door(w, h, command, "`qsub`")


async def test_3_an_ansi_c_quoted_submit_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("$'qsub' a.sh", "$'\\x71sub' a.sh", "$'\\161sub' a.sh", '$"qsub" a.sh'):
        await _refused_at_every_door(w, h, command, "`qsub`")


async def test_4_a_submit_run_as_a_coprocess_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("coproc qsub a.sh", "coproc SUB { qsub a.sh; }"):
        await _refused_at_every_door(w, h, command, "`qsub`")


# ================================================================================================================
# A command the reading cannot finish: refused at the doors, unchanged outside a swarm
# ================================================================================================================

async def test_a_command_too_deep_to_read_is_refused_at_the_doors_with_words_to_write_it_more_simply(tmp_path,
                                                                                                     monkeypatch):
    """Fail closed: nested past the limit, the command is not known to start no job — even one with no submit in it.
    The words say it could not be read safely and to write it more simply; never to send it again (it reads the same)
    nor to put it in a script (the reading cannot see inside one)."""
    w, h = await _swarm(tmp_path, monkeypatch)
    await _refused_at_every_door(w, h, _nested(7, "echo deep"), *_TOO_DEEP_WORDS, "reads safely")
    out = await _as(w.app, COORD, "run_shell", command=_bash_c(7, "echo deep"), shape="login")
    assert out.phase == "refused" and "Send it again" not in (out.notice or ""), out
    assert "script" not in (out.notice or ""), out.notice


async def test_with_no_swarm_open_a_command_too_deep_to_read_runs_as_before_with_no_advisory(tmp_path, monkeypatch):
    """A guard (green before and after): outside a swarm a reading that cannot finish means no advisory, as on
    379d9c8 — never a refusal."""
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    (tmp_path / "job.sh").write_text("#!/bin/bash\nhostname\n")
    command = _nested(7, f"sbatch {tmp_path}/job.sh")
    out = await _call(w.app, "run_shell", agent=W1, command=command, shape="login")
    assert out.phase == "complete" and "Submitted batch job" in out.stdout, out
    assert "submitted a scheduler job" not in (out.notice or ""), out.notice
    ran = _login_exec(w)
    over_ssh = await _call(w.app, "login_shell", agent=W1, command=command)
    assert over_ssh.exit_code == 0 and ran == [command], (over_ssh, ran)
    assert "submitted a scheduler job" not in (over_ssh.notice or ""), over_ssh.notice


def test_the_reading_says_when_it_cannot_finish_and_a_submit_found_elsewhere_still_answers():
    from hpc_bridge.scheduler_ops import Unanalysable, _submission

    for deep in (_nested(7), _bash_c(7), _nested(7, "echo deep"), "find . -exec " * 7 + "qsub {} \\;"):
        for bodies in (False, True):
            with pytest.raises(Unanalysable, match="more than 6 levels deep"):
                _submission(deep, bodies=bodies)
    assert _submission(_nested(6)).command == "qsub" and _submission(_bash_c(6)).command == "qsub"  # the limit holds
    sub = _submission("sbatch job.sh; " + _nested(7, "echo deep"))   # a submit found: the answer, as on 379d9c8
    assert sub is not None and sub.command == "sbatch" and sub.calls == 1
    # past the limit, text with no letter or digit names no command: an unclosed `$($($(…` is no reason to refuse
    assert _submission("echo " + "$(" * 20_000) is None


# ================================================================================================================
# The reading agrees with bash on each form; no false refusals
# ================================================================================================================

# What bash 5.2 (Debian bookworm) did with each command, a fake `qsub` first on PATH: True = it ran qsub. Not listed:
# a function DEFINED with such a body and not called (bash runs nothing; the reading reads the body, as it reads a
# `$(…)` in one, on purpose).
_BASH_SAYS: list[tuple[str, bool]] = [
    # ANSI-C and locale quoting
    ("$'qsub' a.sh", True), ("$'\\x71sub' a.sh", True), ("$'\\161sub' a.sh", True), ("$'\\u0071sub' a.sh", True),
    ("$'\\U00000071sub' a.sh", True), ("$'qsub\\0zz' a.sh", True), ("$'qs\\0x'ub a.sh", True), ("$'qs'ub a.sh", True),
    ("q$'s'ub a.sh", True), ('$"qsub" a.sh', True), ("$'q\\sub' a.sh", False), ("$'\\qsub' a.sh", False),
    ("$'\\x71' a.sh", False), ("echo $'qsub' a.sh", False), ("x=$'qsub'; echo $x", False), ("$'\\cq'sub a.sh", False),
    ("$'\\x'qsub a.sh", False), ("$'\\u'qsub a.sh", False), ("$'\\x7'1sub a.sh", False), ("$'\\1611'sub a.sh", False),
    # coproc
    ("coproc qsub a.sh; wait", True), ("coproc NAME { qsub a.sh; }; wait", True), ("coproc { qsub a.sh; }; wait", True),
    ("coproc NAME ( qsub a.sh ); wait", True), ("coproc ( qsub a.sh ); wait", True),
    ("coproc nohup qsub a.sh; wait", True), ("coproc NAME while true; do qsub a.sh; break; done; wait", True),
    ("coproc NAME if qsub a.sh; then :; fi; wait", True), ("coproc qsub { echo; }; wait", False),
    ("coproc cat; echo", False), ("echo coproc qsub a.sh", False),
    # here-document bodies
    ("cat <<EOF\n$(qsub a.sh)\nEOF", True), ("cat <<'EOF'\n$(qsub a.sh)\nEOF", False),
    ('cat <<"EOF"\n$(qsub a.sh)\nEOF', False), ("cat <<\\EOF\n$(qsub a.sh)\nEOF", False),
    ('cat <<E"OF"\n$(qsub a.sh)\nEOF', False), ("cat <<EOF\ndon't $(qsub a.sh)\nEOF", True),
    ("cat <<EOF\n\\$(qsub a.sh)\nEOF", False), ("cat <<EOF\n`qsub a.sh`\nEOF", True),
    ("cat <<-EOF\n\t$(qsub a.sh)\n\tEOF", True), ("cat <<EOF\n$(qsub a.sh)", True),
    ("cat <<EOF\n${X:-$(qsub a.sh)}\nEOF", True), ("cat <<EOF\n\\\\$(qsub a.sh)\nEOF", True),
    ("cat <<EOF\nqsub a.sh\nEOF", False), ("cat <<EOF\n'$(qsub a.sh)'\nEOF", True),
    ('cat <<EOF\n"$(echo hi)" $(qsub a.sh)\nEOF', True), ("cat <<A <<B\n$(qsub a.sh)\nA\nx\nB", True),
    ("cat <<A <<'B'\nx\nA\n$(qsub a.sh)\nB", False), ("cat <<EOF$x\n$(qsub a.sh)\nEOF$x", True),
    ("cat <<EOF >/dev/null\n$(qsub a.sh)\nEOF", True), ("cat <<EOF\n$(cat <<'X'\nqsub\nX\n)\nEOF", False),
    ("cat <<EOF\n$((1+2)) qsub\nEOF", False), ("cat <<EOF\n#$(qsub a.sh)\nEOF", True),
    ("cat <<EOF\n\\\n$(qsub a.sh)\nEOF", True), ("cat <<EOF\r\n$(qsub a.sh)\r\nEOF\r\n", True),
]


@pytest.mark.parametrize("command,runs", _BASH_SAYS, ids=[repr(c)[:40] for c, _ in _BASH_SAYS])
def test_the_reading_agrees_with_bash(command, runs):
    from hpc_bridge.scheduler_ops import _submission

    for bodies in (False, True):
        sub = _submission(command, bodies=bodies)
        assert (sub.command if sub else None) == ("qsub" if runs else None), (command, bodies)


def _py_heredoc() -> str:
    return "python3 - <<'EOF'\n" + "\n".join(
        f"x{i} = {{'a': [{i}, '}}', \"{{\"], 'b': ')'}}  # $(not) `run` ${{x}}" for i in range(400)) + "\nEOF"


# The review's 35 hard-but-harmless commands (2026-12-08), and the forms that only MENTION a submit command
_HARMLESS = [
    _py_heredoc(),
    "awk -F'[{}]' '{ if ($1 ~ /qsub/) { print \"x\" } else { n[$2]++ } } END { for (k in n) print k, n[k] }' f",
    "echo '{\"a\": [1, {\"b\": \"}\"}], \"c\": \"$(x)\"}' | jq '.a[] | select(.b == \"}\")'",
    "sed -e 's|(\\(.*\\))|[\\1]|g; s#{#<#g' -e \"s/'/\\\"/g\" f",
    "echo \"oops", "echo 'oops", "echo `oops", "echo $(oops", "f() { echo", "echo hi )) }} ;; fi done esac",
    "declare -A m=([a]=1 [b]=2); arr=(1 2 3); echo ${arr[@]:1} ${!m[@]} ${#arr[@]}",
    "echo $(( (1+2)*3 )) $((x<<2)) $[1+1]", "cat <<< \"$(date) ${HOME}\"",
    "shopt -s extglob; ls !(*.o|*.a) @(x|y) +(z)", "[[ $x =~ ^(a|b)\\{2\\}$ ]] && echo m",
    "printf $'\\x00\\x01\\t\\'q\\''", "echo \x01\x02\x1b[31mred\x1b[0m\x7f", "echo a\x00b", "echo \udcff\udcfe",
    "echo 'é ü 日本    '", "echo a\r\necho b\r\n", "   \n\t  ", "", "# qsub x",
    "echo " + "(" * 20000, "{ " * 20000, "echo " + "$(" * 20000, "echo hi; " * 110000, "echo '" + "x" * 2_000_000 + "'",
    "".join(f"cat <<E{i}\n$(echo {i})\nE{i}\n" for i in range(2000)),
    "case $a in (x) case $b in y) echo;; esac;; *) :;; esac", "select x in a b; do break; done", "coproc cat",
    "time -p sleep 0", "function g() { local -n r=$1; r=(); }; g v",
    # mentions: a name in an argument, a quoted here-document's body, a $'…' string that is an argument
    "grep qsub log", "echo sbatch", "qsub --version", "man sbatch", "cat <<'EOF'\n$(qsub a.sh)\nqsub b.sh\nEOF",
    'cat > job.pbs <<"EOF"\n#PBS -q debug\nqsub next.pbs\n`sbatch x`\nEOF', "cat <<EOF\nrun qsub a.sh next\nEOF",
    "echo $'qsub a.sh'", "printf '%s\\n' $'\\x71sub' a.sh", "grep $'qsub' log", "echo coproc qsub",
]


@pytest.mark.parametrize("inside_job", [False, True], ids=["login", "node"])
async def test_harmless_commands_still_read_as_no_submit_at_the_doors(inside_job):
    """A guard: none of these is refused by a swarm's door (green before and after)."""
    from hpc_bridge import swarm_nodes

    for command in _HARMLESS:
        assert await swarm_nodes.hand_submit(command, inside_job=inside_job) is None, repr(command)[:80]


async def test_harmless_commands_that_mention_a_submit_still_run_at_the_login_door_in_a_swarm(tmp_path, monkeypatch):
    """A guard (green before and after), through the door: a mention, a quoted here-document's body and a `$'…'`
    argument run while a swarm is open."""
    w, _h = await _swarm(tmp_path, monkeypatch)
    (tmp_path / "log").write_text("qsub ran here\n")
    qsubs = len(_qsubs(w))
    for command, says in ((f"grep qsub {tmp_path}/log", "qsub ran here"), ("echo sbatch", "sbatch"),
                          ("cat <<'EOF'\n$(qsub a.sh)\nEOF", "$(qsub a.sh)"), ("echo $'qsub a.sh'", "qsub a.sh"),
                          ("cat <<EOF\nrun qsub a.sh next\nEOF", "run qsub a.sh next")):
        out = await _as(w.app, COORD, "run_shell", command=command, shape="login")
        assert out.phase == "complete" and says in out.stdout, (command, out)
    assert len(_qsubs(w)) == qsubs
