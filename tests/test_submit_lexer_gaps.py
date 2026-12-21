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

Review round 1 (of b168888), each written failing first against it, every form judged in bash 5.2 (`_BASH_SAYS_R1`):
a here-document's delimiter unquoted as bash unquotes it (`<<'E\\OF'` ends at `E\\OF`); an unquoted body's
backslash-newlines joined before its lines are read; a `$(…)` read to the `)` that closes it — past a here-document,
a comment, a `case` pattern or `$'\\''` inside it; a shell, `source` or `eval` reading its commands on stdin (a
here-document or here-string read; a pipe, not known here, refused at the doors as unreadable); the wrappers and
prefixes `builtin`, `env -S`, `flock`, `taskset`, `ionice`, `chrt`, `runuser`, `su -c`, `script -c` and `trap`; and,
the other way, `$$(`, an arithmetic `$(( … ))`, `"q\\sub"` and `coproc`/`!` where bash reads no keyword now read as
no submit.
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


@pytest.mark.slow
async def test_1_a_submit_nested_past_the_depth_limit_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in (_nested(7), _bash_c(7)):
        await _refused_at_every_door(w, h, command, *_TOO_DEEP_WORDS)


@pytest.mark.slow
async def test_2_a_submit_in_an_unquoted_here_document_body_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("cat <<EOF\n$(qsub a.sh)\nEOF", "cat > note <<-EOF\n\t`qsub a.sh`\n\tEOF",
                    "cat <<EOF\ndon't $(qsub a.sh)\nEOF"):
        await _refused_at_every_door(w, h, command, "`qsub`")


@pytest.mark.slow
async def test_3_an_ansi_c_quoted_submit_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("$'qsub' a.sh", "$'\\x71sub' a.sh", "$'\\161sub' a.sh", '$"qsub" a.sh'):
        await _refused_at_every_door(w, h, command, "`qsub`")


@pytest.mark.slow
async def test_4_a_submit_run_as_a_coprocess_is_refused_at_every_door(tmp_path, monkeypatch):
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("coproc qsub a.sh", "coproc SUB { qsub a.sh; }"):
        await _refused_at_every_door(w, h, command, "`qsub`")


# ================================================================================================================
# A command the reading cannot finish: refused at the doors, unchanged outside a swarm
# ================================================================================================================

@pytest.mark.slow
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


@pytest.mark.slow
@pytest.mark.parametrize("inside_job", [False, True], ids=["login", "node"])
async def test_harmless_commands_still_read_as_no_submit_at_the_doors(inside_job):
    """A guard: none of these is refused by a swarm's door (green before and after)."""
    from hpc_bridge import swarm_nodes

    for command in _HARMLESS:
        assert await swarm_nodes.hand_submit(command, inside_job=inside_job) is None, repr(command)[:80]


@pytest.mark.slow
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


# ================================================================================================================
# Review round 1 (of b168888): each form as bash 5.2 ran it, and as the reading reads it now
# ================================================================================================================

# (command, bash 5.2 ran qsub, the reading): "qsub"; None (no submit); "unread" (`Unanalysable`: refused at a swarm's
# doors, no advisory elsewhere). Judged in Debian bookworm's bash 5.2 with fake qsub/sbatch/salloc/srun first on PATH
# (`/tmp/fk`), each as `eval` and as `bash -c`. Bash ran it ⇒ never None; bash did not ⇒ never "qsub". 57 rows read
# otherwise on b168888.
_BASH_SAYS_R1: list[tuple[str, bool, str | None]] = [
    # a here-document's delimiter, its quotes removed as bash removes them
    ("cat <<'E\\OF'\nx\nE\\OF\nqsub a.sh", True, 'qsub'),
    ('cat <<"E\\OF"\nx\nE\\OF\nqsub a.sh', True, 'qsub'),
    ('cat <<E\\\\OF\nx\nE\\OF\nqsub a.sh', True, 'qsub'),
    ('cat <<"a\\"b"\nx\na"b\nqsub a.sh', True, 'qsub'),
    ('cat <<"a\\\\b"\nx\na\\b\nqsub a.sh', True, 'qsub'),
    ("cat <<'E\\OF'\n$(qsub a.sh)\nE\\OF", False, None),
    ('cat <<E\\\nOF\n$(qsub a.sh)\nEOF', True, 'qsub'),
    # an unquoted body's backslash-newlines are joined before its lines are read
    ('cat <<EOF\n$\\\n(qsub a.sh)\nEOF', True, 'qsub'),
    ('cat <<EOF\nE\\\nOF\nqsub a.sh', True, 'qsub'),
    ("cat <<'EOF'\nE\\\nOF\nqsub a.sh", False, None),
    ("cat <<'EOF'\n$\\\n(qsub a.sh)\nEOF", False, None),
    ('cat <<EOF\nx\\\\\nEOF\nqsub a.sh', True, 'qsub'),
    # a $(…) read to the ) that closes it: past a here-document, a comment, a case pattern, $'\''
    ("cat <<EOF\n$(cat <<'X'\n)\nX\nqsub a.sh)\nEOF", True, 'qsub'),
    ('cat <<EOF\n$(echo hi #)\nqsub a.sh)\nEOF', True, 'qsub'),
    ('cat <<EOF\n$(case x in x) qsub a.sh;; esac)\nEOF', True, 'qsub'),
    ('echo $(echo $\'\\\')\' ; qsub a.sh) "\'"', True, 'qsub'),
    ('echo $(case x in x) qsub a.sh;; esac)', True, 'qsub'),
    ('x=$(case $s in slurm) echo sbatch;; *) echo qsub;; esac); echo $x', False, None),
    ('msg=$(cat <<\'EOF\'\n1) first\n2) second\nEOF\n); echo "$msg"', False, None),
    ('echo $(echo hi # a comment (with parens\n)', False, None),
    # a shell, source or eval reading its commands on stdin: a here-document or here-string read; a pipe unread
    ("bash <<'EOF'\nqsub a.sh\nEOF", True, 'qsub'),
    ("sh -s -- arg <<'EOF'\nqsub a.sh\nEOF", True, 'qsub'),
    ("bash <<<'qsub a.sh'", True, 'qsub'),
    ('echo qsub a.sh | bash', True, 'unread'),
    ('echo qsub a.sh |\nbash', True, 'unread'),
    ("cat <<'EOF' | bash\nqsub a.sh\nEOF", True, 'qsub'),
    ("source /dev/stdin <<'EOF'\nqsub a.sh\nEOF", True, 'qsub'),
    (". /dev/stdin <<<'qsub a.sh'", True, 'qsub'),
    ('echo qsub a.sh | source /dev/stdin', True, 'unread'),
    ('bash -c "$(cat <<\'EOF\'\nqsub a.sh\nEOF\n)"', True, 'qsub'),
    ('eval "$(cat <<\'EOF\'\nqsub a.sh\nEOF\n)"', True, 'qsub'),
    ('echo qsub a.sh | eval "$(cat)"', True, 'unread'),
    ("bash <<'EOF'\necho qsub a.sh\nEOF", False, None),
    ("bash script.sh <<'EOF'\nqsub a.sh\nEOF", False, None),
    ("cat <<'EOF' | grep qsub\nqsub a.sh\nEOF", False, None),
    ("echo hi | bash -c 'cat'", False, None),
    ('eval "$(ssh-agent -s)" >/dev/null 2>&1; true', False, None),
    ('echo hi | bash', False, 'unread'),   # what a pipe gives a shell is not known here: refused at the doors
    ('x=$(cat <<\'EOF\'\nqsub a.sh\nEOF\n); echo "$x"', False, None),
    # wrappers, prefixes and the command lines some commands run
    ('builtin command qsub a.sh', True, 'qsub'),
    ('builtin exec qsub a.sh', True, 'qsub'),
    ('builtin eval qsub a.sh', True, 'qsub'),
    ('builtin echo qsub a.sh', False, None),
    ("env -S 'qsub a.sh'", True, 'qsub'),
    ("env -S'qsub a.sh'", True, 'qsub'),
    ("env --split-string='qsub a.sh'", True, 'qsub'),
    ("env -S 'X=1 qsub a.sh'", True, 'qsub'),
    ('flock /tmp/l qsub a.sh', True, 'qsub'),
    ('flock -w 5 /tmp/l qsub a.sh', True, 'qsub'),
    ("flock /tmp/l -c 'qsub a.sh'", True, 'qsub'),
    ('flock /tmp/l echo qsub', False, None),
    ('taskset 0x1 qsub a.sh', True, 'qsub'),
    ('taskset -c 0 qsub a.sh', True, 'qsub'),
    ('taskset -p 1', False, None),
    ('ionice -c3 qsub a.sh', True, 'qsub'),
    ('ionice -c 3 qsub a.sh', True, 'qsub'),
    ('chrt -o 0 qsub a.sh', True, 'qsub'),
    ("su -c 'qsub a.sh'", True, 'qsub'),
    ('runuser -u root -- /tmp/fk/qsub a.sh', True, 'qsub'),
    ("runuser root -c '/tmp/fk/qsub a.sh'", True, 'qsub'),
    ("script -qc 'qsub a.sh' /dev/null", True, 'qsub'),
    ("script -qc 'echo hi' /dev/null", False, None),
    ("trap 'qsub a.sh' EXIT", True, 'qsub'),
    ('trap - EXIT', False, None),
    ("trap 'echo qsub' EXIT", False, None),
    ("flock /tmp/l eval 'qsub a.sh'", False, None),   # a program wrapper cannot run a builtin
    ("nohup source /dev/stdin <<<'qsub a.sh'", False, None),
    # the other way: no submit where bash runs none
    ('cat <<EOF\n$$(qsub a.sh)\nEOF', False, None),
    ('cat <<EOF\n$(( qsub + 1 ))\nEOF', False, None),
    ('echo $(( qsub + 1 ))', False, None),
    ('echo $(( $(qsub a.sh) + 1 ))', True, 'qsub'),
    ('echo $((qsub a.sh) )', True, 'qsub'),
    ('$"q\\sub" a.sh', False, None),
    ('"q\\sub" a.sh', False, None),
    ('"qs\\\nub" a.sh', True, 'qsub'),
    ('coproc ! qsub a.sh; wait', False, None),
    ('coproc coproc qsub a.sh; wait', False, None),
    ('nohup coproc qsub a.sh', False, None),
    ('X=1 coproc qsub a.sh; wait', False, None),
    ('coproc NAME ! qsub a.sh; wait', False, None),
    ('! coproc qsub a.sh; wait', True, 'qsub'),
    ('coproc X=1 qsub a.sh; wait', True, 'qsub'),
    ('time coproc qsub a.sh; wait', True, 'qsub'),
    ('X=1 { qsub a.sh; }', False, None),
]


def _reading(command: str, bodies: bool) -> str | None:
    from hpc_bridge import scheduler_ops

    try:
        sub = scheduler_ops._submission(command, bodies=bodies)
    except getattr(scheduler_ops, "Unanalysable", ()):
        return "unread"
    return sub.command if sub else None


@pytest.mark.parametrize("command,ran,reading", _BASH_SAYS_R1, ids=[repr(c)[:40] for c, _r, _w in _BASH_SAYS_R1])
def test_r1_the_reading_agrees_with_bash(command, ran, reading):
    assert (reading is not None) if ran else (reading != "qsub"), "the table's own rule"
    for bodies in (False, True):
        assert _reading(command, bodies) == reading, (command, bodies)


@pytest.mark.slow
async def test_r1_a_shell_fed_its_commands_is_refused_at_every_door(tmp_path, monkeypatch):
    """A here-document or here-string is read as the shell's commands; a pipe is not known here, so the command is
    refused as unreadable, with words to write it more simply — never "no submit"."""
    w, h = await _swarm(tmp_path, monkeypatch)
    for command in ("bash <<'EOF'\nqsub a.sh\nEOF", "sh -s <<<'qsub a.sh'", "cat <<'EOF' | bash\nqsub a.sh\nEOF",
                    "eval \"$(cat <<'EOF'\nqsub a.sh\nEOF\n)\""):
        await _refused_at_every_door(w, h, command, "`qsub`")
    for command in ("echo qsub a.sh | bash", "printf 'qsub a.sh\\n' | sh -s"):
        await _refused_at_every_door(w, h, command, "could not read", "reads its commands from a pipe",
                                     "Write it more simply", "not piped into a shell")


async def test_r1_with_no_swarm_open_a_shell_fed_from_a_pipe_runs_as_before_with_no_advisory(tmp_path, monkeypatch):
    """A guard (green before and after): outside a swarm a command the reading cannot finish runs, with no advisory."""
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    out = await _call(w.app, "run_shell", agent=W1, command="echo 'echo piped' | bash", shape="login")
    assert out.phase == "complete" and "piped" in out.stdout, out
    assert "submitted a scheduler job" not in (out.notice or ""), out.notice


# ================================================================================================================
# Review round 2 (of 9fd6d72): each written failing first against it
# ================================================================================================================

# As `_BASH_SAYS_R1`, judged alike. Inside a `$(…)` bash 5.2 ends a here-document's body at a line that starts with
# its delimiter and has a `)` after it, and reads the rest of the line as commands — unless that rest starts with `;`,
# `&` or `|` (a syntax error: nothing runs), and only for the last here-document still to read. 14 rows read otherwise
# on 9fd6d72.
_BASH_SAYS_R2: list[tuple[str, bool, str | None]] = [
    # a here-document ending `EOF)` inside $(…): the body ends, the $( closes, the commands after it are read
    ('x=$(cat <<EOF\nhi\nEOF)\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOF); qsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOF) && qsub a.sh', True, 'qsub'),
    ("x=$(cat <<'EOF'\nhi\nEOF)\nqsub a.sh", True, 'qsub'),
    ('x=$(cat <<-EOF\n\thi\n\tEOF)\nqsub a.sh', True, 'qsub'),
    ('x="$(cat <<EOF\nhi\nEOF)"\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOF )\nqsub a.sh', True, 'qsub'),
    ('echo $(echo $(cat <<EOF\nhi\nEOF))\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOFX)\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOFqsub a.sh)', True, 'qsub'),
    ('x=$( (cat <<EOF\nhi\nEOF) )\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOF #)\n)\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEOF;)\nqsub a.sh', False, None),
    ('x=$(cat <<EOF\nhi\nEOF ;)\nqsub a.sh', False, None),
    ('x=$(cat <<EOF\nhi\nEOF && qsub a.sh)', False, None),
    ('x=$(cat <<EOF\nhi\nEOFX\nqsub a.sh\n)', False, None),
    ('x=$(cat <<A <<B\nhi\nA)\nqsub a.sh', False, None),
    ('cat <<EOF\nhi\nEOF)\nqsub a.sh', False, None),
    ('x=$(cat <<EOF\nhi\nEOF)\necho done', False, None),
    # `$((`: arithmetic only when its inner ( closes right before the ) that ends it
    ('echo $((echo hi) ) ; qsub a.sh', True, 'qsub'),
    ('echo $((1+2)) ; qsub a.sh', True, 'qsub'),
    ('echo $(( qsub + 1 ))', False, None),
    ('echo $(( $(qsub a.sh) + 1 ))', True, 'qsub'),
    ('echo $(( x<<2 )); qsub a.sh', True, 'qsub'),
    ('echo $((cd /tmp; qsub a.sh))', False, None),
    ('echo $((16#ff)) ; qsub a.sh', True, 'qsub'),
    # xargs: the lines piped to it are arguments, and the command it runs reads no pipe — but a `-c` it leaves open
    # takes its command line from them
    ('ls *.sh | xargs -n1 bash', False, None),
    ("find . -name 'run_*.sh' -print0 | xargs -0 -n1 sh", False, None),
    ('echo a.sh | xargs qsub', True, 'qsub'),
    ('echo qsub a.sh | xargs -0 bash -c', True, 'unread'),
    ("xargs -0 bash -c <<<'qsub a.sh'", True, 'qsub'),
    ('echo qsub a.sh | bash', True, 'unread'),
]


@pytest.mark.parametrize("command,ran,reading", _BASH_SAYS_R2, ids=[repr(c)[:40] for c, _r, _w in _BASH_SAYS_R2])
def test_r2_the_reading_agrees_with_bash(command, ran, reading):
    assert (reading is not None) if ran else (reading != "qsub"), "the table's own rule"
    for bodies in (False, True):
        assert _reading(command, bodies) == reading, (command, bodies)


def test_r2_a_dollar_double_paren_that_is_not_arithmetic_is_read_once():
    """Linear on `$((` that is a subshell, not arithmetic: the parenthesis count that tells them apart stops where the
    lexer found the end. Before, each `$((` counted on past comments and here-document bodies to the end of the text,
    and the next did it again: ~10 s for each of the first two shapes on 9fd6d72."""
    import time

    from hpc_bridge import scheduler_ops

    for cmd in ("echo " + "$((#((\n) ) " * 5_000, "echo " + "$((cat <<X\n((\nX\n) ) " * 5_000,
                "cat <<EOF\n" + "$((#((\n) ) " * 5_000 + "\nEOF", "echo " + "$((case x in x) :;; esac;(( ) ) " * 5_000):
        t0 = time.perf_counter()
        try:
            scheduler_ops._submission(cmd, bodies=True)
        except getattr(scheduler_ops, "Unanalysable", ()):   # the last shape nests past the limit: said, not raced
            pass
        assert time.perf_counter() - t0 < 2.0, cmd[:40]


def test_r3_the_reading_stays_linear_on_arithmetic_and_nested_double_parens():
    """A guard (green on ba91c3c too): `$((` is told apart by the count and the `$(` reading run side by side, each to
    a doubling budget — linear on shifts and newlines in arithmetic and on nested `$((` ladders."""
    import time

    from hpc_bridge import scheduler_ops

    for cmd in ("echo " + "$(( 1 <<y\n ))\n" * 10_000, "echo " + "$(( 1 + " * 5_000 + "1" + " ))" * 5_000,
                "echo " + "$((echo " * 5_000 + "x" + ") )" * 5_000, "echo " + "$(( (a+b) * c )) " * 10_000):
        t0 = time.perf_counter()
        try:
            scheduler_ops._submission(cmd, bodies=True)
        except getattr(scheduler_ops, "Unanalysable", ()):   # the ladders nest past the limit: said, not raced
            pass
        assert time.perf_counter() - t0 < 2.0, cmd[:40]


@pytest.mark.slow
async def test_r2_a_script_run_through_xargs_runs_at_the_login_door_in_a_swarm(tmp_path, monkeypatch):
    """`ls run_*.sh | xargs -n1 bash`: the piped lines are xargs's arguments; the shell reads a script file, never
    the pipe. Not refused (it was, as unreadable, on 9fd6d72)."""
    w, _h = await _swarm(tmp_path, monkeypatch)
    (tmp_path / "run_a.sh").write_text("echo ran-a\n")
    out = await _as(w.app, COORD, "run_shell", command=f"ls {tmp_path}/run_*.sh | xargs -n1 bash", shape="login")
    assert out.phase == "complete" and "ran-a" in out.stdout, out


# ================================================================================================================
# Review round 3 (of ba91c3c): each written failing first against it
# ================================================================================================================

# As `_BASH_SAYS_R1`, judged alike. Arithmetic text is read as bash reads it, like double-quoted text: `<<` there is a
# shift (with a newline after it, no here-document), and `'…'` hides no `$(…)`. 12 rows read otherwise on ba91c3c.
_BASH_SAYS_R3: list[tuple[str, bool, str | None]] = [
    # arithmetic, told apart before it is lexed as commands
    ('mask=$(( (1 << bits)\n - 1 ))\nqsub a.sh', True, 'qsub'),
    ('echo $(( 1 <<y\n ))\nqsub a.sh', True, 'qsub'),
    ('echo $((\n1 <<n\n))\nqsub a.sh', True, 'qsub'),
    ("echo $(( '$(qsub a.sh)' ))", True, 'qsub'),
    ("echo $(( 1 + '$(qsub a.sh)' ))", True, 'qsub'),
    ('echo "$(( \'$(qsub a.sh)\' ))"', True, 'qsub'),
    ("cat <<EOF\n$(( '$(qsub a.sh)' ))\nEOF", True, 'qsub'),
    ("echo $(( 1 <<'E'\n$(qsub a.sh)\nE\n ))", True, 'qsub'),
    ('x="$(( cat <<\'EOF\'\n$(qsub a.sh)\nEOF\n ))"', True, 'qsub'),
    ('echo $(( 1 << 2 )); qsub a.sh', True, 'qsub'),
    ('echo $(( (1+2) * 3 ))', False, None),
    ('echo $(( qsub + 1 ))', False, None),
    ("echo $(( '1' ))", False, None),
    # a $( holding a subshell, as before
    ('echo $((echo hi) ) ; qsub a.sh', True, 'qsub'),
    ('echo $((qsub a.sh) )', True, 'qsub'),
    # the `EOF)` rule on lines a backslash-newline joins
    ('x=$(cat <<EOF\nhi\nE\\\nOF)\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nEO\\\nF )\nqsub a.sh', True, 'qsub'),
    ('x=$(cat <<EOF\nhi\nE\\\nOF;)\nqsub a.sh', False, None),
    # an xargs run by an xargs: the command line still comes from the first one's pipe
    ("echo 'qsub a.sh' | xargs -0 xargs bash -c", True, 'unread'),
    ("echo 'qsub a.sh' | xargs -0 bash -c", True, 'unread'),
    ('echo a.sh | xargs xargs qsub', True, 'qsub'),
    ('ls *.sh | xargs xargs -n1 bash', False, None),
]


@pytest.mark.parametrize("command,ran,reading", _BASH_SAYS_R3, ids=[repr(c)[:40] for c, _r, _w in _BASH_SAYS_R3])
def test_r3_the_reading_agrees_with_bash(command, ran, reading):
    assert (reading is not None) if ran else (reading != "qsub"), "the table's own rule"
    for bodies in (False, True):
        assert _reading(command, bodies) == reading, (command, bodies)


# ================================================================================================================
# Review round 4 (of 3ef5842): each written failing first against it
# ================================================================================================================

_PAD = "x" * 200   # past 3ef5842's first race budgets
# As `_BASH_SAYS_R1`, judged alike. Inside double quotes and in an unquoted here-document's body, bash's count of a
# `$((`'s parentheses knows comments: a `#` hides the `))` there, and the `$((` is a `$(` holding a subshell, whose
# commands run. Unquoted, its count does not (arithmetic, then a bad substitution). 7 rows read otherwise on 3ef5842.
_BASH_SAYS_R4: list[tuple[str, bool, str | None]] = [
    ('echo "$(( : #((\nqsub a.sh\n) ) ))"', True, 'qsub'),
    ('x="$(( echo hi # ))\nqsub a.sh\n) )"', True, 'qsub'),
    ('x="$(( : # comment ))\nqsub a.sh\n) )"', True, 'qsub'),
    ('x="$(( : #\nqsub a.sh\n) )"', True, 'qsub'),
    ('cat <<EOF\n$(( : # ))\nqsub a.sh\n) )\nEOF', True, 'qsub'),
    ('cat <<EOF\n$(( echo hi # ))\nqsub a.sh\n) )\nEOF', True, 'qsub'),
    ('x="$(( echo ' + _PAD + ' # ))\nqsub a.sh\n) )"', True, 'qsub'),
    ('cat <<EOF\n$(( echo ' + _PAD + ' # ))\nqsub a.sh\n) )\nEOF', True, 'qsub'),
    ('x=$(( echo hi # ))\nqsub a.sh\n) )', True, 'qsub'),   # unquoted: arithmetic, then the next line runs
    ('echo "$(( 1 + 2 ))"; qsub a.sh', True, 'qsub'),
    ('cat <<EOF\n$(( 16#ff ))\nEOF\nqsub a.sh', True, 'qsub'),
    ('echo "$(( $# + 1 ))"; qsub a.sh', True, 'qsub'),
    ('echo "$(( \'$(qsub a.sh)\' ))"', True, 'qsub'),
    ('mask=$(( (1 << bits)\n - 1 ))\nqsub a.sh', True, 'qsub'),
    ('echo $((cat<<A\n$((cat<<B\n' + 'a' * 300 + '\nB\n) )\nA\n) ); qsub a.sh', True, 'qsub'),
    ('echo $((cat<<A\n$((cat<<B\nqsub a.sh\nB\n) )\nA\n) )', False, None),
]


@pytest.mark.parametrize("command,ran,reading", _BASH_SAYS_R4, ids=[repr(c)[:40] for c, _r, _w in _BASH_SAYS_R4])
def test_r4_the_reading_agrees_with_bash(command, ran, reading):
    assert (reading is not None) if ran else (reading != "qsub"), "the table's own rule"
    for bodies in (False, True):
        assert _reading(command, bodies) == reading, (command, bodies)


def _nested_heredocs(levels: int, core: str) -> str:
    for k in range(levels):
        d = chr(ord("A") + k)
        core = f"$((cat<<{d}\n{core}\n{d}\n) )"
    return "echo " + core


def test_r4_nested_double_paren_here_documents_are_read_in_linear_time():
    """`$((cat<<A` … nested in each other's bodies to the depth limit, around one long line or many short ones: each
    `$((` is decided once, by bash's count (whose pairs are kept), so nesting adds, never multiplies. On 3ef5842 the
    race re-ran inner races in every outer attempt: 29–38 s for 6 levels around 5 KB."""
    import time

    from hpc_bridge.scheduler_ops import _submission

    for core in ("a" * 5_000, "\n".join(["a" * 49] * 100), "a" * 100_000):
        for levels in (4, 6):
            t0 = time.perf_counter()
            _submission(_nested_heredocs(levels, core), bodies=True)
            assert time.perf_counter() - t0 < 2.0, (levels, len(core))
