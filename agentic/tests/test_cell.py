"""Hermetic: one cell (`python -m agentic run`, cli/cell.py). Most tests run the command itself, as the suite does, in a
checkout of their own with a stub `docker` and `uv` on PATH that write down how they were called. The rest call its
functions, with the waits stubbed. No image, no container, no model."""
from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
import types
from collections.abc import Iterator
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

from agentic import __main__ as command_line
from agentic.cli import cell
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import targets
from agentic.tests._support import AGENTIC

LOGIN = "synthetic-login-value"   # must reach the jail, and be seen nowhere else

# `docker run --rm` is the jail; `run -d` is the exchange or the network holder; `exec` is a readiness check, the admin
# channel or a helper's look at a node. STUB_DOCKER and STUB_JAIL are a test's own lines of bash.
_DOCKER = r'''#!/usr/bin/env bash
{ printf '%s\x1f' "$@" | tr '\n' ' '; printf '\n'; } > "$STUB_DIR/call.$$"
cat "$STUB_DIR/call.$$" >> "$STUB_DIR/docker.calls"   # in one write: the cell and its helpers call at the same time
eval "${STUB_DOCKER:-}"
case "$1 $2" in
  "image inspect") echo sha256:stub ;;
  "inspect -f") echo 172.30.0.9 ;;
  "run --rm") env > "$STUB_DIR/jail.env"; ls -A "$RUNS" > "$STUB_DIR/jail.runs"
              eval "${STUB_JAIL:-}"; exit "${STUB_JAIL_RC:-0}" ;;
  "exec "*) echo "HPCB_NOW 1792105000" ;;
esac
exit 0
'''
_UV = r'''#!/usr/bin/env bash
{ printf '%s\x1f' "$@"; printf '\n'; } >> "$STUB_DIR/uv.calls"
env > "$STUB_DIR/uv.env"
case "$*" in *get_access_token*) printf '%s\n' "${STUB_MINTED-minted-value}"; exit 0 ;; esac
exit "${STUB_UV_RC:-0}"
'''


@dataclass
class Ran:
    """What one cell did."""

    rc: int
    out: str
    calls: list[str]          # each `docker` call, as one line
    jail: list[str]           # the jail's own `docker run`, word by word; [] when it was never launched
    uv: list[list[str]]       # each `uv` call
    jail_env: str             # what the jail's docker client had in its environment
    beside: list[str]         # what lay in the runs folder while the jail ran
    left: list[str]           # and after the cell

    def option(self, flag: str) -> list[str]:
        """The values the jail was given for a `docker run` option."""
        return [value for name, value in zip(self.jail, self.jail[1:], strict=False) if name == flag]

    def order(self, *starts: str) -> list[int]:
        """Where in the docker calls the first one that starts so is, for each."""
        return [next(i for i, call in enumerate(self.calls) if call.startswith(start)) for start in starts]


class Checkout:
    """A checkout in a folder with a space in its name: this one's code, scenarios of the test's own, and no .env."""

    def __init__(self, tmp: Path) -> None:
        self.tmp, self.root = tmp, tmp / "a repo"
        self.started: list[subprocess.Popen[str]] = []
        self.agentic = self.root / "agentic"
        self.runs = self.agentic / "runs"
        (self.agentic / "scenarios").mkdir(parents=True)
        (self.agentic / "scenarios" / "__init__.py").touch()
        (self.agentic / "cli").mkdir()
        for file in ("__init__.py", "__main__.py", "cli/__init__.py", "cli/cell.py"):   # copies: a cell finds its checkout from its own file
            (self.agentic / file).write_text((AGENTIC / file).read_text())
        for folder in ("harness", "fakecluster"):
            (self.agentic / folder).symlink_to(AGENTIC / folder)
        (tmp / "bin").mkdir()
        for name, text in (("docker", _DOCKER), ("uv", _UV)):
            (tmp / "bin" / name).write_text(text)
            (tmp / "bin" / name).chmod(0o755)
        self.key = tmp / "a key"
        self.key.write_text("not a key\n")
        self.scenario()

    def scenario(self, source: str = "", name: str = "a_cell") -> None:
        (self.agentic / "scenarios" / f"{name}.py").write_text('PROMPT = "x"\n' + source)

    def start(self, *args: str, **env: str | None) -> subprocess.Popen[str]:
        """`env` None: that variable is not set. The fixture ends a cell that a failed test left running."""
        given = {"PATH": f"{self.tmp / 'bin'}:{os.environ['PATH']}", "HOME": str(self.tmp), "STUB_DIR": str(self.tmp),
                 "RUNS": str(self.runs), "PYTHONPATH": str(self.root), "PYTHONSAFEPATH": "1", "PYTHONDONTWRITEBYTECODE": "1",
                 "HPCB_TARGET": "fake", "HPCB_OPERATOR": "script", "HPCB_RUNID": "r1", "HPCB_SKIP_BUILD": "1",
                 "HPCB_TEST_SSH_KEY": str(self.key), **env}
        process = subprocess.Popen([sys.executable, "-m", "agentic", "run", *(args or ("a_cell",))], cwd=self.tmp, text=True,
                                   env={k: v for k, v in given.items() if v is not None}, start_new_session=True,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.started.append(process)
        return process

    def end(self, process: subprocess.Popen[str]) -> Ran:
        out, _ = process.communicate(timeout=120)

        def lines(name: str) -> list[str]:
            file = self.tmp / name
            return file.read_text().splitlines() if file.exists() else []

        calls = [line.split("\x1f")[:-1] for line in lines("docker.calls")]
        jails = [call for call in calls if call[:2] == ["run", "--rm"]]
        assert len(jails) <= 1, jails
        return Ran(rc=process.returncode, out=out, calls=[" ".join(call) for call in calls], jail=[*jails, []][0],
                   uv=[line.split("\x1f")[:-1] for line in lines("uv.calls")], jail_env="\n".join(lines("jail.env")),
                   beside=lines("jail.runs"), left=sorted(p.name for p in self.runs.iterdir()) if self.runs.exists() else [])

    def run(self, *args: str, **env: str | None) -> Ran:
        return self.end(self.start(*args, **env))

    def seen(self, name: str) -> Path:
        """Wait for a file a stub writes."""
        file, end = self.tmp / name, time.monotonic() + 60
        while not file.exists():
            assert time.monotonic() < end, f"no {name}"
            time.sleep(0.05)
        return file


@pytest.fixture
def checkout(tmp_path: Path) -> Iterator[Checkout]:
    made = Checkout(tmp_path)
    yield made
    for process in made.started:
        if process.poll() is None:
            process.terminate()   # it ends its jail, which has a process group of its own
            try:
                process.communicate(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()


def _config(**over) -> cell.CellConfig:
    """A settled cell on the fake cluster's default profile. `spec` and `target` may be dicts of what differs."""
    spec = over.pop("spec", {})
    target = replace(targets.get("fake"), **over.pop("target", {}))
    settled = {"scenario": "x", "spec": ScenarioSpec(name="x", **spec), "operator": "script", "target": target,
               "target_name": "fake", "user": "hpcbridge-test", "key": "/k", "runid": "r1", "cluster_network": "net"}
    return cell.CellConfig(**{**settled, **over})


def _nothing_started(ran: Ran) -> bool:
    """Only looks at what is there: no container, no command on the cluster, no file."""
    return not ran.jail and not ran.left and all(c.startswith(("ps ", "inspect ", "network ls")) for c in ran.calls)


# ---- agentic/.env ------------------------------------------------------------------------------------------------------

def test_the_env_file_fills_only_what_the_caller_left_open(tmp_path):
    file = tmp_path / ".env"
    file.write_text("# a comment\n\nHPCB_TEST_SSH_USER=from-file\nHPCB_FAKE_PROFILE=site\nEMPTY_HERE=from-file\n"
                    "PLAIN=a b $HOME \"q\" # x\nWITH_EQUALS=k=v\n")
    env = {"HPCB_FAKE_PROFILE": "pbs", "EMPTY_HERE": ""}
    cell.load_env_file(file, env)
    assert env == {"HPCB_FAKE_PROFILE": "pbs", "EMPTY_HERE": "",              # the caller wins, with an empty value too
                   "HPCB_TEST_SSH_USER": "from-file", "PLAIN": 'a b $HOME "q" # x', "WITH_EQUALS": "k=v"}   # as it stands
    cell.load_env_file(tmp_path / "none", env)


def test_the_env_file_never_sets_what_belongs_to_one_cell(tmp_path):
    """A line left over in it ablated, or relabelled, every cell of a matrix."""
    file = tmp_path / ".env"
    file.write_text("".join(f"{name}=1\n" for name in sorted(cell.PER_CELL)))
    env: dict[str, str] = {}
    cell.load_env_file(file, env)
    assert not env and {"HPCB_MODEL", "HPCB_EFFORT", "HPCB_PERSONA", "HPCB_NO_SKILL", "HPCB_RUNID"} == cell.PER_CELL


def test_a_line_that_is_no_setting_is_refused_by_its_number_alone(tmp_path, capsys):
    file = tmp_path / ".env"
    for line in (f"CLAUDE_CODE_OAUTH_TOKEN {LOGIN}", LOGIN.replace("-", "_")):   # a bare word may be the login itself
        file.write_text(f"A=1\n{line}\n")
        with pytest.raises(SystemExit) as stop:
            cell.load_env_file(file, {})
        out = capsys.readouterr().out
        assert stop.value.code == 1 and "line 2: not NAME=value" in out and line not in out and LOGIN not in out


def test_a_cell_reads_the_checkouts_env_file(checkout):
    (checkout.agentic / ".env").write_text(f"CLAUDE_CODE_OAUTH_TOKEN={LOGIN}\nHPCB_TEST_SSH_USER=hpcbridge-test-07\n")
    ran = checkout.run(HPCB_OPERATOR="claude")
    assert ran.rc == 0 and "HPC_BRIDGE_SSH_USER=hpcbridge-test-07" in ran.jail, ran.out
    assert f"CLAUDE_CODE_OAUTH_TOKEN={LOGIN}" in ran.jail_env


def test_a_real_facility_is_never_the_env_files_choice(checkout):
    """What a command may spend on a real machine is on that command, not left over in a file."""
    (checkout.agentic / ".env").write_text("HPCB_TARGET=facility:crux\n")
    ran = checkout.run(HPCB_TARGET=None)
    assert ran.rc == 2 and "python -m agentic run --target facility:<id>" in ran.out and not ran.calls and not ran.left, ran.out


# ---- the model's login -------------------------------------------------------------------------------------------------

def test_the_subscription_goes_in_by_name_with_the_api_key_empty_beside_it(checkout):
    """The API key silently wins over the subscription, and bills."""
    ran = checkout.run(HPCB_OPERATOR="claude", CLAUDE_CODE_OAUTH_TOKEN=LOGIN, ANTHROPIC_API_KEY="other-login")
    assert ran.rc == 0 and "auth: Claude subscription" in ran.out, ran.out
    assert {"CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY="} <= set(ran.option("-e"))
    assert "ANTHROPIC_API_KEY" not in ran.option("-e")
    assert f"CLAUDE_CODE_OAUTH_TOKEN={LOGIN}" in ran.jail_env and LOGIN not in ran.out + "".join(ran.calls)
    assert not ran.uv and not any(e.startswith("HPCB_OPERATOR") for e in ran.option("-e"))   # no probe; the jail's default


def test_an_api_key_is_used_when_there_is_no_subscription(checkout):
    ran = checkout.run(HPCB_OPERATOR=None, ANTHROPIC_API_KEY=LOGIN)
    assert ran.rc == 0 and "billed as API credits" in ran.out, ran.out
    assert "ANTHROPIC_API_KEY" in ran.option("-e") and LOGIN not in ran.out + "".join(ran.calls)


def test_the_claude_operator_without_a_login_is_refused(checkout):
    ran = checkout.run(HPCB_OPERATOR="claude")
    assert ran.rc == 1 and "ERROR: set CLAUDE_CODE_OAUTH_TOKEN" in ran.out and _nothing_started(ran)


def test_the_script_operator_needs_no_login_and_no_probe(checkout):
    ran = checkout.run(CLAUDE_CODE_OAUTH_TOKEN=LOGIN, HPCB_SCRIPT_TIMEOUT_S="9")
    assert ran.rc == 0 and "no model, no auth needed" in ran.out and not ran.uv, ran.out
    assert ran.jail[-3:] == ["a_cell", "--operator", "script"] and "HPCB_OPERATOR=script" in ran.option("-e")
    assert "HPCB_SCRIPT_TIMEOUT_S" in ran.option("-e")
    assert not {"CLAUDE_CODE_OAUTH_TOKEN", "ALCF_INFERENCE_TOKEN"} & set(ran.option("-e"))


@pytest.mark.parametrize("operator", ["hermes", "claude-acp", "pii"])
def test_an_operator_it_does_not_know_is_refused(checkout, operator):
    """A retired or mistyped HPCB_OPERATOR never reached the jail, which then drove the cell with its default: Claude, on
    the maintainer's subscription. Refused before anything is asked or launched."""
    ran = checkout.run(HPCB_OPERATOR=operator, CLAUDE_CODE_OAUTH_TOKEN=LOGIN)
    assert ran.rc == 2 and f"RESULT: SETUP FAILED — unknown operator '{operator}'" in ran.out
    assert not ran.uv and not ran.calls


ALCF = {"ALCF_INFERENCE_TOKEN", "HPCB_ALCF_BASE_URL", "HPCB_ALCF_MODEL"}   # what the jail is given, by name


def test_a_free_operators_bearer_is_minted_on_the_host_and_handed_on_by_name(checkout):
    ran = checkout.run(HPCB_OPERATOR="pi", STUB_MINTED=LOGIN)
    assert ran.rc == 0 and "human-sim: the ALCF model" in ran.out, ran.out   # no Claude login: it plays the user as well
    mint, probe = ran.uv
    assert mint[-2:] == [str(checkout.agentic / "harness/operators/inference_auth_token.py"), "get_access_token"]
    assert "agentic.harness.operators.alcf_probe" in probe
    assert set(ran.option("-e")) >= ALCF
    for line in (f"ALCF_INFERENCE_TOKEN={LOGIN}", f"HPCB_ALCF_BASE_URL={cell.ALCF_BASE_URL}",
                 f"HPCB_ALCF_MODEL={cell.ALCF_MODEL}"):
        assert line in ran.jail_env and line in (checkout.tmp / "uv.env").read_text()
    assert LOGIN not in ran.out + "".join(ran.calls) + str(ran.uv)


def test_a_free_operator_gets_the_simulated_users_login_too(checkout):
    ran = checkout.run(HPCB_OPERATOR="codex", ALCF_INFERENCE_TOKEN="given", CLAUDE_CODE_OAUTH_TOKEN=LOGIN)
    assert ran.rc == 0 and "human-sim: Claude subscription token forwarded" in ran.out, ran.out
    assert {"CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY="} <= set(ran.option("-e"))
    assert len(ran.uv) == 1 and "ALCF_INFERENCE_TOKEN=given" in ran.jail_env   # one given is used: nothing is minted


def test_an_alcf_cell_is_free_whoever_has_a_claude_login(checkout):
    """The `alcf` operator talks to a simulated user. A Claude login in .env must not make that user a paid one unasked."""
    ran = checkout.run(HPCB_OPERATOR="alcf", STUB_MINTED=LOGIN, CLAUDE_CODE_OAUTH_TOKEN="a-claude-login",
                       HPCB_CLI_TURN_TIMEOUT_S="9")
    given = set(ran.option("-e"))
    assert ran.rc == 0 and "human-sim: the ALCF model" in ran.out, ran.out
    assert given >= {"HPCB_OPERATOR=alcf", "HPCB_CLI_TURN_TIMEOUT_S", *ALCF} and "CLAUDE_CODE_OAUTH_TOKEN" not in given
    assert ran.jail[-3:] == ["a_cell", "--operator", "alcf"]
    assert f"ALCF_INFERENCE_TOKEN={LOGIN}" in ran.jail_env and LOGIN not in ran.out + "".join(ran.calls) + str(ran.uv)


def test_an_alcf_cells_user_is_claude_when_that_is_asked_for(checkout):
    ran = checkout.run(HPCB_OPERATOR="alcf", HPCB_SIM_BACKEND="claude", ALCF_INFERENCE_TOKEN="given",
                       CLAUDE_CODE_OAUTH_TOKEN=LOGIN)
    assert ran.rc == 0 and "human-sim: Claude subscription token forwarded" in ran.out, ran.out
    assert set(ran.option("-e")) >= {"CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY=", "HPCB_SIM_BACKEND", *ALCF}


@pytest.mark.parametrize("backend", ["ALCF", "haiku"])
@pytest.mark.parametrize("operator", ["alcf", "claude", "pi"])
def test_an_unknown_model_for_the_user_is_refused(checkout, operator, backend):
    """Read as "not alcf", a typing error put the Claude login into a free cell."""
    ran = checkout.run(HPCB_OPERATOR=operator, HPCB_SIM_BACKEND=backend, ALCF_INFERENCE_TOKEN="given",
                       CLAUDE_CODE_OAUTH_TOKEN=LOGIN)
    assert ran.rc == 2 and _nothing_started(ran) and not ran.uv, ran.out
    assert f"HPCB_SIM_BACKEND='{backend}'" in ran.out and "set it to alcf or claude" in ran.out and LOGIN not in ran.out


def test_a_free_cell_with_nobody_to_play_its_user_says_so(checkout):
    ran = checkout.run(HPCB_OPERATOR="codex", HPCB_SIM_BACKEND="claude", ALCF_INFERENCE_TOKEN="given")
    assert ran.rc == 0 and "note: HPCB_SIM_BACKEND=claude needs CLAUDE_CODE_OAUTH_TOKEN" in ran.out, ran.out
    assert "human-sim:" not in ran.out and "CLAUDE_CODE_OAUTH_TOKEN" not in ran.option("-e")


@pytest.mark.parametrize("login", ["CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY"])
def test_a_claude_cells_user_can_be_the_alcf_model(checkout, login):
    """It then needs both logins. The bearer is minted, handed on and asked about first, as in a free operator's cell."""
    ran = checkout.run(HPCB_OPERATOR="claude", HPCB_SIM_BACKEND="alcf", STUB_MINTED=LOGIN, **{login: "a-claude-login"},
                       HPCB_ALCF_BASE_URL="http://host.docker.internal:1/v1")
    assert ran.rc == 0 and "human-sim: the ALCF model (HPCB_SIM_BACKEND=alcf)" in ran.out, ran.out
    mint, probe = ran.uv
    assert mint[-1] == "get_access_token" and "--no-stream" in probe and probe[probe.index("--operator") + 1] == "claude"
    assert set(ran.option("-e")) >= {login, "HPCB_SIM_BACKEND", *ALCF}
    assert f"ALCF_INFERENCE_TOKEN={LOGIN}" in ran.jail_env and f"HPCB_ALCF_MODEL={cell.ALCF_MODEL}" in ran.jail_env
    assert "--add-host=host.docker.internal:host-gateway" in ran.jail
    seen = ran.out + "".join(ran.calls) + str(ran.uv)
    assert LOGIN not in seen and "a-claude-login" not in seen


def test_a_claude_cell_whose_user_does_not_answer_is_not_launched(checkout):
    ran = checkout.run(HPCB_OPERATOR="claude", HPCB_SIM_BACKEND="alcf", ALCF_INFERENCE_TOKEN="given",
                       CLAUDE_CODE_OAUTH_TOKEN=LOGIN, STUB_UV_RC="4")
    assert ran.rc == 4 and _nothing_started(ran), ran.out


@pytest.mark.parametrize("backend", [None, "claude"])
def test_a_claude_cell_asks_alcf_nothing_by_itself(checkout, backend):
    ran = checkout.run(HPCB_OPERATOR="claude", HPCB_SIM_BACKEND=backend, CLAUDE_CODE_OAUTH_TOKEN=LOGIN,
                       ALCF_INFERENCE_TOKEN="given", HPCB_ALCF_BASE_URL="http://host.docker.internal:1/v1")
    assert ran.rc == 0 and not ran.uv and not ALCF & set(ran.option("-e")), ran.out
    assert "--add-host=host.docker.internal:host-gateway" not in ran.jail


def test_a_bearer_that_cannot_be_minted_ends_the_cell(checkout):
    ran = checkout.run(HPCB_OPERATOR="pi", STUB_MINTED="")
    assert ran.rc == 1 and "could not mint an ALCF inference token" in ran.out and _nothing_started(ran)


def test_a_keyless_endpoint_never_gets_the_alcf_bearer(checkout):
    ran = checkout.run(HPCB_OPERATOR="pi", HPCB_ALCF_NO_AUTH="1", ALCF_INFERENCE_TOKEN=LOGIN, HPCB_ALCF_MODEL="m",
                       HPCB_ALCF_BASE_URL="http://host.docker.internal:1/v1", HPCB_BENCHMARK_MODE="1")
    assert ran.rc == 0 and len(ran.uv) == 1, ran.out                          # the probe alone
    assert "ALCF_INFERENCE_TOKEN=no-auth" in ran.jail_env and LOGIN not in ran.jail_env
    assert "--add-host=host.docker.internal:host-gateway" in ran.jail         # the route to a tunnel on this host
    assert "HPCB_BENCHMARK_MODE" in ran.option("-e")                          # how the graders score a benchmark run


def test_a_keyless_endpoint_must_be_named(checkout):
    ran = checkout.run(HPCB_OPERATOR="pi", HPCB_ALCF_NO_AUTH="1")
    assert ran.rc == 1 and "HPCB_ALCF_NO_AUTH=1 needs HPCB_ALCF_BASE_URL" in ran.out and not ran.uv


def test_agy_gets_the_gemini_key_by_name_and_nothing_of_alcfs(checkout):
    ran = checkout.run(HPCB_OPERATOR="agy", GEMINI_API_KEY=LOGIN, HPCB_GEMINI_MODEL="gemini-x", HPCB_BENCHMARK_MODE="1",
                       CLAUDE_CODE_OAUTH_TOKEN="another-login", ALCF_INFERENCE_TOKEN="a-third",
                       HPCB_ALCF_BASE_URL="http://host.docker.internal:1/v1", HPCB_ALCF_MODEL="m")
    assert ran.rc == 0 and "operator: agy (the Gemini API) — billed" in ran.out, ran.out
    assert not ran.uv                                                          # no bearer minted, no ALCF probe
    given = ran.option("-e")
    assert {"HPCB_OPERATOR=agy", "GEMINI_API_KEY", "HPCB_GEMINI_MODEL", "HPCB_BENCHMARK_MODE"} <= set(given)
    assert not [e for e in given if "ALCF" in e or e.startswith(("CLAUDE", "ANTHROPIC", "AGY_ADC", "GOOGLE"))]
    assert not [word for word in ran.jail if word.startswith("--add-host=host.docker.internal")]
    assert ran.jail[-3:] == ["a_cell", "--operator", "agy"]
    assert f"GEMINI_API_KEY={LOGIN}" in ran.jail_env and LOGIN not in ran.out + "".join(ran.calls)


def test_agys_key_is_passed_without_the_space_around_it(checkout):
    """A key pasted with a line end is refused by the API, after the cell has started."""
    ran = checkout.run(HPCB_OPERATOR="agy", GEMINI_API_KEY=f" {LOGIN}\n")
    assert ran.rc == 0 and f"GEMINI_API_KEY={LOGIN}" in ran.jail_env, ran.out


def test_a_google_credentials_file_behind_a_link_is_mounted_as_the_file_itself(checkout):
    """What was checked is what is mounted: a link that changes in between would mount another file."""
    file = checkout.tmp / "google.json"
    file.write_text("{}")
    (checkout.tmp / "link.json").symlink_to(file)
    ran = checkout.run(HPCB_OPERATOR="agy", AGY_ADC_AUTH="true", GOOGLE_APPLICATION_CREDENTIALS=str(checkout.tmp / "link.json"))
    assert ran.rc == 0 and f"{file.resolve()}:/run/secrets/google_credentials.json:ro" in ran.option("-v"), ran.out


@pytest.mark.parametrize("folder", ["", "{tmp}/"], ids=["relative", "absolute"])
def test_agy_can_sign_in_with_a_google_credentials_file_mounted_read_only(checkout, monkeypatch, folder):
    """The file is asked for by name, never the key as well: with `AGY_ADC_AUTH=true` the CLI is told to use the file.
    Docker takes a bare `google.json` for a volume's name, and would mount an empty folder: it is given the whole path."""
    monkeypatch.chdir(checkout.tmp)
    file = checkout.tmp / "google.json"
    file.write_text("{}")
    ran = checkout.run(HPCB_OPERATOR="agy", AGY_ADC_AUTH="true", GEMINI_API_KEY=LOGIN,
                       GOOGLE_APPLICATION_CREDENTIALS=folder.format(tmp=checkout.tmp) + "google.json",
                       GOOGLE_CLOUD_QUOTA_PROJECT="a-project", GOOGLE_CLOUD_LOCATION="a-region")
    assert ran.rc == 0 and not ran.uv, ran.out
    assert f"{file.resolve()}:/run/secrets/google_credentials.json:ro" in ran.option("-v")
    given = ran.option("-e")
    assert {"AGY_ADC_AUTH=true", "GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/google_credentials.json",
            "GOOGLE_CLOUD_QUOTA_PROJECT", "GOOGLE_CLOUD_LOCATION"} <= set(given)
    assert "GEMINI_API_KEY" not in given
    (checkout.tmp / "docker.calls").unlink()
    ran = checkout.run(HPCB_OPERATOR="agy", AGY_ADC_AUTH="true", GOOGLE_APPLICATION_CREDENTIALS=str(file))
    assert ran.rc == 0 and not {"GOOGLE_CLOUD_QUOTA_PROJECT", "GOOGLE_CLOUD_LOCATION"} & set(ran.option("-e"))


def test_a_google_credentials_file_inside_the_checkout_is_refused(checkout):
    """The image is built from the whole checkout: the file would be copied into it."""
    (checkout.root / "keys").mkdir()
    (checkout.root / "keys" / "google.json").write_text("{}")
    (checkout.tmp / "link").symlink_to(checkout.root / "keys")
    for file in ("a repo/keys/google.json", checkout.root / "keys" / "google.json", checkout.tmp / "link" / "google.json"):
        ran = checkout.run(HPCB_OPERATOR="agy", AGY_ADC_AUTH="true", GOOGLE_APPLICATION_CREDENTIALS=str(file))
        assert ran.rc == 2 and not ran.calls, ran.out
        [said] = [line for line in ran.out.splitlines() if "SETUP FAILED" in line]
        assert "GOOGLE_APPLICATION_CREDENTIALS" in said and "outside" in said, said


@pytest.mark.parametrize("env", [
    {}, {"GEMINI_API_KEY": ""}, {"GEMINI_API_KEY": " \n"}, {"AGY_ADC_AUTH": "true"},
    {"AGY_ADC_AUTH": "true", "GOOGLE_APPLICATION_CREDENTIALS": "/nonexistent/file.json", "GEMINI_API_KEY": LOGIN},
    {"AGY_ADC_AUTH": "false", "GOOGLE_APPLICATION_CREDENTIALS": __file__},
    {"ALCF_INFERENCE_TOKEN": LOGIN, "CLAUDE_CODE_OAUTH_TOKEN": LOGIN, "ANTHROPIC_API_KEY": LOGIN},   # another operator's
])
def test_agy_without_a_gemini_login_is_refused_before_anything_starts(checkout, env):
    ran = checkout.run(HPCB_OPERATOR="agy", **env)
    assert ran.rc == 2 and not ran.uv and not ran.calls, ran.out
    [said] = [line for line in ran.out.splitlines() if "SETUP FAILED" in line]
    assert "GEMINI_API_KEY" in said and "GOOGLE_APPLICATION_CREDENTIALS" in said and LOGIN not in ran.out


# ---- the probe before a free operator's cell -----------------------------------------------------------------------------

@pytest.mark.parametrize(("probe_rc", "rc"), [(4, 4), (2, 2)])   # INFRA: the endpoint is down. SETUP FAILED: it says no
def test_a_cell_whose_model_does_not_answer_is_not_launched(checkout, probe_rc, rc):
    ran = checkout.run(HPCB_OPERATOR="pi", ALCF_INFERENCE_TOKEN=LOGIN, HPCB_TARGET="globus1", HPCB_ALCF_WAIT_S="7",
                       STUB_UV_RC=str(probe_rc))
    assert ran.rc == rc and not ran.calls, ran.out
    [asked] = ran.uv
    assert asked[asked.index("python") + 1:] == [
        "-m", "agentic.harness.operators.alcf_probe", "--stream", "--wait-s", "7", "--runs-dir", str(checkout.runs),
        "--runid", "r1", "--scenario", "a_cell", "--operator", "pi", "--target", "globus1", "--profile", "",
        "--pool-user", "hpcbridge-test", "--git-sha", "unknown"]
    assert LOGIN not in str(asked) and f"ALCF_INFERENCE_TOKEN={LOGIN}" in (checkout.tmp / "uv.env").read_text()


@pytest.mark.parametrize("operator", ["codex", "alcf"])
def test_an_operator_that_does_not_stream_is_probed_once_without_streaming(checkout, operator):
    """Codex's relay does not, nor does the native loop."""
    ran = checkout.run(HPCB_OPERATOR=operator, ALCF_INFERENCE_TOKEN=LOGIN)
    [asked] = ran.uv
    assert ran.rc == 0 and ran.jail and "--no-stream" in asked and asked[asked.index("--wait-s") + 1] == "0"


def test_a_probe_that_cannot_run_does_not_stop_the_cell(checkout):
    ran = checkout.run(HPCB_OPERATOR="hermes21", ALCF_INFERENCE_TOKEN=LOGIN, STUB_UV_RC="1")
    assert ran.rc == 0 and "the ALCF probe could not run (rc=1)" in ran.out and ran.jail


# ---- a cell this cluster cannot run ----------------------------------------------------------------------------------------

_OTHER_STACK = 'case "$1 $2" in "ps -q") echo c1 ;; "inspect -f") echo /x/.merged/site; exit 0 ;; esac'


@pytest.mark.parametrize(("source", "env", "rc", "said"), [
    ('TARGETS = ("fake",)', {"HPCB_TARGET": "globus1"}, 1, "runs only on target(s) fake, not 'globus1'"),
    ('REQUIRES = {"min_nodes": 99}', {}, 1, "REQUIRES min_nodes"),
    ("", {"HPCB_TARGET": "moon"}, 1, "unknown target 'moon'"),
    ("", {"HPCB_FAKE_PROFILE": "nope"}, 1, "unknown fake-cluster profile 'nope'"),
    ("", {"HPCB_FAKE_TOPOLOGY": "nope"}, 1, "unknown HPCB_FAKE_TOPOLOGY 'nope'"),
    ("", {"STUB_DOCKER": _OTHER_STACK}, 1, "the fake cluster is up with profile 'site', but this run declares 'default'"),
    ("", {"HPCB_FAKE_TOPOLOGY": "vip"}, 1, "topology 'vip' needs the stack's 'vip' container"),
    ("", {"HPCB_TEST_SSH_KEY": "/nonexistent/key"}, 1, "missing scoped test key: /nonexistent/key"),
    ('GLOBUS_DB_SECRET = "HPCB_OTHER_DB"', {}, 1, "needs $HPCB_OTHER_DB (path to a storage.db)"),
    ("REQUIERS = {}", {}, 1, "did you mean REQUIRES?"),               # a misspelt setting would run with the default
    ("import a_package_nobody_has", {}, 1, "refusing to guess what to mount"),
    ("NODE_ACTIONS = True", {"HPCB_TARGET": "globus1"}, 2, "declares NODE_ACTIONS: the fake target only"),
    ("VALUE_COLLECT = True", {"HPCB_TARGET": "globus1"}, 2, "declares VALUE_COLLECT: the fake target only"),
    ('ADMIN_TAP = {"cmd": "squeue", "every_s": 1}', {"HPCB_TARGET": "globus1"}, 2, "ADMIN_TAP but target 'globus1' has no admin"),
    ('ADMIN_CLEANUP = ["true"]', {"HPCB_TARGET": "globus1"}, 2, "ADMIN_SETUP/ADMIN_CLEANUP but target 'globus1' has no admin"),
])
def test_a_cell_that_cannot_run_here_is_refused_before_anything_is_started(checkout, source, env, rc, said):
    checkout.scenario(source + "\n")
    ran = checkout.run(**env)
    assert ran.rc == rc and said in ran.out and _nothing_started(ran), ran.out


def test_an_unknown_scenario_is_refused(checkout):
    ran = checkout.run("no_such_scenario")
    assert ran.rc == 1 and "unknown scenario 'no_such_scenario'" in ran.out and _nothing_started(ran)


def test_the_running_profile_and_the_topologys_container_let_a_matching_cell_through(checkout):
    """The stack that is asked about is this run's own, by its project's name."""
    ran = checkout.run(HPCB_FAKE_PROFILE="site", HPCB_FAKE_TOPOLOGY="bastion", HPCB_FAKE_PROJECT="hpcb-other",
                       STUB_DOCKER=_OTHER_STACK)
    assert ran.rc == 0 and ran.jail, ran.out
    ours = "ps -q --filter label=com.docker.compose.project=hpcb-other --filter label=com.docker.compose."
    assert {c.removeprefix(ours) for c in ran.calls if c.startswith("ps ")} >= {"oneoff=False", "service=bastion"}
    assert not any("project=hpcb-fake" in c for c in ran.calls)


_PS_STUB = r'''#!/usr/bin/env python3
"""A stand-in `docker`: `ps -q --filter label=k=v …` lists the table's containers carrying EVERY label filter (docker
ANDs label filters), in table order; `inspect … <id>` prints that container's /etc/hpcb/profile mount source."""
import json, os, sys
table = json.load(open(os.environ["DOCKER_TABLE"]))
args = sys.argv[1:]
if args[:1] == ["ps"]:
    want = [args[i + 1].removeprefix("label=") for i, a in enumerate(args) if a == "--filter"]
    for c in table:
        if all(c["labels"].get(w.split("=", 1)[0]) == w.split("=", 1)[1] for w in want):
            print(c["id"])
elif args[:1] == ["inspect"]:
    print(next(c["profile"] for c in table if c["id"] == args[-1]))
'''


def test_the_running_profile_is_read_off_the_stacks_own_service_containers(tmp_path, monkeypatch):
    """Live 2026-10-14: a one-off `docker run` of the compose-built hpcb-fake image inherited the IMAGE's project label,
    was listed first (newest), and live cells were refused: "the fake cluster is up with profile 'm-totp'". Compose sets
    oneoff=False itself on the service containers it creates, never on an image, so it is never inherited."""
    def container(name, profile, project="hpcb-fake", **oneoff):
        labels = {"com.docker.compose.project": project, **{f"com.docker.compose.{k}": v for k, v in oneoff.items()}}
        return {"id": name, "labels": labels, "profile": profile and f"/repo/.merged/{profile}"}

    table = [container("stray", "m-totp"), container("run1", "totp", oneoff="True"),           # docker run, compose run
             container("proxy", "", oneoff="False"),                                            # a service without the mount
             container("login", "mep", oneoff="False"), container("ctld", "mep", oneoff="False"),   # every role has it
             container("pbs", "pbs", project="hpcb-pbs", oneoff="False")]
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "docker").write_text(_PS_STUB)
    (tmp_path / "bin" / "docker").chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
    monkeypatch.setenv("DOCKER_TABLE", str(tmp_path / "table.json"))
    (tmp_path / "table.json").write_text(json.dumps(table))
    assert cell.running_fake_profile("hpcb-fake") == "mep" and cell.running_fake_profile("hpcb-pbs") == "pbs"
    (tmp_path / "table.json").write_text(json.dumps(table[:3]))
    assert cell.running_fake_profile("hpcb-fake") == ""                                         # none up: nothing to compare


# ---- the Globus store it starts with -----------------------------------------------------------------------------------------

@pytest.mark.parametrize(("source", "mounted", "said"), [
    ("", "/stores/usual one.db", ""),
    ('GLOBUS_DB_SECRET = "HPCB_OTHER_DB"', "/stores/other.db", "globus store: from $HPCB_OTHER_DB (an alternate identity)"),
    ("NO_GLOBUS_DB = True", "", "globus store: NONE"),
])
def test_the_jail_gets_the_globus_store_the_scenario_asks_for(checkout, source, mounted, said):
    checkout.scenario(source + "\n")
    ran = checkout.run(HPCB_TEST_GLOBUS_DB="/stores/usual one.db", HPCB_OTHER_DB="/stores/other.db")
    stores = [v for v in ran.option("-v") if "storage.db" in v]
    assert ran.rc == 0 and said in ran.out and stores == ([f"{mounted}:/run/secrets/storage.db:ro"] if mounted else [])


# ---- the image -----------------------------------------------------------------------------------------------------------------

def test_the_image_is_built_from_this_checkout_with_its_own_commit_in_it():
    argv = cell.build_argv("side:1", "0.2.0-3-gabc-dirty")
    assert argv == ["docker", "build", "--provenance=false", "-t", "side:1", "--build-arg", "GIT_DESCRIBE=0.2.0-3-gabc-dirty",
                    "-f", str(AGENTIC / "Dockerfile"), str(AGENTIC.parent)]
    assert "CLAUDE_AGENT_SDK_VERSION=9.9" in cell.build_argv("i", "d", "9.9")


def test_the_antigravity_cli_in_the_image_is_one_checked_release_that_never_updates_itself():
    """Its installer always takes the newest release, and the CLI replaces itself in the background: either would change
    the operator under a sweep. The image takes one release's tarball for each architecture, by its published SHA-512."""
    stages = re.split(r"^FROM ", (AGENTIC / "Dockerfile").read_text(), flags=re.M)[1:]
    agy, image = next(s for s in stages if re.match(r"\S+ AS agy\n", s)), stages[-1]
    assert re.search(r"^ARG AGY_RELEASE=\d+\.\d+\.\d+-\d+$", agy, re.M) and "install.sh" not in agy
    sums = re.findall(r"^\s+(arm64|amd64)\) \S+ sum=([0-9a-f]{128})", agy, re.M)
    assert [arch for arch, _ in sums] == ["arm64", "amd64"] and len({s for _, s in sums}) == 2
    # nothing is unpacked unless the sum is right; another architecture has no release here, and the build says so
    assert re.search(r'&& echo "\$\{sum\}  agy\.tar\.gz" \| sha512sum -c - && tar -xzf agy\.tar\.gz', agy) and "exit 1" in agy
    assert "COPY --from=agy /usr/local/bin/agy /usr/local/bin/agy" in image
    for stage in (agy, image):   # nor while it is built
        assert "ENV AGY_CLI_DISABLE_AUTO_UPDATE=true" in stage


@pytest.mark.parametrize(("codes", "waits", "ends"), [
    ([0], [], None), ([1, 0], [30], None), ([1, 1, 0], [30, 90], None), ([1, 1, 7], [30, 90], 7), ([127], [], 127)])
def test_a_failed_build_is_tried_again_and_its_exit_code_kept(monkeypatch, codes, waits, ends):
    """A registry's 502 is the usual cause. A docker that is not there does not come back."""
    built, waited = iter(codes), []
    monkeypatch.setattr(cell, "call", lambda *argv, **options: next(built) if argv[0] == "docker" else 0)
    monkeypatch.setattr(cell.time, "sleep", waited.append)
    if ends is None:
        cell.build_image(_config())
    else:
        with pytest.raises(SystemExit) as stop:
            cell.build_image(_config())
        assert stop.value.code == ends
    assert waited == waits and next(built, None) is None


@pytest.mark.parametrize("exported", [0, 1])
def test_the_older_releases_are_exported_before_the_build_which_goes_on_without_them(monkeypatch, capsys, exported):
    asked, given = [], []
    monkeypatch.setattr(cell, "call", lambda *argv, **options: (asked.append(argv), given.append(options),
                                                                exported if argv[0] == sys.executable else 0)[2])
    cell.build_image(_config())
    export, build = asked
    assert export == (sys.executable, "-m", "agentic.harness.world.prev_release", "export", str(AGENTIC.parent))
    assert given[0] == {"env": cell.own_code()} and build[:2] == ("docker", "build")
    assert ("could not be exported" in capsys.readouterr().err) == bool(exported)


def test_a_failed_build_launches_nothing(checkout):
    """The export runs from the cell's own checkout, whatever folder the cell was started in."""
    ran = checkout.run(HPCB_SKIP_BUILD=None, HPCB_JAIL_IMAGE="side:1", STUB_DOCKER='[ "$1" = build ] && exit 127')
    assert ran.rc == 127 and [c.split()[0] for c in ran.calls][-1] == "build" and not ran.jail, ran.out
    assert "building jail image (side:1)" in ran.out and "No module named" not in ran.out


# ---- the jail's `docker run` ------------------------------------------------------------------------------------------------------

def test_the_jail_is_told_everything_about_its_cell(checkout):
    ran = checkout.run(HPCB_FAKE_PROFILE="totp", HPCB_JAIL_IMAGE="side:1", HPCB_MODEL="m", HPCB_EFFORT="low",
                       HPCB_PERSONA="terse", HPCB_NO_SKILL="1", HPC_BRIDGE_SEARCH_INDEX="idx", HPCB_RETURNING_CELL="c1",
                       HPCB_SIM_BACKEND="alcf", HPCB_CLI_TURN_TIMEOUT_S="4")
    assert ran.rc == 0, ran.out
    fake = targets.load_profile("totp")
    env = dict(e.split("=", 1) for e in ran.option("-e") if "=" in e)
    assert json.loads(env.pop("HPCB_TARGET_CAPS")).items() >= {"nodes": fake["capabilities"]["nodes"], "exchange": "academy"}.items()
    assert env.pop("HPCB_SIM_TOTP_SECRET") and json.loads(env.pop("HPCB_TOPOLOGY_PLAN"))["name"] == "in_network"
    assert env == {
        "HPCB_RUNID": "r1", "HPCB_RUNS_DIR": "/work/hpc-bridge/agentic/runs", "HPCB_IMAGE_ID": "sha256:stub",
        "HPCB_GIT_SHA": "unknown", "HPC_BRIDGE_SSH_USER": "hpcbridge-test", "HPC_BRIDGE_SSH_KEY": "/run/secrets/test_key",
        "HPC_BRIDGE_SSH_HOST": "login", "HPC_BRIDGE_ENDPOINT_NAME": "hpc-bridge-fake-r1",
        "HPC_BRIDGE_USER_DIR": "/home/agent/run/r1", "GLOBUS_COMPUTE_USER_DIR": "/home/agent/run/r1", "HPCB_TARGET": "fake",
        "HPCB_TARGET_NODES": "3", "HPCB_FAKE_PROFILE": "totp", "HPCB_HARNESS_SSH_PORT": "2200", "HPCB_OPERATOR": "script",
        "HPC_BRIDGE_EXCHANGE_URL": "http://hpcb-exchange-r1:8700", "HPCB_FAKE_TOPOLOGY": "in_network",
        "HPCB_TOPOLOGY_INTERNAL": ""}
    assert [e for e in ran.option("-e") if "=" not in e] == [
        "HPCB_RETURNING_CELL", "HPCB_SIM_BACKEND", "HPC_BRIDGE_SEARCH_INDEX"]
    assert ran.option("-v") == [f"{checkout.runs}:/work/hpc-bridge/agentic/runs", f"{checkout.key}:/run/secrets/test_key:ro"]
    assert ran.option("--stop-timeout") == ["120"] and ran.option("--network") == ["hpcb-fake_default"]
    assert ran.jail[ran.jail.index("side:1") + 1:] == ["a_cell", "--operator", "script", "--model", "m", "--effort", "low",
                                                       "--persona", "terse", "--no-skill"]
    assert "running 'a_cell' model=m effort=low persona=terse ABLATED:skill  (target fake, user hpcbridge-test, " in ran.out


def test_a_real_cluster_gets_no_network_no_exchange_and_no_topology(checkout):
    ran = checkout.run(HPCB_TARGET="globus1", HPCB_FAKE_PROFILE="site", HPCB_FAKE_TOPOLOGY="vip")
    assert ran.rc == 0 and not ran.option("--network") and ran.jail[2:4] == ["--stop-timeout", "120"], ran.out
    assert [c.split()[0] for c in ran.calls] == ["image", "run"]                     # the image's id, and the jail
    assert "HPCB_FAKE_PROFILE=" in ran.option("-e")
    assert not any(e.startswith(("HPCB_FAKE_TOPOLOGY", "HPC_BRIDGE_EXCHANGE_URL")) for e in ran.option("-e"))


def test_the_checkouts_code_can_be_mounted_over_the_images_and_uv_stays_offline(checkout):
    assert not any(e.startswith(("UV_", "PYTHONPATH")) for e in checkout.run().option("-e"))
    (checkout.tmp / "docker.calls").unlink()
    ran = checkout.run(HPCB_JAIL_CODE="mount")
    assert ran.rc == 0 and "jail code: this checkout's src, skills, harness and scenarios mounted" in ran.out, ran.out
    assert {"HPCB_JAIL_CODE=mount", "UV_OFFLINE=1", "UV_NO_SYNC=1", "PYTHONPATH=/work/hpc-bridge"} <= set(ran.option("-e"))
    for part in ("src", "skills", "agentic/__init__.py", "agentic/entrypoint.sh", "agentic/harness", "agentic/scenarios"):
        assert f"{checkout.root / part}:/work/hpc-bridge/{part}:ro" in ran.option("-v")


# ---- the exchange, the network and the catalog -----------------------------------------------------------------------------------

@pytest.mark.parametrize("profile", ["default", "pbs", "stewards", "mep"])
def test_every_cell_of_the_fake_cluster_has_an_exchange_and_takes_it_away(checkout, profile):
    ran = checkout.run(HPCB_FAKE_PROFILE=profile)
    assert ran.rc == 0, ran.out
    [started] = [c for c in ran.calls if c.startswith("run -d ")]
    assert "--name hpcb-exchange-r1 --network hpcb-fake_default --label hpcb.exchange-for=r1" in started
    assert f"-v {checkout.agentic}/fakecluster/academy-exchange.toml:/run/hpcb/exchange.toml:ro" in started
    assert started.endswith("-m academy.exchange.cloud --config /run/hpcb/exchange.toml")
    assert "HPC_BRIDGE_EXCHANGE_URL=http://hpcb-exchange-r1:8700" in ran.option("-e")
    up, asked, jail, gone = ran.order("run -d", "exec hpcb-exchange-r1", "run --rm", "rm -f hpcb-exchange-r1")
    assert up < asked < jail < gone


def test_an_expiring_exchange_is_academys_own_behind_the_check_of_the_tokens():
    argv = cell.exchange_argv(_config(spec={"exchange_expiry": True}), "e")
    assert f"{AGENTIC}/fakecluster/exchange_expiry.py:/run/hpcb/exchange_expiry.py:ro" in argv
    assert argv[-3:] == ["/run/hpcb/exchange_expiry.py", "--config", "/run/hpcb/exchange.toml"]
    assert "academy.exchange.cloud" not in argv


def test_an_exchange_that_does_not_answer_ends_the_cell_with_its_log(monkeypatch, capsys):
    monkeypatch.setattr(cell.time, "sleep", lambda s: None)
    monkeypatch.setattr(cell, "call", lambda *argv, **options: int(argv[1] == "exec"))
    monkeypatch.setattr(cell, "last_words", lambda name: "it said why")
    beside = cell.Beside()
    with pytest.raises(SystemExit) as stop:
        cell.start_exchange(_config(), beside)
    assert stop.value.code == 1 and "did not answer on port 8700: it said why" in capsys.readouterr().out
    assert beside.exchange == "hpcb-exchange-r1"                                       # so that the undo removes it


def test_an_isolated_jail_reaches_the_exchange_but_no_internal_address(checkout):
    """Its network is a holder container's, whose routes to the cluster's subnets are `unreachable`: "No route to host",
    which hpc-bridge reads as a network failure (a blackhole's EINVAL it does not)."""
    subnets = 'case "$1 $2" in "network ls") echo hpcb-fake_default ;; "network inspect") echo 172.22.0.0/16; exit 0 ;; esac'
    ran = checkout.run(HPCB_FAKE_TOPOLOGY="host_forward", HPCB_NETNS_IMAGE="holder:1", STUB_DOCKER=subnets)
    assert ran.rc == 0, ran.out
    assert "network connect bridge hpcb-exchange-r1" in ran.calls                       # no network named: Docker's default
    [holder] = [c for c in ran.calls if c.startswith("run -d ") and "--name hpcb-netns-r1" in c]
    assert "--add-host=hpcb-exchange-r1:172.30.0.9" in holder and "--cap-add NET_ADMIN" in holder
    assert "--add-host=host.docker.internal:host-gateway" in holder                    # the topology's own option
    assert "--entrypoint bash holder:1 -c" in holder and "ip route add unreachable" in holder
    assert holder.endswith("172.22.0.0/16") and "HPCB_TOPOLOGY_INTERNAL=172.22.0.0/16" in ran.option("-e")
    # docker refuses an --add-host beside `--network container:`
    assert ran.option("--network") == ["container:hpcb-netns-r1"] and not any(a.startswith("--add-host") for a in ran.jail)
    exchange, netns, jail, no_netns, no_exchange = ran.order("run -d", "run -d --rm --name hpcb-netns-r1", "run --rm",
                                                             "rm -f hpcb-netns-r1", "rm -f hpcb-exchange-r1")
    assert exchange < netns < jail < no_netns < no_exchange


@pytest.mark.parametrize(("breaks", "said"), [
    ('case "$*" in "network connect"*) exit 1 ;; esac', "could not join the jail's network (bridge)"),
    ('case "$*" in "run -d"*hpcb-exchange-r1*) exit 1 ;; esac', "could not start the exchange"),
    ('case "$*" in "run -d"*hpcb-netns-r1*) exit 1 ;; esac', "could not start the client's network namespace"),
])
def test_a_start_that_fails_ends_the_cell_and_leaves_no_container(checkout, breaks, said):
    """The one that Docker refused is not touched: Docker removes it itself, and the name may be another cell's, given the
    same HPCB_RUNID."""
    ran = checkout.run(HPCB_FAKE_TOPOLOGY="host_forward", STUB_DOCKER=breaks)
    assert ran.rc == 1 and said in ran.out and not ran.jail, ran.out
    for name in ("hpcb-exchange-r1", "hpcb-netns-r1"):
        started = any(c.startswith("run -d") and f"--name {name}" in c for c in ran.calls)
        refused = f'"run -d"*{name}*' in breaks
        assert (f"rm -f {name}" in ran.calls) == (started and not refused), name


def _catalog_config(monkeypatch, tmp_path, command: str) -> cell.CellConfig:
    monkeypatch.setattr(cell, "RUNS", tmp_path)
    monkeypatch.setattr(cell.time, "sleep", lambda s: None)
    return _config(target={"catalog_cmd": command})


def test_the_clusters_own_catalog_replaces_the_registry_and_goes_with_the_cell(monkeypatch, tmp_path, capsys):
    # the first two asks find the cluster not ready: one fails, one prints nothing
    command = (f'n=$(cat "{tmp_path}/n" 2>/dev/null || echo 0); echo $((n + 1)) > "{tmp_path}/n"; [ "$n" = 0 ] && exit 1; '
               '[ "$n" = 1 ] || printf -- "- id: a\\n- id: b\\n"')
    cfg, beside = _catalog_config(monkeypatch, tmp_path, command), cell.Beside()
    cell.fetch_catalog(cfg, beside)
    assert "catalog: local (2 entr(y/ies)" in capsys.readouterr().out
    argv = cell.jail_argv(cfg, beside)
    assert f"{tmp_path}/.catalog-r1.yaml:/run/hpcb/catalog.yaml:ro" in argv
    assert "HPC_BRIDGE_CATALOG_FILE=/run/hpcb/catalog.yaml" in argv
    cell.remove_catalog(cfg, beside)
    assert not (tmp_path / ".catalog-r1.yaml").exists()


def test_a_catalog_that_never_comes_ends_the_cell(monkeypatch, tmp_path, capsys):
    cfg, beside = _catalog_config(monkeypatch, tmp_path, f'echo x >> "{tmp_path}/asked"; exit 1'), cell.Beside()
    with pytest.raises(SystemExit):
        cell.fetch_catalog(cfg, beside)
    assert "the cluster's catalog command failed" in capsys.readouterr().out
    assert (tmp_path / "asked").read_text().count("x") == 5
    cell.remove_catalog(cfg, beside)
    assert not (tmp_path / ".catalog-r1.yaml").exists()


# ---- what runs beside the jail ------------------------------------------------------------------------------------------------------

def test_the_scheduler_is_sampled_as_its_admin_beside_the_cell(checkout):
    checkout.scenario('ADMIN_TAP = {"cmd": "squeue -u {user}", "every_s": 1}\n')
    ran = checkout.run(STUB_JAIL='for _ in $(seq 100); do [ -s "$RUNS/.admin-tap-r1.jsonl" ] && break; sleep 0.1; done; '
                                 'cp "$RUNS/.admin-tap-r1.jsonl" "$STUB_DIR/samples"')
    assert ran.rc == 0 and "admin tap: the scheduler as its admin" in ran.out, ran.out
    assert "HPCB_ADMIN_TAP=/work/hpc-bridge/agentic/runs/.admin-tap-r1.jsonl" in ran.option("-e")
    asked = [c for c in ran.calls if c.startswith("exec hpcb-fake-slurmctld-1 bash -lc")]
    assert asked and "squeue -u hpcbridge-test" in asked[0] and (checkout.tmp / "samples").read_text()
    assert ".admin-tap-r1.jsonl" in ran.beside and not ran.left


def test_the_script_can_take_a_login_node_away_and_the_exchange_with_it(checkout):
    checkout.scenario("NODE_ACTIONS = True\n")
    request = json.dumps({"id": 1, "action": "exchange_off", "host": "exchange"})
    ran = checkout.run(HPCB_FAKE_PROFILE="site", STUB_JAIL="sleep 1; ps -eo args > \"$STUB_DIR/ps\"; "
                       f"printf '%s\\n' '{request}' >> \"$RUNS/.node-actions-r1\"; "
                       'for _ in $(seq 100); do grep -q "^stop.hpcb-exchange-r1" "$STUB_DIR/docker.calls" && break; sleep 0.1; done')
    assert ran.rc == 0 and "node actions: served on the host for login nodes login01.hpcb.test,login02.hpcb.test" in ran.out
    assert "HPCB_NODE_ACTIONS=/work/hpc-bridge/agentic/runs/.node-actions-r1" in ran.option("-e")
    [server] = [line for line in (checkout.tmp / "ps").read_text().splitlines()
                if "agentic.harness.world.node_actions" in line and str(checkout.runs) in line]
    assert "--user hpcbridge-test" in server and "--exchange hpcb-exchange-r1" in server
    up, stopped, gone = ran.order("run -d", "stop hpcb-exchange-r1", "rm -f hpcb-exchange-r1")            # the exchange was up first
    assert up < stopped < gone and not ran.left


def test_what_the_collector_wrote_ends_up_in_the_runs_bundle(checkout):
    checkout.scenario("VALUE_COLLECT = True\n")
    ran = checkout.run(STUB_JAIL='mkdir "$RUNS/r1-a_cell"; echo behind > "$RUNS/r1-a_cell/result.txt"')
    assert ran.rc == 0 and "value collector: " in ran.out, ran.out
    assert "HPCB_VALUE_DIR=/work/hpc-bridge/agentic/runs/.value-r1" in ran.option("-e") and ".value-r1" in ran.beside
    assert ran.left == ["r1-a_cell"] and (checkout.runs / "r1-a_cell" / "value" / "install.json").is_file()


def test_a_helper_runs_this_checkouts_code_whatever_folder_the_cell_was_started_in(monkeypatch, tmp_path):
    (tmp_path / "agentic").mkdir()
    (tmp_path / "agentic" / "__init__.py").touch()   # another checkout's package, in the folder
    monkeypatch.chdir(tmp_path)
    for name in ("PYTHONPATH", "PYTHONSAFEPATH"):
        monkeypatch.delenv(name, raising=False)
    helper = cell.Helper()
    helper.start("world.targets", "fake")
    assert helper.process is not None and helper.process.wait(timeout=60) == 0


def test_only_whole_files_are_copied_into_the_right_runs_bundle(monkeypatch, tmp_path):
    monkeypatch.setattr(cell, "RUNS", tmp_path)
    folder = tmp_path / ".value-r1"
    folder.mkdir()
    for name in ("samples.jsonl", "half.tmp"):
        (folder / name).write_text("x")
    (folder / "link").symlink_to("/etc/hosts")
    (folder / "sub").mkdir()
    for bundle in ("r1-x", "r12-x"):
        (tmp_path / bundle).mkdir()
    cell.stop_collector(_config(), cell.Beside(value_dir=folder))
    assert [p.name for p in (tmp_path / "r1-x" / "value").iterdir()] == ["samples.jsonl"]
    assert not (tmp_path / "r12-x" / "value").exists() and not folder.exists()


def test_a_collector_that_never_reports_ends_the_cell(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(cell, "RUNS", tmp_path)
    monkeypatch.setattr(cell.time, "sleep", lambda s: None)
    monkeypatch.setattr(cell.Helper, "start", lambda self, *args: 1)
    beside = cell.Beside()
    with pytest.raises(SystemExit):
        cell.start_collector(_config(spec={"value_collect": True}), beside)
    assert "no install report" in capsys.readouterr().out and beside.value_dir == tmp_path / ".value-r1"


# ---- the cluster's admin --------------------------------------------------------------------------------------------------------------

_ADMIN = 'ADMIN_SETUP = ["limit {user}", "second"]\nADMIN_CLEANUP = ["unlimit {user}", "last"]\n'
_AS_ADMIN = "exec hpcb-fake-slurmctld-1 bash -lc "


def _admin_calls(ran: Ran) -> list[str]:
    return [c.removeprefix(_AS_ADMIN) for c in ran.calls if c.startswith((_AS_ADMIN, "run --rm"))]


def test_the_admin_changes_the_cluster_before_the_cell_and_changes_it_back_after(checkout):
    checkout.scenario(_ADMIN)
    ran = checkout.run(STUB_JAIL_RC="1")
    first, second, jail, *after = _admin_calls(ran)
    assert (first, second) == ("limit hpcbridge-test", "second") and jail.startswith("run --rm")
    assert after == ["unlimit hpcbridge-test", "last"] and ran.rc == 1


def test_nothing_samples_the_cluster_while_it_is_changed_back(checkout):
    checkout.scenario('ADMIN_TAP = {"cmd": "squeue", "every_s": 1}\n' + _ADMIN)
    ran = checkout.run(STUB_DOCKER='case "$*" in *"-lc unlimit"*) ls -A "$RUNS" > "$STUB_DIR/by_then" ;; esac')
    gone, changed_back = ran.order("rm -f hpcb-exchange-r1", _AS_ADMIN + "unlimit")
    assert ran.rc == 0 and gone < changed_back and (checkout.tmp / "by_then").read_text() == "", ran.out


def test_a_failed_setup_is_undone_too_and_launches_nothing(checkout):
    checkout.scenario(_ADMIN)
    ran = checkout.run(STUB_DOCKER='case "$*" in *"-lc limit"*) exit 3 ;; esac')
    assert ran.rc == 1 and "admin setup FAILED (rc=3): limit hpcbridge-test" in ran.out and not ran.jail
    assert _admin_calls(ran) == ["limit hpcbridge-test", "second", "unlimit hpcbridge-test", "last"]


def test_a_failed_cleanup_says_so_and_keeps_the_cells_exit_code(checkout):
    checkout.scenario(_ADMIN)
    ran = checkout.run(STUB_DOCKER='case "$*" in *"-lc unlimit"*) exit 3 ;; esac')
    assert ran.rc == 0 and "WARN: admin cleanup incomplete" in ran.out and _admin_calls(ran)[-1] == "last"


# ---- how a cell ends ---------------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("rc", [0, 1, 2, 3, 4, 137])
def test_the_exit_code_is_the_jails(checkout, rc):
    ran = checkout.run(STUB_JAIL_RC=str(rc))
    assert ran.rc == rc and "rm -f hpcb-exchange-r1" in ran.calls


def test_a_jail_that_a_signal_ended_exits_as_a_shell_says_it(checkout):
    checkout.scenario(_ADMIN)
    ran = checkout.run(STUB_JAIL="kill -KILL $$")
    assert ran.rc == 137 and _admin_calls(ran)[-1] == "last"


def test_a_helper_that_has_already_ended_does_not_stop_the_undo(checkout):
    checkout.scenario('ADMIN_TAP = {"cmd": "squeue", "every_s": 1}\n' + _ADMIN)
    ran = checkout.run(STUB_JAIL='for _ in $(seq 100); do [ -s "$RUNS"/.admin-tap-r1*.pid ] && break; sleep 0.1; done; '
                                 'kill -9 "$(cat "$RUNS"/.admin-tap-r1*.pid)"; sleep 0.3')
    assert ran.rc == 0 and _admin_calls(ran)[-1] == "last" and not ran.left, ran.out


def test_an_undo_step_that_fails_says_so_and_the_rest_still_run(monkeypatch, capsys):
    undone = []

    def breaks(cfg, beside):
        raise OSError("no such container")

    monkeypatch.setattr(cell, "UNDO", (breaks, lambda cfg, beside: undone.append("after")))
    monkeypatch.setattr(cell, "STARTS", ())
    monkeypatch.setattr(cell, "RUNS", Path(os.environ["HPC_BRIDGE_STATE_DIR"]))
    monkeypatch.setattr(cell.Stopper, "run_jail", lambda self, argv: 3)
    monkeypatch.setattr(cell, "capture", lambda *argv: "")
    with cell.Stopper() as stopper:
        assert cell.run(_config(skip_build=True), stopper) == 3
    assert undone == ["after"] and "WARN: breaks failed (OSError: no such container)" in capsys.readouterr().out


# a jail that tears its endpoint down when it is told to stop, and says how often it was told
_LONG_JAIL = ('trap \'echo stop >> "$STUB_DIR/told"; stop=1\' TERM INT HUP; touch "$STUB_DIR/up"; '
              'while [ -z "${stop:-}" ]; do sleep 0.1; done; sleep 0.5; echo torn down; exit 3')


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT, signal.SIGHUP])
def test_a_signal_is_passed_on_to_the_jail_once_and_its_teardown_awaited(checkout, signum):
    """To the whole group, as a terminal's Ctrl-C is: the jail hears it from the cell alone."""
    checkout.scenario('ADMIN_TAP = {"cmd": "squeue", "every_s": 1}\n' + _ADMIN)
    process = checkout.start(STUB_JAIL=_LONG_JAIL)
    checkout.seen("up")
    os.killpg(process.pid, signum)
    ran = checkout.end(process)
    assert ran.rc == 3 and "torn down" in ran.out, ran.out                                # the jail's own exit code
    assert (checkout.tmp / "told").read_text() == "stop\n"
    assert "rm -f hpcb-exchange-r1" in ran.calls and _admin_calls(ran)[-1] == "last" and not ran.left


def test_a_signal_before_the_jail_ends_the_cell_and_undoes_what_it_started(checkout):
    process = checkout.start(STUB_DOCKER='case "$1 $2" in "run -d") touch "$STUB_DIR/up"; exec sleep 30 ;; esac')
    checkout.seen("up")
    process.send_signal(signal.SIGTERM)
    ran = checkout.end(process)
    assert ran.rc == 128 + signal.SIGTERM and not ran.jail and ran.calls[-1] == "rm -f hpcb-exchange-r1", ran.out


def test_a_second_signal_on_the_heels_of_the_first_does_not_skip_the_undo():
    undone = False
    with pytest.raises(SystemExit) as stop, cell.Stopper():
        try:
            signal.raise_signal(signal.SIGTERM)
        finally:                                     # the way to the undo, before its first step
            signal.raise_signal(signal.SIGHUP)
            undone = True
    assert undone and stop.value.code == 128 + signal.SIGTERM


@pytest.mark.parametrize("setup_rc", [0, 1])
def test_a_signal_during_the_undo_interrupts_neither_it_nor_its_commands(checkout, setup_rc):
    """After the jail, and in a cell that never got as far as its jail."""
    checkout.scenario(_ADMIN)
    process = checkout.start(STUB_DOCKER=f'case "$*" in *"-lc limit"*) exit {setup_rc} ;; '
                                         '*"-lc unlimit"*) touch "$STUB_DIR/undoing"; sleep 1 ;; esac')
    checkout.seen("undoing")
    os.killpg(process.pid, signal.SIGINT)
    ran = checkout.end(process)
    assert ran.rc == setup_rc and bool(ran.jail) == (not setup_rc) and _admin_calls(ran)[-1] == "last", ran.out
    assert "admin cleanup incomplete" not in ran.out


def test_a_cell_started_under_nohup_outlives_its_terminal(checkout):
    before = signal.signal(signal.SIGHUP, signal.SIG_IGN)   # as nohup leaves it; a child inherits it
    try:
        process = checkout.start(STUB_JAIL=_LONG_JAIL)
    finally:
        signal.signal(signal.SIGHUP, before)
    checkout.seen("up")
    process.send_signal(signal.SIGHUP)
    time.sleep(0.5)
    assert process.poll() is None and not (checkout.tmp / "told").exists()
    process.send_signal(signal.SIGTERM)
    assert checkout.end(process).rc == 3


# ---- the command line ----------------------------------------------------------------------------------------------------------------------

def test_a_cell_takes_one_scenario_and_settings_from_the_environment_alone(checkout):
    checkout.scenario(name="happy_path")
    ran = checkout.run("")                                    # what an empty name always meant
    assert ran.rc == 0 and ran.jail[-3] == "happy_path"
    (checkout.tmp / "docker.calls").unlink()
    ran = checkout.run("a_cell", "--model", "m")
    assert ran.rc == 2 and "unrecognized arguments" in ran.out and not ran.calls


def test_a_python_too_old_for_the_harness_is_told_so(monkeypatch, capsys):
    from agentic import __main__ as command
    monkeypatch.setattr(command, "sys", types.SimpleNamespace(version_info=(3, 9), version="3.9.6 (x)", executable="/usr/bin/python3",
                                                              stderr=sys.stderr))
    assert command.main(["run", "happy_path"]) == 2
    assert "needs Python 3.11 or newer; /usr/bin/python3 is 3.9.6" in capsys.readouterr().err


def test_the_command_line_imports_only_the_command_it_runs(monkeypatch, capsys):
    asked = []

    class Module:
        @staticmethod
        def main(argv):
            asked.append(argv)
            return 7

    monkeypatch.setattr(command_line, "import_module", lambda name: (asked.append(name), Module)[1])
    for name in ("run", "suite", "sweep", "regrade"):
        assert command_line.main([name, "a", "--b"]) == 7
    assert asked[::2] == ["agentic.cli.cell", "agentic.cli.suite", "agentic.cli.sweep", "agentic.harness.regrade"]
    assert asked[1::2] == [["a", "--b"]] * 4
    assert command_line.main(["--help"]) == 0 and "suite" in capsys.readouterr().out
    for unknown in ([], ["runs"], ["happy_path"]):
        assert command_line.main(unknown) == 2 and "usage: python -m agentic" in capsys.readouterr().err
    assert len(asked) == 8


def test_a_cell_needs_nothing_but_the_standard_library():
    code = ("import sys, agentic.cli.cell; print(sorted({m.split('.')[0] for m in sys.modules} - sys.stdlib_module_names "
            "- {'agentic', '__main__'}))")
    ran = subprocess.run([sys.executable, "-S", "-c", code], cwd=AGENTIC.parent, capture_output=True, text=True, timeout=60)
    assert ran.stdout.strip() == "[]", ran.stdout + ran.stderr
