# issue_report

> [!abstract] Role
> A bug report the agent can hand the user: `report_issue` ([[server]]) drafts a GitHub issue for hpc-bridge's own repo (`globus-labs/hpc-bridge`), scrubbed of anything private, and **never posts it**. The agent posts it with `gh`, and only on the user's explicit yes.

## What it is, in one paragraph
When an agent meets what looks like a bug in hpc-bridge itself (a wrong answer, two answers that contradict, a crash, a refusal whose reason does not hold), it calls `report_issue` with what it was doing, what it expected and what happened. hpc-bridge adds what it knows of the session: its version, Python and OS, the bound facility and route, each block's state, and the one-line summaries of the last calls. The user decides whether the body also quotes hpc-bridge's last notices (the log excerpt, opt-in). The issue is **public**, so everything goes through one deterministic scrubber, in two passes. The body is written to a file outside any git work tree, and the answer carries the `gh` commands that look for a duplicate and post the draft. The module runs no command and opens no connection (the user's decisions of 2026-12-15: an opt-in excerpt; `gh issue create` on the user's yes, or the text handed over when `gh` is missing or not signed in).

## How it works
- **What a session keeps.** `server._install_recent` (installed by `_register_tools`, after the headlines) wraps the tool manager's `call_tool` and calls `remember` for every call. It keeps the tool, the answer's `summary` (the [[display]] headline, built only from structured fields) and its `notice`, in `AppCtx.recent_calls` ([[context]]): a ring of the newest `RECENT_KEPT` (20), in memory only.
  - **A tool name is kept only when it is one of ours** (`_TOOL_TITLES`); any other is `<unknown tool>`, never the name a client typed.
  - **A call that raised keeps its error's type only** (`"run_shell raised ToolError"`, no notice). FastMCP's validation error quotes the call's arguments (pydantic's `input_value=…`): a passcode sent as a number, an `sshpass -p …` argv, a dict holding `mysql -p…`.
  - A notice is kept up to `NOTICE_KEPT` (20,000 characters, cut at a word): a memory bound far past the 600 characters an excerpt quotes from its start.
  - report_issue's own calls are not kept.
- **The draft** (`draft`). It refuses when `happened` is empty.
  - **Sections:** What happened · What was expected · What the agent was doing · Environment · Recent tool calls, then the Log excerpt only with `include_log_excerpt=True`. The same sections are in `.github/ISSUE_TEMPLATE/agent-report.md`, for a person filing by hand.
  - **The Environment** comes from `Setting`, which `server._report_setting` builds:
    - the facility as `facility_key` (never as a call typed it). A registry id is public and shown as it is (`public`); a facility the user registered themselves (in `session_facilities`) is written `<facility>`, and so is every other mention of its name;
    - the login host the registry publishes for it (`public_hosts`, the bound entry's `ssh_host`);
    - the route in words (the facility's own endpoint, compute only / an endpoint hpc-bridge stood up over SSH / a local endpoint) and the scheduler;
    - each block as `_standing_block` last knew it (nothing is asked);
    - the reach and steward flags.
  - The agent's own `facility` is shown beside the bound facility when it differs.
  - **Every part is cleaned, scrubbed, and only then cut:** the fields (`FIELD_MAX`), the agent's facility (`FACILITY_SAID_MAX`), the title (`TITLE_MAX`: the agent's `title`, else the first line of the scrubbed `happened`) and each excerpt notice. A cut never leaves part of a token too short for its rule.
  - **Cleaning** (`clean`) takes out terminal escapes (ANSI CSI and OSC), control characters and bidi or zero-width characters, in every part and once more in the finished title and body.
  - **@mentions** in the agent's words and the facility line are broken with an empty HTML comment (`defuse`: `@<!-- -->name`), so posting notifies nobody. The title, which renders no HTML, loses the `@`. The excerpt sits in a code fence, where GitHub notifies nobody.
- **The excerpt** (`_excerpt`): the notices of the last `EXCERPT_CALLS` (8) calls that gave one. Each is scrubbed, then cut to `EXCERPT_NOTICE_MAX` (600), keeping the newest first until `EXCERPT_MAX` (4,000) characters. It sits in a `text` fence (a triple backtick inside it becomes `'''`) and says it is there because the user agreed. The recent calls and the excerpt are listed in the order the calls finished.
- **The scrubber: two passes** (`scrubbed_by`).
  - The first pass runs over every part and learns the usernames, accounts, hosts and job ids its rules find (`Scrubber.learned`: `qstat -u alice`, `ran on a240`, a squeue table's USER column).
  - The second `Scrubber` also replaces those everywhere they appear: `/eagle/<path>`, "ran as <user>", a title.
  - Only the second pass's `counts` are the report's: the footer, `scrubbed` and the headline say the same numbers.
- **The scrubber: one pass** (`Scrubber`), in order:
  1. **Credentials**, as `<secret>`:
     - private key blocks (PEM and PGP, to their end or to the end of a cut text) and PuTTY key files;
     - a URL's `user:password@`;
     - `Authorization:` and `Bearer` values (also URL-encoded);
     - `Cookie:` and `X-…-Key:` headers;
     - token shapes: GitHub, GitLab `glpat-`, `sk-`, Slack and AWS keys, a JWT, an SSH public key, a DER key (`MII…`);
     - flags: `--password X` and the like, `-p X` after `sshpass` or `mysql`;
     - a `.netrc` line;
     - URL query secrets (`?code=`, `?key=`, `?sig=`, `?sessionid=`, `?secret=` …);
     - any `*PASS*` / `*SECRET*` / `*TOKEN*` / `*KEY*` assignment;
     - `…token=`, `passcode=`, `password:` values, and a quoted value after a credential word ("the token was '…'");
     - a run of 24+ letters and digits with one long stretch (not a digest: `sha256:…` stays);
     - base64 that holds `/` or `+`.
  2. **UUIDs** (`<uuid>`), then **emails** (`<email>`).
  3. **The local home**, literally (`<home>`), and `C:\Users\x`; `~x` as `~<user>`. A path under a storage root (`/home`, `/Users`, `/u`, `/scratch*`, `/work*`, `/projects`, `/lus`, `/lustre`, `/gpfs`, `/eagle`, `/grand`, `/flare`, `/pscratch`, `/global`, `/expanse`, `/anvil`, `/ccs`, `/p`, `/storage`, `/mnt`, `/nfs`, `(/private)/var/folders` …) keeps its root and a final file name (one with an extension); what is between becomes `<path>`: `/pscratch/<path>/out.log`, `/home/<path>`.
  4. **Known values** (`known_values`), each replaced wherever it stands as a whole word.
     - **Where they come from:**
       - the local username (`$USER`, `$LOGNAME`, the home's name), home and hostname;
       - the remote user, SSH host and alias (the facility's `cli.target`, `HPC_BRIDGE_SSH_USER`/`_HOST`), with each dotted host also as an endpoint name spells it (`login07-site-example-edu`);
       - the user, node and job a check reported (`last_canary`);
       - the accounts the blocks charge;
       - the blocks' job ids;
       - the facility names the user registered;
       - and everything the first pass learned.
     - **Only some are replaced everywhere** (`_global`): a value of 4+ characters that is not a common word (`root`, `test`, `login` … `_NEVER`), a job id of 5+ digits (so a year is never one) or in the PBS form, a facility name of 3+. A shorter or common one is replaced only where a label puts it.
     - **What stays:** the bound registry facility's id (`Known.keep`) and the registry's public login hosts (`_seed_hosts`, read from `catalog/seed/*.yaml`).
  5. **A squeue or qstat table's** USER and JOBID columns, read by its header line (`_tables`); a line whose JOBID column holds no job id ends the table.
  6. **Labels and shapes:**
     - **users:** `user=`, `"user": "…"`, `squeue`/`qstat`/`sacct -u`, `--user=`, `ssh -l`, an ssh config `User` line, `sacctmgr … User`, "for user X", "runs as X" (never "runs as expected"), `whoami` output, a `.netrc` login, chown's words, an `ls -l` row, `x@host`, a qstat row;
     - **accounts:** `--account`, `-A` after sbatch/qsub/srun/salloc or `#SBATCH`/`#PBS`, `…ACCOUNT=` (`SLURM_JOB_ACCOUNT`, `PBS_ACCOUNT`, scontrol's `Account=`), JSON, prose `account X` (X has a digit, `_` or `-`), "project Foo" (a capitalised name), `sacctmgr … Account`, and the ACCESS (`fak250001`, `x-…`, `TG-…`), NERSC (`m1234`, `m1234_g`) and NCSA (`abcd-delta-gpu`) shapes;
     - **job ids:** `JobId=`, `scancel`, `qdel`, `qstat`, `squeue/sacct/sstat -j`, `"native_id"`, `job …` / `job allocation …` / `Slurm …` / `PBS …` with an id of 5+ digits or the PBS form, a PBS id (`4567890.server.domain`), a step (`9100001.0`), an array task (`9100001_4`), `slurm-9100001.out`;
     - **IPs:** IPv4 (never a version after a package's name, `globus-compute-endpoint 2.31.0.1`), IPv6 with a hex letter, with `::`, or with 5+ all-digit groups (so a walltime is never one);
     - **hosts:** nodelists (`nid[0010-0012]`); a dotted name under a gTLD (`fakelab.org`) or any two-letter country code with two dots or more (`login.site.be`), so `README.md`, `MANIFEST.in` and `self.id` stay; node shapes (`nid001234`, `login04`, `x3005c0s13b0n0`, `polaris-login-02`, `exp-9-55`); and by label: "ran on a240 and g004", "connect to host X", "resolve hostname X", `hostname=`, `NodeList=`, `BatchHost=`. Public services stay: `globus.org`, `github.com`, `pypi.org`, `python.org`, `pydantic.dev`, Read the Docs and the like, and the registry's login hosts.

  A value never takes a sentence's final full stop, and a placeholder is never replaced again (`(?!<)`). `said` names what was replaced (`3 × <job-id>, 1 × <account>`). The body's footer says that a scrub ran, what it replaced, and every kind it looks for. It is a pattern scrub, so it is a backstop, not a guarantee: the skill and the tool's description tell the agent never to type a secret, a username or an account code into the fields. The reviewers' corpus is `tests/test_report_issue_r1.py` (fake values only).
- **Where the body goes** (`write_body`). It tries `reports/` under `CLAUDE_PLUGIN_DATA` (the plugin's data directory, when the host gives one), then `reports/` under hpc-bridge's state directory ([[state]] `_state_dir`, which honours `HPC_BRIDGE_STATE_DIR` and the test guard), then a fresh private temporary directory. The first that is outside every git work tree is used: a `.git` in it or above it means the user's project or an hpc-bridge checkout. The directory is created 0700, the file 0600 with a name of its own (`issue-<time>-<random>.md`). When every candidate is inside a work tree, no file is written: `body_file` is null, the commands read the body from standard input (`--body-file -`), and the notice says why.
- **The commands.**
  - `search_command` is `gh issue list --repo globus-labs/hpc-bridge --search "<terms>" --state all`. Its terms (`search_terms`) are **only hpc-bridge's own words**: the tools the report names (two at most), then the states it names from `vocabulary()` (two at most). `vocabulary()` is every literal the answer models' fields take: `draining`, `needs_confirmation`, `cold_start` …. Nothing of the draft leaves the machine before the user has seen it.
  - `create_command` is `gh issue create --repo globus-labs/hpc-bridge --title <title> --body-file <body_file>`, quoted with `shlex.quote`, with **no `--label`**: whether there is an `agent-report` label is the user's call.
  - The notice gives the order: show the whole draft first; offer the excerpt; then search for a duplicate and offer a comment on one (`gh issue comment <number> … --body-file …`); post only on the user's explicit yes; hand over the text at `issues/new` without `gh`.
- **The answer** ([[models]] `IssueDraft`): `summary · phase · title · body_file` lead ([[display]] "Which fields lead"), then `search_command`, `create_command`, `log_excerpt`, `scrubbed` (counts by kind), `body`, `notice`. Its headline (`display._issue`) never shows the title, which is the agent's words: `issue draft ready — not posted · 3 items scrubbed · log excerpt included`.
- **The tool's surface.**
  - It is always registered, with reach on or off: it starts nothing, and any session can meet a bug.
  - Its description carries the rule for a harness that never loads the skill: never post without the user's explicit yes, and search for duplicates first, before posting, after the user has seen the draft.
  - Its annotations say it is closed-world and not destructive (`_LOCAL_DRAFT`): it writes a file of its own and reaches nothing else.

> [!warning] It never posts, and never runs `gh`
> Posting is the agent's own `gh`, after the user's yes. The tool spawns no process and opens no connection. `tests/test_report_issue.py` checks that with an audit hook that would see `subprocess.Popen`, `os.system`, `os.exec*`, `os.posix_spawn`, a fork or a `socket.connect`. Don't give the tool a way to post: the yes must stay the user's, in the conversation.

> [!warning] Scrub first, then cut; learn, then scrub everywhere
> Every part is scrubbed before it is cut: a cut that split a token below its rule's length would leave its head unscrubbed (review round 1, item 3). A value a rule catches in one place is replaced in every place: one pass alone left `qstat -u alice` replaced, but "ran as alice" and `/eagle/proj/alice` in the clear (review round 1, item 1).

## Todo (PLAUSIBLE, from review round 1)
- The commands use `shlex.quote`, which is POSIX-only. Under cmd.exe or PowerShell a title with quotes can break `create_command`. Possible fix: also return argv in the structured answer.
- In swarm or multi-agent mode `recent_calls` is per server process, so one agent's report can list another agent's calls. They are scrubbed.
- A dotfiles bare repo with `--work-tree=$HOME` has no `.git` folder for `_in_work_tree` to see, so a report under the home directory is not known to be inside that work tree.

## See also
[[server]] · [[display]] · [[models]] · [[context]] · [[state]] · [[The MCP tools]] · [[Plugin packaging]]
