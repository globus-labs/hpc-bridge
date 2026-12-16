# issue_report

> [!abstract] Role
> A bug report the agent can hand the user: `report_issue` ([[server]]) drafts a GitHub issue for hpc-bridge's own repo (`globus-labs/hpc-bridge`), scrubbed of anything private, and **never posts it**. The agent posts it with `gh`, and only on the user's explicit yes.

## What it is, in one paragraph
When an agent meets what looks like a bug in hpc-bridge itself (a wrong answer, two answers that contradict, a crash, a refusal whose reason does not hold), it calls `report_issue` with what it was doing, what it expected and what happened. hpc-bridge adds what it knows of the session: its version, Python and OS, the bound facility and route, each block's state, and the one-line summaries of the last calls. The user decides whether the body also quotes hpc-bridge's last notices (the log excerpt, opt-in). The issue is **public**. The body is written to a file outside any git work tree, and the answer carries the `gh` commands that look for a duplicate and post the draft. The module runs no `gh` and opens no connection; it may run `ssh -G`, which reads the local ssh config and connects to nothing (the user's decisions of 2026-12-15: an opt-in excerpt; `gh issue create` on the user's yes, or the text handed over when `gh` is missing or not signed in).

## The design: three layers, in order of trust (review round 2)
1. **Known values, authoritative.** `known_values` collects what the session KNOWS to be private. Each value is replaced wherever it stands as a whole word, whatever its case, until nothing changes.
   - this machine: the login name (`$USER`, `$LOGNAME`, the home's name), the home and the hostname;
   - the remote side: the SSH user and host and the alias. When the target names no user, or the alias has no dot, `ssh -G <alias>` resolves the user and HostName (`resolve_ssh`, cached per alias; off the event loop);
   - the user, node and job a check reported (`last_canary`);
   - every dotted host's first label too (`spark-a7` of `spark-a7.fakelab.org`), and as an endpoint's name spells it (`spark-a7-fakelab-org`);
   - every account: the profile's, a facility endpoint's template default, the session's choice and each shape's config, and the ledger's envelopes, jobs and open blocks;
   - the ledger's scheduler job ids and the blocks' jobs; the endpoint id and the tasks' Globus ids;
   - the facility names the user registered (held, failed, pending, cached) and their hosts.

   A value under 3 characters, a common word or a word of hpc-bridge's own (`never()`: common words, the tool names, every literal the answer models take) is never replaced. Nor is a job id under 5 digits (a year), the bound registry facility's id, or a public host.
2. **A few high-confidence patterns, all linear** (`Scrubber`). These are emails, IPv4 and IPv6, UUIDs and URL userinfo, plus:
   - **credentials:** key=value tokenised (`_kv`: the key decides; a `*PASS*`/`*SECRET*`/`*TOKEN*`/`*KEY*` assignment, `password:`, `client_secret=`), flags (`--password X`, `curl -u user:pw`, `--user user:pw`, `-p` after sshpass/mysql), prose ("<password|passphrase|passcode|token|secret> [is] X" when X looks like one), `.netrc`, URL query secrets, `Authorization`/`Bearer`, PEM/PGP/PuTTY/DER keys, JWTs, token shapes, and long hex/base64;
   - **paths:** ANY absolute POSIX path of two segments or more. It keeps its first segment, and its last only when that is a file name (an extension, no 5-digit run, nothing of a segment before it); the rest becomes `<path>`. That covers paths after `:`, `=` or `file://`, in a PATH list, and behind `host:` (the host too). System paths stay (`/usr`, `/opt`, `/lib`, `/etc`, `/System`, `/dev/null` …: a traceback's frames). Also `C:\Users\x`, `C:/Users/x`, a JSON-escaped `\/home\/x` and `%2F`-encoded paths (decoded first), and `~user` anywhere;
   - **one-line labels** that never take a word of ours: `user=`/`*_USER=`/`UserId=`/`euser =`, `*_ACCOUNT=`/`Account_Name =`, `*_JOBID=`, `*_HOST=`/`NodeList=`, `squeue/qstat/sudo … -u a,b`, `--user X`, `ssh -l`, `su -`, an ssh config `User` line, `uid=N(x)`, a getent line, "for user X", "user X is …", `x@host`, a quoted `"name": "…"`; `--account`, `-A`/`-P` after sbatch/qsub/srun/salloc, the ACCESS/NERSC/NCSA account shapes; the scheduler's own words for job ids (`Submitted batch job`, `job allocation`, `scancel`, `qdel`, `squeue -j`, `job N` with 5+ digits), PBS ids, steps, array tasks, `slurm-N.out`;
   - **hostnames:** nodelists, node shapes (`nid001234`, `login04`, Cray `x…c…s…b…n…`, `polaris-login-02`), ssh's own words ("connect to host", "Connection to", "Permanently added '…'", "Authenticated to", "Connecting to"), and a dotted name under a domain. Under `com net org edu gov mil biz example internal cluster …` one dot is enough; under a TLD that is also a word in code (`info name int app local io ai …`, `id to is it …`) it takes two dots, so `logger.info(`, `self.name`, `np.int` and `config.local` stay; a TLD that is also a file extension (`py md rs pt pl sh …`) is never a host (`setup.py`, `README.en.md`, `model.best.pt`); a name followed by `(` is a call. Public services stay: `globus.org`, `github.com`, `pypi.org`, docs sites, and the registry's login hosts (`_seed_hosts`, read from `catalog/seed/*.yaml`, plus the bound registry entry's `ssh_host`).
3. **The user's review of the whole draft**, before anything is searched or posted. The skill and the tool's description require it, and tell the agent to describe the problem in its own words and hpc-bridge's terms, never pasting raw command or scheduler output or other people's names.

**Nothing is guessed from a label any more.** Round 1 learned values from labels (`qstat -u alice`, "runs as X", "on X", "project X", a table's header) and replaced them everywhere. That over-reached ("runs as expected", "ran on arm64", "project Globus" became placeholders, then wrecked unrelated lines) and still missed as much as it caught.

**The limits, stated plainly:**
- A private value the session does not know and no pattern shapes leaks: another user's name in a scheduler row, a short node name with no label, a homoglyph (`qзmira`). The user's review is the last layer.
- The scrub is a backstop, not a guarantee.

## How it works
- **What a session keeps.** `server._install_recent` (installed by `_register_tools`, after the headlines) wraps the tool manager's `call_tool` and calls `remember` for every call. It keeps the tool, the answer's `summary` (the [[display]] headline, built only from structured fields) and its `notice`, in `AppCtx.recent_calls` ([[context]]): a ring of the newest `RECENT_KEPT` (20), in memory only.
  - A tool name is kept only when it is one of ours (`_TOOL_TITLES`); any other is `<unknown tool>`.
  - A call that raised keeps its error's type only. FastMCP's validation error quotes the call's arguments (pydantic's `input_value=…`).
  - report_issue's own calls are not kept.
- **On the event loop, then in a thread.** `server.report_issue` builds `Setting` (`_report_setting`) and reads `known_values` and the recent calls on the loop: the ledger's SQLite connection belongs to its thread. Then it runs `draft` through `asyncio.to_thread`: its `ssh -G`, its patterns and its file never hold up the server.
- **`public` by provenance** (`_report_setting`, review round 2, A1). The bound entry came from the registry: its `facility_key` is not the session key, and its id is in none of the session's own sets (`session_facilities`, `failed_details`, `pending_facility_cache`, `from_cache`). Or the startup pin resolved in the registry. Only then is the facility's id shown and its `ssh_host` public. A failed self-registered facility is `<facility>`, and its host is a known value.
- **The draft** (`draft`). It refuses when `happened` is empty.
  - **Sections:** What happened · What was expected · What the agent was doing · Environment · Recent tool calls, then the Log excerpt only with `include_log_excerpt=True`. The same sections are in `.github/ISSUE_TEMPLATE/agent-report.md`.
  - **Every part is bounded first** (`_bound`, `INPUT_MAX` = 4,000 characters, trimmed at whitespace BEFORE the scrub; the rest is dropped and never published, so no fragment survives). It is then cleaned (`clean`: terminal escapes and invisible characters out, Unicode Cf/Zl/Zp/Cc and U+00AD, U+034F, U+180E, U+2060–2064, Hangul fillers and tag characters, so a zero-width joiner never splits a value; `%2F`, `%40`, `%7E`, `%3A` and `\/` decoded), scrubbed, and only then cut for show (`FIELD_MAX`, `FACILITY_SAID_MAX`, `TITLE_MAX`).
  - **The title** is the agent's `title`, else the first meaningful line of the scrubbed `happened`: no fence, quote, heading or list marker (`_title_line`).
  - **@mentions** are broken with an empty HTML comment wherever GitHub reads one, `(?:^|\W)@name` (`defuse`: `@<!-- -->name`). The title, which renders no HTML, loses the `@`. The excerpt sits in a code fence.
  - **The counts are what is visible:** the placeholders the finished title and body show, after every cut. The footer, `scrubbed` and the headline say the same numbers.
- **The excerpt** (`_excerpt`): the notices of the last `EXCERPT_CALLS` (8) calls that gave one. Each is bounded, scrubbed, then cut to `EXCERPT_NOTICE_MAX` (600), keeping the newest first until `EXCERPT_MAX` (4,000) characters. It sits in a `text` fence and says it is there because the user agreed. The recent calls and the excerpt are listed in the order the calls finished.
- **Linear time.** Every pattern has bounded quantifiers and starts only at a token's start (a look-behind), so its time is linear in the text's length. A key=value is tokenised: the key is read first, then classified. `tests/test_report_issue_r2.py` scrubs 100 KB of each adversarial shape (`1.1.…`, `a@a.a.…`, `ssh ssh …`, …) in under a second each. The round-1 build took 97 s on 30 KB of `1.1.`: its secret rules of the form `\b[\w.-]*` + a credential word re-scanned from every position (measured: 7 s each on 15 KB).
- **Where the body goes** (`write_body`). It tries `reports/` under `CLAUDE_PLUGIN_DATA`, then `reports/` under hpc-bridge's state directory ([[state]] `_state_dir`), then a fresh private temporary directory: the first outside every git work tree. The directory is created 0700, the file 0600 with a name of its own. When every candidate is inside a work tree, no file is written: `body_file` is null, and the body goes on standard input through a QUOTED here-document, so the shell expands nothing in it (backticks, `$HOME`): `gh issue create --repo globus-labs/hpc-bridge --title … --body-file - <<'HPCB_BODY'`, then the body, then a line `HPCB_BODY` (`_heredoc_word` picks a word no line of the body is).
- **The commands.**
  - `search_command` is `gh issue list --repo globus-labs/hpc-bridge --search "<terms>" --state all`, its terms only hpc-bridge's own words: the tools the report names and the states from `vocabulary()`.
  - `create_command` is `gh issue create --repo globus-labs/hpc-bridge --title <title> --body-file <body_file>`, with **no `--label`**: whether there is an `agent-report` label is the user's call.
  - The notice gives the order: show the whole draft first, which the user reviews before anything is searched or posted; offer the excerpt; then search for a duplicate and offer a comment on one; post only on the user's explicit yes; hand over the text at `issues/new` without `gh`.
- **The answer** ([[models]] `IssueDraft`): `summary · phase · title · body_file` lead, then `search_command`, `create_command`, `log_excerpt`, `scrubbed`, `body`, `notice`. The headline (`display._issue`) never shows the title.
- **The tool's surface.** It is always registered, with reach on or off. Its description carries the rule for a harness that never loads the skill. Its annotations say it is closed-world and not destructive (`_LOCAL_DRAFT`).

> [!warning] It never posts, and never runs `gh`
> Posting is the agent's own `gh`, after the user's yes. The tool runs no `gh` and opens no connection. `tests/test_report_issue.py` checks that with an audit hook that would see `subprocess.Popen`, `os.system`, `os.exec*`, `os.posix_spawn`, a fork or a `socket.connect`. Its session names its user and an FQDN host, so no `ssh -G` runs there either.

> [!warning] Bound, then clean, then scrub, then cut
> A field is trimmed BEFORE the scrub only at whitespace, and what is trimmed is dropped, never shown. A cut for show comes only AFTER the scrub: a cut that split a token below its rule's length would leave its head unscrubbed.

## Todo (PLAUSIBLE, from review round 1)
- The commands use `shlex.quote`, which is POSIX-only. Under cmd.exe or PowerShell a title with quotes can break `create_command`. Possible fix: also return argv in the structured answer.
- In swarm or multi-agent mode `recent_calls` is per server process, so one agent's report can list another agent's calls. They are scrubbed.
- A dotfiles bare repo with `--work-tree=$HOME` has no `.git` folder for `_in_work_tree` to see.

## See also
[[server]] · [[display]] · [[models]] · [[context]] · [[state]] · [[The MCP tools]] · [[Plugin packaging]]
