# shellcheck shell=bash
# The wrapper one attempt of one batch row runs on its worker (hpc_bridge.row_engine.task_script; vault
# Modules/row_engine.md). Not run on its own: task_script sends, as the task's script, the wrong-block guard, then one
# assignment per row value — the `__hb_<NAME>` variables in capitals below, each a shell-quoted word, never code — and
# then this file, unchanged. The row's command arrives base64-encoded (__hb_COMMAND_B64) and its field values as
# HPCB_F_* exports (__hb_FIELDS_SH): no value is ever part of this text.
#
# The pieces that are code, built by task_script and run where this file evals them: __hb_SCRUB_SH (hpc-bridge's own
# endpoint venv out of PATH), __hb_REMAINING_SH (the block's remaining walltime, read in the block), __hb_SESSION_SH
# (the session's cwd and env, replayed read-only), __hb_ENV_SH (the batch's block environment), __hb_FIELDS_SH (the
# row's HPCB_F_* exports), __hb_GPU_SH (the row's GPUs, by the block's GPU kind). __hb_SLOT is 1 for a sized row
# (batch row sizing: its CPUs, GPUs and memory claimed on the node), empty for an unsized one.
umask 077
exec 3>&1 4>&2 2>/dev/null
eval "$__hb_SCRUB_SH"
__hb_rd=$__hb_RD
__hb_t="$__hb_rd/tasks/$__hb_INDEX"
__hb_a="$__hb_rd/tasks/$__hb_INDEX/attempt-$__hb_ATTEMPT"
eval "$__hb_REMAINING_SH"
__hb_host=$(hostname 2>/dev/null)
__hb_out() {
  printf '%s {"index": %s, "attempt": %s, "job": "%s", "host": "%s", "workers": "%s"' \
    "$__hb_MARK" "$__hb_INDEX" "$__hb_ATTEMPT" "$__hb_j" "$__hb_host" "${PARSL_WORKER_COUNT:-}" >&3
  printf ', "remaining_s": %s, "ended": %s%s}\n' "${__hb_rem:-null}" "${__hb_now:-$(date +%s)}" "$1" >&3
}
# `ended`: when `remaining_s` was read (REMAINING_SH's own `__hb_now`), never when the result is written — a row that
# waited for a slot in between would overstate the block's end by that wait
__hb_fail() {
  __hb_out ', "rc": 1, "error_b64": "'"$(printf %s "$1" | base64 | tr -d '\n')"'"'
  exit 0
}
# the node's TMPDIR cannot hold the row's pipes: it ran nothing — back to the backlog, the batch paused naming why
__hb_nopipe() {
  echo "$__hb_NO_SPACE_RC" > "$__hb_a/rc"
  __hb_x=$(printf '%s; nothing ran' "$1" | base64 | tr -d '\n')
  __hb_out ', "rc": '"$__hb_NO_SPACE_RC"', "why": "tmpdir", "ran": false, "error_b64": "'"$__hb_x"'"'
  exit 0
}
__hb_e=$(mkdir -p "$__hb_t" 2>&1) || __hb_fail "cannot create $__hb_t: $__hb_e"
__hb_free=$(df -Pk "$__hb_t" | awk 'NR==2{print $4}')
case "$__hb_free" in ''|*[!0-9]*) ;; *)
  if [ "$__hb_free" -lt "$__hb_MIN_FREE_KB" ]; then
    __hb_out ', "rc": '"$__hb_NO_SPACE_RC"', "no_space": true, "free_kb": '"$__hb_free"; exit 0; fi;;
esac
if ! __hb_e=$(mkdir "$__hb_a" 2>&1); then
  [ -d "$__hb_a" ] && { __hb_out ', "duplicate": true'; exit 0; }
  __hb_fail "cannot claim $__hb_a: $__hb_e"
fi
exec 2>"$__hb_a/.wrapper.err"   # the wrapper's own stderr, from its claim on: quoted when a result says nothing
if [ -e "$__hb_rd/$__hb_CANCEL_MARKER" ]; then
  echo "$__hb_CANCEL_RC" > "$__hb_a/rc"; __hb_out ', "rc": '"$__hb_CANCEL_RC"', "cancelled": true, "ran": false'; exit 0
fi
__hb_cpus=""; __hb_gids=""; __hb_lk=""; __hb_fd=20
if [ -n "$__hb_SLOT" ]; then
  # A row's slot: its CPUs — and GPUs — claimed on the node with one lock per device under
  # ${TMPDIR:-/tmp}/hpcb-slots-<uid>-<job>-<token>/: an aligned slot first (the next k CPUs of the block's measured
  # order, SMT siblings adjacent), else any k free CPUs (rows of other sizes share the block). With `flock` the lock is
  # an open file the row's processes inherit, so it is let go when the last of them exits (a killed wrapper included);
  # without it, a directory naming the wrapper's and the command's pids, taken over once both are gone. A row that finds
  # no free slot within its wait runs nothing (`slot_busy`, NO_SLOT_RC) and goes back to the backlog.
  __hb_jn=$(printf %s "${__hb_j:-nojob}" | tr -c 'A-Za-z0-9._-' _)
  __hb_slotdir="${TMPDIR:-/tmp}/hpcb-slots-$(id -u)-${__hb_jn}${__hb_SLOT_TOKEN}"
  __hb_unsafe=""; __hb_unmade=""
  # the lock directory is this user's alone: its name carries the block's random token (the server's, never on disk
  # before the first row makes it: another user cannot make it first), made here with mode 700, or — made by an
  # earlier row — a real directory (no symlink) this user owns, mode 700; anything else there, the row runs nothing. A
  # directory that could not be made (nothing at the path: a full or read-only /tmp, no permission) is said as such.
  if ! __hb_e=$(mkdir -m 700 "$__hb_slotdir" 2>&1); then
    if [ ! -e "$__hb_slotdir" ] && [ ! -L "$__hb_slotdir" ]; then
      __hb_unmade=$(printf %s "$__hb_e" | tr '\n' ' ')
    elif [ -L "$__hb_slotdir" ] || [ ! -d "$__hb_slotdir" ] || [ ! -O "$__hb_slotdir" ]; then
      __hb_unsafe="it is not a directory of this user's"
    else
      case "$(ls -ld "$__hb_slotdir" 2>/dev/null)" in drwx------*) ;; *) __hb_unsafe="its mode is not 700";; esac
    fi
  fi
  __hb_refuse() {
    echo "$__hb_LOCK_DIR_RC" > "$__hb_a/rc"
    if [ -n "$__hb_unmade" ]; then
      __hb_x="the slot lock directory ${__hb_slotdir} could not be made ($__hb_unmade)"
    else
      __hb_x="the slot lock directory ${__hb_slotdir} is not private to this user: $__hb_unsafe"
      __hb_x="$__hb_x (another user may have made it)"
    fi
    __hb_x=$(printf '%s; nothing ran' "$__hb_x" | base64 | tr -d '\n')
    __hb_out ', "rc": '"$__hb_LOCK_DIR_RC"', "why": "lock_dir", "ran": false, "error_b64": "'"$__hb_x"'"'
    exit 0
  }
  [ -n "$__hb_unsafe$__hb_unmade" ] && __hb_refuse
  __hb_fl=""; command -v flock >/dev/null 2>&1 && __hb_fl=1
  __hb_take() {
    if [ -n "$__hb_fl" ]; then
      __hb_lf="$__hb_slotdir/$1-$2.lock"
      if [ -L "$__hb_lf" ]; then __hb_unsafe="$__hb_lf is a symlink"; __hb_free; __hb_refuse; fi
      eval "exec $__hb_fd<>\"\$__hb_lf\"" 2>/dev/null || return 1   # read-write: never truncates what it opens
      if flock -n "$__hb_fd" 2>/dev/null; then __hb_lk="$__hb_lk $__hb_fd"; __hb_fd=$((__hb_fd + 1)); return 0; fi
      eval "exec $__hb_fd>&-"; return 1
    fi
    # a directory claim names the row's wrapper (and, once it runs, its command): stale only when every pid it names
    # is gone — the wrapper holds its claim until its release, after the command is gone (review R2-F)
    __hb_ld="$__hb_slotdir/$1-$2.d"
    if mkdir "$__hb_ld" 2>/dev/null; then echo $$ > "$__hb_ld/pid"; __hb_lk="$__hb_lk $__hb_ld"; return 0; fi
    __hb_lp=$(cat "$__hb_ld/pid" 2>/dev/null); __hb_live=""
    for __hb_y in $__hb_lp; do kill -0 "$__hb_y" 2>/dev/null && __hb_live=1; done
    if [ -n "$__hb_lp" ] && [ -z "$__hb_live" ] && mv "$__hb_ld" "$__hb_ld.$$" 2>/dev/null; then
      # what was moved must be the claim judged dead: another row may have taken it over in between (best effort:
      # put it back when nothing took its place; the slot is busy either way)
      if [ "$(cat "$__hb_ld.$$/pid" 2>/dev/null)" != "$__hb_lp" ]; then
        [ -e "$__hb_ld" ] || mv "$__hb_ld.$$" "$__hb_ld" 2>/dev/null
        return 1
      fi
      rm -rf "$__hb_ld.$$"
      if mkdir "$__hb_ld" 2>/dev/null; then echo $$ > "$__hb_ld/pid"; __hb_lk="$__hb_lk $__hb_ld"; return 0; fi
    fi
    return 1
  }
  __hb_gone() {   # an abort (the CANCELLED marker) while the row waited for its slot: it runs nothing
    if [ -e "$__hb_rd/$__hb_CANCEL_MARKER" ]; then
      __hb_free
      echo "$__hb_CANCEL_RC" > "$__hb_a/rc"
      __hb_out ', "rc": '"$__hb_CANCEL_RC"', "cancelled": true, "ran": false'; exit 0
    fi
  }
  __hb_free() {   # a directory claim goes only while it is still this row's (its pid file names this wrapper first)
    for __hb_x in $__hb_lk; do
      case "$__hb_x" in
        /*) __hb_y=""; read -r __hb_y __hb_rest < "$__hb_x/pid"; [ "$__hb_y" = "$$" ] && rm -rf "$__hb_x";;
        *) eval "exec $__hb_x>&-";;
      esac
    done
    __hb_lk=""; __hb_fd=20
  }
  __hb_slots() {   # an aligned slot: the next k CPUs of the measured order, all free (siblings stay together)
    set -- $__hb_CPU_IDS
    while [ $# -ge "$__hb_CORES" ]; do
      __hb_cpus=""; __hb_ok=1; __hb_q=0
      while [ "$__hb_q" -lt "$__hb_CORES" ]; do
        if [ -n "$__hb_ok" ] && __hb_take cpu "$1"; then __hb_cpus="${__hb_cpus:+$__hb_cpus,}$1"; else __hb_ok=""; fi
        shift; __hb_q=$((__hb_q + 1))
      done
      [ -n "$__hb_ok" ] && return 0
      __hb_free
    done
    return 1
  }
  __hb_any() {   # else any k free CPUs (rows of other sizes on the block left no aligned slot)
    __hb_cpus=""; __hb_n=0
    for __hb_i in $__hb_CPU_IDS; do
      [ "$__hb_n" -ge "$__hb_CORES" ] && break
      __hb_take cpu "$__hb_i" && { __hb_cpus="${__hb_cpus:+$__hb_cpus,}$__hb_i"; __hb_n=$((__hb_n + 1)); }
    done
    [ "$__hb_n" -ge "$__hb_CORES" ] && return 0
    __hb_free; return 1
  }
  __hb_cw=$(( $(date +%s) + __hb_CLAIM_WAIT_S ))
  while :; do
    __hb_gone
    __hb_gids=""; __hb_ng=0
    if __hb_slots || __hb_any; then
      for __hb_i in $__hb_GPU_IDS; do
        [ "$__hb_ng" -ge "$__hb_GPUS" ] && break
        __hb_take gpu "$__hb_i" && { __hb_gids="${__hb_gids:+$__hb_gids,}$__hb_i"; __hb_ng=$((__hb_ng + 1)); }
      done
      [ "$__hb_ng" -ge "$__hb_GPUS" ] && break
    fi
    __hb_free
    [ -n "$__hb_unsafe" ] && __hb_refuse
    if [ "$(date +%s)" -ge "$__hb_cw" ]; then
      echo "$__hb_NO_SLOT_RC" > "$__hb_a/rc"
      __hb_out ', "rc": '"$__hb_NO_SLOT_RC"', "slot_busy": true, "ran": false'; exit 0
    fi
    sleep 1
  done
  __hb_gone
fi
__hb_oomc() {
  [ -r /sys/fs/cgroup/cgroup.controllers ] || return 0
  __hb_om=0; __hb_op=$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup 2>/dev/null)
  while [ -n "$__hb_op" ] && [ "$__hb_op" != / ]; do
    __hb_ov=$(awk '$1 == "oom_kill" {print $2}' "/sys/fs/cgroup$__hb_op/memory.events" 2>/dev/null)
    case "$__hb_ov" in ''|*[!0-9]*) ;; *) [ "$__hb_ov" -gt "$__hb_om" ] && __hb_om=$__hb_ov;; esac
    __hb_op=${__hb_op%/*}
  done
  echo "$__hb_om"
}
__hb_o0=$(__hb_oomc)
__hb_tok=$__hb_TOKEN
__hb_nl=""; ps -o nlwp= -p $$ >/dev/null 2>&1 && __hb_nl="-o nlwp="   # procps tells threads; BSD ps does not
__hb_ps=""; ps -o pid= -p $$ >/dev/null 2>&1 && __hb_ps=1               # a node with no ps: /proc (`__hb_members`)
# The row's processes, one "pid kB threads comm" line each: its process group, every descendant of its shell (a child
# that left the group — coreutils `timeout`, setsid — included) and, on Linux, every process of this user carrying the
# row's token in its environment (one that was reparented). One `ps` snapshot.
__hb_members() {
  __hb_tp=""
  [ -d /proc/self ] && __hb_tp=$(grep -l -s -a -F "HPCB_ROW_TOKEN=$__hb_tok" /proc/[0-9]*/environ 2>/dev/null \
    | sed 's#^/proc/\([0-9][0-9]*\)/environ$#\1#' | tr '\n' ' ')
  if [ -n "$__hb_ps" ]; then
    ps -A -o pid= -o ppid= -o pgid= -o rss= $__hb_nl -o comm= 2>/dev/null \
      | awk -v g="$__hb_c" -v tp="$__hb_tp" -v nl="${__hb_nl:+1}" '
        BEGIN { n = split(tp, a, " "); for (i = 1; i <= n; i++) tok[a[i]] = 1 }
        $1 ~ /^[0-9]+$/ { k++; pid[k] = $1; pp[k] = $2; th[k] = (nl ? $5 : 0); cm[k] = (nl ? $6 : $5); rs[k] = $4
          if ($1 == g || $3 == g || ($1 in tok)) mem[$1] = 1 }
        END {
          do { more = 0
            for (i = 1; i <= k; i++) if (!(pid[i] in mem) && (pp[i] in mem)) { mem[pid[i]] = 1; more = 1 }
          } while (more)
          for (i = 1; i <= k; i++) if (pid[i] in mem) print pid[i], rs[i], th[i], cm[i]
        }'
  else   # a node with no `ps` (a minimal image): its tree and its token's processes, read from /proc
    __hb_tree
    awk -v p="$__hb_all $__hb_tp" 'BEGIN { n = split(p, P, " ")
      for (i = 1; i <= n; i++) { if (P[i] in seen) continue; seen[P[i]] = 1
        f = "/proc/" P[i] "/status"; nm = ""; th = 0; rs = 0
        while ((getline l < f) > 0) { split(l, x, " ")
          if (x[1] == "Name:") nm = x[2]; else if (x[1] == "Threads:") th = x[2]; else if (x[1] == "VmRSS:") rs = x[2] }
        close(f)
        if (nm != "") print P[i], rs, th, nm } }'
  fi
}
# The row's tree from the command's own shell, as pids in `__hb_all` (Linux: the children each process's MAIN thread
# started, /proc/<pid>/task/<pid>/children, read with the shell's builtins — no process started, no scan of every
# process, and one read per process however many threads it has: review round 1, a row of 6000 threads. A child
# another thread started is the full look's, through `ps`, and its token's.)
__hb_tree() {
  __hb_q=$__hb_c; __hb_all=""
  while [ -n "$__hb_q" ]; do
    __hb_n=""
    for __hb_x in $__hb_q; do
      __hb_all="$__hb_all $__hb_x"
      __hb_z=""; { read -r __hb_z < "/proc/$__hb_x/task/$__hb_x/children"; } 2>/dev/null; __hb_n="$__hb_n $__hb_z"
    done
    case "$__hb_n" in *[0-9]*) __hb_q=$__hb_n;; *) __hb_q="";; esac
  done
}
# awk's kb(pid), Linux: a process's memory as it is read, in kB. Its Pss (/proc/<pid>/smaps_rollup: a page shared
# copy-on-write by a forked pool counts once, split among its sharers); its RSS (/proc/<pid>/status), which counts a
# shared page once per process, where that file is unreadable; 0 for a process that has ended. Never the RSS that `ps`
# listed: of a pool whose workers ended between the two, it was several times what the row had, and the row was killed.
__hb_kb='function kb(p,  f, l, x, m) {
    f = "/proc/" p "/smaps_rollup"
    while ((getline l < f) > 0) if (l ~ /^Pss:/) { split(l, x, " "); m = x[2] }
    close(f)
    if (!m) { f = "/proc/" p "/status"
      while ((getline l < f) > 0) if (l ~ /^VmRSS:/) { split(l, x, " "); m = x[2] }
      close(f) }
    return m + 0 }'
# The row's memory now and its threads: Linux sums each process's kb(), elsewhere its RSS as `ps` lists it, which
# counts a shared page once per process. The command's own shell (it waits for the command) is no
# thread of the row's. Then, on Linux, how many of its threads are RUNNABLE — state R in /proc/<pid>/task/<tid>/stat:
# running, or waiting for a CPU; an idle shell, `timeout` or a sleeping interpreter is not (the Anvil live test, F1)
# — or -1 where that cannot be read; and whether a process of it is `srun` (a step of the row's own: it runs where
# Slurm places it, not on the row's slot, and outside this watch — F3). "kB threads runnable srun", one line.
# The thread states are read for at most WATCH_THREAD_CAP threads of each process (review round 1: a row of thousands
# of threads — an idle pool — cost the watcher a quarter to half a CPU, and their paths in one awk argument passed
# Linux's 128 KiB cap, so the look printed nothing): a process's busy threads beyond them are not counted — a lower
# bound, which still sees an oversubscribed row's processes of few threads each (OpenMP, a pool of processes). The paths
# go to awk on its standard input, never in an argument.
__hb_sample() {
  __hb_ms=$(__hb_members)
  { printf '%s\n' "$__hb_ms"
    if [ -r /proc/self/stat ]; then
      while read -r __hb_x __hb_y; do
        [ -n "$__hb_x" ] || continue
        __hb_n=0
        for __hb_y in /proc/"$__hb_x"/task/[0-9]*; do
          __hb_n=$((__hb_n + 1)); [ "$__hb_n" -gt "$__hb_THREAD_CAP" ] && break
          printf '%s/stat\n' "$__hb_y"
        done
      done <<__HB_EOF
$__hb_ms
__HB_EOF
    fi; } | awk -v g="$__hb_c" -v px="$([ -r /proc/self/stat ] && echo 1)" "$__hb_kb"'
    /^\// { lx = 1; if ((getline l < $0) > 0) { sub(/^.*\) /, "", l); if (substr(l, 1, 1) == "R") rn++ }
      close($0); next }
    NF >= 4 { mem += px ? kb($1) : $2
      if (!($1 == g && $4 ~ /(^|\/)-?(ba|da|k)?sh$/)) thr += $3
      if ($4 ~ /(^|\/)srun$/) sr = 1 }
    END { printf "%d %d %d %d\n", mem, thr, (lx ? rn : -1), sr }'
}
# A quick look (Linux; the fast looks between the full ones, F2): the memory of the row's tree alone (`__hb_tree`), read
# by one awk — no scan of every process, no environ read (a look every 0.2 s must cost next to nothing). A process that
# left the tree (setsid, reparented) is the full look's, once a second.
__hb_quick() {
  __hb_tree
  awk -v p="$__hb_all" "$__hb_kb"'
    BEGIN { n = split(p, P, " "); for (i = 1; i <= n; i++) mem += kb(P[i]); printf "%d\n", mem }'
}
# A signal to the row: its process group and every process __hb_members finds (the ones killed are the ones measured).
# The members are listed BEFORE the group is signalled: listed after, the group's signal had often ended the row's
# shell already, and a child that left the group was reparented out of the tree — off Linux, where no token finds it,
# it outlived the kill (macOS, 2026-11-11; the watcher's own TERM is the other half, below).
__hb_kill() {
  __hb_kl=$(__hb_members | awk '{print $1}')
  kill -"$1" -- "-$__hb_c" 2>/dev/null
  for __hb_x in $__hb_kl; do kill -"$1" "$__hb_x" 2>/dev/null; done
}
__hb_t0=$(printf %s "${EPOCHREALTIME:-}" | tr , .)
__hb_start=$(date +%s)
[ -n "$__hb_t0" ] || __hb_t0=$__hb_start
printf '{"index": %s, "attempt": %s, "job": "%s", "host": "%s", "start": %s, "remaining_s": %s}\n' \
  "$__hb_INDEX" "$__hb_ATTEMPT" "$__hb_j" "$__hb_host" "$__hb_start" "${__hb_rem:-null}" > "$__hb_a/meta.json"
# the stream FIFOs live in a directory of the row's own (mktemp -d: an unguessable name, mode 700), never at a name
# another user of the node's shared TMPDIR could plant first; each step is checked
__hb_td=$(mktemp -d "${TMPDIR:-/tmp}/hpcb.XXXXXX" 2>&1) \
  || __hb_nopipe "no private directory for the row's output pipes in ${TMPDIR:-/tmp}: $__hb_td"
__hb_f="$__hb_td/s"
__hb_e=$(mkfifo "$__hb_f.o" "$__hb_f.e" "$__hb_f.t" "$__hb_f.u" "$__hb_f.p" "$__hb_f.q" 2>&1) \
  || { rm -rf "$__hb_td"; __hb_nopipe "cannot make the row's output pipes in $__hb_td: $__hb_e"; }
# On Ubuntu from 25.10 `tee` and `tail` are uutils' (Rust), and neither can hold a row's output: its `tee` 0.10 crashes
# as it starts where the user's open pipes just pass the kernel's limit (fs.pipe-user-pages-soft, about 1,000 pipes: a
# node full of rows; uutils/coreutils #15709), and the row then lost its output, or died of SIGPIPE (141) on the next
# write; its `tail` opens a FIFO again by its name, and waits for a writer that may have gone (until the readers are
# killed, about 10 s). GNU's are always beside them there, by these names.
__hb_tee=tee; __hb_tail=tail
command -v gnutee > /dev/null 2>&1 && __hb_tee=gnutee
command -v gnutail > /dev/null 2>&1 && __hb_tail=gnutail
"$__hb_tail" -c "$__hb_TAIL_BYTES" < "$__hb_f.t" > "$__hb_a/.stdout.tail" 3>&- 4>&- &
__hb_p1=$!
{ head -c "$__hb_CAP_BYTES" > "$__hb_a/stdout"; wc -c | tr -d ' ' > "$__hb_a/.stdout.dropped"; } \
  < "$__hb_f.p" > /dev/null 3>&- 4>&- &
__hb_p2=$!
"$__hb_tail" -c "$__hb_STDERR_TAIL_BYTES" < "$__hb_f.u" > "$__hb_a/.stderr.tail" 3>&- 4>&- &
__hb_p3=$!
{ head -c "$__hb_CAP_BYTES" > "$__hb_a/stderr"; wc -c | tr -d ' ' > "$__hb_a/.stderr.dropped"; } \
  < "$__hb_f.q" > /dev/null 3>&- 4>&- &
__hb_p4=$!
"$__hb_tee" "$__hb_f.t" < "$__hb_f.o" > "$__hb_f.p" 3>&- 4>&- &
__hb_t1=$!
"$__hb_tee" "$__hb_f.u" < "$__hb_f.e" > "$__hb_f.q" 3>&- 4>&- &
__hb_t2=$!
times > "$__hb_a/.times0"
# The launch's own stderr is set aside (`launch.err`), and only bash's own diagnostics there are folded into the
# wrapper's (below) — never its job-control chatter, such as `child setpgid (<pid> to <pid>): Operation not permitted`:
# the command's shell, forked, could not put itself in the group the wrapper's own setpgid had made for it (macOS under
# load: about 1 launch in 20, 2026-12-08). Expected noise, never a failure of the row's: the group was made.
exec 5>&2 2> "$__hb_td/launch.err"
set -m
(
  export HPCB_ROW_INDEX="$__hb_INDEX" HPCB_ATTEMPT="$__hb_ATTEMPT" HPCB_TASK_DIR="$__hb_a" HPCB_ROW_TOKEN="$__hb_tok"
  eval "$__hb_SESSION_SH"
  eval "$__hb_SCRUB_SH"
  if [ -n "$__hb_ENV_SH" ]; then __hb_env_mark="$__hb_a/.env_refused"; eval "$__hb_ENV_SH"; fi
  if [ -n "$__hb_SLOT" ]; then
    # The row's environment, set AFTER the session's (overriding it): its claimed CPUs, every thread count its
    # libraries read = its cores, a nested `srun` that shares the pool's step (SLURM_OVERLAP), asks for its cores and
    # can run on Slurm 23.11+ (below), and — on a block with GPUs — its own GPUs only (__hb_GPU_SH; none for a CPU row).
    export HPCB_SLOT_CPUS="$__hb_cpus" HPCB_SLOT_GPUS="$__hb_gids"
    export OMP_NUM_THREADS="$__hb_CORES" MKL_NUM_THREADS="$__hb_CORES" OPENBLAS_NUM_THREADS="$__hb_CORES" \
      NUMEXPR_NUM_THREADS="$__hb_CORES" PYTHON_CPU_COUNT="$__hb_CORES" SLURM_CPUS_PER_TASK="$__hb_CORES" \
      SRUN_CPUS_PER_TASK="$__hb_CORES" SLURM_OVERLAP=1
    # A row's own `srun` (the Anvil live test, F3) inherits the block job's and the worker launcher step's Slurm
    # variables, two of which break it on Slurm 23.11+: SLURM_TRES_PER_TASK — the job's `cpu=<the block's CPUs>`, which
    # srun reads as --tres-per-task — disagreeing with the row's SLURM_CPUS_PER_TASK ("cpus-per-task set by two
    # different environment variables"), and the launcher step's SLURM_CPU_BIND* — a mask_cpu of the block's CPUs,
    # outside any step the row starts ("CPU binding outside of job step allocation"). The cpu= part is made the row's
    # cores and the rest kept (a GPU per task stays the step's), only where the job set it: Slurm before 23.11 sets
    # none, and none is made up. No binding is inherited: Slurm binds the step as it binds any. The step then runs on
    # CPUs Slurm picks within the block, NOT on the row's slot (a step over the job's CPUs pinned to the row's would
    # need srun's own options rewritten — documented, and the result says when a row ran one: `srun`).
    unset SLURM_CPU_BIND SLURM_CPU_BIND_LIST SLURM_CPU_BIND_TYPE SLURM_CPU_BIND_VERBOSE
    if [ -n "${SLURM_TRES_PER_TASK+x}" ]; then
      __hb_x=",$SLURM_TRES_PER_TASK,"
      while :; do
        case "$__hb_x" in
          (*,cpu[=:]*) __hb_y=${__hb_x#*,cpu[=:]}; __hb_x="${__hb_x%%,cpu[=:]*},${__hb_y#*,}";;
          (*) break;;
        esac
      done
      __hb_x=${__hb_x#,}; __hb_x=${__hb_x%,}
      export SLURM_TRES_PER_TASK="cpu=$__hb_CORES${__hb_x:+,$__hb_x}"
      unset __hb_x __hb_y
    fi
    eval "$__hb_GPU_SH"
  fi
  eval "$__hb_FIELDS_SH"
  # pinned to the claimed CPUs (taskset on the command's own shell: what it starts inherits)
  if [ -n "$__hb_PIN" ]; then
    __hb_self=${BASHPID:-}
    [ -z "$__hb_self" ] && [ -r /proc/self/stat ] && read -r __hb_self __hb_rest < /proc/self/stat
    [ -z "$__hb_self" ] && __hb_self=$(sh -c 'echo $PPID')
    if command -v taskset >/dev/null 2>&1 && taskset -cp "$__hb_cpus" "$__hb_self" >/dev/null 2>&1; then
      : > "$__hb_a/.pinned"
    fi
  fi
  (env -u OMP_NUM_THREADS -u OMP_THREAD_LIMIT nproc || getconf _NPROCESSORS_ONLN) 2>/dev/null | head -n 1 \
    > "$__hb_a/.nproc"
  : > "$__hb_f.go" 2>/dev/null   # the user's command starts now: its young window counts from here (node-local)
  eval "$(printf %s "$__hb_COMMAND_B64" | base64 --decode)"
) > "$__hb_f.o" 2> "$__hb_f.e" < /dev/null 3>&- 4>&- 5>&- &
__hb_c=$!
set +m
exec 2>&5 5>&-
if [ -n "$__hb_SLOT" ]; then
  # Once the command runs, the claim is ITS too: a directory claim names the wrapper and the command (stale only when
  # both are gone: a killed wrapper leaves its command holding the slot), and the wrapper lets go of its own copies of
  # the lock files — the command's processes (and the stream readers, until its streams close) hold them, while the
  # watcher and the cleanup, started after this, never do (a `sleep` of theirs would hold the slot past the row).
  for __hb_x in $__hb_lk; do
    case "$__hb_x" in /*) echo "$$ $__hb_c" > "$__hb_x/pid";; *) eval "exec $__hb_x>&-";; esac
  done
fi
# The watcher: the deadline, the cancel marker and the row's use, every WATCH_POLL_S — every WATCH_FAST_S while a row
# with a memory limit is young (its first WATCH_YOUNG looks) or grew, since the last look, by its limit's
# 1/WATCH_GROW_SHARE (at least 16 MB) a second or more toward its limit (the Anvil live test, F2: a row allocating 2 GB
# at once peaked at 2 GB on a 1 GB slot before the 1 s look saw it). The fast looks are quick (`__hb_quick`; one a
# second is full) and need a node whose /proc lists each task's children (Linux); elsewhere, or where `sleep` takes no
# fraction, the looks stay a second apart. A burst within one look can still pass the limit.
# - The young window counts from the user's command, not from the watcher: a slow env activation never eats it (review
#   round 1) — the row marks its start node-locally (`$__hb_f.go`).
# - Growth is judged against the last look of the same kind, per second: a quick look sees the row's tree, a full one
#   more (a reparented process, the group), so the two never read as growth between them.
# - The runnable-thread counts (F1) stay in the watcher, and go to the results directory every WATCH_FLUSH_LOOKS looks
#   and when the watch ends — its end, the command's, or the wrapper's TERM: never a write a look (review round 1: GPFS
#   on Anvil, ~127 metadata writes a second for a full node). Its sleeps are waited on, so a TERM is taken at once.
(
  __hb_dl=$((__hb_start + __hb_WALLTIME))
  __hb_pk=0; __hb_th=0; __hb_ns=0; __hb_no=0; __hb_lw=0; __hb_sr=0; __hb_fq=0
  __hb_u=0; __hb_pq=""; __hb_uq=0; __hb_pf=""; __hb_uf=0
  __hb_fs=""; __hb_yn=0
  if [ -n "$__hb_MEMORY_KB" ] && [ -r "/proc/$__hb_c/task/$__hb_c/children" ]; then
    __hb_fs=$__hb_FAST_S; __hb_yn=$__hb_YOUNG_LOOKS
  fi
  __hb_flush() { [ "$__hb_ns" -gt 0 ] && [ "$__hb_ns" != "$__hb_lw" ] && echo "$__hb_ns $__hb_no" > "$__hb_a/.rq"
    __hb_lw=$__hb_ns; }
  trap '__hb_flush; exit 0' TERM
  __hb_nx=${__hb_fs:-$__hb_POLL_S}
  while :; do
    __hb_du=$__hb_FAST_PER_S; [ "$__hb_nx" = "$__hb_fs" ] && __hb_du=1
    sleep "$__hb_nx" & wait $! || { __hb_fs=""; __hb_du=$__hb_FAST_PER_S; sleep "$__hb_POLL_S" & wait $!; }
    __hb_u=$((__hb_u + __hb_du))
    if [ -e "$__hb_rd/$__hb_CANCEL_MARKER" ]; then echo cancelled > "$__hb_a/.why"; break; fi
    if [ "${EPOCHSECONDS:-$(date +%s)}" -ge "$__hb_dl" ]; then echo timeout > "$__hb_a/.why"; break; fi
    kill -0 "$__hb_c" || { __hb_flush; exit 0; }
    __hb_fq=$((__hb_fq + 1))
    if [ "$__hb_du" = 1 ] && [ $((__hb_fq % __hb_FAST_PER_S)) != 0 ]; then
      __hb_kd=q; set -- $(__hb_quick) -1 -1 -1
    else
      __hb_kd=f; set -- $(__hb_sample)
    fi
    __hb_r=${1:-0}; __hb_t=${2:-0}; __hb_rn=${3:--1}; __hb_su=${4:-0}
    case "$__hb_r" in ''|*[!0-9]*) __hb_r=0;; esac
    case "$__hb_t" in ''|*[!0-9]*) __hb_t=0;; esac
    case "$__hb_rn" in ''|*[!0-9]*) __hb_rn=-1;; esac
    if [ "$__hb_r" -gt "$__hb_pk" ]; then __hb_pk=$__hb_r; echo "$__hb_pk" > "$__hb_a/.peak"; fi
    if [ "$__hb_t" -gt "$__hb_th" ]; then __hb_th=$__hb_t; echo "$__hb_th" > "$__hb_a/.threads"; fi
    # a sized row's runnable threads against its cores (F1): how many looks saw them, and how many saw more
    if [ -n "$__hb_SLOT" ] && [ "$__hb_rn" -ge 0 ]; then
      __hb_ns=$((__hb_ns + 1)); [ "$__hb_rn" -gt "$__hb_CORES" ] && __hb_no=$((__hb_no + 1))
      [ $((__hb_ns - __hb_lw)) -ge "$__hb_FLUSH_LOOKS" ] && __hb_flush
    fi
    if [ "$__hb_su" = 1 ] && [ "$__hb_sr" = 0 ]; then __hb_sr=1; : > "$__hb_a/.srun"; fi
    if [ -n "$__hb_MEMORY_KB" ] && [ "$__hb_r" -gt "$__hb_MEMORY_KB" ]; then echo memory > "$__hb_a/.why"; break; fi
    if [ "$__hb_kd" = q ]; then __hb_p=$__hb_pq; __hb_pu=$__hb_uq; __hb_pq=$__hb_r; __hb_uq=$__hb_u
    else __hb_p=$__hb_pf; __hb_pu=$__hb_uf; __hb_pf=$__hb_r; __hb_uf=$__hb_u; fi
    __hb_nx=$__hb_POLL_S
    if [ -n "$__hb_fs" ]; then
      if [ "$__hb_yn" -gt 0 ]; then [ -e "$__hb_f.go" ] && __hb_yn=$((__hb_yn - 1)); __hb_nx=$__hb_fs
      elif [ -n "$__hb_p" ] &&
           [ $(( (__hb_r - __hb_p) * __hb_FAST_PER_S )) -ge $(( __hb_GROW_KB * (__hb_u - __hb_pu) )) ]; then
        __hb_nx=$__hb_fs
      fi
    fi
  done
  # A kill decided is carried out: the wrapper TERMs this watcher once the row's shell ends — which this kill causes,
  # often before its last signal is sent (a child that left the group then outlived it, off Linux). Ignored from here;
  # the watch ends by itself, its grace loop over at once with the shell gone.
  trap '' TERM
  __hb_flush
  __hb_kill TERM
  __hb_k=0
  while [ "$__hb_k" -lt "$__hb_KILL_GRACE_S" ] && kill -0 "$__hb_c"; do sleep 1; __hb_k=$((__hb_k + 1)); done
  __hb_kill KILL
) > /dev/null 2>&1 3>&- 4>&- &   # (its reads race the row's processes ending: their noise is no failure)
__hb_w=$!
wait "$__hb_c" 2>/dev/null   # (bash's report of a command killed by a signal is its rc, 128 + the signal)
__hb_rc=$?
times > "$__hb_a/.times1"
kill "$__hb_w" 2>/dev/null
__hb_kill TERM
( sleep "$__hb_KILL_GRACE_S"; __hb_kill KILL; sleep "$__hb_READER_GRACE_S"; kill "$__hb_t1" "$__hb_t2"
  sleep "$__hb_READER_GRACE_S"; kill "$__hb_p1" "$__hb_p2" "$__hb_p3" "$__hb_p4" ) > /dev/null 2>&1 3>&- 4>&- &
__hb_g=$!
wait "$__hb_t1" "$__hb_t2" "$__hb_p1" "$__hb_p2" "$__hb_p3" "$__hb_p4"
{ kill "$__hb_g"; wait "$__hb_g"; } 2>/dev/null   # (bash reports a job it killed: no failure of the row's)
wait "$__hb_w"   # the watcher's TERM wrote its counts (`.rq`): at once, or after its kill grace's current second (a
                 # watcher killing the row ignores the TERM and ends by itself: that second, then its last kill)
[ -s "$__hb_a/.stdout.tail" ] || tail -c "$__hb_TAIL_BYTES" "$__hb_a/stdout" > "$__hb_a/.stdout.tail"
[ -s "$__hb_a/.stderr.tail" ] || tail -c "$__hb_STDERR_TAIL_BYTES" "$__hb_a/stderr" > "$__hb_a/.stderr.tail"
# the launch's words: bash's own (`<name>: …`: a fork, or a stream of the command's, that failed), never its job-control
# chatter — the `child setpgid` complaint (above), and the notice of a job that ended while job control was on
# (`[7] Exit 3 ( …the command's shell, as written… )`), which a loaded machine's late wrapper printed too. The name is
# bash's own: the sourced file's where there is one (a row too long for one argument is sourced from a file: #354),
# else `$0`
awk -v p="${BASH_SOURCE[0]:-$0}: " 'index($0, p) == 1 && index($0, "child setpgid (") == 0' "$__hb_td/launch.err" >&2
rm -rf "$__hb_td"
__hb_why=$(cat "$__hb_a/.why" 2>/dev/null)
case "$__hb_why" in
  timeout) __hb_rc=$__hb_TIMEOUT_RC;; cancelled) __hb_rc=$__hb_CANCEL_RC;; memory) __hb_rc=$__hb_MEMORY_RC;;
esac
echo "$__hb_rc" > "$__hb_a/rc"
__hb_t1=$(printf %s "${EPOCHREALTIME:-}" | tr , .)
[ -n "$__hb_t1" ] || __hb_t1=$(date +%s)
__hb_wl=$(LC_ALL=C awk -v a="$__hb_t0" -v b="$__hb_t1" 'BEGIN {printf "%.3f", b - a}')
# the row's CPU-seconds: what the command's shell and everything it waited for used (`times`' children line, in this
# shell, before and after the wait) — an `exec` in the row or its own EXIT trap cannot lose it
__hb_cs=$(LC_ALL=C awk 'FNR == 2 {for (i = 1; i <= NF; i++) if (split($i, p, "m") == 2) s[FILENAME] += p[1] * 60 + p[2]}
  END {if ((ARGV[2] in s) && (ARGV[1] in s)) printf "%.3f", s[ARGV[2]] - s[ARGV[1]]}' \
  "$__hb_a/.times0" "$__hb_a/.times1" 2>/dev/null)
__hb_pk=$(cat "$__hb_a/.peak" 2>/dev/null); __hb_th=$(cat "$__hb_a/.threads" 2>/dev/null)
__hb_np=$(cat "$__hb_a/.nproc" 2>/dev/null)
__hb_rq=$(cat "$__hb_a/.rq" 2>/dev/null); __hb_rs=${__hb_rq% *}; __hb_ro=${__hb_rq#* }
__hb_su=false; [ -f "$__hb_a/.srun" ] && __hb_su=true
__hb_o1=$(__hb_oomc); __hb_oom=""
case "$__hb_o0$__hb_o1" in ''|*[!0-9]*) ;; *) __hb_oom=$((__hb_o1 - __hb_o0));; esac
for __hb_v in __hb_pk __hb_th __hb_np __hb_oom __hb_rs __hb_ro; do
  eval "case \"\$$__hb_v\" in ''|*[!0-9]*) $__hb_v=null;; esac"
done
case "$__hb_wl" in ''|*[!0-9.]*) __hb_wl=null;; esac
case "$__hb_cs" in ''|*[!0-9.]*) __hb_cs=null;; esac
# a killed row's processes die unreaped by this shell (reparented, reaped elsewhere): `times` lost their CPU, so its
# number is no evidence — null, never a near-zero that would read as 1 CPU (review R2-G)
case "$__hb_why" in memory|timeout|cancelled) __hb_cs=null;; esac
[ "$__hb_pk" = null ] && __hb_pk=0
[ "$__hb_th" = 0 ] && __hb_th=null
__hb_pn=false; [ -f "$__hb_a/.pinned" ] && __hb_pn=true
if [ -n "$__hb_SLOT" ]; then __hb_free; fi
eval "$__hb_REMAINING_SH"
__hb_ob=$(wc -c < "$__hb_a/stdout" | tr -d ' ')
__hb_od=$(cat "$__hb_a/.stdout.dropped")
case "$__hb_od" in ''|*[!0-9]*) __hb_od=0;; esac
__hb_tr=false; [ "$__hb_od" -gt 0 ] && __hb_tr=true
__hb_tl=$(base64 < "$__hb_a/.stdout.tail" | tr -d '\n')
__hb_el=$(base64 < "$__hb_a/.stderr.tail" | tr -d '\n')
__hb_r=", \"rc\": $__hb_rc, \"started\": $__hb_start"
__hb_r="$__hb_r, \"stdout_path\": \"$__hb_a/stdout\", \"stdout_bytes\": ${__hb_ob:-0}"
__hb_r="$__hb_r, \"stdout_dropped\": $__hb_od, \"truncated\": $__hb_tr, \"why\": \"$__hb_why\""
__hb_r="$__hb_r, \"tail_b64\": \"$__hb_tl\", \"stderr_tail_b64\": \"$__hb_el\""
__hb_r="$__hb_r, \"cpus\": \"$__hb_cpus\", \"gpu_ids\": \"$__hb_gids\", \"pinned\": $__hb_pn"
__hb_r="$__hb_r, \"peak_rss_kb\": $__hb_pk, \"cpu_s\": $__hb_cs, \"wall_s\": $__hb_wl, \"nproc\": $__hb_np"
__hb_r="$__hb_r, \"threads\": $__hb_th, \"oom_kills\": $__hb_oom"
__hb_r="$__hb_r, \"r_samples\": $__hb_rs, \"r_over\": $__hb_ro, \"srun\": $__hb_su"
# block environments: the row's env refused it before its command (gone from its root, another architecture, the
# user's line failed) — it ran nothing; the mark is the activation's own line, believed only with THIS attempt's nonce
# (review N12: a row that writes the file itself ran, and is reported as a row that ran)
if [ -f "$__hb_a/.env_refused" ] && grep -q "^$__hb_REFUSED $__hb_ENV_NONCE " "$__hb_a/.env_refused" 2>/dev/null; then
  __hb_r="$__hb_r, \"env_refused_b64\": \"$(head -c 400 "$__hb_a/.env_refused" | base64 | tr -d '\n')\", \"ran\": false"
fi
# a failure that says nothing (no output, no reason) quotes the end of the wrapper's own stderr (review E6)
if [ "$__hb_rc" != 0 ] && [ -z "$__hb_why" ] && [ ! -s "$__hb_a/.stdout.tail" ] && [ ! -s "$__hb_a/.stderr.tail" ] \
    && [ -s "$__hb_a/.wrapper.err" ]; then
  __hb_x=$(printf 'no output and no reason; the wrapper said: %s' "$(tail -c 600 "$__hb_a/.wrapper.err")" | base64 \
    | tr -d '\n')
  __hb_r="$__hb_r, \"error_b64\": \"$__hb_x\""
fi
__hb_out "$__hb_r"
exit 0
