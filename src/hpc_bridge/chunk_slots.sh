# One of the block's slots for this chunk, and that slot's share of the CPUs and GPUs the job really has. It comes
# before the chunk's own script, in the same shell, so all the chunk's rows inherit what is set here.
# The block runs @@WORKERS@@ chunks at once and each takes one slot, by a lock in a directory of this node that only
# this user can read. The lock goes with this shell. Whatever cannot be had (no directory, no free slot, no taskset) is
# said on stderr and the chunk runs without it: a share is a help to the rows, never a reason not to run them.
export PARSL_WORKER_COUNT=@@WORKERS@@
__hs_n=""
__hs_job=$(printf %s "${PBS_JOBID:-${SLURM_JOB_ID:-nojob}}" | tr -c 'A-Za-z0-9._-' _)
__hs_dir="${TMPDIR:-/tmp}/hpcb-chunks-$(id -u)-$__hs_job-@@TOKEN@@"
__hs_ok=""
if mkdir -m 700 "$__hs_dir" 2>/dev/null; then
  __hs_ok=1
elif [ ! -L "$__hs_dir" ] && [ -d "$__hs_dir" ] && [ -O "$__hs_dir" ]; then
  # (`S`: made in a directory that hands its group on; it opens nothing to the group)
  case "$(ls -ld "$__hs_dir" 2>/dev/null)" in drwx------*|drwx--S---*) __hs_ok=1;; esac
fi

__hs_take() {   # slot $1 is this shell's: true when it was free
  if command -v flock >/dev/null 2>&1; then
    [ -L "$__hs_dir/$1.lock" ] && return 1
    eval "exec 19<>\"\$__hs_dir/$1.lock\"" 2>/dev/null || return 1   # read-write: it truncates nothing
    flock -n 19 2>/dev/null && return 0
    exec 19>&-
    return 1
  fi
  # without flock: a directory that names the shell that has the slot, free again once that shell is gone
  if mkdir "$__hs_dir/$1.d" 2>/dev/null; then echo $$ > "$__hs_dir/$1.d/pid"; return 0; fi
  __hs_pid=$(cat "$__hs_dir/$1.d/pid" 2>/dev/null)
  if [ -z "$__hs_pid" ] || kill -0 "$__hs_pid" 2>/dev/null; then return 1; fi
  mv "$__hs_dir/$1.d" "$__hs_dir/$1.old.$$" 2>/dev/null || return 1
  if [ "$(cat "$__hs_dir/$1.old.$$/pid" 2>/dev/null)" != "$__hs_pid" ]; then   # another shell took it in between
    [ -e "$__hs_dir/$1.d" ] || mv "$__hs_dir/$1.old.$$" "$__hs_dir/$1.d" 2>/dev/null
    return 1
  fi
  rm -rf "$__hs_dir/$1.old.$$"
  mkdir "$__hs_dir/$1.d" 2>/dev/null || return 1
  echo $$ > "$__hs_dir/$1.d/pid"
}

if [ -n "$__hs_ok" ]; then
  __hs_end=$(( $(date +%s) + @@WAIT@@ ))
  while [ -z "$__hs_n" ]; do
    __hs_i=0
    while [ "$__hs_i" -lt @@WORKERS@@ ]; do
      if __hs_take "$__hs_i"; then __hs_n=$__hs_i; break; fi
      __hs_i=$((__hs_i + 1))
    done
    [ -n "$__hs_n" ] && break
    if [ "$(date +%s)" -ge "$__hs_end" ]; then
      __hs_n=$(( $$ % @@WORKERS@@ ))
      echo "hpc-bridge: no slot of this block was free; this chunk shares slot $__hs_n" >&2
      break
    fi
    sleep 0.2
  done
else
  echo "hpc-bridge: $__hs_dir could not be made private to this user; this chunk runs without a slot" >&2
fi

__hs_share() {   # of the words after $1 (their count), the ones of this slot, joined by commas
  __hs_have=$1; shift
  __hs_from=$(( __hs_n * __hs_have / @@WORKERS@@ )); __hs_to=$(( (__hs_n + 1) * __hs_have / @@WORKERS@@ ))
  [ "$__hs_to" -gt "$__hs_from" ] || __hs_to=$((__hs_from + 1))   # fewer than there are slots: one, shared
  __hs_i=0; __hs_out=""
  for __hs_w in "$@"; do
    if [ "$__hs_i" -ge "$__hs_from" ] && [ "$__hs_i" -lt "$__hs_to" ]; then
      __hs_out="${__hs_out:+$__hs_out,}$__hs_w"
    fi
    __hs_i=$((__hs_i + 1))
  done
}

if [ -n "$__hs_n" ]; then
  # CPUs: the ones this job may use, the threads of one core side by side: slots share a core only where the workers do
  # not divide the cores
  __hs_list=""
  if [ -r @@STATUS@@ ]; then
    while read -r __hs_k __hs_v; do
      [ "$__hs_k" = "Cpus_allowed_list:" ] && __hs_list=$__hs_v
    done < @@STATUS@@
  fi
  case "$__hs_list" in ''|*[!0-9,-]*) __hs_list="";; esac
  if [ -n "$__hs_list" ] && command -v taskset >/dev/null 2>&1; then
    __hs_cpus=$(
      IFS=,
      for __hs_r in $__hs_list; do
        __hs_c=${__hs_r%%-*}
        while [ "$__hs_c" -le "${__hs_r##*-}" ]; do
          __hs_core=$__hs_c
          read -r __hs_core < "@@TOPOLOGY@@/cpu$__hs_c/topology/thread_siblings_list" 2>/dev/null
          printf '%s %s\n' "${__hs_core%%[,-]*}" "$__hs_c"
          __hs_c=$((__hs_c + 1))
        done
      done 2>/dev/null | sort -n -k1,1 -k2,2 | while IFS=' ' read -r __hs_core __hs_c; do printf '%s ' "$__hs_c"; done)
    set -- $__hs_cpus
    if [ $# -gt 0 ]; then
      __hs_share $# "$@"
      taskset -cp "$__hs_out" $$ >/dev/null 2>&1 \
        || echo "hpc-bridge: taskset refused CPUs $__hs_out; this chunk runs on all of the job's" >&2
    fi
  fi
  # GPUs: of the ones the job was given, by the variables that name them (an id may have a `/`: MIG-GPU-<uuid>/1/0),
  # else by number. On an AMD node only by ROCR_VISIBLE_DEVICES, unless another names them: what a program sees there
  # is numbered anew, and HIP would look for CUDA_VISIBLE_DEVICES' numbers among those
  if [ @@GPUS@@ -gt 0 ]; then
    __hs_vars=${CUDA_VISIBLE_DEVICES:+CUDA_VISIBLE_DEVICES}
    __hs_vars="$__hs_vars ${ROCR_VISIBLE_DEVICES:+ROCR_VISIBLE_DEVICES} ${ZE_AFFINITY_MASK:+ZE_AFFINITY_MASK}"
    if [ -e @@DEV@@/kfd ] && [ ! -e @@DEV@@/nvidiactl ]; then
      case "$__hs_vars" in *ROCR*|"  ") __hs_vars=ROCR_VISIBLE_DEVICES;; esac
    fi
    [ "$__hs_vars" != "  " ] || __hs_vars="CUDA_VISIBLE_DEVICES ZE_AFFINITY_MASK"
    for __hs_v in $__hs_vars; do
      eval "__hs_list=\${$__hs_v:-}"
      if [ -z "$__hs_list" ]; then
        __hs_i=0
        while [ "$__hs_i" -lt @@GPUS@@ ]; do __hs_list="${__hs_list:+$__hs_list,}$__hs_i"; __hs_i=$((__hs_i + 1)); done
      fi
      case "$__hs_list" in *[!A-Za-z0-9_.:,/-]*) continue;; esac
      set -- $(printf %s "$__hs_list" | tr , ' ')
      [ $# -gt 0 ] || continue
      __hs_share $# "$@"
      export "$__hs_v=$__hs_out"
    done
  fi
fi
set --
