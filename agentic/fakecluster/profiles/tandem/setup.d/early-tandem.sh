# `tandem`, every role, before its own work (sourced by entrypoint.sh): facility B's Slurm has a configuration of its own,
# and a compute node reaches its own facility's network (eth0) and the data network (eth1), and nothing past them.
if [ "${HPCB_FACILITY:-a}" = b ]; then cp "$PROFILE_DIR/slurm-b.conf" /etc/slurm/slurm.conf; fi
if [ "$ROLE" = slurmd ]; then
  while ip route del default 2>/dev/null; do :; done
  log "no default route: $(ip -4 -br addr show scope global | awk '{print $1"="$3}' | tr '\n' ' ')"
fi
# A node that is killed while its job runs is the agents' to notice: SlurmdTimeout is long here, as Slurm would end the
# whole job with it. Once the job has ended, though, such a node would keep it "completing" for as long. So the controller
# marks a node that does not answer (its state ends in `*`) down as soon as its job is over, and the job is gone.
if [ "$ROLE" = slurmctld ]; then
  while sleep 10; do
    for node in $(sinfo -h -N -t completing -o '%N %T' 2>/dev/null | awk '$2 ~ /[*]$/ {print $1}' | sort -u); do
      scontrol update "nodename=$node" state=down reason="does not answer" || true
    done
  done &
fi
