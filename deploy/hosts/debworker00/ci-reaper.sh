#!/usr/bin/env bash
# Remove hung CI leftovers on debworker00. Installed by ci-fence.sh.
set -uo pipefail
MAX_AGE=${MAX_AGE:-10800}   # 3h: no e2e run legitimately takes longer
now=$(date +%s)
log() { logger -t ci-reaper "$*"; echo "$*"; }

# docker compose run one-offs (e.g. *-e2e-run-*) left behind by cancelled jobs
for id in $(docker ps -q --filter label=com.docker.compose.oneoff=True); do
  started=$(date -d "$(docker inspect -f '{{.State.StartedAt}}' "$id")" +%s)
  if (( now - started > MAX_AGE )); then
    log "removing one-off container $(docker inspect -f '{{.Name}}' "$id") age=$(( (now-started)/3600 ))h"
    docker rm -f "$id" >/dev/null
  fi
done

# stale prunes (one spun for 14 weeks after its SSH session died)
for pid in $(pgrep -f '^(sudo )?docker (system|image|builder|container) prune'); do
  age=$(ps -o etimes= -p "$pid" | tr -d ' ')
  if [[ -n "$age" ]] && (( age > 7200 )); then
    log "killing stale prune pid=$pid age=$(( age/3600 ))h"; kill -9 "$pid"
  fi
done

# runners whose drop-in is in place but still outside ci.slice: restart when idle
for svc in $(systemctl list-units --type=service --plain --no-legend 'actions.runner.*' | awk '{print $1}'); do
  cg=$(systemctl show -p ControlGroup --value "$svc")
  [[ "$cg" == /ci.slice/* || ! -f "/etc/systemd/system/${svc}.d/ci-slice.conf" ]] && continue
  busy=0
  for p in $(cat "/sys/fs/cgroup${cg}/cgroup.procs" 2>/dev/null); do
    [[ "$(cat /proc/$p/comm 2>/dev/null)" == Runner.Worker ]] && busy=1
  done
  (( busy )) || { log "moving idle $svc into ci.slice"; systemctl restart "$svc"; }
done
exit 0
