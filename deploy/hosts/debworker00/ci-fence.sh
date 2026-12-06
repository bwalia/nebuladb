#!/usr/bin/env bash
# Fence CI off the NebulaDB prod node (debworker00). Idempotent; run as root.
#
# Why: debworker00 hosts the prod leader + follower AND 8 GitHub Actions
# runners. Hung `docker compose run` e2e jobs (Playwright) and an orphaned
# `docker system prune` spun for 2-3 months, pinning the node at 99% CPU
# (load ~65 on 12 cores, 0.3% idle) and starving NebulaDB -> showcase hangs.
#
# What:
#  - ci.slice: low CPU weight (k8s kubepods.slice ~469), hard 4-core cap,
#    memory cap. All runner services and every docker container live here.
#  - docker: live-restore (restart without stopping containers) and
#    cgroup-parent=ci.slice.
#  - THP madvise (tmpfiles.d): stops kcompactd burning a core.
#  - ci-reaper.timer: every 10 min, remove compose one-off containers older
#    than MAX_AGE and kill stale `docker system prune`.
set -euo pipefail
CPU_QUOTA=${CPU_QUOTA:-400%}
MEM_HIGH=${MEM_HIGH:-20G}
MEM_MAX=${MEM_MAX:-28G}
here=$(cd "$(dirname "$0")" && pwd)

cat > /etc/systemd/system/ci.slice <<UNIT
[Unit]
Description=CI workloads (GitHub runners, docker) fenced off NebulaDB prod
[Slice]
CPUWeight=20
CPUQuota=${CPU_QUOTA}
MemoryHigh=${MEM_HIGH}
MemoryMax=${MEM_MAX}
UNIT

for svc in $(systemctl list-units --type=service --all --plain --no-legend 'actions.runner.*' | awk '{print $1}'); do
  mkdir -p "/etc/systemd/system/${svc}.d"
  printf '[Service]\nSlice=ci.slice\n' > "/etc/systemd/system/${svc}.d/ci-slice.conf"
done

install -m 0755 "$here/ci-reaper.sh" /usr/local/sbin/ci-reaper.sh
cat > /etc/systemd/system/ci-reaper.service <<'UNIT'
[Unit]
Description=Reap hung CI containers and processes
[Service]
Type=oneshot
ExecStart=/usr/local/sbin/ci-reaper.sh
UNIT
cat > /etc/systemd/system/ci-reaper.timer <<'UNIT'
[Unit]
Description=Reap hung CI containers every 10 minutes
[Timer]
OnBootSec=5min
OnUnitActiveSec=10min
[Install]
WantedBy=timers.target
UNIT
install -m 0644 "$here/nebuladb-thp.conf" /etc/tmpfiles.d/nebuladb-thp.conf
systemd-tmpfiles --create /etc/tmpfiles.d/nebuladb-thp.conf
systemctl daemon-reload
systemctl start ci.slice
systemctl enable --now ci-reaper.timer

# docker: live-restore first (reloadable), then cgroup-parent (needs restart;
# containers keep running thanks to live-restore).
python3 - <<'PY'
import json, pathlib
p = pathlib.Path('/etc/docker/daemon.json')
d = json.loads(p.read_text()) if p.exists() else {}
d['live-restore'] = True
d['cgroup-parent'] = 'ci.slice'
p.write_text(json.dumps(d, indent=2) + '\n')
PY
systemctl reload docker
systemctl restart docker

# Move idle runners now; busy ones pick up the slice on their next restart.
for svc in $(systemctl list-units --type=service --plain --no-legend 'actions.runner.*' | awk '{print $1}'); do
  cg=$(systemctl show -p ControlGroup --value "$svc")
  if [[ "$cg" == /ci.slice/* ]]; then continue; fi
  if grep -qx Runner.Worker < <(for p in $(cat "/sys/fs/cgroup${cg}/cgroup.procs" 2>/dev/null); do cat /proc/$p/comm 2>/dev/null; done); then
    echo "busy, left for later: $svc"
  else
    systemctl restart "$svc"; echo "moved: $svc"
  fi
done
