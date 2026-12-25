#!/usr/bin/env bash
# Creates the `nebuladb` workspace and enquiry form in OpsAPI (see seed-enquiries.lua). Safe to re-run.
#   OWNER_EMAIL=<an existing OpsAPI user> ./seed-enquiries.sh            # rehearse, then roll back
#   OWNER_EMAIL=<an existing OpsAPI user> ./seed-enquiries.sh --apply    # do it
# Optional: KUBE_NS (prod), DEPLOY (workstation-opsapi).
set -euo pipefail
: "${OWNER_EMAIL:?set OWNER_EMAIL to an existing OpsAPI user}"
ns="${KUBE_NS:-prod}"; deploy="${DEPLOY:-workstation-opsapi}"
mode=dry-run; [ "${1:-}" = "--apply" ] && mode=apply
here="$(cd "$(dirname "$0")" && pwd)"
pod="$(kubectl -n "$ns" get endpointslices -l "kubernetes.io/service-name=$deploy" \
  -o jsonpath='{.items[0].endpoints[0].targetRef.name}')"
# Sent as arguments, not stdin: `kubectl exec -i` can drop input, which would run an empty script.
out="$(kubectl -n "$ns" exec "$pod" -c "$deploy" -- sh -c '
  set -e
  d=/tmp/nebuladb-seed; mkdir -p "$d"; trap "rm -rf $d" EXIT
  printf %s "$1" | base64 -d > "$d/seed.lua"
  [ "$(sha256sum < "$d/seed.lua" | cut -d" " -f1)" = "$2" ] || { echo "upload was damaged"; exit 1; }
  printf %s "$3" > "$d/owner"; printf %s "$4" > "$d/mode"
  cd /app && lapis exec "assert(loadfile(\"$d/seed.lua\"))()"
' seed "$(base64 -w0 < "$here/seed-enquiries.lua")" "$(sha256sum < "$here/seed-enquiries.lua" | cut -d' ' -f1)" \
  "$OWNER_EMAIL" "$mode" 2>&1)" || { printf '%s\n' "$out" >&2; exit 1; }
printf '%s\n' "$out"
grep -Eq '^(DRY RUN|APPLIED)' <<<"$out"
