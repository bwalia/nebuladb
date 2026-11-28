#!/usr/bin/env bash
# In-cluster NebulaDB watchdog (design 0015). Runs every few minutes as a
# CronJob, so it does not depend on GitHub's best-effort cron or on the
# self-hosted runner (both missed the 28 Nov embedding outage).
#
# Probes, all over plain in-cluster HTTP:
#   - every server copy answers /healthz with status ok (degraded = some
#     embedding endpoint failing) and the copies agree on doc count
#   - the follower is caught up
#   - each LAN embedding endpoint actually embeds (a real 1-word request,
#     the same call the servers make)
#   - the key the showcase injects (first of NEBULA_API_KEYS) is accepted
#   - the public showcase and API hosts answer
#   - Deployments are fully ready and the leader is not left paused
#
# Alerts go to Slack (SLACK_WEBHOOK_URL) when the set of problems changes,
# again every REMIND_SECS while it persists, and once on recovery. State
# lives in a small ConfigMap ($STATE_CM) the script owns.
set -uo pipefail

NS="${NS:?}"
RELEASE="${RELEASE:-nebuladb}"
DOMAIN="${CLUSTER_DOMAIN:-svc.cluster.local}"
REMIND_SECS="${REMIND_SECS:-3600}"
STATE_CM="${STATE_CM:-$RELEASE-watchdog-state}"
EMBED_URLS="${EMBED_URLS:-}"          # space-separated .../v1 base URLs
EMBED_MODEL="${EMBED_MODEL:-nomic-embed-text}"
PUBLIC_URLS="${PUBLIC_URLS:-}"        # space-separated URLs expected 200
LABEL="${ALERT_LABEL:-NebulaDB $NS}"

API="https://${KUBERNETES_SERVICE_HOST}:${KUBERNETES_SERVICE_PORT}"
SA=/var/run/secrets/kubernetes.io/serviceaccount
TOKEN="$(cat "$SA/token")"
kapi() { curl -fsS -m 10 --cacert "$SA/ca.crt" -H "Authorization: Bearer $TOKEN" "$@"; }

problems=()
problem() { problems+=("$*"); }
svc() { echo "http://$1.$NS.$DOMAIN:8080"; }

# --- Deployments -----------------------------------------------------------
deps=$(kapi "$API/apis/apps/v1/namespaces/$NS/deployments?labelSelector=app.kubernetes.io/instance%3D$RELEASE") \
  || problem "cannot list Deployments (RBAC or API server)"
if [ -n "${deps:-}" ]; then
  while read -r name spec ready paused; do
    [ "$spec" -ge 1 ] 2>/dev/null || continue
    [ "$ready" -lt "$spec" ] && problem "$name: $ready/$spec ready"
    [ "$paused" = true ] && problem "$name is PAUSED (a staged rollout stopped half way)"
  done < <(jq -r '.items[] | select(.metadata.name | test("examples") | not)
      | "\(.metadata.name) \(.spec.replicas // 0) \(.status.readyReplicas // 0) \(.spec.paused // false)"' <<<"$deps")
  has() { jq -e --arg n "$1" '.items[] | select(.metadata.name==$n and (.spec.replicas // 0) > 0)' <<<"$deps" >/dev/null; }
else
  has() { false; }
fi

# --- Server copies ---------------------------------------------------------
docs_seen=()
for name in "$RELEASE" "$RELEASE-follower" "$RELEASE-region-b"; do
  [ "$name" = "$RELEASE" ] || has "$name" || continue
  body=$(curl -sS -m 10 "$(svc "$name")/healthz" 2>&1)
  status=$(jq -r '.status // empty' <<<"$body" 2>/dev/null)
  case "$status" in
    ok) ;;
    degraded)
      down=$(jq -r '[.embed[]? | select(.healthy==false) | .name] | join(", ")' <<<"$body")
      problem "$name degraded: embedding endpoints failing: ${down:-?}" ;;
    recovering|"")
      problem "$name not serving (/healthz: ${status:-$(head -c 120 <<<"$body")})" ;;
    *) problem "$name /healthz status=$status" ;;
  esac
  d=$(jq -r '.docs // empty' <<<"$body" 2>/dev/null); [ -n "$d" ] && docs_seen+=("$name=$d")
done
if [ "${#docs_seen[@]}" -ge 2 ]; then
  min=$(printf '%s\n' "${docs_seen[@]}" | cut -d= -f2 | sort -n | head -1)
  max=$(printf '%s\n' "${docs_seen[@]}" | cut -d= -f2 | sort -n | tail -1)
  tol=$(( max / 10000 )); [ "$tol" -lt 50 ] && tol=50
  [ $((max - min)) -gt "$tol" ] && problem "copies disagree on doc count: ${docs_seen[*]}"
fi
if has "$RELEASE-follower"; then
  curl -sS -m 10 "$(svc "$RELEASE-follower")/healthz/caught-up" | grep -q '"caught_up":true' \
    || problem "$RELEASE-follower is not caught up with the leader"
fi

# --- Embedding endpoints (the call the servers make) -----------------------
for u in $EMBED_URLS; do
  auth=(); [ -n "${EMBED_API_KEY:-}" ] && auth=(-H "Authorization: Bearer $EMBED_API_KEY")
  out=$(curl -sS -m 30 "$u/embeddings" -H 'content-type: application/json' "${auth[@]}" \
        -d "{\"model\":\"$EMBED_MODEL\",\"input\":\"watchdog\"}" 2>&1)
  n=$(jq -r '.data[0].embedding | length' <<<"$out" 2>/dev/null)
  [ "${n:-0}" -gt 0 ] 2>/dev/null || problem "embedding endpoint $u not embedding: $(head -c 160 <<<"$out")"
done

# --- The showcase's key ----------------------------------------------------
if [ -n "${NEBULA_API_KEYS:-}" ]; then
  code=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -H "Authorization: Bearer ${NEBULA_API_KEYS%%,*}" \
    "$(svc "$RELEASE")/api/v1/admin/stats")
  case "$code" in
    200|503) ;;
    401|403) problem "the API key the showcase injects is rejected by the leader ($code): every showcase data call fails" ;;
    *) problem "authenticated leader call returned ${code:-no answer}" ;;
  esac
fi

# --- Public hosts ----------------------------------------------------------
for u in $PUBLIC_URLS; do
  code=$(curl -s -m 15 -o /dev/null -w '%{http_code}' "$u")
  [ "$code" = 200 ] || problem "$u returned ${code:-no answer}"
done

# --- Report / alert --------------------------------------------------------
now=$(date +%s)
if [ "${#problems[@]}" -gt 0 ]; then
  report=$(printf -- '- %s\n' "${problems[@]}")
  echo "PROBLEMS:"; echo "$report"
else
  report=""; echo "ok"
fi
hash=$(printf '%s' "$report" | sha256sum | cut -c1-16)

state=$(kapi "$API/api/v1/namespaces/$NS/configmaps/$STATE_CM" 2>/dev/null || true)
last_hash=""; last_sent=0
if [ -n "$state" ]; then
  last_hash=$(jq -r '.data.hash // ""' <<<"$state")
  last_sent=$(jq -r '.data.sent // "0"' <<<"$state")
fi
[ -z "$report" ] && [ -z "$last_hash" ] && exit 0   # healthy, and was healthy

send=""
if [ -z "$report" ]; then
  send=":white_check_mark: *$LABEL* recovered: all checks pass."
elif [ "$hash" != "$last_hash" ] || [ $((now - last_sent)) -ge "$REMIND_SECS" ]; then
  send=":rotating_light: *$LABEL*"$'\n'"$report"
fi

if [ -n "$send" ] && [ -n "${SLACK_WEBHOOK_URL:-}" ]; then
  jq -n --arg t "$send" '{text: $t}' | curl -fsS -m 10 -X POST -H 'content-type: application/json' \
    --data @- "$SLACK_WEBHOOK_URL" >/dev/null && last_sent=$now || echo "slack post failed"
fi

new_hash=$hash; [ -z "$report" ] && new_hash=""
cm=$(jq -nc --arg n "$STATE_CM" --arg h "$new_hash" --arg s "$last_sent" \
  '{apiVersion:"v1",kind:"ConfigMap",metadata:{name:$n},data:{hash:$h,sent:$s}}')
if [ -n "$state" ]; then
  kapi -X PUT -H 'content-type: application/json' --data "$cm" "$API/api/v1/namespaces/$NS/configmaps/$STATE_CM" >/dev/null
else
  kapi -X POST -H 'content-type: application/json' --data "$cm" "$API/api/v1/namespaces/$NS/configmaps" >/dev/null
fi
[ -z "$report" ]
