#!/usr/bin/env bash
# NebulaDB memory autoscaler (design 0015 Phase 3): grow a server pod's
# memory in place when it needs more, give it back when it doesn't.
# No restarts: it uses the pod `resize` subresource (in-place pod
# resize, GA in Kubernetes 1.35).
#
# For each server pod (leader, follower, region-b):
#   used  = nebula_memory_resident_bytes from the pod's /metrics
#           (cgroup memory.current)
#   want  = wants_limit_bytes from /healthz/memory when the server
#           exposes it (snapshot admission asks for headroom), else 0
#   base  = the request/limit the Deployment template declares
#
#   GROW limit   when used > GROW_AT% of the limit, or want > limit:
#                limit = max(want, limit * GROW_STEP%), capped at CEILING.
#   GROW request when used > request: request = used * 110% (so the
#                kubelet never ranks the pod first for eviction). If the
#                node lacks room the kubelet defers it, harmlessly.
#   SHRINK       when used < SHRINK_AT% of the limit continuously for
#                CALM_SECS: request and limit return to base. Never
#                below base, and the API rejects a limit below usage.
#
# State (when the pod went calm) is a pod annotation, so the CronJob
# stays stateless. Every action is logged; DRY_RUN=1 only logs.
#
# Env: NS, RELEASE, GROW_AT (85), GROW_STEP (125), SHRINK_AT (50),
#      CALM_SECS (3600), CEILING_<COMPONENT> (bytes, e.g.
#      CEILING_SERVER), DRY_RUN.
set -euo pipefail

NS="${NS:?}"
RELEASE="${RELEASE:-nebuladb}"
GROW_AT="${GROW_AT:-85}"
GROW_STEP="${GROW_STEP:-125}"
SHRINK_AT="${SHRINK_AT:-50}"
CALM_SECS="${CALM_SECS:-3600}"
GI=$((1024 * 1024 * 1024))
ANN="nebuladb.io/memory-calm-since"

API="https://${KUBERNETES_SERVICE_HOST}:${KUBERNETES_SERVICE_PORT}"
SA=/var/run/secrets/kubernetes.io/serviceaccount
TOKEN="$(cat "$SA/token")"

log() { printf '[memory-autoscale] %s\n' "$*"; }
kapi() { # method path [content-type body]
  local m="$1" p="$2"
  if [ $# -gt 2 ]; then
    curl -fsS --cacert "$SA/ca.crt" -H "Authorization: Bearer $TOKEN" \
      -X "$m" -H "Content-Type: $3" --data "$4" "$API$p"
  else
    curl -fsS --cacert "$SA/ca.crt" -H "Authorization: Bearer $TOKEN" -X "$m" "$API$p"
  fi
}

# Kubernetes quantity → bytes (Ki/Mi/Gi/Ti, k/M/G/T, plain).
bytes() {
  local q="$1" n u
  n="${q%%[A-Za-z]*}"; u="${q#"$n"}"
  case "$u" in
    "") echo "${n%.*}" ;;
    Ki) echo $((n * 1024)) ;; Mi) echo $((n * 1024 ** 2)) ;;
    Gi) echo $((n * 1024 ** 3)) ;; Ti) echo $((n * 1024 ** 4)) ;;
    k) echo $((n * 1000)) ;; M) echo $((n * 1000 ** 2)) ;;
    G) echo $((n * 1000 ** 3)) ;; T) echo $((n * 1000 ** 4)) ;;
    *) echo 0 ;;
  esac
}
mi_up() { echo $(( ($1 + 1048575) / 1048576 ))Mi; }
pct() { echo $(( $1 * $2 / 100 )); }
h() { if [ "$1" -ge $((10 * GI)) ]; then echo "$(($1 / GI))Gi"; else echo "$(($1 / 1048576))Mi"; fi; }

now=$(date +%s)
pods=$(kapi GET "/api/v1/namespaces/$NS/pods?labelSelector=app.kubernetes.io/instance%3D$RELEASE,app.kubernetes.io/component%20in%20(server,server-follower,server-region-b)")
deploys=$(kapi GET "/apis/apps/v1/namespaces/$NS/deployments?labelSelector=app.kubernetes.io/instance%3D$RELEASE")

echo "$pods" | jq -c '.items[] | select(.status.phase=="Running") | {
    name: .metadata.name, ip: .status.podIP,
    component: .metadata.labels["app.kubernetes.io/component"],
    owner: (.metadata.ownerReferences[0].name // ""),
    calm: (.metadata.annotations["nebuladb.io/memory-calm-since"] // ""),
    c: (.spec.containers[] | select(.name=="server") | .resources)}' |
while read -r p; do
  name=$(jq -r .name <<<"$p"); ip=$(jq -r .ip <<<"$p")
  comp=$(jq -r .component <<<"$p"); calm=$(jq -r .calm <<<"$p")
  req=$(bytes "$(jq -r '.c.requests.memory // "0"' <<<"$p")")
  lim=$(bytes "$(jq -r '.c.limits.memory // "0"' <<<"$p")")
  [ "$lim" -gt 0 ] || { log "$name: no memory limit, skipping"; continue; }

  # Base = what the owning Deployment's template declares.
  rs="${name%-*}"; dep="${rs%-*}"
  base=$(jq -c --arg d "$dep" '.items[] | select(.metadata.name==$d)
      | .spec.template.spec.containers[] | select(.name=="server") | .resources' <<<"$deploys")
  base_req=$(bytes "$(jq -r '.requests.memory // "0"' <<<"$base")")
  base_lim=$(bytes "$(jq -r '.limits.memory // "0"' <<<"$base")")

  metrics=$(curl -fsS -m 5 "http://$ip:8080/metrics" 2>/dev/null) || { log "$name: /metrics unreachable (recovering?), skipping"; continue; }
  used=$(awk '/^nebula_memory_resident_bytes /{printf "%.0f", $2}' <<<"$metrics")
  [ -n "$used" ] || { log "$name: no nebula_memory_resident_bytes, skipping"; continue; }
  want=$(curl -fsS -m 5 "http://$ip:8080/healthz/memory" 2>/dev/null | jq -r '.wants_limit_bytes // 0' 2>/dev/null || echo 0)
  want=${want%.*}; want=${want:-0}

  cvar="CEILING_$(tr 'a-z-' 'A-Z_' <<<"$comp")"
  ceiling="${!cvar:-$lim}"
  new_req=$req; new_lim=$lim; why=""

  if [ "$used" -gt "$(pct "$lim" "$GROW_AT")" ] || [ "$want" -gt "$lim" ]; then
    grow=$(pct "$lim" "$GROW_STEP"); [ "$want" -gt "$grow" ] && grow=$want
    [ "$grow" -gt "$ceiling" ] && grow=$ceiling
    if [ "$grow" -gt "$lim" ]; then new_lim=$grow; why="grow limit (used $(h "$used") of $(h "$lim"), want $(h "$want"))"; fi
  fi
  if [ "$used" -gt "$req" ]; then
    r=$(pct "$used" 110); [ "$r" -gt "$new_lim" ] && r=$new_lim
    if [ "$r" -gt $((req + GI)) ]; then new_req=$r; why="${why:+$why; }grow request (used $(h "$used") > request $(h "$req"))"; fi
  fi

  calm_now=0
  [ "$used" -lt "$(pct "$lim" "$SHRINK_AT")" ] && calm_now=1
  if [ "$new_lim" -eq "$lim" ] && [ "$new_req" -eq "$req" ] && [ "$calm_now" = 1 ] \
     && { [ "$lim" -gt "$base_lim" ] || [ "$req" -gt "$base_req" ]; }; then
    if [ -z "$calm" ]; then
      log "$name: calm (used $(h "$used")); will shrink to base after ${CALM_SECS}s"
      [ "${DRY_RUN:-}" = 1 ] || kapi PATCH "/api/v1/namespaces/$NS/pods/$name" application/merge-patch+json \
        "{\"metadata\":{\"annotations\":{\"$ANN\":\"$now\"}}}" >/dev/null
      continue
    fi
    if [ $((now - calm)) -ge "$CALM_SECS" ]; then
      new_lim=$base_lim
      # Keep the request at least at what the pod holds now.
      new_req=$base_req; [ "$(pct "$used" 110)" -gt "$new_req" ] && new_req=$(pct "$used" 110)
      [ "$new_req" -gt "$new_lim" ] && new_req=$new_lim
      why="shrink to base after $(( (now - calm) / 60 )) min calm"
    fi
  elif [ "$calm_now" = 0 ] && [ -n "$calm" ]; then
    [ "${DRY_RUN:-}" = 1 ] || kapi PATCH "/api/v1/namespaces/$NS/pods/$name" application/merge-patch+json \
      "{\"metadata\":{\"annotations\":{\"$ANN\":null}}}" >/dev/null
  fi

  if [ "$new_lim" -eq "$lim" ] && [ "$new_req" -eq "$req" ]; then
    log "$name: ok (used $(h "$used"), request $(h "$req"), limit $(h "$lim"))"
    continue
  fi
  body=$(jq -nc --arg r "$(mi_up "$new_req")" --arg l "$(mi_up "$new_lim")" \
    '{spec:{containers:[{name:"server",resources:{requests:{memory:$r},limits:{memory:$l}}}]}}')
  log "$name: $why -> request $(mi_up "$new_req"), limit $(mi_up "$new_lim")"
  if [ "${DRY_RUN:-}" != 1 ]; then
    kapi PATCH "/api/v1/namespaces/$NS/pods/$name/resize" application/strategic-merge-patch+json "$body" >/dev/null \
      || log "$name: resize rejected (see kubectl describe pod)"
    case "$why" in shrink*)
      kapi PATCH "/api/v1/namespaces/$NS/pods/$name" application/merge-patch+json \
        "{\"metadata\":{\"annotations\":{\"$ANN\":null}}}" >/dev/null ;;
    esac
  fi
done
