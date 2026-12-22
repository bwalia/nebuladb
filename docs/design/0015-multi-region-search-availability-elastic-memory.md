# Design 0015: Multi-region search availability and elastic memory

- **Status**: In progress — decisions taken 2026-11-28 (§5); see §6 for what has shipped
- **Author**: Claude + @bwalia
- **Created**: 2026-11-28
- **Goal**: searches keep answering through any single failure (a pod, a node, the embedding host, a deploy), and each NebulaDB pod can take more memory when it needs it and give it back when it doesn't.
- **Relates to**: 0001 (multi-region), 0003 (write availability), 0007 (zero-downtime), 0009 (rolling upgrade), 0010 (graceful degradation), 0014 (disk-backed docs)

---

## 1. Where prod is today (measured 27–28 Nov)

| Piece | Today | Why it hurts searches |
|---|---|---|
| Leader + follower | **Both on debworker00** (128Gi). Leader: 96Gi limit, 8Gi request | One node failure takes out every serving copy in region A |
| Region-b | debian004 (64Gi node), 56Gi limit, snapshots **disabled** to avoid OOM | Not in any read pool, so it never serves a search. It can't snapshot, so it can't re-bootstrap itself |
| Read routing | showcase nginx: leader first, follower as `backup`. `api.nebuladb.net` → leader only | API searches 503 whenever the leader restarts (~25 min per restart) |
| Recovery | ~23 min to load the ~21GB snapshot. Pod is "Ready" after 30s but serves 503 | Every restart, OOM or eviction costs ~25 min of capacity |
| Query embeddings | Two Ollama instances on **one Mac** (192.168.1.177). The Mac rebooted 25 Nov and nothing came back without a GUI login | A text search needs a query vector. If the Mac is down, hybrid/vector search fails outright |
| Memory | Burstable QoS: request 8Gi, actual use 30–55Gi, snapshot peak +~30Gi | Under node pressure the kubelet evicts pods using the most memory above their request first, and that is always NebulaDB |
| Release | jemalloc, 1s dirty decay, index trim every 15 min (`NEBULA_MEMORY_PROFILE=small`) | Releasing works. The pod just can't safely *claim* more |
| Big nodes | cloud003 and vps005 (192Gi each) can't reach LAN cluster Services | Nowhere roomy to put a second copy |

The core problem: we have three copies of the data, but only one serves API searches, two of them share a node, and each restart costs 25 minutes.

## 2. Target

```
                 api.nebuladb.net / showcase
                            │
               search router (health + lag aware)
        ┌───────────────────┼────────────────────┐
   region A node 1     region A node 2       region B node
   leader (writes)     follower (reads)      region-b leader (reads,
   + reads                                    writes for its buckets)
        └── WAL stream ──────┘── XDCR ──────────┘
   query embeddings: LAN Ollama x2 → cloud gateway → cached vector → BM25-only
```

What we're aiming for:
- Searches keep answering through the loss of any one pod, node, embedding host, or a deploy. Up to 2 copies can be down and searches still answer.
- Search p99 rises by at most 2× while failing over.
- No search outage from planned work.
- Writes stay available through a leader restart (via promotion).

## 3. Plan

Phases are ordered by risk removed per unit of effort. Each phase ships on its own, int → test → acc → prod, with no 503-causing deploys (staged rollout).

### Phase 1: Every copy serves searches (days, config + routing)

1. **Read pool = all caught-up copies.** Put region-b in the nginx read pool, and give `api.nebuladb.net` the same read/write split as the showcase:
   - reads go to `nebula_read_pool`, writes to the leader;
   - route on `/healthz/caught-up` so a lagging or recovering copy drops out. Keep a lag budget, e.g. 5s or 50MB.
   - Today's `backup` ordering becomes round-robin across healthy copies, so load spreads instead of piling on the leader.
2. ~~**Readiness that means "can search".**~~ **Dropped after review.** Readiness stays on `/healthz/live` on purpose (values.yaml): with readiness on `/healthz`, a recovering leader left the Service endpoints, so nginx got refused connections and served 502/504 instead of failing over cleanly on the boot stub's 503 (2026-09-24). Failover is driven by the 503 itself: nginx `proxy_next_upstream` and Traefik `failover.errors`, both of which replay the same request on the next copy. `k8s_staged_rollout.sh` keeps waiting on `/healthz` explicitly.
3. **PodDisruptionBudgets** (`minAvailable: 1`) across leader, follower and region-b, so node drains can't take every copy at once.
4. **Search degrades instead of failing when embeddings are down.**
   - Query path: LAN endpoints → public gateway fallback (`NEBULA_EMBED_FALLBACK_*` exists but isn't set in prod) → query-vector cache → BM25-only.
   - A BM25-only answer is labelled `degraded: "lexical_only"` in the response and counted in metrics.
   - Ingest still requires real embeddings: it queues and retries, never stores a lexical-only doc.
5. **prod-watch alerts** for: any copy out of the read pool > 5 min, embed fallback in use, and searches answered lexical-only.

Exit criteria:
- Killing the leader pod during a k6 search run gives zero search errors.
- Stopping both Ollama instances gives lexical-only answers, not 500s.

### Phase 2: No two copies share a fate (1–2 weeks, infra)

1. **Move the follower off debworker00.** Options, best first:
   - **(a)** Fix the cloud003/vps005 → LAN Service path, then run the follower there with 192Gi. The likely cause is the flannel backend over WAN; use WireGuard (`flannel-backend=wireguard-native`) or a Tailscale subnet route.
   - **(b)** Add RAM to debian003 or debian004.
   - **(c)** Accept the follower staying put, but only alongside Phase 3 sizing.

   Add `podAntiAffinity` (required, `kubernetes.io/hostname`) between leader and follower so they can never land together again.
2. **Give region-b a real home.** Move its PVC from debian004 (64Gi) to a node with room for the full corpus plus snapshot peak, and re-enable its snapshots. A region that can't snapshot can't recover on its own.
3. **Label topology** with `topology.kubernetes.io/region|zone` on the nodes, and have the chart place pods by those labels instead of hostnames.
4. **Embedding host redundancy.**
   - Run one Ollama embed instance in-cluster on a big node (cloud003 CPU is fine for nomic-embed-text at query volume) as a second primary.
   - Make the Mac's Ollama and runner boot-time LaunchDaemons. This needs sudo on .177, which is still pending from you.

Exit criteria:
- Draining any single node keeps search answering.
- A `kubectl drain debworker00` drill passes.

### Phase 3: Elastic memory: claim when needed, release when not (1–2 weeks, server + chart)

Today, "use more" means a 96Gi limit on an 8Gi request: the scheduler thinks the pod is small, and the kubelet evicts it first. "Release" already works (jemalloc decay plus trim). The fix makes claiming explicit and safe.

1. **Request what we steadily use, limit what we may spike to.**
   - Set `requests.memory` near the settled working set (~50Gi leader today, measured, not guessed).
   - Set `limits.memory` = working set + snapshot peak + 20%.
   - Pods then aren't eviction candidates under node pressure, and the scheduler won't over-pack the node.
2. **Grow and shrink in place, without restarting.**
   - k3s 1.36 supports in-place pod resize (`resizePolicy: memory NotRequired`). We already did this by hand in Oct (`kubectl patch --subresource resize`).
   - A small controller does the same automatically. It can be a `prod-watch` mode first, a CronJob later, or VPA in `InPlaceOrRecreate` mode if we accept running it.
   - **Grow:** when `memory.current` > 80% of the limit for 5 min, or a bulk load or snapshot is about to start, raise the limit (and the request, if the node has room) in steps of +25%, up to a per-pod ceiling.
   - **Shrink:** after 1h steady below 50%, lower the request back toward the measured working set. Kubernetes rejects shrinking a limit below current usage, so this is always safe.
   - Every change is logged and posted to Slack.
3. **The server knows its budget.** `nebula-resource` already reads cgroup `memory.current`/`memory.max` (design 0010). Add the actuator half:
   - **Snapshot admission:** before a snapshot, check `max - current` ≥ the estimated peak. If it isn't, ask for headroom by exposing a `/healthz/memory` "needs N GiB" hint for the controller, defer, then retry. No more snapshot-time OOMs, and region-b can snapshot again.
   - **Caches size to headroom:** the embed cache and future doc LRU shrink under pressure and grow when it's free.
   - **Bulk-load backpressure:** ingest slows (429 with Retry-After, which the client already honours) at high memory pressure instead of driving into the limit.
   - **Release on idle:** after a bulk load or snapshot, run an immediate trim plus `jemalloc::purge()` rather than waiting for the 15-min tick.
4. **Shrink the baseline**, so the elastic range is smaller to begin with:
   - design 0014 Phase 2, the disk-backed doc store, takes ~4KB/doc of payload out of RAM. Target: region-b ≤ 14Gi idle, down from 29Gi.
   - a streaming snapshot writer cuts the ~30Gi peak to a bounded buffer.
   These are the biggest levers on both memory and recovery time.

Exit criteria:
- A 2M-doc bulk load grows the pod in place with no OOM and no restart.
- The pod shrinks back within 1h after the load.
- Snapshots run on every copy without OOM.

### Phase 4: Faster recovery and write availability (2–4 weeks, server)

1. **Recovery in minutes, not 25.** Load the snapshot in parallel per bucket (extending design 0006). With the 0014 store, recovery reopens the on-disk store and rebuilds only HNSW, or mmaps a graph snapshot.
2. **Promotion-based rollout on k8s** (the gap noted in 0009/0007): promote the caught-up follower, restart the old leader as a follower, and optionally hand back. Writes then never 503 during a deploy. Raft (`nebula-raft`) stays the long-term answer for automatic failover. Promotion, with fencing via a lease, is the near-term step.
3. **Backups as the last copy.** Ship `.nsnap` files off-site (design 0002) and run a nightly restore test into int, so "all copies lost" is a tested runbook rather than a hope.

## 4. What I'd do first

Phase 1 items 1, 2 and 4, plus Phase 3 item 1.
- They are mostly config.
- They remove the two failure modes users actually saw this week: 503s while the leader recovers, and embedding-host-down errors.
- They stop NebulaDB being the kubelet's first eviction choice.

Phase 2 item 1 (getting the follower off debworker00) is the most important infra change, and it needs a decision on 2a vs 2b.

## 5. Decisions (2026-11-28)

1. **Follower placement: 2a, fix the path to the edge nodes. Needs a networking decision first.** What the investigation found:
   - cloud003 and vps005 are public VPSes (77.68.x). Every LAN node advertises its NATed 192.168.1.x address as its flannel public IP, and flannel runs VXLAN.
   - So VXLAN packets between an edge node and a LAN node can't reach each other in either direction.
   - Fixing this changes the overlay for every tenant in the cluster: either `flannel-backend=wireguard-native` with reachable endpoints, or a Tailscale/WireGuard mesh with `--flannel-iface`.
   - That needs a planned cluster-wide window and owner sign-off. It is not a NebulaDB-only change.
2. **Yes:** the public gateway (`https://ollama.workstation.co.uk/v1`, the same nomic-embed-text @ 768 that int uses) is the last-resort query-embedding fallback.
3. **Home-grown:** an in-cluster CronJob (`memoryAutoscaler`), namespaced RBAC only, using the pod `resize` subresource.
4. **Yes:** BM25-only answers are on by default. They carry `degraded: "lexical_only"` and an `x-nebula-degraded` header, and `NEBULA_SEARCH_LEXICAL_FALLBACK=false` turns them off.

## 6. Progress

| Item | State |
|---|---|
| 1.1 read pool: region-b as last nginx backup, search POSTs via the read pool, 3 tries | chart PR (this change) |
| 1.1 `api.nebuladb.net` read failover: Traefik `failover.errors` 502-504, leader → follower → region-b; writes leader-only | chart PR. GET and POST replay (body intact) verified on int against a 503 stub |
| 1.3 one PDB across all serving copies (`minAvailable: 2` in prod) | chart PR |
| 1.4 embed fallback to public gateway (prod env) | chart PR |
| 1.4 lexical-only search fallback | server PR (in progress) |
| 3.1 requests = settled working set (leader 44Gi, follower 46Gi, region-b 32Gi) | chart PR. Apply in place with no restart, then the next deploy carries them |
| 3.2 memory autoscaler CronJob (dry-run first in prod) | chart PR. Grow and calm paths dry-run-tested on int |
| 3.3 snapshot admission, `/healthz/memory` `wants_limit_bytes`, ingest 429 at critical memory, release after snapshot/bulk | server PR #229 |
| 2.1 follower off debworker00 | blocked on §5.1 networking decision |
| 2.2 region-b re-enable snapshots | after #229 is live (admission prevents the OOM) |

| watchdog: in-cluster CronJob every 3 min (all copies, embed endpoints, showcase key, public hosts), Slack on change | applied in prod 28 Nov (out of band, Helm-adoptable) |
| prod-watch.yml: `bash -e` exited before the report, so Slack never fired | fixed |
| Mac Ollama (11434/11437) + runner: detached supervisors + user crontab (@reboot, every 2 min), no GUI login needed | live 28 Nov; restart verified |

**28 Nov incident:** both LAN Ollama instances died at ~11:40Z. Every write to an embedded bucket (e.g. `web_events`) and every `semantic_match` query returned 500 until ~22:20Z, and nothing alerted, because of the prod-watch bug above plus GitHub running the 15-min cron only 4 times that day. Prod still runs 0.1.141, which has neither the gateway embed fallback (env) nor the lexical-only search fallback. Both ship with the next server rollout.

**Found on the way: debworker00 is CPU-saturated.**
- Load average is ~165 on 12 cores, CPU pressure ~65%, and the kubelet took minutes to start new pods.
- Besides the leader and follower, several processes 80–100 days old (`sudo`, headless Chrome, Python `MainThread`) each hold ~90% of a core.
- They are not NebulaDB processes. Cleaning them up is the owner's call, but they slow recovery and every pod on that node.
