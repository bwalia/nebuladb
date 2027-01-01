/**
 * Typed client for the NebulaDB REST surface.
 *
 * Every URL is relative — Vite proxies in dev and nginx does the
 * same in prod (see apps/showcase/nginx.conf), so the app bundle is
 * portable across environments without rebuilding.
 *
 * Shapes mirror the server's JSON responses 1:1; if the server
 * changes, TypeScript breaks here first.
 */

import { record } from "./demo/tracer";

export interface EmbedEndpoint {
  name: string;
  fallback: boolean;
  healthy: boolean;
  consecutive_failures: number;
  retry_in_ms: number;
  last_error?: string | null;
  successes: number;
  failures: number;
}

export interface Health {
  /** `degraded` when an embedding endpoint is failing (requests still
   *  succeed through the others). */
  status: "ok" | "degraded";
  /** Per-endpoint embedding health, when failover is configured. */
  embed?: EmbedEndpoint[];
  docs: number;
  dim: number;
  model: string;
  // Present on the deployed server; shown in the bottom status bar.
  version?: string;
  git_commit?: string;
  /** ISO build time baked into the binary. */
  build_date?: string;
  /** Helm upgrade time (`NEBULA_DEPLOYED_AT`), jobshout-style. */
  deployed_at?: string;
  /** Ring name (`int` / `prod` / …). */
  env?: string;
  /** Container image tag (often short sha). */
  image_tag?: string;
}

export interface Hit {
  bucket: string;
  id: string;
  text: string;
  score: number;
  metadata: Record<string, unknown>;
}

export interface SearchResponse {
  hits: Hit[];
  took_ms: number;
  /** Present when the request set `explain: true`. */
  explain?: Explain;
}

export interface SqlRow {
  id: string;
  bucket: string;
  score: number;
  fields: Record<string, unknown>;
}

export interface SqlResponse {
  took_ms: number;
  rows: SqlRow[];
  /** Present for `explain: true` and for `EXPLAIN [ANALYZE] ...` SQL. */
  explain?: Explain;
}

// ---- EXPLAIN ------------------------------------------------------------
//
// How a query arrived at its result — the server's analogue of Postgres
// `EXPLAIN ANALYZE`, shared by SQL, search and RAG. Mirrors the server's
// JSON 1:1 (contract: every field name here is what the server emits).

/** One executed (or, for plan-only EXPLAIN, planned) pipeline stage. */
export interface ExplainStage {
  /** Stable id: "parse" | "plan" | "cache" | "embed" | "hnsw" | "bm25" |
   *  "fuse" | "bucket_filter" | "filter" | "sort" | "limit" | "project" |
   *  "aggregate" | "join" | "expand" | "merge" | "rerank" | "prompt" |
   *  "llm". Unknown names render generically. */
  name: string;
  label: string;
  detail: string;
  rows_in: number | null;
  rows_out: number | null;
  /** Microseconds; 0 for plan-only EXPLAIN. */
  took_us: number;
  attrs: Record<string, unknown>;
}

export interface ExplainNote {
  level: "info" | "warn";
  message: string;
}

export interface TermContribution {
  term: string;
  tf: number;
  df: number;
  idf: number;
  contribution: number;
}

export interface HitExplain {
  id: string;
  rank: number;
  final_score: number;
  score_kind: "distance" | "fused" | "bm25";
  vector: null | {
    distance: number;
    similarity: number;
    normalized: number | null;
    /** Fusion weight applied to `normalized` (hybrid only). */
    weight: number | null;
    weighted: number | null;
    rank: number | null;
  };
  bm25: null | {
    score: number;
    normalized: number | null;
    /** Fusion weight applied to `normalized` (hybrid only). */
    weight: number | null;
    weighted: number | null;
    rank: number | null;
    terms: TermContribution[];
  };
  filters: null | Array<{ predicate: string; actual: unknown; passed: boolean }>;
}

export interface Explain {
  kind: "sql" | "search" | "rag";
  /** true = the query ran (ANALYZE); false = plan-only EXPLAIN. */
  analyzed: boolean;
  summary: string;
  total_us: number;
  stages: ExplainStage[];
  notes: ExplainNote[];
  hits: HitExplain[];
  plan: unknown | null;
  prompt: string | null;
  text: string[];
}

export interface RagJsonResponse {
  query: string;
  context: Hit[];
  answer: string;
}

export interface ApiErrorBody {
  error: { code: string; message: string };
}

export interface BucketStats {
  bucket: string;
  docs: number;
  parent_docs: number;
  metadata_keys: Array<[string, number]>;
}

export interface AuditEntry {
  ts_ms: number;
  principal: string;
  method: string;
  path: string;
  status: number;
}

/**
 * The server returns a tagged plan tree; we leave the shape `unknown`
 * to avoid mirroring every QueryPlan variant in TypeScript. The
 * Admin tab renders it as pretty-printed JSON anyway.
 */
export type QueryPlan = unknown;

export interface StatsSnapshot {
  requests_total: number;
  requests_errors: number;
  auth_failures: number;
  rate_limited: number;
  jwt_failures: number;
  docs_inserted: number;
  docs_deleted: number;
  searches_vector: number;
  searches_semantic: number;
  rag_requests: number;
  embed_cache_hits: number;
  embed_cache_misses: number;
  embed_cache_evictions: number;
  embed_cache_inserts: number;
  total_docs_live: number;
}

export interface SlowQueryEntry {
  ts_ms: number;
  took_ms: number;
  rows: number;
  sql: string;
  ok: boolean;
}

export interface AgentStep {
  name: string;
  status: "pass" | "warn" | "block" | "redact" | "quarantine" | "skip" | "pending";
  detail: Record<string, unknown>;
}

export interface AgentTurn {
  role: "user" | "assistant";
  text: string;
  at_ms: number;
  blocked: boolean;
  trace?: AgentStep[];
}

export interface AgentIntent {
  key: string;
  title: string;
  tools: string[];
  scopes: string[];
  kinds: string[];
  hitl: boolean;
}

export interface AgentMe {
  identity: { subject: string; subject_hash: string; verified: boolean; source: string };
  vault_bucket: string;
  kb_bucket: string;
  seeded_now: number;
  sessions: Array<{ id: string; title: string; created_ms: number; turns: number }>;
  intents: AgentIntent[];
  model: string;
}

export interface AgentReply {
  answer: string;
  intent: string;
  blocked: boolean;
  citations: Array<{ n: number; id: string; source: string; text: string }>;
  trace: AgentStep[];
}

export interface AgentSelftest {
  passed: number;
  total: number;
  checks: Array<{ check: string; passed: boolean; detail: Record<string, unknown> }>;
}

export interface WalStats {
  segment_count: number;
  total_bytes: number;
  oldest_seq: number;
  newest_seq: number;
}

export interface DurabilityInfo {
  persistent: boolean;
  data_dir: string | null;
  wal: WalStats | null;
}

export interface SnapshotOutcome {
  path: string;
  wal_seq_captured: number;
}

/**
 * Thrown on non-2xx responses. Carries the decoded body so the UI
 * can show the server's stable `code` string (e.g. `sql_parse`)
 * rather than a generic "something went wrong".
 */

// ---- cluster / replication / backup ------------------------------------
// These mirror the server's admin surface (crates/nebula-server routes:
// /admin/cluster/nodes, /admin/replication, /admin/backups, ...). Fields
// are optional where the server only populates them in some roles, so a
// standalone node renders without exploding.

/** One probed peer from GET /admin/cluster/nodes. */
export interface ClusterPeer {
  id: string;
  base_url: string;
  /** true healthy, false sick, null/undefined unreachable */
  healthy?: boolean | null;
  docs?: number | null;
  probe_ms?: number | null;
}

/** Full cluster membership view (not a bare array). */
export interface ClusterTopology {
  self_id?: string | null;
  role?: string;
  leader_url?: string | null;
  peers: ClusterPeer[];
}

/** @deprecated Prefer ClusterTopology — kept for call sites that only need a peer row. */
export type ClusterNode = ClusterPeer;

export interface WalCursor {
  segment_seq: number;
  byte_offset: number;
}

/** Cross-region (XDCR) consumer status for one remote. */
export interface RemoteRegionStatus {
  region: string;
  grpc_url: string;
  healthy: boolean;
  last_applied_segment?: number | null;
  last_applied_byte_offset?: number | null;
  applied_records: number;
  consecutive_errors: number;
  last_error?: string | null;
  last_error_at?: string | null;
}

export interface ReplicationInfo {
  role?: string;
  region?: string | null;
  local_newest?: WalCursor | null;
  follower_applied?: WalCursor | null;
  leader_newest_probed?: WalCursor | null;
  /** Same-segment follower lag in bytes; null when cross-segment or N/A. */
  lag_bytes?: number | null;
  behind?: boolean | null;
  remotes?: RemoteRegionStatus[];
}

export interface HomeRegionInfo {
  bucket: string;
  home_region?: string | null;
  home_epoch?: number | null;
  replicated_to?: string[];
  node_region?: string;
  has_home?: boolean;
}

export interface PromoteResponse {
  role: string;
  promoted: boolean;
}

export interface BucketExport {
  bucket: string;
  dim?: number;
  docs: unknown[];
}

export interface BucketImportResult {
  bucket: string;
  imported: number;
}

export interface BackupEntry {
  id?: string;
  path?: string;
  created_ms?: number;
  bytes?: number;
  wal_seq?: number;
  [k: string]: unknown;
}

export interface VersionInfo {
  version?: string;
  git_commit?: string;
  [k: string]: unknown;
}

/** One-line reason for a failed call: the server's JSON message when
 *  there is one, else the start of the body (nginx's "Host not found",
 *  "no endpoints available"), instead of a bare "503: unknown". */
export function apiErrorDetail(e: unknown): string {
  if (!(e instanceof ApiError)) return (e as Error).message;
  let msg = "";
  try {
    msg = (JSON.parse(e.body) as ApiErrorBody).error?.message ?? "";
  } catch {
    msg = e.body.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim();
  }
  return `${e.status}${e.code !== "unknown" ? ` ${e.code}` : ""}${msg ? `: ${msg.slice(0, 160)}` : ""}`;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    public body: string
  ) {
    super(`${status}: ${code}`);
  }
}

/**
 * fetch, retrying a 429 after its `Retry-After` (capped, a few tries).
 * A 429 is refused before the handler runs, so retrying any method is
 * safe. Every visitor shares the showcase's internal key, so a burst
 * elsewhere (pixel traffic, another tab seeding) shouldn't fail a page.
 */
async function fetchRetrying429(path: string, init: RequestInit): Promise<Response> {
  const MAX_TRIES = 4;
  for (let attempt = 1; ; attempt++) {
    const resp = await fetch(path, init);
    if (resp.status !== 429 || attempt >= MAX_TRIES) return resp;
    const after = Number(resp.headers.get("retry-after"));
    const waitMs = Math.min(Number.isFinite(after) && after > 0 ? after * 1000 : 500 * attempt, 5000);
    await new Promise((r) => setTimeout(r, waitMs + Math.random() * 250));
  }
}

async function request<T>(
  path: string,
  init?: RequestInit
): Promise<T> {
  const method = (init?.method ?? "GET").toUpperCase();
  // Parsed back out so the trace panel can pretty-print the body we
  // actually sent rather than a re-stringified guess.
  let requestBody: unknown;
  if (typeof init?.body === "string") {
    try {
      requestBody = JSON.parse(init.body);
    } catch {
      requestBody = init.body;
    }
  }
  const started = performance.now();
  let resp: Response;
  try {
    resp = await fetchRetrying429(path, {
      ...init,
      headers: {
        "content-type": "application/json",
        ...(init?.headers || {}),
      },
    });
  } catch (e) {
    record({
      method,
      path,
      status: 0,
      tookMs: Math.round(performance.now() - started),
      requestBody,
      error: (e as Error).message,
    });
    throw e;
  }
  const text = await resp.text();
  const tookMs = Math.round(performance.now() - started);

  if (!resp.ok) {
    let code = "unknown";
    try {
      const parsed: ApiErrorBody = JSON.parse(text);
      code = parsed.error?.code ?? code;
    } catch {
      /* non-JSON error body (e.g. pgwire path) — fall back to status */
    }
    record({ method, path, status: resp.status, tookMs, requestBody, error: `${code}: ${text.slice(0, 400)}` });
    throw new ApiError(resp.status, code, text);
  }

  // Endpoints returning 204 No Content (document delete) produce an
  // empty body; callers just discard the result.
  const parsed = text ? (JSON.parse(text) as T) : (undefined as T);
  record({ method, path, status: resp.status, tookMs, requestBody, responseBody: parsed });
  return parsed;
}

export const api = {
  health: () => request<Health>("/healthz"),

  /** Probe a peer through the showcase nginx `/peer/<id>/` rewrite. */
  peerHealth: (peer: "follower" | "region-b") =>
    request<Health>(`/peer/${peer}/healthz`),

  /** Embed model/dim migrate progress (dump → flip → drain). */
  embedMigrate: () =>
    request<{
      state: string;
      source_model?: string;
      source_dim?: number;
      target_model?: string;
      target_dim?: number;
      dumped?: number;
      total?: number;
      drained?: number;
      error?: string | null;
    }>("/api/v1/admin/embed/migrate"),

  /** Resource / memory mode snapshot (design 0010). */
  reliability: () =>
    request<{
      mode?: string;
      memory_used_bytes?: number;
      memory_limit_bytes?: number;
      [k: string]: unknown;
    }>("/api/v1/admin/reliability"),

  upsertDoc: (bucket: string, id: string, text: string, metadata: unknown = {}) =>
    request<{ bucket: string; id: string; dim: number }>(
      `/api/v1/bucket/${encodeURIComponent(bucket)}/doc`,
      {
        method: "POST",
        body: JSON.stringify({ id, text, metadata }),
      }
    ),

  upsertDocument: (bucket: string, docId: string, text: string, metadata: unknown = {}) =>
    request<{ bucket: string; doc_id: string; chunks: number }>(
      `/api/v1/bucket/${encodeURIComponent(bucket)}/document`,
      {
        method: "POST",
        body: JSON.stringify({ doc_id: docId, text, metadata }),
      }
    ),

  getDoc: (bucket: string, id: string) =>
    request<{ bucket: string; id: string; text: string; metadata: Record<string, unknown> }>(
      `/api/v1/bucket/${encodeURIComponent(bucket)}/doc/${encodeURIComponent(id)}`
    ),

  deleteDoc: (bucket: string, id: string) =>
    request<void>(
      `/api/v1/bucket/${encodeURIComponent(bucket)}/doc/${encodeURIComponent(id)}`,
      { method: "DELETE" }
    ),

  deleteDocument: (bucket: string, docId: string) =>
    request<{ bucket: string; doc_id: string; chunks_removed: number }>(
      `/api/v1/bucket/${encodeURIComponent(bucket)}/document/${encodeURIComponent(docId)}`,
      { method: "DELETE" }
    ),

  search: (
    query: string,
    top_k = 5,
    bucket?: string,
    opts: { hybrid?: boolean; explain?: boolean } = {}
  ) =>
    request<SearchResponse>("/api/v1/ai/search", {
      method: "POST",
      // Only send the flags when set so the request body for the plain
      // path is unchanged.
      body: JSON.stringify({
        query,
        top_k,
        bucket,
        ...(opts.hybrid ? { hybrid: true } : {}),
        ...(opts.explain ? { explain: true } : {}),
      }),
    }),

  azureSearch: (
    index: string,
    body: {
      search: string;
      top?: number;
      queryType?: string;
      filter?: string;
      explain?: boolean;
      backend?: "native" | "azure";
    }
  ) =>
    request<Record<string, unknown>>(
      `/api/v1/azure-search/indexes/${encodeURIComponent(index)}/docs/search`,
      {
        method: "POST",
        headers: body.backend
          ? { "X-Nebula-Search-Backend": body.backend }
          : undefined,
        body: JSON.stringify({
          search: body.search,
          top: body.top ?? 10,
          queryType: body.queryType ?? "semantic",
          ...(body.filter ? { filter: body.filter } : {}),
          ...(body.explain ? { explain: true } : {}),
        }),
      }
    ),

  listIndexes: () =>
    request<{ value: unknown[] }>("/api/v1/azure-search/indexes"),

  compat: (product?: string) =>
    request<unknown>(
      product ? `/api/v1/compat/${encodeURIComponent(product)}` : "/api/v1/compat"
    ),

  companiesHouseStatus: () =>
    request<{
      configured: boolean;
      fixture_available: boolean;
      hint: string;
      enrich_website?: boolean;
      firecrawl?: boolean;
      google_cse?: boolean;
    }>("/api/v1/companies-house/status"),

  companiesHouseSearch: (q: string) =>
    request<{
      items?: unknown[];
      fixture?: boolean;
      message?: string;
      total_results?: number;
    }>(`/api/v1/companies-house/search?q=${encodeURIComponent(q)}`),

  companiesHouseCompany: (number: string) =>
    request<Record<string, unknown>>(
      `/api/v1/companies-house/company/${encodeURIComponent(number)}?include_extras=true`
    ),

  // Secure agent demo: identity-bound sessions behind the showcase's OIDC sign-in.
  agentMe: () => request<AgentMe>("/api/v1/agent/me"),
  agentCreateSession: () =>
    request<{ id: string; title: string }>("/api/v1/agent/sessions", { method: "POST", body: "{}" }),
  agentSession: (id: string) =>
    request<{ id: string; turns: AgentTurn[] }>(`/api/v1/agent/sessions/${encodeURIComponent(id)}`),
  agentDeleteSession: (id: string) =>
    request<{ deleted: string }>(`/api/v1/agent/sessions/${encodeURIComponent(id)}`, { method: "DELETE" }),
  agentMessage: (id: string, message: string) =>
    request<AgentReply>(`/api/v1/agent/sessions/${encodeURIComponent(id)}/messages`, {
      method: "POST",
      body: JSON.stringify({ message }),
    }),
  agentSelftest: () => request<AgentSelftest>("/api/v1/agent/selftest", { method: "POST", body: "{}" }),

  /** Compare the live registered office with the bulk-loaded register doc; rewrite it if it moved. */
  companiesHouseSyncAddress: (number: string, bucket = "companies_house") =>
    request<{
      status: "updated" | "unchanged" | "not_local";
      doc_id: string;
      local?: string | null;
      live?: string | null;
    }>(`/api/v1/companies-house/company/${encodeURIComponent(number)}/sync-address`, {
      method: "POST",
      body: JSON.stringify({ bucket }),
    }),

  companiesHouseIngest: (number: string, bucket = "companies_house") =>
    request<{
      upserted?: string[];
      company?: Record<string, unknown>;
      fixture?: boolean;
      sources?: Array<{
        id?: string;
        source?: string;
        kind?: string;
        url?: string | null;
        email?: string | null;
        found?: boolean;
      }>;
      website?: { url: string; source: string; email?: string | null } | null;
      enrich_website?: boolean;
    }>(`/api/v1/companies-house/company/${encodeURIComponent(number)}/ingest`, {
      method: "POST",
      body: JSON.stringify({ upsert: true, bucket, enrich_website: true }),
    }),

  shopStatus: () =>
    request<{
      configured: boolean;
      seed_embedded?: boolean;
      seed_categories?: number;
      seed_products?: number;
      catalog_bucket?: string;
      stock_bucket?: string;
      chats_bucket?: string;
      shop_public_url?: string;
      note?: string;
    }>("/api/v1/shop/status"),

  shopIngestCatalog: (opts?: {
    catalog_bucket?: string;
    stock_bucket?: string;
    catalog?: unknown;
  }) =>
    request<{
      catalog_bucket: string;
      stock_bucket: string;
      catalog_docs: number;
      stock_docs: number;
      upserted?: string[];
      sources?: Array<{
        id?: string;
        kind?: string;
        slug?: string;
        sku?: string;
        qty_available?: number;
      }>;
      shop_public_url?: string;
    }>("/api/v1/shop/catalog/ingest", {
      method: "POST",
      body: JSON.stringify({
        upsert: true,
        catalog_bucket: opts?.catalog_bucket ?? "shop_catalog",
        stock_bucket: opts?.stock_bucket ?? "shop_stock_levels",
        catalog: opts?.catalog,
      }),
    }),

  shopSearchProducts: (q: string, bucket = "shop_catalog", top_k = 8) =>
    request<{
      bucket: string;
      q: string;
      hits: Array<{
        id: string;
        score: number;
        text: string;
        metadata?: Record<string, unknown>;
      }>;
    }>(
      `/api/v1/shop/products/search?q=${encodeURIComponent(q)}&bucket=${encodeURIComponent(bucket)}&top_k=${top_k}`
    ),

  shopFeasibility: (body: {
    product_slug: string;
    qty?: number;
    selections?: Record<string, Array<{ option: string; qty?: number }>>;
    stock_bucket?: string;
  }) =>
    request<Record<string, unknown>>("/api/v1/shop/feasibility", {
      method: "POST",
      body: JSON.stringify(body),
    }),

  shopUpsertStock: (body: {
    sku: string;
    qty_available: number;
    slug?: string;
    name?: string;
    lead_time_days?: number;
    allow_backorder?: boolean;
    bucket?: string;
    group?: string;
    option?: string;
  }) =>
    request<Record<string, unknown>>("/api/v1/shop/stock", {
      method: "POST",
      body: JSON.stringify(body),
    }),

  shopIngestChat: (body: {
    session_id: string;
    role: string;
    content: string;
    bucket?: string;
    customer_ref?: string;
    meta?: unknown;
  }) =>
    request<{ bucket: string; id: string; session_id: string }>(
      "/api/v1/shop/chats/ingest",
      {
        method: "POST",
        body: JSON.stringify(body),
      }
    ),

  sql: (sql: string, explain = false) =>
    request<SqlResponse>("/api/v1/query", {
      method: "POST",
      body: JSON.stringify(explain ? { sql, explain: true } : { sql }),
    }),

  ragJson: (query: string, top_k = 5, bucket?: string) =>
    request<RagJsonResponse>("/api/v1/ai/rag", {
      method: "POST",
      body: JSON.stringify({ query, top_k, bucket, stream: false }),
    }),

  explain: (sql: string) =>
    request<QueryPlan>("/api/v1/query/explain", {
      method: "POST",
      body: JSON.stringify({ sql }),
    }),

  buckets: () =>
    request<BucketStats[]>("/api/v1/admin/buckets"),

  audit: (limit = 200) =>
    request<AuditEntry[]>(`/api/v1/admin/audit?limit=${limit}`),

  stats: () => request<StatsSnapshot>("/api/v1/admin/stats"),

  slow: () => request<SlowQueryEntry[]>("/api/v1/admin/slow"),

  durability: () => request<DurabilityInfo>("/api/v1/admin/durability"),

  takeSnapshot: () =>
    request<SnapshotOutcome>("/api/v1/admin/snapshot", { method: "POST" }),

  compactWal: () =>
    request<{ removed_segments: number }>("/api/v1/admin/wal/compact", {
      method: "POST",
    }),

  emptyBucket: (bucket: string) =>
    request<{ bucket: string; removed: number }>(
      `/api/v1/admin/bucket/${encodeURIComponent(bucket)}/empty`,
      { method: "POST" }
    ),

  // ---- real endpoints beyond the original 8 tabs -----------------------

  /**
   * Raw neighbour lookup against the HNSW index.
   *
   * Takes an already-computed embedding — the server's
   * `VectorSearchRequest` requires `vector: Vec<f32>` and will reject a
   * bare query string with 422. Use `search()` for text.
   * `ef` tunes HNSW search breadth (recall vs latency).
   */
  vectorSearch: (vector: number[], top_k = 5, bucket?: string, ef?: number) =>
    request<SearchResponse>("/api/v1/vector/search", {
      method: "POST",
      body: JSON.stringify({ vector, top_k, bucket, ef }),
    }),

  /** Non-streaming RAG answer with citations. */
  ragAnswer: (query: string, top_k = 5, bucket?: string) =>
    request<RagJsonResponse>("/api/v1/rag/answer", {
      method: "POST",
      body: JSON.stringify({ query, top_k, bucket }),
    }),

  version: () => request<VersionInfo>("/api/v1/admin/version"),

  clusterNodes: () => request<ClusterTopology>("/api/v1/admin/cluster/nodes"),

  replication: () => request<ReplicationInfo>("/api/v1/admin/replication"),

  /** Promote the targeted peer (follower) to leader. Hits /peer/<id>/… */
  promoteOnPeer: (peer: "follower" | "region-b" = "follower") =>
    request<PromoteResponse>(`/peer/${peer}/api/v1/admin/promote`, {
      method: "POST",
    }),

  homeRegion: (bucket: string) =>
    request<HomeRegionInfo>(
      `/api/v1/admin/bucket/${encodeURIComponent(bucket)}/home-region`
    ),

  backups: () => request<BackupEntry[]>("/api/v1/admin/backups"),

  createBackup: () =>
    request<BackupEntry>("/api/v1/admin/backup", { method: "POST" }),

  restore: (id: string) =>
    request<{ ok: boolean }>(`/api/v1/admin/restore/${encodeURIComponent(id)}`, {
      method: "POST",
    }),

  exportBucket: (bucket: string) =>
    request<BucketExport>(
      `/api/v1/admin/bucket/${encodeURIComponent(bucket)}/export`
    ),

  /** Import on primary (default) or a peer via /peer/<id>/… */
  importBucket: (
    bucket: string,
    body: BucketExport,
    peer?: "follower" | "region-b"
  ) => {
    const prefix = peer ? `/peer/${peer}` : "";
    return request<BucketImportResult>(
      `${prefix}/api/v1/admin/bucket/${encodeURIComponent(bucket)}/import`,
      {
        method: "POST",
        body: JSON.stringify({ dim: body.dim, docs: body.docs }),
      }
    );
  },

  bulkDocs: (bucket: string, docs: Array<{ id: string; text: string; metadata?: unknown }>) =>
    request<{ bucket: string; inserted: number; requested: number }>(
      `/api/v1/bucket/${encodeURIComponent(bucket)}/docs/bulk`,
      { method: "POST", body: JSON.stringify({ items: docs }) }
    ),

  /** Search with every knob the Labs need (`ef`, hybrid, explain). */
  searchEx: (body: { query: string; top_k?: number; bucket?: string; ef?: number; hybrid?: boolean; explain?: boolean }) =>
    request<SearchResponse>("/api/v1/ai/search", { method: "POST", body: JSON.stringify(body) }),

  /** LLMs the AI gateway can route to (one entry per configured provider). */
  aiModels: () =>
    request<{ models: AiModelInfo[]; default_provider: string }>("/api/v1/ai/models"),

  /** Gateway + embedder config (embedding model name and dim, mock-only flag). */
  aiConfig: () =>
    request<{ default_provider: string; dev_mock_only: boolean; embedding: { model: string | null; dim: number } }>(
      "/api/v1/ai/config"
    ),

  /** One non-streaming LLM call with an explicit system prompt — no retrieval. */
  aiChat: (body: { message: string; system?: string; provider?: string; model?: string; temperature?: number; max_tokens?: number }) =>
    request<AiChatResponse>("/api/v1/ai/chat", { method: "POST", body: JSON.stringify({ ...body, stream: false }) }),
};

export interface AiModelInfo {
  id: string;
  provider: string;
  display_name: string;
  context_window?: number;
  is_mock: boolean;
  capabilities: { chat: boolean; reasoning: boolean; tool_calling: boolean; structured_output: boolean };
}

export interface AiChatResponse {
  answer: string;
  provider: string;
  model: string;
  trace_id: string;
  /** Provider that answered instead, when the chosen one failed. Older servers leave it out. */
  fallback_used?: string | null;
  usage: { prompt_tokens: number | null; completion_tokens: number | null };
  is_mock: boolean;
}
