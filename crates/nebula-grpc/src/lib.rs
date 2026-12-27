// `tonic::Status` is ~176 bytes and shows up in every RPC return
// signature. Clippy's `result_large_err` fires on every such signature
// in this crate; boxing would add allocations to the hot path and
// obscure generated code. Acknowledge once and move on.
#![allow(clippy::result_large_err)]

//! gRPC surface for NebulaDB.
//!
//! Exposes three services — [`pb::document_service_server::DocumentService`],
//! [`pb::search_service_server::SearchService`], and
//! [`pb::ai_service_server::AIService`] — all backed by the same
//! `nebula-index` state that powers the REST server. Keeping the same
//! core means the two transports can't diverge on behavior: bug fixes
//! and feature additions in the index crate surface through both.
//!
//! No auth or rate-limit layer here yet. In-cluster gRPC commonly
//! terminates behind an envoy/nginx sidecar that already handles
//! those concerns; wiring Tonic interceptors for JWT verification
//! mirrors the REST layer and is a logical follow-up.

use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use nebula_chunk::Chunker;
use nebula_core::NodeRole;
use nebula_index::TextIndex;
use nebula_llm::{build_rag_prompt, LlmChunk, LlmClient};

/// Generated prost + tonic types.
///
/// `tonic-build` emits a module matching the proto package
/// (`nebula.v1`). We re-expose it under a shorter alias for call sites.
pub mod pb {
    tonic::include_proto!("nebula.v1");
}

/// Shared runtime state. Identical shape to the REST server's view —
/// no cloning of data, just `Arc`s.
#[derive(Clone)]
pub struct GrpcState {
    pub index: Arc<TextIndex>,
    pub llm: Arc<dyn LlmClient>,
    pub chunker: Arc<dyn Chunker>,
    /// Runtime-mutable node role. Reads are always allowed; writes are
    /// rejected with [`Status::failed_precondition`] when the role is
    /// [`NodeRole::Follower`]. Parity with the REST
    /// `guard_writes_on_follower` middleware — and shared (same `Arc`)
    /// with it and the pgwire handler so a `POST /admin/promote` flips
    /// every protocol's write-guard at once (design 0009 §5).
    pub role: Arc<nebula_core::AtomicNodeRole>,
    /// Optional region name; when set, DocumentService rejects writes
    /// to buckets whose home_region is not this value. `None` disables
    /// the check (single-region behaviour).
    pub region: Option<String>,
    /// Raft handle when this server booted in raft mode. `Some` ⇒
    /// gRPC writes go through `RaftHandle::submit_mutation`; `None` ⇒
    /// the legacy single-leader path applies directly to the index.
    /// Mirrors the REST `AppState::raft` field.
    pub raft: Option<Arc<nebula_raft::RaftHandle>>,
}

impl GrpcState {
    pub fn new(
        index: Arc<TextIndex>,
        llm: Arc<dyn LlmClient>,
        chunker: Arc<dyn Chunker>,
    ) -> Self {
        Self::with_role(index, llm, chunker, NodeRole::default())
    }

    pub fn with_role(
        index: Arc<TextIndex>,
        llm: Arc<dyn LlmClient>,
        chunker: Arc<dyn Chunker>,
        role: NodeRole,
    ) -> Self {
        Self::with_shared_role(
            index,
            llm,
            chunker,
            Arc::new(nebula_core::AtomicNodeRole::new(role)),
        )
    }

    /// Like [`Self::with_role`] but takes a *shared* role atomic so the
    /// gRPC write-guard observes the same role as the REST middleware
    /// and pgwire handler. `main.rs` constructs one atomic and clones
    /// this `Arc` into all three servers (design 0009 §5).
    pub fn with_shared_role(
        index: Arc<TextIndex>,
        llm: Arc<dyn LlmClient>,
        chunker: Arc<dyn Chunker>,
        role: Arc<nebula_core::AtomicNodeRole>,
    ) -> Self {
        Self {
            index,
            llm,
            chunker,
            role,
            region: None,
            raft: None,
        }
    }

    /// Bolt-on setter — keeps `with_role` signature compatible with
    /// existing callers that don't care about multi-region yet.
    pub fn with_region(mut self, region: Option<String>) -> Self {
        self.region = region;
        self
    }

    /// Attach a Raft handle. When set, DocumentService writes route
    /// through `RaftHandle::submit_mutation` instead of mutating the
    /// index directly — same model the REST `upsert_doc` handler uses.
    pub fn with_raft(mut self, raft: Arc<nebula_raft::RaftHandle>) -> Self {
        self.raft = Some(raft);
        self
    }

    /// The WAL handle this state will replicate from, if any.
    /// Derived from the index rather than stored separately so the
    /// two can't disagree about persistence mode.
    pub fn wal(&self) -> Option<Arc<nebula_wal::Wal>> {
        self.index.wal()
    }
}

/// Stable error detail string emitted when a follower refuses a write.
/// REST returns `409 read_only_follower`; gRPC returns
/// `FAILED_PRECONDITION` with this message so clients can pattern-match
/// without parsing prose.
pub const READ_ONLY_FOLLOWER: &str = "read_only_follower";

/// Stable error detail prefix emitted when a Raft non-leader refuses a
/// write. REST returns 421 `not_leader` with leader_id + leader_addr in
/// the body; gRPC returns `FAILED_PRECONDITION` and the message has
/// the form `not_leader: leader_addr=<addr|unknown> leader_id=<id|unknown>`
/// so a typed gRPC client can parse without depending on a prose match.
/// The `not_leader` keyword is distinct from `read_only_follower` so
/// callers can branch on which guard fired (within-region follower vs
/// raft non-leader). Mirrors the REST `code: not_leader` pattern.
pub const NOT_LEADER: &str = "not_leader";

fn follower_write_error() -> Status {
    Status::failed_precondition(READ_ONLY_FOLLOWER)
}

/// Convert a [`nebula_raft::SubmitError`] into a gRPC [`Status`].
///
/// - `NotLeader` becomes a `FAILED_PRECONDITION` carrying the leader id
///   + addr in the message body (parseable, see [`NOT_LEADER`]).
/// - `Other` collapses to `INTERNAL` — these correspond to openraft
///   fatal states the operator should investigate.
fn raft_submit_error(e: nebula_raft::SubmitError) -> Status {
    match e {
        nebula_raft::SubmitError::NotLeader {
            leader_id,
            leader_addr,
        } => {
            let id = leader_id
                .map(|i| i.to_string())
                .unwrap_or_else(|| "unknown".into());
            let addr = leader_addr.unwrap_or_else(|| "unknown".into());
            Status::failed_precondition(format!(
                "{NOT_LEADER}: leader_addr={addr} leader_id={id}"
            ))
        }
        nebula_raft::SubmitError::Other(msg) => Status::internal(msg),
    }
}

/// Emitted when gRPC rejects a write because the bucket's home region
/// is elsewhere. Mirrors the REST `wrong_home_region` contract so
/// clients can branch on a single constant across transports.
pub const WRONG_HOME_REGION: &str = "wrong_home_region";

/// Check the home-region guard for a gRPC write. Returns `Ok(())` to
/// proceed and `Err(Status::FailedPrecondition)` to reject. A `None`
/// region on the state disables the check (single-region mode); an
/// absent home on the bucket also lets the write through (implicit
/// single-region bucket).
///
/// The error message embeds the expected region so that a typed
/// client can parse and retry without re-reading the seed doc.
fn check_home_region(state: &GrpcState, bucket: &str) -> Result<(), Status> {
    let Some(my_region) = state.region.as_deref() else {
        return Ok(());
    };
    let Some(doc) = state.index.get(bucket, __seed_doc_id()) else {
        return Ok(());
    };
    let home = doc
        .metadata
        .as_object()
        .and_then(|m| m.get("home_region"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    match home {
        None => Ok(()),
        Some(h) if h == my_region => Ok(()),
        Some(h) => Err(Status::failed_precondition(format!(
            "{WRONG_HOME_REGION}: bucket home is {h}"
        ))),
    }
}

// ---- Document ----

#[derive(Clone)]
pub struct DocumentSvc {
    state: GrpcState,
}

impl DocumentSvc {
    pub fn new(state: GrpcState) -> Self {
        Self { state }
    }
}

#[async_trait]
impl pb::document_service_server::DocumentService for DocumentSvc {
    async fn upsert_document(
        &self,
        req: Request<pb::UpsertDocumentRequest>,
    ) -> Result<Response<pb::UpsertDocumentResponse>, Status> {
        if self.state.role.is_read_only() {
            return Err(follower_write_error());
        }
        let r = req.into_inner();
        if r.bucket.is_empty() || r.doc_id.is_empty() {
            return Err(Status::invalid_argument("bucket and doc_id required"));
        }
        if r.text.trim().is_empty() {
            return Err(Status::invalid_argument("text required"));
        }
        check_home_region(&self.state, &r.bucket)?;
        let metadata = parse_metadata(&r.metadata_json)?;

        let chunks = if let Some(raft) = &self.state.raft {
            // Raft mode: leader chunks + batch-embeds + submits one
            // log entry. State-machine apply on every peer reuses the
            // same standalone code path (TextIndex::apply_wal_record)
            // — peers reach byte-identical state without re-embedding.
            // Mirrors the REST `upsert_document` handler from 2.5d.
            let chunked = self.state.chunker.chunk(&r.text);
            if chunked.is_empty() {
                return Err(Status::invalid_argument("chunker produced no chunks"));
            }
            let inputs: Vec<String> = chunked.iter().map(|c| c.text.clone()).collect();
            let vectors = self
                .state
                .index
                .embedder()
                .embed(&inputs)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            if vectors.len() != chunked.len() {
                return Err(Status::internal(format!(
                    "embedder returned {} vectors for {} chunks",
                    vectors.len(),
                    chunked.len()
                )));
            }
            for v in &vectors {
                if v.len() != self.state.index.dim() {
                    return Err(Status::internal(format!(
                        "vector dim {} != index dim {}",
                        v.len(),
                        self.state.index.dim()
                    )));
                }
            }
            let wal_chunks: Vec<nebula_wal::WalChunk> = chunked
                .iter()
                .zip(vectors.iter())
                .map(|(c, v)| nebula_wal::WalChunk {
                    index: c.index,
                    char_start: c.char_start,
                    text: c.text.clone(),
                    vector: v.clone(),
                })
                .collect();
            let count = wal_chunks.len();
            let payload =
                nebula_raft::LogPayload::Mutation(nebula_wal::WalRecord::UpsertDocument {
                    bucket: r.bucket.clone(),
                    doc_id: r.doc_id.clone(),
                    chunks: wal_chunks,
                    metadata_json: r.metadata_json.clone(),
                });
            raft.submit_mutation(payload)
                .await
                .map_err(raft_submit_error)?;
            count
        } else {
            self.state
                .index
                .upsert_document(
                    &r.bucket,
                    &r.doc_id,
                    &r.text,
                    self.state.chunker.as_ref(),
                    metadata,
                )
                .await
                .map_err(|e| Status::internal(e.to_string()))?
        };

        Ok(Response::new(pb::UpsertDocumentResponse {
            bucket: r.bucket,
            doc_id: r.doc_id,
            chunks: chunks as u32,
        }))
    }

    async fn delete_document(
        &self,
        req: Request<pb::DeleteDocumentRequest>,
    ) -> Result<Response<pb::DeleteDocumentResponse>, Status> {
        if self.state.role.is_read_only() {
            return Err(follower_write_error());
        }
        let r = req.into_inner();
        check_home_region(&self.state, &r.bucket)?;

        let removed = if let Some(raft) = &self.state.raft {
            // Raft mode: peek count from the leader's local view for the
            // response body, then submit. Apply tolerates a missing
            // doc_id (matches standalone WAL replay) so a stale peek
            // that under-counts is a monitoring concern, not correctness.
            // Mirrors the REST `delete_document` handler from 2.5d.
            let local_count = self.state.index.count_chunks(&r.bucket, &r.doc_id);
            let payload = nebula_raft::LogPayload::Mutation(nebula_wal::WalRecord::DeleteDocument {
                bucket: r.bucket.clone(),
                doc_id: r.doc_id.clone(),
            });
            raft.submit_mutation(payload)
                .await
                .map_err(raft_submit_error)?;
            local_count
        } else {
            self.state
                .index
                .delete_document(&r.bucket, &r.doc_id)
                .map_err(|e| match e {
                    nebula_index::IndexError::DocNotFound { .. } => {
                        Status::not_found(e.to_string())
                    }
                    other => Status::internal(other.to_string()),
                })?
        };

        Ok(Response::new(pb::DeleteDocumentResponse {
            bucket: r.bucket,
            doc_id: r.doc_id,
            chunks_removed: removed as u32,
        }))
    }
}

// ---- Search ----

#[derive(Clone)]
pub struct SearchSvc {
    state: GrpcState,
}

impl SearchSvc {
    pub fn new(state: GrpcState) -> Self {
        Self { state }
    }
}

#[async_trait]
impl pb::search_service_server::SearchService for SearchSvc {
    async fn semantic_search(
        &self,
        req: Request<pb::SemanticSearchRequest>,
    ) -> Result<Response<pb::SearchResponse>, Status> {
        let r = req.into_inner();
        if r.query.trim().is_empty() {
            return Err(Status::invalid_argument("query required"));
        }
        let k = validate_top_k(r.top_k)?;
        let bucket = optional(&r.bucket).map(String::from);
        let ef = optional_ef(r.ef);
        let started = std::time::Instant::now();
        // search_text's HNSW lookup is sync — use _blocking so it
        // doesn't pin the tokio worker. Same wedge fix pattern as
        // the search_vector_blocking migration in PR #51.
        let hits = std::sync::Arc::clone(&self.state.index)
            .search_text_blocking(r.query, bucket, k, ef)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(pb::SearchResponse {
            hits: hits.into_iter().map(hit_to_proto).collect(),
            took_ms: started.elapsed().as_millis() as u64,
        }))
    }

    async fn vector_search(
        &self,
        req: Request<pb::VectorSearchRequest>,
    ) -> Result<Response<pb::SearchResponse>, Status> {
        let r = req.into_inner();
        if r.vector.len() != self.state.index.dim() {
            return Err(Status::invalid_argument(format!(
                "vector dim {} != index dim {}",
                r.vector.len(),
                self.state.index.dim()
            )));
        }
        let k = validate_top_k(r.top_k)?;
        // Take owned `Option<String>` up front so we can hand it to
        // the blocking pool's `'static` task below.
        let bucket = optional(&r.bucket).map(String::from);
        let ef = optional_ef(r.ef);
        let started = std::time::Instant::now();
        // Move the synchronous HNSW traversal to the blocking pool.
        // Calling the sync `search_vector` directly from an async
        // handler pins a tokio worker for the duration; a burst of
        // concurrent gRPC vector searches saturates the runtime
        // (same wedge mechanism router.rs:628 documents for REST).
        let hits = self
            .state
            .index
            .clone()
            .search_vector_blocking(r.vector, bucket, k, ef)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(pb::SearchResponse {
            hits: hits.into_iter().map(hit_to_proto).collect(),
            took_ms: started.elapsed().as_millis() as u64,
        }))
    }
}

// ---- AI / RAG ----

#[derive(Clone)]
pub struct AiSvc {
    state: GrpcState,
}

impl AiSvc {
    pub fn new(state: GrpcState) -> Self {
        Self { state }
    }
}

#[async_trait]
impl pb::ai_service_server::AiService for AiSvc {
    type RagStream = ReceiverStream<Result<pb::RagChunk, Status>>;

    async fn rag(
        &self,
        req: Request<pb::RagRequest>,
    ) -> Result<Response<Self::RagStream>, Status> {
        let r = req.into_inner();
        if r.query.trim().is_empty() {
            return Err(Status::invalid_argument("query required"));
        }
        let k = validate_top_k(r.top_k)?;
        let bucket = optional(&r.bucket).map(|s| s.to_string());

        // Retrieve via the _blocking variant so retrieval errors
        // surface as a proper gRPC Status before we hand the client
        // a stream — AND so the synchronous HNSW lookup doesn't pin
        // the tokio worker. The RAG handler is the wedge trigger
        // observed from the showcase chat after PR #51 / #52.
        let hits = std::sync::Arc::clone(&self.state.index)
            .search_text_blocking(r.query.clone(), bucket, k, None)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let snippets: Vec<&str> = hits.iter().map(|h| h.text.as_str()).collect();
        let prompt = build_rag_prompt(&r.query, &snippets);

        // A provider that fails straight away (bad key, dead Ollama) is a
        // pre-stream error. A slow one doesn't hold back the context.
        let mut llm_stream = nebula_llm::generate_deferred(self.state.llm.clone(), prompt)
            .await
            .map_err(|e| Status::internal(format!("llm: {e}")))?;

        // Buffer size 64 picked to hold a handful of context events +
        // a typical per-stream token burst without blocking the LLM
        // task. A backed-up client will see back-pressure via Tonic's
        // flow control either way.
        let (tx, rx) = mpsc::channel::<Result<pb::RagChunk, Status>>(64);

        // Emit every context hit up front. If the client drops before
        // draining, the send fails and we bail — nothing leaks.
        for h in hits {
            let chunk = pb::RagChunk {
                kind: Some(pb::rag_chunk::Kind::Context(hit_to_proto(h))),
            };
            if tx.send(Ok(chunk)).await.is_err() {
                return Ok(Response::new(ReceiverStream::new(rx)));
            }
        }

        // Forward LLM tokens in a background task so this handler can
        // return immediately; the client starts streaming without
        // waiting for the first token.
        tokio::spawn(async move {
            while let Some(item) = llm_stream.next().await {
                let maybe_chunk = match item {
                    Ok(LlmChunk::Delta(t)) => Some(pb::RagChunk {
                        kind: Some(pb::rag_chunk::Kind::AnswerDelta(t)),
                    }),
                    Ok(LlmChunk::Done) => Some(pb::RagChunk {
                        kind: Some(pb::rag_chunk::Kind::Done(pb::Done {})),
                    }),
                    Ok(_) => None,
                    Err(e) => Some(pb::RagChunk {
                        kind: Some(pb::rag_chunk::Kind::Error(e.to_string())),
                    }),
                };
                let Some(chunk) = maybe_chunk else {
                    continue;
                };
                if tx.send(Ok(chunk)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// `Err(reason)` when `start` points before this WAL's oldest retained
/// segment or past its newest position.
pub fn cursor_servable(wal: &nebula_wal::Wal, start: nebula_wal::WalCursor) -> Result<(), String> {
    let oldest = wal
        .segments_since(0)
        .map_err(|e| format!("wal list: {e}"))?
        .first()
        .map(|(seq, _)| *seq);
    let newest = wal.newest_cursor();
    if let Some(oldest) = oldest {
        if start.segment_seq < oldest {
            return Err(format!(
                "cursor segment {} was compacted (oldest retained {oldest}); re-bootstrap required",
                start.segment_seq
            ));
        }
    }
    if (start.segment_seq, start.byte_offset) > (newest.segment_seq, newest.byte_offset) {
        return Err(format!(
            "cursor {}:{} is ahead of this WAL ({}:{}); source WAL was reset — re-bootstrap required",
            start.segment_seq, start.byte_offset, newest.segment_seq, newest.byte_offset
        ));
    }
    Ok(())
}

pub mod cross_region;
pub mod follower;

// ---- Replication (follower-mode WAL tail) ----

/// gRPC service that streams the leader's WAL to follower replicas.
///
/// Internally this is a thin wrapper over [`nebula_wal::Wal::subscribe`]:
/// every entry the subscriber yields is serialized and forwarded
/// over the stream. The subscriber survives catch-up + live tail
/// transparently, so the follower just drains one ordered stream.
///
/// # Failure modes
///
/// - Subscriber `Lagged` → close the stream with
///   `FAILED_PRECONDITION`. The follower must reconnect with a
///   cursor that's still in the retained WAL, or bootstrap from a
///   fresh snapshot if it's fallen too far behind.
/// - Client disconnect → mpsc send fails, the forwarder task exits,
///   the subscriber drops, its ack slot is released (freeing up
///   any compaction the leader was holding back on behalf of the
///   dead follower).
#[derive(Clone)]
pub struct ReplicationSvc {
    /// The leader's WAL handle. `None` means the leader is running
    /// in-memory (no durability, nothing to replicate from) — every
    /// TailWal call returns `FAILED_PRECONDITION` in that case.
    wal: Option<std::sync::Arc<nebula_wal::Wal>>,
}

impl ReplicationSvc {
    pub fn new(wal: Option<std::sync::Arc<nebula_wal::Wal>>) -> Self {
        Self { wal }
    }
}

#[async_trait]
impl pb::replication_service_server::ReplicationService for ReplicationSvc {
    type TailWalStream = ReceiverStream<Result<pb::WalTailEntry, Status>>;

    async fn tail_wal(
        &self,
        req: Request<pb::TailWalRequest>,
    ) -> Result<Response<Self::TailWalStream>, Status> {
        let wal = self.wal.clone().ok_or_else(|| {
            Status::failed_precondition(
                "leader has no WAL (running in-memory); enable NEBULA_DATA_DIR to serve followers",
            )
        })?;

        // Translate the proto cursor into the WAL's native one.
        // Missing proto message => BEGIN; this matches the "give me
        // everything" case from a fresh follower.
        let start = match req.into_inner().start {
            Some(c) => nebula_wal::WalCursor {
                segment_seq: c.segment_seq,
                byte_offset: c.byte_offset,
            },
            None => nebula_wal::WalCursor::BEGIN,
        };

        let mut sub = wal
            .subscribe(start)
            .map_err(|e| Status::internal(format!("wal subscribe: {e}")))?;

        // Same buffer size as the RAG stream — handful of entries to
        // smooth over client-side hiccups, small enough that a
        // stalled client creates immediate backpressure.
        let (tx, rx) = mpsc::channel::<Result<pb::WalTailEntry, Status>>(64);

        tokio::spawn(async move {
            while let Some(item) = sub.next().await {
                let send_result = match item {
                    Ok(entry) => {
                        let body = match bincode::serialize(&entry.record) {
                            Ok(b) => b,
                            Err(e) => {
                                // Encoding our own record should never
                                // fail; surface it loudly if it does.
                                let _ = tx
                                    .send(Err(Status::internal(format!(
                                        "bincode encode: {e}"
                                    ))))
                                    .await;
                                break;
                            }
                        };
                        tx.send(Ok(pb::WalTailEntry {
                            cursor: Some(pb::WalCursor {
                                segment_seq: entry.cursor.segment_seq,
                                byte_offset: entry.cursor.byte_offset,
                            }),
                            next_cursor: Some(pb::WalCursor {
                                segment_seq: entry.next_cursor.segment_seq,
                                byte_offset: entry.next_cursor.byte_offset,
                            }),
                            record_bincode: body,
                        }))
                        .await
                    }
                    Err(e) => {
                        // Lagged / format error. Close the stream
                        // with FAILED_PRECONDITION so the follower
                        // knows to resubscribe (or bootstrap).
                        tx.send(Err(Status::failed_precondition(e.to_string()))).await
                    }
                };
                if send_result.is_err() {
                    // Client dropped. Fall out; subscriber drop
                    // releases the ack slot.
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

// ---- CrossRegionReplicationService ----

/// Server impl for cross-region WAL fan-out.
///
/// Shape mirrors `ReplicationSvc`: subscribes to the local WAL and
/// forwards entries until the client drops. The differences are:
///
/// - **Bucket filter**: the caller sends the buckets it already owns,
///   and we skip those records on the wire. No point shipping a record
///   that the caller would just reject locally.
/// - **Home-epoch tagging**: each entry carries the home_epoch of the
///   bucket at send time (read from the seed doc). Receivers that see
///   an epoch lower than their locally-known one reject the record —
///   this is the safety net against a deposed region's writes leaking
///   back in after it comes online post-failover.
///
/// We deliberately do not require the caller to authenticate — in-cluster
/// gRPC is expected behind an identity-aware mesh. The public surface
/// is gRPC-typed error codes for transport issues; application-level
/// "don't trust this record" decisions live at the receiving node.
#[derive(Clone)]
pub struct CrossRegionReplicationSvc {
    wal: Option<std::sync::Arc<nebula_wal::Wal>>,
    index: std::sync::Arc<TextIndex>,
    /// This region's canonical name, stamped onto each outgoing entry.
    /// `None` disables the service outright — single-region nodes
    /// have nothing to fan out.
    source_region: Option<String>,
}

impl CrossRegionReplicationSvc {
    pub fn new(
        wal: Option<std::sync::Arc<nebula_wal::Wal>>,
        index: std::sync::Arc<TextIndex>,
        source_region: Option<String>,
    ) -> Self {
        Self {
            wal,
            index,
            source_region,
        }
    }

    /// Look up the `home_epoch` for a bucket from its seed doc.
    /// Returns 0 when absent, which is strictly less than any valid
    /// epoch — a receiver with a configured home will then reject the
    /// record, which is the right thing for "the source doesn't know
    /// this bucket has a home."
    fn home_epoch_for(&self, bucket: &str) -> u64 {
        self.index
            .get(bucket, crate::__seed_doc_id())
            .and_then(|d| {
                d.metadata
                    .as_object()
                    .and_then(|m| m.get("home_epoch"))
                    .and_then(|v| v.as_u64())
            })
            .unwrap_or(0)
    }
}

#[async_trait]
impl pb::cross_region_replication_service_server::CrossRegionReplicationService
    for CrossRegionReplicationSvc
{
    type TailCrossRegionStream = ReceiverStream<Result<pb::CrossRegionEntry, Status>>;

    async fn tail_cross_region(
        &self,
        req: Request<pb::TailCrossRegionRequest>,
    ) -> Result<Response<Self::TailCrossRegionStream>, Status> {
        let wal = self.wal.clone().ok_or_else(|| {
            Status::failed_precondition(
                "leader has no WAL (running in-memory); cross-region requires NEBULA_DATA_DIR",
            )
        })?;
        let source_region = self.source_region.clone().ok_or_else(|| {
            Status::failed_precondition("NEBULA_REGION is not set; cross-region disabled")
        })?;

        let r = req.into_inner();
        let start = match r.start {
            Some(c) => nebula_wal::WalCursor {
                segment_seq: c.segment_seq,
                byte_offset: c.byte_offset,
            },
            None => nebula_wal::WalCursor::BEGIN,
        };
        let owned_by_caller: std::collections::HashSet<String> =
            r.buckets_owned_by_caller.into_iter().collect();

        // A resuming caller's cursor must still be servable. Without this
        // check `subscribe` silently starts at the oldest retained segment
        // (cursor compacted away) or delivers nothing until the WAL grows
        // back past it (WAL reset) — both are silent data loss on the
        // caller. BEGIN is always allowed: it means "whatever you have".
        if start != nebula_wal::WalCursor::BEGIN {
            if let Err(msg) = cursor_servable(&wal, start) {
                return Err(Status::out_of_range(msg));
            }
        }

        let mut sub = wal
            .subscribe(start)
            .map_err(|e| Status::internal(format!("wal subscribe: {e}")))?;

        let (tx, rx) = mpsc::channel::<Result<pb::CrossRegionEntry, Status>>(64);
        let this = self.clone();
        tokio::spawn(async move {
            while let Some(item) = sub.next().await {
                let send_result = match item {
                    Ok(entry) => {
                        let bucket = entry.record.bucket().to_string();
                        // Skip buckets the caller is already authoritative
                        // for — they wrote it, we must not echo back.
                        if owned_by_caller.contains(&bucket) {
                            continue;
                        }
                        let home_epoch = this.home_epoch_for(&bucket);
                        let body = match bincode::serialize(&entry.record) {
                            Ok(b) => b,
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!(
                                        "bincode encode: {e}"
                                    ))))
                                    .await;
                                break;
                            }
                        };
                        tx.send(Ok(pb::CrossRegionEntry {
                            cursor: Some(pb::WalCursor {
                                segment_seq: entry.cursor.segment_seq,
                                byte_offset: entry.cursor.byte_offset,
                            }),
                            next_cursor: Some(pb::WalCursor {
                                segment_seq: entry.next_cursor.segment_seq,
                                byte_offset: entry.next_cursor.byte_offset,
                            }),
                            record_bincode: body,
                            bucket,
                            source_region: source_region.clone(),
                            home_epoch,
                        }))
                        .await
                    }
                    Err(e) => tx
                        .send(Err(Status::failed_precondition(e.to_string())))
                        .await,
                };
                if send_result.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// Seed doc id — kept private to this crate to avoid adding a full
/// nebula-server dep. Must stay in sync with
/// `nebula_server::home_region::SEED_DOC_ID`.
fn __seed_doc_id() -> &'static str {
    "__nebuladb_operator_seed__"
}

// ---- helpers ----

fn validate_top_k(top_k: u32) -> Result<usize, Status> {
    if top_k == 0 {
        return Err(Status::invalid_argument("top_k must be > 0"));
    }
    Ok(top_k as usize)
}

fn optional(s: &str) -> Option<&str> {
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

fn optional_ef(ef: u32) -> Option<usize> {
    if ef == 0 {
        None
    } else {
        Some(ef as usize)
    }
}

fn parse_metadata(json: &str) -> Result<serde_json::Value, Status> {
    if json.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_str(json).map_err(|e| Status::invalid_argument(format!("metadata_json: {e}")))
}

fn hit_to_proto(h: nebula_index::Hit) -> pb::Hit {
    pb::Hit {
        bucket: h.bucket,
        id: h.id,
        text: h.text,
        score: h.score,
        metadata_json: h.metadata.to_string(),
    }
}

/// Serve all three services on a single Tonic server bound to
/// `addr`. Returns when the server stops (graceful shutdown or
/// fatal error). Callers wanting finer control should mount the
/// server wrappers themselves — they're public above.
pub async fn serve(
    state: GrpcState,
    addr: std::net::SocketAddr,
) -> Result<(), tonic::transport::Error> {
    serve_with_region(state, addr, None).await
}

/// Like `serve` but also mounts the CrossRegionReplicationService
/// stamped with this node's region name. Legacy `serve` calls into
/// this with `None`, which produces the same behavior as before
/// (cross-region service returns FAILED_PRECONDITION on any request).
pub async fn serve_with_region(
    state: GrpcState,
    addr: std::net::SocketAddr,
    source_region: Option<String>,
) -> Result<(), tonic::transport::Error> {
    router(state, source_region).serve(addr).await
}

/// Like [`serve_with_region`] but on a listener the caller has already
/// bound. Bind to port 0 and pass the listener here to serve on a free
/// port: picking a port, dropping it and binding again lets another
/// process take it in between. Connections queue from the moment of the
/// bind, so clients can connect before this is first polled.
pub async fn serve_on(
    state: GrpcState,
    listener: tokio::net::TcpListener,
    source_region: Option<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Same socket options as `Server::serve`: nodelay on, no keepalive.
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)?;
    router(state, source_region)
        .serve_with_incoming(incoming)
        .await?;
    Ok(())
}

fn router(state: GrpcState, source_region: Option<String>) -> tonic::transport::server::Router {
    // Attach the region to GrpcState so DocumentService's home-region
    // guard has something to compare against.
    let state = state.with_region(source_region.clone());
    let wal = state.wal();
    let xr_index = state.index.clone();
    tonic::transport::Server::builder()
        .add_service(pb::document_service_server::DocumentServiceServer::new(
            DocumentSvc::new(state.clone()),
        ))
        .add_service(pb::search_service_server::SearchServiceServer::new(
            SearchSvc::new(state.clone()),
        ))
        .add_service(pb::ai_service_server::AiServiceServer::new(AiSvc::new(state)))
        // ReplicationService is always mounted. In-memory leaders
        // respond with FAILED_PRECONDITION, which is the right
        // signal for a follower ("this node can't serve me").
        .add_service(pb::replication_service_server::ReplicationServiceServer::new(
            ReplicationSvc::new(wal.clone()),
        ))
        // CrossRegionReplicationService is always mounted too; when
        // this node isn't multi-region it refuses politely.
        .add_service(
            pb::cross_region_replication_service_server::CrossRegionReplicationServiceServer::new(
                CrossRegionReplicationSvc::new(wal, xr_index, source_region),
            ),
        )
}

#[cfg(test)]
mod raft_error_tests {
    use super::*;

    #[test]
    fn raft_submit_not_leader_maps_to_failed_precondition_with_leader() {
        let err = nebula_raft::SubmitError::NotLeader {
            leader_id: Some(7),
            leader_addr: Some("10.0.0.7:50052".into()),
        };
        let status = raft_submit_error(err);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let msg = status.message();
        assert!(msg.starts_with(NOT_LEADER), "expected NOT_LEADER prefix, got: {msg}");
        assert!(msg.contains("leader_addr=10.0.0.7:50052"));
        assert!(msg.contains("leader_id=7"));
    }

    #[test]
    fn raft_submit_not_leader_with_unknown_leader_still_includes_keyword() {
        let err = nebula_raft::SubmitError::NotLeader {
            leader_id: None,
            leader_addr: None,
        };
        let status = raft_submit_error(err);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let msg = status.message();
        assert!(msg.contains(NOT_LEADER));
        assert!(msg.contains("leader_addr=unknown"));
        assert!(msg.contains("leader_id=unknown"));
    }

    #[test]
    fn raft_submit_other_maps_to_internal() {
        let err = nebula_raft::SubmitError::Other("storage shrugged".into());
        let status = raft_submit_error(err);
        assert_eq!(status.code(), tonic::Code::Internal);
    }
}
