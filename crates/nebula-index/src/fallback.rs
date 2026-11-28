//! Lexical-only fallback when the *query* embedding is unavailable
//! (design 0015, Phase 1 item 4).
//!
//! Every text search embeds the query first. When every embedding
//! endpoint is down that call fails, and before this module the whole
//! search failed with it — even though the BM25 index sitting next to
//! the vectors could still answer. The `*_or_lexical` methods here run
//! the same search, but when the query embed fails with an
//! *unavailable* error ([`EmbedError::is_unavailable`]: network, 5xx,
//! 429, garbled body) they answer from BM25 over the same bucket, `k`
//! and metadata filter, and say so with [`Degraded::LexicalOnly`].
//!
//! Scope, on purpose:
//!
//! - Query time only. Ingest never falls back: a document stored
//!   without a real vector would be invisible to vector search forever.
//! - Unavailable errors only. A 4xx or a dimension mismatch is a real
//!   error that a lexical answer would hide.
//! - Switchable: [`TextIndex::set_lexical_fallback`]`(false)` restores
//!   the old behaviour exactly (the server reads
//!   `NEBULA_SEARCH_LEXICAL_FALLBACK`).
//!
//! Score sense is kept, so callers that sort or merge need no change:
//! a fallback for a vector-only search reports `1 / (1 + bm25)` (a
//! pseudo-distance, lower = better, same order as BM25); a fallback for
//! a hybrid search reports `bm25_weight × min-max(bm25)` — exactly what
//! the fusion would give with an empty vector stage.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nebula_embed::EmbedError;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::explain::SearchTrace;
use crate::{min_max_normalize, Hit, IndexError, MetaFilter, Result, TextIndex};

/// Minimum gap between two fallback warnings in the log. A dead
/// embedder under load would otherwise log once per query.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// Why a response is less than a full search. Serialized as the value
/// of the `degraded` field (and the `x-nebula-degraded` header).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Degraded {
    /// The query could not be embedded; results are BM25-only.
    LexicalOnly,
}

impl Degraded {
    /// HTTP response header that carries the marker.
    pub const HEADER: &'static str = "x-nebula-degraded";

    pub fn as_str(self) -> &'static str {
        match self {
            Degraded::LexicalOnly => "lexical_only",
        }
    }
}

impl std::fmt::Display for Degraded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Hits plus whether they came from a degraded path.
#[derive(Debug, Clone)]
pub struct SearchOutcome {
    pub hits: Vec<Hit>,
    pub degraded: Option<Degraded>,
}

impl SearchOutcome {
    fn full(hits: Vec<Hit>) -> Self {
        Self {
            hits,
            degraded: None,
        }
    }

    fn lexical(hits: Vec<Hit>) -> Self {
        Self {
            hits,
            degraded: Some(Degraded::LexicalOnly),
        }
    }
}

/// Per-index fallback switch and bookkeeping.
pub(crate) struct LexicalFallback {
    enabled: AtomicBool,
    total: AtomicU64,
    last_warn: Mutex<Option<Instant>>,
    suppressed: AtomicU64,
}

impl Default for LexicalFallback {
    fn default() -> Self {
        Self {
            enabled: AtomicBool::new(true),
            total: AtomicU64::new(0),
            last_warn: Mutex::new(None),
            suppressed: AtomicU64::new(0),
        }
    }
}

impl LexicalFallback {
    fn record(&self, err: &EmbedError) {
        self.total.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut last = self.last_warn.lock();
        if last.is_some_and(|t| now.duration_since(t) < WARN_EVERY) {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
            return;
        }
        *last = Some(now);
        drop(last);
        let suppressed = self.suppressed.swap(0, Ordering::Relaxed);
        tracing::warn!(
            error = %err,
            suppressed_since_last_warning = suppressed,
            "query embedding unavailable; serving lexical-only (BM25) results"
        );
    }
}

/// Result of embedding a query under the fallback policy.
pub(crate) enum QueryVector {
    Ready(Vec<f32>),
    /// Embedding is unavailable and the fallback is on: serve BM25.
    Unavailable(EmbedError),
}

/// `1 / (1 + bm25)`: lower-is-better like a vector distance, and in the
/// same order as the BM25 ranking.
pub(crate) fn bm25_as_distance(mut hits: Vec<Hit>) -> Vec<Hit> {
    for h in &mut hits {
        h.score = 1.0 / (1.0 + h.score.max(0.0));
    }
    hits
}

/// What hybrid fusion yields when the vector stage is empty.
pub(crate) fn bm25_as_fused(mut hits: Vec<Hit>, bm25_weight: f32) -> Vec<Hit> {
    let norm = min_max_normalize(hits.iter().map(|h| h.score));
    for (h, n) in hits.iter_mut().zip(norm) {
        h.score = bm25_weight * n;
    }
    hits
}

fn join_err(e: tokio::task::JoinError) -> IndexError {
    IndexError::Invalid(format!("blocking search task failed: {e}"))
}

impl TextIndex {
    /// Turn the lexical fallback on (default) or off. Off restores the
    /// pre-0015 behaviour: an embed failure fails the search.
    pub fn set_lexical_fallback(&self, on: bool) {
        self.lexical_fallback.enabled.store(on, Ordering::Relaxed);
    }

    pub fn lexical_fallback_enabled(&self) -> bool {
        self.lexical_fallback.enabled.load(Ordering::Relaxed)
    }

    /// Searches served lexical-only since start.
    pub fn lexical_fallbacks_total(&self) -> u64 {
        self.lexical_fallback.total.load(Ordering::Relaxed)
    }

    /// Embed a query, converting an *unavailable* failure into
    /// [`QueryVector::Unavailable`] when the fallback is on. Any other
    /// failure (or any failure with the fallback off) is an error.
    pub(crate) async fn embed_query(&self, query: &str) -> Result<QueryVector> {
        match self.embedder.embed_one(query).await {
            Ok(v) => Ok(QueryVector::Ready(v)),
            Err(e) if e.is_unavailable() && self.lexical_fallback_enabled() => {
                self.lexical_fallback.record(&e);
                Ok(QueryVector::Unavailable(e))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// [`Self::search_text_blocking`], answering from BM25 (same bucket
    /// and `k`) when the query embedding is unavailable.
    pub async fn search_text_blocking_or_lexical(
        self: Arc<Self>,
        query: String,
        bucket: Option<String>,
        k: usize,
        ef: Option<usize>,
    ) -> Result<SearchOutcome> {
        self.text_vector_or_lexical(query, bucket, k, ef, None)
            .await
    }

    /// [`Self::search_text_where_blocking`], answering from BM25 (same
    /// bucket, `k` and metadata filter) when the query embedding is
    /// unavailable.
    pub async fn search_text_where_blocking_or_lexical(
        self: Arc<Self>,
        query: String,
        bucket: Option<String>,
        k: usize,
        ef: Option<usize>,
        filter: MetaFilter,
    ) -> Result<SearchOutcome> {
        self.text_vector_or_lexical(query, bucket, k, ef, Some(filter))
            .await
    }

    async fn text_vector_or_lexical(
        self: Arc<Self>,
        query: String,
        bucket: Option<String>,
        k: usize,
        ef: Option<usize>,
        filter: Option<MetaFilter>,
    ) -> Result<SearchOutcome> {
        let qv = self.embed_query(&query).await?;
        tokio::task::spawn_blocking(move || match qv {
            QueryVector::Ready(qv) => Ok(SearchOutcome::full(
                self.run_vector(&qv, bucket.as_deref(), k, ef, filter.as_ref())?
                    .hits,
            )),
            QueryVector::Unavailable(_) => Ok(SearchOutcome::lexical(bm25_as_distance(
                self.run_bm25(&query, bucket.as_deref(), k, filter.as_ref())
                    .hits,
            ))),
        })
        .await
        .map_err(join_err)?
    }

    /// [`Self::search_text_hybrid_blocking`], answering from the BM25
    /// half alone when the query embedding is unavailable.
    pub async fn search_text_hybrid_blocking_or_lexical(
        self: Arc<Self>,
        query: String,
        bucket: Option<String>,
        k: usize,
        ef: Option<usize>,
        weights: (f32, f32),
    ) -> Result<SearchOutcome> {
        let qv = self.embed_query(&query).await?;
        tokio::task::spawn_blocking(move || match qv {
            QueryVector::Ready(qv) => Ok(SearchOutcome::full(self.search_vector_hybrid(
                &qv,
                &query,
                bucket.as_deref(),
                k,
                ef,
                weights,
            )?)),
            QueryVector::Unavailable(_) => Ok(SearchOutcome::lexical(bm25_as_fused(
                self.run_bm25(&query, bucket.as_deref(), k, None).hits,
                weights.1,
            ))),
        })
        .await
        .map_err(join_err)?
    }

    /// [`Self::search_text_explained_where`] with the lexical fallback.
    /// A degraded trace keeps an `embed` stage that says the vector
    /// stage was skipped and why, followed by the BM25 stages.
    #[allow(clippy::too_many_arguments)]
    pub async fn search_text_explained_or_lexical(
        self: Arc<Self>,
        query: String,
        bucket: Option<String>,
        k: usize,
        ef: Option<usize>,
        hybrid: Option<(f32, f32)>,
        filter: Option<MetaFilter>,
    ) -> Result<(SearchOutcome, SearchTrace)> {
        let started = Instant::now();
        match self.embed_query(&query).await? {
            QueryVector::Ready(qv) => {
                let (hits, trace) = self
                    .explain_text_with_vector(
                        qv,
                        started.elapsed(),
                        query,
                        bucket,
                        k,
                        ef,
                        hybrid,
                        filter,
                    )
                    .await?;
                Ok((SearchOutcome::full(hits), trace))
            }
            QueryVector::Unavailable(err) => {
                let took = started.elapsed();
                let (hits, trace) = tokio::task::spawn_blocking(move || {
                    self.explain_lexical_fallback(
                        &err,
                        took,
                        &query,
                        bucket.as_deref(),
                        k,
                        hybrid,
                        filter,
                    )
                })
                .await
                .map_err(join_err)?;
                Ok((SearchOutcome::lexical(hits), trace))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use nebula_embed::{Embedder, MockEmbedder};
    use nebula_vector::{HnswConfig, Metric};
    use std::sync::atomic::AtomicU16;

    /// Mock embedder that can be switched to fail (0 = healthy, 1 =
    /// dimension mismatch, otherwise a provider error with that status).
    /// 503 is "all endpoints down" as the failover embedder reports it.
    struct Switchable {
        inner: MockEmbedder,
        fail_with: AtomicU16,
    }

    #[async_trait]
    impl Embedder for Switchable {
        fn dim(&self) -> usize {
            self.inner.dim()
        }
        fn model(&self) -> &str {
            "switchable"
        }
        async fn embed(&self, inputs: &[String]) -> nebula_embed::Result<Vec<Vec<f32>>> {
            match self.fail_with.load(Ordering::SeqCst) {
                0 => self.inner.embed(inputs).await,
                1 => Err(EmbedError::DimensionMismatch {
                    expected: 64,
                    actual: 32,
                }),
                status => Err(EmbedError::Provider {
                    status,
                    body: "down".into(),
                }),
            }
        }
    }

    async fn index() -> (Arc<TextIndex>, Arc<Switchable>) {
        let emb = Arc::new(Switchable {
            inner: MockEmbedder::new(64),
            fail_with: AtomicU16::new(0),
        });
        let idx = Arc::new(
            TextIndex::new(
                emb.clone() as Arc<dyn Embedder>,
                Metric::Cosine,
                HnswConfig::default(),
            )
            .unwrap(),
        );
        let rows = [
            ("a", "leads", "florist in Kent selling flowers", "kent"),
            ("b", "leads", "florist in London", "london"),
            ("c", "leads", "builder in Essex", "essex"),
            ("d", "other", "florist wholesale Kent", "kent"),
        ];
        for (id, bucket, text, county) in rows {
            idx.upsert_text(bucket, id, text, serde_json::json!({ "county": county }))
                .await
                .unwrap();
        }
        (idx, emb)
    }

    fn ids(hits: &[Hit]) -> Vec<&str> {
        hits.iter().map(|h| h.id.as_str()).collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn healthy_embedder_is_not_degraded() {
        let (idx, _) = index().await;
        let out = Arc::clone(&idx)
            .search_text_blocking_or_lexical("florist".into(), Some("leads".into()), 3, None)
            .await
            .unwrap();
        assert_eq!(out.degraded, None);
        assert_eq!(out.hits.len(), 3);
        assert_eq!(idx.lexical_fallbacks_total(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn text_search_falls_back_to_bm25_when_embedding_is_down() {
        let (idx, emb) = index().await;
        emb.fail_with.store(503, Ordering::SeqCst);
        let out = Arc::clone(&idx)
            .search_text_blocking_or_lexical("florist".into(), Some("leads".into()), 5, None)
            .await
            .unwrap();
        assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
        let mut got = ids(&out.hits);
        got.sort();
        // Only lexical matches, only from the requested bucket.
        assert_eq!(got, vec!["a", "b"]);
        // Pseudo-distance: lower is better and ascending.
        assert!(out.hits.windows(2).all(|w| w[0].score <= w[1].score));
        assert!(out.hits.iter().all(|h| h.score > 0.0 && h.score < 1.0));
        assert_eq!(idx.lexical_fallbacks_total(), 1);

        // 429 counts as unavailable too; hybrid keeps its BM25 half.
        emb.fail_with.store(429, Ordering::SeqCst);
        let out = Arc::clone(&idx)
            .search_text_hybrid_blocking_or_lexical(
                "florist Kent".into(),
                None,
                2,
                None,
                (0.5, 0.5),
            )
            .await
            .unwrap();
        assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
        assert_eq!(out.hits.len(), 2);
        // Best hit gets the full bm25 weight.
        assert!((out.hits[0].score - 0.5).abs() < 1e-6);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fallback_keeps_the_metadata_filter() {
        let (idx, emb) = index().await;
        emb.fail_with.store(503, Ordering::SeqCst);
        let filter: MetaFilter = Arc::new(|m: &serde_json::Value| m["county"] == "kent");
        let out = idx
            .search_text_where_blocking_or_lexical(
                "florist".into(),
                Some("leads".into()),
                5,
                None,
                filter,
            )
            .await
            .unwrap();
        assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
        assert_eq!(ids(&out.hits), vec!["a"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flag_off_errors_exactly_as_before() {
        let (idx, emb) = index().await;
        idx.set_lexical_fallback(false);
        emb.fail_with.store(503, Ordering::SeqCst);
        let err = Arc::clone(&idx)
            .search_text_blocking_or_lexical("florist".into(), None, 3, None)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            IndexError::Embed(EmbedError::Provider { status: 503, .. })
        ));
        assert!(Arc::clone(&idx)
            .search_text_hybrid_blocking_or_lexical("florist".into(), None, 3, None, (0.5, 0.5))
            .await
            .is_err());
        assert_eq!(idx.lexical_fallbacks_total(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_retryable_errors_still_error() {
        let (idx, emb) = index().await;
        for code in [400, 1] {
            emb.fail_with.store(code, Ordering::SeqCst);
            let err = Arc::clone(&idx)
                .search_text_blocking_or_lexical("florist".into(), None, 3, None)
                .await
                .unwrap_err();
            assert!(matches!(err, IndexError::Embed(_)), "{err}");
        }
        assert_eq!(idx.lexical_fallbacks_total(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ingest_never_falls_back() {
        let (idx, emb) = index().await;
        emb.fail_with.store(503, Ordering::SeqCst);
        let before = idx.len();
        let err = idx
            .upsert_text("leads", "z", "florist in Surrey", serde_json::json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, IndexError::Embed(_)));
        assert_eq!(idx.len(), before, "nothing stored without a real vector");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn explain_says_the_vector_stage_was_skipped() {
        let (idx, emb) = index().await;
        emb.fail_with.store(503, Ordering::SeqCst);
        let (out, trace) = Arc::clone(&idx)
            .search_text_explained_or_lexical(
                "florist".into(),
                Some("leads".into()),
                5,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
        assert_eq!(trace.stages[0].name, "embed");
        assert!(trace.stages[0].label.contains("vector stage skipped"));
        assert!(trace
            .stages
            .iter()
            .any(|s| s.name == "bucket_scan" || s.name == "bm25"));
        assert!(trace
            .notes
            .iter()
            .any(|n| n.message.contains("lexical_only")));
        assert_eq!(trace.hits.len(), out.hits.len());

        // Same hits as the non-explained fallback.
        let plain = Arc::clone(&idx)
            .search_text_blocking_or_lexical("florist".into(), Some("leads".into()), 5, None)
            .await
            .unwrap();
        let key = |h: &[Hit]| {
            h.iter()
                .map(|x| (x.id.clone(), x.score))
                .collect::<Vec<_>>()
        };
        assert_eq!(key(&out.hits), key(&plain.hits));
    }
}
