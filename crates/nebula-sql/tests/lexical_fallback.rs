//! `semantic_match` when the query embedding is unavailable: answered
//! lexical-only (BM25) with a `degraded` marker, never cached, and
//! EXPLAIN says the vector stage was skipped (design 0015).

use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;

use nebula_embed::{EmbedError, Embedder, MockEmbedder};
use nebula_index::{Degraded, TextIndex};
use nebula_sql::cache::{SemanticCache, SemanticCacheConfig};
use nebula_sql::SqlEngine;
use nebula_vector::{HnswConfig, Metric};

/// 0 = healthy, otherwise fails with a provider error of that status.
struct Switchable {
    inner: MockEmbedder,
    fail_with: AtomicU16,
}

#[async_trait::async_trait]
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
            status => Err(EmbedError::Provider {
                status,
                body: "down".into(),
            }),
        }
    }
}

async fn setup() -> (
    SqlEngine,
    Arc<TextIndex>,
    Arc<Switchable>,
    Arc<SemanticCache>,
) {
    let emb = Arc::new(Switchable {
        inner: MockEmbedder::new(32),
        fail_with: AtomicU16::new(0),
    });
    let index = Arc::new(
        TextIndex::new(
            emb.clone() as Arc<dyn Embedder>,
            Metric::Cosine,
            HnswConfig::default(),
        )
        .unwrap(),
    );
    for (id, text, region) in [
        ("1", "zero trust networking", "eu"),
        ("2", "zero trust for branch offices", "us"),
        ("3", "dns failover strategies", "eu"),
    ] {
        index
            .upsert_text("docs", id, text, serde_json::json!({ "region": region }))
            .await
            .unwrap();
    }
    let cache = SemanticCache::new(SemanticCacheConfig::default());
    let eng = SqlEngine::new(Arc::clone(&index)).with_cache(Arc::clone(&cache));
    (eng, index, emb, cache)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn semantic_match_falls_back_to_bm25_with_filters_applied() {
    let (eng, _, emb, cache) = setup().await;
    emb.fail_with.store(503, Ordering::SeqCst);
    let sql =
        "SELECT id FROM docs WHERE semantic_match(content, 'zero trust') AND region = 'eu' LIMIT 5";
    let out = eng.run(sql).await.unwrap();
    assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
    let ids: Vec<_> = out.rows.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["1"],
        "BM25 match, WHERE region = 'eu' still applied"
    );
    let json = serde_json::to_value(&out).unwrap();
    assert_eq!(json["degraded"], "lexical_only");

    // Degraded results are not cached: once the embedder is back the
    // same SQL runs a real vector search.
    assert!(cache.is_empty(), "degraded result must not be cached");
    emb.fail_with.store(0, Ordering::SeqCst);
    let out = eng.run(sql).await.unwrap();
    assert_eq!(out.degraded, None);
    assert_eq!(cache.len(), 1, "a full result is cached as before");
    assert!(serde_json::to_value(&out)
        .unwrap()
        .get("degraded")
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_analyze_says_the_vector_stage_was_skipped() {
    let (eng, _, emb, _) = setup().await;
    emb.fail_with.store(502, Ordering::SeqCst);
    let (out, ex) = eng
        .execute(
            "EXPLAIN ANALYZE SELECT id FROM docs WHERE semantic_match(content, 'zero trust') LIMIT 5",
            false,
        )
        .await
        .unwrap();
    assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
    let text = ex.unwrap().text.join("\n");
    assert!(text.contains("vector stage skipped"), "{text}");
    assert!(text.contains("lexical_only"), "{text}");

    // `explain: true` on a normal query carries the marker too.
    let (out, ex) = eng
        .execute(
            "SELECT id FROM docs WHERE semantic_match(content, 'zero trust') LIMIT 5",
            true,
        )
        .await
        .unwrap();
    assert_eq!(out.degraded, Some(Degraded::LexicalOnly));
    assert!(ex.unwrap().summary.contains("lexical_only"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flag_off_or_request_error_fails_as_before() {
    let (eng, index, emb, _) = setup().await;
    let sql = "SELECT id FROM docs WHERE semantic_match(content, 'zero trust') LIMIT 5";

    emb.fail_with.store(400, Ordering::SeqCst);
    assert!(eng.run(sql).await.is_err(), "a 4xx is not 'unavailable'");

    index.set_lexical_fallback(false);
    emb.fail_with.store(503, Ordering::SeqCst);
    assert!(eng.run(sql).await.is_err(), "fallback disabled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_vector_queries_are_unaffected() {
    let (eng, _, emb, _) = setup().await;
    emb.fail_with.store(503, Ordering::SeqCst);
    let v = vec!["0.1"; 32].join(", ");
    let out = eng
        .run(&format!(
            "SELECT id FROM docs WHERE vector_distance(embedding, '[{v}]') LIMIT 2"
        ))
        .await
        .unwrap();
    assert_eq!(out.degraded, None);
    assert_eq!(out.rows.len(), 2);
}
