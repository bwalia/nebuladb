//! Design 0015 Phase 1 item 4: when every embedding endpoint is down,
//! text searches answer lexical-only (BM25) with a `degraded` marker
//! and an `x-nebula-degraded` header, instead of failing. Ingest still
//! fails, request errors still fail, and the flag turns it all off.

use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{HeaderMap, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use nebula_embed::{EmbedError, Embedder, FailoverEmbedder, MockEmbedder};
use nebula_index::TextIndex;
use nebula_server::{build_router, AppConfig, AppState};
use nebula_vector::{HnswConfig, Metric};

const DIM: usize = 32;

/// One embedding endpoint: healthy (0) or failing with that status.
struct Endpoint {
    inner: MockEmbedder,
    fail_with: Arc<AtomicU16>,
}

#[async_trait::async_trait]
impl Embedder for Endpoint {
    fn dim(&self) -> usize {
        DIM
    }
    fn model(&self) -> &str {
        "endpoint"
    }
    async fn embed(&self, inputs: &[String]) -> nebula_embed::Result<Vec<Vec<f32>>> {
        match self.fail_with.load(Ordering::SeqCst) {
            0 => self.inner.embed(inputs).await,
            status => Err(EmbedError::Provider {
                status,
                body: "endpoint down".into(),
            }),
        }
    }
}

/// An index behind a real two-endpoint [`FailoverEmbedder`], plus the
/// switch that takes both endpoints down at once.
async fn state() -> (AppState, Arc<AtomicU16>) {
    let fail = Arc::new(AtomicU16::new(0));
    let ep = |fail: &Arc<AtomicU16>| -> Arc<dyn Embedder> {
        Arc::new(Endpoint {
            inner: MockEmbedder::new(DIM),
            fail_with: Arc::clone(fail),
        })
    };
    let emb: Arc<dyn Embedder> = Arc::new(
        FailoverEmbedder::new(
            vec![("a".into(), ep(&fail)), ("b".into(), ep(&fail))],
            vec![],
        )
        .unwrap(),
    );
    let index = Arc::new(TextIndex::new(emb, Metric::Cosine, HnswConfig::default()).unwrap());
    for (id, text, city) in [
        ("l1", "County: Kent florist selling flowers", "Canterbury"),
        ("l2", "County: London florist", "London"),
        ("l3", "County: Essex builder", "Chelmsford"),
    ] {
        index
            .upsert_text("leads", id, text, json!({ "city": city }))
            .await
            .unwrap();
    }
    (AppState::new(index, AppConfig::default()), fail)
}

async fn call(state: &AppState, req: Request<Body>) -> (StatusCode, HeaderMap, String) {
    let res = build_router(state.clone()).oneshot(req).await.unwrap();
    let status = res.status();
    let headers = res.headers().clone();
    let bytes = to_bytes(res.into_body(), 4 * 1024 * 1024).await.unwrap();
    (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn post(state: &AppState, path: &str, body: Value) -> (StatusCode, HeaderMap, String) {
    call(
        state,
        Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

fn degraded_header(h: &HeaderMap) -> Option<&str> {
    h.get("x-nebula-degraded").map(|v| v.to_str().unwrap())
}

fn ids(hits: &Value) -> Vec<String> {
    let mut v: Vec<String> = hits
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["id"].as_str().unwrap().to_string())
        .collect();
    v.sort();
    v
}

async fn metrics(state: &AppState) -> String {
    call(state, Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .2
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_responses_carry_no_marker() {
    let (st, _) = state().await;
    let (code, h, body) = post(
        &st,
        "/api/v1/ai/search",
        json!({ "query": "florist", "top_k": 2, "bucket": "leads" }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), None);
    assert!(!body.contains("degraded"), "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ai_search_answers_lexical_only_when_embedding_is_down() {
    let (st, fail) = state().await;
    fail.store(503, Ordering::SeqCst);

    for hybrid in [false, true] {
        let (code, h, body) = post(
            &st,
            "/api/v1/ai/search",
            json!({ "query": "florist", "top_k": 5, "bucket": "leads", "hybrid": hybrid }),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "hybrid={hybrid}: {body}");
        assert_eq!(degraded_header(&h), Some("lexical_only"));
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["degraded"], "lexical_only");
        assert_eq!(ids(&v["hits"]), ["l1", "l2"], "BM25 matches for 'florist'");
    }

    // EXPLAIN says the vector stage was skipped.
    let (code, _, body) = post(
        &st,
        "/api/v1/ai/search",
        json!({ "query": "florist", "top_k": 5, "bucket": "leads", "hybrid": true, "explain": true }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        v["explain"]["stages"][0]["attrs"]["vector_stage"],
        "skipped"
    );
    assert!(v["explain"]["summary"]
        .as_str()
        .unwrap()
        .contains("lexical_only"));

    let m = metrics(&st).await;
    assert!(
        m.contains("nebula_search_lexical_fallback_total{endpoint=\"ai_search\"} 3"),
        "{m}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rag_sql_and_azure_search_are_degraded_not_failed() {
    let (st, fail) = state().await;
    fail.store(503, Ordering::SeqCst);

    let (code, h, body) = post(
        &st,
        "/api/v1/ai/rag",
        json!({ "query": "florist", "top_k": 2, "bucket": "leads" }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), Some("lexical_only"));
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["degraded"], "lexical_only");
    assert_eq!(ids(&v["context"]), ["l1", "l2"]);

    // Streaming RAG: header plus a leading `degraded` event.
    let (code, h, body) = post(
        &st,
        "/api/v1/ai/rag",
        json!({ "query": "florist", "top_k": 2, "bucket": "leads", "stream": true }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), Some("lexical_only"));
    assert!(body.starts_with("event: degraded"), "{body}");

    for hybrid in [false, true] {
        let (code, h, body) = post(
            &st,
            "/api/v1/rag/answer",
            json!({ "query": "florist", "top_k": 2, "bucket": "leads", "hybrid": hybrid }),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(degraded_header(&h), Some("lexical_only"));
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["degraded"], "lexical_only");
        assert_eq!(v["sources"].as_array().unwrap().len(), 2);
    }

    let sql = "SELECT id, city FROM leads WHERE semantic_match(text, 'florist') AND city = 'London' LIMIT 5";
    let (code, h, body) = post(&st, "/api/v1/query", json!({ "sql": sql })).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), Some("lexical_only"));
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["degraded"], "lexical_only");
    assert_eq!(ids(&v["rows"]), ["l2"], "WHERE still applied");

    let (code, h, body) = post(
        &st,
        "/api/v1/query",
        json!({ "sql": format!("EXPLAIN ANALYZE {sql}") }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), Some("lexical_only"));
    assert!(body.contains("vector stage skipped"), "{body}");

    let (code, h, body) = post(
        &st,
        "/api/v1/azure-search/indexes/leads/docs/search",
        json!({ "search": "florist", "top": 5 }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), Some("lexical_only"));
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["degraded"], "lexical_only");
    assert_eq!(v["value"].as_array().unwrap().len(), 2);

    let m = metrics(&st).await;
    for (ep, n) in [
        ("ai_rag", 2),
        ("rag_answer", 2),
        ("sql", 2),
        ("azure_search", 1),
    ] {
        let line = format!("nebula_search_lexical_fallback_total{{endpoint=\"{ep}\"}} {n}");
        assert!(m.contains(&line), "missing {line}\n{m}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_vector_search_is_unaffected() {
    let (st, fail) = state().await;
    fail.store(503, Ordering::SeqCst);
    let (code, h, body) = post(
        &st,
        "/api/v1/vector/search",
        json!({ "vector": vec![0.1; DIM], "top_k": 2 }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(degraded_header(&h), None);
    assert!(!body.contains("degraded"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flag_off_fails_as_before() {
    let (st, fail) = state().await;
    st.index.set_lexical_fallback(false);
    fail.store(503, Ordering::SeqCst);
    let (code, h, body) = post(
        &st,
        "/api/v1/ai/search",
        json!({ "query": "florist", "top_k": 2, "hybrid": true }),
    )
    .await;
    assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(degraded_header(&h), None);
    let (code, _, _) = post(
        &st,
        "/api/v1/query",
        json!({
            "sql": "SELECT id FROM leads WHERE semantic_match(text, 'florist') LIMIT 2"
        }),
    )
    .await;
    assert_ne!(code, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_and_request_errors_still_fail() {
    let (st, fail) = state().await;
    fail.store(503, Ordering::SeqCst);
    let (code, _, body) = post(
        &st,
        "/api/v1/bucket/leads/doc",
        json!({ "id": "l9", "text": "florist in Surrey" }),
    )
    .await;
    assert_eq!(
        code,
        StatusCode::INTERNAL_SERVER_ERROR,
        "ingest must not fall back: {body}"
    );
    assert_eq!(st.index.len(), 3);

    // A 4xx from the provider is the request's fault: no fallback.
    fail.store(400, Ordering::SeqCst);
    let (code, h, body) = post(
        &st,
        "/api/v1/ai/search",
        json!({ "query": "florist", "top_k": 2 }),
    )
    .await;
    assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(degraded_header(&h), None);
}
