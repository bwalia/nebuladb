//! OpenAI-compatible `/v1/chat/completions` streaming client.
//!
//! OpenAI (and every compat server — vLLM, LiteLLM, Together, Azure,
//! Ollama's `/v1` shim) emits SSE frames:
//!
//! ```text
//! data: {"choices":[{"delta":{"content":"Hel"}}]}
//!
//! data: {"choices":[{"delta":{"content":"lo"}}]}
//!
//! data: [DONE]
//! ```
//!
//! RustLLM (our own model server) is used through this client too: see
//! [`OpenAiChatConfig::rustllm`].
//!
//! We parse SSE frames out of the byte stream, extract
//! `choices[0].delta.content`, and forward as deltas.

use std::time::Duration;

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use futures::TryStreamExt;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use serde::Deserialize;

use crate::{
    GenerateOptions, LlmChunk, LlmClient, LlmError, ModelCapabilities, ModelInfo, Prompt, Result,
    TokenUsage, ToolSpec,
};

/// How the API key is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OpenAiChatAuth {
    /// `Authorization: Bearer <key>`.
    #[default]
    Bearer,
    /// `x-api-key: <JWT>`, signed with the key on every request. The public
    /// gateway in front of RustLLM expects this.
    GatewayJwt,
}

#[derive(Debug, Clone)]
pub struct OpenAiChatConfig {
    pub base_url: String,
    pub api_key: Option<String>,
    pub model: String,
    /// **Connect** timeout for the initial TCP/TLS handshake. Does
    /// NOT cap the streaming body — see `read_timeout`. Same fix as
    /// in `OllamaConfig`; rationale documented there.
    pub timeout: Duration,
    /// Idle-byte timeout during streaming. `None` disables.
    pub read_timeout: Option<Duration>,
    pub auth: OpenAiChatAuth,
    /// Name reported in model info and telemetry, e.g. `openai`.
    pub provider: String,
}

impl OpenAiChatConfig {
    pub fn openai(api_key: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            base_url: "https://api.openai.com/v1".into(),
            api_key: Some(api_key.into()),
            model: model.into(),
            // 10s for connect to api.openai.com is plenty.
            timeout: Duration::from_secs(10),
            // 60s without a token from OpenAI ⇒ something's wrong;
            // surface it instead of pretending the request is fine.
            read_timeout: Some(Duration::from_secs(60)),
            auth: OpenAiChatAuth::Bearer,
            provider: "openai".into(),
        }
    }

    /// A RustLLM server. `url` works with or without the `/v1` suffix.
    pub fn rustllm(
        url: &str,
        api_key: Option<String>,
        auth: OpenAiChatAuth,
        model: impl Into<String>,
    ) -> Self {
        let root = url.trim().trim_end_matches('/');
        let root = root.strip_suffix("/v1").unwrap_or(root);
        Self {
            base_url: format!("{root}/v1"),
            api_key: api_key
                .map(|k| k.trim().to_string())
                .filter(|k| !k.is_empty()),
            model: model.into(),
            timeout: Duration::from_secs(10),
            read_timeout: Some(Duration::from_secs(60)),
            auth,
            provider: "rustllm".into(),
        }
    }
}

#[derive(Debug)]
pub struct OpenAiChatLlm {
    http: reqwest::Client,
    config: OpenAiChatConfig,
    model_label: String,
}

impl OpenAiChatLlm {
    pub fn new(config: OpenAiChatConfig) -> Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        // A gateway JWT expires, so it is added per request instead.
        if let (Some(key), OpenAiChatAuth::Bearer) = (&config.api_key, config.auth) {
            let v = HeaderValue::from_str(&format!("Bearer {key}"))
                .map_err(|e| LlmError::Decode(format!("invalid api key: {e}")))?;
            headers.insert(AUTHORIZATION, v);
        }
        // Critical: do NOT set `.timeout(config.timeout)` — see the
        // matching comment in `nebula-llm::ollama::OllamaLlm::new`.
        // The `reqwest::ClientBuilder::timeout` applies to the whole
        // response body, which truncates streaming chat completions.
        let mut builder = reqwest::Client::builder()
            .default_headers(headers)
            .connect_timeout(config.timeout);
        if let Some(rt) = config.read_timeout {
            builder = builder.read_timeout(rt);
        }
        let http = builder.build()?;
        let model_label = format!("{}/{}", config.provider, config.model);
        Ok(Self {
            http,
            config,
            model_label,
        })
    }
}

#[derive(serde::Serialize)]
struct ChatRequest<'a> {
    model: &'a str,
    messages: Vec<serde_json::Value>,
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<serde_json::Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_format: Option<serde_json::Value>,
}

fn tools_to_openai(tools: &[ToolSpec]) -> Vec<serde_json::Value> {
    tools
        .iter()
        .map(|t| {
            serde_json::json!({
                "type": "function",
                "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.input_schema,
                }
            })
        })
        .collect()
}

#[derive(Deserialize)]
struct ChatFrame {
    #[serde(default)]
    choices: Vec<ChatChoice>,
    #[serde(default)]
    usage: Option<OpenAiUsage>,
    /// Sent instead of `choices` when the server fails after the stream
    /// has started.
    #[serde(default)]
    error: Option<serde_json::Value>,
}

#[derive(Deserialize, Default)]
struct OpenAiUsage {
    #[serde(default)]
    prompt_tokens: Option<u32>,
    #[serde(default)]
    completion_tokens: Option<u32>,
}

#[derive(Deserialize)]
struct ChatChoice {
    #[serde(default)]
    delta: ChatDelta,
}

#[derive(Deserialize, Default)]
struct ChatDelta {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<OpenAiToolCallDelta>,
}

#[derive(Deserialize, Default)]
struct OpenAiToolCallDelta {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    index: Option<usize>,
    #[serde(default)]
    function: Option<OpenAiFnDelta>,
}

#[derive(Deserialize, Default)]
struct OpenAiFnDelta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[async_trait]
impl LlmClient for OpenAiChatLlm {
    fn model(&self) -> &str {
        &self.model_label
    }

    fn info(&self) -> ModelInfo {
        let vision = self.config.model.contains("gpt-4o")
            || self.config.model.contains("vision")
            || self.config.model.contains("gemini");
        ModelInfo {
            id: self.config.model.clone(),
            provider: self.config.provider.clone(),
            display_name: self.config.model.clone(),
            capabilities: if vision {
                ModelCapabilities::OPENAI_VISION
            } else {
                ModelCapabilities::OPENAI_CHAT
            },
            // RustLLM sets the context per model, so it is not known here.
            context_window: (self.config.provider != "rustllm").then_some(128_000),
            is_mock: false,
        }
    }

    async fn generate_with_options(
        &self,
        prompt: Prompt,
        opts: GenerateOptions,
    ) -> Result<BoxStream<'static, Result<LlmChunk>>> {
        if prompt.user.trim().is_empty() {
            return Err(LlmError::Empty);
        }
        let url = format!(
            "{}/chat/completions",
            self.config.base_url.trim_end_matches('/')
        );

        let mut messages = Vec::with_capacity(2);
        if let Some(sys) = prompt.system.as_deref() {
            messages.push(serde_json::json!({"role": "system", "content": sys}));
        }
        messages.push(serde_json::json!({"role": "user", "content": prompt.user}));

        let response_format = match &opts.response_format {
            Some(crate::ResponseFormat::JsonObject) => {
                Some(serde_json::json!({"type": "json_object"}))
            }
            Some(crate::ResponseFormat::JsonSchema { schema }) => Some(serde_json::json!({
                "type": "json_schema",
                "json_schema": {"name": "nebula_structured", "schema": schema}
            })),
            None => None,
        };

        let body = ChatRequest {
            model: &self.config.model,
            messages,
            stream: true,
            temperature: opts.temperature,
            max_tokens: opts.max_tokens,
            tools: if opts.tools.is_empty() {
                None
            } else {
                Some(tools_to_openai(&opts.tools))
            },
            response_format,
        };
        let mut req = self.http.post(&url).json(&body);
        if self.config.auth == OpenAiChatAuth::GatewayJwt {
            if let Some(token) = crate::ollama::gateway_api_key(self.config.api_key.as_deref())? {
                req = req.header("x-api-key", token);
            }
        }
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(LlmError::Provider {
                status: status.as_u16(),
                body,
            });
        }
        let byte_stream = resp.bytes_stream().map_err(LlmError::from);
        Ok(parse_sse_stream(byte_stream).boxed())
    }
}

/// Minimal SSE parser: we only care about `data:` lines. Event-type
/// lines are ignored (OpenAI doesn't use them). A frame ends at a
/// blank line, but since each data line is already complete JSON we
/// parse per-line and skip the blank-line dispatch — simpler, same
/// result.
fn parse_sse_stream<S>(byte_stream: S) -> BoxStream<'static, Result<LlmChunk>>
where
    S: futures::Stream<Item = Result<bytes::Bytes>> + Send + 'static,
{
    let mut buf = Vec::<u8>::new();
    let mut done = false;
    byte_stream
        .flat_map(move |chunk| {
            let mut out: Vec<Result<LlmChunk>> = Vec::new();
            let bytes = match chunk {
                Ok(b) => b,
                Err(e) => {
                    out.push(Err(e));
                    return futures::stream::iter(out);
                }
            };
            if done {
                return futures::stream::iter(out);
            }
            buf.extend_from_slice(&bytes);
            while let Some(nl) = buf.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = buf.drain(..=nl).collect();
                let text = std::str::from_utf8(&line[..line.len() - 1])
                    .unwrap_or("")
                    .trim_end_matches('\r')
                    .trim();
                let Some(payload) = text.strip_prefix("data:") else {
                    continue;
                };
                let payload = payload.trim();
                if payload == "[DONE]" {
                    out.push(Ok(LlmChunk::Done));
                    done = true;
                    break;
                }
                if payload.is_empty() {
                    continue;
                }
                match serde_json::from_str::<ChatFrame>(payload) {
                    Ok(frame) => {
                        if let Some(e) = frame.error {
                            let status = e
                                .get("code")
                                .and_then(serde_json::Value::as_u64)
                                .and_then(|c| u16::try_from(c).ok())
                                .unwrap_or(502);
                            out.push(Err(LlmError::Provider {
                                status,
                                body: e.to_string(),
                            }));
                            done = true;
                            break;
                        }
                        if let Some(u) = frame.usage {
                            out.push(Ok(LlmChunk::Usage(TokenUsage {
                                prompt_tokens: u.prompt_tokens,
                                completion_tokens: u.completion_tokens,
                            })));
                        }
                        if let Some(choice) = frame.choices.into_iter().next() {
                            if let Some(content) = choice.delta.content {
                                if !content.is_empty() {
                                    out.push(Ok(LlmChunk::Delta(content)));
                                }
                            }
                            if let Some(reasoning) = choice.delta.reasoning_content {
                                if !reasoning.is_empty() {
                                    out.push(Ok(LlmChunk::Reasoning(reasoning)));
                                }
                            }
                            for tc in choice.delta.tool_calls {
                                let id = tc.id.unwrap_or_else(|| {
                                    format!("call_{}", tc.index.unwrap_or(0))
                                });
                                let name = tc
                                    .function
                                    .as_ref()
                                    .and_then(|f| f.name.clone())
                                    .unwrap_or_default();
                                let arguments = tc
                                    .function
                                    .as_ref()
                                    .and_then(|f| f.arguments.clone())
                                    .unwrap_or_default();
                                if !name.is_empty() || !arguments.is_empty() {
                                    out.push(Ok(LlmChunk::ToolCall {
                                        id,
                                        name,
                                        arguments,
                                    }));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        out.push(Err(LlmError::Decode(format!("{e}: {payload}"))));
                    }
                }
            }
            futures::stream::iter(out)
        })
        .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sse_parser_yields_content_deltas() {
        let frames: Vec<Result<bytes::Bytes>> = vec![
            Ok(bytes::Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n",
            )),
            Ok(bytes::Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n",
            )),
            Ok(bytes::Bytes::from_static(b"data: [DONE]\n\n")),
        ];
        let s = futures::stream::iter(frames);
        let mut out = parse_sse_stream(s);
        let mut tokens = Vec::new();
        let mut saw_done = false;
        while let Some(item) = out.next().await {
            match item.unwrap() {
                LlmChunk::Delta(t) => tokens.push(t),
                LlmChunk::Done => {
                    saw_done = true;
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(tokens, vec!["Hel".to_string(), "lo".to_string()]);
        assert!(saw_done);
    }

    #[tokio::test]
    async fn sse_parser_reports_an_error_sent_mid_stream() {
        let frames: Vec<Result<bytes::Bytes>> = vec![Ok(bytes::Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n\
              data: {\"error\":{\"message\":\"worker lost\",\"code\":504}}\n\n",
        ))];
        let out: Vec<_> = parse_sse_stream(futures::stream::iter(frames)).collect().await;
        assert!(matches!(&out[0], Ok(LlmChunk::Delta(t)) if t == "Hi"));
        assert!(
            matches!(&out[1], Err(LlmError::Provider { status: 504, body }) if body.contains("worker lost"))
        );
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn rustllm_url_works_with_or_without_v1() {
        for url in ["http://h:8080", "http://h:8080/", "http://h:8080/v1", "http://h:8080/v1/"] {
            let c = OpenAiChatConfig::rustllm(url, Some(" ".into()), OpenAiChatAuth::Bearer, "m");
            assert_eq!(c.base_url, "http://h:8080/v1");
            assert!(c.api_key.is_none(), "a blank key means no key");
        }
    }

    /// Stands in for RustLLM and records how each request signs in.
    #[tokio::test]
    async fn rustllm_requests_use_the_chosen_auth() {
        use axum::{http::HeaderMap as Headers, routing::post, Router};
        use std::sync::{Arc, Mutex};

        type Seen = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;
        let seen: Seen = Seen::default();
        let log = seen.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |h: Headers| async move {
                let get = |n: &str| h.get(n).map(|v| v.to_str().unwrap().to_string());
                log.lock().unwrap().push((get("authorization"), get("x-api-key")));
                "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        for (key, auth) in [
            (None, OpenAiChatAuth::Bearer),
            (Some("k1".to_string()), OpenAiChatAuth::Bearer),
            (Some("test-secret".to_string()), OpenAiChatAuth::GatewayJwt),
        ] {
            let llm = OpenAiChatLlm::new(OpenAiChatConfig::rustllm(&url, key, auth, "m")).unwrap();
            assert_eq!(llm.model(), "rustllm/m");
            assert_eq!(llm.info().provider, "rustllm");
            assert_eq!(llm.info().context_window, None);
            let prompt = Prompt { system: None, user: "hi".into() };
            let out: Vec<_> = llm.generate_with_options(prompt, GenerateOptions::default())
                .await.unwrap().collect().await;
            assert!(matches!(&out[0], Ok(LlmChunk::Delta(t)) if t == "ok"));
        }
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0], (None, None));
        assert_eq!(seen[1], (Some("Bearer k1".into()), None));
        assert!(seen[2].0.is_none());
        assert!(seen[2].1.as_deref().unwrap().starts_with("eyJ"));
    }
}
