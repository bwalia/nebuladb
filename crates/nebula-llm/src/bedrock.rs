//! Amazon Bedrock streaming client, over the Converse API.
//!
//! `POST /model/{id}/converse-stream` has one request and response shape for
//! every chat model on Bedrock (Claude, Nova, Llama, Mistral…), so this
//! adapter is not tied to one vendor's models.
//!
//! Auth is a Bedrock API key sent as `Authorization: Bearer`. SigV4 (IAM
//! roles) is not supported.
//!
//! The reply is AWS's binary event stream, not SSE. Each message is:
//!
//! ```text
//! total length u32 | headers length u32 | CRC of the first 8 bytes u32
//! headers | JSON payload | CRC of everything before it u32
//! ```
//!
//! # Where the prompt goes
//!
//! A plain model id (`anthropic.claude-…`) is answered inside the configured
//! region. An inference profile (`eu.…`, `us.…`, `global.…`) may be answered
//! in another region. [`BedrockLlm::info`] says which in the display name, so
//! an operator handling personal data can see it.

use std::time::Duration;

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use futures::TryStreamExt;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use serde::Deserialize;
use serde_json::json;

use crate::{
    GenerateOptions, LlmChunk, LlmClient, LlmError, ModelCapabilities, ModelInfo, Prompt, Result,
    TokenUsage,
};

/// Claude models think before they write, and that counts towards the output
/// limit. A small caller limit would be spent before the first word.
const CLAUDE_MIN_OUTPUT: u32 = 4096;

/// Larger than any Converse event; a bigger length means a corrupt stream.
const MAX_MESSAGE: usize = 24 * 1024 * 1024;

#[derive(Clone)]
pub struct BedrockConfig {
    /// `https://bedrock-runtime.{region}.amazonaws.com`, or a VPC endpoint.
    pub base_url: String,
    pub region: String,
    pub api_key: String,
    /// Model id or inference profile id.
    pub model: String,
    pub timeout: Duration,
    pub read_timeout: Option<Duration>,
}

impl BedrockConfig {
    pub fn new(
        region: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        let region = region.into();
        Self {
            base_url: format!("https://bedrock-runtime.{region}.amazonaws.com"),
            region,
            api_key: api_key.into(),
            model: model.into(),
            timeout: Duration::from_secs(10),
            read_timeout: Some(Duration::from_secs(120)),
        }
    }
}

/// Leaves the key out, so a debug log can't leak it.
impl std::fmt::Debug for BedrockConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BedrockConfig")
            .field("base_url", &self.base_url)
            .field("region", &self.region)
            .field("model", &self.model)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct BedrockLlm {
    http: reqwest::Client,
    config: BedrockConfig,
    model_label: String,
}

impl BedrockLlm {
    pub fn new(config: BedrockConfig) -> Result<Self> {
        let mut auth = HeaderValue::from_str(&format!("Bearer {}", config.api_key.trim()))
            .map_err(|e| LlmError::Decode(format!("invalid api key: {e}")))?;
        auth.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(AUTHORIZATION, auth);
        // Connect timeout only: a whole-response timeout would cut off a
        // long answer. Same rule as the other adapters.
        let mut builder = reqwest::Client::builder()
            .default_headers(headers)
            .connect_timeout(config.timeout);
        if let Some(rt) = config.read_timeout {
            builder = builder.read_timeout(rt);
        }
        Ok(Self {
            http: builder.build()?,
            model_label: format!("bedrock/{}", config.model),
            config,
        })
    }

    fn is_claude(&self) -> bool {
        self.config.model.contains("claude")
    }

    /// Where the model runs, in words.
    fn location(&self) -> String {
        let region = &self.config.region;
        match self.config.model.split_once('.') {
            Some(("global", _)) => "any AWS region worldwide".into(),
            Some((geo @ ("us" | "eu" | "ca" | "au" | "jp" | "in" | "apac"), _)) => {
                format!("any {geo} AWS region")
            }
            _ if self.config.model.starts_with("arn:") => format!("called from {region}"),
            _ => format!("in {region} only"),
        }
    }

    fn url(&self) -> String {
        // Ids contain `:` and ARNs contain `/`, which would split the path.
        let id = self
            .config
            .model
            .replace('%', "%25")
            .replace(':', "%3A")
            .replace('/', "%2F");
        format!(
            "{}/model/{id}/converse-stream",
            self.config.base_url.trim_end_matches('/')
        )
    }

    fn body(&self, prompt: &Prompt, opts: &GenerateOptions) -> serde_json::Value {
        let mut inference = json!({});
        let max = match opts.max_tokens {
            Some(n) if self.is_claude() => Some(n.max(CLAUDE_MIN_OUTPUT)),
            None if self.is_claude() => Some(CLAUDE_MIN_OUTPUT),
            other => other,
        };
        if let Some(n) = max {
            inference["maxTokens"] = json!(n);
        }
        // Current Claude models reject a temperature with a 400.
        if let (Some(t), false) = (opts.temperature, self.is_claude()) {
            inference["temperature"] = json!(t);
        }
        let mut body = json!({
            "messages": [{"role": "user", "content": [{"text": prompt.user}]}],
            "inferenceConfig": inference,
        });
        if let Some(sys) = prompt.system.as_deref().filter(|s| !s.trim().is_empty()) {
            body["system"] = json!([{ "text": sys }]);
        }
        if !opts.tools.is_empty() {
            let tools: Vec<_> = opts
                .tools
                .iter()
                .map(|t| {
                    json!({"toolSpec": {
                        "name": t.name,
                        "description": t.description,
                        "inputSchema": {"json": t.input_schema},
                    }})
                })
                .collect();
            body["toolConfig"] = json!({ "tools": tools });
        }
        body
    }
}

#[async_trait]
impl LlmClient for BedrockLlm {
    fn model(&self) -> &str {
        &self.model_label
    }

    fn info(&self) -> ModelInfo {
        ModelInfo {
            id: self.config.model.clone(),
            provider: "bedrock".into(),
            display_name: format!("{}, {}", self.config.model, self.location()),
            capabilities: ModelCapabilities {
                chat: true,
                streaming: true,
                tool_calling: true,
                reasoning: self.is_claude(),
                ..ModelCapabilities::default()
            },
            // Differs per model, and Bedrock doesn't report it here.
            context_window: None,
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
        let resp = self
            .http
            .post(self.url())
            .json(&self.body(&prompt, &opts))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(LlmError::Provider {
                status: status.as_u16(),
                body,
            });
        }
        Ok(parse_event_stream(
            resp.bytes_stream().map_err(LlmError::from),
        ))
    }
}

/// One decoded event-stream message.
struct Message {
    /// `:event-type`, or `:exception-type` when `failed`.
    kind: String,
    failed: bool,
    payload: Vec<u8>,
}

fn be_u32(b: &[u8]) -> usize {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize
}

/// Take the first whole message off `buf`; `None` until enough has arrived.
fn take_message(buf: &mut Vec<u8>) -> Result<Option<Message>> {
    let bad = |what: &str| LlmError::Decode(format!("bedrock event stream: {what}"));
    if buf.len() < 12 {
        return Ok(None);
    }
    let (total, headers_len) = (be_u32(&buf[0..4]), be_u32(&buf[4..8]));
    if crc32fast::hash(&buf[..8]) as usize != be_u32(&buf[8..12]) {
        return Err(bad("bad header checksum"));
    }
    if !(16..=MAX_MESSAGE).contains(&total) || headers_len > total - 16 {
        return Err(bad("bad length"));
    }
    if buf.len() < total {
        return Ok(None);
    }
    let msg: Vec<u8> = buf.drain(..total).collect();
    if crc32fast::hash(&msg[..total - 4]) as usize != be_u32(&msg[total - 4..]) {
        return Err(bad("bad checksum"));
    }

    let (mut kind, mut failed) = (String::new(), false);
    let mut h = &msg[12..12 + headers_len];
    while !h.is_empty() {
        let name_len = h[0] as usize;
        let name = h.get(1..1 + name_len).ok_or_else(|| bad("short header"))?;
        let rest = h.get(1 + name_len..).ok_or_else(|| bad("short header"))?;
        // Type 7 is a string: the only type Bedrock uses.
        if rest.len() < 3 || rest[0] != 7 {
            return Err(bad("unexpected header type"));
        }
        let len = u16::from_be_bytes([rest[1], rest[2]]) as usize;
        let value = rest.get(3..3 + len).ok_or_else(|| bad("short header"))?;
        let value = String::from_utf8_lossy(value).into_owned();
        match name {
            b":message-type" => failed = value != "event",
            b":event-type" | b":exception-type" | b":error-code" => kind = value,
            _ => {}
        }
        h = &rest[3 + len..];
    }
    Ok(Some(Message {
        kind,
        failed,
        payload: msg[12 + headers_len..total - 4].to_vec(),
    }))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct EventBody {
    delta: Delta,
    start: Start,
    stop_reason: Option<String>,
    usage: Option<Usage>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Delta {
    text: Option<String>,
    reasoning_content: Option<Reasoning>,
    tool_use: Option<ToolDelta>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Reasoning {
    text: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ToolDelta {
    input: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Start {
    tool_use: Option<ToolStart>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct ToolStart {
    tool_use_id: String,
    name: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Usage {
    input_tokens: Option<u32>,
    output_tokens: Option<u32>,
}

/// Turns messages into chunks. `Done` is sent when the connection closes, not
/// at `messageStop`, because the token counts arrive after it.
#[derive(Default)]
struct Decoder {
    buf: Vec<u8>,
    tool: Option<(String, String, String)>,
    stopped: bool,
    ended: bool,
}

impl Decoder {
    fn push(&mut self, bytes: &[u8]) -> Vec<Result<LlmChunk>> {
        let mut out = Vec::new();
        if self.ended {
            return out;
        }
        self.buf.extend_from_slice(bytes);
        loop {
            let step = match take_message(&mut self.buf) {
                Ok(None) => return out,
                Ok(Some(m)) => self.message(&m, &mut out),
                Err(e) => Err(e),
            };
            if let Err(e) = step {
                self.ended = true;
                out.push(Err(e));
                return out;
            }
        }
    }

    fn message(&mut self, m: &Message, out: &mut Vec<Result<LlmChunk>>) -> Result<()> {
        if m.failed {
            let status = match m.kind.as_str() {
                "throttlingException" => 429,
                "validationException" => 400,
                "modelStreamErrorException" => 424,
                "serviceUnavailableException" => 503,
                _ => 500,
            };
            return Err(LlmError::Provider {
                status,
                body: format!("{}: {}", m.kind, String::from_utf8_lossy(&m.payload)),
            });
        }
        let body: EventBody = serde_json::from_slice(&m.payload)
            .map_err(|e| LlmError::Decode(format!("bedrock {}: {e}", m.kind)))?;
        match m.kind.as_str() {
            "contentBlockStart" => {
                if let Some(t) = body.start.tool_use {
                    self.tool = Some((t.tool_use_id, t.name, String::new()));
                }
            }
            "contentBlockDelta" => {
                let text = |t: Option<String>| t.filter(|t| !t.is_empty());
                if let Some(t) = text(body.delta.text) {
                    out.push(Ok(LlmChunk::Delta(t)));
                }
                if let Some(t) = text(body.delta.reasoning_content.and_then(|r| r.text)) {
                    out.push(Ok(LlmChunk::Reasoning(t)));
                }
                if let (Some(d), Some((_, _, args))) = (body.delta.tool_use, self.tool.as_mut()) {
                    args.push_str(&d.input);
                }
            }
            "contentBlockStop" => {
                if let Some((id, name, arguments)) = self.tool.take() {
                    out.push(Ok(LlmChunk::ToolCall {
                        id,
                        name,
                        arguments,
                    }));
                }
            }
            "messageStop" => {
                self.stopped = true;
                let reason = body.stop_reason.unwrap_or_default();
                // Anything else is a refusal or a cut-off reply. Passing it on
                // as a finished answer would hide that.
                if !matches!(reason.as_str(), "end_turn" | "tool_use" | "stop_sequence") {
                    return Err(LlmError::Provider {
                        status: 422,
                        body: format!("the model stopped early: {reason}"),
                    });
                }
            }
            "metadata" => {
                if let Some(u) = body.usage {
                    out.push(Ok(LlmChunk::Usage(TokenUsage {
                        prompt_tokens: u.input_tokens,
                        completion_tokens: u.output_tokens,
                    })));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(&mut self) -> Vec<Result<LlmChunk>> {
        if self.ended {
            return Vec::new();
        }
        self.ended = true;
        vec![if self.stopped {
            Ok(LlmChunk::Done)
        } else {
            Err(LlmError::Decode(
                "bedrock closed the connection before the answer finished".into(),
            ))
        }]
    }
}

fn parse_event_stream<S>(bytes: S) -> BoxStream<'static, Result<LlmChunk>>
where
    S: futures::Stream<Item = Result<bytes::Bytes>> + Send + 'static,
{
    let mut decoder = Decoder::default();
    bytes
        .map(Some)
        .chain(futures::stream::iter([None]))
        .flat_map(move |item| {
            futures::stream::iter(match item {
                Some(Ok(b)) => decoder.push(&b),
                Some(Err(e)) => {
                    decoder.ended = true;
                    vec![Err(e)]
                }
                None => decoder.finish(),
            })
        })
        .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ToolSpec;

    fn frame(message_type: &str, kind: &str, payload: &str) -> Vec<u8> {
        let kind_header = if message_type == "event" {
            ":event-type"
        } else {
            ":exception-type"
        };
        let mut headers = Vec::new();
        for (name, value) in [(":message-type", message_type), (kind_header, kind)] {
            headers.push(name.len() as u8);
            headers.extend_from_slice(name.as_bytes());
            headers.push(7);
            headers.extend_from_slice(&(value.len() as u16).to_be_bytes());
            headers.extend_from_slice(value.as_bytes());
        }
        let mut msg = Vec::new();
        msg.extend_from_slice(&((16 + headers.len() + payload.len()) as u32).to_be_bytes());
        msg.extend_from_slice(&(headers.len() as u32).to_be_bytes());
        msg.extend_from_slice(&crc32fast::hash(&msg).to_be_bytes());
        msg.extend_from_slice(&headers);
        msg.extend_from_slice(payload.as_bytes());
        msg.extend_from_slice(&crc32fast::hash(&msg).to_be_bytes());
        msg
    }

    fn event(kind: &str, payload: &str) -> Vec<u8> {
        frame("event", kind, payload)
    }

    fn answer() -> Vec<u8> {
        [
            event("messageStart", r#"{"role":"assistant"}"#),
            event("contentBlockDelta", r#"{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"hm"}}}"#),
            event("contentBlockDelta", r#"{"contentBlockIndex":1,"delta":{"text":"Form E is "}}"#),
            event("contentBlockDelta", r#"{"contentBlockIndex":1,"delta":{"text":"due – 35 days"}}"#),
            event("contentBlockStop", r#"{"contentBlockIndex":1}"#),
            event("messageStop", r#"{"stopReason":"end_turn"}"#),
            event("metadata", r#"{"usage":{"inputTokens":12,"outputTokens":5,"totalTokens":17},"metrics":{"latencyMs":9}}"#),
        ]
        .concat()
    }

    async fn run(chunks: Vec<Vec<u8>>) -> Vec<Result<LlmChunk>> {
        let s = futures::stream::iter(chunks.into_iter().map(|c| Ok(bytes::Bytes::from(c))));
        parse_event_stream(s).collect().await
    }

    fn llm(model: &str) -> BedrockLlm {
        BedrockLlm::new(BedrockConfig::new("eu-west-2", "k", model)).unwrap()
    }

    #[tokio::test]
    async fn decodes_an_answer_however_the_bytes_are_split() {
        let want = vec![
            LlmChunk::Reasoning("hm".into()),
            LlmChunk::Delta("Form E is ".into()),
            LlmChunk::Delta("due – 35 days".into()),
            LlmChunk::Usage(TokenUsage {
                prompt_tokens: Some(12),
                completion_tokens: Some(5),
            }),
            LlmChunk::Done,
        ];
        for size in [1, 7, 100, 100_000] {
            let parts = answer().chunks(size).map(<[u8]>::to_vec).collect();
            let got: Vec<_> = run(parts).await.into_iter().map(|c| c.unwrap()).collect();
            assert_eq!(got, want, "split every {size} bytes");
        }
    }

    #[tokio::test]
    async fn joins_a_tool_call() {
        let got = run(vec![[
            event(
                "contentBlockStart",
                r#"{"start":{"toolUse":{"toolUseId":"t1","name":"sql"}}}"#,
            ),
            event(
                "contentBlockDelta",
                r#"{"delta":{"toolUse":{"input":"{\"q\":"}}}"#,
            ),
            event(
                "contentBlockDelta",
                r#"{"delta":{"toolUse":{"input":"1}"}}}"#,
            ),
            event("contentBlockStop", "{}"),
            event("messageStop", r#"{"stopReason":"tool_use"}"#),
        ]
        .concat()])
        .await;
        assert!(
            matches!(&got[0], Ok(LlmChunk::ToolCall { id, name, arguments })
            if id == "t1" && name == "sql" && arguments == r#"{"q":1}"#)
        );
        assert!(matches!(got[1], Ok(LlmChunk::Done)));
    }

    #[tokio::test]
    async fn failures_are_errors_and_never_a_finished_answer() {
        let part = event("contentBlockDelta", r#"{"delta":{"text":"Hi"}}"#);
        let mut damaged = answer();
        damaged[60] ^= 1;
        let cases = [
            (
                "throttled",
                [
                    part.clone(),
                    frame(
                        "exception",
                        "throttlingException",
                        r#"{"message":"slow down"}"#,
                    ),
                ]
                .concat(),
            ),
            (
                "refused",
                [
                    part.clone(),
                    event("messageStop", r#"{"stopReason":"content_filtered"}"#),
                ]
                .concat(),
            ),
            (
                "cut off",
                [
                    part.clone(),
                    event("messageStop", r#"{"stopReason":"max_tokens"}"#),
                ]
                .concat(),
            ),
            ("dropped", part.clone()),
            ("damaged", damaged),
            (
                "not an event stream",
                b"<html>gateway error page</html>".to_vec(),
            ),
        ];
        for (name, bytes) in cases {
            let got = run(vec![bytes]).await;
            assert!(got.last().unwrap().is_err(), "{name}");
            assert_eq!(got.iter().filter(|c| c.is_err()).count(), 1, "{name}");
            assert!(
                !got.iter().any(|c| matches!(c, Ok(LlmChunk::Done))),
                "{name}"
            );
        }
    }

    #[test]
    fn request_suits_the_model() {
        let prompt = Prompt {
            system: Some("Be brief.".into()),
            user: "hi".into(),
        };
        let opts = GenerateOptions {
            temperature: Some(0.1),
            max_tokens: Some(300),
            tools: vec![ToolSpec {
                name: "sql".into(),
                description: "run".into(),
                input_schema: json!({"type": "object"}),
            }],
            ..Default::default()
        };
        let claude = llm("anthropic.claude-opus-5-5").body(&prompt, &opts);
        assert_eq!(claude["inferenceConfig"], json!({"maxTokens": 4096}));
        assert_eq!(claude["system"][0]["text"], "Be brief.");
        assert_eq!(claude["messages"][0]["content"][0]["text"], "hi");
        assert_eq!(
            claude["toolConfig"]["tools"][0]["toolSpec"]["inputSchema"]["json"]["type"],
            "object"
        );
        let nova = llm("amazon.nova-pro-v1:0");
        assert_eq!(
            nova.body(&prompt, &opts)["inferenceConfig"]["maxTokens"],
            300
        );
        assert!(nova.body(&prompt, &opts)["inferenceConfig"]["temperature"].is_number());
        assert_eq!(
            nova.url(),
            "https://bedrock-runtime.eu-west-2.amazonaws.com/model/amazon.nova-pro-v1%3A0/converse-stream"
        );
    }

    #[test]
    fn says_where_the_prompt_is_processed() {
        for (model, place) in [
            ("anthropic.claude-opus-5-5", "in eu-west-2 only"),
            ("eu.anthropic.claude-opus-5-5", "any eu AWS region"),
            (
                "global.anthropic.claude-opus-5-6",
                "any AWS region worldwide",
            ),
        ] {
            assert!(llm(model).info().display_name.ends_with(place), "{model}");
        }
    }

    #[test]
    fn debug_output_hides_the_key() {
        let l = BedrockLlm::new(BedrockConfig::new("eu-west-2", "s3cret-key", "m.x")).unwrap();
        assert!(!format!("{l:?}").contains("s3cret-key"));
    }

    /// Over real HTTP: the path, the sign-in header, and AWS's error text.
    #[tokio::test]
    async fn talks_to_a_server() {
        use axum::{
            http::{HeaderMap as Headers, StatusCode, Uri},
            response::IntoResponse,
            Router,
        };
        let app = Router::new().fallback(|uri: Uri, h: Headers| async move {
            assert_eq!(uri.path(), "/model/amazon.nova-pro-v1%3A0/converse-stream");
            if h["authorization"] == "Bearer good" {
                answer().into_response()
            } else {
                (StatusCode::FORBIDDEN, r#"{"message":"bad key"}"#).into_response()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = |key: &str| {
            BedrockLlm::new(BedrockConfig {
                base_url: base_url.clone(),
                ..BedrockConfig::new("eu-west-2", key, "amazon.nova-pro-v1:0")
            })
            .unwrap()
        };
        let out: Vec<_> = client("good\n")
            .generate(Prompt::user("hi"))
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(out.last(), Some(Ok(LlmChunk::Done))));
        let err = client("wrong")
            .generate(Prompt::user("hi"))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(err, LlmError::Provider { status: 403, body } if body.contains("bad key"))
        );
    }
}
