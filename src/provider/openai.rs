//! OpenAI 兼容协议（POST {base_url}/chat/completions）的流式实现。
//!
//! 支持解析 `delta.content`、`delta.tool_calls` 增量聚合、末尾 `usage` 与 `[DONE]`。

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Client;
use serde_json::{json, Map, Value};

use super::routing::DEFAULT_STREAM_IDLE_TIMEOUT_SECS;
use super::sse::SseFrame;
use super::transport::{stream_sse, SseDecoder, TransportConfig};
use super::types::{
    ChatMessage, ChatRequest, ModelErrorClass, ProviderKind, Role, StreamEvent, ToolCall, Usage,
};
use super::{Provider, ProviderStream};

/// 计算 OpenAI 兼容接口的完整端点地址
pub fn endpoint_url(base_url: &str) -> String {
    let base = base_url.trim().trim_end_matches('/');
    if base.ends_with("/chat/completions") {
        base.to_string()
    } else {
        format!("{base}/chat/completions")
    }
}

/// 把统一请求转换为 OpenAI Chat Completions 请求体
pub fn build_request_body(model: &str, request: &ChatRequest) -> Value {
    let mut messages: Vec<Value> = Vec::new();
    if !request.system.trim().is_empty() {
        messages.push(json!({"role": "system", "content": request.system}));
    }
    for message in &request.messages {
        messages.push(encode_message(message));
    }
    let mut body = json!({
        "model": model,
        "stream": true,
        "stream_options": {"include_usage": true},
        "messages": messages,
    });
    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "type": "function",
                    "function": {
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": tool.parameters,
                    }
                })
            })
            .collect();
        body["tools"] = Value::Array(tools);
    }
    if let Some(choice) = &request.tool_choice {
        body["tool_choice"] = json!({
            "type": "function",
            "function": {"name": choice.name},
        });
    }
    body
}

fn encode_message(message: &ChatMessage) -> Value {
    match message.role {
        Role::User => json!({"role": "user", "content": message.content}),
        Role::Tool => json!({
            "role": "tool",
            "tool_call_id": message.tool_call_id.clone().unwrap_or_default(),
            "content": message.content,
        }),
        Role::Assistant => {
            let mut object = Map::new();
            object.insert("role".into(), json!("assistant"));
            if message.content.is_empty() && !message.tool_calls.is_empty() {
                object.insert("content".into(), Value::Null);
            } else {
                object.insert("content".into(), json!(message.content));
            }
            if !message.tool_calls.is_empty() {
                let calls: Vec<Value> = message.tool_calls.iter().map(encode_tool_call).collect();
                object.insert("tool_calls".into(), Value::Array(calls));
            }
            Value::Object(object)
        }
    }
}

fn encode_tool_call(call: &ToolCall) -> Value {
    json!({
        "id": call.id,
        "type": "function",
        "function": {
            "name": call.name,
            "arguments": call.arguments,
        }
    })
}

/// OpenAI 流式解码器：聚合 tool_calls 增量并生成统一事件
#[derive(Debug, Default)]
pub struct OpenAiDecoder {
    pending: BTreeMap<usize, PendingCall>,
    finish_reason: Option<String>,
    usage: Usage,
    usage_seen: bool,
    done: bool,
    fatal: bool,
}

#[derive(Debug, Default)]
struct PendingCall {
    id: String,
    name: String,
    arguments: String,
}

impl OpenAiDecoder {
    /// 创建新解码器
    pub fn new() -> Self {
        Self::default()
    }

    fn handle_json(&mut self, value: &Value) -> Vec<StreamEvent> {
        let mut events = Vec::new();
        if let Some(error) = value.get("error").filter(|item| !item.is_null()) {
            self.fatal = true;
            let detail = error
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| error.to_string());
            let error_class = ModelErrorClass::classify_message(&detail);
            events.push(StreamEvent::Error {
                message: format!("OpenAI 兼容接口返回错误：{detail}"),
                retryable: false,
                error_class: Some(error_class),
            });
            return events;
        }
        self.read_usage(value);
        if let Some(choices) = value.get("choices").and_then(Value::as_array) {
            for choice in choices {
                self.read_choice(choice, &mut events);
            }
        }
        events
    }

    fn read_usage(&mut self, value: &Value) {
        let Some(usage) = value.get("usage").filter(|item| !item.is_null()) else {
            return;
        };
        let input = usage
            .get("prompt_tokens")
            .or_else(|| usage.get("input_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let output = usage
            .get("completion_tokens")
            .or_else(|| usage.get("output_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let cached = usage
            .pointer("/prompt_tokens_details/cached_tokens")
            .or_else(|| usage.pointer("/input_tokens_details/cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0)
            .min(input);
        let cache_creation = usage
            .pointer("/prompt_tokens_details/cache_creation_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        self.usage = Usage {
            input_tokens: input,
            output_tokens: output,
            cached_input_tokens: cached,
            cache_creation_input_tokens: cache_creation,
        };
        self.usage_seen = true;
    }

    fn read_choice(&mut self, choice: &Value, events: &mut Vec<StreamEvent>) {
        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            self.finish_reason = Some(reason.to_string());
        }
        let Some(delta) = choice.get("delta") else {
            return;
        };
        if let Some(text) = delta.get("content").and_then(Value::as_str) {
            if !text.is_empty() {
                events.push(StreamEvent::TextDelta(text.to_string()));
            }
        }
        if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
            for (position, call) in calls.iter().enumerate() {
                self.read_tool_call_delta(position, call, events);
            }
        }
    }

    fn read_tool_call_delta(
        &mut self,
        position: usize,
        call: &Value,
        events: &mut Vec<StreamEvent>,
    ) {
        let index = call
            .get("index")
            .and_then(Value::as_u64)
            .map(|value| value as usize)
            .unwrap_or(position);
        let id = call
            .get("id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let function = call.get("function");
        let name = function
            .and_then(|item| item.get("name"))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let arguments_delta = match function.and_then(|item| item.get("arguments")) {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Null) | None => String::new(),
            Some(other) => other.to_string(),
        };
        let entry = self.pending.entry(index).or_default();
        if let Some(new_id) = &id {
            if entry.id.is_empty() {
                entry.id = new_id.clone();
            }
        }
        if let Some(new_name) = &name {
            entry.name.push_str(new_name);
        }
        entry.arguments.push_str(&arguments_delta);
        events.push(StreamEvent::ToolCallDelta {
            index,
            id,
            name,
            arguments_delta,
        });
    }

    fn finalize(&mut self) -> Vec<StreamEvent> {
        if self.done || self.fatal {
            return Vec::new();
        }
        self.done = true;
        let mut events = Vec::new();
        let pending = std::mem::take(&mut self.pending);
        let had_calls = !pending.is_empty();
        for (index, call) in pending {
            let id = if call.id.is_empty() {
                format!("call_{index}")
            } else {
                call.id
            };
            let arguments = if call.arguments.trim().is_empty() {
                "{}".to_string()
            } else {
                call.arguments
            };
            events.push(StreamEvent::ToolCallComplete {
                index,
                id,
                name: call.name,
                arguments,
            });
        }
        if self.usage_seen {
            events.push(StreamEvent::Usage {
                input_tokens: self.usage.input_tokens,
                output_tokens: self.usage.output_tokens,
                cached_input_tokens: self.usage.cached_input_tokens,
                cache_creation_input_tokens: self.usage.cache_creation_input_tokens,
            });
        }
        let stop_reason = self
            .finish_reason
            .clone()
            .or_else(|| had_calls.then(|| "tool_calls".to_string()));
        events.push(StreamEvent::Done { stop_reason });
        events
    }
}

impl SseDecoder for OpenAiDecoder {
    fn handle_frame(&mut self, frame: &SseFrame) -> Vec<StreamEvent> {
        if self.done || self.fatal {
            return Vec::new();
        }
        let data = frame.data.trim();
        if data.is_empty() {
            return Vec::new();
        }
        if data == "[DONE]" {
            return self.finalize();
        }
        match serde_json::from_str::<Value>(data) {
            Ok(value) => self.handle_json(&value),
            Err(err) => {
                self.fatal = true;
                vec![StreamEvent::Error {
                    message: format!(
                        "无法解析 OpenAI 兼容接口的流式数据（{err}）：{}",
                        crate::util::truncate_chars(data, 200)
                    ),
                    retryable: false,
                    error_class: Some(ModelErrorClass::Other),
                }]
            }
        }
    }

    fn finish(&mut self) -> Vec<StreamEvent> {
        self.finalize()
    }
}

/// OpenAI 兼容 Provider
pub struct OpenAiProvider {
    client: Client,
    base_url: String,
    api_key: String,
    model: String,
    stream_idle_timeout: Option<Duration>,
}

impl OpenAiProvider {
    /// 创建 OpenAI 兼容 Provider
    pub fn new(
        client: Client,
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            client,
            base_url: base_url.into(),
            api_key: api_key.into(),
            model: model.into(),
            stream_idle_timeout: Some(Duration::from_secs(DEFAULT_STREAM_IDLE_TIMEOUT_SECS)),
        }
    }

    /// 设置流式读取空闲超时（None 表示关闭）
    pub fn with_stream_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.stream_idle_timeout = timeout;
        self
    }
}

impl Provider for OpenAiProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        &self.model
    }

    fn stream_chat(&self, request: ChatRequest) -> ProviderStream {
        let url = endpoint_url(&self.base_url);
        let body = build_request_body(&self.model, &request);
        let headers = vec![(
            "authorization".to_string(),
            format!("Bearer {}", self.api_key),
        )];
        let mut config = TransportConfig::new("OpenAI 兼容接口", url, headers, body);
        config.stream_idle_timeout = self.stream_idle_timeout;
        stream_sse(self.client.clone(), config, OpenAiDecoder::new)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::types::ToolDefinition;

    fn feed(decoder: &mut OpenAiDecoder, data: &str) -> Vec<StreamEvent> {
        decoder.handle_frame(&SseFrame {
            event: None,
            data: data.to_string(),
        })
    }

    #[test]
    fn test_openai_decoder_aggregates_tool_call_deltas_across_chunks() {
        let mut decoder = OpenAiDecoder::new();
        let mut events = Vec::new();
        events.extend(feed(
            &mut decoder,
            r#"{"choices":[{"delta":{"content":"我来"}}]}"#,
        ));
        events.extend(feed(&mut decoder, r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{\"pa"}}]}}]}"#));
        events.extend(feed(&mut decoder, r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"th\":\"a.txt\"}"}}]},"finish_reason":"tool_calls"}]}"#));
        events.extend(feed(
            &mut decoder,
            r#"{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":5}}"#,
        ));
        events.extend(feed(&mut decoder, "[DONE]"));
        assert_eq!(events[0], StreamEvent::TextDelta("我来".to_string()));
        assert!(
            matches!(&events[1], StreamEvent::ToolCallDelta { index: 0, id: Some(id), .. } if id == "call_1")
        );
        assert_eq!(
            events[3],
            StreamEvent::ToolCallComplete {
                index: 0,
                id: "call_1".to_string(),
                name: "read_file".to_string(),
                arguments: r#"{"path":"a.txt"}"#.to_string(),
            }
        );
        assert_eq!(
            events[4],
            StreamEvent::Usage {
                input_tokens: 12,
                output_tokens: 5,
                cached_input_tokens: 0,
                cache_creation_input_tokens: 0,
            }
        );
        assert_eq!(
            events[5],
            StreamEvent::Done {
                stop_reason: Some("tool_calls".to_string())
            }
        );
    }

    #[test]
    fn test_openai_decoder_finalizes_on_eof_without_done_marker() {
        let mut decoder = OpenAiDecoder::new();
        let _ = feed(
            &mut decoder,
            r#"{"choices":[{"delta":{"content":"你好"}}]}"#,
        );
        let events = decoder.finish();
        assert_eq!(events, vec![StreamEvent::Done { stop_reason: None }]);
    }

    #[test]
    fn test_openai_decoder_reports_stream_error_object() {
        let mut decoder = OpenAiDecoder::new();
        let events = feed(&mut decoder, r#"{"error":{"message":"invalid api key"}}"#);
        assert!(
            matches!(&events[0], StreamEvent::Error { message, retryable: false, error_class: Some(ModelErrorClass::Auth) } if message.contains("invalid api key"))
        );
        assert!(decoder.finish().is_empty());
    }

    #[test]
    fn test_build_request_body_encodes_messages_and_tools() {
        let request = ChatRequest {
            system: "你是编码助手".to_string(),
            messages: vec![
                ChatMessage::user("读取文件"),
                ChatMessage::assistant(
                    "",
                    vec![ToolCall {
                        id: "call_1".into(),
                        name: "read_file".into(),
                        arguments: r#"{"path":"a.txt"}"#.into(),
                    }],
                ),
                ChatMessage::tool_result("call_1", "内容", false),
            ],
            tools: vec![ToolDefinition {
                name: "read_file".into(),
                description: "读取文件".into(),
                parameters: json!({"type": "object"}),
            }],
            max_output_tokens: 1024,
            tool_choice: Some(crate::provider::ToolChoice {
                name: "read_file".into(),
            }),
        };
        let body = build_request_body("test-model", &request);
        assert_eq!(body["model"], "test-model");
        assert_eq!(body["stream"], true);
        assert_eq!(body["messages"][0]["role"], "system");
        assert_eq!(body["messages"][2]["content"], Value::Null);
        assert_eq!(
            body["messages"][2]["tool_calls"][0]["function"]["name"],
            "read_file"
        );
        assert_eq!(body["messages"][3]["tool_call_id"], "call_1");
        assert_eq!(body["tools"][0]["function"]["name"], "read_file");
        assert_eq!(body["tool_choice"]["type"], "function");
        assert_eq!(body["tool_choice"]["function"]["name"], "read_file");
        assert_eq!(
            endpoint_url("http://127.0.0.1:8080/v1/"),
            "http://127.0.0.1:8080/v1/chat/completions"
        );
    }

    #[test]
    fn test_openai_decoder_parses_cached_tokens() {
        let mut decoder = OpenAiDecoder::new();
        let _ = feed(
            &mut decoder,
            r#"{"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":40}}}"#,
        );
        let events = feed(&mut decoder, "[DONE]");
        assert!(events.contains(&StreamEvent::Usage {
            input_tokens: 100,
            output_tokens: 20,
            cached_input_tokens: 40,
            cache_creation_input_tokens: 0,
        }));
    }
}
