//! Anthropic Messages API（POST {base_url}/messages）的流式实现。
//!
//! 支持 `text_delta`、`tool_use` / `input_json_delta`、`message_start` 与
//! `message_delta` 中的 token 用量，以及 `message_stop` 与 `error` 事件。

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Client;
use serde_json::{json, Value};

use super::routing::DEFAULT_STREAM_IDLE_TIMEOUT_SECS;
use super::sse::SseFrame;
use super::transport::{stream_sse, SseDecoder, TransportConfig};
use super::types::{ChatMessage, ChatRequest, ModelErrorClass, ProviderKind, Role, StreamEvent};
use super::{Provider, ProviderStream};

/// 计算 Anthropic Messages API 的完整端点地址
pub fn endpoint_url(base_url: &str) -> String {
    let base = base_url.trim().trim_end_matches('/');
    if base.ends_with("/messages") {
        base.to_string()
    } else {
        format!("{base}/messages")
    }
}

/// 把统一请求转换为 Anthropic Messages API 请求体
pub fn build_request_body(model: &str, request: &ChatRequest) -> Value {
    build_request_body_with_cache(model, request, false)
}

/// 把统一请求转换为 Anthropic Messages API 请求体，并按需添加 Prompt 缓存断点
pub fn build_request_body_with_cache(
    model: &str,
    request: &ChatRequest,
    enable_prompt_cache: bool,
) -> Value {
    let mut messages: Vec<Value> = Vec::new();
    let mut last_was_tool_result = false;
    for message in &request.messages {
        if message.role == Role::Tool {
            let block = encode_tool_result(message);
            if last_was_tool_result {
                if let Some(last) = messages.last_mut() {
                    if let Some(content) = last.get_mut("content").and_then(Value::as_array_mut) {
                        content.push(block);
                    }
                }
            } else {
                messages.push(json!({"role": "user", "content": [block]}));
                last_was_tool_result = true;
            }
            continue;
        }
        last_was_tool_result = false;
        match message.role {
            Role::User => {
                messages.push(json!({
                    "role": "user",
                    "content": [{"type": "text", "text": message.content}]
                }));
            }
            Role::Assistant => {
                messages.push(json!({
                    "role": "assistant",
                    "content": encode_assistant_blocks(message)
                }));
            }
            Role::Tool => {}
        }
    }

    let mut body = json!({
        "model": model,
        "max_tokens": request.max_output_tokens.max(1),
        "stream": true,
        "messages": messages,
    });
    if !request.system.trim().is_empty() {
        if enable_prompt_cache {
            body["system"] = json!([{
                "type": "text",
                "text": request.system,
                "cache_control": {"type": "ephemeral"},
            }]);
        } else {
            body["system"] = json!(request.system);
        }
    }
    if !request.tools.is_empty() {
        let mut tools: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": tool.parameters,
                })
            })
            .collect();
        if enable_prompt_cache {
            if let Some(last) = tools.last_mut() {
                last["cache_control"] = json!({"type": "ephemeral"});
            }
        }
        body["tools"] = Value::Array(tools);
    }
    if let Some(choice) = &request.tool_choice {
        body["tool_choice"] = json!({
            "type": "tool",
            "name": choice.name,
        });
    }
    body
}

fn encode_tool_result(message: &ChatMessage) -> Value {
    let mut block = json!({
        "type": "tool_result",
        "tool_use_id": message.tool_call_id.clone().unwrap_or_default(),
        "content": message.content,
    });
    if message.is_error {
        block["is_error"] = json!(true);
    }
    block
}

fn encode_assistant_blocks(message: &ChatMessage) -> Vec<Value> {
    let mut blocks = Vec::new();
    if !message.content.is_empty() {
        blocks.push(json!({"type": "text", "text": message.content}));
    }
    for call in &message.tool_calls {
        let input = parse_tool_input(&call.arguments);
        blocks.push(json!({
            "type": "tool_use",
            "id": call.id,
            "name": call.name,
            "input": input,
        }));
    }
    if blocks.is_empty() {
        blocks.push(json!({"type": "text", "text": ""}));
    }
    blocks
}

fn parse_tool_input(arguments: &str) -> Value {
    serde_json::from_str::<Value>(arguments)
        .ok()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}

/// Anthropic 流式解码器
#[derive(Debug, Default)]
pub struct AnthropicDecoder {
    blocks: BTreeMap<usize, PendingToolUse>,
    /// 未命中缓存的输入 token（Anthropic 原始 input_tokens）
    input_tokens: u64,
    output_tokens: u64,
    cached_input_tokens: u64,
    cache_creation_input_tokens: u64,
    usage_seen: bool,
    stop_reason: Option<String>,
    done: bool,
    fatal: bool,
}

#[derive(Debug, Default)]
struct PendingToolUse {
    id: String,
    name: String,
    arguments: String,
    has_delta: bool,
}

impl AnthropicDecoder {
    /// 创建新解码器
    pub fn new() -> Self {
        Self::default()
    }

    fn handle_json(&mut self, frame: &SseFrame, value: &Value) -> Vec<StreamEvent> {
        let event_type = value
            .get("type")
            .and_then(Value::as_str)
            .or(frame.event.as_deref())
            .unwrap_or_default();
        match event_type {
            "message_start" => {
                self.read_start_usage(value);
                Vec::new()
            }
            "content_block_start" => self.read_block_start(value),
            "content_block_delta" => self.read_block_delta(value),
            "content_block_stop" => self.read_block_stop(value),
            "message_delta" => {
                self.read_message_delta(value);
                Vec::new()
            }
            "message_stop" => self.finalize(),
            "error" => self.read_error(value),
            _ => Vec::new(),
        }
    }

    fn read_start_usage(&mut self, value: &Value) {
        let Some(usage) = value.get("message").and_then(|item| item.get("usage")) else {
            return;
        };
        self.read_usage_fields(usage);
        self.usage_seen = true;
    }

    fn read_usage_fields(&mut self, usage: &Value) {
        if let Some(input) = usage.get("input_tokens").and_then(Value::as_u64) {
            self.input_tokens = input;
        }
        if let Some(output) = usage.get("output_tokens").and_then(Value::as_u64) {
            self.output_tokens = output;
        }
        if let Some(cached) = usage.get("cache_read_input_tokens").and_then(Value::as_u64) {
            self.cached_input_tokens = cached;
        }
        if let Some(creation) = usage
            .get("cache_creation_input_tokens")
            .and_then(Value::as_u64)
        {
            self.cache_creation_input_tokens = creation;
        }
    }

    fn total_input_tokens(&self) -> u64 {
        self.input_tokens
            .saturating_add(self.cached_input_tokens)
            .saturating_add(self.cache_creation_input_tokens)
    }

    fn read_block_start(&mut self, value: &Value) -> Vec<StreamEvent> {
        let Some(index) = block_index(value) else {
            return Vec::new();
        };
        let Some(block) = value.get("content_block") else {
            return Vec::new();
        };
        if block.get("type").and_then(Value::as_str) != Some("tool_use") {
            return Vec::new();
        }
        let id = block
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let name = block
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let initial_arguments = match block.get("input") {
            Some(Value::Object(map)) if !map.is_empty() => block.get("input").unwrap().to_string(),
            _ => String::new(),
        };
        let delta_text = initial_arguments.clone();
        self.blocks.insert(
            index,
            PendingToolUse {
                id: id.clone(),
                name: name.clone(),
                arguments: initial_arguments,
                has_delta: false,
            },
        );
        vec![StreamEvent::ToolCallDelta {
            index,
            id: Some(id),
            name: Some(name),
            arguments_delta: delta_text,
        }]
    }

    fn read_block_delta(&mut self, value: &Value) -> Vec<StreamEvent> {
        let Some(index) = block_index(value) else {
            return Vec::new();
        };
        let Some(delta) = value.get("delta") else {
            return Vec::new();
        };
        match delta.get("type").and_then(Value::as_str) {
            Some("text_delta") => match delta.get("text").and_then(Value::as_str) {
                Some(text) if !text.is_empty() => vec![StreamEvent::TextDelta(text.to_string())],
                _ => Vec::new(),
            },
            Some("input_json_delta") => self.read_input_json_delta(index, delta),
            _ => Vec::new(),
        }
    }

    fn read_input_json_delta(&mut self, index: usize, delta: &Value) -> Vec<StreamEvent> {
        let partial = delta
            .get("partial_json")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let Some(pending) = self.blocks.get_mut(&index) else {
            return Vec::new();
        };
        if !pending.has_delta {
            pending.arguments.clear();
            pending.has_delta = true;
        }
        pending.arguments.push_str(&partial);
        vec![StreamEvent::ToolCallDelta {
            index,
            id: None,
            name: None,
            arguments_delta: partial,
        }]
    }

    fn read_block_stop(&mut self, value: &Value) -> Vec<StreamEvent> {
        let Some(index) = block_index(value) else {
            return Vec::new();
        };
        let Some(pending) = self.blocks.remove(&index) else {
            return Vec::new();
        };
        let arguments = if pending.arguments.trim().is_empty() {
            "{}".to_string()
        } else {
            pending.arguments
        };
        vec![StreamEvent::ToolCallComplete {
            index,
            id: if pending.id.is_empty() {
                format!("toolu_{index}")
            } else {
                pending.id
            },
            name: pending.name,
            arguments,
        }]
    }

    fn read_message_delta(&mut self, value: &Value) {
        if let Some(reason) = value
            .get("delta")
            .and_then(|delta| delta.get("stop_reason"))
            .and_then(Value::as_str)
        {
            self.stop_reason = Some(reason.to_string());
        }
        if let Some(usage) = value.get("usage") {
            self.read_usage_fields(usage);
            self.usage_seen = true;
        }
    }

    fn read_error(&mut self, value: &Value) -> Vec<StreamEvent> {
        self.fatal = true;
        let error = value.get("error");
        let kind = error
            .and_then(|item| item.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("unknown_error");
        let detail = error
            .and_then(|item| item.get("message"))
            .and_then(Value::as_str)
            .unwrap_or("服务端未提供错误详情");
        let retryable = kind.contains("overloaded")
            || kind.contains("api_error")
            || kind.contains("rate_limit");
        let error_class = if kind.contains("rate_limit") {
            ModelErrorClass::RateLimit
        } else if kind.contains("overloaded") || kind.contains("api_error") {
            ModelErrorClass::ServerError
        } else if kind.contains("authentication") || kind.contains("permission") {
            ModelErrorClass::Auth
        } else if kind.contains("not_found") {
            ModelErrorClass::ModelNotFound
        } else {
            ModelErrorClass::classify_message(detail)
        };
        vec![StreamEvent::Error {
            message: format!("Anthropic 接口返回错误（{kind}）：{detail}"),
            retryable,
            error_class: Some(error_class),
        }]
    }

    fn finalize(&mut self) -> Vec<StreamEvent> {
        if self.done || self.fatal {
            return Vec::new();
        }
        self.done = true;
        let mut events = Vec::new();
        let pending = std::mem::take(&mut self.blocks);
        for (index, block) in pending {
            let arguments = if block.arguments.trim().is_empty() {
                "{}".to_string()
            } else {
                block.arguments
            };
            events.push(StreamEvent::ToolCallComplete {
                index,
                id: if block.id.is_empty() {
                    format!("toolu_{index}")
                } else {
                    block.id
                },
                name: block.name,
                arguments,
            });
        }
        if self.usage_seen {
            events.push(StreamEvent::Usage {
                input_tokens: self.total_input_tokens(),
                output_tokens: self.output_tokens,
                cached_input_tokens: self.cached_input_tokens,
                cache_creation_input_tokens: self.cache_creation_input_tokens,
            });
        }
        events.push(StreamEvent::Done {
            stop_reason: self.stop_reason.clone(),
        });
        events
    }
}

fn block_index(value: &Value) -> Option<usize> {
    value
        .get("index")
        .and_then(Value::as_u64)
        .map(|item| item as usize)
}

impl SseDecoder for AnthropicDecoder {
    fn handle_frame(&mut self, frame: &SseFrame) -> Vec<StreamEvent> {
        if self.done || self.fatal {
            return Vec::new();
        }
        let data = frame.data.trim();
        if data.is_empty() {
            return Vec::new();
        }
        match serde_json::from_str::<Value>(data) {
            Ok(value) => self.handle_json(frame, &value),
            Err(err) => {
                self.fatal = true;
                vec![StreamEvent::Error {
                    message: format!(
                        "无法解析 Anthropic 接口的流式数据（{err}）：{}",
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

/// Anthropic Messages API Provider
pub struct AnthropicProvider {
    client: Client,
    base_url: String,
    api_key: String,
    model: String,
    stream_idle_timeout: Option<Duration>,
    prompt_cache: bool,
}

impl AnthropicProvider {
    /// 创建 Anthropic Provider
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
            prompt_cache: false,
        }
    }

    /// 设置流式读取空闲超时（None 表示关闭）
    pub fn with_stream_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.stream_idle_timeout = timeout;
        self
    }

    /// 设置是否启用 Prompt 缓存断点
    pub fn with_prompt_cache(mut self, prompt_cache: bool) -> Self {
        self.prompt_cache = prompt_cache;
        self
    }
}

impl Provider for AnthropicProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Anthropic
    }

    fn model(&self) -> &str {
        &self.model
    }

    fn stream_chat(&self, request: ChatRequest) -> ProviderStream {
        let url = endpoint_url(&self.base_url);
        let body = build_request_body_with_cache(&self.model, &request, self.prompt_cache);
        let headers = vec![
            ("x-api-key".to_string(), self.api_key.clone()),
            ("anthropic-version".to_string(), "2023-06-01".to_string()),
        ];
        let mut config = TransportConfig::new("Anthropic 接口", url, headers, body);
        config.stream_idle_timeout = self.stream_idle_timeout;
        stream_sse(self.client.clone(), config, AnthropicDecoder::new)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::types::{ToolCall, ToolDefinition};

    fn feed(decoder: &mut AnthropicDecoder, event: &str, data: &str) -> Vec<StreamEvent> {
        decoder.handle_frame(&SseFrame {
            event: Some(event.to_string()),
            data: data.to_string(),
        })
    }

    #[test]
    fn test_anthropic_decoder_text_and_tool_use_with_split_input_json() {
        let mut decoder = AnthropicDecoder::new();
        let mut events = Vec::new();
        events.extend(feed(
            &mut decoder,
            "message_start",
            r#"{"type":"message_start","message":{"usage":{"input_tokens":20,"output_tokens":1}}}"#,
        ));
        events.extend(feed(
            &mut decoder,
            "content_block_start",
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
        ));
        events.extend(feed(&mut decoder, "content_block_delta", r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"好的"}}"#));
        events.extend(feed(
            &mut decoder,
            "content_block_stop",
            r#"{"type":"content_block_stop","index":0}"#,
        ));
        events.extend(feed(&mut decoder, "content_block_start", r#"{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_1","name":"write_file","input":{}}}"#));
        events.extend(feed(&mut decoder, "content_block_delta", r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a"}}"#));
        events.extend(feed(&mut decoder, "content_block_delta", r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":".txt\",\"content\":\"hi\"}"}}"#));
        events.extend(feed(
            &mut decoder,
            "content_block_stop",
            r#"{"type":"content_block_stop","index":1}"#,
        ));
        events.extend(feed(&mut decoder, "message_delta", r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":15}}"#));
        events.extend(feed(
            &mut decoder,
            "message_stop",
            r#"{"type":"message_stop"}"#,
        ));

        assert_eq!(events[0], StreamEvent::TextDelta("好的".to_string()));
        assert_eq!(
            events[4],
            StreamEvent::ToolCallComplete {
                index: 1,
                id: "toolu_1".into(),
                name: "write_file".into(),
                arguments: r#"{"path":"a.txt","content":"hi"}"#.into(),
            }
        );
        assert_eq!(
            events[5],
            StreamEvent::Usage {
                input_tokens: 20,
                output_tokens: 15,
                cached_input_tokens: 0,
                cache_creation_input_tokens: 0,
            }
        );
        assert_eq!(
            events[6],
            StreamEvent::Done {
                stop_reason: Some("tool_use".into())
            }
        );
        assert!(decoder.finish().is_empty());
    }

    #[test]
    fn test_anthropic_decoder_error_event_is_chinese_and_fatal() {
        let mut decoder = AnthropicDecoder::new();
        let events = feed(
            &mut decoder,
            "error",
            r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
        );
        assert!(
            matches!(&events[0], StreamEvent::Error { message, retryable: true, error_class: Some(ModelErrorClass::ServerError) } if message.contains("Anthropic 接口返回错误") && message.contains("overloaded_error"))
        );
        assert!(decoder.finish().is_empty());
    }

    #[test]
    fn test_build_request_body_groups_tool_results_and_encodes_tools() {
        let request = ChatRequest {
            system: "系统提示".into(),
            messages: vec![
                ChatMessage::user("帮我写文件"),
                ChatMessage::assistant(
                    "马上处理",
                    vec![
                        ToolCall {
                            id: "toolu_1".into(),
                            name: "write_file".into(),
                            arguments: r#"{"path":"a.txt","content":"x"}"#.into(),
                        },
                        ToolCall {
                            id: "toolu_2".into(),
                            name: "read_file".into(),
                            arguments: r#"{"path":"a.txt"}"#.into(),
                        },
                    ],
                ),
                ChatMessage::tool_result("toolu_1", "已写入", false),
                ChatMessage::tool_result("toolu_2", r#"{"ok":false}"#, true),
                ChatMessage::user("继续"),
            ],
            tools: vec![ToolDefinition {
                name: "read_file".into(),
                description: "读取文件".into(),
                parameters: json!({"type": "object"}),
            }],
            max_output_tokens: 2048,
            tool_choice: Some(crate::provider::ToolChoice {
                name: "read_file".into(),
            }),
        };
        let body = build_request_body("claude-test", &request);
        assert_eq!(body["max_tokens"], 2048);
        assert_eq!(body["system"], "系统提示");
        assert_eq!(body["messages"][1]["content"][1]["type"], "tool_use");
        assert_eq!(body["messages"][1]["content"][1]["input"]["path"], "a.txt");
        assert_eq!(body["messages"][2]["role"], "user");
        assert_eq!(body["messages"][2]["content"].as_array().unwrap().len(), 2);
        assert_eq!(body["messages"][2]["content"][1]["is_error"], true);
        assert_eq!(body["messages"][3]["role"], "user");
        assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
        assert_eq!(body["tool_choice"]["type"], "tool");
        assert_eq!(body["tool_choice"]["name"], "read_file");
        assert_eq!(
            endpoint_url("https://api.anthropic.com/v1/"),
            "https://api.anthropic.com/v1/messages"
        );
    }

    #[test]
    fn test_anthropic_decoder_normalizes_cached_tokens() {
        let mut decoder = AnthropicDecoder::new();
        let mut events = Vec::new();
        events.extend(feed(
            &mut decoder,
            "message_start",
            r#"{"type":"message_start","message":{"usage":{"input_tokens":20,"cache_read_input_tokens":100,"cache_creation_input_tokens":30,"output_tokens":1}}}"#,
        ));
        events.extend(feed(
            &mut decoder,
            "message_delta",
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":15}}"#,
        ));
        events.extend(feed(
            &mut decoder,
            "message_stop",
            r#"{"type":"message_stop"}"#,
        ));
        assert!(events.contains(&StreamEvent::Usage {
            input_tokens: 150,
            output_tokens: 15,
            cached_input_tokens: 100,
            cache_creation_input_tokens: 30,
        }));
    }
}
