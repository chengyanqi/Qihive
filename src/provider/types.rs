//! Provider 层的统一数据结构：消息、工具定义、流式事件与用量。

use clap::ValueEnum;
use serde::{Deserialize, Serialize};

/// 支持的模型服务协议类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ProviderKind {
    /// OpenAI 兼容协议（POST {base_url}/chat/completions）
    #[value(name = "openai")]
    OpenAi,
    /// Anthropic Messages API（POST {base_url}/messages）
    #[value(name = "anthropic")]
    Anthropic,
}

impl ProviderKind {
    /// 配置文件、命令行、状态栏使用的名称
    pub fn label(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
        }
    }

    /// 默认模型名
    pub fn default_model(self) -> &'static str {
        match self {
            Self::OpenAi => "gpt-4.1-mini",
            Self::Anthropic => "claude-sonnet-4-5",
        }
    }

    /// 默认 Base URL（均包含版本前缀，具体端点在此基础上追加）
    pub fn default_base_url(self) -> &'static str {
        match self {
            Self::OpenAi => "https://api.openai.com/v1",
            Self::Anthropic => "https://api.anthropic.com/v1",
        }
    }

    /// 解析字符串形式的 provider 名称
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "openai" => Some(Self::OpenAi),
            "anthropic" => Some(Self::Anthropic),
            _ => None,
        }
    }
}

/// 对话消息角色
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    User,
    Assistant,
    Tool,
}

/// 统一对话消息。系统提示词单独传递，不放在消息列表中。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: Role,
    #[serde(default)]
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCall>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_error: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl ChatMessage {
    /// 构造用户消息
    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
            is_error: false,
        }
    }

    /// 构造助手消息（可同时包含文本与工具调用）
    pub fn assistant(content: impl Into<String>, tool_calls: Vec<ToolCall>) -> Self {
        Self {
            role: Role::Assistant,
            content: content.into(),
            tool_calls,
            tool_call_id: None,
            is_error: false,
        }
    }

    /// 构造工具结果消息
    pub fn tool_result(
        call_id: impl Into<String>,
        content: impl Into<String>,
        is_error: bool,
    ) -> Self {
        Self {
            role: Role::Tool,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: Some(call_id.into()),
            is_error,
        }
    }
}

/// 聚合完成的一次工具调用
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// JSON 字符串形式的参数（与模型协议保持一致）
    pub arguments: String,
}

/// 暴露给模型的工具定义
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    /// JSON Schema 形式的参数定义
    pub parameters: serde_json::Value,
}

/// 一次响应的 token 用量快照
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// 输入 token 总量（含命中缓存的部分）
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// 命中缓存读取的输入 token（M2.0）
    #[serde(default)]
    pub cached_input_tokens: u64,
    /// 写入缓存的输入 token（Anthropic cache_creation_input_tokens；M2.0）
    #[serde(default)]
    pub cache_creation_input_tokens: u64,
}

impl Usage {
    /// 输入 + 输出总量
    pub fn total(&self) -> u64 {
        self.input_tokens + self.output_tokens
    }

    /// 未命中缓存的输入 token
    pub fn uncached_input_tokens(&self) -> u64 {
        self.input_tokens.saturating_sub(self.cached_input_tokens)
    }
}

/// Provider 调用错误的统一分类（M2.0 基础；重试/降级策略在 M2.3 使用）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelErrorClass {
    /// 401/403：密钥或权限错误
    Auth,
    /// 429：限流
    RateLimit,
    /// 请求超时
    Timeout,
    /// 连接失败、DNS/TLS 或流中断
    Network,
    /// 5xx 服务端错误
    ServerError,
    /// 400/422 参数错误（非上下文超限）
    InvalidRequest,
    /// 上下文长度超限
    ContextOverflow,
    /// 模型不存在（404 或 model not found）
    ModelNotFound,
    /// 流式响应空闲超时
    StreamIdleTimeout,
    /// 用户取消
    Cancelled,
    /// 其他错误
    Other,
}

impl ModelErrorClass {
    /// 根据 HTTP 状态码与响应体分类
    pub fn classify_status(status: u16, body: &str) -> Self {
        let lower = body.to_ascii_lowercase();
        match status {
            401 | 403 => Self::Auth,
            429 => Self::RateLimit,
            408 => Self::Timeout,
            404 => {
                if lower.contains("model") {
                    Self::ModelNotFound
                } else {
                    Self::InvalidRequest
                }
            }
            400 | 422 => {
                if is_context_overflow_text(&lower) {
                    Self::ContextOverflow
                } else if lower.contains("model") && lower.contains("not found") {
                    Self::ModelNotFound
                } else {
                    Self::InvalidRequest
                }
            }
            500..=599 => Self::ServerError,
            _ => Self::Other,
        }
    }

    /// 根据错误文本（服务端 error 对象或传输错误）分类
    pub fn classify_message(message: &str) -> Self {
        let lower = message.to_ascii_lowercase();
        if is_context_overflow_text(&lower) {
            return Self::ContextOverflow;
        }
        if lower.contains("rate limit")
            || lower.contains("rate_limit")
            || lower.contains("too many requests")
            || lower.contains("429")
        {
            return Self::RateLimit;
        }
        if lower.contains("unauthorized")
            || lower.contains("invalid api key")
            || lower.contains("authentication")
            || lower.contains("permission denied")
            || lower.contains("401")
            || lower.contains("403")
        {
            return Self::Auth;
        }
        if lower.contains("model") && lower.contains("not found") {
            return Self::ModelNotFound;
        }
        if lower.contains("overloaded")
            || lower.contains("api_error")
            || lower.contains("internal server error")
            || lower.contains("service unavailable")
            || lower.contains("502")
            || lower.contains("503")
            || lower.contains("504")
        {
            return Self::ServerError;
        }
        if lower.contains("timeout") || lower.contains("timed out") {
            return Self::Timeout;
        }
        if lower.contains("connection")
            || lower.contains("network")
            || lower.contains("stream interrupted")
            || lower.contains("流中断")
            || lower.contains("连接")
        {
            return Self::Network;
        }
        Self::Other
    }

    /// 是否属于可重试错误（M2.3 完整重试策略会在此基础上叠加退避与降级）
    pub fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimit
                | Self::Timeout
                | Self::Network
                | Self::ServerError
                | Self::StreamIdleTimeout
        )
    }

    /// 中文分类名（用于日志/报告）
    pub fn label(self) -> &'static str {
        match self {
            Self::Auth => "鉴权失败",
            Self::RateLimit => "限流",
            Self::Timeout => "超时",
            Self::Network => "网络错误",
            Self::ServerError => "服务端错误",
            Self::InvalidRequest => "请求参数错误",
            Self::ContextOverflow => "上下文超限",
            Self::ModelNotFound => "模型不存在",
            Self::StreamIdleTimeout => "流式空闲超时",
            Self::Cancelled => "已取消",
            Self::Other => "其他错误",
        }
    }
}

fn is_context_overflow_text(lower: &str) -> bool {
    lower.contains("context length")
        || lower.contains("context_length_exceeded")
        || lower.contains("maximum context")
        || lower.contains("too many tokens")
        || lower.contains("prompt is too long")
        || lower.contains("input is too long")
        || lower.contains("context window")
        || lower.contains("超出上下文")
}

/// 强制模型调用指定工具的指令（M1 Planner 结构化输出使用）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolChoice {
    /// 必须调用的工具名
    pub name: String,
}

/// 发给 Provider 的一次流式请求
#[derive(Debug, Clone)]
pub struct ChatRequest {
    /// 系统提示词
    pub system: String,
    /// 历史消息（不含系统提示词）
    pub messages: Vec<ChatMessage>,
    /// 可用工具
    pub tools: Vec<ToolDefinition>,
    /// 单次回复最大输出 token（Anthropic 必填）
    pub max_output_tokens: u32,
    /// 可选的强制工具调用指令
    pub tool_choice: Option<ToolChoice>,
}

/// Provider 层统一流式事件
#[derive(Debug, Clone, PartialEq)]
pub enum StreamEvent {
    /// 文本增量
    TextDelta(String),
    /// 工具调用增量（id/name/arguments 均可能只出现一部分）
    ToolCallDelta {
        index: usize,
        id: Option<String>,
        name: Option<String>,
        arguments_delta: String,
    },
    /// 工具调用聚合完成
    ToolCallComplete {
        index: usize,
        id: String,
        name: String,
        arguments: String,
    },
    /// 当前响应累计 token 用量快照（最后一个为准）
    Usage {
        input_tokens: u64,
        output_tokens: u64,
        /// 命中缓存的输入 token（M2.0）
        cached_input_tokens: u64,
        /// 写入缓存的输入 token（M2.0）
        cache_creation_input_tokens: u64,
    },
    /// 流正常结束
    Done { stop_reason: Option<String> },
    /// 流内错误或中断（错误信息为中文）
    Error {
        message: String,
        retryable: bool,
        /// 错误分类（M2.0 可选字段；旧构造可为 None）
        error_class: Option<ModelErrorClass>,
    },
}

impl StreamEvent {
    /// 是否是可展示给用户的内容事件（用于判断流式重试是否会重复输出）
    pub fn is_content(&self) -> bool {
        match self {
            Self::TextDelta(text) => !text.is_empty(),
            Self::ToolCallDelta { .. } | Self::ToolCallComplete { .. } => true,
            Self::Usage { .. } | Self::Done { .. } | Self::Error { .. } => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_model_error_class_classify_status_and_message() {
        assert_eq!(
            ModelErrorClass::classify_status(401, ""),
            ModelErrorClass::Auth
        );
        assert_eq!(
            ModelErrorClass::classify_status(429, ""),
            ModelErrorClass::RateLimit
        );
        assert_eq!(
            ModelErrorClass::classify_status(503, "service unavailable"),
            ModelErrorClass::ServerError
        );
        assert_eq!(
            ModelErrorClass::classify_status(400, "maximum context length exceeded"),
            ModelErrorClass::ContextOverflow
        );
        assert_eq!(
            ModelErrorClass::classify_status(404, "model not found"),
            ModelErrorClass::ModelNotFound
        );
        assert_eq!(
            ModelErrorClass::classify_status(400, "invalid parameter"),
            ModelErrorClass::InvalidRequest
        );
        assert_eq!(
            ModelErrorClass::classify_message("rate_limit_error: too many requests"),
            ModelErrorClass::RateLimit
        );
        assert_eq!(
            ModelErrorClass::classify_message("prompt is too long"),
            ModelErrorClass::ContextOverflow
        );
        assert!(ModelErrorClass::RateLimit.is_retryable());
        assert!(!ModelErrorClass::Auth.is_retryable());
        assert!(!ModelErrorClass::ContextOverflow.is_retryable());
    }

    #[test]
    fn test_usage_cached_fields_and_uncached_calculation() {
        let usage = Usage {
            input_tokens: 100,
            output_tokens: 20,
            cached_input_tokens: 40,
            cache_creation_input_tokens: 10,
        };
        assert_eq!(usage.total(), 120);
        assert_eq!(usage.uncached_input_tokens(), 60);
        let decoded: Usage =
            serde_json::from_str(r#"{"input_tokens":5,"output_tokens":3}"#).unwrap();
        assert_eq!(decoded.cached_input_tokens, 0);
        assert_eq!(decoded.cache_creation_input_tokens, 0);
    }
}
