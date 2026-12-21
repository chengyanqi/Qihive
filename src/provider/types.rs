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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl Usage {
    /// 输入 + 输出总量
    pub fn total(&self) -> u64 {
        self.input_tokens + self.output_tokens
    }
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
    },
    /// 流正常结束
    Done { stop_reason: Option<String> },
    /// 流内错误或中断（错误信息为中文）
    Error { message: String, retryable: bool },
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
