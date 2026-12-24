//! Agent 对外事件定义与事件接收器（EventSink）。
//!
//! TUI、`--print` 输出、测试与未来的集群调度器都通过这组事件观察 Agent 运行，
//! 不需要了解 Provider 或工具的内部细节。

use serde::{Deserialize, Serialize};

use crate::provider::Usage;

/// 一轮用户请求的结束原因
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    /// 模型不再调用工具，正常结束
    Completed,
    /// 达到最大模型调用轮数
    MaxTurns,
    /// 达到 token 预算上限
    TokenBudgetExceeded,
    /// 用户取消（Ctrl+C / Esc）
    Cancelled,
    /// 模型、网络或持久化错误
    Error,
}

impl FinishReason {
    /// 面向用户的中文说明
    pub fn label_zh(self) -> &'static str {
        match self {
            Self::Completed => "已完成",
            Self::MaxTurns => "已达到最大轮数限制，提前结束",
            Self::TokenBudgetExceeded => "已达到 token 预算上限，提前结束",
            Self::Cancelled => "已取消当前生成",
            Self::Error => "执行出错",
        }
    }
}

/// `run_turn` 的最终结果
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentOutcome {
    pub reason: FinishReason,
    /// 本轮消耗的模型调用次数
    pub turns: u32,
    /// 最后一次模型输出的完整文本
    pub assistant_text: String,
    /// 会话累计输入 token
    pub input_tokens: u64,
    /// 会话累计输出 token
    pub output_tokens: u64,
    /// 错误详情（仅 reason == Error 时存在）
    pub error: Option<String>,
}

impl AgentOutcome {
    /// 会话累计 token 总量
    pub fn total_tokens(&self) -> u64 {
        self.input_tokens + self.output_tokens
    }
}

/// Agent 运行期间产生的事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AgentEvent {
    /// 收到用户输入
    UserMessage { content: String },
    /// 开始一次模型调用
    TurnStarted { turn: u32 },
    /// 模型文本增量（实时）
    TextDelta(String),
    /// 开始处理一次工具调用
    ToolCallStarted {
        id: String,
        name: String,
        arguments: String,
        summary: String,
        read_only: bool,
    },
    /// 请求用户确认危险工具（TUI 弹出确认框）
    ApprovalRequested {
        request_id: String,
        call_id: String,
        tool: String,
        summary: String,
    },
    /// 用户确认结果（允许 / 拒绝 / 本会话全部允许）
    ApprovalResolved {
        request_id: String,
        call_id: String,
        allowed: bool,
        remember: bool,
    },
    /// 工具执行完成（含被拒绝、被取消的合成结果）
    ToolResult {
        id: String,
        name: String,
        content: String,
        is_error: bool,
    },
    /// 本轮模型响应的 token 用量与累计用量
    Usage {
        input_tokens: u64,
        output_tokens: u64,
        /// 本轮命中缓存的输入 token（M2.0）
        #[serde(default)]
        cached_input_tokens: u64,
        /// 本轮写入缓存的输入 token（M2.0）
        #[serde(default)]
        cache_creation_input_tokens: u64,
        total_input_tokens: u64,
        total_output_tokens: u64,
    },
    /// 上下文压缩开始（M2.1）
    ContextCompactionStarted {
        #[serde(default)]
        task_id: Option<String>,
        trigger_ratio: f32,
        before_tokens: u64,
        available_window: u64,
    },
    /// 上下文压缩完成（M2.1）
    ContextCompactionFinished {
        #[serde(default)]
        task_id: Option<String>,
        checkpoint_id: String,
        strategy: crate::context::CompactionStrategy,
        before_tokens: u64,
        after_tokens: u64,
        summarized_messages: usize,
        degraded: bool,
        reason: Option<String>,
        tokens_used: u64,
        duration_ms: u64,
        #[serde(default)]
        input_tokens: u64,
        #[serde(default)]
        output_tokens: u64,
    },
    /// 工具大输出已落盘并替换为预览信封（M2.1）
    ToolOutputSpilled {
        #[serde(default)]
        task_id: Option<String>,
        output_id: String,
        tool: String,
        bytes: u64,
        preview_chars: usize,
    },
    /// 本轮出现错误（中文提示）
    Error { message: String },
    /// 本轮结束（无论成功、取消或出错都会触发一次）
    TurnFinished(AgentOutcome),
}

/// 事件接收器抽象。M1 集群调度器可实现该 trait 把子 Agent 事件汇聚到事件总线。
pub trait EventSink: Send + Sync {
    /// 同步投递一个事件；实现应尽量非阻塞（例如写入无界 channel）
    fn emit(&self, event: AgentEvent);
}

impl<F> EventSink for F
where
    F: Fn(AgentEvent) + Send + Sync,
{
    fn emit(&self, event: AgentEvent) {
        self(event);
    }
}

/// 从累计用量构造 `AgentEvent::Usage` 的便捷函数
pub fn usage_event(turn_usage: Usage, total_input: u64, total_output: u64) -> AgentEvent {
    AgentEvent::Usage {
        input_tokens: turn_usage.input_tokens,
        output_tokens: turn_usage.output_tokens,
        cached_input_tokens: turn_usage.cached_input_tokens,
        cache_creation_input_tokens: turn_usage.cache_creation_input_tokens,
        total_input_tokens: total_input,
        total_output_tokens: total_output,
    }
}
