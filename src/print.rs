//! `--print` 非交互模式：模型文本实时写到 stdout，工具与状态信息写到 stderr。

use std::io::{self, Write};
use std::sync::Mutex;

use tokio_util::sync::CancellationToken;

use crate::agent::{Agent, SingleAgent};
use crate::error::AppResult;
use crate::event::{AgentEvent, EventSink, FinishReason};
use crate::util::single_line_preview;

struct PrintState {
    at_line_start: bool,
}

/// 面向脚本的输出事件接收器：stdout 只包含模型文本，其余信息走 stderr。
pub struct PrintSink {
    state: Mutex<PrintState>,
}

impl PrintSink {
    /// 创建输出接收器
    pub fn new() -> Self {
        Self {
            state: Mutex::new(PrintState {
                at_line_start: true,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PrintState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write_text(&self, text: &str) {
        let mut state = self.lock();
        let mut stdout = io::stdout().lock();
        let _ = stdout.write_all(text.as_bytes());
        let _ = stdout.flush();
        state.at_line_start = text.ends_with('\n');
    }

    fn ensure_newline(&self) {
        let mut state = self.lock();
        if !state.at_line_start {
            let mut stdout = io::stdout().lock();
            let _ = stdout.write_all(b"\n");
            let _ = stdout.flush();
            state.at_line_start = true;
        }
    }
}

impl Default for PrintSink {
    fn default() -> Self {
        Self::new()
    }
}

impl EventSink for PrintSink {
    fn emit(&self, event: AgentEvent) {
        match event {
            AgentEvent::TextDelta(text) => self.write_text(&text),
            AgentEvent::ToolCallStarted { name, summary, .. } => {
                self.ensure_newline();
                eprintln!("[工具] {name}：{summary}");
            }
            AgentEvent::ToolResult {
                name,
                content,
                is_error,
                ..
            } => {
                let tag = if is_error {
                    "工具失败"
                } else {
                    "工具完成"
                };
                eprintln!("[{tag}] {name}：{}", single_line_preview(&content, 200));
            }
            AgentEvent::Error { message } => {
                self.ensure_newline();
                eprintln!("[错误] {message}");
            }
            AgentEvent::TurnFinished(outcome) => {
                self.ensure_newline();
                if outcome.reason != FinishReason::Completed
                    && outcome.reason != FinishReason::Error
                {
                    eprintln!("[结束] {}", outcome.reason.label_zh());
                }
            }
            AgentEvent::ContextCompactionStarted { before_tokens, .. } => {
                self.ensure_newline();
                eprintln!("[上下文] 开始压缩历史（当前约 {before_tokens} token）");
            }
            AgentEvent::ContextCompactionFinished {
                degraded, reason, ..
            } => {
                self.ensure_newline();
                let suffix = if degraded {
                    format!("（降级：{}）", reason.as_deref().unwrap_or("确定性回退"))
                } else {
                    String::new()
                };
                eprintln!("[上下文] 历史压缩完成{suffix}");
            }
            AgentEvent::ToolOutputSpilled {
                output_id,
                tool,
                bytes,
                ..
            } => {
                self.ensure_newline();
                eprintln!("[工具] {tool} 输出已落盘：{output_id}（{bytes} 字节）");
            }
            AgentEvent::UserMessage { .. }
            | AgentEvent::TurnStarted { .. }
            | AgentEvent::ApprovalRequested { .. }
            | AgentEvent::ApprovalResolved { .. }
            | AgentEvent::Usage { .. } => {}
        }
    }
}

/// 执行一次非交互请求，返回进程退出码（0 成功、1 出错、2 触发保护上限、130 取消）。
pub async fn run_print(agent: &mut SingleAgent, prompt: String) -> AppResult<i32> {
    let cancel = CancellationToken::new();
    let signal_token = cancel.clone();
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal_token.cancel();
        }
    });
    let sink = PrintSink::new();
    let outcome = agent.run_turn(&prompt, cancel, &sink).await;
    signal_task.abort();
    sink.ensure_newline();
    Ok(match outcome.reason {
        FinishReason::Completed => 0,
        FinishReason::Cancelled => 130,
        FinishReason::MaxTurns | FinishReason::TokenBudgetExceeded => 2,
        FinishReason::Error => 1,
    })
}
