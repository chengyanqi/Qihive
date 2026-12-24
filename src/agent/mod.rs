//! Agent 抽象与 M0 单 Agent 循环实现。
//!
//! 流程：用户输入入历史 → 流式调用模型（文本实时回调）→ 聚合工具调用 →
//! 权限确认 → 执行工具并回填结果 → 继续推理，直到模型不再调用工具。
//! 支持取消、最大轮数、token 预算，以及工具调用中途取消时的历史完整性修复。

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use futures_util::StreamExt;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::context::ContextEngine;
use crate::event::{usage_event, AgentEvent, AgentOutcome, EventSink, FinishReason};
use crate::provider::{
    ChatMessage, ChatRequest, Provider, ProviderStream, StreamEvent, ToolCall, Usage,
};
use crate::security::{AuditLogger, PermissionDecisionKind, PermissionTier};
use crate::session::Session;
use crate::tools::{ToolContext, ToolOutput, ToolRegistry};

/// 用户对一次工具确认请求的决定
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDecision {
    /// 仅允许本次调用
    Allow,
    /// 拒绝本次调用
    Deny,
    /// 允许本次调用，且本会话后续危险工具不再询问
    AllowSession,
}

/// 待确认请求表：Agent 注册请求并等待结果，TUI 调用 `resolve` 返回用户选择。
#[derive(Clone, Default)]
pub struct ApprovalHandle {
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<ApprovalDecision>>>>,
}

impl ApprovalHandle {
    /// 创建空句柄
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, oneshot::Sender<ApprovalDecision>>> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn register(&self, request_id: &str) -> oneshot::Receiver<ApprovalDecision> {
        let (sender, receiver) = oneshot::channel();
        self.lock().insert(request_id.to_string(), sender);
        receiver
    }

    /// 返回用户决定；若请求不存在或已被取消则返回 false。
    pub fn resolve(&self, request_id: &str, decision: ApprovalDecision) -> bool {
        let sender = self.lock().remove(request_id);
        match sender {
            Some(sender) => sender.send(decision).is_ok(),
            None => false,
        }
    }

    fn remove(&self, request_id: &str) {
        self.lock().remove(request_id);
    }
}

/// 工具权限模式
#[derive(Clone)]
pub enum PermissionMode {
    /// `--yolo`：自动批准所有工具
    Auto,
    /// 非交互默认：拒绝需要确认的工具（不会挂起）
    Deny,
    /// TUI 交互确认：通过 `ApprovalHandle` 等待用户按键
    Ask(ApprovalHandle),
}

/// Agent 配置
#[derive(Debug, Clone)]
pub struct AgentConfig {
    pub system_prompt: String,
    pub max_turns: u32,
    pub max_token_budget: u64,
    pub max_output_tokens: u32,
    /// 工作目录根路径（已规范化）
    pub root: PathBuf,
    /// 状态展示用的协议名称
    pub provider_label: String,
    /// 状态展示用的模型名
    pub model: String,
}

/// 单 Agent 抽象。M1 的集群 Worker 可以复用该 trait 包装不同的执行策略。
#[async_trait]
pub trait Agent: Send {
    /// 执行一轮用户请求，直到模型给出最终答复、被取消或触发保护上限。
    async fn run_turn(
        &mut self,
        prompt: &str,
        cancel: CancellationToken,
        sink: &dyn EventSink,
    ) -> AgentOutcome;

    /// 当前对话历史
    fn history(&self) -> &[ChatMessage];

    /// 当前会话累计用量
    fn total_usage(&self) -> Usage;

    /// 模型名
    fn model(&self) -> &str;

    /// 协议名称
    fn provider_label(&self) -> &str;
}

/// M0 单 Agent 实现
pub struct SingleAgent {
    provider: Arc<dyn Provider>,
    tools: Arc<ToolRegistry>,
    config: AgentConfig,
    history: Vec<ChatMessage>,
    session: Option<Session>,
    permission: PermissionMode,
    session_auto_approve: bool,
    total_input_tokens: u64,
    total_output_tokens: u64,
    approval_counter: u64,
    audit: Option<Arc<AuditLogger>>,
    /// 上下文引擎（M2.1；legacy/未注入时不启用投影、压缩与落盘）
    context_engine: Option<Arc<ContextEngine>>,
}

#[derive(Default)]
struct TurnResult {
    text: String,
    calls: Vec<ToolCall>,
    usage: Option<Usage>,
    error: Option<String>,
    cancelled: bool,
}

#[derive(Default)]
struct RunStats {
    turns: u32,
    last_text: String,
}

enum PermissionCheck {
    Allowed,
    Denied(String),
}

impl SingleAgent {
    /// 创建单 Agent
    pub fn new(
        provider: Arc<dyn Provider>,
        tools: Arc<ToolRegistry>,
        config: AgentConfig,
        permission: PermissionMode,
    ) -> Self {
        Self {
            provider,
            tools,
            config,
            history: Vec::new(),
            session: None,
            permission,
            session_auto_approve: false,
            total_input_tokens: 0,
            total_output_tokens: 0,
            approval_counter: 0,
            audit: None,
            context_engine: None,
        }
    }

    /// 注入审计日志写入器（M2.0）
    pub fn with_audit(mut self, audit: Arc<AuditLogger>) -> Self {
        self.audit = Some(audit);
        self
    }

    /// 注入上下文引擎（M2.1）
    pub fn with_context_engine(mut self, engine: Arc<ContextEngine>) -> Self {
        self.context_engine = Some(engine);
        self
    }

    /// 绑定会话并从会话中恢复历史、累计用量（用于新建空会话或 `--resume`）。
    pub fn with_session(mut self, session: Session) -> Self {
        self.total_input_tokens = session.input_tokens;
        self.total_output_tokens = session.output_tokens;
        self.history = session.messages.clone();
        self.session = Some(session);
        self
    }

    /// 配置引用
    pub fn config(&self) -> &AgentConfig {
        &self.config
    }

    fn budget_exhausted(&self) -> bool {
        self.total_input_tokens
            .saturating_add(self.total_output_tokens)
            >= self.config.max_token_budget
    }

    fn build_request_with_messages(&self, messages: Vec<ChatMessage>) -> ChatRequest {
        ChatRequest {
            system: self.config.system_prompt.clone(),
            messages,
            tools: self.tools.definitions(),
            max_output_tokens: self.config.max_output_tokens,
            tool_choice: None,
        }
    }

    async fn project_request_messages(
        &mut self,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
    ) -> Result<(Vec<ChatMessage>, u64), String> {
        let Some(engine) = self.context_engine.clone() else {
            return Ok((self.history.clone(), 0));
        };
        if let Some(session) = &self.session {
            engine.set_session_id(session.id().to_string());
            if engine.latest_checkpoint().is_none() {
                if let Some(checkpoint) = session.latest_checkpoint() {
                    engine.restore_checkpoint(Some(checkpoint.clone()), self.history.len());
                }
            }
        }
        let tools = self.tools.definitions();
        let outcome = engine
            .project_for_request(
                &self.history,
                &self.config.system_prompt,
                &tools,
                self.config.max_output_tokens,
                self.budget_exhausted(),
                cancel,
                sink,
            )
            .await;
        for checkpoint in &outcome.checkpoints {
            if let Some(session) = &mut self.session {
                if let Err(err) = session.append_compaction(checkpoint) {
                    sink.emit(AgentEvent::Error {
                        message: format!("写入压缩检查点事件失败：{err}"),
                    });
                }
            }
        }
        if let Some(overflow) = outcome.overflow {
            return Err(overflow.message);
        }
        Ok((outcome.messages, outcome.estimated_tokens))
    }

    fn spill_store(&self) -> Option<Arc<crate::context::OutputSpillStore>> {
        self.context_engine
            .as_ref()
            .and_then(|engine| engine.spill_store().cloned())
    }

    /// 大工具输出落盘并替换为预览信封（短输出保持原格式）
    fn maybe_spill_tool_output(
        &self,
        call: &ToolCall,
        mut output: ToolOutput,
        before_count: usize,
        sink: &dyn EventSink,
    ) -> ToolOutput {
        let Some(store) = self.spill_store() else {
            return output;
        };
        let Some(engine) = &self.context_engine else {
            return output;
        };
        let task_id = engine.task_id().map(str::to_string);
        let all_records = store.records();
        let new_records: Vec<_> = if all_records.len() > before_count {
            all_records
                .iter()
                .skip(before_count)
                .cloned()
                .collect::<Vec<_>>()
        } else {
            all_records
                .iter()
                .filter(|record| record.call_id.as_deref() == Some(call.id.as_str()))
                .cloned()
                .collect()
        };
        if !new_records.is_empty() {
            let mut envelopes = Vec::new();
            for record in &new_records {
                store.annotate_record(
                    &record.output_id,
                    &call.name,
                    task_id.as_deref(),
                    Some(&call.id),
                );
                let updated = store
                    .get_record(&record.output_id)
                    .unwrap_or_else(|| record.clone());
                envelopes.push(crate::context::OutputSpillStore::envelope(
                    &updated, &call.name,
                ));
                sink.emit(AgentEvent::ToolOutputSpilled {
                    task_id: task_id.clone(),
                    output_id: updated.output_id.clone(),
                    tool: call.name.clone(),
                    bytes: updated.bytes,
                    preview_chars: store.config().preview_chars,
                });
            }
            output.content = envelopes.join("\n\n");
            return output;
        }
        let threshold = store.config().threshold_bytes;
        if threshold == 0 || output.content.len() <= threshold {
            return output;
        }
        match store.spill_text_with_meta(
            "stdout",
            &output.content,
            &call.name,
            task_id.as_deref(),
            Some(&call.id),
        ) {
            Ok(Some(record)) => {
                output.content = crate::context::OutputSpillStore::envelope(&record, &call.name);
                sink.emit(AgentEvent::ToolOutputSpilled {
                    task_id,
                    output_id: record.output_id,
                    tool: call.name.clone(),
                    bytes: record.bytes,
                    preview_chars: store.config().preview_chars,
                });
            }
            Ok(None) => {}
            Err(err) => {
                sink.emit(AgentEvent::Error {
                    message: format!("工具输出落盘失败，已回退截断输出：{err}"),
                });
                output.content = crate::util::truncate_chars(&output.content, 16_000);
            }
        }
        output
    }

    fn push_message(&mut self, message: ChatMessage) -> Result<(), String> {
        if let Some(session) = &mut self.session {
            session
                .append_message(&message)
                .map_err(|err| err.to_string())?;
        }
        self.history.push(message);
        Ok(())
    }

    fn apply_usage(&mut self, usage: Usage, sink: &dyn EventSink) -> Result<(), String> {
        self.total_input_tokens = self.total_input_tokens.saturating_add(usage.input_tokens);
        self.total_output_tokens = self.total_output_tokens.saturating_add(usage.output_tokens);
        sink.emit(usage_event(
            usage,
            self.total_input_tokens,
            self.total_output_tokens,
        ));
        if let Some(session) = &mut self.session {
            session
                .append_usage(self.total_input_tokens, self.total_output_tokens)
                .map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    fn error_outcome(
        &self,
        sink: &dyn EventSink,
        turns: u32,
        last_text: Option<String>,
        error: String,
    ) -> AgentOutcome {
        sink.emit(AgentEvent::Error {
            message: error.clone(),
        });
        AgentOutcome {
            reason: FinishReason::Error,
            turns,
            assistant_text: last_text.unwrap_or_default(),
            input_tokens: self.total_input_tokens,
            output_tokens: self.total_output_tokens,
            error: Some(error),
        }
    }

    async fn run_turn_core(
        &mut self,
        prompt: &str,
        cancel: CancellationToken,
        sink: &dyn EventSink,
    ) -> AgentOutcome {
        let trimmed = prompt.trim();
        if trimmed.is_empty() {
            return self.error_outcome(sink, 0, None, "提示词不能为空".to_string());
        }
        sink.emit(AgentEvent::UserMessage {
            content: trimmed.to_string(),
        });
        if let Err(error) = self.push_message(ChatMessage::user(trimmed)) {
            return self.error_outcome(sink, 0, None, error);
        }
        let mut stats = RunStats::default();
        match self.run_loop(&cancel, sink, &mut stats).await {
            Ok(reason) => AgentOutcome {
                reason,
                turns: stats.turns,
                assistant_text: stats.last_text,
                input_tokens: self.total_input_tokens,
                output_tokens: self.total_output_tokens,
                error: None,
            },
            Err(error) => {
                let last_text = (!stats.last_text.is_empty()).then_some(stats.last_text);
                self.error_outcome(sink, stats.turns, last_text, error)
            }
        }
    }

    async fn run_loop(
        &mut self,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
        stats: &mut RunStats,
    ) -> Result<FinishReason, String> {
        loop {
            if cancel.is_cancelled() {
                return Ok(FinishReason::Cancelled);
            }
            if self.budget_exhausted() {
                return Ok(FinishReason::TokenBudgetExceeded);
            }
            if stats.turns >= self.config.max_turns {
                return Ok(FinishReason::MaxTurns);
            }
            stats.turns += 1;
            sink.emit(AgentEvent::TurnStarted { turn: stats.turns });
            let (request_messages, estimated_input_tokens) =
                self.project_request_messages(cancel, sink).await?;
            let stream = self
                .provider
                .stream_chat(self.build_request_with_messages(request_messages));
            let TurnResult {
                text,
                calls,
                usage,
                error,
                cancelled,
            } = consume_stream(stream, cancel, sink).await;
            if cancelled {
                return Ok(FinishReason::Cancelled);
            }
            if let Some(error) = error {
                return Err(error);
            }
            if let (Some(engine), Some(actual_usage)) = (&self.context_engine, &usage) {
                if estimated_input_tokens > 0 {
                    let _ = engine.calibrate(estimated_input_tokens, *actual_usage);
                }
            }
            self.apply_usage(usage.unwrap_or_default(), sink)?;
            let assistant = ChatMessage::assistant(text.clone(), calls.clone());
            if !assistant.content.is_empty() || !assistant.tool_calls.is_empty() {
                self.push_message(assistant)?;
            }
            stats.last_text = text;
            if calls.is_empty() {
                return Ok(FinishReason::Completed);
            }
            let mut pending: VecDeque<ToolCall> = calls.into();
            if self.budget_exhausted() {
                self.skip_remaining_calls(
                    &mut pending,
                    "budget_exceeded",
                    "已达到最大 token 预算限制，工具未执行",
                    sink,
                )?;
                return Ok(FinishReason::TokenBudgetExceeded);
            }
            if self
                .execute_pending_calls(&mut pending, cancel, sink)
                .await?
            {
                return Ok(FinishReason::Cancelled);
            }
        }
    }

    async fn execute_pending_calls(
        &mut self,
        pending: &mut VecDeque<ToolCall>,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
    ) -> Result<bool, String> {
        while let Some(call) = pending.pop_front() {
            if cancel.is_cancelled() {
                self.skip_single_call(&call, "cancelled", "用户取消了操作，工具未执行", sink)?;
                self.skip_remaining_calls(
                    pending,
                    "cancelled",
                    "用户取消了操作，工具未执行",
                    sink,
                )?;
                return Ok(true);
            }
            let before_count = self
                .spill_store()
                .map(|store| store.records().len())
                .unwrap_or(0);
            let output = self.run_tool_call(&call, cancel, sink).await;
            let output = self.maybe_spill_tool_output(&call, output, before_count, sink);
            self.push_tool_result(&call, output, sink)?;
            if cancel.is_cancelled() {
                self.skip_remaining_calls(
                    pending,
                    "cancelled",
                    "用户取消了操作，工具未执行",
                    sink,
                )?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn run_tool_call(
        &mut self,
        call: &ToolCall,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
    ) -> ToolOutput {
        let tool = self.tools.get(&call.name);
        let parsed_args = parse_args_object(&call.arguments);
        let read_only = tool.as_ref().map(|item| item.read_only()).unwrap_or(false);
        let summary = match (&tool, &parsed_args) {
            (Some(tool), Some(args)) => tool.approval_summary(args),
            (Some(_), None) => format!("{}（参数不是合法 JSON 对象）", call.name),
            (None, _) => format!("未知工具 {}", call.name),
        };
        sink.emit(AgentEvent::ToolCallStarted {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
            summary: summary.clone(),
            read_only,
        });
        // 未知工具、参数错误或只读工具都不需要确认，直接交给注册表处理
        let needs_approval = tool.is_some() && parsed_args.is_some() && !read_only;
        if needs_approval {
            if let PermissionCheck::Denied(message) = self
                .check_permission(&call.id, &call.name, &summary, cancel, sink)
                .await
            {
                if let Some(audit) = &self.audit {
                    let _ = audit.record_permission(
                        None,
                        &call.name,
                        tier_for_tool(&call.name, read_only),
                        &summary,
                        PermissionDecisionKind::Deny,
                        &message,
                        "permission_mode",
                    );
                }
                return ToolOutput::error("permission_denied", message);
            }
        }
        let mut ctx = ToolContext::new(self.config.root.clone(), cancel.clone());
        if let Some(audit) = &self.audit {
            ctx = ctx.with_audit(audit.clone());
        }
        if let Some(spill) = self.spill_store() {
            ctx = ctx.with_spill(spill);
        }
        self.tools.execute(&call.name, &call.arguments, &ctx).await
    }

    async fn check_permission(
        &mut self,
        call_id: &str,
        name: &str,
        summary: &str,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
    ) -> PermissionCheck {
        if self.session_auto_approve {
            return PermissionCheck::Allowed;
        }
        match self.permission.clone() {
            PermissionMode::Auto => PermissionCheck::Allowed,
            PermissionMode::Deny => PermissionCheck::Denied(format!(
                "当前为非交互拒绝模式：工具 `{name}` 需要用户确认后才能执行；如需自动执行请在启动时添加 --yolo。"
            )),
            PermissionMode::Ask(handle) => {
                self.ask_permission(handle, call_id, name, summary, cancel, sink)
                    .await
            }
        }
    }

    async fn ask_permission(
        &mut self,
        handle: ApprovalHandle,
        call_id: &str,
        name: &str,
        summary: &str,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
    ) -> PermissionCheck {
        self.approval_counter += 1;
        let request_id = format!("approval-{}", self.approval_counter);
        let receiver = handle.register(&request_id);
        sink.emit(AgentEvent::ApprovalRequested {
            request_id: request_id.clone(),
            call_id: call_id.to_string(),
            tool: name.to_string(),
            summary: summary.to_string(),
        });
        let decision = if cancel.is_cancelled() {
            handle.remove(&request_id);
            ApprovalDecision::Deny
        } else {
            let selected = tokio::select! {
                result = receiver => result.unwrap_or(ApprovalDecision::Deny),
                _ = cancel.cancelled() => {
                    handle.remove(&request_id);
                    ApprovalDecision::Deny
                }
            };
            if cancel.is_cancelled() {
                ApprovalDecision::Deny
            } else {
                selected
            }
        };
        let (allowed, remember) = match decision {
            ApprovalDecision::Allow => (true, false),
            ApprovalDecision::AllowSession => {
                self.session_auto_approve = true;
                (true, true)
            }
            ApprovalDecision::Deny => (false, false),
        };
        sink.emit(AgentEvent::ApprovalResolved {
            request_id,
            call_id: call_id.to_string(),
            allowed,
            remember,
        });
        if let Some(audit) = &self.audit {
            let decision = if allowed {
                PermissionDecisionKind::Allow
            } else {
                PermissionDecisionKind::Deny
            };
            let reason = if allowed {
                ""
            } else if cancel.is_cancelled() {
                "操作已取消"
            } else {
                "用户拒绝"
            };
            let _ = audit.record_permission(
                None,
                name,
                tier_for_tool(name, false),
                summary,
                decision,
                reason,
                "interactive_approval",
            );
        }
        if allowed {
            return PermissionCheck::Allowed;
        }
        let message = if cancel.is_cancelled() {
            format!("操作已取消：工具 `{name}` 未执行。")
        } else {
            format!("用户拒绝了工具 `{name}` 的执行请求。")
        };
        PermissionCheck::Denied(message)
    }

    fn push_tool_result(
        &mut self,
        call: &ToolCall,
        output: ToolOutput,
        sink: &dyn EventSink,
    ) -> Result<(), String> {
        let message =
            ChatMessage::tool_result(call.id.clone(), output.content.clone(), output.is_error);
        self.push_message(message)?;
        sink.emit(AgentEvent::ToolResult {
            id: call.id.clone(),
            name: call.name.clone(),
            content: output.content,
            is_error: output.is_error,
        });
        Ok(())
    }

    fn skip_single_call(
        &mut self,
        call: &ToolCall,
        code: &str,
        message: &str,
        sink: &dyn EventSink,
    ) -> Result<(), String> {
        sink.emit(AgentEvent::ToolCallStarted {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
            summary: "（未执行）".to_string(),
            read_only: true,
        });
        let output = ToolOutput::error(code, message);
        self.push_tool_result(call, output, sink)
    }

    fn skip_remaining_calls(
        &mut self,
        pending: &mut VecDeque<ToolCall>,
        code: &str,
        message: &str,
        sink: &dyn EventSink,
    ) -> Result<(), String> {
        while let Some(call) = pending.pop_front() {
            self.skip_single_call(&call, code, message, sink)?;
        }
        Ok(())
    }
}

#[async_trait]
impl Agent for SingleAgent {
    async fn run_turn(
        &mut self,
        prompt: &str,
        cancel: CancellationToken,
        sink: &dyn EventSink,
    ) -> AgentOutcome {
        let outcome = self.run_turn_core(prompt, cancel, sink).await;
        sink.emit(AgentEvent::TurnFinished(outcome.clone()));
        outcome
    }

    fn history(&self) -> &[ChatMessage] {
        &self.history
    }

    fn total_usage(&self) -> Usage {
        Usage {
            input_tokens: self.total_input_tokens,
            output_tokens: self.total_output_tokens,
            cached_input_tokens: 0,
            cache_creation_input_tokens: 0,
        }
    }

    fn model(&self) -> &str {
        &self.config.model
    }

    fn provider_label(&self) -> &str {
        &self.config.provider_label
    }
}

/// 消费一次模型流，实时转发文本增量并聚合工具调用与用量
async fn consume_stream(
    mut stream: ProviderStream,
    cancel: &CancellationToken,
    sink: &dyn EventSink,
) -> TurnResult {
    let mut result = TurnResult::default();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                result.cancelled = true;
                break;
            }
            item = stream.next() => {
                match item {
                    None => break,
                    Some(StreamEvent::TextDelta(text)) => {
                        if !text.is_empty() {
                            result.text.push_str(&text);
                            sink.emit(AgentEvent::TextDelta(text));
                        }
                    }
                    Some(StreamEvent::ToolCallComplete { id, name, arguments, .. }) => {
                        result.calls.push(ToolCall { id, name, arguments });
                    }
                    Some(StreamEvent::Usage {
                        input_tokens,
                        output_tokens,
                        cached_input_tokens,
                        cache_creation_input_tokens,
                    }) => {
                        result.usage = Some(Usage {
                            input_tokens,
                            output_tokens,
                            cached_input_tokens,
                            cache_creation_input_tokens,
                        });
                    }
                    Some(StreamEvent::Done { .. }) => break,
                    Some(StreamEvent::Error { message, .. }) => {
                        result.error = Some(message);
                        break;
                    }
                    Some(StreamEvent::ToolCallDelta { .. }) => {}
                }
            }
        }
    }
    result
}

fn tier_for_tool(name: &str, read_only: bool) -> PermissionTier {
    if read_only {
        PermissionTier::ReadOnly
    } else if name == "run_shell" {
        PermissionTier::ProcessExec
    } else {
        PermissionTier::WorkspaceWrite
    }
}

fn parse_args_object(arguments: &str) -> Option<serde_json::Value> {
    let trimmed = arguments.trim();
    let value: serde_json::Value = if trimmed.is_empty() {
        serde_json::json!({})
    } else {
        serde_json::from_str(trimmed).ok()?
    };
    value.is_object().then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_approval_handle_resolve_once() {
        let handle = ApprovalHandle::new();
        let receiver = handle.register("approval-1");
        assert!(handle.resolve("approval-1", ApprovalDecision::AllowSession));
        let decision = receiver.blocking_recv().unwrap_or(ApprovalDecision::Deny);
        assert_eq!(decision, ApprovalDecision::AllowSession);
        assert!(!handle.resolve("approval-1", ApprovalDecision::Allow));
    }
}
