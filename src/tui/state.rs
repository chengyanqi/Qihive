//! TUI 应用状态与事件处理（不依赖终端绘制，便于单元测试）。

use std::collections::HashMap;

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

use crate::agent::{ApprovalDecision, ApprovalHandle};
use crate::event::{AgentEvent, AgentOutcome, FinishReason};
use crate::provider::{ChatMessage, Role};

/// TUI 发给 Agent 工作任务的命令
#[derive(Debug)]
pub enum AgentCommand {
    /// 执行一轮用户提示词
    Prompt {
        text: String,
        cancel: CancellationToken,
    },
}

/// 状态栏展示信息
#[derive(Debug, Clone)]
pub struct StatusInfo {
    pub provider: String,
    pub model: String,
    pub cwd: String,
    pub yolo: bool,
    pub session_id: String,
    pub budget: u64,
    pub turn: u32,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// 工具在界面上的状态
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolStatus {
    Running,
    WaitingApproval,
    Done,
    Error,
    Denied,
    Skipped,
}

impl ToolStatus {
    /// 中文状态标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Running => "执行中",
            Self::WaitingApproval => "等待确认",
            Self::Done => "完成",
            Self::Error => "失败",
            Self::Denied => "已拒绝",
            Self::Skipped => "未执行",
        }
    }
}

/// 对话区条目
#[derive(Debug, Clone)]
pub enum ChatItem {
    User {
        text: String,
    },
    Assistant {
        text: String,
        streaming: bool,
    },
    Tool {
        id: String,
        name: String,
        arguments: String,
        summary: String,
        status: ToolStatus,
        result: Option<String>,
        is_error: bool,
    },
    Notice {
        text: String,
    },
    Error {
        text: String,
    },
}

/// 待用户确认的请求
#[derive(Debug, Clone)]
pub struct PendingApproval {
    pub request_id: String,
    pub call_id: String,
    pub tool: String,
    pub summary: String,
}

/// TUI 全局状态
pub struct AppState {
    pub items: Vec<ChatItem>,
    pub input: Vec<char>,
    pub cursor: usize,
    pub busy: bool,
    pub follow: bool,
    pub scroll: usize,
    pub max_scroll: usize,
    pub viewport_height: usize,
    pub status: StatusInfo,
    pub pending_approval: Option<PendingApproval>,
    pub expand_tools: bool,
    pub dirty: bool,
    pub should_quit: bool,
    current_cancel: Option<CancellationToken>,
    live_assistant: Option<usize>,
    tool_index: HashMap<String, usize>,
}

impl AppState {
    /// 创建状态并从历史消息恢复对话区
    pub fn new(status: StatusInfo, history: &[ChatMessage]) -> Self {
        let mut state = Self {
            items: Vec::new(),
            input: Vec::new(),
            cursor: 0,
            busy: false,
            follow: true,
            scroll: 0,
            max_scroll: 0,
            viewport_height: 10,
            status,
            pending_approval: None,
            expand_tools: false,
            dirty: true,
            should_quit: false,
            current_cancel: None,
            live_assistant: None,
            tool_index: HashMap::new(),
        };
        state.restore_history(history);
        state
    }

    /// 追加一条提示信息
    pub fn push_notice(&mut self, text: impl Into<String>) {
        self.items.push(ChatItem::Notice { text: text.into() });
        self.dirty = true;
    }

    /// 当前应展示的滚动起始行
    pub fn current_scroll(&self) -> usize {
        if self.follow {
            self.max_scroll
        } else {
            self.scroll.min(self.max_scroll)
        }
    }

    /// 处理键盘事件
    pub fn handle_key(
        &mut self,
        key: KeyEvent,
        cmd_tx: &UnboundedSender<AgentCommand>,
        approvals: &ApprovalHandle,
    ) {
        if key.kind == KeyEventKind::Release {
            return;
        }
        if is_ctrl(&key, 'q') {
            self.cancel_current();
            self.should_quit = true;
            return;
        }
        if self.pending_approval.is_some() {
            self.handle_approval_key(key, approvals);
            return;
        }
        if self.handle_shortcut_key(&key) {
            return;
        }
        self.handle_edit_key(key, cmd_tx);
    }

    /// 处理终端粘贴事件（启用 Bracketed Paste 后整段插入，不误触发发送）
    pub fn handle_paste(&mut self, text: &str) {
        if self.pending_approval.is_some() {
            return;
        }
        for ch in text.chars() {
            if ch == '\r' {
                continue;
            }
            if ch == '\n' || ch == '\t' || !ch.is_control() {
                self.insert_char(ch);
            }
        }
        self.dirty = true;
    }

    /// 处理 Agent 事件
    pub fn handle_agent_event(&mut self, event: AgentEvent) {
        match event {
            AgentEvent::UserMessage { .. } => {}
            AgentEvent::TurnStarted { turn } => {
                self.status.turn = turn;
                self.seal_live_assistant();
            }
            AgentEvent::TextDelta(text) => self.on_text_delta(text),
            AgentEvent::ToolCallStarted {
                id,
                name,
                arguments,
                summary,
                ..
            } => self.on_tool_started(id, name, arguments, summary),
            AgentEvent::ApprovalRequested {
                request_id,
                call_id,
                tool,
                summary,
            } => self.on_approval_requested(request_id, call_id, tool, summary),
            AgentEvent::ApprovalResolved {
                request_id,
                call_id,
                allowed,
                ..
            } => self.on_approval_resolved(&request_id, &call_id, allowed),
            AgentEvent::ToolResult {
                id,
                name,
                content,
                is_error,
            } => self.on_tool_result(id, name, content, is_error),
            AgentEvent::Usage {
                total_input_tokens,
                total_output_tokens,
                ..
            } => {
                self.status.input_tokens = total_input_tokens;
                self.status.output_tokens = total_output_tokens;
            }
            AgentEvent::ContextCompactionStarted { before_tokens, .. } => {
                self.items.push(ChatItem::Notice {
                    text: format!("开始压缩历史上下文（当前约 {before_tokens} token）"),
                });
            }
            AgentEvent::ContextCompactionFinished {
                before_tokens,
                after_tokens,
                degraded,
                reason,
                ..
            } => {
                let suffix = if degraded {
                    format!("（已降级：{}）", reason.as_deref().unwrap_or("确定性回退"))
                } else {
                    String::new()
                };
                self.items.push(ChatItem::Notice {
                    text: format!(
                        "历史上下文压缩完成：{before_tokens} → {after_tokens} token{suffix}"
                    ),
                });
            }
            AgentEvent::ToolOutputSpilled {
                output_id,
                tool,
                bytes,
                ..
            } => {
                self.items.push(ChatItem::Notice {
                    text: format!("工具 {tool} 输出已落盘：{output_id}（{bytes} 字节）"),
                });
            }
            AgentEvent::Error { message } => {
                self.seal_live_assistant();
                self.items.push(ChatItem::Error { text: message });
            }
            AgentEvent::TurnFinished(outcome) => self.on_turn_finished(outcome),
        }
        self.dirty = true;
    }

    fn restore_history(&mut self, history: &[ChatMessage]) {
        for message in history {
            match message.role {
                Role::User => self.items.push(ChatItem::User {
                    text: message.content.clone(),
                }),
                Role::Assistant => {
                    if !message.content.is_empty() {
                        self.items.push(ChatItem::Assistant {
                            text: message.content.clone(),
                            streaming: false,
                        });
                    }
                    for call in &message.tool_calls {
                        let index = self.items.len();
                        self.items.push(ChatItem::Tool {
                            id: call.id.clone(),
                            name: call.name.clone(),
                            arguments: call.arguments.clone(),
                            summary: String::new(),
                            status: ToolStatus::Running,
                            result: None,
                            is_error: false,
                        });
                        self.tool_index.insert(call.id.clone(), index);
                    }
                }
                Role::Tool => {
                    let call_id = message.tool_call_id.clone().unwrap_or_default();
                    self.on_tool_result(
                        call_id,
                        "tool".to_string(),
                        message.content.clone(),
                        message.is_error,
                    );
                }
            }
        }
        // 历史中缺少结果的工具调用（例如异常退出）标记为未执行
        for index in self.tool_index.values().copied() {
            if let Some(ChatItem::Tool { status, result, .. }) = self.items.get_mut(index) {
                if *status == ToolStatus::Running && result.is_none() {
                    *status = ToolStatus::Skipped;
                    *result = Some("（历史记录中没有该工具的结果）".to_string());
                }
            }
        }
    }

    fn cancel_current(&mut self) {
        if let Some(token) = &self.current_cancel {
            token.cancel();
        }
        self.dirty = true;
    }

    fn handle_shortcut_key(&mut self, key: &KeyEvent) -> bool {
        if key.code == KeyCode::Esc {
            if self.busy {
                self.cancel_current();
            }
            return true;
        }
        if is_ctrl(key, 'c') {
            if self.busy {
                self.cancel_current();
            }
            return true;
        }
        if is_ctrl(key, 't') {
            self.expand_tools = !self.expand_tools;
            self.dirty = true;
            return true;
        }
        match key.code {
            KeyCode::PageUp => {
                let page = self.viewport_height.saturating_sub(1).max(1);
                let current = self.current_scroll();
                self.follow = false;
                self.scroll = current.saturating_sub(page);
                self.dirty = true;
                true
            }
            KeyCode::PageDown => {
                let page = self.viewport_height.saturating_sub(1).max(1);
                let next = self
                    .current_scroll()
                    .saturating_add(page)
                    .min(self.max_scroll);
                self.scroll = next;
                self.follow = next >= self.max_scroll;
                self.dirty = true;
                true
            }
            _ => false,
        }
    }

    fn handle_approval_key(&mut self, key: KeyEvent, approvals: &ApprovalHandle) {
        let Some(pending) = self.pending_approval.clone() else {
            return;
        };
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let plain_char = !ctrl && !alt;
        let decision = match key.code {
            KeyCode::Char('y') | KeyCode::Char('Y') if plain_char => Some(ApprovalDecision::Allow),
            KeyCode::Char('a') | KeyCode::Char('A') if plain_char => {
                Some(ApprovalDecision::AllowSession)
            }
            KeyCode::Char('n') | KeyCode::Char('N') if plain_char => Some(ApprovalDecision::Deny),
            KeyCode::Char('c') | KeyCode::Char('C') if ctrl => {
                self.cancel_current();
                Some(ApprovalDecision::Deny)
            }
            KeyCode::Esc => {
                self.cancel_current();
                Some(ApprovalDecision::Deny)
            }
            _ => None,
        };
        if let Some(decision) = decision {
            approvals.resolve(&pending.request_id, decision);
        }
    }

    fn handle_edit_key(&mut self, key: KeyEvent, cmd_tx: &UnboundedSender<AgentCommand>) {
        let altgr = key.modifiers.contains(KeyModifiers::CONTROL)
            && key.modifiers.contains(KeyModifiers::ALT);
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL) && !altgr;
        let alt = key.modifiers.contains(KeyModifiers::ALT) && !altgr;
        if self.is_newline_key(&key) {
            self.insert_char('\n');
            return;
        }
        if ctrl {
            match key.code {
                KeyCode::Char('u') | KeyCode::Char('U') => {
                    self.input.clear();
                    self.cursor = 0;
                }
                KeyCode::Char('a') | KeyCode::Char('A') => self.cursor = 0,
                KeyCode::Char('e') | KeyCode::Char('E') => self.cursor = self.input.len(),
                _ => {}
            }
            return;
        }
        if alt {
            return;
        }
        match key.code {
            KeyCode::Enter => {
                if key.modifiers.contains(KeyModifiers::SHIFT) {
                    self.insert_char('\n');
                } else {
                    self.submit_input(cmd_tx);
                }
            }
            KeyCode::Char(ch) => self.insert_char(ch),
            KeyCode::Backspace => self.backspace(),
            KeyCode::Delete => self.delete_forward(),
            KeyCode::Left => self.cursor = self.cursor.saturating_sub(1),
            KeyCode::Right => self.cursor = (self.cursor + 1).min(self.input.len()),
            KeyCode::Home => self.cursor = 0,
            KeyCode::End => self.cursor = self.input.len(),
            _ => {}
        }
        self.dirty = true;
    }

    fn is_newline_key(&self, key: &KeyEvent) -> bool {
        if key.code == KeyCode::Enter {
            return key.modifiers.contains(KeyModifiers::SHIFT)
                || key.modifiers.contains(KeyModifiers::ALT)
                || key.modifiers.contains(KeyModifiers::CONTROL);
        }
        is_ctrl(key, 'j')
    }

    fn insert_char(&mut self, ch: char) {
        let cursor = self.cursor.min(self.input.len());
        self.input.insert(cursor, ch);
        self.cursor = cursor + 1;
        self.dirty = true;
    }

    fn backspace(&mut self) {
        if self.cursor > 0 && self.cursor <= self.input.len() {
            self.cursor -= 1;
            self.input.remove(self.cursor);
            self.dirty = true;
        }
    }

    fn delete_forward(&mut self) {
        if self.cursor < self.input.len() {
            self.input.remove(self.cursor);
            self.dirty = true;
        }
    }

    fn submit_input(&mut self, cmd_tx: &UnboundedSender<AgentCommand>) {
        if self.busy {
            return;
        }
        let raw: String = self.input.iter().collect();
        let text = raw.trim().to_string();
        if text.is_empty() {
            return;
        }
        let cancel = CancellationToken::new();
        let command = AgentCommand::Prompt {
            text: text.clone(),
            cancel: cancel.clone(),
        };
        if cmd_tx.send(command).is_err() {
            self.items.push(ChatItem::Error {
                text: "Agent 任务已结束，无法发送消息".to_string(),
            });
            self.dirty = true;
            return;
        }
        self.items.push(ChatItem::User { text });
        self.input.clear();
        self.cursor = 0;
        self.busy = true;
        self.current_cancel = Some(cancel);
        self.follow = true;
        self.live_assistant = None;
        self.seal_live_assistant();
        self.status.turn = 0;
        self.dirty = true;
    }

    fn seal_live_assistant(&mut self) {
        if let Some(index) = self.live_assistant.take() {
            if let Some(ChatItem::Assistant { streaming, .. }) = self.items.get_mut(index) {
                *streaming = false;
            }
        }
    }

    fn on_text_delta(&mut self, text: String) {
        if let Some(index) = self.live_assistant {
            if let Some(ChatItem::Assistant {
                text: existing,
                streaming,
            }) = self.items.get_mut(index)
            {
                existing.push_str(&text);
                *streaming = true;
                return;
            }
        }
        let index = self.items.len();
        self.items.push(ChatItem::Assistant {
            text,
            streaming: true,
        });
        self.live_assistant = Some(index);
    }

    fn on_tool_started(&mut self, id: String, name: String, arguments: String, summary: String) {
        self.seal_live_assistant();
        let index = self.items.len();
        self.items.push(ChatItem::Tool {
            id: id.clone(),
            name,
            arguments,
            summary,
            status: ToolStatus::Running,
            result: None,
            is_error: false,
        });
        self.tool_index.insert(id, index);
    }

    fn on_approval_requested(
        &mut self,
        request_id: String,
        call_id: String,
        tool: String,
        summary: String,
    ) {
        self.pending_approval = Some(PendingApproval {
            request_id,
            call_id: call_id.clone(),
            tool: tool.clone(),
            summary: summary.clone(),
        });
        match self.tool_index.get(&call_id).copied() {
            Some(index) => {
                if let Some(ChatItem::Tool {
                    status,
                    summary: item_summary,
                    ..
                }) = self.items.get_mut(index)
                {
                    *status = ToolStatus::WaitingApproval;
                    if item_summary.is_empty() {
                        *item_summary = summary;
                    }
                }
            }
            None => {
                let index = self.items.len();
                self.items.push(ChatItem::Tool {
                    id: call_id.clone(),
                    name: tool,
                    arguments: String::new(),
                    summary,
                    status: ToolStatus::WaitingApproval,
                    result: None,
                    is_error: false,
                });
                self.tool_index.insert(call_id, index);
            }
        }
    }

    fn on_approval_resolved(&mut self, request_id: &str, call_id: &str, allowed: bool) {
        if self
            .pending_approval
            .as_ref()
            .map(|pending| pending.request_id == request_id)
            .unwrap_or(false)
        {
            self.pending_approval = None;
        }
        if let Some(index) = self.tool_index.get(call_id).copied() {
            if let Some(ChatItem::Tool { status, .. }) = self.items.get_mut(index) {
                if !allowed {
                    *status = ToolStatus::Denied;
                } else if *status == ToolStatus::WaitingApproval {
                    *status = ToolStatus::Running;
                }
            }
        }
    }

    fn on_tool_result(&mut self, id: String, name: String, content: String, is_error: bool) {
        if let Some(index) = self.tool_index.get(&id).copied() {
            if let Some(ChatItem::Tool {
                status,
                result,
                is_error: item_error,
                ..
            }) = self.items.get_mut(index)
            {
                if *status != ToolStatus::Denied {
                    *status = if is_error {
                        ToolStatus::Error
                    } else {
                        ToolStatus::Done
                    };
                }
                *result = Some(content);
                *item_error = is_error;
                return;
            }
        }
        let index = self.items.len();
        self.items.push(ChatItem::Tool {
            id: id.clone(),
            name,
            arguments: String::new(),
            summary: String::new(),
            status: if is_error {
                ToolStatus::Error
            } else {
                ToolStatus::Done
            },
            result: Some(content),
            is_error,
        });
        self.tool_index.insert(id, index);
    }

    fn on_turn_finished(&mut self, outcome: AgentOutcome) {
        self.seal_live_assistant();
        self.busy = false;
        self.current_cancel = None;
        self.pending_approval = None;
        self.status.input_tokens = outcome.input_tokens;
        self.status.output_tokens = outcome.output_tokens;
        match outcome.reason {
            FinishReason::Completed => {
                if outcome.assistant_text.trim().is_empty() {
                    self.push_notice("本轮已完成（模型未返回额外文本）");
                }
            }
            FinishReason::Error => {}
            other => self.push_notice(other.label_zh()),
        }
        self.dirty = true;
    }
}

fn is_ctrl(key: &KeyEvent, expected: char) -> bool {
    if !key.modifiers.contains(KeyModifiers::CONTROL) {
        return false;
    }
    matches!(key.code, KeyCode::Char(ch) if ch.eq_ignore_ascii_case(&expected))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_status() -> StatusInfo {
        StatusInfo {
            provider: "openai".into(),
            model: "test-model".into(),
            cwd: ".".into(),
            yolo: false,
            session_id: "s1".into(),
            budget: 1000,
            turn: 0,
            input_tokens: 0,
            output_tokens: 0,
        }
    }

    #[test]
    fn test_app_state_streams_text_and_updates_tool_status() {
        let mut state = AppState::new(sample_status(), &[]);
        state.handle_agent_event(AgentEvent::TurnStarted { turn: 1 });
        state.handle_agent_event(AgentEvent::TextDelta("你".into()));
        state.handle_agent_event(AgentEvent::TextDelta("好".into()));
        assert_eq!(state.items.len(), 1);
        match &state.items[0] {
            ChatItem::Assistant { text, streaming } => {
                assert_eq!(text, "你好");
                assert!(streaming);
            }
            _ => panic!("应合并到同一个助手条目"),
        }
        state.handle_agent_event(AgentEvent::ToolCallStarted {
            id: "call_1".into(),
            name: "write_file".into(),
            arguments: "{}".into(),
            summary: "写入文件 a.txt".into(),
            read_only: false,
        });
        state.handle_agent_event(AgentEvent::ApprovalRequested {
            request_id: "approval-1".into(),
            call_id: "call_1".into(),
            tool: "write_file".into(),
            summary: "写入文件 a.txt".into(),
        });
        assert_eq!(
            state.pending_approval.as_ref().unwrap().request_id,
            "approval-1"
        );
        state.handle_agent_event(AgentEvent::ApprovalResolved {
            request_id: "approval-1".into(),
            call_id: "call_1".into(),
            allowed: true,
            remember: false,
        });
        assert!(state.pending_approval.is_none());
        state.handle_agent_event(AgentEvent::ToolResult {
            id: "call_1".into(),
            name: "write_file".into(),
            content: "已写入".into(),
            is_error: false,
        });
        assert_eq!(state.items.len(), 2);
        match &state.items[1] {
            ChatItem::Tool { status, result, .. } => {
                assert_eq!(*status, ToolStatus::Done);
                assert_eq!(result.as_deref(), Some("已写入"));
            }
            _ => panic!("第二个条目应为工具条目"),
        }
    }

    #[test]
    fn test_app_state_restores_history_tool_items() {
        let history = vec![
            ChatMessage::user("写文件"),
            ChatMessage::assistant(
                "好的",
                vec![crate::provider::ToolCall {
                    id: "call_1".into(),
                    name: "write_file".into(),
                    arguments: "{}".into(),
                }],
            ),
            ChatMessage::tool_result("call_1", "已写入", false),
        ];
        let state = AppState::new(sample_status(), &history);
        assert_eq!(state.items.len(), 3);
        match &state.items[2] {
            ChatItem::Tool { status, .. } => assert_eq!(*status, ToolStatus::Done),
            _ => panic!("应恢复工具条目"),
        }
    }

    #[test]
    fn test_app_state_turn_finished_resets_busy_and_adds_notice() {
        let mut state = AppState::new(sample_status(), &[]);
        state.busy = true;
        state.handle_agent_event(AgentEvent::TurnFinished(AgentOutcome {
            reason: FinishReason::Cancelled,
            turns: 1,
            assistant_text: String::new(),
            input_tokens: 3,
            output_tokens: 4,
            error: None,
        }));
        assert!(!state.busy);
        assert_eq!(state.status.input_tokens, 3);
        assert_eq!(state.status.output_tokens, 4);
        assert!(
            matches!(&state.items.last(), Some(ChatItem::Notice { text }) if text.contains("已取消"))
        );
    }
}
