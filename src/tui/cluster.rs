//! M1.4 集群 TUI 多面板：顶部预算状态、任务 DAG 列表、实时输出、校验与 Diff、事件日志。
//!
//! - `ClusterAppState` 只根据 `ClusterEvent` 更新，便于用 TestBackend 做无终端测试；
//! - `run_tui_with_scheduler` 在同一进程内驱动 `DagScheduler` 与 TUI 事件循环；
//! - 退出行为：运行中 Ctrl+Q/q 弹出确认，确认后协作式取消 Run 并保存快照（可用 resume 恢复）。

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IsTerminal};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::cursor;
use crossterm::event::{
    self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers,
};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};
use ratatui::{Frame, Terminal};
use tokio::sync::broadcast;
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio_util::sync::CancellationToken;

use crate::cluster::model::{
    ClusterEvent, IssueSeverity, Plan, RunMeta, RunSnapshot, RunStatus, RunSummary,
    SequencedClusterEvent, TaskSnapshot, TaskStatus, VerificationResult,
};
use crate::cluster::scheduler::TaskCancelRegistry;
use crate::cluster::{ClusterEventBus, Dag, RunBudget, RunStore};
use crate::error::{AppError, AppResult};
use crate::event::AgentEvent;
use crate::tui::state::{ChatItem, ToolStatus};
use crate::util::{now_unix, truncate_chars};

/// 单任务详情面板的视图
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetailView {
    Output,
    Verification,
    Patch,
    History,
}

impl DetailView {
    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Output => "实时输出",
            Self::Verification => "校验结果",
            Self::Patch => "补丁 Diff",
            Self::History => "历史尝试",
        }
    }

    fn next(self) -> Self {
        match self {
            Self::Output => Self::Verification,
            Self::Verification => Self::Patch,
            Self::Patch => Self::History,
            Self::History => Self::Output,
        }
    }

    fn next_multi(self) -> Self {
        match self {
            Self::Verification => Self::Patch,
            Self::Patch => Self::History,
            Self::History | Self::Output => Self::Verification,
        }
    }
}

/// 单个任务在 TUI 中的视图
pub struct ClusterTaskView {
    pub task_id: String,
    pub title: String,
    pub description: String,
    pub status: TaskStatus,
    pub attempt: u32,
    pub max_attempts: u32,
    pub depends_on: Vec<String>,
    pub write_scope: Vec<String>,
    pub branch: Option<String>,
    pub worktree: Option<String>,
    pub worktree_removed: bool,
    pub tokens_used: u64,
    pub turns_used: u32,
    pub commit_sha: Option<String>,
    pub verification: Option<VerificationResult>,
    pub error: Option<crate::cluster::TaskFailure>,
    pub diff_stat: Option<String>,
    pub items: Vec<ChatItem>,
    pub attempts_history: Vec<String>,
    pub patch_excerpt: Option<String>,
    pub expand_tools: bool,
    last_seen_attempt: u32,
}

impl ClusterTaskView {
    fn new(task_id: &str, title: &str) -> Self {
        Self {
            task_id: task_id.to_string(),
            title: title.to_string(),
            description: String::new(),
            status: TaskStatus::Pending,
            attempt: 0,
            max_attempts: 3,
            depends_on: Vec::new(),
            write_scope: Vec::new(),
            branch: None,
            worktree: None,
            worktree_removed: false,
            tokens_used: 0,
            turns_used: 0,
            commit_sha: None,
            verification: None,
            error: None,
            diff_stat: None,
            items: Vec::new(),
            attempts_history: Vec::new(),
            patch_excerpt: None,
            expand_tools: false,
            last_seen_attempt: 0,
        }
    }

    fn reset_attempt_conversation(&mut self, attempt: u32) {
        if attempt != self.last_seen_attempt {
            self.items.clear();
            self.last_seen_attempt = attempt;
        }
    }

    fn handle_agent_event(&mut self, event: AgentEvent) {
        match event {
            AgentEvent::UserMessage { .. } => {}
            AgentEvent::TurnStarted { .. } => {}
            AgentEvent::TextDelta(text) => {
                if let Some(ChatItem::Assistant {
                    text: existing,
                    streaming,
                }) = self.items.last_mut()
                {
                    existing.push_str(&text);
                    *streaming = true;
                } else {
                    seal_streaming_items(&mut self.items);
                    self.items.push(ChatItem::Assistant {
                        text,
                        streaming: true,
                    });
                }
            }
            AgentEvent::ToolCallStarted {
                id,
                name,
                arguments,
                summary,
                ..
            } => {
                seal_streaming_items(&mut self.items);
                self.items.push(ChatItem::Tool {
                    id,
                    name,
                    arguments,
                    summary,
                    status: ToolStatus::Running,
                    result: None,
                    is_error: false,
                });
            }
            AgentEvent::ApprovalRequested { tool, summary, .. } => {
                self.items.push(ChatItem::Notice {
                    text: format!("工具 {tool} 请求确认（集群自动策略）：{summary}"),
                });
            }
            AgentEvent::ApprovalResolved { .. } => {}
            AgentEvent::ToolResult {
                id,
                name,
                content,
                is_error,
            } => {
                let mut matched = false;
                for item in self.items.iter_mut().rev() {
                    if let ChatItem::Tool {
                        id: tool_id,
                        status,
                        result,
                        is_error: tool_error,
                        ..
                    } = item
                    {
                        if *tool_id == id || (tool_id.is_empty() && *status == ToolStatus::Running)
                        {
                            *status = if is_error {
                                ToolStatus::Error
                            } else {
                                ToolStatus::Done
                            };
                            *result = Some(content.clone());
                            *tool_error = is_error;
                            matched = true;
                            break;
                        }
                    }
                }
                if !matched {
                    self.items.push(ChatItem::Tool {
                        id,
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
                }
            }
            AgentEvent::Usage { .. } => {}
            AgentEvent::ContextCompactionStarted { before_tokens, .. } => {
                seal_streaming_items(&mut self.items);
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
                seal_streaming_items(&mut self.items);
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
                seal_streaming_items(&mut self.items);
                self.items.push(ChatItem::Error { text: message });
            }
            AgentEvent::TurnFinished(_) => {
                seal_streaming_items(&mut self.items);
            }
        }
    }
}

fn seal_streaming_items(items: &mut [ChatItem]) {
    for item in items.iter_mut() {
        if let ChatItem::Assistant { streaming, .. } = item {
            *streaming = false;
        }
    }
}

/// 集群 TUI 全局状态
pub struct ClusterAppState {
    pub run_id: String,
    pub goal: String,
    pub provider: String,
    pub model: String,
    pub status: RunStatus,
    pub planning: bool,
    pub cancelling: bool,
    pub budget_limit: u64,
    pub spent_tokens: u64,
    pub max_wall_secs: u64,
    pub elapsed_base_secs: u64,
    pub agents_limit: u32,
    pub max_attempts_default: u32,
    pub tasks: BTreeMap<String, ClusterTaskView>,
    pub task_order: Vec<String>,
    pub selected: usize,
    pub detail_view: DetailView,
    /// 单任务聚焦视图（Tab 切换；隐藏任务列表，全屏展示选中任务的输出/校验/补丁/历史）
    pub single_task_view: bool,
    pub detail_scroll: u16,
    pub events: VecDeque<String>,
    pub budget_warning: Option<String>,
    pub budget_exhausted: bool,
    pub report_path: Option<String>,
    pub patches_dir: Option<String>,
    pub run_dir: Option<PathBuf>,
    pub finished: bool,
    pub read_only: bool,
    pub confirm_quit: bool,
    pub should_quit: bool,
    pub dirty: bool,
    pub started_at: Instant,
}

impl ClusterAppState {
    /// 创建空状态
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        run_id: impl Into<String>,
        goal: impl Into<String>,
        provider: impl Into<String>,
        model: impl Into<String>,
        agents: u32,
        max_attempts: u32,
        budget_limit: u64,
        max_wall_secs: u64,
        run_dir: Option<PathBuf>,
        read_only: bool,
    ) -> Self {
        Self {
            run_id: run_id.into(),
            goal: goal.into(),
            provider: provider.into(),
            model: model.into(),
            status: RunStatus::Running,
            planning: true,
            cancelling: false,
            budget_limit,
            spent_tokens: 0,
            max_wall_secs,
            elapsed_base_secs: 0,
            agents_limit: agents,
            max_attempts_default: max_attempts,
            tasks: BTreeMap::new(),
            task_order: Vec::new(),
            selected: 0,
            detail_view: DetailView::Verification,
            single_task_view: false,
            detail_scroll: 0,
            events: VecDeque::new(),
            budget_warning: None,
            budget_exhausted: false,
            report_path: None,
            patches_dir: None,
            run_dir,
            finished: false,
            read_only,
            confirm_quit: false,
            should_quit: false,
            dirty: true,
            started_at: Instant::now(),
        }
    }

    /// 从 RunStore 已持久化事件恢复 TUI 状态（用于新运行/恢复运行/attach）
    pub fn from_store(
        store: &RunStore,
        meta: &RunMeta,
        budget: &RunBudget,
        read_only: bool,
    ) -> Self {
        let snapshot = store.load_run().ok();
        let mut state = Self::new(
            meta.run_id.clone(),
            meta.goal.clone(),
            meta.provider.clone(),
            meta.model.clone(),
            meta.agents,
            meta.max_attempts,
            budget.max_total_tokens,
            budget.max_wall_secs,
            Some(store.run_dir().to_path_buf()),
            read_only,
        );
        state.elapsed_base_secs = snapshot
            .as_ref()
            .and_then(|item| item.started_at_unix)
            .map(|start| now_unix().saturating_sub(start))
            .unwrap_or(0);
        if let Ok(events) = store.read_events() {
            for sequenced in &events {
                state.apply_event(&sequenced.event);
            }
        }
        if let Ok(tasks) = store.load_tasks() {
            state.overlay_tasks(&tasks);
        }
        state
    }

    /// 从 RunSnapshot/Plan/任务/事件构建只读观察状态（`qihive attach`）
    pub fn from_attach(
        snapshot: &RunSnapshot,
        plan: &Plan,
        tasks: &[TaskSnapshot],
        events: &[SequencedClusterEvent],
    ) -> Self {
        let mut state = Self::new(
            snapshot.meta.run_id.clone(),
            snapshot.meta.goal.clone(),
            snapshot.meta.provider.clone(),
            snapshot.meta.model.clone(),
            snapshot.meta.agents,
            snapshot.meta.max_attempts,
            snapshot.budget.max_total_tokens,
            snapshot.budget.max_wall_secs,
            None,
            true,
        );
        state.elapsed_base_secs = snapshot
            .started_at_unix
            .map(|start| now_unix().saturating_sub(start))
            .unwrap_or(0);
        state.load_plan(plan);
        for sequenced in events {
            state.apply_event(&sequenced.event);
        }
        state.overlay_tasks(tasks);
        state.status = snapshot.status;
        state.spent_tokens = state.spent_tokens.max(snapshot.total_tokens);
        state.finished = matches!(
            snapshot.status,
            RunStatus::Completed
                | RunStatus::Failed
                | RunStatus::PartiallyCompleted
                | RunStatus::Cancelled
                | RunStatus::BudgetExhausted
        );
        if state.events.is_empty() {
            state.push_log("（无持久化事件）");
        } else {
            state.push_log(format!("已回放历史事件 {} 条（只读观察）", events.len()));
        }
        state
    }

    /// 从计划初始化任务列表（按拓扑顺序）
    pub fn load_plan(&mut self, plan: &Plan) {
        self.goal = plan.goal.clone();
        let order: Vec<String> = match Dag::from_plan(plan) {
            Ok(dag) => dag.topo_order().to_vec(),
            Err(_) => plan.tasks.iter().map(|task| task.id.clone()).collect(),
        };
        for task in &plan.tasks {
            let view = self
                .tasks
                .entry(task.id.clone())
                .or_insert_with(|| ClusterTaskView::new(&task.id, &task.title));
            view.title = task.title.clone();
            view.description = task.description.clone();
            view.depends_on = task.depends_on.clone();
            view.write_scope = task.write_scope.clone();
            if view.max_attempts == 3 {
                view.max_attempts = task.max_attempts.unwrap_or(self.max_attempts_default);
            }
        }
        self.task_order = order;
        if self.selected >= self.task_order.len() {
            self.selected = 0;
        }
        self.planning = false;
        self.dirty = true;
    }

    /// 用持久化任务快照覆盖视图（恢复/attach 时保证状态权威）
    pub fn overlay_tasks(&mut self, snapshots: &[TaskSnapshot]) {
        for snapshot in snapshots {
            let view = self
                .tasks
                .entry(snapshot.task_id.clone())
                .or_insert_with(|| ClusterTaskView::new(&snapshot.task_id, &snapshot.title));
            if !self.task_order.contains(&snapshot.task_id) {
                self.task_order.push(snapshot.task_id.clone());
            }
            view.title = snapshot.title.clone();
            view.status = snapshot.status;
            view.attempt = snapshot.attempt;
            view.max_attempts = snapshot.max_attempts.max(1);
            view.branch = snapshot.branch.clone().or(view.branch.take());
            view.worktree = snapshot.worktree.clone().or(view.worktree.take());
            view.worktree_removed = snapshot.worktree_removed;
            view.tokens_used = snapshot.tokens_used;
            view.turns_used = snapshot.turns_used;
            view.verification = snapshot.last_verification.clone();
            view.error = snapshot.error.clone();
            view.commit_sha = snapshot
                .commits
                .last()
                .and_then(|commit| commit.commit_sha.clone());
            if view.diff_stat.is_none() {
                view.diff_stat = snapshot
                    .commits
                    .last()
                    .map(|commit| commit.diff_stat.clone());
            }
            if view.last_seen_attempt == 0 {
                view.last_seen_attempt = snapshot.attempt;
            }
        }
        self.dirty = true;
    }

    /// 追加事件日志
    pub fn push_log(&mut self, message: impl Into<String>) {
        self.events.push_back(message.into());
        while self.events.len() > 200 {
            self.events.pop_front();
        }
        self.dirty = true;
    }

    /// 处理一条序号集群事件
    pub fn apply_sequenced(&mut self, sequenced: &SequencedClusterEvent) {
        self.apply_event(&sequenced.event);
    }

    /// 处理集群事件并更新面板状态
    pub fn apply_event(&mut self, event: &ClusterEvent) {
        match event {
            ClusterEvent::RunStarted {
                run_id,
                goal,
                agents,
                budget_total_tokens,
                ..
            } => {
                self.run_id = run_id.clone();
                self.goal = goal.clone();
                self.agents_limit = *agents;
                self.budget_limit = *budget_total_tokens;
                self.planning = true;
                self.status = RunStatus::Running;
                self.push_log(format!("Run {run_id} 开始"));
            }
            ClusterEvent::PlanStarted { planner } => {
                self.planning = true;
                self.push_log(format!("规划开始（{planner}）"));
            }
            ClusterEvent::PlanCreated { plan } => {
                self.load_plan(plan);
                self.push_log(format!("计划已生成：{} 个任务", plan.tasks.len()));
            }
            ClusterEvent::PlanRepairAttempt { attempt, errors } => {
                self.push_log(format!(
                    "计划修复重试 #{attempt}：{}",
                    errors.first().cloned().unwrap_or_default()
                ));
            }
            ClusterEvent::PlanFallback { reason, plan } => {
                self.load_plan(plan);
                self.push_log(format!("计划降级：{reason}"));
            }
            ClusterEvent::TaskStatusChanged {
                task_id,
                to,
                attempt,
                reason,
                ..
            } => {
                let view = self.task_mut(task_id);
                view.status = *to;
                view.attempt = *attempt;
                if *attempt > view.max_attempts && *attempt > 0 {
                    view.max_attempts = *attempt;
                }
                if let Some(reason) = reason {
                    self.push_log(format!("{task_id} → {}：{reason}", to.label()));
                } else {
                    self.push_log(format!("{task_id} → {}", to.label()));
                }
            }
            ClusterEvent::TaskReady { task_id } => {
                let view = self.task_mut(task_id);
                view.status = TaskStatus::Ready;
                self.push_log(format!("{task_id} 就绪"));
            }
            ClusterEvent::WorktreeCreated {
                task_id,
                path,
                branch,
                ..
            } => {
                let view = self.task_mut(task_id);
                view.branch = Some(branch.clone());
                view.worktree = Some(path.clone());
                view.worktree_removed = false;
                self.push_log(format!("{task_id} worktree 已创建：{branch}"));
            }
            ClusterEvent::WorktreeRemoved {
                task_id,
                branch_kept,
                reason,
                ..
            } => {
                let view = self.task_mut(task_id);
                view.worktree_removed = true;
                self.push_log(format!(
                    "{task_id} worktree 已清理（{}，分支保留={branch_kept}）",
                    reason
                ));
            }
            ClusterEvent::WorkerStarted {
                task_id,
                worker_id,
                attempt,
                branch,
                ..
            } => {
                let view = self.task_mut(task_id);
                view.reset_attempt_conversation(*attempt);
                view.attempt = *attempt;
                view.status = TaskStatus::Running;
                view.branch = Some(branch.clone());
                view.attempts_history
                    .push(format!("attempt {attempt}：Worker {worker_id} 开始"));
                self.push_log(format!("{task_id} 第 {attempt} 次尝试开始（{worker_id}）"));
            }
            ClusterEvent::Agent {
                task_id,
                attempt,
                event,
                ..
            } => {
                let view = self.task_mut(task_id);
                view.reset_attempt_conversation(*attempt);
                view.handle_agent_event(event.clone());
                self.dirty = true;
            }
            ClusterEvent::WorkerFinished {
                task_id,
                attempt,
                outcome,
                commit_sha,
                ..
            } => {
                let view = self.task_mut(task_id);
                view.tokens_used = view.tokens_used.max(outcome.total_tokens());
                view.turns_used = view.turns_used.saturating_add(outcome.turns);
                if let Some(sha) = commit_sha {
                    view.commit_sha = Some(sha.clone());
                }
                view.attempts_history.push(format!(
                    "attempt {attempt}：Worker 结束（{}，{} 轮）",
                    outcome.reason.label_zh(),
                    outcome.turns
                ));
                self.push_log(format!(
                    "{task_id} 第 {attempt} 次 Worker 结束：{}",
                    outcome.reason.label_zh()
                ));
            }
            ClusterEvent::VerificationStarted {
                task_id,
                attempt,
                verifier,
            } => {
                let view = self.task_mut(task_id);
                view.status = TaskStatus::Verifying;
                self.push_log(format!("{task_id} 第 {attempt} 次校验开始（{verifier}）"));
            }
            ClusterEvent::VerificationFinished {
                task_id,
                attempt,
                result,
            } => {
                let view = self.task_mut(task_id);
                view.verification = Some(result.clone());
                view.diff_stat = result
                    .checks
                    .iter()
                    .find(|check| check.name == "static:diff_present")
                    .map(|check| check.output_excerpt.clone());
                view.attempts_history.push(format!(
                    "attempt {attempt}：校验 {}（{}）— {}",
                    result.verdict_label(),
                    result.verifier,
                    result.summary
                ));
                self.push_log(format!(
                    "{task_id} 第 {attempt} 次校验：{}（{}）",
                    result.verdict_label(),
                    result.verifier
                ));
            }
            ClusterEvent::ReworkScheduled {
                task_id,
                next_attempt,
                feedback,
            } => {
                let view = self.task_mut(task_id);
                view.attempts_history
                    .push(format!("准备第 {next_attempt} 次返工尝试"));
                self.push_log(format!(
                    "{task_id} 校验失败，安排第 {next_attempt} 次返工：{}",
                    truncate_chars(feedback.trim(), 120)
                ));
            }
            ClusterEvent::BudgetUpdated {
                spent_total_tokens,
                limit_total_tokens,
                ..
            } => {
                self.spent_tokens = *spent_total_tokens;
                if *limit_total_tokens > 0 {
                    self.budget_limit = *limit_total_tokens;
                }
                self.dirty = true;
            }
            ClusterEvent::BudgetWarning {
                scope,
                used,
                limit,
                ratio,
            } => {
                let text = format!(
                    "预算告警：{scope} 已用 {used}/{limit}（{:.0}%）",
                    ratio * 100.0
                );
                self.budget_warning = Some(text.clone());
                self.push_log(text);
            }
            ClusterEvent::BudgetExhausted { scope, used, limit } => {
                self.budget_exhausted = true;
                self.push_log(format!("预算耗尽：{scope}（{used}/{limit}）"));
            }
            ClusterEvent::RunCancelling { reason } => {
                self.cancelling = true;
                self.push_log(format!("正在取消 Run：{reason}"));
            }
            ClusterEvent::RunResumed { from_seq } => {
                self.push_log(format!("Run 已恢复（事件序号从 {from_seq} 继续）"));
            }
            ClusterEvent::RunFinished { summary } => {
                self.apply_summary(summary);
            }
            ClusterEvent::ShellAudit {
                command,
                allowed,
                reason,
            } => {
                let status = if *allowed { "允许" } else { "拒绝" };
                let detail = reason
                    .as_deref()
                    .map(|text| format!("：{text}"))
                    .unwrap_or_default();
                self.push_log(format!(
                    "ShellAudit {status} `{}`{detail}",
                    truncate_chars(command, 100)
                ));
            }
            ClusterEvent::ContextCompactionStarted {
                task_id,
                before_tokens,
                ..
            } => {
                self.push_log(format!(
                    "上下文压缩开始：[{task_id}] 当前约 {before_tokens} token"
                ));
            }
            ClusterEvent::ContextCompactionFinished {
                task_id,
                checkpoint_id,
                before_tokens,
                after_tokens,
                degraded,
                reason,
                ..
            } => {
                let suffix = if *degraded {
                    format!("（已降级：{}）", reason.as_deref().unwrap_or("确定性回退"))
                } else {
                    String::new()
                };
                self.push_log(format!(
                    "上下文压缩完成：[{task_id}] {checkpoint_id} {before_tokens} → {after_tokens} token{suffix}"
                ));
            }
            ClusterEvent::ToolOutputSpilled {
                task_id,
                output_id,
                tool,
                bytes,
                ..
            } => {
                self.push_log(format!(
                    "工具输出落盘：[{task_id}] {tool} → {output_id}（{bytes} 字节）"
                ));
            }
            ClusterEvent::Error {
                scope,
                code,
                message,
                fatal,
            } => {
                let level = if *fatal { "致命错误" } else { "错误" };
                self.push_log(format!(
                    "{level}[{scope}/{code}]：{}",
                    truncate_chars(message, 160)
                ));
            }
        }
    }

    fn apply_summary(&mut self, summary: &RunSummary) {
        self.status = summary.status;
        self.finished = true;
        self.cancelling = false;
        self.spent_tokens = summary.total_tokens;
        self.report_path = summary.report_path.clone();
        self.patches_dir = summary.patches_dir.clone();
        for task in &summary.tasks {
            let view = self.task_mut(&task.task_id);
            view.title = task.title.clone();
            view.status = task.status;
            view.attempt = task.attempts;
            view.tokens_used = task.tokens_used;
            view.turns_used = task.turns_used;
            view.branch = task.branch.clone();
            view.commit_sha = task.commit_sha.clone();
            view.verification = task.verification.clone();
            view.error = task.error.clone();
        }
        self.push_log(format!(
            "Run 结束：{}（{} tokens：Planner {} / Worker {} / Verifier {} / Compaction {}）",
            summary.status.label(),
            summary.total_tokens,
            summary.role_usage.planner_tokens,
            summary.role_usage.worker_tokens,
            summary.role_usage.verifier_tokens,
            summary.role_usage.compaction_tokens
        ));
        if let Some(merge) = &summary.merge {
            if merge.has_conflicts() {
                self.push_log(format!(
                    "集成合并冲突 {} 个任务（退出码 5）：{}",
                    merge.conflicts.len(),
                    merge
                        .conflicts
                        .iter()
                        .map(|conflict| conflict.task_id.as_str())
                        .collect::<Vec<_>>()
                        .join("、")
                ));
            } else {
                self.push_log(format!(
                    "集成合并完成：{}（合并 {} 个任务）",
                    merge.integration_branch,
                    merge.merged_tasks.len()
                ));
            }
        }
        if let Some(path) = &summary.report_path {
            self.push_log(format!("报告：{path}"));
        }
    }

    fn task_mut(&mut self, task_id: &str) -> &mut ClusterTaskView {
        let default_max = self.max_attempts_default;
        if !self.task_order.contains(&task_id.to_string()) {
            self.task_order.push(task_id.to_string());
        }
        let view = self
            .tasks
            .entry(task_id.to_string())
            .or_insert_with(|| ClusterTaskView::new(task_id, task_id));
        if view.max_attempts == 3 {
            view.max_attempts = default_max;
        }
        view
    }

    /// 当前选中的任务视图
    pub fn selected_task(&self) -> Option<&ClusterTaskView> {
        self.task_order
            .get(self.selected)
            .and_then(|task_id| self.tasks.get(task_id))
    }

    fn selected_task_mut(&mut self) -> Option<&mut ClusterTaskView> {
        let task_id = self.task_order.get(self.selected)?.clone();
        self.tasks.get_mut(&task_id)
    }

    /// 当前活跃 Worker 数（Running + Verifying 占用槽位）
    pub fn active_count(&self) -> usize {
        self.tasks
            .values()
            .filter(|task| matches!(task.status, TaskStatus::Running | TaskStatus::Verifying))
            .count()
    }

    /// 预算使用比例
    pub fn budget_ratio(&self) -> f32 {
        if self.budget_limit == 0 {
            0.0
        } else {
            (self.spent_tokens as f64 / self.budget_limit as f64) as f32
        }
    }

    /// 当前累计墙钟秒数（含恢复前累计）
    pub fn elapsed_secs(&self) -> u64 {
        self.elapsed_base_secs + self.started_at.elapsed().as_secs()
    }

    /// 选中任务时懒加载补丁内容
    pub fn load_patch_if_needed(&mut self) {
        if self.detail_view != DetailView::Patch {
            return;
        }
        let Some(run_dir) = self.run_dir.clone() else {
            return;
        };
        let Some(task) = self.selected_task_mut() else {
            return;
        };
        if task.patch_excerpt.is_some() {
            return;
        }
        let patch_path = run_dir
            .join("patches")
            .join(format!("{}.diff", task.task_id));
        task.patch_excerpt = Some(match std::fs::read_to_string(&patch_path) {
            Ok(text) => truncate_chars(text.trim_end(), 12_000),
            Err(_) => "（暂无补丁文件或补丁为空）".to_string(),
        });
    }

    /// 处理键盘事件
    pub fn handle_key(
        &mut self,
        key: KeyEvent,
        cancel_run: &CancellationToken,
        task_cancels: Option<&TaskCancelRegistry>,
    ) {
        if key.kind == KeyEventKind::Release {
            return;
        }
        if self.confirm_quit {
            match key.code {
                KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter => {
                    cancel_run.cancel();
                    self.confirm_quit = false;
                    self.should_quit = true;
                    self.dirty = true;
                }
                KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Esc => {
                    self.confirm_quit = false;
                    self.dirty = true;
                }
                _ => {}
            }
            return;
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if (ctrl && matches!(key.code, KeyCode::Char('q') | KeyCode::Char('Q')))
            || key.code == KeyCode::Char('q')
        {
            if self.read_only || self.finished {
                self.should_quit = true;
            } else {
                self.confirm_quit = true;
            }
            self.dirty = true;
            return;
        }
        match key.code {
            KeyCode::Up => {
                if !self.task_order.is_empty() {
                    self.selected = self.selected.saturating_sub(1);
                }
                self.detail_scroll = 0;
                self.dirty = true;
            }
            KeyCode::Down => {
                if !self.task_order.is_empty() && self.selected + 1 < self.task_order.len() {
                    self.selected += 1;
                }
                self.detail_scroll = 0;
                self.dirty = true;
            }
            KeyCode::Char('v') | KeyCode::Char('V') => {
                self.detail_view = if self.single_task_view {
                    self.detail_view.next()
                } else {
                    self.detail_view.next_multi()
                };
                self.detail_scroll = 0;
                self.load_patch_if_needed();
                self.push_log(format!("切换视图：{}", self.detail_view.label()));
            }
            KeyCode::Char('1') => self.select_detail_view(DetailView::Output),
            KeyCode::Char('2') => self.select_detail_view(DetailView::Verification),
            KeyCode::Char('3') => self.select_detail_view(DetailView::Patch),
            KeyCode::Char('4') => self.select_detail_view(DetailView::History),
            KeyCode::Tab => {
                self.single_task_view = !self.single_task_view;
                if !self.single_task_view && self.detail_view == DetailView::Output {
                    self.detail_view = DetailView::Verification;
                }
                self.detail_scroll = 0;
                self.load_patch_if_needed();
                self.dirty = true;
                self.push_log(if self.single_task_view {
                    "切换为单任务聚焦视图（Tab 返回多面板）"
                } else {
                    "切换为多面板视图"
                });
            }
            KeyCode::Char('C') => {
                if !self.read_only && !self.finished {
                    cancel_run.cancel();
                    self.cancelling = true;
                    self.push_log("已请求取消整个 Run");
                }
            }
            KeyCode::Char('c') => {
                if self.read_only || self.finished {
                    self.push_log("Run 已结束，无需取消任务");
                    return;
                }
                let Some(task_id) = self.task_order.get(self.selected).cloned() else {
                    return;
                };
                let token = task_cancels.and_then(|registry| {
                    registry
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .get(&task_id)
                        .cloned()
                });
                if let Some(token) = token {
                    token.cancel();
                    self.push_log(format!("已请求取消任务 {task_id}"));
                } else {
                    self.push_log(format!("任务 {task_id} 当前没有可取消的运行中 Worker"));
                }
            }
            KeyCode::Enter => {
                if let Some(task) = self.selected_task_mut() {
                    task.expand_tools = !task.expand_tools;
                    self.dirty = true;
                }
            }
            KeyCode::Char('t') if ctrl => {
                if let Some(task) = self.selected_task_mut() {
                    task.expand_tools = !task.expand_tools;
                    self.dirty = true;
                }
            }
            KeyCode::PageUp => {
                self.detail_scroll = self.detail_scroll.saturating_sub(5);
                self.dirty = true;
            }
            KeyCode::PageDown => {
                self.detail_scroll = self.detail_scroll.saturating_add(5);
                self.dirty = true;
            }
            KeyCode::Home => {
                self.detail_scroll = 0;
                self.dirty = true;
            }
            _ => {}
        }
    }

    /// 直接切换到指定详情视图并进入单任务聚焦模式（数字键 1～4）
    fn select_detail_view(&mut self, view: DetailView) {
        self.detail_view = view;
        self.single_task_view = true;
        self.detail_scroll = 0;
        self.load_patch_if_needed();
        self.dirty = true;
        self.push_log(format!("查看单任务视图：{}", view.label()));
    }

    /// 定时刷新墙钟显示
    pub fn tick(&mut self) {
        if !self.finished {
            self.dirty = true;
        }
    }
}

// ---------------------------------------------------------------------------
// 绘制
// ---------------------------------------------------------------------------

/// 绘制集群多面板界面（窄终端自动改为纵向堆叠，保证不 panic 且信息可读）
pub fn draw_cluster(frame: &mut Frame, state: &mut ClusterAppState) {
    let area = frame.area();
    if area.width < 20 || area.height < 6 {
        let paragraph = Paragraph::new(format!(
            "终端尺寸过小（当前 {}x{}，至少 20x6）",
            area.width, area.height
        ));
        frame.render_widget(paragraph, area);
        return;
    }
    if state.single_task_view {
        draw_single_task_layout(frame, state, area);
    } else {
        draw_multi_panel_layout(frame, state, area);
    }
    if state.confirm_quit {
        draw_confirm_modal(frame, area);
    }
}

fn draw_single_task_layout(frame: &mut Frame, state: &mut ClusterAppState, area: Rect) {
    let show_events = area.height >= 10;
    let constraints = if show_events {
        vec![
            Constraint::Length(1),
            Constraint::Min(4),
            Constraint::Length(3),
            Constraint::Length(1),
        ]
    } else {
        vec![
            Constraint::Length(1),
            Constraint::Min(2),
            Constraint::Length(1),
        ]
    };
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(area);
    draw_top_bar(frame, state, outer[0]);
    draw_single_task_panel(frame, state, outer[1]);
    if show_events {
        draw_event_panel(frame, state, outer[2]);
        draw_help_bar(frame, outer[3]);
    } else {
        draw_help_bar(frame, outer[2]);
    }
}

fn draw_multi_panel_layout(frame: &mut Frame, state: &mut ClusterAppState, area: Rect) {
    let show_events = area.height >= 12;
    let constraints = if show_events {
        vec![
            Constraint::Length(1),
            Constraint::Min(4),
            Constraint::Length(3),
            Constraint::Length(1),
        ]
    } else {
        vec![
            Constraint::Length(1),
            Constraint::Min(3),
            Constraint::Length(1),
        ]
    };
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(area);
    draw_top_bar(frame, state, outer[0]);
    if area.width >= 96 {
        let body = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(36), Constraint::Percentage(64)])
            .split(outer[1]);
        draw_task_panel(frame, state, body[0]);
        let right = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
            .split(body[1]);
        draw_output_panel(frame, state, right[0]);
        draw_detail_panel(frame, state, right[1]);
    } else {
        // 窄终端：纵向堆叠任务列表、实时输出、校验与 Diff，避免横向挤压
        let body = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length((outer[1].height / 4).clamp(4, 8)),
                Constraint::Min(3),
                Constraint::Min(3),
            ])
            .split(outer[1]);
        draw_task_panel(frame, state, body[0]);
        draw_output_panel(frame, state, body[1]);
        draw_detail_panel(frame, state, body[2]);
    }
    if show_events {
        draw_event_panel(frame, state, outer[2]);
        draw_help_bar(frame, outer[3]);
    } else {
        draw_help_bar(frame, outer[2]);
    }
}

fn draw_top_bar(frame: &mut Frame, state: &ClusterAppState, area: Rect) {
    let percent = (state.budget_ratio() * 100.0).round() as u32;
    let budget_color = if state.budget_exhausted || state.budget_ratio() >= 1.0 {
        Color::Red
    } else if state.budget_ratio() >= 0.9 {
        Color::LightRed
    } else if state.budget_ratio() >= 0.7 {
        Color::Yellow
    } else {
        Color::Green
    };
    let status_text = if state.cancelling {
        "取消中".to_string()
    } else if state.planning && !state.finished {
        "规划中".to_string()
    } else {
        state.status.label().to_string()
    };
    let goal = truncate_chars(&state.goal.replace('\n', " "), 36);
    let active = state.active_count();
    if area.width < 80 {
        // 窄终端使用紧凑状态栏，避免关键信息被截断
        let compact = format!(
            " Qihive · {} · 预算 {}/{} ({percent}%) · 活跃 {}/{} · {status_text} ",
            state.run_id, state.spent_tokens, state.budget_limit, active, state.agents_limit
        );
        let paragraph = Paragraph::new(Line::from(Span::styled(
            truncate_chars(&compact, area.width.saturating_sub(1) as usize),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        )));
        frame.render_widget(paragraph, area);
        return;
    }
    let spans = vec![
        Span::styled(
            format!(" Qihive Run · {} · {goal} ", state.run_id),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("│ "),
        Span::styled(
            format!(
                "预算 {}/{} ({percent}%) ",
                state.spent_tokens, state.budget_limit
            ),
            Style::default().fg(budget_color),
        ),
        Span::raw(progress_bar(state.budget_ratio(), 10)),
        Span::raw(format!(
            " │ 墙钟 {}/{}s │ 活跃 {}/{} │ {status_text}",
            state.elapsed_secs(),
            state.max_wall_secs,
            active,
            state.agents_limit
        )),
    ];
    let paragraph = Paragraph::new(Line::from(spans));
    frame.render_widget(paragraph, area);
}

fn progress_bar(ratio: f32, width: usize) -> String {
    let clamped = ratio.clamp(0.0, 1.0);
    let filled = (clamped * width as f32).round() as usize;
    format!(
        "[{}{}]",
        "#".repeat(filled.min(width)),
        "-".repeat(width.saturating_sub(filled.min(width)))
    )
}

fn draw_task_panel(frame: &mut Frame, state: &ClusterAppState, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(Span::styled(
        " 任务 DAG ",
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    ));
    let mut lines: Vec<Line<'static>> = Vec::new();
    if state.task_order.is_empty() {
        lines.push(Line::from("等待计划生成…"));
    }
    for (index, task_id) in state.task_order.iter().enumerate() {
        let Some(task) = state.tasks.get(task_id) else {
            continue;
        };
        let selected = index == state.selected;
        let marker = if selected { "▸ " } else { "  " };
        let status = format!("[{}]", task.status.label());
        let style = if selected {
            Style::default()
                .fg(task_status_color(task.status))
                .add_modifier(Modifier::BOLD | Modifier::UNDERLINED)
        } else {
            Style::default().fg(task_status_color(task.status))
        };
        let title_width = area.width.saturating_sub(24).max(8) as usize;
        let mut spans = vec![
            Span::styled(format!("{marker}{status} "), style),
            Span::styled(
                format!("{} ", task.task_id),
                Style::default().fg(Color::White),
            ),
            Span::raw(truncate_chars(&task.title, title_width)),
        ];
        if task.attempt > 0 {
            spans.push(Span::styled(
                format!(" {}/{}", task.attempt, task.max_attempts),
                Style::default().fg(Color::DarkGray),
            ));
        }
        if let Some(verification) = &task.verification {
            if !verification.ok() {
                spans.push(Span::styled(
                    format!(" [{}]", verification.verdict_label()),
                    Style::default().fg(Color::Red),
                ));
            } else if verification.degraded {
                spans.push(Span::styled(" [降级]", Style::default().fg(Color::Yellow)));
            }
        }
        if task.error.is_some() {
            spans.push(Span::styled(" [错误]", Style::default().fg(Color::Red)));
        }
        lines.push(Line::from(spans));
        if !task.depends_on.is_empty() {
            lines.push(Line::from(Span::styled(
                format!("      └─ 依赖 {}", task.depends_on.join("、")),
                Style::default().fg(Color::DarkGray),
            )));
        }
        if selected {
            if let Some(error) = &task.error {
                lines.push(Line::from(Span::styled(
                    format!(
                        "      ✗ {}：{}",
                        error.code,
                        truncate_chars(&error.message.replace('\n', " "), title_width + 12)
                    ),
                    Style::default().fg(Color::Red),
                )));
            }
        }
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "图例: [待定][就绪][准备中][运行中][校验中]",
        Style::default().fg(Color::DarkGray),
    )));
    lines.push(Line::from(Span::styled(
        "      [返工中][完成][失败][已跳过][已取消]",
        Style::default().fg(Color::DarkGray),
    )));
    lines.push(Line::from(Span::styled(
        "      Tab 单任务视图 · 1-4 输出/校验/补丁/历史",
        Style::default().fg(Color::DarkGray),
    )));
    let paragraph = Paragraph::new(lines)
        .block(block)
        .wrap(Wrap { trim: false });
    frame.render_widget(paragraph, area);
}

fn task_status_color(status: TaskStatus) -> Color {
    match status {
        TaskStatus::Completed => Color::Green,
        TaskStatus::Failed => Color::Red,
        TaskStatus::Skipped | TaskStatus::Cancelled => Color::DarkGray,
        TaskStatus::Running | TaskStatus::Verifying => Color::Cyan,
        TaskStatus::Reworking => Color::Yellow,
        TaskStatus::Pending | TaskStatus::Ready | TaskStatus::Preparing => Color::Gray,
    }
}

fn draw_output_panel(frame: &mut Frame, state: &mut ClusterAppState, area: Rect) {
    state.load_patch_if_needed();
    let (title, lines) = match state.selected_task() {
        Some(task) => {
            let title = format!(
                " 实时输出 · {} · {} [{} · 尝试 {}/{}] ",
                task.task_id,
                truncate_chars(&task.title, 18),
                task.status.label(),
                task.attempt,
                task.max_attempts
            );
            let lines = build_conversation_lines(task);
            (title, lines)
        }
        None => (" 实时输出 ".to_string(), vec![Line::from("暂无任务")]),
    };
    let block = Block::default().borders(Borders::ALL).title(Span::styled(
        truncate_chars(&title, area.width.saturating_sub(2) as usize),
        Style::default().fg(Color::Cyan),
    ));
    let paragraph = Paragraph::new(lines)
        .block(block)
        .wrap(Wrap { trim: false });
    frame.render_widget(paragraph, area);
}

fn build_conversation_lines(task: &ClusterTaskView) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    if task.items.is_empty() {
        lines.push(Line::from(Span::styled(
            format!(
                "{}：{}",
                task.task_id,
                truncate_chars(&task.description.replace('\n', " "), 80)
            ),
            Style::default().fg(Color::DarkGray),
        )));
    }
    for item in &task.items {
        match item {
            ChatItem::User { text } => {
                lines.push(Line::from(Span::styled(
                    format!("Qihive › {}", truncate_chars(text, 120)),
                    Style::default().fg(Color::Cyan),
                )));
            }
            ChatItem::Assistant { text, streaming } => {
                let suffix = if *streaming { " ▍" } else { "" };
                lines.push(Line::from(format!(
                    "Qihive › {}{}",
                    truncate_chars(text, 400),
                    suffix
                )));
            }
            ChatItem::Tool {
                name,
                summary,
                status,
                result,
                ..
            } => {
                let color = match status {
                    ToolStatus::Done => Color::Green,
                    ToolStatus::Error | ToolStatus::Denied => Color::Red,
                    ToolStatus::Running | ToolStatus::WaitingApproval => Color::Yellow,
                    ToolStatus::Skipped => Color::DarkGray,
                };
                lines.push(Line::from(vec![
                    Span::styled(format!("[{}] ", status.label()), Style::default().fg(color)),
                    Span::raw(format!("{name} · {}", truncate_chars(summary, 80))),
                ]));
                if task.expand_tools {
                    if let Some(result) = result {
                        for line in result.lines().take(8) {
                            lines.push(Line::from(Span::styled(
                                format!("    ↳ {}", truncate_chars(line, 120)),
                                Style::default().fg(Color::DarkGray),
                            )));
                        }
                    }
                } else if let Some(result) = result {
                    lines.push(Line::from(Span::styled(
                        format!("    ↳ {}", truncate_chars(&result.replace('\n', " "), 80)),
                        Style::default().fg(Color::DarkGray),
                    )));
                }
            }
            ChatItem::Notice { text } => {
                lines.push(Line::from(Span::styled(
                    format!("· {}", truncate_chars(text, 160)),
                    Style::default().fg(Color::Yellow),
                )));
            }
            ChatItem::Error { text } => {
                lines.push(Line::from(Span::styled(
                    format!("错误：{}", truncate_chars(text, 200)),
                    Style::default().fg(Color::Red),
                )));
            }
        }
    }
    if let Some(error) = &task.error {
        lines.push(Line::from(Span::styled(
            format!("✗ 任务错误 [{}]：{}", error.code, error.message),
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        )));
    }
    lines
}

fn draw_detail_panel(frame: &mut Frame, state: &ClusterAppState, area: Rect) {
    let title = format!(
        " 校验与 Diff · {}（按 v 切换，Tab 单任务） ",
        state.detail_view.label()
    );
    let block = Block::default().borders(Borders::ALL).title(Span::styled(
        truncate_chars(&title, area.width.saturating_sub(2) as usize),
        Style::default().fg(Color::Cyan),
    ));
    let lines = match state.selected_task() {
        Some(task) => match state.detail_view {
            DetailView::Output => build_conversation_lines(task),
            DetailView::Verification => build_verification_lines(task),
            DetailView::Patch => build_patch_lines(task),
            DetailView::History => build_history_lines(task),
        },
        None => vec![Line::from("暂无任务")],
    };
    let paragraph = Paragraph::new(lines)
        .block(block)
        .scroll((state.detail_scroll, 0))
        .wrap(Wrap { trim: false });
    frame.render_widget(paragraph, area);
}

fn draw_single_task_panel(frame: &mut Frame, state: &mut ClusterAppState, area: Rect) {
    state.load_patch_if_needed();
    let (title, lines) = match state.selected_task() {
        Some(task) => {
            let title = format!(
                " 单任务视图 · {} · {} [{} · 尝试 {}/{}] · {} ",
                task.task_id,
                truncate_chars(&task.title, 20),
                task.status.label(),
                task.attempt,
                task.max_attempts,
                state.detail_view.label()
            );
            let lines = match state.detail_view {
                DetailView::Output => build_conversation_lines(task),
                DetailView::Verification => build_verification_lines(task),
                DetailView::Patch => build_patch_lines(task),
                DetailView::History => build_history_lines(task),
            };
            (title, lines)
        }
        None => (" 单任务视图 ".to_string(), vec![Line::from("暂无任务")]),
    };
    let block = Block::default().borders(Borders::ALL).title(Span::styled(
        truncate_chars(&title, area.width.saturating_sub(2) as usize),
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    ));
    let paragraph = Paragraph::new(lines)
        .block(block)
        .scroll((state.detail_scroll, 0))
        .wrap(Wrap { trim: false });
    frame.render_widget(paragraph, area);
}

fn build_verification_lines(task: &ClusterTaskView) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    if let Some(diff) = &task.diff_stat {
        lines.push(Line::from(format!(
            "变更：{}",
            truncate_chars(&diff.replace('\n', " "), 100)
        )));
    }
    let Some(result) = &task.verification else {
        lines.push(Line::from("最近校验：未开始"));
        if let Some(error) = &task.error {
            lines.push(Line::from(Span::styled(
                format!("错误 [{}]：", error.code),
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            )));
            for line in error.message.lines().take(6) {
                lines.push(Line::from(Span::styled(
                    format!("  {line}"),
                    Style::default().fg(Color::Red),
                )));
            }
        }
        return lines;
    };
    lines.push(Line::from(vec![
        Span::styled(
            format!("最近校验：{} ", result.verdict_label()),
            Style::default()
                .fg(match result.verdict {
                    crate::cluster::Verdict::Passed => Color::Green,
                    crate::cluster::Verdict::Failed => Color::Red,
                    crate::cluster::Verdict::Error => Color::Yellow,
                })
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            "(verifier={}, attempt {}, degraded={})",
            result.verifier,
            result.attempt,
            if result.degraded { "是" } else { "否" }
        )),
    ]));
    lines.push(Line::from(format!(
        "摘要：{}",
        truncate_chars(&result.summary.replace('\n', " "), 160)
    )));
    if let Some(reason) = &result.degraded_reason {
        lines.push(Line::from(Span::styled(
            format!("降级原因：{}", truncate_chars(reason, 140)),
            Style::default().fg(Color::Yellow),
        )));
    }
    for check in &result.checks {
        let status = if check.passed { "通过" } else { "失败" };
        let line = format!(
            "- {status} {}：{}",
            check.name,
            truncate_chars(&check.output_excerpt.replace('\n', " "), 90)
        );
        lines.push(Line::from(Span::styled(
            line,
            Style::default().fg(if check.passed {
                Color::Green
            } else {
                Color::Red
            }),
        )));
    }
    for issue in &result.issues {
        let severity = match issue.severity {
            IssueSeverity::Info => "info",
            IssueSeverity::Warning => "warning",
            IssueSeverity::Error => "error",
        };
        lines.push(Line::from(Span::styled(
            format!("问题[{severity}]：{}", truncate_chars(&issue.message, 120)),
            Style::default().fg(Color::Yellow),
        )));
    }
    if let Some(feedback) = &result.feedback {
        lines.push(Line::from(format!(
            "返工反馈：{}",
            truncate_chars(&feedback.replace('\n', " "), 140)
        )));
    }
    lines
}

fn build_patch_lines(task: &ClusterTaskView) -> Vec<Line<'static>> {
    match &task.patch_excerpt {
        Some(text) if !text.trim().is_empty() => text
            .lines()
            .take(80)
            .map(|line| Line::from(truncate_chars(line, 160)))
            .collect(),
        _ => vec![Line::from("暂无补丁内容（按 v 切换回校验详情）")],
    }
}

fn build_history_lines(task: &ClusterTaskView) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    lines.push(Line::from(format!(
        "任务 {} · 状态：{} · 尝试：{}/{}",
        task.task_id,
        task.status.label(),
        task.attempt,
        task.max_attempts
    )));
    if let Some(branch) = &task.branch {
        lines.push(Line::from(format!("分支：{branch}")));
    }
    if let Some(commit) = &task.commit_sha {
        lines.push(Line::from(format!("最近提交：{commit}")));
    }
    lines.push(Line::from(format!(
        "Tokens：{}，轮次：{}",
        task.tokens_used, task.turns_used
    )));
    if let Some(error) = &task.error {
        lines.push(Line::from(Span::styled(
            format!("错误 [{}]：{}", error.code, error.message),
            Style::default().fg(Color::Red),
        )));
    }
    if task.attempts_history.is_empty() {
        lines.push(Line::from("暂无尝试历史"));
    } else {
        for item in &task.attempts_history {
            lines.push(Line::from(format!("- {}", truncate_chars(item, 140))));
        }
    }
    lines
}

fn draw_event_panel(frame: &mut Frame, state: &ClusterAppState, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(Span::styled(
        " 事件 / 提示 ",
        Style::default().fg(Color::Cyan),
    ));
    let max_lines = area.height.saturating_sub(2).max(1) as usize;
    let lines: Vec<Line<'static>> = state
        .events
        .iter()
        .rev()
        .take(max_lines)
        .rev()
        .map(|line| Line::from(truncate_chars(line, area.width.saturating_sub(2) as usize)))
        .collect();
    let paragraph = Paragraph::new(lines).block(block);
    frame.render_widget(paragraph, area);
}

fn draw_help_bar(frame: &mut Frame, area: Rect) {
    let text = "Tab 单任务/多面板 · ↑↓ 选任务 · 1-4 输出/校验/补丁/历史 · v 切换视图 · Enter/Ctrl+T 展开工具 · PgUp/PgDn 滚动 · c 取消任务 · C 取消 Run · q 退出";
    let paragraph = Paragraph::new(Line::from(Span::styled(
        truncate_chars(text, area.width as usize),
        Style::default().fg(Color::DarkGray),
    )));
    frame.render_widget(paragraph, area);
}

fn draw_confirm_modal(frame: &mut Frame, area: Rect) {
    let popup_width = area.width.saturating_sub(2).clamp(16, 60);
    let popup_height = area.height.saturating_sub(2).clamp(5, 7);
    let popup = Rect {
        x: area.x + (area.width.saturating_sub(popup_width)) / 2,
        y: area.y + (area.height.saturating_sub(popup_height)) / 2,
        width: popup_width,
        height: popup_height,
    };
    frame.render_widget(Clear, popup);
    let block = Block::default().borders(Borders::ALL).title(" 确认退出 ");
    let text = vec![
        Line::from("Run 仍在运行，确定取消全部任务并退出？"),
        Line::from("选择退出将协作式取消 Run 并保存快照，可用 resume 继续。"),
        Line::from("按 y 确认退出 / 按 n 或 Esc 继续运行"),
    ];
    let paragraph = Paragraph::new(text).block(block).wrap(Wrap { trim: false });
    frame.render_widget(paragraph, popup);
}

// ---------------------------------------------------------------------------
// 终端事件循环
// ---------------------------------------------------------------------------

enum InputEvent {
    Key(KeyEvent),
    Resize,
}

fn spawn_input_thread(tx: UnboundedSender<InputEvent>) {
    std::thread::spawn(move || loop {
        match event::read() {
            Ok(Event::Key(key)) => {
                if tx.send(InputEvent::Key(key)).is_err() {
                    break;
                }
            }
            Ok(Event::Resize(_, _)) => {
                if tx.send(InputEvent::Resize).is_err() {
                    break;
                }
            }
            Ok(_) => {}
            Err(_) => break,
        }
    });
}

async fn next_cluster_event(
    receiver: &mut Option<broadcast::Receiver<Arc<SequencedClusterEvent>>>,
) -> Option<Result<Arc<SequencedClusterEvent>, broadcast::error::RecvError>> {
    match receiver.as_mut() {
        Some(rx) => Some(rx.recv().await),
        None => std::future::pending().await,
    }
}

/// 在同一进程内运行 TUI 与调度器，返回调度器最终结果
pub async fn run_tui_with_scheduler<F>(
    state: ClusterAppState,
    bus: Arc<ClusterEventBus>,
    cancel: CancellationToken,
    scheduler: F,
    task_cancels: Option<TaskCancelRegistry>,
) -> AppResult<RunSummary>
where
    F: std::future::Future<Output = AppResult<RunSummary>> + Send + 'static,
{
    let receiver = Some(bus.subscribe());
    let handle = tokio::spawn(scheduler);
    let tui_result = run_cluster_tui(state, receiver, cancel.clone(), task_cancels).await;
    if tui_result.is_err() {
        // 若 TUI 因错误提前退出，确保调度器被取消并完成快照收尾
        cancel.cancel();
    }
    match handle.await {
        Ok(Ok(summary)) => {
            tui_result?;
            Ok(summary)
        }
        Ok(Err(err)) => {
            tui_result?;
            Err(err)
        }
        Err(join_error) => {
            tui_result?;
            Err(AppError::msg(format!("调度任务异常结束：{join_error}")))
        }
    }
}

/// 只读回放已有 Run 事件（`qihive attach`）
pub async fn run_attach_tui(
    snapshot: RunSnapshot,
    plan: Plan,
    tasks: Vec<TaskSnapshot>,
    events: Vec<SequencedClusterEvent>,
) -> AppResult<()> {
    let state = ClusterAppState::from_attach(&snapshot, &plan, &tasks, &events);
    run_cluster_tui(state, None, CancellationToken::new(), None).await
}

/// 终端 TUI 主循环（退出时恢复终端）
pub async fn run_cluster_tui(
    mut state: ClusterAppState,
    mut receiver: Option<broadcast::Receiver<Arc<SequencedClusterEvent>>>,
    cancel_run: CancellationToken,
    task_cancels: Option<TaskCancelRegistry>,
) -> AppResult<()> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(AppError::msg(
            "当前不是交互式终端，无法启动集群 TUI；请使用 --print 或 --json。",
        ));
    }
    enable_raw_mode().map_err(|err| AppError::msg(format!("启用终端原始模式失败：{err}")))?;
    let mut stdout = io::stdout();
    if let Err(err) = execute!(
        stdout,
        EnterAlternateScreen,
        EnableBracketedPaste,
        cursor::Hide
    ) {
        let _ = disable_raw_mode();
        return Err(AppError::msg(format!("初始化终端界面失败：{err}")));
    }
    let mut terminal = match Terminal::new(CrosstermBackend::new(stdout)) {
        Ok(terminal) => terminal,
        Err(err) => {
            let _ = disable_raw_mode();
            let _ = execute!(io::stdout(), LeaveAlternateScreen, cursor::Show);
            return Err(AppError::msg(format!("创建终端界面失败：{err}")));
        }
    };
    let result = cluster_event_loop(
        &mut terminal,
        &mut state,
        &mut receiver,
        &cancel_run,
        task_cancels.as_ref(),
    )
    .await;
    let _ = disable_raw_mode();
    let _ = execute!(
        terminal.backend_mut(),
        DisableBracketedPaste,
        LeaveAlternateScreen,
        cursor::Show
    );
    let _ = terminal.show_cursor();
    result
}

async fn cluster_event_loop<B: Backend>(
    terminal: &mut Terminal<B>,
    state: &mut ClusterAppState,
    receiver: &mut Option<broadcast::Receiver<Arc<SequencedClusterEvent>>>,
    cancel_run: &CancellationToken,
    task_cancels: Option<&TaskCancelRegistry>,
) -> AppResult<()> {
    let (input_tx, mut input_rx) = mpsc::unbounded_channel::<InputEvent>();
    spawn_input_thread(input_tx);
    let mut ticker = tokio::time::interval(Duration::from_millis(250));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        if state.dirty {
            terminal
                .draw(|frame| draw_cluster(frame, state))
                .map_err(|err| AppError::msg(format!("绘制集群界面失败：{err}")))?;
            state.dirty = false;
        }
        tokio::select! {
            _ = ticker.tick() => {
                state.tick();
            }
            input = input_rx.recv() => {
                match input {
                    Some(InputEvent::Key(key)) => {
                        state.handle_key(key, cancel_run, task_cancels);
                    }
                    Some(InputEvent::Resize) => {
                        state.dirty = true;
                    }
                    None => break,
                }
            }
            event = next_cluster_event(receiver) => {
                match event {
                    Some(Ok(sequenced)) => state.apply_sequenced(&sequenced),
                    Some(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                        state.push_log(format!("事件过快，已跳过 {skipped} 条广播（可从 events.jsonl 回放）"));
                    }
                    Some(Err(broadcast::error::RecvError::Closed)) => {
                        *receiver = None;
                    }
                    None => {}
                }
            }
        }
        if state.should_quit {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        CheckResult, Issue, PlanMetadata, Task, TaskKind, TaskSummary, Verdict, VerificationResult,
    };
    use ratatui::backend::TestBackend;

    fn sample_plan() -> Plan {
        let mut t1 = Task::new("t1", "定义接口", "创建接口文件");
        t1.acceptance_criteria = vec!["接口存在".into()];
        t1.kind = TaskKind::Implement;
        let mut t2 = Task::new("t2", "实现核心逻辑", "实现核心逻辑");
        t2.depends_on = vec!["t1".into()];
        t2.acceptance_criteria = vec!["测试通过".into()];
        Plan {
            goal: "实现示例功能".into(),
            tasks: vec![t1, t2],
            notes: String::new(),
            metadata: PlanMetadata::default(),
        }
    }

    fn sample_verification(passed: bool) -> VerificationResult {
        VerificationResult {
            task_id: "t1".into(),
            attempt: 1,
            verifier: "command".into(),
            verdict: if passed {
                Verdict::Passed
            } else {
                Verdict::Failed
            },
            passed,
            score: None,
            summary: if passed {
                "校验通过".into()
            } else {
                "校验失败".into()
            },
            checks: vec![CheckResult {
                name: "command:cargo test".into(),
                passed,
                exit_code: Some(if passed { 0 } else { 1 }),
                duration_ms: 10,
                output_excerpt: if passed {
                    "全部通过".into()
                } else {
                    "测试失败".into()
                },
                truncated: false,
            }],
            issues: if passed {
                Vec::new()
            } else {
                vec![Issue {
                    severity: IssueSeverity::Error,
                    message: "测试未通过".into(),
                    file: None,
                    line: None,
                    suggestion: Some("修复测试".into()),
                }]
            },
            feedback: if passed {
                None
            } else {
                Some("请修复失败的测试".into())
            },
            degraded: false,
            degraded_reason: None,
            unverified: false,
            commit_sha: Some("abc".into()),
            diff_sha256: Some("def".into()),
            duration_ms: 12,
        }
    }

    fn render_to_text(state: &mut ClusterAppState, width: u16, height: u16) -> String {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| draw_cluster(frame, state)).unwrap();
        let buffer = terminal.backend().buffer();
        let mut lines = Vec::new();
        for y in 0..buffer.area.height {
            let mut line = String::new();
            let mut skip_cells = 0usize;
            for x in 0..buffer.area.width {
                if skip_cells > 0 {
                    skip_cells -= 1;
                    continue;
                }
                let cell = &buffer[(x, y)];
                let symbol = cell.symbol();
                line.push_str(symbol);
                skip_cells = crate::tui::text::display_width(symbol).saturating_sub(1);
            }
            lines.push(line);
        }
        lines.join("\n")
    }

    fn sample_state() -> ClusterAppState {
        let mut state = ClusterAppState::new(
            "run-tui-1",
            "实现示例功能",
            "openai",
            "mock",
            2,
            3,
            1000,
            1800,
            None,
            false,
        );
        state.apply_event(&ClusterEvent::RunStarted {
            run_id: "run-tui-1".into(),
            goal: "实现示例功能".into(),
            repo_root: ".".into(),
            base_commit: "0".repeat(40),
            agents: 2,
            budget_total_tokens: 1000,
        });
        state.apply_event(&ClusterEvent::PlanCreated {
            plan: sample_plan(),
        });
        state
    }

    #[test]
    fn test_cluster_state_ingests_events_and_supports_selection_detail_view() {
        let mut state = sample_state();
        assert_eq!(state.task_order, vec!["t1".to_string(), "t2".to_string()]);
        assert_eq!(state.selected_task().unwrap().task_id, "t1");
        assert!(!state.planning);
        assert_eq!(state.tasks["t2"].status, TaskStatus::Pending);

        state.apply_event(&ClusterEvent::TaskStatusChanged {
            task_id: "t1".into(),
            from: TaskStatus::Ready,
            to: TaskStatus::Running,
            attempt: 1,
            reason: Some("开始".into()),
        });
        state.apply_event(&ClusterEvent::WorkerStarted {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            session_id: "session-1".into(),
            branch: "qihive/run-tui-1/t1".into(),
        });
        state.apply_event(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::TextDelta("正在实现接口".into()),
        });
        state.apply_event(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::ToolCallStarted {
                id: "call-1".into(),
                name: "write_file".into(),
                arguments: "{}".into(),
                summary: "写入 src/api.rs".into(),
                read_only: false,
            },
        });
        state.apply_event(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::ToolResult {
                id: "call-1".into(),
                name: "write_file".into(),
                content: "已写入".into(),
                is_error: false,
            },
        });
        state.apply_event(&ClusterEvent::BudgetUpdated {
            spent_total_tokens: 420,
            limit_total_tokens: 1000,
            spent_task_tokens: 420,
            limit_task_tokens: 200000,
            ratio: 0.42,
        });
        assert_eq!(state.spent_tokens, 420);
        assert!((state.budget_ratio() - 0.42).abs() < 0.001);
        assert_eq!(state.active_count(), 1);

        state.apply_event(&ClusterEvent::VerificationStarted {
            task_id: "t1".into(),
            attempt: 1,
            verifier: "command".into(),
        });
        state.apply_event(&ClusterEvent::VerificationFinished {
            task_id: "t1".into(),
            attempt: 1,
            result: sample_verification(false),
        });
        state.apply_event(&ClusterEvent::ReworkScheduled {
            task_id: "t1".into(),
            next_attempt: 2,
            feedback: "请修复失败的测试".into(),
        });
        let t1 = &state.tasks["t1"];
        assert!(t1.verification.is_some());
        assert!(t1
            .attempts_history
            .iter()
            .any(|line| line.contains("未通过")));
        assert!(t1.items.iter().any(
            |item| matches!(item, ChatItem::Assistant { text, .. } if text.contains("正在实现接口"))
        ));
        assert!(t1.items.iter().any(|item| matches!(
            item,
            ChatItem::Tool {
                status: ToolStatus::Done,
                ..
            }
        )));

        // 方向键切换选中任务、v 切换详情视图、Enter 展开工具
        let cancel = CancellationToken::new();
        state.handle_key(
            KeyEvent::new(KeyCode::Down, KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert_eq!(state.selected_task().unwrap().task_id, "t2");
        state.handle_key(
            KeyEvent::new(KeyCode::Char('v'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert_eq!(state.detail_view, DetailView::Patch);
        state.handle_key(
            KeyEvent::new(KeyCode::Char('v'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert_eq!(state.detail_view, DetailView::History);
        state.handle_key(
            KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert_eq!(state.detail_scroll, 5);
    }

    #[test]
    fn test_cluster_state_run_finished_applies_summary_and_quit_behavior() {
        let mut state = sample_state();
        // 运行中按 q 需要确认，不立即退出
        let cancel = CancellationToken::new();
        state.handle_key(
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert!(state.confirm_quit);
        assert!(!state.should_quit);
        state.handle_key(
            KeyEvent::new(KeyCode::Char('n'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert!(!state.confirm_quit);
        // Ctrl+Q 确认 y 后触发取消令牌并退出
        state.handle_key(
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
            &cancel,
            None,
        );
        assert!(state.confirm_quit);
        state.handle_key(
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert!(cancel.is_cancelled());
        assert!(state.should_quit);

        let mut finished = sample_state();
        let summary = RunSummary {
            run_id: "run-tui-1".into(),
            goal: "实现示例功能".into(),
            status: RunStatus::Completed,
            tasks: vec![TaskSummary {
                task_id: "t1".into(),
                title: "定义接口".into(),
                status: TaskStatus::Completed,
                attempts: 1,
                tokens_used: 420,
                turns_used: 2,
                branch: Some("qihive/run-tui-1/t1".into()),
                commit_sha: Some("abc".into()),
                verification: Some(sample_verification(true)),
                error: None,
            }],
            total_tokens: 420,
            total_turns: 2,
            duration_ms: 100,
            models: crate::cluster::ModelRoles::shared("mock"),
            role_usage: crate::cluster::RoleUsage {
                planner_tokens: 100,
                worker_tokens: 300,
                verifier_tokens: 20,
                compaction_tokens: 0,
            },
            merge: None,
            integration_branch: None,
            report_path: Some("/tmp/report.md".into()),
            patches_dir: Some("/tmp/patches".into()),
            cost_micros: None,
            metrics_path: None,
            sandbox_backend: None,
        };
        finished.apply_event(&ClusterEvent::RunFinished { summary });
        assert!(finished.finished);
        assert_eq!(finished.status, RunStatus::Completed);
        assert_eq!(finished.report_path.as_deref(), Some("/tmp/report.md"));
        assert_eq!(finished.tasks["t1"].status, TaskStatus::Completed);
        // 结束后 q 直接退出不弹确认
        finished.handle_key(
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE),
            &CancellationToken::new(),
            None,
        );
        assert!(finished.should_quit);
        assert!(!finished.confirm_quit);
    }

    #[test]
    fn test_cluster_state_cancel_task_and_shell_audit_log() {
        let mut state = sample_state();
        let registry: TaskCancelRegistry = Arc::new(std::sync::Mutex::new(Default::default()));
        let token = CancellationToken::new();
        registry
            .lock()
            .unwrap()
            .insert("t1".to_string(), token.clone());
        state.apply_event(&ClusterEvent::TaskStatusChanged {
            task_id: "t1".into(),
            from: TaskStatus::Ready,
            to: TaskStatus::Running,
            attempt: 1,
            reason: None,
        });
        state.handle_key(
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE),
            &CancellationToken::new(),
            Some(&registry),
        );
        assert!(token.is_cancelled());
        state.apply_event(&ClusterEvent::ShellAudit {
            command: "git push origin main".into(),
            allowed: false,
            reason: Some("包含禁止的命令组合 git push".into()),
        });
        assert!(state
            .events
            .iter()
            .any(|line| line.contains("ShellAudit 拒绝")));
    }

    #[test]
    fn test_cluster_render_test_backend_shows_all_panels_and_narrow_terminal_safe() {
        let mut state = sample_state();
        state.apply_event(&ClusterEvent::TaskStatusChanged {
            task_id: "t1".into(),
            from: TaskStatus::Ready,
            to: TaskStatus::Running,
            attempt: 1,
            reason: None,
        });
        state.apply_event(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::TextDelta("流式输出测试".into()),
        });
        state.apply_event(&ClusterEvent::VerificationFinished {
            task_id: "t1".into(),
            attempt: 1,
            result: sample_verification(false),
        });
        state.apply_event(&ClusterEvent::BudgetUpdated {
            spent_total_tokens: 500,
            limit_total_tokens: 1000,
            spent_task_tokens: 500,
            limit_task_tokens: 200000,
            ratio: 0.5,
        });
        let text = render_to_text(&mut state, 120, 32);
        assert!(text.contains("Qihive Run"), "顶部状态栏缺失：{text}");
        assert!(text.contains("任务 DAG"));
        assert!(text.contains("实时输出"));
        assert!(text.contains("校验与 Diff"));
        assert!(text.contains("事件 / 提示"));
        assert!(text.contains("流式输出测试"));
        assert!(text.contains("预算 500/1000"));

        // 窄终端不得 panic
        let mut narrow = Terminal::new(TestBackend::new(20, 8)).unwrap();
        narrow
            .draw(|frame| draw_cluster(frame, &mut state))
            .unwrap();
        let tiny = Terminal::new(TestBackend::new(5, 2)).unwrap();
        let _ = tiny;
        let mut tiny_state = sample_state();
        let mut tiny_terminal = Terminal::new(TestBackend::new(5, 2)).unwrap();
        tiny_terminal
            .draw(|frame| draw_cluster(frame, &mut tiny_state))
            .unwrap();
    }

    #[test]
    fn test_cluster_state_from_attach_replays_snapshot_and_events() {
        let plan = sample_plan();
        let snapshot = RunSnapshot {
            meta: RunMeta {
                run_id: "run-attach-1".into(),
                goal: "实现示例功能".into(),
                repo_root: ".".into(),
                base_commit: "0".repeat(40),
                current_branch: "main".into(),
                working_tree_dirty: false,
                provider: "openai".into(),
                model: "mock".into(),
                agents: 2,
                max_attempts: 3,
                created_at: "t0".into(),
                updated_at: "t1".into(),
            },
            status: RunStatus::Completed,
            total_tokens: 420,
            total_turns: 2,
            budget: RunBudget::default(),
            started_at_unix: Some(now_unix()),
            verify_mode: Default::default(),
            no_auto_verify: false,
            verify_commands: Vec::new(),
            allow_shell: false,
            allow_planner_commands: false,
            keep_worktrees: false,
            planner_model: None,
            verifier_model: None,
            merge_strategy: crate::cluster::MergeStrategy::None,
            planner_tokens: 0,
            verifier_tokens: 0,
            compaction_tokens: 0,
            format_version: Some(crate::cluster::RUN_FORMAT_VERSION),
            router_mode: Default::default(),
            summarizer_model: None,
            fallback_models: Vec::new(),
            max_model_retries: None,
            provider_max_concurrency: None,
            max_cost_micros: None,
            cost_micros: None,
            sandbox_backend: None,
            last_event_seq: None,
        };
        let task = TaskSnapshot {
            task_id: "t1".into(),
            title: "定义接口".into(),
            status: TaskStatus::Completed,
            attempt: 1,
            max_attempts: 3,
            branch: Some("qihive/run-attach-1/t1".into()),
            worktree: None,
            base_commit: None,
            run_base_commit: None,
            worktree_removed: true,
            commits: Vec::new(),
            session_id: None,
            tokens_used: 420,
            turns_used: 2,
            last_verification: Some(sample_verification(true)),
            error: None,
            updated_at: "t1".into(),
            context_checkpoints: Vec::new(),
            output_count: 0,
            model_fallbacks: Vec::new(),
            scope_leases: Vec::new(),
        };
        let events = vec![SequencedClusterEvent {
            seq: 1,
            ts: "t0".into(),
            event: ClusterEvent::RunFinished {
                summary: RunSummary {
                    run_id: "run-attach-1".into(),
                    goal: "实现示例功能".into(),
                    status: RunStatus::Completed,
                    tasks: Vec::new(),
                    total_tokens: 420,
                    total_turns: 2,
                    duration_ms: 10,
                    models: crate::cluster::ModelRoles::shared("mock"),
                    role_usage: crate::cluster::RoleUsage::default(),
                    merge: None,
                    integration_branch: None,
                    report_path: None,
                    patches_dir: None,
                    cost_micros: None,
                    metrics_path: None,
                    sandbox_backend: None,
                },
            },
        }];
        let state = ClusterAppState::from_attach(&snapshot, &plan, &[task], &events);
        assert!(state.read_only);
        assert!(state.finished);
        assert_eq!(state.status, RunStatus::Completed);
        assert_eq!(state.tasks["t1"].status, TaskStatus::Completed);
        assert!(!state.task_order.is_empty());
    }

    #[test]
    fn test_cluster_tui_single_task_view_switches_output_verification_patch_and_history() {
        let dir = tempfile::tempdir().unwrap();
        let patches = dir.path().join("patches");
        std::fs::create_dir_all(&patches).unwrap();
        std::fs::write(
            patches.join("t1.diff"),
            "diff --git a/demo.txt b/demo.txt\n--- a/demo.txt\n+++ b/demo.txt\n@@ -0,0 +1 @@\n+hello diff\n",
        )
        .unwrap();
        let mut state = sample_state();
        state.run_dir = Some(dir.path().to_path_buf());
        state.apply_event(&ClusterEvent::TaskStatusChanged {
            task_id: "t1".into(),
            from: TaskStatus::Ready,
            to: TaskStatus::Running,
            attempt: 1,
            reason: None,
        });
        state.apply_event(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::TextDelta("单任务实时输出内容".into()),
        });
        state.apply_event(&ClusterEvent::VerificationFinished {
            task_id: "t1".into(),
            attempt: 1,
            result: sample_verification(false),
        });
        let cancel = CancellationToken::new();
        // 数字键 1：单任务实时输出
        state.handle_key(
            KeyEvent::new(KeyCode::Char('1'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert!(state.single_task_view);
        assert_eq!(state.detail_view, DetailView::Output);
        let output_text = render_to_text(&mut state, 100, 28);
        assert!(output_text.contains("单任务视图"));
        assert!(output_text.contains("单任务实时输出内容"));
        assert!(output_text.contains("实时输出"));
        // 数字键 2：校验结果
        state.handle_key(
            KeyEvent::new(KeyCode::Char('2'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        let verify_text = render_to_text(&mut state, 100, 28);
        assert!(verify_text.contains("校验结果"));
        assert!(verify_text.contains("最近校验"));
        // 数字键 3：补丁 Diff
        state.handle_key(
            KeyEvent::new(KeyCode::Char('3'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        let patch_text = render_to_text(&mut state, 100, 28);
        assert!(patch_text.contains("补丁 Diff"));
        assert!(patch_text.contains("hello diff"));
        // 数字键 4：历史尝试
        state.handle_key(
            KeyEvent::new(KeyCode::Char('4'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        let history_text = render_to_text(&mut state, 100, 28);
        assert!(history_text.contains("历史尝试"));
        assert!(history_text.contains("任务 t1"));
        // v 循环视图
        state.handle_key(
            KeyEvent::new(KeyCode::Char('v'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert_eq!(state.detail_view, DetailView::Output);
        // Tab 返回多面板
        state.handle_key(
            KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE),
            &cancel,
            None,
        );
        assert!(!state.single_task_view);
        assert_ne!(state.detail_view, DetailView::Output);
        let multi_text = render_to_text(&mut state, 100, 28);
        assert!(multi_text.contains("任务 DAG"));
        assert!(multi_text.contains("校验与 Diff"));
    }

    #[test]
    fn test_cluster_tui_error_display_and_narrow_single_view_safe() {
        let mut state = sample_state();
        state.apply_event(&ClusterEvent::TaskStatusChanged {
            task_id: "t1".into(),
            from: TaskStatus::Ready,
            to: TaskStatus::Failed,
            attempt: 3,
            reason: Some("尝试耗尽".into()),
        });
        state.tasks.get_mut("t1").unwrap().error = Some(crate::cluster::TaskFailure {
            code: "attempts_exhausted".into(),
            message: "任务多次校验失败，已耗尽尝试次数".into(),
        });
        let cancel = CancellationToken::new();
        state.handle_key(
            KeyEvent::new(KeyCode::Char('1'), KeyModifiers::NONE),
            &cancel,
            None,
        );
        let wide = render_to_text(&mut state, 100, 24);
        assert!(wide.contains("错误"));
        assert!(wide.contains("attempts_exhausted"));
        // 窄终端单任务视图：不 panic 且显示内容
        let narrow = render_to_text(&mut state, 34, 12);
        assert!(narrow.contains("单任务视图") || narrow.contains("错误"));
        // 窄终端多面板：纵向堆叠且不 panic
        state.handle_key(
            KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE),
            &cancel,
            None,
        );
        let narrow_multi = render_to_text(&mut state, 44, 16);
        assert!(!narrow_multi.trim().is_empty());
        // 极小终端显示尺寸提示
        let tiny = render_to_text(&mut state, 12, 4);
        assert!(tiny.contains("终端尺寸过小"));
    }
}
