//! 上下文引擎（M2.1）：窗口预算、投影、摘要压缩、输出落盘与校准的协调者。
//!
//! 设计要点：
//! - canonical 历史与 Session 始终完整保留，不因压缩被改写；
//! - 请求前按“系统提示词 + 工具定义 + 投影消息”估算 token，超过
//!   `compact_trigger_ratio` 时把最旧可压缩区间摘要到 `compact_target_ratio`；
//! - 摘要失败/超时/预算不足时走确定性回退并标记 `degraded`；
//! - 仍超可用窗口时返回结构化 `context_overflow`，不静默截断当前任务提示。

use crate::error::AppError;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::error::AppResult;
use crate::event::{AgentEvent, EventSink};
use crate::provider::{
    ChatMessage, ChatRequest, ModelErrorClass, Provider, Role, StreamEvent, ToolChoice,
    ToolDefinition, Usage,
};
use crate::util::{format_utc, now_unix};

use super::compact::{
    build_summary_prompt, deterministic_summary, parse_summary_arguments,
    submit_compaction_summary_schema, CheckpointStore, CompactionCheckpoint, CompactionStrategy,
    CompactionSummary, COMPACTION_SUMMARY_TOOL,
};
use super::projection::{
    build_projected_messages, first_user_index, next_compress_range, summary_message,
    truncate_projected_tool_results, ContextAction, ProjectedContext,
};
use super::spill::OutputSpillStore;
use super::tokens::{ModelProfile, TokenEstimator};

/// 上下文管理模式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum ContextMode {
    /// 托管模式：窗口预算、自动摘要压缩、工具输出落盘与投影裁剪
    #[default]
    #[value(name = "managed")]
    Managed,
    /// 兼容模式：与 M1 行为一致，不压缩、不落盘、投影完整历史
    #[value(name = "legacy")]
    Legacy,
}

impl ContextMode {
    /// 名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Managed => "managed",
            Self::Legacy => "legacy",
        }
    }

    /// 解析名称
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "managed" => Some(Self::Managed),
            "legacy" => Some(Self::Legacy),
            _ => None,
        }
    }
}

/// 上下文引擎配置（`[context]` 配置段与 CLI 合并后的结果）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextConfig {
    pub mode: ContextMode,
    pub compact_trigger_ratio: f64,
    pub compact_target_ratio: f64,
    pub keep_recent_turns: usize,
    pub estimate_safety_ratio: f64,
    pub max_compactions_per_request: usize,
    pub tool_output_spill_bytes: usize,
    pub tool_output_preview_chars: usize,
    pub max_inline_tool_result_chars: usize,
    pub max_spill_files_per_task: usize,
    pub summarizer_model: String,
    pub summarizer_max_output_tokens: u32,
    pub summarizer_timeout_secs: u64,
    pub summarizer_max_retries: u32,
    pub context_window_override: Option<u64>,
    pub max_output_tokens_override: Option<u32>,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            mode: ContextMode::Managed,
            compact_trigger_ratio: 0.80,
            compact_target_ratio: 0.50,
            keep_recent_turns: 6,
            estimate_safety_ratio: 0.15,
            max_compactions_per_request: 3,
            tool_output_spill_bytes: super::DEFAULT_SPILL_THRESHOLD_BYTES,
            tool_output_preview_chars: super::DEFAULT_SPILL_PREVIEW_CHARS,
            max_inline_tool_result_chars: 16_000,
            max_spill_files_per_task: 200,
            summarizer_model: String::new(),
            summarizer_max_output_tokens: 1_200,
            summarizer_timeout_secs: 30,
            summarizer_max_retries: 1,
            context_window_override: None,
            max_output_tokens_override: None,
        }
    }
}

impl ContextConfig {
    /// 校验配置合法性
    pub fn validate(&self) -> AppResult<()> {
        let check_ratio = |name: &str, value: f64| -> AppResult<()> {
            if !value.is_finite() || value <= 0.0 || value > 1.0 {
                return Err(AppError::msg(format!(
                    "{name} 必须在 (0, 1] 之间，当前为 {value}"
                )));
            }
            Ok(())
        };
        check_ratio("context.compact_trigger_ratio", self.compact_trigger_ratio)?;
        check_ratio("context.compact_target_ratio", self.compact_target_ratio)?;
        if self.compact_target_ratio > self.compact_trigger_ratio {
            return Err(AppError::msg(format!(
                "context.compact_target_ratio（{}）不能大于 compact_trigger_ratio（{}）",
                self.compact_target_ratio, self.compact_trigger_ratio
            )));
        }
        if self.keep_recent_turns > 100 {
            return Err(AppError::msg(format!(
                "context.keep_recent_turns 必须在 0～100 之间，当前为 {}",
                self.keep_recent_turns
            )));
        }
        if !self.estimate_safety_ratio.is_finite()
            || self.estimate_safety_ratio < 0.0
            || self.estimate_safety_ratio > 2.0
        {
            return Err(AppError::msg(format!(
                "context.estimate_safety_ratio 必须在 0～2 之间，当前为 {}",
                self.estimate_safety_ratio
            )));
        }
        if self.max_compactions_per_request > 10 {
            return Err(AppError::msg(format!(
                "context.max_compactions_per_request 必须在 0～10 之间，当前为 {}",
                self.max_compactions_per_request
            )));
        }
        if self.tool_output_spill_bytes > 64 * 1024 * 1024 {
            return Err(AppError::msg(format!(
                "context.tool_output_spill_bytes 不能超过 64MB，当前为 {}",
                self.tool_output_spill_bytes
            )));
        }
        if self.tool_output_preview_chars > 20_000 {
            return Err(AppError::msg(format!(
                "context.tool_output_preview_chars 不能超过 20000，当前为 {}",
                self.tool_output_preview_chars
            )));
        }
        if self.max_inline_tool_result_chars > 10_000_000 {
            return Err(AppError::msg(format!(
                "context.max_inline_tool_result_chars 过大：{}",
                self.max_inline_tool_result_chars
            )));
        }
        if self.summarizer_max_output_tokens == 0 || self.summarizer_max_output_tokens > 8192 {
            return Err(AppError::msg(format!(
                "context.summarizer_max_output_tokens 必须在 1～8192 之间，当前为 {}",
                self.summarizer_max_output_tokens
            )));
        }
        if self.summarizer_timeout_secs == 0 || self.summarizer_timeout_secs > 300 {
            return Err(AppError::msg(format!(
                "context.summarizer_timeout_secs 必须在 1～300 之间，当前为 {}",
                self.summarizer_timeout_secs
            )));
        }
        if self.summarizer_max_retries > 5 {
            return Err(AppError::msg(format!(
                "context.summarizer_max_retries 必须在 0～5 之间，当前为 {}",
                self.summarizer_max_retries
            )));
        }
        if let Some(window) = self.context_window_override {
            if !(1024..=2_000_000).contains(&window) {
                return Err(AppError::msg(format!(
                    "context.context_window 必须在 1024～2000000 之间，当前为 {window}"
                )));
            }
        }
        if let Some(output) = self.max_output_tokens_override {
            if output == 0 || output > 1_000_000 {
                return Err(AppError::msg(format!(
                    "context.max_output_tokens 必须在 1～1000000 之间，当前为 {output}"
                )));
            }
        }
        Ok(())
    }

    /// 落盘配置
    pub fn spill_config(&self) -> super::spill::SpillConfig {
        super::spill::SpillConfig {
            threshold_bytes: self.tool_output_spill_bytes,
            preview_chars: self.tool_output_preview_chars,
            max_file_bytes: super::DEFAULT_SPILL_MAX_FILE_BYTES,
        }
    }
}

/// 摘要器配置
#[derive(Clone)]
struct Summarizer {
    provider: Arc<dyn Provider>,
    model: String,
    max_output_tokens: u32,
    timeout_secs: u64,
    max_retries: u32,
}

/// 结构化上下文超限错误
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextOverflow {
    pub estimated_tokens: u64,
    pub available_window: u64,
    pub model: String,
    pub message: String,
}

/// 一次请求的投影结果
#[derive(Debug, Clone, Default)]
pub struct ProjectionOutcome {
    pub messages: Vec<ChatMessage>,
    pub estimated_tokens: u64,
    pub checkpoint_id: Option<String>,
    pub actions: Vec<ContextAction>,
    /// 本次投影新产生的检查点（调用方负责写入 Session v2 事件）
    pub checkpoints: Vec<CompactionCheckpoint>,
    pub overflow: Option<ContextOverflow>,
    pub projected: ProjectedContext,
}

#[derive(Debug, Default)]
struct EngineState {
    latest_checkpoint: Option<CompactionCheckpoint>,
    sequence: u32,
    loaded_from_store: bool,
}

/// 上下文引擎
pub struct ContextEngine {
    config: ContextConfig,
    profile: ModelProfile,
    model: String,
    estimator: Arc<TokenEstimator>,
    checkpoint_store: Option<CheckpointStore>,
    spill: Option<Arc<OutputSpillStore>>,
    summarizer: Option<Summarizer>,
    task_id: Option<String>,
    session_id: Mutex<Option<String>>,
    attempt: AtomicU32,
    compaction_enabled: bool,
    state: Mutex<EngineState>,
}

impl ContextEngine {
    /// 创建上下文引擎
    pub fn new(
        config: ContextConfig,
        mut profile: ModelProfile,
        model: impl Into<String>,
        estimator: Arc<TokenEstimator>,
        task_id: Option<String>,
    ) -> Self {
        if let Some(window) = config.context_window_override {
            profile.context_window = window.min(u32::MAX as u64) as u32;
            if profile.max_output_tokens > profile.context_window {
                profile.max_output_tokens = profile.context_window;
            }
        }
        if let Some(output) = config.max_output_tokens_override {
            profile.max_output_tokens = output.min(profile.context_window);
        }
        Self {
            config,
            profile,
            model: model.into(),
            estimator,
            checkpoint_store: None,
            spill: None,
            summarizer: None,
            task_id,
            session_id: Mutex::new(None),
            attempt: AtomicU32::new(1),
            compaction_enabled: true,
            state: Mutex::new(EngineState::default()),
        }
    }

    /// 配置
    pub fn config(&self) -> &ContextConfig {
        &self.config
    }

    /// 模型档案
    pub fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    /// 模型名
    pub fn model(&self) -> &str {
        &self.model
    }

    /// 估算器
    pub fn estimator(&self) -> &Arc<TokenEstimator> {
        &self.estimator
    }

    /// 落盘存储
    pub fn spill_store(&self) -> Option<&Arc<OutputSpillStore>> {
        self.spill.as_ref()
    }

    /// 设置检查点存储
    pub fn with_checkpoint_store(mut self, store: CheckpointStore) -> Self {
        let existing = store.existing_sequence();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.sequence = existing;
        drop(state);
        self.checkpoint_store = Some(store);
        self
    }

    /// 注入输出落盘存储（托管模式）
    pub fn with_spill(mut self, spill: Arc<OutputSpillStore>) -> Self {
        self.spill = Some(spill);
        self
    }

    /// 注入摘要器（复用角色 Provider）
    pub fn with_summarizer(
        mut self,
        provider: Arc<dyn Provider>,
        model: impl Into<String>,
    ) -> Self {
        let model = model.into();
        self.summarizer = Some(Summarizer {
            provider,
            model,
            max_output_tokens: self.config.summarizer_max_output_tokens,
            timeout_secs: self.config.summarizer_timeout_secs,
            max_retries: self.config.summarizer_max_retries,
        });
        self
    }

    /// 关闭模型摘要压缩（`--no-context-compaction`），但仍保留落盘与投影裁剪
    pub fn without_compaction(mut self) -> Self {
        self.compaction_enabled = false;
        self
    }

    /// 是否启用模型摘要压缩
    pub fn compaction_enabled(&self) -> bool {
        self.compaction_enabled
    }

    /// 设置 Session ID（用于检查点事件与运行目录）
    pub fn set_session_id(&self, session_id: impl Into<String>) {
        *self
            .session_id
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(session_id.into());
    }

    /// 设置尝试序号（Worker 返工尝试）
    pub fn set_attempt(&self, attempt: u32) {
        self.attempt.store(attempt.max(1), Ordering::Relaxed);
    }

    /// 尝试序号
    pub fn attempt(&self) -> u32 {
        self.attempt.load(Ordering::Relaxed)
    }

    /// 任务 ID
    pub fn task_id(&self) -> Option<&str> {
        self.task_id.as_deref()
    }

    /// 从 Session 恢复检查点（校验摘要 JSON 与 to_message_index，不合法则忽略）
    pub fn restore_checkpoint(
        &self,
        checkpoint: Option<CompactionCheckpoint>,
        history_len: usize,
    ) -> bool {
        let Some(checkpoint) = checkpoint else {
            return false;
        };
        if checkpoint.to_message_index > history_len
            || checkpoint.from_message_index > checkpoint.to_message_index
            || checkpoint.summary.goal_and_constraints.trim().is_empty()
        {
            return false;
        }
        let n = checkpoint
            .id
            .rsplit('-')
            .next()
            .and_then(|part| part.parse::<u32>().ok())
            .unwrap_or(0);
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.sequence = state.sequence.max(n);
        state.latest_checkpoint = Some(checkpoint);
        state.loaded_from_store = true;
        true
    }

    /// 最近一次生效的检查点
    pub fn latest_checkpoint(&self) -> Option<CompactionCheckpoint> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .latest_checkpoint
            .clone()
    }

    /// 可用上下文窗口：`context_window - (min(本次输出上限, 档案输出上限) + 512)`
    pub fn available_window(&self, request_max_output_tokens: u32) -> u64 {
        let output = (request_max_output_tokens as u64).min(self.profile.max_output_tokens as u64);
        let reserve = output.saturating_add(512);
        (self.profile.context_window as u64)
            .saturating_sub(reserve)
            .max(512)
    }

    /// 使用实际 usage 校准估算器
    pub fn calibrate(
        &self,
        estimated_input_tokens: u64,
        usage: Usage,
    ) -> Option<super::tokens::CalibrationUpdate> {
        self.estimator
            .calibrate(&self.model, estimated_input_tokens, usage.input_tokens)
    }

    /// 估算当前请求 token
    pub fn estimate(
        &self,
        system: &str,
        tools: &[ToolDefinition],
        messages: &[ChatMessage],
    ) -> u64 {
        self.estimator
            .estimate_request(&self.model, system, tools, messages)
            .tokens
    }

    fn load_persisted_checkpoint_if_needed(&self, history_len: usize) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.loaded_from_store {
            return;
        }
        state.loaded_from_store = true;
        if let Some(store) = &self.checkpoint_store {
            if let Some(checkpoint) = store.load_latest() {
                if checkpoint.to_message_index <= history_len
                    && checkpoint.from_message_index <= checkpoint.to_message_index
                    && !checkpoint.summary.goal_and_constraints.trim().is_empty()
                {
                    state.latest_checkpoint = Some(checkpoint);
                }
            }
        }
    }

    /// 请求前投影（异步：可能触发摘要模型调用）
    ///
    /// 不会修改 canonical 历史；新检查点通过返回值交给调用方持久化。
    #[allow(clippy::too_many_arguments)]
    pub async fn project_for_request(
        &self,
        history: &[ChatMessage],
        system: &str,
        tools: &[ToolDefinition],
        request_max_output_tokens: u32,
        budget_exhausted: bool,
        cancel: &CancellationToken,
        sink: &dyn EventSink,
    ) -> ProjectionOutcome {
        if self.config.mode == ContextMode::Legacy {
            let messages = history.to_vec();
            let estimated_tokens = self.estimate(system, tools, &messages);
            let projected = ProjectedContext {
                messages: messages.clone(),
                estimated_tokens,
                checkpoint_id: None,
                actions: Vec::new(),
            };
            return ProjectionOutcome {
                messages,
                estimated_tokens,
                checkpoint_id: None,
                actions: Vec::new(),
                checkpoints: Vec::new(),
                overflow: None,
                projected,
            };
        }

        self.load_persisted_checkpoint_if_needed(history.len());
        let available_window = self.available_window(request_max_output_tokens);
        let trigger_tokens =
            ((available_window as f64) * self.config.compact_trigger_ratio).floor() as u64;
        let target_tokens =
            ((available_window as f64) * self.config.compact_target_ratio).floor() as u64;

        let mut actions: Vec<ContextAction> = Vec::new();
        let mut checkpoints: Vec<CompactionCheckpoint> = Vec::new();
        let mut messages = self.current_projected_messages(history, &mut actions);
        let mut estimated_tokens = self.estimate(system, tools, &messages);

        if estimated_tokens > trigger_tokens && self.compaction_enabled {
            let max_compactions = self.config.max_compactions_per_request;
            for _ in 0..max_compactions {
                if estimated_tokens <= target_tokens {
                    break;
                }
                let (previous_to, previous_summary) = {
                    let state = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    match &state.latest_checkpoint {
                        Some(checkpoint) => (
                            checkpoint.to_message_index,
                            Some(checkpoint.summary.clone()),
                        ),
                        None => (
                            first_user_index(history).map(|idx| idx + 1).unwrap_or(0),
                            None,
                        ),
                    }
                };
                let Some((start, end)) =
                    next_compress_range(history, previous_to, self.config.keep_recent_turns)
                else {
                    break;
                };
                let before_tokens = estimated_tokens;
                let started = Instant::now();
                let task_id = self.task_id.clone();
                sink.emit(AgentEvent::ContextCompactionStarted {
                    task_id: task_id.clone(),
                    trigger_ratio: self.config.compact_trigger_ratio as f32,
                    before_tokens,
                    available_window,
                });

                let range = &history[start..end];
                let first_user_hint = first_user_index(history)
                    .and_then(|idx| history.get(idx))
                    .map(|message| message.content.as_str());
                let mut summary_outcome = if budget_exhausted {
                    DeterministicOutcome {
                        summary: deterministic_summary(
                            range,
                            previous_summary.as_ref(),
                            first_user_hint,
                        ),
                        strategy: CompactionStrategy::DeterministicFallback,
                        degraded: true,
                        reason: Some("budget_exhausted".to_string()),
                        summarizer_model: None,
                        input_tokens: 0,
                        output_tokens: 0,
                    }
                } else if let Some(summarizer) = &self.summarizer {
                    match self
                        .summarize_with_model(summarizer, range, previous_summary.as_ref(), cancel)
                        .await
                    {
                        Ok(success) => DeterministicOutcome {
                            summary: success.summary,
                            strategy: CompactionStrategy::Summarize,
                            degraded: false,
                            reason: None,
                            summarizer_model: Some(success.model),
                            input_tokens: success.input_tokens,
                            output_tokens: success.output_tokens,
                        },
                        Err(failure) => DeterministicOutcome {
                            summary: deterministic_summary(
                                range,
                                previous_summary.as_ref(),
                                first_user_hint,
                            ),
                            strategy: CompactionStrategy::DeterministicFallback,
                            degraded: true,
                            reason: Some("summarizer_failed".to_string()),
                            summarizer_model: Some(summarizer.model.clone()),
                            input_tokens: failure.input_tokens,
                            output_tokens: failure.output_tokens,
                        },
                    }
                } else {
                    DeterministicOutcome {
                        summary: deterministic_summary(
                            range,
                            previous_summary.as_ref(),
                            first_user_hint,
                        ),
                        strategy: CompactionStrategy::DeterministicFallback,
                        degraded: true,
                        reason: Some("summarizer_unavailable".to_string()),
                        summarizer_model: None,
                        input_tokens: 0,
                        output_tokens: 0,
                    }
                };

                let sequence = {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    state.sequence = state.sequence.saturating_add(1);
                    state.sequence
                };
                let checkpoint_id = format!("cmp-{}-{}", self.attempt(), sequence);
                let session_id = self
                    .session_id
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone();
                let mut checkpoint = CompactionCheckpoint {
                    id: checkpoint_id.clone(),
                    task_id: task_id.clone(),
                    session_id,
                    from_message_index: start,
                    to_message_index: end,
                    from_event_seq: None,
                    to_event_seq: None,
                    summary: std::mem::take(&mut summary_outcome.summary),
                    before_tokens,
                    after_tokens: 0,
                    degraded: summary_outcome.degraded,
                    degraded_reason: summary_outcome.reason.clone(),
                    summarizer_model: summary_outcome.summarizer_model.clone(),
                    input_tokens: summary_outcome.input_tokens,
                    output_tokens: summary_outcome.output_tokens,
                    created_at: format_utc(now_unix()),
                };
                let mut after_actions = Vec::new();
                messages = self.projected_with_checkpoint(history, &checkpoint, &mut after_actions);
                let mut after_tokens = self.estimate(system, tools, &messages);

                // 模型摘要后仍超过可用窗口：改用确定性摘要再试一次
                if after_tokens > available_window
                    && summary_outcome.strategy == CompactionStrategy::Summarize
                {
                    checkpoint.summary =
                        deterministic_summary(range, previous_summary.as_ref(), first_user_hint);
                    checkpoint.degraded = true;
                    checkpoint.degraded_reason = Some("summary_exceeded_window".to_string());
                    summary_outcome.strategy = CompactionStrategy::DeterministicFallback;
                    summary_outcome.degraded = true;
                    summary_outcome.reason = Some("summary_exceeded_window".to_string());
                    after_actions.clear();
                    messages =
                        self.projected_with_checkpoint(history, &checkpoint, &mut after_actions);
                    after_tokens = self.estimate(system, tools, &messages);
                }
                checkpoint.after_tokens = after_tokens;
                if let Some(store) = &self.checkpoint_store {
                    let _ = store.save(&checkpoint, sequence);
                }
                actions.extend(after_actions);
                actions.push(ContextAction::Summarized {
                    checkpoint_id: checkpoint_id.clone(),
                    from_message_index: start,
                    to_message_index: end,
                });
                let duration_ms = started.elapsed().as_millis() as u64;
                let tokens_used = checkpoint
                    .input_tokens
                    .saturating_add(checkpoint.output_tokens);
                sink.emit(AgentEvent::ContextCompactionFinished {
                    task_id: task_id.clone(),
                    checkpoint_id: checkpoint_id.clone(),
                    strategy: summary_outcome.strategy,
                    before_tokens,
                    after_tokens,
                    summarized_messages: end - start,
                    degraded: checkpoint.degraded,
                    reason: checkpoint.degraded_reason.clone(),
                    tokens_used,
                    duration_ms,
                    input_tokens: checkpoint.input_tokens,
                    output_tokens: checkpoint.output_tokens,
                });
                {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    state.latest_checkpoint = Some(checkpoint.clone());
                }
                checkpoints.push(checkpoint);
                estimated_tokens = after_tokens;
                if cancel.is_cancelled() {
                    break;
                }
            }
        }

        let checkpoint_id = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .latest_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.id.clone());
        let mut overflow = None;
        if estimated_tokens > available_window {
            let message = format!(
                "上下文超限（context_overflow）：估算 {estimated_tokens} token，超过可用窗口 {available_window}（模型 {}，context_window={}，已预留输出与安全余量）。建议减少输入、提高 context_window 或启用上下文压缩。",
                self.model, self.profile.context_window
            );
            actions.push(ContextAction::Overflow {
                estimated_tokens,
                window_tokens: available_window,
            });
            overflow = Some(ContextOverflow {
                estimated_tokens,
                available_window,
                model: self.model.clone(),
                message,
            });
        }
        let projected = ProjectedContext {
            messages: messages.clone(),
            estimated_tokens,
            checkpoint_id: checkpoint_id.clone(),
            actions: actions.clone(),
        };
        ProjectionOutcome {
            messages,
            estimated_tokens,
            checkpoint_id,
            actions,
            checkpoints,
            overflow,
            projected,
        }
    }

    fn current_projected_messages(
        &self,
        history: &[ChatMessage],
        actions: &mut Vec<ContextAction>,
    ) -> Vec<ChatMessage> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let checkpoint = state.latest_checkpoint.clone();
        drop(state);
        match checkpoint {
            Some(checkpoint) if checkpoint.to_message_index <= history.len() => {
                let mut messages = build_projected_messages(
                    history,
                    Some((&checkpoint.summary_text(), checkpoint.to_message_index)),
                )
                .0;
                let truncate_actions = truncate_projected_tool_results(
                    &mut messages,
                    self.config.max_inline_tool_result_chars,
                );
                actions.extend(truncate_actions);
                messages
            }
            _ => {
                let mut messages = history.to_vec();
                let truncate_actions = truncate_projected_tool_results(
                    &mut messages,
                    self.config.max_inline_tool_result_chars,
                );
                actions.extend(truncate_actions);
                messages
            }
        }
    }

    fn projected_with_checkpoint(
        &self,
        history: &[ChatMessage],
        checkpoint: &CompactionCheckpoint,
        actions: &mut Vec<ContextAction>,
    ) -> Vec<ChatMessage> {
        let mut messages = vec![summary_message(&checkpoint.summary_text())];
        if checkpoint.to_message_index <= history.len() {
            messages.extend(history[checkpoint.to_message_index..].iter().cloned());
        }
        actions.extend(truncate_projected_tool_results(
            &mut messages,
            self.config.max_inline_tool_result_chars,
        ));
        messages
    }

    async fn summarize_with_model(
        &self,
        summarizer: &Summarizer,
        range: &[ChatMessage],
        previous: Option<&CompactionSummary>,
        cancel: &CancellationToken,
    ) -> Result<SummarySuccess, SummaryFailure> {
        let prompt = build_summary_prompt(range, previous);
        let attempts = summarizer.max_retries.saturating_add(1).max(1);
        let mut input_tokens = 0u64;
        let mut output_tokens = 0u64;
        let mut last_error = String::from("未知错误");
        for _ in 0..attempts {
            if cancel.is_cancelled() {
                return Err(SummaryFailure {
                    input_tokens,
                    output_tokens,
                    message: "已取消".to_string(),
                });
            }
            let timeout = Duration::from_secs(summarizer.timeout_secs.max(1));
            let result =
                tokio::time::timeout(timeout, invoke_summarizer_once(summarizer, &prompt, cancel))
                    .await;
            match result {
                Ok(Ok((arguments, usage))) => {
                    input_tokens = input_tokens.saturating_add(usage.input_tokens);
                    output_tokens = output_tokens.saturating_add(usage.output_tokens);
                    match parse_summary_arguments(&arguments) {
                        Ok(summary) => {
                            return Ok(SummarySuccess {
                                summary,
                                model: summarizer.model.clone(),
                                input_tokens,
                                output_tokens,
                            });
                        }
                        Err(err) => last_error = err,
                    }
                }
                Ok(Err((message, usage))) => {
                    input_tokens = input_tokens.saturating_add(usage.input_tokens);
                    output_tokens = output_tokens.saturating_add(usage.output_tokens);
                    last_error = message;
                }
                Err(_) => {
                    last_error = format!("摘要模型调用超时（{} 秒）", summarizer.timeout_secs);
                }
            }
        }
        Err(SummaryFailure {
            input_tokens,
            output_tokens,
            message: last_error,
        })
    }
}

struct DeterministicOutcome {
    summary: CompactionSummary,
    strategy: CompactionStrategy,
    degraded: bool,
    reason: Option<String>,
    summarizer_model: Option<String>,
    input_tokens: u64,
    output_tokens: u64,
}

struct SummarySuccess {
    summary: CompactionSummary,
    model: String,
    input_tokens: u64,
    output_tokens: u64,
}

struct SummaryFailure {
    input_tokens: u64,
    output_tokens: u64,
    #[allow(dead_code)]
    message: String,
}

async fn invoke_summarizer_once(
    summarizer: &Summarizer,
    prompt: &str,
    cancel: &CancellationToken,
) -> Result<(String, Usage), (String, Usage)> {
    let schema = submit_compaction_summary_schema();
    let definition = ToolDefinition {
        name: COMPACTION_SUMMARY_TOOL.to_string(),
        description: schema
            .get("description")
            .and_then(|value| value.as_str())
            .unwrap_or("提交结构化压缩摘要")
            .to_string(),
        parameters: schema
            .get("parameters")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({"type":"object"})),
    };
    let request = ChatRequest {
        system: "你是对话历史压缩助手，必须调用 submit_compaction_summary 工具提交结构化摘要。"
            .to_string(),
        messages: vec![ChatMessage::user(prompt)],
        tools: vec![definition],
        max_output_tokens: summarizer.max_output_tokens,
        tool_choice: Some(ToolChoice {
            name: COMPACTION_SUMMARY_TOOL.to_string(),
        }),
    };
    let mut stream = summarizer.provider.stream_chat(request);
    let mut arguments: Option<String> = None;
    let mut usage = Usage::default();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                return Err(("摘要调用已取消".to_string(), usage));
            }
            event = stream.next() => {
                match event {
                    None => break,
                    Some(StreamEvent::ToolCallComplete { name, arguments: args, .. }) => {
                        if name == COMPACTION_SUMMARY_TOOL || arguments.is_none() {
                            arguments = Some(args);
                        }
                    }
                    Some(StreamEvent::Usage { input_tokens, output_tokens, cached_input_tokens, cache_creation_input_tokens }) => {
                        usage = Usage { input_tokens, output_tokens, cached_input_tokens, cache_creation_input_tokens };
                    }
                    Some(StreamEvent::Error { message, error_class, .. }) => {
                        let _ = error_class.map(ModelErrorClass::label);
                        return Err((message, usage));
                    }
                    Some(StreamEvent::Done { .. }) => break,
                    Some(_) => {}
                }
            }
        }
    }
    match arguments {
        Some(arguments) => Ok((arguments, usage)),
        None => Err((format!("摘要模型未调用 {COMPACTION_SUMMARY_TOOL}"), usage)),
    }
}

/// 判断消息是否为任务目标提示（供测试/诊断）
pub fn is_user_goal_message(message: &ChatMessage) -> bool {
    message.role == Role::User && !super::projection::is_summary_message(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_config_defaults_and_validation() {
        let config = ContextConfig::default();
        assert_eq!(config.mode, ContextMode::Managed);
        assert_eq!(config.compact_trigger_ratio, 0.80);
        assert_eq!(config.compact_target_ratio, 0.50);
        assert_eq!(config.keep_recent_turns, 6);
        assert_eq!(config.tool_output_spill_bytes, 8_192);
        assert!(config.validate().is_ok());

        let mut bad = config.clone();
        bad.compact_trigger_ratio = 1.5;
        assert!(bad.validate().is_err());
        bad = config.clone();
        bad.compact_target_ratio = 0.9;
        assert!(bad.validate().is_err());
        bad = config.clone();
        bad.summarizer_timeout_secs = 0;
        assert!(bad.validate().is_err());
    }

    #[test]
    fn test_context_mode_parse() {
        assert_eq!(ContextMode::parse("managed"), Some(ContextMode::Managed));
        assert_eq!(ContextMode::parse("LEGACY"), Some(ContextMode::Legacy));
        assert_eq!(ContextMode::parse("other"), None);
    }
}
