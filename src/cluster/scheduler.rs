//! DAG 调度：M1.0 纯状态机 + M1.2 多 Worker 并发调度器。
//!
//! - `DagSchedule`：维护任务状态迁移、就绪任务计算、并发槽位选择与失败下游传播；
//! - `DagScheduler`：在 `DagSchedule` 之上接入 `WorkerEngine`（M0 `SingleAgent`）、
//!   `WorktreeManager`、`ClusterEventBus`、`RunStore` 与 `BudgetLedger`，实现多 Worker 并发、
//!   写范围冲突串行化、依赖调度、失败重试、预算阈值/取消与墙钟超时。

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, MutexGuard};
use std::time::{Duration, Instant};

use thiserror::Error;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::aggregate::{build_run_summary, render_report_markdown};
use super::budget::{BudgetLedger, PAUSE_DISPATCH_RATIO};
use super::dag::{scopes_overlap, Dag, DagError};
use super::event::ClusterEventBus;
use super::integration::integrate_run;
use super::model::{
    AttemptCommit, ClusterEvent, MergeReport, MergeStrategy, ModelRoles, Plan, RunMeta,
    RunSnapshot, RunStatus, RunSummary, Task, TaskFailure, TaskId, TaskSnapshot, TaskStatus,
    Verdict, VerificationResult, WorkerRole, WorkerSpec,
};
use super::store::{HeartbeatInfo, RunStore, SharedRunStore};
use super::verifier::{
    CompositeVerifier, VerificationContext, Verifier, VerifyMode, VerifySettings,
};
use super::worker::{build_worker_prompt, WorkerEngine, WorkerExecution};
use super::worktree::{
    CleanupPolicy, DependencyBase, SnapshotInfo, WorktreeLease, WorktreeManager,
};
use crate::error::{AppError, AppResult};
use crate::event::{AgentOutcome, FinishReason};
use crate::util::{format_utc, now_unix};

/// 调度状态机错误
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    /// 未知任务 ID
    #[error("未知任务：{0}")]
    UnknownTask(String),
    /// 非法的状态迁移
    #[error("任务 {task} 不能从状态「{}」迁移到「{}」", .from.label(), .to.label())]
    InvalidTransition {
        task: TaskId,
        from: TaskStatus,
        to: TaskStatus,
    },
}

/// 基于任务 DAG 的调度状态骨架
#[derive(Debug, Clone)]
pub struct DagSchedule {
    dag: Dag,
    statuses: BTreeMap<TaskId, TaskStatus>,
}

impl DagSchedule {
    /// 基于已校验的 DAG 创建初始状态：无依赖任务立即进入 `Ready`，其余为 `Pending`。
    pub fn new(dag: Dag) -> Self {
        let statuses = dag
            .topo_order()
            .iter()
            .map(|id| (id.clone(), TaskStatus::Pending))
            .collect();
        let mut schedule = Self { dag, statuses };
        schedule.refresh_ready();
        schedule
    }

    /// 从计划构建调度状态（只校验 DAG，其余字段由 Planner 校验负责）
    pub fn from_plan(plan: &Plan) -> Result<Self, Vec<DagError>> {
        Ok(Self::new(Dag::from_plan(plan)?))
    }

    /// 恢复持久化状态：覆盖任务状态后刷新依赖已满足的 Pending 任务为 Ready
    pub fn restore_statuses(&mut self, statuses: BTreeMap<TaskId, TaskStatus>) {
        for (task_id, status) in statuses {
            if self.statuses.contains_key(&task_id) {
                self.statuses.insert(task_id, status);
            }
        }
        let _ = self.refresh_ready();
    }

    /// 引用底层 DAG
    pub fn dag(&self) -> &Dag {
        &self.dag
    }

    /// 查询任务状态
    pub fn status(&self, id: &str) -> Option<TaskStatus> {
        self.statuses.get(id).copied()
    }

    /// 查询全部任务状态（按任务 ID 排序）
    pub fn statuses(&self) -> &BTreeMap<TaskId, TaskStatus> {
        &self.statuses
    }

    /// 统计各状态的任务数量
    pub fn status_counts(&self) -> BTreeMap<TaskStatus, usize> {
        let mut counts = BTreeMap::new();
        for status in self.statuses.values() {
            *counts.entry(*status).or_insert(0) += 1;
        }
        counts
    }

    /// 当前所有 `Ready` 任务，按「优先级升序、拓扑位置升序」排序
    pub fn ready_tasks(&self) -> Vec<TaskId> {
        let mut ready: Vec<(u8, usize, TaskId)> = self
            .dag
            .topo_order()
            .iter()
            .filter(|id| self.status(id) == Some(TaskStatus::Ready))
            .map(|id| {
                let priority = self.dag.task(id).map(|task| task.priority).unwrap_or(0);
                let position = self.dag.position(id).unwrap_or(usize::MAX);
                (priority, position, id.clone())
            })
            .collect();
        ready.sort_by_key(|(priority, position, _)| (*priority, *position));
        ready.into_iter().map(|(_, _, id)| id).collect()
    }

    /// 在 `running` 个 Worker 已占用、并发上限为 `max_agents` 时，选出本轮可启动的任务
    pub fn next_runnable(&self, running: usize, max_agents: u32) -> Vec<TaskId> {
        let available = (max_agents as usize).saturating_sub(running);
        if available == 0 {
            return Vec::new();
        }
        self.ready_tasks().into_iter().take(available).collect()
    }

    /// 把依赖已全部完成的 `Pending` 任务标记为 `Ready`，返回新就绪的任务
    pub fn refresh_ready(&mut self) -> Vec<TaskId> {
        let completed: BTreeSet<TaskId> = self
            .statuses
            .iter()
            .filter(|(_, status)| **status == TaskStatus::Completed)
            .map(|(id, _)| id.clone())
            .collect();
        let mut newly_ready = Vec::new();
        for id in self.dag.topo_order() {
            if self.status(id) != Some(TaskStatus::Pending) {
                continue;
            }
            let dependencies = self.dag.dependencies(id);
            if dependencies.iter().all(|dep| completed.contains(dep)) {
                self.statuses.insert(id.clone(), TaskStatus::Ready);
                newly_ready.push(id.clone());
            }
        }
        newly_ready
    }

    /// 启动任务：允许从 `Ready` 或 `Reworking` 进入 `Running`
    pub fn start_task(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(
            id,
            &[TaskStatus::Ready, TaskStatus::Reworking],
            TaskStatus::Running,
        )
    }

    /// 进入校验：`Running` → `Verifying`
    pub fn begin_verification(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(id, &[TaskStatus::Running], TaskStatus::Verifying)
    }

    /// 安排返工：`Verifying` → `Reworking`
    pub fn request_rework(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(id, &[TaskStatus::Verifying], TaskStatus::Reworking)
    }

    /// Worker 尝试失败后安排重试：`Running` → `Reworking`
    pub fn request_retry(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(id, &[TaskStatus::Running], TaskStatus::Reworking)
    }

    /// 当前等待重试的 `Reworking` 任务（按优先级与拓扑顺序排序）
    pub fn rework_tasks(&self) -> Vec<TaskId> {
        let mut tasks: Vec<(u8, usize, TaskId)> = self
            .dag
            .topo_order()
            .iter()
            .filter(|id| self.status(id) == Some(TaskStatus::Reworking))
            .map(|id| {
                let priority = self.dag.task(id).map(|task| task.priority).unwrap_or(0);
                let position = self.dag.position(id).unwrap_or(usize::MAX);
                (priority, position, id.clone())
            })
            .collect();
        tasks.sort_by_key(|(priority, position, _)| (*priority, *position));
        tasks.into_iter().map(|(_, _, id)| id).collect()
    }

    /// 校验通过：`Verifying` → `Completed`，并刷新新就绪的下游任务
    pub fn complete_task(&mut self, id: &str) -> Result<Vec<TaskId>, ScheduleError> {
        self.transition(id, &[TaskStatus::Verifying], TaskStatus::Completed)?;
        Ok(self.refresh_ready())
    }

    /// 标记任务失败，并把其所有未进入终态的下游任务标记为 `Skipped`
    pub fn fail_task(&mut self, id: &str) -> Result<Vec<TaskId>, ScheduleError> {
        let from = self.require_status(id)?;
        if from.is_terminal() {
            return Err(ScheduleError::InvalidTransition {
                task: id.to_string(),
                from,
                to: TaskStatus::Failed,
            });
        }
        self.statuses.insert(id.to_string(), TaskStatus::Failed);
        let mut skipped = Vec::new();
        for downstream in self.dag.downstream(id) {
            if let Some(status) = self.statuses.get_mut(&downstream) {
                if !status.is_terminal() {
                    *status = TaskStatus::Skipped;
                    skipped.push(downstream);
                }
            }
        }
        Ok(skipped)
    }

    /// 取消单个任务：状态置为 `Cancelled`，并把未进入终态的下游任务标记为 `Skipped`
    pub fn cancel_task(&mut self, id: &str) -> Result<Vec<TaskId>, ScheduleError> {
        let from = self.require_status(id)?;
        if from.is_terminal() {
            return Err(ScheduleError::InvalidTransition {
                task: id.to_string(),
                from,
                to: TaskStatus::Cancelled,
            });
        }
        self.statuses.insert(id.to_string(), TaskStatus::Cancelled);
        let mut skipped = Vec::new();
        for downstream in self.dag.downstream(id) {
            if let Some(status) = self.statuses.get_mut(&downstream) {
                if !status.is_terminal() {
                    *status = TaskStatus::Skipped;
                    skipped.push(downstream);
                }
            }
        }
        Ok(skipped)
    }

    /// 取消所有未进入终态的任务（已完成/失败/跳过保持不变）
    pub fn cancel_all(&mut self) -> Vec<TaskId> {
        let mut cancelled = Vec::new();
        for id in self.dag.topo_order() {
            if let Some(status) = self.statuses.get_mut(id) {
                if !status.is_terminal() {
                    *status = TaskStatus::Cancelled;
                    cancelled.push(id.clone());
                }
            }
        }
        cancelled
    }

    /// 是否所有任务都已进入终态
    pub fn is_finished(&self) -> bool {
        self.statuses.values().all(|status| status.is_terminal())
    }

    fn transition(
        &mut self,
        id: &str,
        allowed_from: &[TaskStatus],
        to: TaskStatus,
    ) -> Result<(), ScheduleError> {
        let from = self.require_status(id)?;
        if !allowed_from.contains(&from) {
            return Err(ScheduleError::InvalidTransition {
                task: id.to_string(),
                from,
                to,
            });
        }
        self.statuses.insert(id.to_string(), to);
        Ok(())
    }

    fn require_status(&self, id: &str) -> Result<TaskStatus, ScheduleError> {
        self.statuses
            .get(id)
            .copied()
            .ok_or_else(|| ScheduleError::UnknownTask(id.to_string()))
    }
}

// ---------------------------------------------------------------------------
// M1.2 并发调度器（多 Worker、预算账本、失败重试与取消）
// ---------------------------------------------------------------------------

/// 调度终止原因（影响最终 Run 状态与退出码）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunStopReason {
    /// 用户取消（Ctrl+C）
    User,
    /// Run token 预算达到 100%
    RunBudget,
    /// Run 墙钟超时
    RunWallClock,
    /// token 预算达到 90% 软限制，暂停派发新任务
    SoftBudgetPause,
    /// 模型鉴权失败（401/403），终止整个 Run
    FatalAuth,
}

impl RunStopReason {
    fn label(self) -> &'static str {
        match self {
            Self::User => "用户取消运行",
            Self::RunBudget => "Run token 预算耗尽",
            Self::RunWallClock => "Run 墙钟超时",
            Self::SoftBudgetPause => "token 预算达到 90% 软限制，暂停派发新任务",
            Self::FatalAuth => "模型鉴权失败（401/403），终止运行",
        }
    }
}

/// 运行中任务的取消令牌注册表（TUI 单任务取消使用）
pub type TaskCancelRegistry = Arc<std::sync::Mutex<HashMap<TaskId, CancellationToken>>>;

#[derive(Clone)]
struct RunningAttempt {
    task: Task,
    lease: WorktreeLease,
    worker_id: String,
    attempt: u32,
    outcome: Option<AgentOutcome>,
    task_cancel: CancellationToken,
}

enum TaskAttemptResult {
    Finished {
        task_id: TaskId,
        execution: WorkerExecution,
    },
    EngineError {
        task_id: TaskId,
        message: String,
    },
    TimedOut {
        task_id: TaskId,
    },
    Verified {
        task_id: TaskId,
        result: AppResult<VerificationResult>,
    },
}

struct RunState {
    schedule: DagSchedule,
    snapshots: BTreeMap<TaskId, TaskSnapshot>,
    leases: BTreeMap<TaskId, WorktreeLease>,
    running: BTreeMap<TaskId, RunningAttempt>,
    last_failures: BTreeMap<TaskId, String>,
    rework_feedback: BTreeMap<TaskId, VerificationResult>,
    verification_errors: BTreeMap<TaskId, u32>,
    pending_verifications: Vec<TaskId>,
    started_at: Instant,
    elapsed_offset_secs: u64,
    stop_reason: Option<RunStopReason>,
    next_worker_seq: u64,
    soft_paused: bool,
    warned_scope_pairs: BTreeSet<(TaskId, TaskId)>,
}

/// M1.3 并发调度器。
///
/// - 按 `--agents N` 并发执行就绪任务（最多 N 个在途 Worker），依赖任务严格等待上游 `Completed`；
/// - 无依赖但 `write_scope` 重叠的任务串行调度；
/// - Worker 完成后异步执行独立 Verifier（命令 / 只读 LLM / Composite），校验失败在同一
///   worktree、分支与会话内携带 feedback 自动返工，最多 `max_attempts` 次；
/// - 失败重试（同一 worktree/分支/会话，最多 `max_attempts` 次），下游在最终失败后 `Skipped`；
/// - 预算账本实时记账：70%/90% 告警、90% 暂停派发、100% 协作取消；
/// - Run 墙钟超时取消全部任务，单任务墙钟超时按 `worker_limit` 失败并重试；
/// - 401/403 鉴权错误终止整个 Run。
pub struct DagScheduler {
    worker: WorkerEngine,
    worktrees: Arc<dyn WorktreeManager>,
    store: SharedRunStore,
    bus: Arc<ClusterEventBus>,
    ledger: Arc<BudgetLedger>,
    keep_worktrees: bool,
    verifier: Arc<dyn Verifier>,
    verify_settings: VerifySettings,
    initial_elapsed_secs: u64,
    task_cancels: Option<TaskCancelRegistry>,
    /// 合并策略（M1.5，默认 none）
    merge_strategy: MergeStrategy,
    /// 执行集成合并时使用的 QIHIVE_HOME（worktree 与 runs 根目录）
    integration_home: Option<PathBuf>,
    /// 各角色模型名（写入 summary 与报告）
    role_models: Option<ModelRoles>,
    /// 心跳写入间隔（秒，0 关闭；M2.0）
    heartbeat_interval_secs: u64,
    /// 取消宽限（毫秒；M2.0）
    cancel_grace_ms: u64,
}

impl DagScheduler {
    /// 创建调度器（默认启用 CompositeVerifier 的 auto 模式；CLI 可通过 builder 注入 LLM Verifier）
    pub fn new(
        worker: WorkerEngine,
        worktrees: Arc<dyn WorktreeManager>,
        store: SharedRunStore,
        bus: Arc<ClusterEventBus>,
        ledger: Arc<BudgetLedger>,
        keep_worktrees: bool,
    ) -> Self {
        Self {
            worker,
            worktrees,
            store,
            bus,
            ledger,
            keep_worktrees,
            verifier: Arc::new(CompositeVerifier::new(VerifyMode::Auto)),
            verify_settings: VerifySettings::default(),
            initial_elapsed_secs: 0,
            task_cancels: None,
            merge_strategy: MergeStrategy::None,
            integration_home: None,
            role_models: None,
            heartbeat_interval_secs: 5,
            cancel_grace_ms: 5_000,
        }
    }

    /// 设置心跳写入间隔（秒，0 关闭；M2.0）
    pub fn with_heartbeat_interval_secs(mut self, secs: u64) -> Self {
        self.heartbeat_interval_secs = secs;
        self
    }

    /// 设置取消宽限（毫秒；M2.0）
    pub fn with_cancel_grace_ms(mut self, ms: u64) -> Self {
        self.cancel_grace_ms = ms;
        self
    }

    /// 设置合并策略与 QIHIVE_HOME（仅 `integration` 策略会创建 `qihive/integration/<run-id>`）
    pub fn with_integration(mut self, strategy: MergeStrategy, home: PathBuf) -> Self {
        self.merge_strategy = strategy;
        self.integration_home = Some(home);
        self
    }

    /// 设置各角色模型名（写入 RunSummary 与报告）
    pub fn with_role_models(mut self, models: ModelRoles) -> Self {
        self.role_models = Some(models);
        self
    }

    /// 注入独立 Verifier（Command / LLM / Composite）
    pub fn with_verifier(mut self, verifier: Arc<dyn Verifier>) -> Self {
        self.verifier = verifier;
        self
    }

    /// 设置校验运行级配置（自动探测命令、CLI 追加命令、Verifier token 预算）
    pub fn with_verify_settings(mut self, settings: VerifySettings) -> Self {
        self.verify_settings = settings;
        self
    }

    /// 恢复运行时设置已累计的墙钟秒数（从首次启动时间累计）
    pub fn with_initial_elapsed_secs(mut self, secs: u64) -> Self {
        self.initial_elapsed_secs = secs;
        self
    }

    /// 绑定单任务取消令牌注册表（TUI 可取消选中的正在运行任务）
    pub fn with_task_cancel_registry(mut self, registry: TaskCancelRegistry) -> Self {
        self.task_cancels = Some(registry);
        self
    }

    /// 执行一个已校验的计划，支持多 Worker 并发、预算控制与失败重试。
    pub async fn run(
        &self,
        run: RunMeta,
        plan: Plan,
        cancel: CancellationToken,
    ) -> AppResult<RunSummary> {
        validate_agents(run.agents)?;
        let schedule = DagSchedule::from_plan(&plan)
            .map_err(|errors| AppError::msg(format!("计划 DAG 校验失败：{errors:?}")))?;
        let mut state = RunState {
            schedule,
            snapshots: BTreeMap::new(),
            leases: BTreeMap::new(),
            running: BTreeMap::new(),
            last_failures: BTreeMap::new(),
            rework_feedback: BTreeMap::new(),
            verification_errors: BTreeMap::new(),
            pending_verifications: Vec::new(),
            started_at: Instant::now(),
            elapsed_offset_secs: 0,
            stop_reason: None,
            next_worker_seq: 1,
            soft_paused: false,
            warned_scope_pairs: BTreeSet::new(),
        };
        state.snapshots = self.init_snapshots(&run, &plan, &state.schedule)?;
        self.emit_initial_ready(&plan, &state)?;
        self.drive_run(run, plan, state, cancel).await
    }

    /// 从 RunStore 已持久化的快照恢复一次 Run：对账 worktree/分支、转换中断任务状态并续跑。
    pub async fn resume(
        &self,
        run: RunMeta,
        plan: Plan,
        cancel: CancellationToken,
    ) -> AppResult<RunSummary> {
        validate_agents(run.agents)?;
        let state = self.prepare_resume_state(&run, &plan)?;
        self.emit_initial_ready(&plan, &state)?;
        self.drive_run(run, plan, state, cancel).await
    }

    async fn drive_run(
        &self,
        run: RunMeta,
        plan: Plan,
        mut state: RunState,
        cancel: CancellationToken,
    ) -> AppResult<RunSummary> {
        let run_cancel = CancellationToken::new();
        let wall_timed_out = Arc::new(AtomicBool::new(false));
        let _ = write_heartbeat(&self.store, &run.run_id);
        let heartbeat_task = if self.heartbeat_interval_secs > 0 {
            let store = self.store.clone();
            let run_id = run.run_id.clone();
            let interval = Duration::from_secs(self.heartbeat_interval_secs);
            Some(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    ticker.tick().await;
                    let _ = write_heartbeat(&store, &run_id);
                }
            }))
        } else {
            None
        };
        let user_watcher = spawn_user_cancel_watcher(&cancel, &run_cancel);
        let remaining_wall = self
            .ledger
            .budget()
            .max_wall_secs
            .saturating_sub(self.initial_elapsed_secs);
        let wall_watcher =
            spawn_wall_clock_watcher(remaining_wall, &run_cancel, wall_timed_out.clone());
        let mut join_set: JoinSet<TaskAttemptResult> = JoinSet::new();
        let pending = std::mem::take(&mut state.pending_verifications);
        for task_id in pending {
            if let Some(active) = state.running.get(&task_id).cloned() {
                self.spawn_verification(&run, &mut state, active, &mut join_set, &run_cancel)?;
            }
        }
        let mut cancel_grace: Option<Instant> = None;

        loop {
            self.refresh_stop_reason(&cancel, &run_cancel, &wall_timed_out, &mut state)?;
            if state.stop_reason.is_some() && cancel_grace.is_none() {
                cancel_grace = Some(Instant::now() + Duration::from_millis(self.cancel_grace_ms));
            }
            if state.stop_reason.is_none() {
                self.dispatch_available(&run, &plan, &mut state, &mut join_set, &run_cancel)?;
            }
            if state.running.is_empty() {
                if state.stop_reason.is_some() || state.schedule.is_finished() {
                    break;
                }
                if state.soft_paused || self.ledger.run_ratio() >= PAUSE_DISPATCH_RATIO {
                    self.apply_soft_budget_pause(&mut state)?;
                    break;
                }
                let candidates = self.collect_candidates(&plan, &state);
                if candidates.is_empty() {
                    self.cancel_all_tasks(&mut state, "调度结束但仍有无法调度的任务")?;
                    break;
                }
                // 理论上不会到达：有候选但未派发且无在途任务；避免死循环。
                self.cancel_all_tasks(&mut state, "没有可派发的任务，取消剩余任务")?;
                break;
            }
            let joined = self.wait_next_completion(&mut join_set, cancel_grace).await;
            match joined {
                Some(Ok(result)) => {
                    self.handle_attempt_result(
                        &run,
                        &mut state,
                        result,
                        &mut join_set,
                        &run_cancel,
                    )?;
                }
                Some(Err(join_error)) => {
                    let message = format!("Worker 任务异常结束：{join_error}");
                    self.emit_error("scheduler", "worker_task_join_error", &message, true)?;
                    return Err(AppError::msg(message));
                }
                None => break,
            }
        }

        user_watcher.abort();
        wall_watcher.abort();
        if let Some(task) = heartbeat_task {
            task.abort();
        }
        if !state.running.is_empty() {
            let remaining: Vec<TaskId> = state.running.keys().cloned().collect();
            for task_id in remaining {
                self.force_cancel_running_snapshot(&mut state, &task_id)?;
            }
            state.running.clear();
        }
        if !state.schedule.is_finished() {
            let reason = state
                .stop_reason
                .map(RunStopReason::label)
                .unwrap_or("运行结束，未执行任务取消");
            self.cancel_all_tasks(&mut state, reason)?;
        }
        let status = final_run_status(&state);
        self.finalize(run, plan, state, status)
    }

    fn prepare_resume_state(&self, run: &RunMeta, plan: &Plan) -> AppResult<RunState> {
        let persisted = {
            let guard = lock_store(&self.store);
            guard.load_tasks()?
        };
        let schedule0 = DagSchedule::from_plan(plan)
            .map_err(|errors| AppError::msg(format!("计划 DAG 校验失败：{errors:?}")))?;
        let now = now_iso();
        let mut snapshots: BTreeMap<TaskId, TaskSnapshot> = BTreeMap::new();
        for task in &plan.tasks {
            let mut snapshot = persisted
                .iter()
                .find(|item| item.task_id == task.id)
                .cloned()
                .unwrap_or_else(|| TaskSnapshot {
                    task_id: task.id.clone(),
                    title: task.title.clone(),
                    status: TaskStatus::Pending,
                    attempt: 0,
                    max_attempts: task.max_attempts.unwrap_or(run.max_attempts).clamp(1, 4),
                    branch: None,
                    worktree: None,
                    base_commit: None,
                    run_base_commit: Some(run.base_commit.clone()),
                    worktree_removed: false,
                    commits: Vec::new(),
                    session_id: None,
                    tokens_used: 0,
                    turns_used: 0,
                    last_verification: None,
                    error: None,
                    updated_at: now.clone(),
                    context_checkpoints: Vec::new(),
                    output_count: 0,
                    model_fallbacks: Vec::new(),
                    scope_leases: Vec::new(),
                });
            snapshot.max_attempts = task.max_attempts.unwrap_or(run.max_attempts).clamp(1, 4);
            snapshots.insert(task.id.clone(), snapshot);
        }
        let snapshot_list: Vec<TaskSnapshot> = snapshots.values().cloned().collect();
        for report in self.worktrees.reconcile(run, &snapshot_list) {
            for warning in &report.warnings {
                self.emit_error("reconcile", "worktree_reconcile_warning", warning, false)?;
            }
        }
        let mut desired: BTreeMap<TaskId, TaskStatus> = BTreeMap::new();
        let mut leases: BTreeMap<TaskId, WorktreeLease> = BTreeMap::new();
        let mut running: BTreeMap<TaskId, RunningAttempt> = BTreeMap::new();
        let mut rework_feedback: BTreeMap<TaskId, VerificationResult> = BTreeMap::new();
        let mut last_failures: BTreeMap<TaskId, String> = BTreeMap::new();
        let mut pending_verifications: Vec<TaskId> = Vec::new();
        let topo = schedule0.dag().topo_order().to_vec();
        for task_id in topo {
            let task = plan
                .task(&task_id)
                .ok_or_else(|| AppError::msg(format!("恢复计划中缺少任务：{task_id}")))?;
            let Some(snapshot) = snapshots.get_mut(&task_id) else {
                continue;
            };
            let original_status = snapshot.status;
            let intrinsic = self.resume_intrinsic_status(
                run,
                task,
                snapshot,
                &mut leases,
                &mut running,
                &mut rework_feedback,
                &mut last_failures,
                &mut pending_verifications,
                &task_id,
            )?;
            let target = if matches!(intrinsic, TaskStatus::Completed | TaskStatus::Failed) {
                intrinsic
            } else {
                let deps = schedule0.dag().dependencies(&task_id);
                let dep_blocked = deps.iter().any(|dep| {
                    matches!(
                        desired.get(dep),
                        Some(TaskStatus::Failed) | Some(TaskStatus::Skipped)
                    )
                });
                let deps_ready = deps
                    .iter()
                    .all(|dep| desired.get(dep) == Some(&TaskStatus::Completed));
                if dep_blocked {
                    snapshot.error = Some(TaskFailure {
                        code: "dependency_failed".to_string(),
                        message: "上游任务失败或已跳过".to_string(),
                    });
                    if intrinsic == TaskStatus::Verifying {
                        leases.remove(&task_id);
                        running.remove(&task_id);
                        pending_verifications.retain(|id| id != &task_id);
                    }
                    TaskStatus::Skipped
                } else if !deps_ready {
                    if intrinsic == TaskStatus::Verifying {
                        leases.remove(&task_id);
                        running.remove(&task_id);
                        pending_verifications.retain(|id| id != &task_id);
                    }
                    TaskStatus::Pending
                } else {
                    intrinsic
                }
            };
            snapshot.status = target;
            snapshot.updated_at = now.clone();
            if matches!(
                target,
                TaskStatus::Completed | TaskStatus::Ready | TaskStatus::Reworking
            ) {
                snapshot.worktree_removed = false;
            }
            let attempt = snapshot.attempt;
            self.save_task(snapshot)?;
            if target != original_status {
                self.bus.emit(ClusterEvent::TaskStatusChanged {
                    task_id: task_id.clone(),
                    from: original_status,
                    to: target,
                    attempt,
                    reason: Some("resume_reconciled".to_string()),
                })?;
            }
            desired.insert(task_id, target);
        }
        let mut schedule = schedule0;
        schedule.restore_statuses(desired);
        Ok(RunState {
            schedule,
            snapshots,
            leases,
            running,
            last_failures,
            rework_feedback,
            verification_errors: BTreeMap::new(),
            pending_verifications,
            started_at: Instant::now(),
            elapsed_offset_secs: self.initial_elapsed_secs,
            stop_reason: None,
            next_worker_seq: 1,
            soft_paused: false,
            warned_scope_pairs: BTreeSet::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn resume_intrinsic_status(
        &self,
        run: &RunMeta,
        task: &Task,
        snapshot: &mut TaskSnapshot,
        leases: &mut BTreeMap<TaskId, WorktreeLease>,
        running: &mut BTreeMap<TaskId, RunningAttempt>,
        rework_feedback: &mut BTreeMap<TaskId, VerificationResult>,
        last_failures: &mut BTreeMap<TaskId, String>,
        pending_verifications: &mut Vec<TaskId>,
        task_id: &TaskId,
    ) -> AppResult<TaskStatus> {
        let max_attempts = snapshot.max_attempts.max(1);
        match snapshot.status {
            TaskStatus::Completed => Ok(TaskStatus::Completed),
            TaskStatus::Failed => Ok(TaskStatus::Failed),
            TaskStatus::Pending
            | TaskStatus::Ready
            | TaskStatus::Preparing
            | TaskStatus::Skipped => {
                snapshot.error = None;
                Ok(TaskStatus::Ready)
            }
            TaskStatus::Cancelled if snapshot.attempt == 0 => {
                snapshot.error = None;
                Ok(TaskStatus::Ready)
            }
            TaskStatus::Reworking => {
                if snapshot.attempt >= max_attempts {
                    snapshot.error = Some(TaskFailure {
                        code: "worker_limit".to_string(),
                        message: format!("尝试次数已耗尽（{} 次），无法继续返工", snapshot.attempt),
                    });
                    return Ok(TaskStatus::Failed);
                }
                if let Some(lease) = self.recover_lease_best_effort(run, task, snapshot)? {
                    leases.insert(task_id.clone(), lease);
                }
                if let Some(result) = snapshot
                    .last_verification
                    .clone()
                    .filter(|result| !result.ok())
                {
                    rework_feedback.insert(task_id.clone(), result);
                } else if snapshot.error.is_none() {
                    last_failures.insert(task_id.clone(), "上次校验未通过，请继续修复".to_string());
                }
                snapshot.error = None;
                Ok(TaskStatus::Reworking)
            }
            TaskStatus::Running | TaskStatus::Cancelled => {
                let label = if snapshot.status == TaskStatus::Running {
                    "中断"
                } else {
                    "取消"
                };
                if let Some(lease) = self.recover_lease_best_effort(run, task, snapshot)? {
                    let message = format!(
                        "qihive({task_id}): attempt {} (interrupted)",
                        snapshot.attempt
                    );
                    if let Some(info) = self.snapshot_best_effort(&lease, &message, task_id)? {
                        push_commit_record(snapshot, snapshot.attempt, &info);
                    }
                    self.export_patch_artifact(&lease, task_id)?;
                    leases.insert(task_id.clone(), lease);
                }
                if snapshot.attempt < max_attempts {
                    last_failures.insert(
                        task_id.clone(),
                        format!("上次运行被{label}，已保存/保留 WIP 快照，请基于已有改动继续完成"),
                    );
                    snapshot.error = None;
                    Ok(TaskStatus::Reworking)
                } else {
                    snapshot.error = Some(TaskFailure {
                        code: "worker_error".to_string(),
                        message: format!("上次运行被{label}且尝试次数已耗尽"),
                    });
                    Ok(TaskStatus::Failed)
                }
            }
            TaskStatus::Verifying => {
                let Some(lease) = self.recover_lease_best_effort(run, task, snapshot)? else {
                    if snapshot.attempt < max_attempts {
                        last_failures.insert(
                            task_id.clone(),
                            "上次校验阶段工作区缺失，将重新准备尝试".to_string(),
                        );
                        snapshot.error = None;
                        return Ok(TaskStatus::Reworking);
                    }
                    snapshot.error = Some(TaskFailure {
                        code: "workspace_error".to_string(),
                        message: "上次校验阶段 worktree 与分支均缺失".to_string(),
                    });
                    return Ok(TaskStatus::Failed);
                };
                leases.insert(task_id.clone(), lease.clone());
                let existing = {
                    let guard = lock_store(&self.store);
                    guard.load_verification(task_id, snapshot.attempt)?
                };
                match existing {
                    Some(result) if result.ok() => {
                        snapshot.last_verification = Some(result);
                        snapshot.error = None;
                        Ok(TaskStatus::Completed)
                    }
                    Some(result) if result.verdict == Verdict::Failed => {
                        snapshot.last_verification = Some(result.clone());
                        if snapshot.attempt < max_attempts {
                            rework_feedback.insert(task_id.clone(), result);
                            snapshot.error = None;
                            Ok(TaskStatus::Reworking)
                        } else {
                            let message = format!(
                                "校验未通过且已耗尽 {} 次尝试：{}",
                                snapshot.attempt, result.summary
                            );
                            snapshot.error = Some(TaskFailure {
                                code: "verification_failed".to_string(),
                                message,
                            });
                            Ok(TaskStatus::Failed)
                        }
                    }
                    other => {
                        if let Some(result) = other {
                            snapshot.last_verification = Some(result);
                        }
                        running.insert(
                            task_id.clone(),
                            RunningAttempt {
                                task: task.clone(),
                                lease,
                                worker_id: "resume".to_string(),
                                attempt: snapshot.attempt,
                                outcome: None,
                                task_cancel: CancellationToken::new(),
                            },
                        );
                        pending_verifications.push(task_id.clone());
                        snapshot.error = None;
                        Ok(TaskStatus::Verifying)
                    }
                }
            }
        }
    }

    fn recover_lease_best_effort(
        &self,
        run: &RunMeta,
        task: &Task,
        snapshot: &TaskSnapshot,
    ) -> AppResult<Option<WorktreeLease>> {
        match self.worktrees.recover_lease(run, task, snapshot) {
            Ok(lease) => Ok(lease),
            Err(err) => {
                let message = format!("恢复任务 worktree 失败：{err}");
                self.emit_error(&format!("task:{}", task.id), err.code(), &message, false)?;
                Ok(None)
            }
        }
    }

    async fn wait_next_completion(
        &self,
        join_set: &mut JoinSet<TaskAttemptResult>,
        cancel_grace: Option<Instant>,
    ) -> Option<Result<TaskAttemptResult, tokio::task::JoinError>> {
        if let Some(deadline) = cancel_grace {
            match tokio::time::timeout_at(
                tokio::time::Instant::from_std(deadline),
                join_set.join_next(),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    join_set.abort_all();
                    None
                }
            }
        } else {
            join_set.join_next().await
        }
    }

    fn refresh_stop_reason(
        &self,
        user_cancel: &CancellationToken,
        run_cancel: &CancellationToken,
        wall_timed_out: &Arc<AtomicBool>,
        state: &mut RunState,
    ) -> AppResult<()> {
        if user_cancel.is_cancelled() && !run_cancel.is_cancelled() {
            run_cancel.cancel();
        }
        if !run_cancel.is_cancelled() && self.ledger.is_run_exhausted() {
            run_cancel.cancel();
        }
        if !run_cancel.is_cancelled() || state.stop_reason.is_some() {
            return Ok(());
        }
        let reason = if user_cancel.is_cancelled() {
            RunStopReason::User
        } else if self.ledger.is_run_exhausted() {
            RunStopReason::RunBudget
        } else if wall_timed_out.load(Ordering::SeqCst) {
            RunStopReason::RunWallClock
        } else {
            RunStopReason::User
        };
        if reason == RunStopReason::RunWallClock {
            let limit = self.ledger.budget().max_wall_secs;
            let used = state.elapsed_offset_secs + state.started_at.elapsed().as_secs();
            self.bus.emit(ClusterEvent::BudgetExhausted {
                scope: "run_wall".to_string(),
                used,
                limit,
            })?;
        }
        self.bus.emit(ClusterEvent::RunCancelling {
            reason: reason.label().to_string(),
        })?;
        state.stop_reason = Some(reason);
        Ok(())
    }

    fn apply_soft_budget_pause(&self, state: &mut RunState) -> AppResult<()> {
        let used = self.ledger.run_used();
        let limit = self.ledger.run_limit();
        if state.stop_reason.is_none() {
            self.bus.emit(ClusterEvent::RunCancelling {
                reason: format!("token 预算达到 90% 软限制（{used}/{limit}），暂停派发新任务"),
            })?;
            state.stop_reason = Some(RunStopReason::SoftBudgetPause);
        }
        self.cancel_all_tasks(state, "已达到 token 预算软限制（90%），暂停派发新任务")?;
        Ok(())
    }

    fn init_snapshots(
        &self,
        run: &RunMeta,
        plan: &Plan,
        schedule: &DagSchedule,
    ) -> AppResult<BTreeMap<TaskId, TaskSnapshot>> {
        let mut snapshots = BTreeMap::new();
        for task in &plan.tasks {
            let status = schedule.status(&task.id).unwrap_or(TaskStatus::Pending);
            let max_attempts = task.max_attempts.unwrap_or(run.max_attempts).clamp(1, 4);
            let snapshot = TaskSnapshot {
                task_id: task.id.clone(),
                title: task.title.clone(),
                status,
                attempt: 0,
                max_attempts,
                branch: None,
                worktree: None,
                base_commit: None,
                run_base_commit: Some(run.base_commit.clone()),
                worktree_removed: false,
                commits: Vec::new(),
                session_id: None,
                tokens_used: 0,
                turns_used: 0,
                last_verification: None,
                error: None,
                updated_at: now_iso(),
                context_checkpoints: Vec::new(),
                output_count: 0,
                model_fallbacks: Vec::new(),
                scope_leases: Vec::new(),
            };
            self.save_task(&snapshot)?;
            snapshots.insert(task.id.clone(), snapshot);
        }
        Ok(snapshots)
    }

    fn emit_initial_ready(&self, plan: &Plan, state: &RunState) -> AppResult<()> {
        for task in &plan.tasks {
            let ready = state
                .snapshots
                .get(&task.id)
                .map(|snapshot| snapshot.status == TaskStatus::Ready)
                .unwrap_or(false);
            if ready {
                self.bus.emit(ClusterEvent::TaskReady {
                    task_id: task.id.clone(),
                })?;
            }
        }
        Ok(())
    }

    fn collect_candidates(&self, plan: &Plan, state: &RunState) -> Vec<TaskId> {
        let mut candidates: Vec<(u8, usize, TaskId)> = Vec::new();
        for task_id in state
            .schedule
            .ready_tasks()
            .into_iter()
            .chain(state.schedule.rework_tasks())
        {
            let Some(task) = plan.task(&task_id) else {
                continue;
            };
            let position = state
                .schedule
                .dag()
                .position(&task_id)
                .unwrap_or(usize::MAX);
            candidates.push((task.priority, position, task_id));
        }
        candidates.sort_by_key(|(priority, position, _)| (*priority, *position));
        candidates
            .into_iter()
            .map(|(_, _, task_id)| task_id)
            .collect()
    }

    fn dispatch_available(
        &self,
        run: &RunMeta,
        plan: &Plan,
        state: &mut RunState,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let max_agents = run.agents.max(1) as usize;
        while state.running.len() < max_agents {
            if run_cancel.is_cancelled() {
                break;
            }
            if self.ledger.run_ratio() >= PAUSE_DISPATCH_RATIO {
                state.soft_paused = true;
                break;
            }
            let candidates = self.collect_candidates(plan, state);
            let mut chosen: Option<Task> = None;
            for task_id in candidates {
                let Some(task) = plan.task(&task_id) else {
                    continue;
                };
                if conflicts_with_running(task, &state.running) {
                    self.warn_scope_conflict(state, task)?;
                    continue;
                }
                chosen = Some(task.clone());
                break;
            }
            let Some(task) = chosen else {
                break;
            };
            self.dispatch_task(run, &task, state, join_set, run_cancel)?;
        }
        Ok(())
    }

    fn warn_scope_conflict(&self, state: &mut RunState, task: &Task) -> AppResult<()> {
        if task.write_scope.is_empty() {
            return Ok(());
        }
        let conflicting: Vec<TaskId> = state
            .running
            .values()
            .filter(|active| {
                active.task.write_scope.iter().any(|running_scope| {
                    task.write_scope
                        .iter()
                        .any(|scope| scopes_overlap(scope, running_scope))
                })
            })
            .map(|active| active.task.id.clone())
            .collect();
        for running_id in conflicting {
            if state
                .warned_scope_pairs
                .insert((task.id.clone(), running_id.clone()))
            {
                self.emit_error(
                    "scheduler",
                    "write_scope_conflict",
                    &format!(
                        "任务 {} 与运行中的任务 {running_id} 写入范围可能重叠，已串行化调度（等待其完成后再开始）",
                        task.id
                    ),
                    false,
                )?;
            }
        }
        Ok(())
    }

    fn dispatch_task(
        &self,
        run: &RunMeta,
        task: &Task,
        state: &mut RunState,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let task_id = task.id.clone();
        let lease = match self.ensure_lease(run, task, state)? {
            Some(lease) => lease,
            None => return Ok(()),
        };
        let from = state
            .schedule
            .status(&task_id)
            .ok_or_else(|| AppError::msg(format!("未知任务：{task_id}")))?;
        let attempt = state
            .snapshots
            .get(&task_id)
            .map(|snapshot| snapshot.attempt)
            .unwrap_or(0)
            .saturating_add(1);
        state
            .schedule
            .start_task(&task_id)
            .map_err(schedule_error)?;
        if let Some(snapshot) = state.snapshots.get_mut(&task_id) {
            snapshot.status = TaskStatus::Running;
            snapshot.attempt = attempt;
            snapshot.error = None;
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        let rework_feedback = if from == TaskStatus::Reworking {
            state.rework_feedback.remove(&task_id)
        } else {
            None
        };
        let reason = (from == TaskStatus::Reworking).then(|| {
            if rework_feedback.is_some() {
                "rework_after_verification".to_string()
            } else {
                "retrying_after_failure".to_string()
            }
        });
        self.bus.emit(ClusterEvent::TaskStatusChanged {
            task_id: task_id.clone(),
            from,
            to: TaskStatus::Running,
            attempt,
            reason,
        })?;

        let existing_session = state
            .snapshots
            .get(&task_id)
            .and_then(|snapshot| snapshot.session_id.clone());
        let previous_failure = state.last_failures.get(&task_id).cloned();
        let spec = build_worker_spec(
            run,
            task,
            &lease,
            attempt,
            existing_session,
            previous_failure.as_deref(),
            rework_feedback.as_ref(),
        );
        let worker_id = format!("w{}", state.next_worker_seq);
        state.next_worker_seq = state.next_worker_seq.saturating_add(1);
        let task_cancel = run_cancel.child_token();
        if let Some(registry) = &self.task_cancels {
            registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(task_id.clone(), task_cancel.clone());
        }
        let max_task_secs = self.ledger.budget().max_task_secs;
        let worker = self.worker.clone();
        let bus = self.bus.clone();
        let run_token = run_cancel.clone();
        let task_for_spawn = task.clone();
        let task_id_for_spawn = task_id.clone();
        let task_cancel_for_spawn = task_cancel.clone();
        let worker_id_for_spawn = worker_id.clone();
        state.running.insert(
            task_id,
            RunningAttempt {
                task: task.clone(),
                lease,
                worker_id,
                attempt,
                outcome: None,
                task_cancel,
            },
        );
        join_set.spawn(async move {
            let future = worker.run(
                &task_for_spawn,
                &spec,
                &worker_id_for_spawn,
                &bus,
                task_cancel_for_spawn.clone(),
                &run_token,
            );
            match tokio::time::timeout(Duration::from_secs(max_task_secs), future).await {
                Ok(Ok(execution)) => TaskAttemptResult::Finished {
                    task_id: task_id_for_spawn,
                    execution,
                },
                Ok(Err(err)) => TaskAttemptResult::EngineError {
                    task_id: task_id_for_spawn,
                    message: err.to_string(),
                },
                Err(_) => {
                    task_cancel_for_spawn.cancel();
                    TaskAttemptResult::TimedOut {
                        task_id: task_id_for_spawn,
                    }
                }
            }
        });
        Ok(())
    }

    fn ensure_lease(
        &self,
        run: &RunMeta,
        task: &Task,
        state: &mut RunState,
    ) -> AppResult<Option<WorktreeLease>> {
        if let Some(existing) = state.leases.get(&task.id).cloned() {
            return Ok(Some(existing));
        }
        let dependencies = collect_dependency_bases(task, &state.snapshots);
        match self.worktrees.prepare(run, task, &dependencies) {
            Ok(lease) => {
                let path_text = lease.path.to_string_lossy().into_owned();
                if let Some(snapshot) = state.snapshots.get_mut(&task.id) {
                    snapshot.branch = Some(lease.branch.clone());
                    snapshot.worktree = Some(path_text.clone());
                    snapshot.base_commit = Some(lease.base_commit.clone());
                    snapshot.run_base_commit = Some(lease.run_base_commit.clone());
                    snapshot.updated_at = now_iso();
                    self.save_task(snapshot)?;
                }
                self.bus.emit(ClusterEvent::WorktreeCreated {
                    task_id: task.id.clone(),
                    path: path_text,
                    branch: lease.branch.clone(),
                    base_commit: lease.base_commit.clone(),
                })?;
                state.leases.insert(task.id.clone(), lease.clone());
                Ok(Some(lease))
            }
            Err(err) => {
                let code = err.code();
                let message = err.to_string();
                self.emit_error(&format!("task:{}", task.id), code, &message, false)?;
                self.fail_task_and_downstream(state, &task.id, code, &message)?;
                Ok(None)
            }
        }
    }

    fn handle_attempt_result(
        &self,
        run: &RunMeta,
        state: &mut RunState,
        result: TaskAttemptResult,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        if let TaskAttemptResult::Verified {
            task_id, result, ..
        } = result
        {
            self.unregister_task_cancel(&task_id);
            let Some(active) = state.running.remove(&task_id) else {
                return Ok(());
            };
            return self
                .handle_verification_result(run, state, active, result, join_set, run_cancel);
        }
        let task_id = match &result {
            TaskAttemptResult::Finished { task_id, .. }
            | TaskAttemptResult::EngineError { task_id, .. }
            | TaskAttemptResult::TimedOut { task_id } => task_id.clone(),
            TaskAttemptResult::Verified { .. } => unreachable!("已在上面处理"),
        };
        self.unregister_task_cancel(&task_id);
        let Some(active) = state.running.remove(&task_id) else {
            return Ok(());
        };
        match result {
            TaskAttemptResult::Finished { execution, .. } => {
                self.handle_finished_attempt(run, state, active, execution, join_set, run_cancel)
            }
            TaskAttemptResult::EngineError { message, .. } => {
                self.sync_task_tokens(state, &active.task.id)?;
                let outcome = synthetic_outcome(FinishReason::Error, &message);
                self.handle_failed_attempt(
                    state,
                    active,
                    "worker_engine_error",
                    &message,
                    outcome,
                    true,
                    false,
                    run_cancel,
                )
            }
            TaskAttemptResult::TimedOut { .. } => {
                self.sync_task_tokens(state, &active.task.id)?;
                let message = format!(
                    "任务执行超过墙钟上限（{} 秒）",
                    self.ledger.budget().max_task_secs
                );
                let outcome = synthetic_outcome(FinishReason::Error, &message);
                self.handle_failed_attempt(
                    state,
                    active,
                    "worker_limit",
                    &message,
                    outcome,
                    true,
                    false,
                    run_cancel,
                )
            }
            TaskAttemptResult::Verified { .. } => unreachable!("已在上面处理"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_finished_attempt(
        &self,
        run: &RunMeta,
        state: &mut RunState,
        active: RunningAttempt,
        execution: WorkerExecution,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let task_id = active.task.id.clone();
        self.sync_task_tokens(state, &task_id)?;
        if let Some(snapshot) = state.snapshots.get_mut(&task_id) {
            snapshot.session_id = Some(execution.session_id.clone());
            snapshot.turns_used = snapshot.turns_used.saturating_add(execution.outcome.turns);
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        if run_cancel.is_cancelled() || self.ledger.is_run_exhausted() {
            if self.ledger.is_run_exhausted() && !run_cancel.is_cancelled() {
                run_cancel.cancel();
            }
            return self.handle_cancelled_attempt(state, active, execution);
        }
        if self.ledger.is_task_exhausted(&task_id) {
            let message = format!(
                "任务 token 预算耗尽（{}/{}）",
                self.ledger.task_used(&task_id),
                self.ledger.budget().max_tokens_per_task
            );
            return self.handle_failed_attempt(
                state,
                active,
                "worker_limit",
                &message,
                execution.outcome,
                false,
                false,
                run_cancel,
            );
        }
        match execution.outcome.reason {
            FinishReason::Completed => {
                self.handle_success_attempt(run, state, active, execution, join_set, run_cancel)
            }
            FinishReason::Cancelled => {
                if active.task_cancel.is_cancelled() && !run_cancel.is_cancelled() {
                    return self.handle_task_cancelled(
                        state,
                        active,
                        execution,
                        "用户请求取消该任务",
                    );
                }
                self.handle_failed_attempt(
                    state,
                    active,
                    "worker_limit",
                    "Worker 被取消",
                    execution.outcome,
                    true,
                    false,
                    run_cancel,
                )
            }
            FinishReason::Error | FinishReason::MaxTurns | FinishReason::TokenBudgetExceeded => {
                let message = execution
                    .outcome
                    .error
                    .clone()
                    .unwrap_or_else(|| execution.outcome.reason.label_zh().to_string());
                let auth = is_auth_error(&message);
                let code = if auth {
                    "auth_error"
                } else if execution.outcome.reason == FinishReason::Error {
                    "worker_error"
                } else {
                    "worker_limit"
                };
                let retryable = !auth && !self.ledger.is_task_exhausted(&task_id);
                self.handle_failed_attempt(
                    state,
                    active,
                    code,
                    &message,
                    execution.outcome,
                    retryable,
                    auth,
                    run_cancel,
                )
            }
        }
    }

    fn handle_success_attempt(
        &self,
        run: &RunMeta,
        state: &mut RunState,
        active: RunningAttempt,
        execution: WorkerExecution,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let task = active.task.clone();
        let task_id = task.id.clone();
        let scope = format!("task:{task_id}");
        let message = format!(
            "qihive({task_id}): attempt {} - {}",
            active.attempt, task.title
        );
        let snapshot_info = match self.worktrees.snapshot(&active.lease, &message) {
            Ok(info) => info,
            Err(err) => {
                let error_text = err.to_string();
                self.emit_error(&scope, err.code(), &error_text, false)?;
                self.sync_task_tokens(state, &task_id)?;
                self.bus.emit(ClusterEvent::WorkerFinished {
                    task_id: task_id.clone(),
                    worker_id: active.worker_id,
                    attempt: active.attempt,
                    outcome: execution.outcome,
                    commit_sha: None,
                })?;
                self.fail_task_and_downstream(state, &task_id, err.code(), &error_text)?;
                return Ok(());
            }
        };
        self.update_commit_record(state, &task_id, active.attempt, Some(&snapshot_info))?;
        self.export_patch_artifact(&active.lease, &task_id)?;
        self.sync_task_tokens(state, &task_id)?;
        let outcome_for_verify = execution.outcome.clone();
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id: task_id.clone(),
            worker_id: active.worker_id.clone(),
            attempt: active.attempt,
            outcome: execution.outcome,
            commit_sha: snapshot_info.commit_sha.clone(),
        })?;
        let from = state
            .schedule
            .status(&task_id)
            .unwrap_or(TaskStatus::Running);
        state
            .schedule
            .begin_verification(&task_id)
            .map_err(schedule_error)?;
        self.record_status_change(
            state,
            &task_id,
            from,
            TaskStatus::Verifying,
            active.attempt,
            Some("worker_completed"),
        )?;
        let mut active_for_verify = active;
        active_for_verify.outcome = Some(outcome_for_verify);
        state.verification_errors.remove(&task_id);
        state
            .running
            .insert(task_id.clone(), active_for_verify.clone());
        self.spawn_verification(run, state, active_for_verify, join_set, run_cancel)
    }

    fn spawn_verification(
        &self,
        run: &RunMeta,
        state: &mut RunState,
        active: RunningAttempt,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let task_id = active.task.id.clone();
        let diff = match self.worktrees.diff(&active.lease) {
            Ok(diff) => diff,
            Err(err) => {
                let message = format!("计算校验 diff 失败：{err}");
                self.emit_error(&format!("task:{task_id}"), err.code(), &message, false)?;
                state.running.remove(&task_id);
                self.fail_task_and_downstream(state, &task_id, err.code(), &message)?;
                return Ok(());
            }
        };
        let verifier = self.verifier.clone();
        self.bus.emit(ClusterEvent::VerificationStarted {
            task_id: task_id.clone(),
            attempt: active.attempt,
            verifier: verifier.label().to_string(),
        })?;
        let goal = run.goal.clone();
        let task = active.task.clone();
        let attempt = active.attempt;
        let worktree = active.lease.path.clone();
        let outcome = active.outcome.clone();
        let budget = self.ledger.clone();
        let bus = self.bus.clone();
        let cancel = run_cancel.clone();
        let settings = self.verify_settings.clone();
        let changed_files = diff.files_changed;
        let diff_text = diff.patch;
        let base_commit = diff.base_commit;
        let head_commit = diff.head_commit;
        let diff_stat = diff.stat;
        let diff_sha256 = diff.sha256;
        join_set.spawn(async move {
            let ctx = VerificationContext {
                goal: &goal,
                task: &task,
                attempt,
                worktree: &worktree,
                base_commit: &base_commit,
                head_commit: &head_commit,
                diff_stat: &diff_stat,
                diff_text: &diff_text,
                diff_sha256: &diff_sha256,
                changed_files: &changed_files,
                worker_outcome: outcome.as_ref(),
                budget,
                bus: Some(bus),
                cancel,
                settings,
                command_checks: Vec::new(),
            };
            let result = verifier.verify(&ctx).await;
            TaskAttemptResult::Verified {
                task_id: task_id.clone(),
                result,
            }
        });
        let _ = run;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_verification_result(
        &self,
        run: &RunMeta,
        state: &mut RunState,
        active: RunningAttempt,
        result: AppResult<VerificationResult>,
        join_set: &mut JoinSet<TaskAttemptResult>,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let task_id = active.task.id.clone();
        let verification = match result {
            Ok(result) => result,
            Err(err) => VerificationResult {
                task_id: task_id.clone(),
                attempt: active.attempt,
                verifier: self.verifier.label().to_string(),
                verdict: Verdict::Error,
                passed: false,
                score: None,
                summary: format!("校验器执行失败：{err}"),
                checks: Vec::new(),
                issues: Vec::new(),
                feedback: None,
                degraded: false,
                degraded_reason: None,
                unverified: false,
                commit_sha: None,
                diff_sha256: None,
                duration_ms: 0,
            },
        };
        {
            let guard = lock_store(&self.store);
            guard.save_verification(&verification)?;
        }
        if let Some(snapshot) = state.snapshots.get_mut(&task_id) {
            snapshot.last_verification = Some(verification.clone());
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        self.bus.emit(ClusterEvent::VerificationFinished {
            task_id: task_id.clone(),
            attempt: active.attempt,
            result: verification.clone(),
        })?;
        self.sync_task_tokens(state, &task_id)?;
        if run_cancel.is_cancelled() || self.ledger.is_run_exhausted() {
            if self.ledger.is_run_exhausted() && !run_cancel.is_cancelled() {
                run_cancel.cancel();
            }
            return Ok(());
        }
        if self.ledger.is_task_exhausted(&task_id) {
            let message = format!(
                "任务 token 预算耗尽（{}/{}）",
                self.ledger.task_used(&task_id),
                self.ledger.budget().max_tokens_per_task
            );
            return self.fail_task_and_downstream(state, &task_id, "worker_limit", &message);
        }
        match verification.verdict {
            Verdict::Passed if verification.ok() => {
                state.rework_feedback.remove(&task_id);
                state.verification_errors.remove(&task_id);
                let from = state
                    .schedule
                    .status(&task_id)
                    .unwrap_or(TaskStatus::Verifying);
                let newly_ready = state
                    .schedule
                    .complete_task(&task_id)
                    .map_err(schedule_error)?;
                self.record_status_change(
                    state,
                    &task_id,
                    from,
                    TaskStatus::Completed,
                    active.attempt,
                    Some("verification_passed"),
                )?;
                self.mark_ready_tasks(state, &newly_ready)?;
                Ok(())
            }
            Verdict::Failed => {
                let max_attempts = state
                    .snapshots
                    .get(&task_id)
                    .map(|snapshot| snapshot.max_attempts)
                    .unwrap_or(1)
                    .max(1);
                if active.attempt < max_attempts {
                    let feedback = verification
                        .feedback
                        .clone()
                        .unwrap_or_else(|| verification.summary.clone());
                    state.last_failures.remove(&task_id);
                    state.verification_errors.remove(&task_id);
                    let from = state
                        .schedule
                        .status(&task_id)
                        .unwrap_or(TaskStatus::Verifying);
                    state
                        .schedule
                        .request_rework(&task_id)
                        .map_err(schedule_error)?;
                    state
                        .rework_feedback
                        .insert(task_id.clone(), verification.clone());
                    self.record_status_change(
                        state,
                        &task_id,
                        from,
                        TaskStatus::Reworking,
                        active.attempt,
                        Some(&format!("verification_failed: {}", verification.summary)),
                    )?;
                    self.bus.emit(ClusterEvent::ReworkScheduled {
                        task_id: task_id.clone(),
                        next_attempt: active.attempt + 1,
                        feedback,
                    })?;
                } else {
                    let message = format!(
                        "校验未通过且已耗尽 {} 次尝试：{}",
                        active.attempt, verification.summary
                    );
                    self.fail_task_and_downstream(
                        state,
                        &task_id,
                        "verification_failed",
                        &message,
                    )?;
                }
                Ok(())
            }
            Verdict::Error | Verdict::Passed => {
                let retryable_error = verification.verdict == Verdict::Error;
                let retries = state
                    .verification_errors
                    .get(&task_id)
                    .copied()
                    .unwrap_or(0);
                if retryable_error && retries < 1 {
                    state
                        .verification_errors
                        .insert(task_id.clone(), retries + 1);
                    state.running.insert(task_id.clone(), active.clone());
                    self.spawn_verification(run, state, active, join_set, run_cancel)
                } else {
                    state.verification_errors.remove(&task_id);
                    let prefix = if retryable_error {
                        "独立校验基础设施错误（已重试一次）"
                    } else {
                        "校验结果不一致（verdict=passed 但 passed=false）"
                    };
                    let message = format!("{prefix}：{}", verification.summary);
                    self.fail_task_and_downstream(state, &task_id, "verification_error", &message)
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_failed_attempt(
        &self,
        state: &mut RunState,
        active: RunningAttempt,
        code: &str,
        message: &str,
        outcome: AgentOutcome,
        retryable: bool,
        fatal: bool,
        run_cancel: &CancellationToken,
    ) -> AppResult<()> {
        let task_id = active.task.id.clone();
        let snapshot_message = format!(
            "qihive({task_id}): attempt {} (failed: {code})",
            active.attempt
        );
        let snapshot_info =
            self.snapshot_best_effort(&active.lease, &snapshot_message, &task_id)?;
        self.update_commit_record(state, &task_id, active.attempt, snapshot_info.as_ref())?;
        self.export_patch_artifact(&active.lease, &task_id)?;
        self.sync_task_tokens(state, &task_id)?;
        let commit_sha = snapshot_info.and_then(|info| info.commit_sha);
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id: task_id.clone(),
            worker_id: active.worker_id,
            attempt: active.attempt,
            outcome,
            commit_sha,
        })?;
        self.emit_error(&format!("task:{task_id}"), code, message, fatal)?;
        if fatal {
            if state.stop_reason.is_none() {
                state.stop_reason = Some(RunStopReason::FatalAuth);
                self.bus.emit(ClusterEvent::RunCancelling {
                    reason: RunStopReason::FatalAuth.label().to_string(),
                })?;
            }
            run_cancel.cancel();
        }
        let max_attempts = state
            .snapshots
            .get(&task_id)
            .map(|snapshot| snapshot.max_attempts)
            .unwrap_or(1)
            .max(1);
        let can_retry = retryable && !fatal && active.attempt < max_attempts;
        if can_retry {
            state
                .last_failures
                .insert(task_id.clone(), message.to_string());
            let from = state
                .schedule
                .status(&task_id)
                .unwrap_or(TaskStatus::Running);
            state
                .schedule
                .request_retry(&task_id)
                .map_err(schedule_error)?;
            if let Some(snapshot) = state.snapshots.get_mut(&task_id) {
                snapshot.status = TaskStatus::Reworking;
                snapshot.updated_at = now_iso();
                self.save_task(snapshot)?;
            }
            self.bus.emit(ClusterEvent::TaskStatusChanged {
                task_id,
                from,
                to: TaskStatus::Reworking,
                attempt: active.attempt,
                reason: Some(format!(
                    "{code}: {message}（准备第 {} 次尝试）",
                    active.attempt + 1
                )),
            })?;
            Ok(())
        } else {
            self.fail_task_and_downstream(state, &task_id, code, message)
        }
    }

    fn unregister_task_cancel(&self, task_id: &str) {
        if let Some(registry) = &self.task_cancels {
            registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(task_id);
        }
    }

    fn handle_task_cancelled(
        &self,
        state: &mut RunState,
        active: RunningAttempt,
        execution: WorkerExecution,
        reason: &str,
    ) -> AppResult<()> {
        let task_id = active.task.id.clone();
        let snapshot_message = format!("qihive({task_id}): attempt {} (cancelled)", active.attempt);
        let snapshot_info =
            self.snapshot_best_effort(&active.lease, &snapshot_message, &task_id)?;
        self.update_commit_record(state, &task_id, active.attempt, snapshot_info.as_ref())?;
        self.export_patch_artifact(&active.lease, &task_id)?;
        self.sync_task_tokens(state, &task_id)?;
        let commit_sha = snapshot_info.and_then(|info| info.commit_sha);
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id: task_id.clone(),
            worker_id: active.worker_id,
            attempt: active.attempt,
            outcome: execution.outcome,
            commit_sha,
        })?;
        let skipped = state
            .schedule
            .cancel_task(&task_id)
            .map_err(schedule_error)?;
        if let Some(snapshot) = state.snapshots.get_mut(&task_id) {
            let from = snapshot.status;
            let attempt = snapshot.attempt;
            snapshot.status = TaskStatus::Cancelled;
            snapshot.error = Some(TaskFailure {
                code: "task_cancelled".to_string(),
                message: reason.to_string(),
            });
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
            self.bus.emit(ClusterEvent::TaskStatusChanged {
                task_id: task_id.clone(),
                from,
                to: TaskStatus::Cancelled,
                attempt,
                reason: Some(reason.to_string()),
            })?;
        }
        for skipped_id in skipped {
            if let Some(snapshot) = state.snapshots.get_mut(&skipped_id) {
                let from = snapshot.status;
                let attempt = snapshot.attempt;
                snapshot.status = TaskStatus::Skipped;
                snapshot.error = Some(TaskFailure {
                    code: "dependency_failed".to_string(),
                    message: format!("上游任务 {task_id} 被取消：{reason}"),
                });
                snapshot.updated_at = now_iso();
                self.save_task(snapshot)?;
                self.bus.emit(ClusterEvent::TaskStatusChanged {
                    task_id: skipped_id.clone(),
                    from,
                    to: TaskStatus::Skipped,
                    attempt,
                    reason: Some(format!("上游任务 {task_id} 被取消")),
                })?;
            }
        }
        Ok(())
    }

    fn handle_cancelled_attempt(
        &self,
        state: &mut RunState,
        active: RunningAttempt,
        execution: WorkerExecution,
    ) -> AppResult<()> {
        let task_id = active.task.id.clone();
        let snapshot_message = format!("qihive({task_id}): attempt {} (cancelled)", active.attempt);
        let snapshot_info =
            self.snapshot_best_effort(&active.lease, &snapshot_message, &task_id)?;
        self.update_commit_record(state, &task_id, active.attempt, snapshot_info.as_ref())?;
        self.export_patch_artifact(&active.lease, &task_id)?;
        self.sync_task_tokens(state, &task_id)?;
        let commit_sha = snapshot_info.and_then(|info| info.commit_sha);
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id,
            worker_id: active.worker_id,
            attempt: active.attempt,
            outcome: execution.outcome,
            commit_sha,
        })?;
        Ok(())
    }

    fn force_cancel_running_snapshot(&self, state: &mut RunState, task_id: &str) -> AppResult<()> {
        if let Some(active) = state.running.remove(task_id) {
            let snapshot_message = format!(
                "qihive({task_id}): attempt {} (forced-cancel)",
                active.attempt
            );
            if let Some(info) =
                self.snapshot_best_effort(&active.lease, &snapshot_message, task_id)?
            {
                self.update_commit_record(state, task_id, active.attempt, Some(&info))?;
            }
            self.export_patch_artifact(&active.lease, task_id)?;
        }
        Ok(())
    }

    fn snapshot_best_effort(
        &self,
        lease: &WorktreeLease,
        message: &str,
        task_id: &str,
    ) -> AppResult<Option<SnapshotInfo>> {
        match self.worktrees.snapshot(lease, message) {
            Ok(info) => Ok(Some(info)),
            Err(err) => {
                self.emit_error(
                    &format!("task:{task_id}"),
                    err.code(),
                    &format!("创建快照提交失败：{err}"),
                    false,
                )?;
                Ok(None)
            }
        }
    }

    fn update_commit_record(
        &self,
        state: &mut RunState,
        task_id: &str,
        attempt: u32,
        snapshot_info: Option<&SnapshotInfo>,
    ) -> AppResult<()> {
        if let Some(snapshot) = state.snapshots.get_mut(task_id) {
            if let Some(info) = snapshot_info {
                snapshot.commits.push(AttemptCommit {
                    attempt,
                    commit_sha: info.commit_sha.clone(),
                    head_sha: info.head_sha.clone(),
                    diff_stat: info.diff_stat.clone(),
                    diff_sha256: info.diff_sha256.clone(),
                });
            }
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        Ok(())
    }

    fn sync_task_tokens(&self, state: &mut RunState, task_id: &str) -> AppResult<()> {
        let tokens = self.ledger.task_used(task_id);
        if let Some(snapshot) = state.snapshots.get_mut(task_id) {
            if snapshot.tokens_used != tokens {
                snapshot.tokens_used = tokens;
                snapshot.updated_at = now_iso();
                self.save_task(snapshot)?;
            }
        }
        Ok(())
    }

    fn export_patch_artifact(&self, lease: &WorktreeLease, task_id: &str) -> AppResult<()> {
        let out_path = {
            let guard = lock_store(&self.store);
            guard.patch_path(task_id)
        };
        if let Err(err) = self.worktrees.export_patch(lease, &out_path) {
            self.emit_error(
                &format!("task:{task_id}"),
                err.code(),
                &format!("导出补丁失败：{err}"),
                false,
            )?;
        }
        Ok(())
    }

    fn record_status_change(
        &self,
        state: &mut RunState,
        task_id: &str,
        from: TaskStatus,
        to: TaskStatus,
        attempt: u32,
        reason: Option<&str>,
    ) -> AppResult<()> {
        if let Some(snapshot) = state.snapshots.get_mut(task_id) {
            snapshot.status = to;
            snapshot.attempt = attempt;
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        self.bus.emit(ClusterEvent::TaskStatusChanged {
            task_id: task_id.to_string(),
            from,
            to,
            attempt,
            reason: reason.map(str::to_string),
        })?;
        Ok(())
    }

    fn mark_ready_tasks(&self, state: &mut RunState, task_ids: &[TaskId]) -> AppResult<()> {
        for task_id in task_ids {
            if let Some(snapshot) = state.snapshots.get_mut(task_id) {
                snapshot.status = TaskStatus::Ready;
                snapshot.updated_at = now_iso();
                self.save_task(snapshot)?;
            }
            self.bus.emit(ClusterEvent::TaskReady {
                task_id: task_id.clone(),
            })?;
        }
        Ok(())
    }

    fn fail_task_and_downstream(
        &self,
        state: &mut RunState,
        task_id: &str,
        code: &str,
        message: &str,
    ) -> AppResult<()> {
        let skipped = state.schedule.fail_task(task_id).map_err(schedule_error)?;
        if let Some(snapshot) = state.snapshots.get_mut(task_id) {
            let from = snapshot.status;
            let attempt = snapshot.attempt;
            snapshot.status = TaskStatus::Failed;
            snapshot.error = Some(TaskFailure {
                code: code.to_string(),
                message: message.to_string(),
            });
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
            self.bus.emit(ClusterEvent::TaskStatusChanged {
                task_id: task_id.to_string(),
                from,
                to: TaskStatus::Failed,
                attempt,
                reason: Some(format!("{code}: {message}")),
            })?;
        }
        for skipped_id in skipped {
            if let Some(snapshot) = state.snapshots.get_mut(&skipped_id) {
                let from = snapshot.status;
                let attempt = snapshot.attempt;
                snapshot.status = TaskStatus::Skipped;
                snapshot.error = Some(TaskFailure {
                    code: "dependency_failed".to_string(),
                    message: format!("上游任务 {task_id} 失败：{message}"),
                });
                snapshot.updated_at = now_iso();
                self.save_task(snapshot)?;
                self.bus.emit(ClusterEvent::TaskStatusChanged {
                    task_id: skipped_id.clone(),
                    from,
                    to: TaskStatus::Skipped,
                    attempt,
                    reason: Some(format!("上游任务 {task_id} 失败")),
                })?;
            }
        }
        Ok(())
    }

    fn cancel_all_tasks(&self, state: &mut RunState, reason: &str) -> AppResult<()> {
        let cancelled_ids = state.schedule.cancel_all();
        for task_id in cancelled_ids {
            if let Some(snapshot) = state.snapshots.get_mut(&task_id) {
                let from = snapshot.status;
                if from.is_terminal() {
                    continue;
                }
                snapshot.status = TaskStatus::Cancelled;
                snapshot.updated_at = now_iso();
                let attempt = snapshot.attempt;
                self.save_task(snapshot)?;
                self.bus.emit(ClusterEvent::TaskStatusChanged {
                    task_id,
                    from,
                    to: TaskStatus::Cancelled,
                    attempt,
                    reason: Some(reason.to_string()),
                })?;
            }
        }
        Ok(())
    }

    fn finalize(
        &self,
        run: RunMeta,
        plan: Plan,
        mut state: RunState,
        status: RunStatus,
    ) -> AppResult<RunSummary> {
        for task in &plan.tasks {
            self.sync_task_tokens(&mut state, &task.id)?;
            let completed = state
                .snapshots
                .get(&task.id)
                .map(|snapshot| snapshot.status == TaskStatus::Completed)
                .unwrap_or(false);
            if !completed {
                continue;
            }
            let Some(lease) = state.leases.get(&task.id).cloned() else {
                continue;
            };
            let policy = if self.keep_worktrees {
                CleanupPolicy::Keep
            } else {
                CleanupPolicy::Remove
            };
            match self.worktrees.cleanup(&lease, policy) {
                Ok(outcome) => {
                    if outcome.removed {
                        if let Some(snapshot) = state.snapshots.get_mut(&task.id) {
                            snapshot.worktree_removed = true;
                            snapshot.updated_at = now_iso();
                            self.save_task(snapshot)?;
                        }
                        self.bus.emit(ClusterEvent::WorktreeRemoved {
                            task_id: task.id.clone(),
                            path: outcome.path,
                            branch_kept: outcome.branch_kept,
                            reason: "completed".to_string(),
                        })?;
                    }
                }
                Err(err) => {
                    self.emit_error(
                        &format!("task:{}", task.id),
                        err.code(),
                        &format!("清理 worktree 失败（路径可能残留）：{err}"),
                        false,
                    )?;
                }
            }
        }
        let total_tokens = self.ledger.run_used();
        let total_turns: u32 = state.snapshots.values().map(|s| s.turns_used).sum();
        let duration_ms =
            state.elapsed_offset_secs * 1000 + state.started_at.elapsed().as_millis() as u64;
        let ordered_snapshots: Vec<TaskSnapshot> = plan
            .tasks
            .iter()
            .filter_map(|task| state.snapshots.get(&task.id).cloned())
            .collect();
        let (report_path, patches_dir) = {
            let guard = lock_store(&self.store);
            (
                guard.report_path().to_string_lossy().into_owned(),
                guard.patches_dir().to_string_lossy().into_owned(),
            )
        };
        let mut summary = build_run_summary(
            &run,
            &plan,
            &ordered_snapshots,
            status,
            duration_ms,
            Some(report_path),
            Some(patches_dir),
        );
        summary.total_tokens = total_tokens;
        summary.role_usage = self.ledger.role_usage();
        summary.models = self
            .role_models
            .clone()
            .unwrap_or_else(|| ModelRoles::shared(run.model.clone()));
        // M1.5：按需把成功任务分支合并到 qihive/integration/<run-id>（绝不修改 main 或用户分支）
        if self.merge_strategy == MergeStrategy::Integration {
            let merge_report = match &self.integration_home {
                Some(home) => match integrate_run(home, &run, &plan, &ordered_snapshots) {
                    Ok(report) => report,
                    Err(err) => {
                        let message = format!("集成合并失败：{err}");
                        self.emit_error("integration", "integration_failed", &message, false)?;
                        let branch = super::integration::integration_branch_name(&run.run_id);
                        MergeReport {
                            strategy: MergeStrategy::Integration,
                            integration_branch: branch.clone(),
                            base_commit: run.base_commit.clone(),
                            merged_tasks: Vec::new(),
                            skipped_tasks: Vec::new(),
                            conflicts: Vec::new(),
                            errors: vec![message],
                            integration_diff_path: None,
                            diff_stat: String::new(),
                        }
                    }
                },
                None => MergeReport {
                    strategy: MergeStrategy::Integration,
                    integration_branch: super::integration::integration_branch_name(&run.run_id),
                    base_commit: run.base_commit.clone(),
                    merged_tasks: Vec::new(),
                    skipped_tasks: Vec::new(),
                    conflicts: Vec::new(),
                    errors: vec!["未配置 QIHIVE_HOME，无法执行集成合并".to_string()],
                    integration_diff_path: None,
                    diff_stat: String::new(),
                },
            };
            summary.integration_branch = Some(merge_report.integration_branch.clone());
            if merge_report.has_conflicts() {
                let message = format!(
                    "集成合并存在 {} 个任务冲突（退出码 5）：{}",
                    merge_report.conflicts.len(),
                    merge_report
                        .conflicts
                        .iter()
                        .map(|conflict| conflict.task_id.as_str())
                        .collect::<Vec<_>>()
                        .join("、")
                );
                self.emit_error("integration", "integration_conflict", &message, false)?;
            }
            summary.merge = Some(merge_report);
        }
        let report = render_report_markdown(&run, &plan, &summary, &ordered_snapshots);
        {
            let guard = lock_store(&self.store);
            guard.write_report(&report)?;
            guard.save_summary(&summary)?;
            let previous = guard.load_run().ok();
            let mut meta = run.clone();
            meta.updated_at = now_iso();
            let snapshot_defaults = previous
                .clone()
                .unwrap_or_else(|| RunSnapshot::new(meta.clone()));
            let run_snapshot = RunSnapshot {
                meta,
                status,
                total_tokens,
                total_turns,
                budget: self.ledger.budget(),
                started_at_unix: previous
                    .as_ref()
                    .and_then(|item| item.started_at_unix)
                    .or_else(|| Some(now_unix())),
                verify_mode: previous
                    .as_ref()
                    .map(|item| item.verify_mode)
                    .unwrap_or_default(),
                no_auto_verify: previous
                    .as_ref()
                    .map(|item| item.no_auto_verify)
                    .unwrap_or(false),
                verify_commands: previous
                    .as_ref()
                    .map(|item| item.verify_commands.clone())
                    .unwrap_or_default(),
                allow_shell: previous
                    .as_ref()
                    .map(|item| item.allow_shell)
                    .unwrap_or(false),
                allow_planner_commands: previous
                    .as_ref()
                    .map(|item| item.allow_planner_commands)
                    .unwrap_or(false),
                keep_worktrees: previous
                    .as_ref()
                    .map(|item| item.keep_worktrees)
                    .unwrap_or(self.keep_worktrees),
                planner_model: previous
                    .as_ref()
                    .and_then(|item| item.planner_model.clone())
                    .or_else(|| {
                        self.role_models
                            .as_ref()
                            .map(|models| models.planner.clone())
                    }),
                verifier_model: previous
                    .as_ref()
                    .and_then(|item| item.verifier_model.clone())
                    .or_else(|| {
                        self.role_models
                            .as_ref()
                            .map(|models| models.verifier.clone())
                    }),
                merge_strategy: self.merge_strategy,
                planner_tokens: self.ledger.planner_used(),
                verifier_tokens: self.ledger.verifier_used(),
                compaction_tokens: self.ledger.compaction_used(),
                ..snapshot_defaults
            };
            guard.save_run(&run_snapshot)?;
        }
        self.bus.emit(ClusterEvent::RunFinished {
            summary: summary.clone(),
        })?;
        Ok(summary)
    }

    fn save_task(&self, snapshot: &TaskSnapshot) -> AppResult<()> {
        let guard = lock_store(&self.store);
        guard.save_task(snapshot)
    }

    fn emit_error(&self, scope: &str, code: &str, message: &str, fatal: bool) -> AppResult<()> {
        self.bus.emit(ClusterEvent::Error {
            scope: scope.to_string(),
            code: code.to_string(),
            message: message.to_string(),
            fatal,
        })?;
        Ok(())
    }
}

fn write_heartbeat(store: &SharedRunStore, run_id: &str) -> AppResult<()> {
    let guard = lock_store(store);
    guard.write_heartbeat(&HeartbeatInfo {
        run_id: run_id.to_string(),
        pid: std::process::id(),
        updated_at: format_utc(now_unix()),
        updated_at_unix: now_unix(),
        active_tasks: 0,
    })
}

fn spawn_user_cancel_watcher(
    user_cancel: &CancellationToken,
    run_cancel: &CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let user = user_cancel.clone();
    let run = run_cancel.clone();
    tokio::spawn(async move {
        user.cancelled().await;
        run.cancel();
    })
}

fn spawn_wall_clock_watcher(
    remaining_wall_secs: u64,
    run_cancel: &CancellationToken,
    wall_timed_out: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<()> {
    let run = run_cancel.clone();
    tokio::spawn(async move {
        if remaining_wall_secs == 0 {
            wall_timed_out.store(true, Ordering::SeqCst);
            run.cancel();
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(remaining_wall_secs)) => {
                wall_timed_out.store(true, Ordering::SeqCst);
                run.cancel();
            }
            _ = run.cancelled() => {}
        }
    })
}

fn lock_store(store: &SharedRunStore) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn schedule_error(err: ScheduleError) -> AppError {
    AppError::msg(format!("任务状态迁移失败：{err}"))
}

fn validate_agents(agents: u32) -> AppResult<()> {
    if agents == 0 || agents > 16 {
        return Err(AppError::msg(format!(
            "--agents 必须在 1～16 之间（当前为 {agents}）"
        )));
    }
    Ok(())
}

fn push_commit_record(snapshot: &mut TaskSnapshot, attempt: u32, info: &SnapshotInfo) {
    snapshot.commits.push(AttemptCommit {
        attempt,
        commit_sha: info.commit_sha.clone(),
        head_sha: info.head_sha.clone(),
        diff_stat: info.diff_stat.clone(),
        diff_sha256: info.diff_sha256.clone(),
    });
    snapshot.updated_at = now_iso();
}

fn now_iso() -> String {
    format_utc(now_unix())
}

fn conflicts_with_running(task: &Task, running: &BTreeMap<TaskId, RunningAttempt>) -> bool {
    if task.write_scope.is_empty() {
        return false;
    }
    running.values().any(|active| {
        active.task.write_scope.iter().any(|running_scope| {
            task.write_scope
                .iter()
                .any(|scope| scopes_overlap(scope, running_scope))
        })
    })
}

fn collect_dependency_bases(
    task: &Task,
    snapshots: &BTreeMap<TaskId, TaskSnapshot>,
) -> Vec<DependencyBase> {
    let mut dependencies = Vec::new();
    for dependency_id in &task.depends_on {
        let Some(snapshot) = snapshots.get(dependency_id) else {
            continue;
        };
        if snapshot.status != TaskStatus::Completed {
            continue;
        }
        let Some(commit) = snapshot
            .commits
            .iter()
            .rev()
            .find_map(|commit| commit.commit_sha.clone())
        else {
            continue;
        };
        let Some(branch) = snapshot.branch.clone() else {
            continue;
        };
        dependencies.push(DependencyBase {
            task_id: dependency_id.clone(),
            branch,
            commit,
        });
    }
    dependencies
}

#[allow(clippy::too_many_arguments)]
fn build_worker_spec(
    run: &RunMeta,
    task: &Task,
    lease: &WorktreeLease,
    attempt: u32,
    session_id: Option<String>,
    previous_failure: Option<&str>,
    rework_feedback: Option<&VerificationResult>,
) -> WorkerSpec {
    let mut spec = WorkerSpec {
        run_id: run.run_id.clone(),
        task_id: task.id.clone(),
        role: WorkerRole::from_task_kind(task.kind),
        prompt: String::new(),
        repo_root: PathBuf::from(&run.repo_root),
        worktree: lease.path.clone(),
        branch: lease.branch.clone(),
        base_commit: lease.base_commit.clone(),
        attempt,
        session_id,
    };
    if let Some(verification) = rework_feedback {
        spec.prompt = build_rework_prompt(task, &spec, attempt, verification);
        return spec;
    }
    let mut prompt = build_worker_prompt(task, &spec);
    if attempt > 1 || previous_failure.is_some() {
        prompt.push_str("\n\n重试说明：");
        prompt.push_str(&format!(
            "\n- 这是第 {attempt} 次尝试；当前 worktree 中保留了之前尝试的快照提交。"
        ));
        if let Some(reason) = previous_failure {
            prompt.push_str(&format!("\n- 上一次尝试失败/超时原因：{reason}"));
        }
        prompt.push_str(
            "\n- 请基于当前工作区已有改动继续修复，优先完成最核心的验收标准，避免重复无效操作。",
        );
    }
    spec.prompt = prompt;
    spec
}

fn build_rework_prompt(
    task: &Task,
    spec: &WorkerSpec,
    attempt: u32,
    verification: &VerificationResult,
) -> String {
    let mut prompt = String::new();
    prompt.push_str(
        "你是 Qihive 集群中的 Worker。上一轮尝试的改动已提交，但独立校验未通过；请在同一 worktree、分支与会话中继续返工。\n\n",
    );
    prompt.push_str(&format!("任务 ID：{}\n标题：{}\n", task.id, task.title));
    prompt.push_str(&format!(
        "工作分支：{}\n工作目录：{}\n",
        spec.branch,
        spec.worktree.display()
    ));
    prompt.push_str("\n任务描述：\n");
    prompt.push_str(task.description.trim());
    prompt.push_str("\n\n验收标准：\n");
    for criterion in &task.acceptance_criteria {
        prompt.push_str(&format!("- {criterion}\n"));
    }
    prompt.push_str(&format!(
        "\n这是第 {attempt} 次尝试。上一轮校验结论：{}（verifier={}）— {}\n",
        verification.verdict_label(),
        verification.verifier,
        verification.summary
    ));
    let failed_checks: Vec<&crate::cluster::model::CheckResult> = verification
        .checks
        .iter()
        .filter(|check| !check.passed)
        .collect();
    if !failed_checks.is_empty() {
        prompt.push_str("\n未通过的校验项：\n");
        for check in failed_checks {
            let exit = check
                .exit_code
                .map(|code| code.to_string())
                .unwrap_or_else(|| "无".to_string());
            prompt.push_str(&format!(
                "- `{}`（退出码 {exit}）：{}\n",
                check.name,
                check.output_excerpt.trim()
            ));
        }
    }
    if !verification.issues.is_empty() {
        prompt.push_str("\n校验发现的问题：\n");
        for issue in &verification.issues {
            let location = match (&issue.file, issue.line) {
                (Some(file), Some(line)) => format!("（{file}:{line}）"),
                (Some(file), None) => format!("（{file}）"),
                _ => String::new(),
            };
            prompt.push_str(&format!("- {location}{}", issue.message));
            if let Some(suggestion) = &issue.suggestion {
                prompt.push_str(&format!("；建议：{suggestion}"));
            }
            prompt.push('\n');
        }
    }
    if let Some(feedback) = &verification.feedback {
        prompt.push_str("\n返工反馈：\n");
        prompt.push_str(feedback.trim());
        prompt.push('\n');
    }
    prompt.push_str(
        "\n返工要求：\n- 只修复反馈中的问题，不要重做已完成部分；\n- 修复后请确认相关校验命令可以通过；\n- 如认为反馈有误，请在最终答复中说明理由。\n",
    );
    prompt.push_str(
        "说明：当前 worktree、分支与改动均已保留；请直接基于已有内容修改并完成本轮修复。",
    );
    prompt
}

fn synthetic_outcome(reason: FinishReason, message: &str) -> AgentOutcome {
    AgentOutcome {
        reason,
        turns: 0,
        assistant_text: String::new(),
        input_tokens: 0,
        output_tokens: 0,
        error: Some(message.to_string()),
    }
}

fn is_auth_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("http 401")
        || lower.contains("http 403")
        || message.contains("鉴权失败")
        || message.contains("API Key")
}

fn compute_run_status(schedule: &DagSchedule) -> RunStatus {
    let counts = schedule.status_counts();
    let total = schedule.dag().len();
    let completed = counts.get(&TaskStatus::Completed).copied().unwrap_or(0);
    let failed = counts.get(&TaskStatus::Failed).copied().unwrap_or(0);
    let skipped = counts.get(&TaskStatus::Skipped).copied().unwrap_or(0);
    let cancelled = counts.get(&TaskStatus::Cancelled).copied().unwrap_or(0);
    if cancelled > 0 {
        RunStatus::Cancelled
    } else if total > 0 && completed == total && failed == 0 && skipped == 0 {
        RunStatus::Completed
    } else if completed > 0 {
        RunStatus::PartiallyCompleted
    } else {
        RunStatus::Failed
    }
}

fn final_run_status(state: &RunState) -> RunStatus {
    match state.stop_reason {
        Some(RunStopReason::User) => RunStatus::Cancelled,
        Some(
            RunStopReason::RunBudget | RunStopReason::RunWallClock | RunStopReason::SoftBudgetPause,
        ) => RunStatus::BudgetExhausted,
        Some(RunStopReason::FatalAuth) => RunStatus::Failed,
        None => compute_run_status(&state.schedule),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::model::Task;

    fn sample_plan() -> Plan {
        let mut a = Task::new("a", "任务 A", "无依赖");
        a.acceptance_criteria = vec!["完成".into()];
        let mut b = Task::new("b", "任务 B", "依赖 A");
        b.depends_on = vec!["a".into()];
        b.acceptance_criteria = vec!["完成".into()];
        let mut c = Task::new("c", "任务 C", "依赖 A");
        c.depends_on = vec!["a".into()];
        c.acceptance_criteria = vec!["完成".into()];
        let mut d = Task::new("d", "任务 D", "依赖 B 与 C");
        d.depends_on = vec!["b".into(), "c".into()];
        d.acceptance_criteria = vec!["完成".into()];
        Plan {
            goal: "测试调度".into(),
            tasks: vec![a, b, c, d],
            notes: String::new(),
            metadata: Default::default(),
        }
    }

    #[test]
    fn test_schedule_initial_ready_and_dependency_completion() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Ready));
        assert_eq!(schedule.status("b"), Some(TaskStatus::Pending));
        assert_eq!(schedule.ready_tasks(), vec!["a".to_string()]);
        assert!(schedule.next_runnable(0, 0).is_empty());
        assert_eq!(schedule.next_runnable(0, 2), vec!["a".to_string()]);

        schedule.start_task("a").unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Running));
        assert!(schedule.next_runnable(1, 1).is_empty());
        assert!(schedule.next_runnable(0, 2).is_empty());

        schedule.begin_verification("a").unwrap();
        let newly_ready = schedule.complete_task("a").unwrap();
        assert_eq!(newly_ready, vec!["b".to_string(), "c".to_string()]);
        assert_eq!(
            schedule.next_runnable(0, 2),
            vec!["b".to_string(), "c".to_string()]
        );

        schedule.start_task("b").unwrap();
        schedule.start_task("c").unwrap();
        schedule.begin_verification("b").unwrap();
        // 只有 b 完成时 d 仍需等待 c
        assert!(schedule.complete_task("b").unwrap().is_empty());
        schedule.begin_verification("c").unwrap();
        assert_eq!(schedule.complete_task("c").unwrap(), vec!["d".to_string()]);
        assert_eq!(schedule.status("d"), Some(TaskStatus::Ready));
        assert!(!schedule.is_finished());
        assert_eq!(
            schedule.status_counts().get(&TaskStatus::Completed),
            Some(&3)
        );
    }

    #[test]
    fn test_schedule_rework_transitions() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.request_rework("a").unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Reworking));
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Completed));
    }

    #[test]
    fn test_schedule_fail_task_skips_downstream_only() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        // b、c 已 Ready；b 失败后 d 应被跳过，c 不受影响
        let skipped = schedule.fail_task("b").unwrap();
        assert_eq!(skipped, vec!["d".to_string()]);
        assert_eq!(schedule.status("b"), Some(TaskStatus::Failed));
        assert_eq!(schedule.status("d"), Some(TaskStatus::Skipped));
        assert_eq!(schedule.status("c"), Some(TaskStatus::Ready));
        assert!(schedule.ready_tasks().contains(&"c".to_string()));
        assert!(!schedule.ready_tasks().contains(&"b".to_string()));

        // 已完成任务不可再次标记失败
        let err = schedule.fail_task("a").unwrap_err();
        assert!(matches!(err, ScheduleError::InvalidTransition { .. }));
    }

    #[test]
    fn test_schedule_invalid_transitions_and_unknown_task() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        let err = schedule.start_task("b").unwrap_err();
        assert!(matches!(
            err,
            ScheduleError::InvalidTransition {
                from: TaskStatus::Pending,
                to: TaskStatus::Running,
                ..
            }
        ));
        assert!(matches!(
            schedule.start_task("missing").unwrap_err(),
            ScheduleError::UnknownTask(id) if id == "missing"
        ));
        assert!(schedule.complete_task("a").is_err());
    }

    #[test]
    fn test_schedule_cancel_all_keeps_terminal_statuses() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        schedule.start_task("b").unwrap();
        let cancelled = schedule.cancel_all();
        assert_eq!(
            cancelled,
            vec!["b".to_string(), "c".to_string(), "d".to_string()]
        );
        assert_eq!(schedule.status("a"), Some(TaskStatus::Completed));
        assert_eq!(schedule.status("b"), Some(TaskStatus::Cancelled));
        assert!(schedule.is_finished());
    }

    #[test]
    fn test_schedule_next_runnable_uses_priority_within_ready() {
        let mut plan = sample_plan();
        plan.tasks[2].priority = 0; // c 优先级高于 b（默认 0 与 0 相同，让 b 更低优先级）
        plan.tasks[1].priority = 9; // b 后续调度
        let mut schedule = DagSchedule::from_plan(&plan).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        assert_eq!(schedule.next_runnable(0, 1), vec!["c".to_string()]);
        assert_eq!(
            schedule.next_runnable(0, 2),
            vec!["c".to_string(), "b".to_string()]
        );
    }
}
