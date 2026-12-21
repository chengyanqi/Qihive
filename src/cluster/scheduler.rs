//! DAG 调度：M1.0 纯状态机骨架 + M1.1 单 Worker 顺序执行调度器。
//!
//! - `DagSchedule`：维护任务状态迁移、就绪任务计算、并发槽位选择与失败下游传播；
//! - `DagScheduler`：在 `DagSchedule` 之上接入 `WorkerEngine`（M0 `SingleAgent`）、
//!   `WorktreeManager`、`ClusterEventBus` 与 `RunStore`，完成 M1.1 单 Worker 闭环。

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, MutexGuard};
use std::time::Instant;

use thiserror::Error;
use tokio_util::sync::CancellationToken;

use super::aggregate::{build_run_summary, render_report_markdown};
use super::dag::{Dag, DagError};
use super::event::{ensure_no_persist_error, ClusterEventBus};
use super::model::{
    AttemptCommit, CheckResult, ClusterEvent, Plan, RunMeta, RunSnapshot, RunStatus, RunSummary,
    Task, TaskFailure, TaskId, TaskSnapshot, TaskStatus, Verdict, VerificationResult, WorkerRole,
    WorkerSpec,
};
use super::store::{RunStore, SharedRunStore};
use super::worker::{build_worker_prompt, WorkerEngine, WorkerExecution};
use super::worktree::{
    CleanupPolicy, DependencyBase, SnapshotInfo, WorktreeLease, WorktreeManager,
};
use crate::error::{AppError, AppResult};
use crate::event::FinishReason;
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
// M1.1 单 Worker 顺序执行调度器
// ---------------------------------------------------------------------------

/// 单 Worker 顺序执行调度器：在不并行的前提下按拓扑顺序执行计划中的全部任务。
///
/// M1.1 范围：git worktree 隔离、快照提交、RunStore 持久化、EventBus 广播、
/// 简化 diff-only 校验记录；多 Worker 并发/依赖基线策略/完整 Verifier 在后续里程碑实现。
pub struct DagScheduler {
    worker: WorkerEngine,
    worktrees: Arc<dyn WorktreeManager>,
    store: SharedRunStore,
    bus: Arc<ClusterEventBus>,
    keep_worktrees: bool,
}

struct RunState {
    schedule: DagSchedule,
    snapshots: BTreeMap<TaskId, TaskSnapshot>,
    leases: BTreeMap<TaskId, WorktreeLease>,
    started_at: Instant,
}

impl DagScheduler {
    /// 创建调度器
    pub fn new(
        worker: WorkerEngine,
        worktrees: Arc<dyn WorktreeManager>,
        store: SharedRunStore,
        bus: Arc<ClusterEventBus>,
        keep_worktrees: bool,
    ) -> Self {
        Self {
            worker,
            worktrees,
            store,
            bus,
            keep_worktrees,
        }
    }

    /// 顺序执行一个已校验的计划，写入 RunStore/报告并返回 `RunSummary`。
    pub async fn run(
        &self,
        run: RunMeta,
        plan: Plan,
        cancel: CancellationToken,
    ) -> AppResult<RunSummary> {
        if run.agents != 1 {
            return Err(AppError::msg(format!(
                "M1.1 仅支持 --agents 1（当前为 {}）；多 Worker 并发将在 M1.2 实现。",
                run.agents
            )));
        }
        let schedule = DagSchedule::from_plan(&plan)
            .map_err(|errors| AppError::msg(format!("计划 DAG 校验失败：{errors:?}")))?;
        let mut state = RunState {
            schedule,
            snapshots: BTreeMap::new(),
            leases: BTreeMap::new(),
            started_at: Instant::now(),
        };
        state.snapshots = self.init_snapshots(&run, &plan, &state.schedule)?;
        self.emit_initial_ready(&plan, &state)?;
        while !state.schedule.is_finished() {
            if cancel.is_cancelled() {
                self.cancel_all_tasks(&mut state, "用户取消运行")?;
                break;
            }
            let ready = state.schedule.next_runnable(0, 1);
            let Some(task_id) = ready.into_iter().next() else {
                break;
            };
            let Some(task) = plan.task(&task_id).cloned() else {
                return Err(AppError::msg(format!("计划中找不到任务：{task_id}")));
            };
            if self
                .run_single_task(&run, &task, &mut state, &cancel)
                .await?
            {
                break;
            }
            ensure_no_persist_error(&self.bus)?;
        }
        if !state.schedule.is_finished() {
            self.cancel_all_tasks(&mut state, "调度结束但仍有未进入终态的任务")?;
        }
        self.finalize(run, plan, state)
    }

    async fn run_single_task(
        &self,
        run: &RunMeta,
        task: &Task,
        state: &mut RunState,
        cancel: &CancellationToken,
    ) -> AppResult<bool> {
        self.start_task(state, &task.id)?;
        let Some(lease) = self.prepare_worktree(run, task, state)? else {
            return Ok(false);
        };
        let spec = build_worker_spec(run, task, &lease);
        let execution = match self
            .worker
            .run(task, &spec, "w1", &self.bus, cancel.clone())
            .await
        {
            Ok(execution) => execution,
            Err(err) => {
                let message = err.to_string();
                self.emit_error(
                    &format!("task:{}", task.id),
                    "worker_engine_error",
                    &message,
                    false,
                )?;
                self.fail_task_and_downstream(state, &task.id, "worker_engine_error", &message)?;
                return Ok(false);
            }
        };
        self.record_worker_usage(state, &task.id, &execution)?;
        if cancel.is_cancelled() || execution.outcome.reason == FinishReason::Cancelled {
            self.handle_worker_cancelled(task, state, &lease, execution)?;
            self.cancel_all_tasks(state, "用户取消运行")?;
            return Ok(true);
        }
        if execution.outcome.reason == FinishReason::Completed {
            self.handle_worker_success(task, state, &lease, execution)?;
        } else {
            self.handle_worker_failure(task, state, &lease, execution)?;
        }
        Ok(false)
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

    fn start_task(&self, state: &mut RunState, task_id: &str) -> AppResult<()> {
        let from = state
            .schedule
            .status(task_id)
            .ok_or_else(|| AppError::msg(format!("未知任务：{task_id}")))?;
        state.schedule.start_task(task_id).map_err(schedule_error)?;
        if let Some(snapshot) = state.snapshots.get_mut(task_id) {
            snapshot.status = TaskStatus::Running;
            snapshot.attempt = 1;
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        self.bus.emit(ClusterEvent::TaskStatusChanged {
            task_id: task_id.to_string(),
            from,
            to: TaskStatus::Running,
            attempt: 1,
            reason: None,
        })?;
        Ok(())
    }

    fn prepare_worktree(
        &self,
        run: &RunMeta,
        task: &Task,
        state: &mut RunState,
    ) -> AppResult<Option<WorktreeLease>> {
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

    fn record_worker_usage(
        &self,
        state: &mut RunState,
        task_id: &str,
        execution: &WorkerExecution,
    ) -> AppResult<()> {
        if let Some(snapshot) = state.snapshots.get_mut(task_id) {
            snapshot.session_id = Some(execution.session_id.clone());
            snapshot.turns_used = snapshot.turns_used.saturating_add(execution.outcome.turns);
            snapshot.tokens_used = snapshot
                .tokens_used
                .saturating_add(execution.outcome.total_tokens());
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        Ok(())
    }

    fn handle_worker_success(
        &self,
        task: &Task,
        state: &mut RunState,
        lease: &WorktreeLease,
        execution: WorkerExecution,
    ) -> AppResult<()> {
        let scope = format!("task:{}", task.id);
        let message = format!("qihive({}): attempt 1 - {}", task.id, task.title);
        let snapshot_info = match self.worktrees.snapshot(lease, &message) {
            Ok(info) => info,
            Err(err) => {
                let error_text = err.to_string();
                self.emit_error(&scope, err.code(), &error_text, false)?;
                self.bus.emit(ClusterEvent::WorkerFinished {
                    task_id: task.id.clone(),
                    worker_id: execution.worker_id,
                    attempt: 1,
                    outcome: execution.outcome,
                    commit_sha: None,
                })?;
                self.fail_task_and_downstream(state, &task.id, err.code(), &error_text)?;
                return Ok(());
            }
        };
        self.update_commit_record(state, &task.id, 1, Some(&snapshot_info))?;
        self.export_patch_artifact(lease, &task.id)?;
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id: task.id.clone(),
            worker_id: execution.worker_id,
            attempt: 1,
            outcome: execution.outcome,
            commit_sha: snapshot_info.commit_sha.clone(),
        })?;

        let from = state
            .schedule
            .status(&task.id)
            .unwrap_or(TaskStatus::Running);
        state
            .schedule
            .begin_verification(&task.id)
            .map_err(schedule_error)?;
        self.record_status_change(
            state,
            &task.id,
            from,
            TaskStatus::Verifying,
            1,
            Some("worker_completed"),
        )?;
        let result = self.run_minimal_verification(task, state, &snapshot_info)?;
        let from_verify = state
            .schedule
            .status(&task.id)
            .unwrap_or(TaskStatus::Verifying);
        let newly_ready = state
            .schedule
            .complete_task(&task.id)
            .map_err(schedule_error)?;
        let _ = result;
        self.record_status_change(
            state,
            &task.id,
            from_verify,
            TaskStatus::Completed,
            1,
            Some("completed"),
        )?;
        self.mark_ready_tasks(state, &newly_ready)?;
        Ok(())
    }

    fn run_minimal_verification(
        &self,
        task: &Task,
        state: &mut RunState,
        snapshot_info: &SnapshotInfo,
    ) -> AppResult<VerificationResult> {
        self.bus.emit(ClusterEvent::VerificationStarted {
            task_id: task.id.clone(),
            attempt: 1,
            verifier: "m1.1-diff-only".to_string(),
        })?;
        let result = build_minimal_verification(task, 1, snapshot_info);
        {
            let guard = lock_store(&self.store);
            guard.save_verification(&result)?;
        }
        if let Some(snapshot) = state.snapshots.get_mut(&task.id) {
            snapshot.last_verification = Some(result.clone());
            snapshot.updated_at = now_iso();
            self.save_task(snapshot)?;
        }
        self.bus.emit(ClusterEvent::VerificationFinished {
            task_id: task.id.clone(),
            attempt: 1,
            result: result.clone(),
        })?;
        Ok(result)
    }

    fn handle_worker_failure(
        &self,
        task: &Task,
        state: &mut RunState,
        lease: &WorktreeLease,
        execution: WorkerExecution,
    ) -> AppResult<()> {
        let code = match execution.outcome.reason {
            FinishReason::Error => "worker_error",
            FinishReason::MaxTurns | FinishReason::TokenBudgetExceeded => "worker_limit",
            _ => "worker_failed",
        };
        let message = execution
            .outcome
            .error
            .clone()
            .unwrap_or_else(|| execution.outcome.reason.label_zh().to_string());
        let message_text = format!("qihive({}): attempt 1 (failed)", task.id);
        let snapshot_info = self.snapshot_best_effort(lease, &message_text, &task.id)?;
        self.update_commit_record(state, &task.id, 1, snapshot_info.as_ref())?;
        self.export_patch_artifact(lease, &task.id)?;
        let commit_sha = snapshot_info.and_then(|info| info.commit_sha);
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id: task.id.clone(),
            worker_id: execution.worker_id,
            attempt: 1,
            outcome: execution.outcome,
            commit_sha,
        })?;
        self.emit_error(&format!("task:{}", task.id), code, &message, false)?;
        self.fail_task_and_downstream(state, &task.id, code, &message)?;
        Ok(())
    }

    fn handle_worker_cancelled(
        &self,
        task: &Task,
        state: &mut RunState,
        lease: &WorktreeLease,
        execution: WorkerExecution,
    ) -> AppResult<()> {
        let message_text = format!("qihive({}): attempt 1 (cancelled)", task.id);
        let snapshot_info = self.snapshot_best_effort(lease, &message_text, &task.id)?;
        self.update_commit_record(state, &task.id, 1, snapshot_info.as_ref())?;
        self.export_patch_artifact(lease, &task.id)?;
        let commit_sha = snapshot_info.and_then(|info| info.commit_sha);
        self.bus.emit(ClusterEvent::WorkerFinished {
            task_id: task.id.clone(),
            worker_id: execution.worker_id,
            attempt: 1,
            outcome: execution.outcome,
            commit_sha,
        })?;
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

    fn finalize(&self, run: RunMeta, plan: Plan, mut state: RunState) -> AppResult<RunSummary> {
        for task in &plan.tasks {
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
        let status = compute_run_status(&state.schedule);
        let total_tokens: u64 = state.snapshots.values().map(|s| s.tokens_used).sum();
        let total_turns: u32 = state.snapshots.values().map(|s| s.turns_used).sum();
        let duration_ms = state.started_at.elapsed().as_millis() as u64;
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
        let summary = build_run_summary(
            &run,
            &plan,
            &ordered_snapshots,
            status,
            duration_ms,
            Some(report_path),
            Some(patches_dir),
        );
        let report = render_report_markdown(&run, &plan, &summary, &ordered_snapshots);
        {
            let guard = lock_store(&self.store);
            guard.write_report(&report)?;
            guard.save_summary(&summary)?;
            let mut meta = run.clone();
            meta.updated_at = now_iso();
            let run_snapshot = RunSnapshot {
                meta,
                status,
                total_tokens,
                total_turns,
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

fn lock_store(store: &SharedRunStore) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn schedule_error(err: ScheduleError) -> AppError {
    AppError::msg(format!("任务状态迁移失败：{err}"))
}

fn now_iso() -> String {
    format_utc(now_unix())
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
            .last()
            .and_then(|commit| commit.commit_sha.clone())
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

fn build_worker_spec(run: &RunMeta, task: &Task, lease: &WorktreeLease) -> WorkerSpec {
    let mut spec = WorkerSpec {
        run_id: run.run_id.clone(),
        task_id: task.id.clone(),
        role: WorkerRole::from_task_kind(task.kind),
        prompt: String::new(),
        repo_root: PathBuf::from(&run.repo_root),
        worktree: lease.path.clone(),
        branch: lease.branch.clone(),
        base_commit: lease.base_commit.clone(),
        attempt: 1,
        session_id: None,
    };
    spec.prompt = build_worker_prompt(task, &spec);
    spec
}

fn build_minimal_verification(
    task: &Task,
    attempt: u32,
    snapshot: &SnapshotInfo,
) -> VerificationResult {
    let summary = if snapshot.changed_files.is_empty() {
        format!(
            "Worker 已完成，无文件改动（diff: {}）；M1.1 仅记录 diff 摘要",
            snapshot.diff_stat
        )
    } else {
        format!(
            "Worker 已完成，{} 个文件变更（{}）；M1.1 仅记录 diff 摘要，未执行独立校验",
            snapshot.changed_files.len(),
            snapshot.diff_stat
        )
    };
    VerificationResult {
        task_id: task.id.clone(),
        attempt,
        verifier: "m1.1-diff-only".to_string(),
        verdict: Verdict::Passed,
        passed: true,
        score: None,
        summary,
        checks: vec![CheckResult {
            name: "diff_summary".to_string(),
            passed: true,
            exit_code: None,
            duration_ms: 0,
            output_excerpt: snapshot.diff_stat.clone(),
            truncated: false,
        }],
        issues: Vec::new(),
        feedback: None,
        degraded: true,
        degraded_reason: Some(
            "M1.1 尚未启用独立 Verifier，仅记录 Worker 完成状态与 diff 摘要；完整校验与返工将在 M1.3 实现"
                .to_string(),
        ),
        commit_sha: Some(snapshot.head_sha.clone()),
        diff_sha256: Some(snapshot.diff_sha256.clone()),
        duration_ms: 0,
    }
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
