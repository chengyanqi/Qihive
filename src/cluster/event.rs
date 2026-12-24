//! 集群事件总线：广播 + JSONL 持久化适配，以及 Planner/Worker 事件桥接。
//!
//! - `ClusterEventBus::emit`：先写入 RunStore 的 events.jsonl 分配 seq，再通过 broadcast 广播；
//! - `emit_best_effort`：用于同步 `EventSink` 适配器，持久化失败记录到 `persist_error`，
//!   由调度器在关键节点检查并作为致命错误处理；
//! - `WorkerEventSink`：把 M0 `AgentEvent` 包装为 `ClusterEvent::Agent`；
//! - `BusPlannerObserver`：保存 Planner 原始输出并发布 `PlanRepairAttempt` / `PlanFallback` 事件。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use super::budget::{BudgetAccounting, BudgetLedger, BudgetScope};
use super::model::{ClusterEvent, Plan, SequencedClusterEvent, TaskId};
use super::planner::{PlanError, PlannerObserver};
use super::store::{RunStore, SharedRunStore};
use crate::error::{AppError, AppResult};
use crate::event::{AgentEvent, EventSink};
use crate::security::AuditLogger;
use crate::util::{format_utc, now_unix};

/// 广播通道容量（慢消费者会收到 Lagged，由上层从 RunStore 重放补偿）
pub const EVENT_BUS_CAPACITY: usize = 2048;

/// 集群事件总线
pub struct ClusterEventBus {
    sender: broadcast::Sender<Arc<SequencedClusterEvent>>,
    store: Option<SharedRunStore>,
    standalone_seq: AtomicU64,
    persist_error: Mutex<Option<String>>,
    audit: Option<Arc<AuditLogger>>,
}

impl ClusterEventBus {
    /// 创建事件总线；传入 `Some(store)` 时事件同时持久化到 `events.jsonl`
    pub fn new(store: Option<SharedRunStore>) -> Self {
        let (sender, _) = broadcast::channel(EVENT_BUS_CAPACITY);
        Self {
            sender,
            store,
            standalone_seq: AtomicU64::new(1),
            persist_error: Mutex::new(None),
            audit: None,
        }
    }

    /// 绑定审计日志写入器：ShellAudit 等事件会同步写入 audit.jsonl（失败不影响事件流）
    pub fn with_audit(mut self, audit: Arc<AuditLogger>) -> Self {
        self.audit = Some(audit);
        self
    }

    /// 订阅广播事件
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<SequencedClusterEvent>> {
        self.sender.subscribe()
    }

    /// 分配序号、持久化并广播一个事件；持久化失败返回中文错误
    pub fn emit(&self, event: ClusterEvent) -> AppResult<Arc<SequencedClusterEvent>> {
        let sequenced = match &self.store {
            Some(store) => {
                let mut guard = lock_store(store);
                guard.append_event(&event)?
            }
            None => SequencedClusterEvent {
                seq: self.standalone_seq.fetch_add(1, Ordering::Relaxed),
                ts: format_utc(now_unix()),
                event,
            },
        };
        if let (
            Some(audit),
            ClusterEvent::ShellAudit {
                command,
                allowed,
                reason,
            },
        ) = (&self.audit, &sequenced.event)
        {
            let _ =
                audit.record_shell(None, None, command, *allowed, reason.as_deref(), None, None);
        }
        let shared = Arc::new(sequenced);
        let _ = self.sender.send(shared.clone());
        Ok(shared)
    }

    /// 尽力投递事件（用于 `EventSink` 同步接口）；失败时记录 `persist_error`
    pub fn emit_best_effort(&self, event: ClusterEvent) -> Option<Arc<SequencedClusterEvent>> {
        match self.emit(event) {
            Ok(sequenced) => Some(sequenced),
            Err(err) => {
                self.record_persist_error(err.to_string());
                None
            }
        }
    }

    /// 取出并清除最近一次持久化错误（调度器在关键节点调用）
    pub fn take_persist_error(&self) -> Option<String> {
        self.lock_persist_error().take()
    }

    /// 查看当前持久化错误（不清除）
    pub fn persist_error(&self) -> Option<String> {
        self.lock_persist_error().clone()
    }

    /// 获取共享 RunStore（若已绑定）
    pub fn store(&self) -> Option<SharedRunStore> {
        self.store.clone()
    }

    fn record_persist_error(&self, message: String) {
        let mut slot = self.lock_persist_error();
        if slot.is_none() {
            *slot = Some(message);
        }
    }

    fn lock_persist_error(&self) -> MutexGuard<'_, Option<String>> {
        self.persist_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn lock_store(store: &SharedRunStore) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 把预算记账结果转换为待发布事件（BudgetUpdated → BudgetWarning → BudgetExhausted）
pub fn accounting_events(accounting: &BudgetAccounting) -> Vec<ClusterEvent> {
    let mut events = Vec::new();
    events.push(ClusterEvent::BudgetUpdated {
        spent_total_tokens: accounting.run_used,
        limit_total_tokens: accounting.run_limit,
        spent_task_tokens: accounting.task_used,
        limit_task_tokens: accounting.task_limit,
        ratio: accounting.ratio,
    });
    for warning in &accounting.warnings {
        events.push(ClusterEvent::BudgetWarning {
            scope: warning.scope.clone(),
            used: warning.used,
            limit: warning.limit,
            ratio: warning.ratio,
        });
    }
    if let Some(exhausted) = &accounting.exhausted_run {
        events.push(ClusterEvent::BudgetExhausted {
            scope: exhausted.scope.clone(),
            used: exhausted.used,
            limit: exhausted.limit,
        });
    }
    if let Some(exhausted) = &accounting.exhausted_task {
        events.push(ClusterEvent::BudgetExhausted {
            scope: exhausted.scope.clone(),
            used: exhausted.used,
            limit: exhausted.limit,
        });
    }
    events
}

/// 发布预算记账事件（用于需要传播持久化错误的调用点）
pub fn emit_accounting_events(
    bus: &ClusterEventBus,
    accounting: &BudgetAccounting,
) -> AppResult<()> {
    for event in accounting_events(accounting) {
        bus.emit(event)?;
    }
    Ok(())
}

struct WorkerBudgetHook {
    ledger: Arc<BudgetLedger>,
    task_cancel: CancellationToken,
    run_cancel: CancellationToken,
}

/// 把某个 Worker 的 M0 `AgentEvent` 包装为 `ClusterEvent::Agent` 并通过事件总线投递；
/// 可选绑定预算账本：每次 `AgentEvent::Usage` 实时记账并触发告警/取消。
#[derive(Clone)]
pub struct WorkerEventSink {
    bus: Arc<ClusterEventBus>,
    task_id: TaskId,
    worker_id: String,
    attempt: u32,
    budget: Option<Arc<WorkerBudgetHook>>,
}

impl WorkerEventSink {
    /// 创建 Worker 事件适配器（不绑定预算账本）
    pub fn new(
        bus: Arc<ClusterEventBus>,
        task_id: impl Into<TaskId>,
        worker_id: impl Into<String>,
        attempt: u32,
    ) -> Self {
        Self {
            bus,
            task_id: task_id.into(),
            worker_id: worker_id.into(),
            attempt,
            budget: None,
        }
    }

    /// 绑定预算账本：实时记录 Worker 用量，达到阈值/耗尽时取消任务或 Run
    pub fn with_budget(
        mut self,
        ledger: Arc<BudgetLedger>,
        task_cancel: CancellationToken,
        run_cancel: CancellationToken,
    ) -> Self {
        self.budget = Some(Arc::new(WorkerBudgetHook {
            ledger,
            task_cancel,
            run_cancel,
        }));
        self
    }
}

impl EventSink for WorkerEventSink {
    fn emit(&self, event: AgentEvent) {
        if let Some(hook) = &self.budget {
            let usage = match &event {
                AgentEvent::Usage {
                    input_tokens,
                    output_tokens,
                    ..
                } => Some((
                    BudgetScope::Worker(self.task_id.clone()),
                    *input_tokens,
                    *output_tokens,
                )),
                AgentEvent::ContextCompactionFinished {
                    input_tokens,
                    output_tokens,
                    tokens_used,
                    ..
                } => {
                    let input = if *input_tokens == 0 && *output_tokens == 0 {
                        *tokens_used
                    } else {
                        *input_tokens
                    };
                    Some((
                        BudgetScope::Compaction {
                            task_id: Some(self.task_id.clone()),
                        },
                        input,
                        *output_tokens,
                    ))
                }
                _ => None,
            };
            if let Some((scope, input_tokens, output_tokens)) = usage {
                let accounting = hook
                    .ledger
                    .record_usage(&scope, input_tokens, output_tokens);
                for budget_event in accounting_events(&accounting) {
                    let _ = self.bus.emit_best_effort(budget_event);
                }
                if accounting.run_exhausted {
                    hook.run_cancel.cancel();
                } else if accounting.task_exhausted {
                    hook.task_cancel.cancel();
                }
            }
        }
        let task_id = self.task_id.clone();
        match event {
            AgentEvent::ContextCompactionStarted {
                trigger_ratio,
                before_tokens,
                available_window,
                ..
            } => {
                let _ = self
                    .bus
                    .emit_best_effort(ClusterEvent::ContextCompactionStarted {
                        task_id,
                        trigger_ratio,
                        before_tokens,
                        available_window,
                    });
            }
            AgentEvent::ContextCompactionFinished {
                checkpoint_id,
                strategy,
                before_tokens,
                after_tokens,
                summarized_messages,
                degraded,
                reason,
                tokens_used,
                duration_ms,
                ..
            } => {
                let _ = self
                    .bus
                    .emit_best_effort(ClusterEvent::ContextCompactionFinished {
                        task_id,
                        checkpoint_id,
                        strategy,
                        before_tokens,
                        after_tokens,
                        summarized_messages,
                        degraded,
                        reason,
                        tokens_used,
                        duration_ms,
                    });
            }
            AgentEvent::ToolOutputSpilled {
                output_id,
                tool,
                bytes,
                preview_chars,
                ..
            } => {
                let _ = self.bus.emit_best_effort(ClusterEvent::ToolOutputSpilled {
                    task_id,
                    output_id,
                    tool,
                    bytes,
                    preview_chars,
                });
            }
            other => {
                let _ = self.bus.emit_best_effort(ClusterEvent::Agent {
                    task_id,
                    worker_id: self.worker_id.clone(),
                    attempt: self.attempt,
                    event: other,
                });
            }
        }
    }
}

/// Planner 观察者：持久化每次原始输出、发布修复/回退事件，并可选记录 Planner token 用量
pub struct BusPlannerObserver {
    store: SharedRunStore,
    bus: Arc<ClusterEventBus>,
    budget: Option<Arc<BudgetLedger>>,
}

impl BusPlannerObserver {
    /// 创建观察者
    pub fn new(store: SharedRunStore, bus: Arc<ClusterEventBus>) -> Self {
        Self {
            store,
            bus,
            budget: None,
        }
    }

    /// 绑定预算账本：Planner 用量计入 Run 总预算，并发布预算事件
    pub fn with_budget(mut self, ledger: Arc<BudgetLedger>) -> Self {
        self.budget = Some(ledger);
        self
    }
}

impl PlannerObserver for BusPlannerObserver {
    fn on_raw_attempt(&self, attempt: usize, raw_output: &str) {
        let result = {
            let guard = lock_store(&self.store);
            guard.save_planner_attempt(attempt, raw_output)
        };
        if let Err(err) = result {
            let _ = self.bus.emit_best_effort(ClusterEvent::Error {
                scope: "store".to_string(),
                code: "persist_failed".to_string(),
                message: err.to_string(),
                fatal: true,
            });
        }
    }

    fn on_repair_attempt(&self, failed_attempt: usize, errors: &[PlanError]) {
        let error_texts: Vec<String> = errors.iter().map(ToString::to_string).collect();
        let _ = self.bus.emit_best_effort(ClusterEvent::PlanRepairAttempt {
            attempt: failed_attempt,
            errors: error_texts,
        });
    }

    fn on_fallback(&self, reason: &str, plan: &Plan) {
        let _ = self.bus.emit_best_effort(ClusterEvent::PlanFallback {
            reason: reason.to_string(),
            plan: plan.clone(),
        });
    }

    fn on_usage(&self, _attempt: usize, input_tokens: u64, output_tokens: u64) {
        let Some(ledger) = &self.budget else {
            return;
        };
        let accounting = ledger.record_usage(&BudgetScope::Planner, input_tokens, output_tokens);
        for event in accounting_events(&accounting) {
            let _ = self.bus.emit_best_effort(event);
        }
    }
}

/// 将事件总线绑定到 RunStore（M1.1+ 的便捷构造函数）
pub fn shared_bus(store: SharedRunStore) -> Arc<ClusterEventBus> {
    Arc::new(ClusterEventBus::new(Some(store)))
}

/// 绑定 RunStore 与审计日志的事件总线（M2.0）
pub fn shared_bus_with_audit(
    store: SharedRunStore,
    audit: Arc<AuditLogger>,
) -> Arc<ClusterEventBus> {
    Arc::new(ClusterEventBus::new(Some(store)).with_audit(audit))
}

/// 构造空总线（测试用）
pub fn standalone_bus() -> Arc<ClusterEventBus> {
    Arc::new(ClusterEventBus::new(None))
}

/// 把持久化错误转换为应用错误（供调度器调用）
pub fn ensure_no_persist_error(bus: &ClusterEventBus) -> AppResult<()> {
    match bus.take_persist_error() {
        Some(message) => Err(AppError::msg(format!("事件持久化失败：{message}"))),
        None => Ok(()),
    }
}
