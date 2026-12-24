//! M1 集群模块。
//!
//! M1.0：数据模型、DAG/Planner 与调度状态机骨架；
//! M1.1：git worktree 管理、RunStore 持久化、事件总线与单 Worker 顺序执行；
//! M1.2：多 Worker 并发调度、预算账本（70%/90%/100%）、失败重试矩阵与 Worker Shell 命令安全策略；
//! M1.3：独立 Verifier（Command / LLM / Composite）、静态检查、返工闭环与校验结果落盘。

pub mod aggregate;
pub mod budget;
pub mod dag;
pub mod event;
pub mod integration;
pub mod model;
pub mod planner;
pub mod scheduler;
pub mod shell_policy;
pub mod store;
pub mod verifier;
pub mod worker;
pub mod worktree;

pub use aggregate::{build_run_summary, render_report_markdown};
pub use budget::{
    BudgetAccounting, BudgetExhaustedInfo, BudgetLedger, BudgetScope, BudgetWarningInfo, RunBudget,
    DEFAULT_MAX_AGENTS, DEFAULT_MAX_ATTEMPTS, DEFAULT_MAX_TASK_SECS, DEFAULT_MAX_TOKENS_PER_TASK,
    DEFAULT_MAX_TOTAL_TOKENS, DEFAULT_MAX_WALL_SECS, DEFAULT_PLANNER_OUTPUT_TOKENS,
    DEFAULT_VERIFIER_MAX_TOKENS, PAUSE_DISPATCH_RATIO, WARN_HARD_RATIO, WARN_SOFT_RATIO,
};
pub use dag::{scopes_overlap, Dag, DagError, ScopeConflict, DEFAULT_MAX_DEPTH};
pub use event::{
    accounting_events, emit_accounting_events, ensure_no_persist_error, shared_bus,
    shared_bus_with_audit, standalone_bus, BusPlannerObserver, ClusterEventBus, WorkerEventSink,
    EVENT_BUS_CAPACITY,
};
pub use integration::{integrate_run, integration_branch_name};
pub use model::*;
pub use planner::*;
pub use scheduler::{DagSchedule, DagScheduler, ScheduleError, TaskCancelRegistry};
pub use shell_policy::{
    build_worker_shell_policy, build_worker_tool_registry, GuardedShellTool, WorkerShellPolicy,
};
pub use store::{run_dir, runs_dir, HeartbeatInfo, RunStore, SharedRunStore};
pub use verifier::{
    resolve_verify_commands, submit_verification_schema, CommandOutcome, CommandVerifier,
    CompositeVerifier, LlmVerifier, VerificationContext, Verifier, VerifyMode, VerifySettings,
    DEFAULT_LLM_VERIFIER_MAX_TURNS, DEFAULT_VERIFY_COMMAND_TIMEOUT_SECS, DEFAULT_VERIFY_DIFF_CHARS,
    DEFAULT_VERIFY_OUTPUT_CHARS, MAX_VERIFICATION_SUBMIT_ATTEMPTS, SUBMIT_VERIFICATION_TOOL_NAME,
};
pub use worker::{build_worker_prompt, WorkerEngine, WorkerExecution};
pub use worktree::{
    CleanupOutcome, CleanupPolicy, DependencyBase, DiffInfo, GitWorktreeManager, SnapshotInfo,
    WorktreeError, WorktreeLease, WorktreeManager,
};
