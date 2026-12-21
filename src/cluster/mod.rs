//! M1 集群模块。
//!
//! M1.0 已完成数据模型、DAG/Planner 与调度状态机骨架；
//! M1.1 新增 git worktree 管理、RunStore 持久化、事件总线与单 Worker 顺序执行调度器。
//!
//! 后续里程碑将增加并行调度、依赖基线优化、独立 Verifier、预算账本与 TUI 多面板。

pub mod aggregate;
pub mod dag;
pub mod event;
pub mod model;
pub mod planner;
pub mod scheduler;
pub mod store;
pub mod worker;
pub mod worktree;

pub use aggregate::{build_run_summary, render_report_markdown};
pub use dag::{scopes_overlap, Dag, DagError, ScopeConflict, DEFAULT_MAX_DEPTH};
pub use event::{
    ensure_no_persist_error, shared_bus, standalone_bus, BusPlannerObserver, ClusterEventBus,
    WorkerEventSink, EVENT_BUS_CAPACITY,
};
pub use model::*;
pub use planner::*;
pub use scheduler::{DagSchedule, DagScheduler, ScheduleError};
pub use store::{run_dir, runs_dir, RunStore, SharedRunStore};
pub use worker::{build_worker_prompt, WorkerEngine, WorkerExecution};
pub use worktree::{
    CleanupOutcome, CleanupPolicy, DependencyBase, DiffInfo, GitWorktreeManager, SnapshotInfo,
    WorktreeError, WorktreeLease, WorktreeManager,
};
