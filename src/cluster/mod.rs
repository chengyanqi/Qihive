//! M1 集群模块。
//!
//! M1.0 已完成：
//! - `model`：任务、计划、状态、WorkerSpec、ClusterEvent、VerificationResult 等数据模型；
//! - `dag`：任务依赖图校验、拓扑分层、就绪计算、下游传播与写入范围冲突检测；
//! - `planner`：Planner 结构化拆解协议（`submit_plan`）、本地校验、修复重试与回退；
//! - `scheduler`：DAG 调度纯状态机骨架（M1.1 将接入异步 Worker/Worktree/事件总线）。
//!
//! 后续里程碑将在此目录下增加 worktree、verifier、budget、event、store 与 aggregate 子模块。

pub mod dag;
pub mod model;
pub mod planner;
pub mod scheduler;

pub use dag::{scopes_overlap, Dag, DagError, ScopeConflict, DEFAULT_MAX_DEPTH};
pub use model::*;
pub use planner::*;
pub use scheduler::{DagSchedule, ScheduleError};
