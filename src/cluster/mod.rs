//! M1 集群调度扩展点（M0 仅预留接口与数据结构，不包含具体调度实现）。
//!
//! 预留位置：
//! - `Scheduler`：任务 DAG 拆分、并发控制、Worker 生命周期管理；
//! - `Verifier`：对 Worker 产出做独立校验并决定是否返工；
//! - `WorkerSpec`：描述一个隔离工作区中的子任务；
//! - `EventSink` + `AgentEvent`（见 `crate::event`）：作为集群事件总线的统一事件模型；
//! - `Agent`（见 `crate::agent`）与 `ToolRegistry`：Worker 可复用同一套循环与工具抽象。

use std::path::PathBuf;

use async_trait::async_trait;

use crate::error::AppResult;
use crate::event::{AgentOutcome, EventSink};

/// 一个待调度的子任务描述（M1 使用）
#[derive(Debug, Clone)]
pub struct WorkerSpec {
    /// 子任务唯一 ID
    pub id: String,
    /// 交给该 Worker 的提示词
    pub prompt: String,
    /// 隔离工作区（M1 的 git worktree 路径）
    pub worktree: Option<PathBuf>,
    /// 角色标识，例如 coder / reviewer / tester
    pub role: String,
}

/// 验证报告（M1 使用）
#[derive(Debug, Clone)]
pub struct VerificationReport {
    pub passed: bool,
    pub summary: String,
    /// 需要返工时给 Worker 的补充指示
    pub feedback: Option<String>,
}

/// 集群调度器抽象（M1 实现）
#[async_trait]
pub trait Scheduler: Send + Sync {
    /// 调度一批子任务，并把所有 Worker 事件汇聚到 `sink`
    async fn dispatch(
        &self,
        tasks: Vec<WorkerSpec>,
        sink: &dyn EventSink,
    ) -> AppResult<Vec<AgentOutcome>>;
}

/// 独立校验器抽象（M1 实现）
#[async_trait]
pub trait Verifier: Send + Sync {
    /// 校验某个 Worker 的产出
    async fn verify(
        &self,
        task: &WorkerSpec,
        outcome: &AgentOutcome,
    ) -> AppResult<VerificationReport>;
}
