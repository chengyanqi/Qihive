//! M1.1 单 Worker 执行器：复用 M0 `SingleAgent` 在独立 worktree 内运行一个子任务。
//!
//! Worker 通过 `WorkerEventSink` 把 M0 的 `AgentEvent` 实时桥接到 `ClusterEventBus`，
//! 同时复用 M0 `Session` 持久化会话历史；`WorkerStarted` 事件在 Agent 开始前发出，
//! `WorkerFinished` 由调度器在快照提交后发出（以便携带 commit_sha）。

use std::path::PathBuf;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::event::{ClusterEventBus, WorkerEventSink};
use super::model::{ClusterEvent, Task, WorkerSpec};
use crate::agent::{Agent, AgentConfig, PermissionMode, SingleAgent};
use crate::error::{AppError, AppResult};
use crate::event::AgentOutcome;
use crate::provider::Provider;
use crate::session::Session;
use crate::tools::ToolRegistry;

/// Worker 运行引擎配置
#[derive(Clone)]
pub struct WorkerEngine {
    provider: Arc<dyn Provider>,
    tools: Arc<ToolRegistry>,
    home_dir: PathBuf,
    provider_label: String,
    model: String,
    system_prompt: String,
    max_turns: u32,
    max_token_budget: u64,
    max_output_tokens: u32,
}

impl WorkerEngine {
    /// 创建 Worker 引擎
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        provider: Arc<dyn Provider>,
        tools: Arc<ToolRegistry>,
        home_dir: PathBuf,
        provider_label: impl Into<String>,
        model: impl Into<String>,
        system_prompt: impl Into<String>,
        max_turns: u32,
        max_token_budget: u64,
        max_output_tokens: u32,
    ) -> Self {
        Self {
            provider,
            tools,
            home_dir,
            provider_label: provider_label.into(),
            model: model.into(),
            system_prompt: system_prompt.into(),
            max_turns,
            max_token_budget,
            max_output_tokens,
        }
    }

    /// 在给定 worktree（`spec.worktree`）内运行一次 Worker 回合，直到模型结束或取消。
    ///
    /// 说明：M1.1 集群 Worker 使用 `PermissionMode::Auto`（文件工具受 worktree 路径边界约束），
    /// Shell 命令白名单策略将在后续里程碑补齐。
    pub async fn run(
        &self,
        task: &Task,
        spec: &WorkerSpec,
        worker_id: &str,
        bus: &Arc<ClusterEventBus>,
        cancel: CancellationToken,
    ) -> AppResult<WorkerExecution> {
        let session = Session::create(
            &self.home_dir,
            self.provider.kind(),
            &self.model,
            &spec.worktree,
        )
        .map_err(|err| AppError::msg(format!("创建 Worker 会话失败：{err}")))?;
        let session_id = session.id().to_string();
        bus.emit(ClusterEvent::WorkerStarted {
            task_id: spec.task_id.clone(),
            worker_id: worker_id.to_string(),
            attempt: spec.attempt,
            session_id: session_id.clone(),
            branch: spec.branch.clone(),
        })?;

        let config = AgentConfig {
            system_prompt: self.system_prompt.clone(),
            max_turns: self.max_turns,
            max_token_budget: self.max_token_budget,
            max_output_tokens: self.max_output_tokens,
            root: spec.worktree.clone(),
            provider_label: self.provider_label.clone(),
            model: self.model.clone(),
        };
        let mut agent = SingleAgent::new(
            self.provider.clone(),
            self.tools.clone(),
            config,
            PermissionMode::Auto,
        )
        .with_session(session);
        let sink = WorkerEventSink::new(
            bus.clone(),
            spec.task_id.clone(),
            worker_id.to_string(),
            spec.attempt,
        );
        let prompt = build_worker_prompt(task, spec);
        let outcome = agent.run_turn(&prompt, cancel, &sink).await;
        Ok(WorkerExecution {
            worker_id: worker_id.to_string(),
            session_id,
            outcome,
        })
    }
}

/// 一次 Worker 运行的返回信息
#[derive(Debug, Clone)]
pub struct WorkerExecution {
    pub worker_id: String,
    pub session_id: String,
    pub outcome: AgentOutcome,
}

/// 组装交给 Worker 的任务提示词
pub fn build_worker_prompt(task: &Task, spec: &WorkerSpec) -> String {
    let mut lines = vec![
        format!(
            "你是 Qihive 集群中的 Worker（角色：{}）。请独立完成下面这个编码子任务。",
            spec.role.label()
        ),
        format!("任务 ID：{}", task.id),
        format!("标题：{}", task.title),
        format!("工作分支：{}", spec.branch),
        format!("工作目录（独立 git worktree）：{}", spec.worktree.display()),
        String::new(),
        "任务描述：".to_string(),
        task.description.trim().to_string(),
        String::new(),
        "验收标准：".to_string(),
    ];
    for criterion in &task.acceptance_criteria {
        lines.push(format!("- {criterion}"));
    }
    if !task.depends_on.is_empty() {
        lines.push(String::new());
        lines.push(format!(
            "前置依赖任务：{}（其已验证变更已包含在当前 worktree 基线中）",
            task.depends_on.join("、")
        ));
    }
    if !task.files_hint.is_empty() {
        lines.push(String::new());
        lines.push(format!("相关文件提示：{}", task.files_hint.join("、")));
    }
    if !task.write_scope.is_empty() {
        lines.push(format!(
            "建议写入范围（请尽量遵守）：{}",
            task.write_scope.join("、")
        ));
    }
    if !task.verify_commands.is_empty() {
        lines.push(String::new());
        lines.push(format!("建议验证命令：{}", task.verify_commands.join("；")));
    }
    lines.push(String::new());
    lines.push("工作约束：".to_string());
    lines.push("- 只修改当前 worktree 目录内的文件；不要访问或修改该目录之外的路径。".to_string());
    lines.push(
        "- 不要执行 git push/reset/checkout/merge/commit 等 Git 操作，快照提交由运行器自动完成。"
            .to_string(),
    );
    lines.push("- 优先使用 read_file/list_dir/grep 理解代码，再做最小且完整的修改。".to_string());
    lines.push("- 完成后用简体中文简要汇报修改的文件与验证结果。".to_string());
    lines.join("\n")
}
