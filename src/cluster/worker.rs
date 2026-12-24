//! Worker 执行器：复用 M0 `SingleAgent` 在独立 worktree 内运行一个子任务（M1.2 支持并发与重试）。
//!
//! Worker 通过 `WorkerEventSink` 把 M0 的 `AgentEvent` 实时桥接到 `ClusterEventBus`，
//! 同时复用 M0 `Session` 持久化会话历史；`WorkerStarted` 事件在 Agent 开始前发出，
//! `WorkerFinished` 由调度器在快照提交后发出（以便携带 commit_sha）。

use std::path::PathBuf;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::budget::BudgetLedger;
use super::event::{ClusterEventBus, WorkerEventSink};
use super::model::{ClusterEvent, Task, WorkerSpec};
use crate::agent::{Agent, AgentConfig, PermissionMode, SingleAgent};
use crate::context::{
    CheckpointStore, ContextConfig, ContextEngine, ContextMode, ModelProfile, OutputSpillStore,
    TokenEstimator,
};
use crate::error::{AppError, AppResult};
use crate::event::AgentOutcome;
use crate::provider::Provider;
use crate::security::AuditLogger;
use crate::session::Session;
use crate::tools::ToolRegistry;

/// Worker 上下文引擎配置（M2.1）
#[derive(Clone)]
pub struct WorkerContextOptions {
    pub config: ContextConfig,
    pub profile: ModelProfile,
    pub summarizer_provider: Arc<dyn Provider>,
    pub summarizer_model: String,
    pub run_dir: PathBuf,
}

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
    budget: Option<Arc<BudgetLedger>>,
    audit: Option<Arc<AuditLogger>>,
    context: Option<Arc<WorkerContextOptions>>,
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
            budget: None,
            audit: None,
            context: None,
        }
    }

    /// 注入审计日志写入器（M2.0）
    pub fn with_audit(mut self, audit: Arc<AuditLogger>) -> Self {
        self.audit = Some(audit);
        self
    }

    /// 绑定共享预算账本；Worker 的每次模型用量将实时计入账本并触发阈值/取消
    pub fn with_budget(mut self, budget: Arc<BudgetLedger>) -> Self {
        self.budget = Some(budget);
        self
    }

    /// 注入上下文引擎配置（M2.1）
    pub fn with_context(mut self, options: WorkerContextOptions) -> Self {
        self.context = Some(Arc::new(options));
        self
    }

    /// 在给定 worktree（`spec.worktree`）内运行一次 Worker 回合，直到模型结束或取消。
    ///
    /// 说明：集群 Worker 使用 `PermissionMode::Auto`（文件工具受 worktree 路径边界约束；
    /// `run_shell` 由 `GuardedShellTool` 命令白名单与黑名单约束）。
    pub async fn run(
        &self,
        task: &Task,
        spec: &WorkerSpec,
        worker_id: &str,
        bus: &Arc<ClusterEventBus>,
        task_cancel: CancellationToken,
        run_cancel: &CancellationToken,
    ) -> AppResult<WorkerExecution> {
        let session = match &spec.session_id {
            Some(session_id) => Session::open(&self.home_dir, session_id).map_err(|err| {
                AppError::msg(format!("恢复 Worker 会话失败（{session_id}）：{err}"))
            })?,
            None => Session::create(
                &self.home_dir,
                self.provider.kind(),
                &self.model,
                &spec.worktree,
            )
            .map_err(|err| {
                AppError::msg(format!(
                    "创建 Worker 会话失败（模型 {}）：{err}",
                    self.model
                ))
            })?,
        };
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
        let agent = SingleAgent::new(
            self.provider.clone(),
            self.tools.clone(),
            config,
            PermissionMode::Auto,
        )
        .with_session(session);
        let mut agent = if let Some(audit) = &self.audit {
            agent.with_audit(audit.clone())
        } else {
            agent
        };
        if let Some(options) = &self.context {
            if options.config.mode == ContextMode::Managed {
                let dir_name = sanitize_path_component(&spec.task_id);
                let outputs_dir = options.run_dir.join("outputs").join(&dir_name);
                let spill = Arc::new(
                    OutputSpillStore::new(outputs_dir, options.config.spill_config())
                        .with_max_files(options.config.max_spill_files_per_task),
                );
                let checkpoints_dir = options.run_dir.join("context").join(&dir_name);
                let estimator = Arc::new(TokenEstimator::new(options.config.estimate_safety_ratio));
                let mut engine = ContextEngine::new(
                    options.config.clone(),
                    options.profile.clone(),
                    self.model.clone(),
                    estimator,
                    Some(spec.task_id.clone()),
                )
                .with_spill(spill)
                .with_checkpoint_store(CheckpointStore::new(checkpoints_dir))
                .with_summarizer(
                    options.summarizer_provider.clone(),
                    options.summarizer_model.clone(),
                );
                if options.config.max_compactions_per_request == 0 {
                    engine = engine.without_compaction();
                }
                engine.set_attempt(spec.attempt);
                agent = agent.with_context_engine(Arc::new(engine));
            }
        }
        let mut sink = WorkerEventSink::new(
            bus.clone(),
            spec.task_id.clone(),
            worker_id.to_string(),
            spec.attempt,
        );
        if let Some(budget) = &self.budget {
            sink = sink.with_budget(budget.clone(), task_cancel.clone(), run_cancel.clone());
        }
        let prompt = if spec.prompt.trim().is_empty() {
            build_worker_prompt(task, spec)
        } else {
            spec.prompt.clone()
        };
        let outcome = agent.run_turn(&prompt, task_cancel, &sink).await;
        Ok(WorkerExecution {
            worker_id: worker_id.to_string(),
            session_id,
            outcome,
        })
    }
}

/// 根据应用配置构造 Worker 上下文引擎选项（摘要模型缺省复用 Worker 模型）
pub fn worker_context_options(
    config: &crate::config::AppConfig,
    summarizer_provider: Arc<dyn Provider>,
    run_dir: PathBuf,
) -> WorkerContextOptions {
    let summarizer_model = if config.context.summarizer_model.trim().is_empty() {
        config.model.clone()
    } else {
        config.context.summarizer_model.trim().to_string()
    };
    WorkerContextOptions {
        config: config.context.clone(),
        profile: config.model_profile(&config.model),
        summarizer_provider,
        summarizer_model,
        run_dir,
    }
}

/// 将任务 ID 等标识转为安全的路径组件
pub fn sanitize_path_component(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "task".to_string()
    } else {
        cleaned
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
