//! M1 集群数据模型：任务、计划、状态、事件与校验结果。
//!
//! 本模块只包含可序列化的纯数据结构，不依赖终端、网络或文件系统，
//! 便于 Planner、DAG、调度器、持久化与 TUI 共享。

use std::path::PathBuf;

use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use super::budget::RunBudget;
use super::verifier::VerifyMode;
use crate::event::{AgentEvent, AgentOutcome};
use crate::provider::RouterMode;

/// 运行唯一标识，例如 `run-20261221-120000-a1b2`
pub type RunId = String;
/// 新 Run 写入的 run.json 格式版本（M2.0）
pub const RUN_FORMAT_VERSION: u32 = 2;

/// `events.jsonl` 持久化强度策略（M2.0）
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FsyncPolicy {
    /// 每条事件写入后 fsync
    #[value(name = "always")]
    Always,
    /// 仅关键事件（终态、校验、结束、审计、致命错误等）fsync（默认）
    #[default]
    #[value(name = "critical")]
    Critical,
    /// 仅 flush，不 fsync
    #[value(name = "never")]
    Never,
}

impl FsyncPolicy {
    /// 配置/CLI 名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::Critical => "critical",
            Self::Never => "never",
        }
    }

    /// 从字符串解析（不区分大小写）
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "always" => Some(Self::Always),
            "critical" => Some(Self::Critical),
            "never" => Some(Self::Never),
            _ => None,
        }
    }

    /// 指定事件是否需要 fsync
    pub fn should_sync(self, event: &ClusterEvent) -> bool {
        match self {
            Self::Always => true,
            Self::Never => false,
            Self::Critical => event.is_critical_for_fsync(),
        }
    }
}
/// 任务唯一标识（在单个 Plan 内唯一）
pub type TaskId = String;

/// 任务类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    #[default]
    Implement,
    Test,
    Refactor,
    Docs,
    Review,
    Custom,
}

impl TaskKind {
    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Implement => "实现",
            Self::Test => "测试",
            Self::Refactor => "重构",
            Self::Docs => "文档",
            Self::Review => "审查",
            Self::Custom => "自定义",
        }
    }

    /// 从字符串解析（不区分大小写）
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "implement" => Some(Self::Implement),
            "test" => Some(Self::Test),
            "refactor" => Some(Self::Refactor),
            "docs" => Some(Self::Docs),
            "review" => Some(Self::Review),
            "custom" => Some(Self::Custom),
            _ => None,
        }
    }
}

/// Worker 角色
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerRole {
    Coder,
    Tester,
    Reviewer,
    Custom,
}

impl WorkerRole {
    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Coder => "编码",
            Self::Tester => "测试",
            Self::Reviewer => "审查",
            Self::Custom => "自定义",
        }
    }

    /// 根据任务类型推导默认角色
    pub fn from_task_kind(kind: TaskKind) -> Self {
        match kind {
            TaskKind::Test => Self::Tester,
            TaskKind::Review => Self::Reviewer,
            TaskKind::Implement | TaskKind::Refactor | TaskKind::Docs | TaskKind::Custom => {
                Self::Coder
            }
        }
    }
}

/// Planner 拆解出的单个子任务
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    /// 唯一 ID（小写字母、数字、连字符）
    pub id: TaskId,
    /// 简短标题（≤80 字符）
    pub title: String,
    /// 任务详细说明（≤4000 字符）
    pub description: String,
    /// 验收标准（1～8 条）
    pub acceptance_criteria: Vec<String>,
    /// 任务类型
    #[serde(default)]
    pub kind: TaskKind,
    /// 直接前置任务 ID
    #[serde(default)]
    pub depends_on: Vec<TaskId>,
    /// 相关文件/目录提示
    #[serde(default)]
    pub files_hint: Vec<String>,
    /// 预计写入范围（相对路径前缀）
    #[serde(default)]
    pub write_scope: Vec<String>,
    /// 建议校验命令
    #[serde(default)]
    pub verify_commands: Vec<String>,
    /// 最大尝试次数（含首次），None 表示使用运行默认值
    #[serde(default)]
    pub max_attempts: Option<u32>,
    /// 调度优先级，数值越小越优先
    #[serde(default)]
    pub priority: u8,
}

impl Task {
    /// 创建最小任务（便于测试与代码构造）
    pub fn new(
        id: impl Into<TaskId>,
        title: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            title: title.into(),
            description: description.into(),
            acceptance_criteria: Vec::new(),
            kind: TaskKind::Implement,
            depends_on: Vec::new(),
            files_hint: Vec::new(),
            write_scope: Vec::new(),
            verify_commands: Vec::new(),
            max_attempts: None,
            priority: 0,
        }
    }
}

/// 计划的元信息（由本地 Planner 填充，不属于模型输出 Schema）
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanMetadata {
    /// 规划来源：`llm` / `plan_file` / `fallback_single`
    #[serde(default)]
    pub planner: String,
    /// 是否经过修复重试后成功
    #[serde(default)]
    pub repaired: bool,
    /// 是否降级（例如 Planner 回退为单任务）
    #[serde(default)]
    pub degraded: bool,
    /// 实际进行的规划/解析尝试次数
    #[serde(default)]
    pub raw_attempts: usize,
    /// 校验阶段产生的警告（写范围冲突、被移除的校验命令等）
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// 规划器输出的完整计划
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub goal: String,
    pub tasks: Vec<Task>,
    #[serde(default)]
    pub notes: String,
    #[serde(default)]
    pub metadata: PlanMetadata,
}

impl Plan {
    /// 按 ID 查找任务
    pub fn task(&self, id: &str) -> Option<&Task> {
        self.tasks.iter().find(|task| task.id == id)
    }
}

/// 任务生命周期状态
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// 依赖尚未满足
    #[default]
    Pending,
    /// 依赖已满足，等待调度槽位
    Ready,
    /// 正在准备 worktree / 依赖基线
    Preparing,
    /// Worker 正在执行
    Running,
    /// Verifier 正在校验
    Verifying,
    /// 校验失败，等待或正在下一轮尝试
    Reworking,
    /// 校验通过
    Completed,
    /// 尝试耗尽或不可恢复错误
    Failed,
    /// 上游失败 / 取消 / 预算耗尽导致未执行
    Skipped,
    /// 用户取消
    Cancelled,
}

impl TaskStatus {
    /// 是否为终态
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Skipped | Self::Cancelled
        )
    }

    /// 是否处于活跃阶段（占用或等待 Worker/Verifier 槽位）
    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::Preparing | Self::Running | Self::Verifying | Self::Reworking
        )
    }

    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Pending => "待定",
            Self::Ready => "就绪",
            Self::Preparing => "准备中",
            Self::Running => "运行中",
            Self::Verifying => "校验中",
            Self::Reworking => "返工中",
            Self::Completed => "完成",
            Self::Failed => "失败",
            Self::Skipped => "已跳过",
            Self::Cancelled => "已取消",
        }
    }
}

/// 调度器交给 Worker 的运行时描述（M1.1 起使用）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerSpec {
    pub run_id: RunId,
    pub task_id: TaskId,
    pub role: WorkerRole,
    /// 组装后的完整提示词
    pub prompt: String,
    /// 原始仓库根目录（只读语义）
    pub repo_root: PathBuf,
    /// 任务 worktree 路径
    pub worktree: PathBuf,
    /// 任务分支名：qihive/<run-id>/<task-id>
    pub branch: String,
    /// 本次尝试的基线 commit
    pub base_commit: String,
    /// 第几次尝试（从 1 开始）
    pub attempt: u32,
    /// 独立会话 ID
    pub session_id: Option<String>,
}

/// 校验结论
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// 校验通过
    Passed,
    /// 校验完成但未满足验收标准
    Failed,
    /// 校验基础设施错误（不归咎于代码）
    Error,
}

/// 单项检查结果
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    pub name: String,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub duration_ms: u64,
    pub output_excerpt: String,
    pub truncated: bool,
}

/// 问题严重程度
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueSeverity {
    Info,
    Warning,
    Error,
}

/// Verifier 发现的问题
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Issue {
    pub severity: IssueSeverity,
    pub message: String,
    pub file: Option<String>,
    pub line: Option<u32>,
    pub suggestion: Option<String>,
}

/// 独立的校验结果（M1.3 起由 Verifier 产生）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VerificationResult {
    pub task_id: TaskId,
    pub attempt: u32,
    pub verifier: String,
    pub verdict: Verdict,
    /// 仅当 `verdict == Passed` 时为 true
    pub passed: bool,
    pub score: Option<f32>,
    pub summary: String,
    #[serde(default)]
    pub checks: Vec<CheckResult>,
    #[serde(default)]
    pub issues: Vec<Issue>,
    /// 给 Worker 返工的反馈
    pub feedback: Option<String>,
    /// 校验能力是否降级
    #[serde(default)]
    pub degraded: bool,
    pub degraded_reason: Option<String>,
    /// `--verify none` 显式跳过校验时的标记（正常校验结果不输出该字段）
    #[serde(default, skip_serializing_if = "is_false")]
    pub unverified: bool,
    pub commit_sha: Option<String>,
    pub diff_sha256: Option<String>,
    pub duration_ms: u64,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl VerificationResult {
    /// 是否真正通过校验（结论为 Passed 且 passed=true）
    pub fn ok(&self) -> bool {
        self.verdict == Verdict::Passed && self.passed
    }

    /// 中文校验结论标签（含降级/跳过标注）
    pub fn verdict_label(&self) -> &'static str {
        if self.unverified {
            return "已跳过（未验证）";
        }
        match self.verdict {
            Verdict::Passed if self.degraded => "通过（降级）",
            Verdict::Passed => "通过",
            Verdict::Failed => "未通过",
            Verdict::Error => "校验错误",
        }
    }
}

/// M0 过渡别名：新的校验结果统一使用 [`VerificationResult`]
pub type VerificationReport = VerificationResult;

/// 合并策略（`--merge-strategy`）：默认不自动合并；`integration` 仅合并到 `qihive/integration/<run-id>`
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MergeStrategy {
    /// 默认：不自动合并，仅保留任务分支与补丁
    #[default]
    #[value(name = "none")]
    None,
    /// 把成功任务分支按拓扑顺序合并到 `qihive/integration/<run-id>`
    #[value(name = "integration")]
    Integration,
}

impl MergeStrategy {
    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::None => "none（不自动合并）",
            Self::Integration => "integration（合并到 qihive/integration/<run-id>）",
        }
    }

    /// 配置/CLI 取值名
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Integration => "integration",
        }
    }
}

/// 各角色使用的模型名（M1.5 角色模型分离）
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRoles {
    #[serde(default)]
    pub worker: String,
    #[serde(default)]
    pub planner: String,
    #[serde(default)]
    pub verifier: String,
}

impl ModelRoles {
    /// 所有角色共用同一模型
    pub fn shared(model: impl Into<String>) -> Self {
        let model = model.into();
        Self {
            worker: model.clone(),
            planner: model.clone(),
            verifier: model,
        }
    }
}

/// 按角色统计的 token 用量（输入 + 输出）
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleUsage {
    #[serde(default)]
    pub planner_tokens: u64,
    #[serde(default)]
    pub worker_tokens: u64,
    #[serde(default)]
    pub verifier_tokens: u64,
    /// 上下文摘要压缩用量（M2.1）
    #[serde(default)]
    pub compaction_tokens: u64,
}

impl RoleUsage {
    /// 全部角色与上下文压缩合计
    pub fn total(&self) -> u64 {
        self.planner_tokens
            .saturating_add(self.worker_tokens)
            .saturating_add(self.verifier_tokens)
            .saturating_add(self.compaction_tokens)
    }
}

/// 集成合并中单个任务的结果类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeTaskStatus {
    /// 已产生新的合并提交
    Merged,
    /// 分支已包含在集成分支中，无需合并
    AlreadyUpToDate,
    /// 任务没有新增提交（补丁为空）
    NoChanges,
}

impl MergeTaskStatus {
    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Merged => "已合并",
            Self::AlreadyUpToDate => "已是最新",
            Self::NoChanges => "无改动",
        }
    }
}

/// 已合并任务记录
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergedTask {
    pub task_id: TaskId,
    pub branch: String,
    pub commit_sha: Option<String>,
    pub status: MergeTaskStatus,
}

/// 跳过合并的任务（分支缺失、任务未成功等）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeSkipped {
    pub task_id: TaskId,
    pub branch: Option<String>,
    pub reason: String,
}

/// 合并冲突详情
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeConflict {
    pub task_id: TaskId,
    pub branch: String,
    /// 冲突文件列表
    pub files: Vec<String>,
    /// git 冲突输出摘要
    pub message: String,
}

/// 集成合并报告（写入 summary.json 与 report.md）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeReport {
    pub strategy: MergeStrategy,
    pub integration_branch: String,
    pub base_commit: String,
    #[serde(default)]
    pub merged_tasks: Vec<MergedTask>,
    #[serde(default)]
    pub skipped_tasks: Vec<MergeSkipped>,
    #[serde(default)]
    pub conflicts: Vec<MergeConflict>,
    #[serde(default)]
    pub errors: Vec<String>,
    /// 集成分支相对基线的完整补丁路径（`<run-dir>/integration.diff`）
    pub integration_diff_path: Option<String>,
    #[serde(default)]
    pub diff_stat: String,
}

impl MergeReport {
    /// 是否存在合并冲突
    pub fn has_conflicts(&self) -> bool {
        !self.conflicts.is_empty()
    }

    /// 是否发生任何合并错误（冲突或 git 失败）
    pub fn has_problems(&self) -> bool {
        self.has_conflicts() || !self.errors.is_empty()
    }
}

/// Run 总体状态
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// 正在运行（仅用于 run.json 快照；RunFinished 时为终态）
    Running,
    Completed,
    PartiallyCompleted,
    Failed,
    Cancelled,
    BudgetExhausted,
}

impl RunStatus {
    /// 中文标签
    pub fn label(self) -> &'static str {
        match self {
            Self::Running => "运行中",
            Self::Completed => "全部完成",
            Self::PartiallyCompleted => "部分完成",
            Self::Failed => "失败",
            Self::Cancelled => "已取消",
            Self::BudgetExhausted => "预算耗尽",
        }
    }

    /// 是否为终态
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

/// Run 元信息（写入 run.json）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMeta {
    pub run_id: RunId,
    pub goal: String,
    pub repo_root: String,
    pub base_commit: String,
    pub current_branch: String,
    pub working_tree_dirty: bool,
    pub provider: String,
    pub model: String,
    pub agents: u32,
    pub max_attempts: u32,
    pub created_at: String,
    pub updated_at: String,
}

/// run.json 的完整快照：RunMeta + 当前状态、累计用量与恢复所需配置
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunSnapshot {
    #[serde(flatten)]
    pub meta: RunMeta,
    pub status: RunStatus,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub total_turns: u32,
    /// 本次 Run 的预算配置（恢复时沿用，`--extend-budget` 是唯一显式追加方式）
    #[serde(default)]
    pub budget: RunBudget,
    /// Run 首次启动的 Unix 时间戳（秒），用于跨恢复累计墙钟预算
    #[serde(default)]
    pub started_at_unix: Option<u64>,
    /// 校验模式（恢复时沿用）
    #[serde(default)]
    pub verify_mode: VerifyMode,
    /// 是否关闭自动探测校验命令
    #[serde(default)]
    pub no_auto_verify: bool,
    /// 运行级追加校验命令
    #[serde(default)]
    pub verify_commands: Vec<String>,
    /// 是否允许 Worker 执行白名单外 Shell 命令
    #[serde(default)]
    pub allow_shell: bool,
    /// 是否允许 Planner 提出白名单外校验命令
    #[serde(default)]
    pub allow_planner_commands: bool,
    /// 是否保留全部 worktree
    #[serde(default)]
    pub keep_worktrees: bool,
    /// Planner 角色模型（M1.5；旧 run.json 缺省时回退到 worker 模型）
    #[serde(default)]
    pub planner_model: Option<String>,
    /// Verifier 角色模型（M1.5；旧 run.json 缺省时回退到 worker 模型）
    #[serde(default)]
    pub verifier_model: Option<String>,
    /// 合并策略（M1.5；恢复时沿用）
    #[serde(default)]
    pub merge_strategy: MergeStrategy,
    /// 按角色持久化的 token 用量（用于恢复后继续统计角色用量）
    #[serde(default)]
    pub planner_tokens: u64,
    #[serde(default)]
    pub verifier_tokens: u64,
    /// 上下文压缩摘要消耗的 token（M2.1；旧文件缺省为 0）
    #[serde(default)]
    pub compaction_tokens: u64,
    /// run.json 格式版本（M2.0；旧文件缺省视为 1）
    #[serde(default)]
    pub format_version: Option<u32>,
    /// 路由模式占位（M2.3 启用）
    #[serde(default)]
    pub router_mode: RouterMode,
    /// 摘要模型占位（M2.1/M2.3）
    #[serde(default)]
    pub summarizer_model: Option<String>,
    /// 模型降级链占位（M2.3）
    #[serde(default)]
    pub fallback_models: Vec<String>,
    /// 单次模型调用最大重试次数占位（M2.3）
    #[serde(default)]
    pub max_model_retries: Option<u32>,
    /// Provider 并发上限占位（M2.3）
    #[serde(default)]
    pub provider_max_concurrency: Option<u32>,
    /// Run 费用上限占位（M2.3，微美元）
    #[serde(default)]
    pub max_cost_micros: Option<u64>,
    /// 已消耗费用占位（M2.3，微美元）
    #[serde(default)]
    pub cost_micros: Option<u64>,
    /// 实际使用的沙箱后端占位（M2.4）
    #[serde(default)]
    pub sandbox_backend: Option<String>,
    /// 最近持久化事件序号占位（M2.0 心跳/恢复一致性）
    #[serde(default)]
    pub last_event_seq: Option<u64>,
}

impl RunSnapshot {
    /// 创建初始 Run 快照（Running）
    pub fn new(meta: RunMeta) -> Self {
        Self {
            meta,
            status: RunStatus::Running,
            total_tokens: 0,
            total_turns: 0,
            budget: RunBudget::default(),
            started_at_unix: None,
            verify_mode: VerifyMode::default(),
            no_auto_verify: false,
            verify_commands: Vec::new(),
            allow_shell: false,
            allow_planner_commands: false,
            keep_worktrees: false,
            planner_model: None,
            verifier_model: None,
            merge_strategy: MergeStrategy::None,
            planner_tokens: 0,
            verifier_tokens: 0,
            compaction_tokens: 0,
            format_version: Some(RUN_FORMAT_VERSION),
            router_mode: RouterMode::Fixed,
            summarizer_model: None,
            fallback_models: Vec::new(),
            max_model_retries: None,
            provider_max_concurrency: None,
            max_cost_micros: None,
            cost_micros: None,
            sandbox_backend: None,
            last_event_seq: None,
        }
    }
}

/// 任务一次尝试的提交记录（写入 task.json）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptCommit {
    pub attempt: u32,
    pub commit_sha: Option<String>,
    pub head_sha: String,
    pub diff_stat: String,
    pub diff_sha256: String,
}

/// 单个任务的状态快照（tasks/<task-id>/task.json）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskSnapshot {
    pub task_id: TaskId,
    pub title: String,
    pub status: TaskStatus,
    pub attempt: u32,
    pub max_attempts: u32,
    pub branch: Option<String>,
    pub worktree: Option<String>,
    pub base_commit: Option<String>,
    pub run_base_commit: Option<String>,
    #[serde(default)]
    pub worktree_removed: bool,
    #[serde(default)]
    pub commits: Vec<AttemptCommit>,
    pub session_id: Option<String>,
    #[serde(default)]
    pub tokens_used: u64,
    #[serde(default)]
    pub turns_used: u32,
    pub last_verification: Option<VerificationResult>,
    pub error: Option<TaskFailure>,
    pub updated_at: String,
    /// 上下文压缩检查点 ID 列表占位（M2.1）
    #[serde(default)]
    pub context_checkpoints: Vec<String>,
    /// 落盘输出数量占位（M2.1）
    #[serde(default)]
    pub output_count: u32,
    /// 模型降级记录占位（M2.3）
    #[serde(default)]
    pub model_fallbacks: Vec<String>,
    /// 写范围租约占位（M2.0 并发冲突增强）
    #[serde(default)]
    pub scope_leases: Vec<String>,
}

/// 任务失败信息
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskFailure {
    pub code: String,
    pub message: String,
}

/// 单个任务的结果摘要
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskSummary {
    pub task_id: TaskId,
    pub title: String,
    pub status: TaskStatus,
    pub attempts: u32,
    pub tokens_used: u64,
    pub turns_used: u32,
    pub branch: Option<String>,
    pub commit_sha: Option<String>,
    pub verification: Option<VerificationResult>,
    pub error: Option<TaskFailure>,
}

/// 一次 Run 的最终汇总
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunSummary {
    pub run_id: RunId,
    pub goal: String,
    pub status: RunStatus,
    #[serde(default)]
    pub tasks: Vec<TaskSummary>,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub total_turns: u32,
    #[serde(default)]
    pub duration_ms: u64,
    /// 各角色使用的模型（M1.5）
    #[serde(default)]
    pub models: ModelRoles,
    /// 按角色统计的 token 用量（M1.5）
    #[serde(default)]
    pub role_usage: RoleUsage,
    /// 集成合并报告（仅 `--merge-strategy integration` 时存在）
    #[serde(default)]
    pub merge: Option<MergeReport>,
    pub integration_branch: Option<String>,
    pub report_path: Option<String>,
    pub patches_dir: Option<String>,
    /// 费用占位（M2.3，微美元）
    #[serde(default)]
    pub cost_micros: Option<u64>,
    /// 指标文件路径占位（M2.5）
    #[serde(default)]
    pub metrics_path: Option<String>,
    /// 实际使用的沙箱后端占位（M2.4）
    #[serde(default)]
    pub sandbox_backend: Option<String>,
}

/// 集群运行期间产生的统一事件（M1.1 起写入 events.jsonl 并广播给 TUI）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum ClusterEvent {
    RunStarted {
        run_id: RunId,
        goal: String,
        repo_root: String,
        base_commit: String,
        agents: u32,
        budget_total_tokens: u64,
    },
    PlanStarted {
        planner: String,
    },
    PlanCreated {
        plan: Plan,
    },
    PlanRepairAttempt {
        attempt: usize,
        errors: Vec<String>,
    },
    PlanFallback {
        reason: String,
        plan: Plan,
    },
    TaskStatusChanged {
        task_id: TaskId,
        from: TaskStatus,
        to: TaskStatus,
        attempt: u32,
        reason: Option<String>,
    },
    TaskReady {
        task_id: TaskId,
    },
    WorktreeCreated {
        task_id: TaskId,
        path: String,
        branch: String,
        base_commit: String,
    },
    WorktreeRemoved {
        task_id: TaskId,
        path: String,
        branch_kept: bool,
        reason: String,
    },
    WorkerStarted {
        task_id: TaskId,
        worker_id: String,
        attempt: u32,
        session_id: String,
        branch: String,
    },
    /// 承载 M0 的流式文本、工具调用、用量、错误与 TurnFinished
    Agent {
        task_id: TaskId,
        worker_id: String,
        attempt: u32,
        event: AgentEvent,
    },
    WorkerFinished {
        task_id: TaskId,
        worker_id: String,
        attempt: u32,
        outcome: AgentOutcome,
        commit_sha: Option<String>,
    },
    VerificationStarted {
        task_id: TaskId,
        attempt: u32,
        verifier: String,
    },
    VerificationFinished {
        task_id: TaskId,
        attempt: u32,
        result: VerificationResult,
    },
    ReworkScheduled {
        task_id: TaskId,
        next_attempt: u32,
        feedback: String,
    },
    BudgetUpdated {
        spent_total_tokens: u64,
        limit_total_tokens: u64,
        spent_task_tokens: u64,
        limit_task_tokens: u64,
        ratio: f32,
    },
    BudgetWarning {
        scope: String,
        used: u64,
        limit: u64,
        ratio: f32,
    },
    BudgetExhausted {
        scope: String,
        used: u64,
        limit: u64,
    },
    RunCancelling {
        reason: String,
    },
    RunResumed {
        from_seq: u64,
    },
    RunFinished {
        summary: RunSummary,
    },
    /// 集群 Worker `run_shell` 命令审计（放行与拒绝都会记录）
    ShellAudit {
        command: String,
        allowed: bool,
        reason: Option<String>,
    },
    /// 上下文压缩开始（M2.1）
    ContextCompactionStarted {
        task_id: TaskId,
        trigger_ratio: f32,
        before_tokens: u64,
        available_window: u64,
    },
    /// 上下文压缩完成（M2.1）
    ContextCompactionFinished {
        task_id: TaskId,
        checkpoint_id: String,
        strategy: crate::context::CompactionStrategy,
        before_tokens: u64,
        after_tokens: u64,
        summarized_messages: usize,
        degraded: bool,
        reason: Option<String>,
        tokens_used: u64,
        duration_ms: u64,
    },
    /// 工具大输出已落盘（M2.1）
    ToolOutputSpilled {
        task_id: TaskId,
        output_id: String,
        tool: String,
        bytes: u64,
        preview_chars: usize,
    },
    Error {
        scope: String,
        code: String,
        message: String,
        fatal: bool,
    },
}

impl ClusterEvent {
    /// 是否为需要 fsync 的关键事件（`durability.events_fsync = "critical"` 时使用）
    pub fn is_critical_for_fsync(&self) -> bool {
        match self {
            Self::RunFinished { .. }
            | Self::VerificationFinished { .. }
            | Self::BudgetExhausted { .. }
            | Self::ShellAudit { .. }
            | Self::RunCancelling { .. }
            | Self::PlanCreated { .. }
            | Self::PlanFallback { .. } => true,
            Self::TaskStatusChanged { to, .. } => to.is_terminal(),
            Self::Error { fatal, .. } => *fatal,
            _ => false,
        }
    }
}

/// 带单调序号与时间戳的事件包装（用于 `events.jsonl`）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequencedClusterEvent {
    pub seq: u64,
    pub ts: String,
    pub event: ClusterEvent,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::FinishReason;

    #[test]
    fn test_plan_serde_roundtrip() {
        let plan = Plan {
            goal: "实现登录".into(),
            tasks: vec![Task {
                id: "t1".into(),
                title: "接口".into(),
                description: "定义登录接口".into(),
                acceptance_criteria: vec!["接口可编译".into()],
                kind: TaskKind::Implement,
                depends_on: vec![],
                files_hint: vec!["src/auth.rs".into()],
                write_scope: vec!["src/auth.rs".into()],
                verify_commands: vec!["cargo test".into()],
                max_attempts: Some(2),
                priority: 1,
            }],
            notes: "测试计划".into(),
            metadata: PlanMetadata {
                planner: "llm".into(),
                repaired: false,
                degraded: false,
                raw_attempts: 1,
                warnings: vec![],
            },
        };
        let json = serde_json::to_string(&plan).unwrap();
        let decoded: Plan = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, plan);
        assert_eq!(decoded.task("t1").unwrap().title, "接口");
    }

    #[test]
    fn test_cluster_event_serde_roundtrip_with_agent_event() {
        let event = ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::TurnFinished(AgentOutcome {
                reason: FinishReason::Completed,
                turns: 2,
                assistant_text: "完成".into(),
                input_tokens: 10,
                output_tokens: 5,
                error: None,
            }),
        };
        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"type\":\"agent\""));
        let decoded: ClusterEvent = serde_json::from_str(&json).unwrap();
        match decoded {
            ClusterEvent::Agent {
                task_id,
                event: AgentEvent::TurnFinished(outcome),
                ..
            } => {
                assert_eq!(task_id, "t1");
                assert_eq!(outcome.reason, FinishReason::Completed);
                assert_eq!(outcome.turns, 2);
            }
            _ => panic!("反序列化结果应为 Agent 事件"),
        }
    }

    #[test]
    fn test_verification_result_ok_requires_verdict_and_flag() {
        let base = VerificationResult {
            task_id: "t1".into(),
            attempt: 1,
            verifier: "command".into(),
            verdict: Verdict::Passed,
            passed: true,
            score: None,
            summary: "通过".into(),
            checks: vec![],
            issues: vec![],
            feedback: None,
            degraded: false,
            degraded_reason: None,
            unverified: false,
            commit_sha: None,
            diff_sha256: None,
            duration_ms: 12,
        };
        assert!(base.ok());
        let mut failed = base.clone();
        failed.passed = false;
        assert!(!failed.ok());
        let mut infra = base;
        infra.verdict = Verdict::Error;
        assert!(!infra.ok());
    }
}
