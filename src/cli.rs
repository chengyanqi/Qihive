//! 命令行参数定义（clap）。

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::cluster::{FsyncPolicy, MergeStrategy, PlannerFallback, VerifyMode};
use crate::provider::ProviderKind;

/// Qihive：低开销、高性能的编码 Agent 集群工具（M0 单 Agent 内核）
#[derive(Debug, Clone, Parser)]
#[command(
    name = "qihive",
    bin_name = "qihive",
    version,
    about = "Qihive —— 低开销、高性能的编码 Agent 集群工具（M0 单 Agent 内核）",
    long_about = "Qihive 是一个用 Rust 编写的编码 Agent 工具。\n\
默认启动 TUI；使用 --print 进入非交互单轮模式，便于脚本化与自动化测试。\n\
配置优先级：命令行参数 > 环境变量 > ~/.qihive/config.toml。"
)]
pub struct Cli {
    /// 模型服务协议：openai（OpenAI 兼容接口）或 anthropic
    #[arg(long, value_enum, value_name = "PROVIDER")]
    pub provider: Option<ProviderKind>,

    /// 模型名称（未指定时使用各协议默认模型）
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,

    /// Planner 角色模型（未指定时回退到 --model）
    #[arg(long, value_name = "MODEL")]
    pub planner_model: Option<String>,

    /// Verifier 角色模型（未指定时回退到 --model）
    #[arg(long, value_name = "MODEL")]
    pub verifier_model: Option<String>,

    /// 服务根地址（默认已包含 /v1，例如 https://api.openai.com/v1）
    #[arg(long, value_name = "URL")]
    pub base_url: Option<String>,

    /// API Key（也可通过 QIHIVE_API_KEY 或对应厂商环境变量提供）
    #[arg(long, value_name = "KEY")]
    pub api_key: Option<String>,

    /// 工作目录（所有文件工具均限制在该目录内）
    #[arg(long, value_name = "DIR")]
    pub cwd: Option<PathBuf>,

    /// 恢复指定会话 ID 继续对话
    #[arg(long, value_name = "SESSION_ID")]
    pub resume: Option<String>,

    /// 非交互单轮模式：执行完一个提示词后退出（提示词可用位置参数或标准输入提供）
    #[arg(long)]
    pub print: bool,

    /// 自动批准 write_file / edit_file / run_shell，不弹确认（请谨慎使用）
    #[arg(long)]
    pub yolo: bool,

    /// Agent 单轮对话内允许的最大模型调用轮数
    #[arg(long, value_name = "N")]
    pub max_turns: Option<u32>,

    /// 单轮对话累计 token 预算（输入 + 输出）
    #[arg(long, value_name = "TOKENS")]
    pub max_tokens: Option<u64>,

    /// 单次模型回复最大输出 token（Anthropic 必填，OpenAI 兼容接口不下发）
    #[arg(long, value_name = "TOKENS")]
    pub max_output_tokens: Option<u32>,

    /// 流式读取空闲超时（秒，0 关闭；默认 90）
    #[arg(long, value_name = "SECS")]
    pub stream_idle_timeout_secs: Option<u64>,

    /// events.jsonl 持久化强度：always / critical / never（默认 critical）
    #[arg(long, value_enum, value_name = "POLICY")]
    pub events_fsync: Option<FsyncPolicy>,

    /// 取消宽限时间（毫秒，默认 5000）
    #[arg(long, value_name = "MS")]
    pub cancel_grace_ms: Option<u64>,

    /// 心跳写入间隔（秒，0 关闭；默认 5）
    #[arg(long, value_name = "SECS")]
    pub heartbeat_interval_secs: Option<u64>,

    /// 上下文模式：managed（默认，启用预算/摘要压缩/输出落盘）或 legacy（与 M1 行为一致）
    #[arg(long, value_enum, value_name = "MODE")]
    pub context_mode: Option<crate::context::ContextMode>,

    /// 覆盖模型上下文窗口（token）
    #[arg(long, value_name = "TOKENS")]
    pub context_window: Option<u64>,

    /// 上下文压缩触发比例（0～1，默认 0.80）
    #[arg(long, value_name = "RATIO")]
    pub compact_trigger_ratio: Option<f64>,

    /// 压缩时保留最近对话轮数（默认 6）
    #[arg(long, value_name = "N")]
    pub keep_recent_turns: Option<usize>,

    /// 工具输出落盘阈值（字节，0 禁用落盘；默认 8192）
    #[arg(long, value_name = "BYTES")]
    pub tool_output_spill_bytes: Option<usize>,

    /// 上下文摘要模型（默认复用 Worker 模型）
    #[arg(long, value_name = "MODEL")]
    pub summarizer_model: Option<String>,

    /// 禁用历史自动摘要压缩（仍保留输出落盘与投影裁剪）
    #[arg(long)]
    pub no_context_compaction: bool,

    /// 列出已保存的会话后退出
    #[arg(long)]
    pub list_sessions: bool,

    /// 提示词（仅用于 --print 模式；省略时从标准输入读取）
    #[arg(value_name = "PROMPT")]
    pub prompt: Vec<String>,

    /// 子命令（省略时默认启动单 Agent TUI 或使用 --print）
    #[command(subcommand)]
    pub command: Option<Commands>,
}

/// 顶层子命令
#[derive(Debug, Clone, Subcommand)]
pub enum Commands {
    /// 仅执行任务规划：调用 Planner 生成并校验任务 DAG 计划（不创建 worktree、不执行 Worker）
    Plan(PlanArgs),
    /// 执行集群运行（Planner → worktree 隔离 Worker → Verifier/返工 → 报告/补丁）
    Run(RunArgs),
    /// 恢复未完成/取消/预算耗尽的 Run（对账 worktree 与任务状态后继续执行）
    Resume(ResumeArgs),
    /// 列出历史 Run 状态
    Runs(RunsArgs),
    /// 只读观察已有 Run（TUI 回放事件；非 TTY 输出摘要）
    Attach(AttachArgs),
    /// 清理 Run 残留 worktree（默认保留分支与补丁）
    Clean(CleanArgs),
    /// 查看某次 Run / 某任务的改动（diff），支持统计与导出补丁
    Diff(DiffArgs),
}

/// `qihive run` 参数（M1.3 多 Worker 并发调度 + 独立 Verifier 与返工闭环）
#[derive(Debug, Clone, Args)]
pub struct RunArgs {
    /// 模型服务协议（未指定时沿用顶层参数 / 环境变量 / 配置文件）
    #[arg(long, value_enum, value_name = "PROVIDER")]
    pub provider: Option<ProviderKind>,

    /// 模型名称（Worker 角色模型；未指定时沿用配置链）
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,

    /// Planner 角色模型（未指定时回退到 --model）
    #[arg(long, value_name = "MODEL")]
    pub planner_model: Option<String>,

    /// Verifier 角色模型（未指定时回退到 --model）
    #[arg(long, value_name = "MODEL")]
    pub verifier_model: Option<String>,

    /// 服务根地址
    #[arg(long, value_name = "URL")]
    pub base_url: Option<String>,

    /// API Key
    #[arg(long, value_name = "KEY")]
    pub api_key: Option<String>,

    /// 工作目录（须为有提交的 git 仓库，默认当前目录）
    #[arg(long, value_name = "DIR")]
    pub cwd: Option<PathBuf>,

    /// Worker 并发上限（1～16，默认 3）
    #[arg(long, value_name = "N")]
    pub agents: Option<u32>,

    /// 计划最多包含的任务数（1～32）
    #[arg(long, default_value_t = 12, value_name = "N")]
    pub max_tasks: usize,

    /// 直接使用本地计划 JSON（跳过 LLM 规划，严格校验且不回退）
    #[arg(long, value_name = "PATH")]
    pub plan_file: Option<PathBuf>,

    /// Planner 两次尝试仍未通过校验时的策略
    #[arg(long, value_enum, default_value_t = PlannerFallback::SingleTask, value_name = "MODE")]
    pub planner_fallback: PlannerFallback,

    /// 允许 Planner 提出默认白名单之外的校验命令（仍拒绝高风险命令与 shell 控制符）
    #[arg(long)]
    pub allow_planner_commands: bool,

    /// 额外允许的校验命令（可重复指定；同时作为任务级校验命令参与 Verifier 执行与 Worker Shell 白名单）
    #[arg(long = "verify-command", value_name = "CMD")]
    pub verify_commands: Vec<String>,

    /// 校验模式：auto（默认，先命令后 LLM 审查）、commands（仅命令）、llm（仅独立 LLM 审查）、none（跳过校验）
    #[arg(long, value_enum, value_name = "MODE")]
    pub verify: Option<VerifyMode>,

    /// 关闭自动探测的仓库校验命令（仅使用计划与 --verify-command 指定的命令）
    #[arg(long)]
    pub no_auto_verify: bool,

    /// 给 Planner 的补充约束
    #[arg(long, value_name = "TEXT")]
    pub plan_hint: Option<String>,

    /// 每任务最大尝试次数（1～4，含首次；默认 3；失败/超时后在同一 worktree 重试）
    #[arg(long, value_name = "N")]
    pub max_attempts: Option<u32>,

    /// 每次 Worker 回合最大模型调用轮数（未指定时沿用配置链默认值）
    #[arg(long, value_name = "N")]
    pub max_turns: Option<u32>,

    /// Run 总 token 预算（输入 + 输出，含 Planner/Worker，默认 1000000）
    #[arg(long, value_name = "TOKENS")]
    pub max_tokens_total: Option<u64>,

    /// 单任务 token 预算（含该任务所有尝试，默认 200000）
    #[arg(long, value_name = "TOKENS")]
    pub max_tokens_per_task: Option<u64>,

    /// Run 墙钟上限（秒，默认 1800）
    #[arg(long, value_name = "SECS")]
    pub max_wall_secs: Option<u64>,

    /// 单任务单次尝试墙钟上限（秒，默认 600）
    #[arg(long, value_name = "SECS")]
    pub max_task_secs: Option<u64>,

    /// 额外追加 Run token 预算（显式追加到保存的 Run 总预算）
    #[arg(long, value_name = "TOKENS")]
    pub extend_budget: Option<u64>,

    /// 允许 Worker 执行默认白名单之外的 Shell 命令（仍拒绝危险 git 命令、高危程序与 shell 控制符）
    #[arg(long)]
    pub allow_shell: bool,

    /// 单次模型回复最大输出 token
    #[arg(long, value_name = "TOKENS")]
    pub max_output_tokens: Option<u32>,

    /// 流式读取空闲超时（秒，0 关闭；默认沿用配置或 90）
    #[arg(long, value_name = "SECS")]
    pub stream_idle_timeout_secs: Option<u64>,

    /// events.jsonl 持久化强度：always / critical / never
    #[arg(long, value_enum, value_name = "POLICY")]
    pub events_fsync: Option<FsyncPolicy>,

    /// 取消宽限时间（毫秒）
    #[arg(long, value_name = "MS")]
    pub cancel_grace_ms: Option<u64>,

    /// 心跳写入间隔（秒，0 关闭）
    #[arg(long, value_name = "SECS")]
    pub heartbeat_interval_secs: Option<u64>,

    /// 上下文模式：managed（默认，启用预算/摘要压缩/输出落盘）或 legacy（与 M1 行为一致）
    #[arg(long, value_enum, value_name = "MODE")]
    pub context_mode: Option<crate::context::ContextMode>,

    /// 覆盖模型上下文窗口（token）
    #[arg(long, value_name = "TOKENS")]
    pub context_window: Option<u64>,

    /// 上下文压缩触发比例（0～1，默认 0.80）
    #[arg(long, value_name = "RATIO")]
    pub compact_trigger_ratio: Option<f64>,

    /// 压缩时保留最近对话轮数（默认 6）
    #[arg(long, value_name = "N")]
    pub keep_recent_turns: Option<usize>,

    /// 工具输出落盘阈值（字节，0 禁用落盘；默认 8192）
    #[arg(long, value_name = "BYTES")]
    pub tool_output_spill_bytes: Option<usize>,

    /// 上下文摘要模型（默认复用 Worker 模型）
    #[arg(long, value_name = "MODEL")]
    pub summarizer_model: Option<String>,

    /// 禁用历史自动摘要压缩（仍保留输出落盘与投影裁剪）
    #[arg(long)]
    pub no_context_compaction: bool,

    /// 保留全部任务 worktree（默认成功后清理，失败/取消任务保留）
    #[arg(long)]
    pub keep_worktrees: bool,

    /// 非交互输出最终报告（M1.2 默认即非交互；保留参数以兼容后续 TUI 默认）
    #[arg(long)]
    pub print: bool,

    /// 以 JSON 输出 RunSummary（stdout 仅输出 JSON）
    #[arg(long)]
    pub json: bool,

    /// 恢复指定 Run ID（等价于 `qihive resume <RUN_ID>`）
    #[arg(long, value_name = "RUN_ID")]
    pub resume: Option<String>,

    /// 跳过启动前确认/计划确认（脚本使用）
    #[arg(long)]
    pub yes: bool,

    /// 运行前展示规划结果并要求交互确认（y/n）；拒绝则不创建 worktree、不执行任务
    #[arg(long)]
    pub plan_review: bool,

    /// 合并策略：none（默认，不自动合并）或 integration（合并到 qihive/integration/<run-id>）
    #[arg(long, value_enum, value_name = "STRATEGY")]
    pub merge_strategy: Option<MergeStrategy>,

    /// 任务描述（未使用 --plan-file 时必填）
    #[arg(value_name = "PROMPT")]
    pub prompt: Vec<String>,
}

/// `qihive resume` 参数：未显式指定的选项沿用 Run 持久化配置
#[derive(Debug, Clone, Args)]
pub struct ResumeArgs {
    /// 要恢复的 Run ID
    #[arg(value_name = "RUN_ID")]
    pub run_id: String,

    /// 模型服务协议覆盖（默认沿用当前配置链）
    #[arg(long, value_enum, value_name = "PROVIDER")]
    pub provider: Option<ProviderKind>,

    /// 模型名称覆盖
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,

    /// Planner 角色模型覆盖
    #[arg(long, value_name = "MODEL")]
    pub planner_model: Option<String>,

    /// Verifier 角色模型覆盖
    #[arg(long, value_name = "MODEL")]
    pub verifier_model: Option<String>,

    /// 服务根地址覆盖
    #[arg(long, value_name = "URL")]
    pub base_url: Option<String>,

    /// API Key 覆盖
    #[arg(long, value_name = "KEY")]
    pub api_key: Option<String>,

    /// 覆盖 Worker 并发上限（1～16）
    #[arg(long, value_name = "N")]
    pub agents: Option<u32>,

    /// 覆盖每任务最大尝试次数（1～4）
    #[arg(long, value_name = "N")]
    pub max_attempts: Option<u32>,

    /// 覆盖校验模式
    #[arg(long, value_enum, value_name = "MODE")]
    pub verify: Option<VerifyMode>,

    /// 追加校验命令（可重复）
    #[arg(long = "verify-command", value_name = "CMD")]
    pub verify_commands: Vec<String>,

    /// 关闭自动探测校验命令
    #[arg(long)]
    pub no_auto_verify: bool,

    /// 允许 Worker 执行白名单之外的 Shell 命令
    #[arg(long)]
    pub allow_shell: bool,

    /// 允许 Planner 提出白名单之外的校验命令
    #[arg(long)]
    pub allow_planner_commands: bool,

    /// 显式追加 Run 总 token 预算（恢复不会清零已消耗预算）
    #[arg(long, value_name = "TOKENS")]
    pub extend_budget: Option<u64>,

    /// 流式读取空闲超时（秒，0 关闭；默认沿用配置或 90）
    #[arg(long, value_name = "SECS")]
    pub stream_idle_timeout_secs: Option<u64>,

    /// events.jsonl 持久化强度：always / critical / never
    #[arg(long, value_enum, value_name = "POLICY")]
    pub events_fsync: Option<FsyncPolicy>,

    /// 取消宽限时间（毫秒）
    #[arg(long, value_name = "MS")]
    pub cancel_grace_ms: Option<u64>,

    /// 心跳写入间隔（秒，0 关闭）
    #[arg(long, value_name = "SECS")]
    pub heartbeat_interval_secs: Option<u64>,

    /// 上下文模式：managed（默认，启用预算/摘要压缩/输出落盘）或 legacy（与 M1 行为一致）
    #[arg(long, value_enum, value_name = "MODE")]
    pub context_mode: Option<crate::context::ContextMode>,

    /// 覆盖模型上下文窗口（token）
    #[arg(long, value_name = "TOKENS")]
    pub context_window: Option<u64>,

    /// 上下文压缩触发比例（0～1，默认 0.80）
    #[arg(long, value_name = "RATIO")]
    pub compact_trigger_ratio: Option<f64>,

    /// 压缩时保留最近对话轮数（默认 6）
    #[arg(long, value_name = "N")]
    pub keep_recent_turns: Option<usize>,

    /// 工具输出落盘阈值（字节，0 禁用落盘；默认 8192）
    #[arg(long, value_name = "BYTES")]
    pub tool_output_spill_bytes: Option<usize>,

    /// 上下文摘要模型（默认复用 Worker 模型）
    #[arg(long, value_name = "MODEL")]
    pub summarizer_model: Option<String>,

    /// 禁用历史自动摘要压缩（仍保留输出落盘与投影裁剪）
    #[arg(long)]
    pub no_context_compaction: bool,

    /// 成功后也保留全部 worktree
    #[arg(long)]
    pub keep_worktrees: bool,

    /// 覆盖合并策略（未指定时沿用 Run 持久化配置）
    #[arg(long, value_enum, value_name = "STRATEGY")]
    pub merge_strategy: Option<MergeStrategy>,

    /// 非交互输出运行摘要
    #[arg(long)]
    pub print: bool,

    /// 以 JSON 输出 RunSummary
    #[arg(long)]
    pub json: bool,
}

impl ResumeArgs {
    /// 由 `qihive run --resume <RUN_ID> ...` 转换得到恢复参数
    pub fn from_run_args(run_id: &str, args: &RunArgs) -> Self {
        Self {
            run_id: run_id.to_string(),
            provider: args.provider,
            model: args.model.clone(),
            planner_model: args.planner_model.clone(),
            verifier_model: args.verifier_model.clone(),
            base_url: args.base_url.clone(),
            api_key: args.api_key.clone(),
            agents: args.agents,
            max_attempts: args.max_attempts,
            verify: args.verify,
            verify_commands: args.verify_commands.clone(),
            no_auto_verify: args.no_auto_verify,
            allow_shell: args.allow_shell,
            allow_planner_commands: args.allow_planner_commands,
            extend_budget: args.extend_budget,
            stream_idle_timeout_secs: args.stream_idle_timeout_secs,
            events_fsync: args.events_fsync,
            cancel_grace_ms: args.cancel_grace_ms,
            heartbeat_interval_secs: args.heartbeat_interval_secs,
            context_mode: args.context_mode,
            context_window: args.context_window,
            compact_trigger_ratio: args.compact_trigger_ratio,
            keep_recent_turns: args.keep_recent_turns,
            tool_output_spill_bytes: args.tool_output_spill_bytes,
            summarizer_model: args.summarizer_model.clone(),
            no_context_compaction: args.no_context_compaction,
            keep_worktrees: args.keep_worktrees,
            merge_strategy: args.merge_strategy,
            print: args.print,
            json: args.json,
        }
    }
}

/// `qihive runs` 参数
#[derive(Debug, Clone, Args)]
pub struct RunsArgs {
    /// 以 JSON 输出 Run 列表
    #[arg(long)]
    pub json: bool,
}

/// `qihive attach` 参数
#[derive(Debug, Clone, Args)]
pub struct AttachArgs {
    /// 要观察的 Run ID
    #[arg(value_name = "RUN_ID")]
    pub run_id: String,

    /// 非交互输出 Run 摘要
    #[arg(long)]
    pub json: bool,
}

/// `qihive clean` 参数
#[derive(Debug, Clone, Args)]
pub struct CleanArgs {
    /// 要清理的 Run ID（与 --all 二选一）
    #[arg(value_name = "RUN_ID")]
    pub run_id: Option<String>,

    /// 清理全部 Run 的残留 worktree
    #[arg(long)]
    pub all: bool,
}

/// `qihive diff` 参数：查看 Run / 任务改动并导出补丁
#[derive(Debug, Clone, Args)]
pub struct DiffArgs {
    /// 要查看的 Run ID
    #[arg(value_name = "RUN_ID")]
    pub run_id: String,

    /// 仅查看指定任务（默认展示整个 Run：优先集成分支 diff，否则合并全部任务补丁）
    #[arg(long, value_name = "TASK_ID")]
    pub task: Option<String>,

    /// 仅输出变更统计（按文件新增/删除行数）
    #[arg(long)]
    pub stat: bool,

    /// 导出补丁到指定文件（别名 --export）
    #[arg(long, visible_alias = "export", value_name = "PATH")]
    pub output: Option<PathBuf>,
}

/// `qihive plan` 参数
#[derive(Debug, Clone, Args)]
pub struct PlanArgs {
    /// 模型服务协议（未指定时沿用顶层参数 / 环境变量 / 配置文件）
    #[arg(long, value_enum, value_name = "PROVIDER")]
    pub provider: Option<ProviderKind>,

    /// 模型名称（未指定时沿用顶层参数 / 环境变量 / 配置文件）
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,

    /// Planner 角色模型（未指定时回退到 --model）
    #[arg(long, value_name = "MODEL")]
    pub planner_model: Option<String>,

    /// 服务根地址
    #[arg(long, value_name = "URL")]
    pub base_url: Option<String>,

    /// API Key
    #[arg(long, value_name = "KEY")]
    pub api_key: Option<String>,

    /// 工作目录（须为有提交的 git 仓库，默认当前目录）
    #[arg(long, value_name = "DIR")]
    pub cwd: Option<PathBuf>,

    /// 并行 Worker 上限（写入规划上下文；M1.0 不启动 Worker）
    #[arg(long, default_value_t = 3, value_name = "N")]
    pub agents: u32,

    /// 计划最多包含的任务数（1～32）
    #[arg(long, default_value_t = 12, value_name = "N")]
    pub max_tasks: usize,

    /// 直接校验本地计划 JSON 文件（跳过模型规划，严格校验且不回退）
    #[arg(long, value_name = "PATH")]
    pub plan_file: Option<PathBuf>,

    /// Planner 两次尝试仍未通过校验时的策略
    #[arg(long, value_enum, default_value_t = PlannerFallback::SingleTask, value_name = "MODE")]
    pub planner_fallback: PlannerFallback,

    /// 允许 Planner 提出默认白名单之外的校验命令（仍拒绝高风险命令与 shell 控制符）
    #[arg(long)]
    pub allow_planner_commands: bool,

    /// 额外允许的校验命令（可重复指定）
    #[arg(long = "verify-command", value_name = "CMD")]
    pub verify_commands: Vec<String>,

    /// 给 Planner 的补充约束
    #[arg(long, value_name = "TEXT")]
    pub plan_hint: Option<String>,

    /// 以 JSON 输出校验后的完整计划（包含 metadata.warnings）
    #[arg(long)]
    pub json: bool,

    /// 要规划的任务描述（未使用 --plan-file 时必填）
    #[arg(value_name = "PROMPT")]
    pub prompt: Vec<String>,
}
