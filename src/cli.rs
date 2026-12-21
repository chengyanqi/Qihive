//! 命令行参数定义（clap）。

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::cluster::{PlannerFallback, VerifyMode};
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
    /// M1.1：执行单 Worker 集群运行（Planner → worktree 隔离 Worker → 快照提交 → 报告/补丁）
    Run(RunArgs),
}

/// `qihive run` 参数（M1.3 多 Worker 并发调度 + 独立 Verifier 与返工闭环）
#[derive(Debug, Clone, Args)]
pub struct RunArgs {
    /// 模型服务协议（未指定时沿用顶层参数 / 环境变量 / 配置文件）
    #[arg(long, value_enum, value_name = "PROVIDER")]
    pub provider: Option<ProviderKind>,

    /// 模型名称
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,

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
    #[arg(long, default_value_t = 3, value_name = "N")]
    pub agents: u32,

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

    /// 校验模式：auto（先命令后 LLM 审查）、commands（仅命令）、llm（仅独立 LLM 审查）、none（跳过校验）
    #[arg(long, value_enum, default_value_t = VerifyMode::Auto, value_name = "MODE")]
    pub verify: VerifyMode,

    /// 关闭自动探测的仓库校验命令（仅使用计划与 --verify-command 指定的命令）
    #[arg(long)]
    pub no_auto_verify: bool,

    /// 给 Planner 的补充约束
    #[arg(long, value_name = "TEXT")]
    pub plan_hint: Option<String>,

    /// 每任务最大尝试次数（1～4，含首次；失败/超时后在同一 worktree 重试）
    #[arg(long, default_value_t = 3, value_name = "N")]
    pub max_attempts: u32,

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

    /// 额外追加 Run token 预算（当前直接加入本次 Run 总预算；为后续 --resume 预留）
    #[arg(long, value_name = "TOKENS")]
    pub extend_budget: Option<u64>,

    /// 允许 Worker 执行默认白名单之外的 Shell 命令（仍拒绝危险 git 命令、高危程序与 shell 控制符）
    #[arg(long)]
    pub allow_shell: bool,

    /// 单次模型回复最大输出 token
    #[arg(long, value_name = "TOKENS")]
    pub max_output_tokens: Option<u32>,

    /// 保留全部任务 worktree（默认成功后清理，失败/取消任务保留）
    #[arg(long)]
    pub keep_worktrees: bool,

    /// 非交互输出最终报告（M1.2 默认即非交互；保留参数以兼容后续 TUI 默认）
    #[arg(long)]
    pub print: bool,

    /// 以 JSON 输出 RunSummary（stdout 仅输出 JSON）
    #[arg(long)]
    pub json: bool,

    /// 任务描述（未使用 --plan-file 时必填）
    #[arg(value_name = "PROMPT")]
    pub prompt: Vec<String>,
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
