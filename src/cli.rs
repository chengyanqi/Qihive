//! 命令行参数定义（clap）。

use std::path::PathBuf;

use clap::Parser;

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
}
