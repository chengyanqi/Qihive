//! 配置加载与合并：命令行参数 > 环境变量 > `~/.qihive/config.toml`。
//!
//! 为了让优先级逻辑可单元测试，解析函数接受注入的环境变量读取闭包，
//! 不直接依赖全局进程环境。

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::cli::Cli;
use crate::cluster::FsyncPolicy;
use crate::context::{ModelProfile, ModelProfileConfig, ModelProfileRegistry};
use crate::error::{AppError, AppResult};
use crate::observability::{ObservabilityConfig, ObservabilitySection};
use crate::provider::{ProviderKind, ProviderRuntimeOptions};
use crate::security::{AuditConfig, AuditSection};
use crate::util::{parse_bool, validate_session_id};

/// 默认系统提示词
pub const DEFAULT_SYSTEM_PROMPT: &str =
    "你是 Qihive，一个聚焦编码任务的 AI 助手。你只能通过提供的工具访问当前工作目录。\
请先理解需求并阅读相关代码，再做最小且完整的改动；工具返回错误时先分析原因再调整；\
不要编造未执行的操作或测试结果。任务完成后，用简体中文简洁汇报结果、变更文件与验证情况。";

/// 默认最大模型调用轮数
pub const DEFAULT_MAX_TURNS: u32 = 24;
/// 默认单轮 token 预算（输入 + 输出）
pub const DEFAULT_MAX_TOKENS: u64 = 200_000;
/// 默认单次回复最大输出 token
pub const DEFAULT_MAX_OUTPUT_TOKENS: u32 = 4096;

/// `config.toml` 的文件结构，所有字段均可省略
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    pub provider: Option<ProviderKind>,
    pub model: Option<String>,
    /// Planner 角色模型（M1.5，未指定时回退到 model）
    pub planner_model: Option<String>,
    /// Verifier 角色模型（M1.5，未指定时回退到 model）
    pub verifier_model: Option<String>,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub yolo: Option<bool>,
    pub max_turns: Option<u32>,
    pub max_tokens: Option<u64>,
    pub max_output_tokens: Option<u32>,
    pub system_prompt: Option<String>,
    /// 模型档案（M2.0）：`[models.<name>]`
    pub models: HashMap<String, ModelProfileConfig>,
    /// Provider 传输运行配置（M2.0）：`[provider_runtime]`
    /// 说明：顶层 `provider` 已是协议字符串，无法同时作为 TOML 表名，因此运行配置段命名为 `provider_runtime`
    pub provider_runtime: Option<ProviderRuntimeSection>,
    /// 持久化与取消可靠性配置（M2.0）：`[durability]`
    pub durability: Option<DurabilitySection>,
    /// 审计配置（M2.0）：`[audit]`
    pub audit: Option<AuditSection>,
    /// 可观测性配置（M2.0）：`[observability]`
    pub observability: Option<ObservabilitySection>,
    /// 上下文引擎配置（M2.1）：`[context]`
    pub context: Option<ContextSection>,
}

/// `[context]` 配置段（M2.1）
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ContextSection {
    pub mode: Option<String>,
    pub compact_trigger_ratio: Option<f64>,
    pub compact_target_ratio: Option<f64>,
    pub keep_recent_turns: Option<usize>,
    pub estimate_safety_ratio: Option<f64>,
    pub max_compactions_per_request: Option<usize>,
    pub tool_output_spill_bytes: Option<usize>,
    pub tool_output_preview_chars: Option<usize>,
    pub max_inline_tool_result_chars: Option<usize>,
    pub max_spill_files_per_task: Option<usize>,
    pub summarizer_model: Option<String>,
    pub summarizer_max_output_tokens: Option<u32>,
    pub summarizer_timeout_secs: Option<u64>,
    pub summarizer_max_retries: Option<u32>,
    pub context_window: Option<u64>,
    pub max_output_tokens: Option<u32>,
}

impl ContextSection {
    /// 合并文件配置、环境变量与 CLI，并校验上下文配置
    pub fn resolve(
        &self,
        cli: &Cli,
        env: EnvReader<'_>,
    ) -> AppResult<crate::context::ContextConfig> {
        let mut config = crate::context::ContextConfig::default();
        if let Some(mode) = self.mode.as_deref() {
            config.mode = crate::context::ContextMode::parse(mode).ok_or_else(|| {
                AppError::msg(format!(
                    "context.mode 不合法：{mode}（可选 managed 或 legacy）"
                ))
            })?;
        }
        if let Some(value) = self.compact_trigger_ratio {
            config.compact_trigger_ratio = value;
        }
        if let Some(value) = self.compact_target_ratio {
            config.compact_target_ratio = value;
        }
        if let Some(value) = self.keep_recent_turns {
            config.keep_recent_turns = value;
        }
        if let Some(value) = self.estimate_safety_ratio {
            config.estimate_safety_ratio = value;
        }
        if let Some(value) = self.max_compactions_per_request {
            config.max_compactions_per_request = value;
        }
        if let Some(value) = self.tool_output_spill_bytes {
            config.tool_output_spill_bytes = value;
        }
        if let Some(value) = self.tool_output_preview_chars {
            config.tool_output_preview_chars = value;
        }
        if let Some(value) = self.max_inline_tool_result_chars {
            config.max_inline_tool_result_chars = value;
        }
        if let Some(value) = self.max_spill_files_per_task {
            config.max_spill_files_per_task = value;
        }
        if let Some(value) = self.summarizer_model.as_deref() {
            config.summarizer_model = value.trim().to_string();
        }
        if let Some(value) = self.summarizer_max_output_tokens {
            config.summarizer_max_output_tokens = value;
        }
        if let Some(value) = self.summarizer_timeout_secs {
            config.summarizer_timeout_secs = value;
        }
        if let Some(value) = self.summarizer_max_retries {
            config.summarizer_max_retries = value;
        }
        if let Some(value) = self.context_window {
            config.context_window_override = Some(value);
        }
        if let Some(value) = self.max_output_tokens {
            config.max_output_tokens_override = Some(value);
        }

        // 环境变量覆盖（CLI 优先级最高）
        if let Some(raw) = env_non_empty(env, "QIHIVE_CONTEXT_MODE") {
            config.mode = crate::context::ContextMode::parse(&raw).ok_or_else(|| {
                AppError::msg(format!(
                    "环境变量 QIHIVE_CONTEXT_MODE 的值不合法：{raw}（可选 managed 或 legacy）"
                ))
            })?;
        }
        if let Some(raw) = env_non_empty(env, "QIHIVE_CONTEXT_WINDOW") {
            let value = raw.parse::<u64>().map_err(|_| {
                AppError::msg(format!(
                    "环境变量 QIHIVE_CONTEXT_WINDOW 的值不合法：{raw}（应为正整数）"
                ))
            })?;
            config.context_window_override = Some(value);
        }
        if let Some(raw) = env_non_empty(env, "QIHIVE_SUMMARIZER_MODEL") {
            config.summarizer_model = raw.trim().to_string();
        }
        if let Some(raw) = env_non_empty(env, "QIHIVE_KEEP_RECENT_TURNS") {
            config.keep_recent_turns = raw.parse::<usize>().map_err(|_| {
                AppError::msg(format!(
                    "环境变量 QIHIVE_KEEP_RECENT_TURNS 的值不合法：{raw}（应为非负整数）"
                ))
            })?;
        }
        if let Some(raw) = env_non_empty(env, "QIHIVE_TOOL_OUTPUT_SPILL_BYTES") {
            config.tool_output_spill_bytes = raw.parse::<usize>().map_err(|_| {
                AppError::msg(format!(
                    "环境变量 QIHIVE_TOOL_OUTPUT_SPILL_BYTES 的值不合法：{raw}（应为非负整数）"
                ))
            })?;
        }

        if let Some(mode) = cli.context_mode {
            config.mode = mode;
        }
        if let Some(value) = cli.context_window {
            config.context_window_override = Some(value);
        }
        if let Some(value) = cli.compact_trigger_ratio {
            config.compact_trigger_ratio = value;
        }
        if let Some(value) = cli.keep_recent_turns {
            config.keep_recent_turns = value;
        }
        if let Some(value) = cli.tool_output_spill_bytes {
            config.tool_output_spill_bytes = value;
        }
        if let Some(value) = cli.summarizer_model.as_deref() {
            config.summarizer_model = value.trim().to_string();
        }
        if cli.no_context_compaction {
            config.max_compactions_per_request = 0;
        }
        config.validate()?;
        Ok(config)
    }
}

/// `[provider_runtime]` 配置段（M2.0）
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProviderRuntimeSection {
    pub max_concurrency: Option<u32>,
    pub queue_timeout_secs: Option<u64>,
    pub stream_idle_timeout_secs: Option<u64>,
    pub default_rpm: Option<u32>,
    pub default_tpm: Option<u64>,
}

/// 合并后的 Provider 运行配置
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRuntimeConfig {
    pub max_concurrency: u32,
    pub queue_timeout_secs: u64,
    pub stream_idle_timeout_secs: u64,
    pub default_rpm: u32,
    pub default_tpm: u64,
}

impl Default for ProviderRuntimeConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 8,
            queue_timeout_secs: 300,
            stream_idle_timeout_secs: crate::provider::DEFAULT_STREAM_IDLE_TIMEOUT_SECS,
            default_rpm: 0,
            default_tpm: 0,
        }
    }
}

impl ProviderRuntimeSection {
    /// 解析并校验配置
    pub fn resolve(&self) -> AppResult<ProviderRuntimeConfig> {
        let mut config = ProviderRuntimeConfig::default();
        if let Some(value) = self.max_concurrency {
            validate_max_concurrency(value)?;
            config.max_concurrency = value;
        }
        if let Some(value) = self.queue_timeout_secs {
            if value == 0 || value > 86_400 {
                return Err(AppError::msg(format!(
                    "provider_runtime.queue_timeout_secs 必须在 1～86400 之间，当前为 {value}"
                )));
            }
            config.queue_timeout_secs = value;
        }
        if let Some(value) = self.stream_idle_timeout_secs {
            validate_stream_idle_timeout(value)?;
            config.stream_idle_timeout_secs = value;
        }
        if let Some(value) = self.default_rpm {
            config.default_rpm = value;
        }
        if let Some(value) = self.default_tpm {
            config.default_tpm = value;
        }
        Ok(config)
    }
}

/// `[durability]` 配置段（M2.0）
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DurabilitySection {
    pub events_fsync: Option<FsyncPolicy>,
    pub cancel_grace_ms: Option<u64>,
    pub heartbeat_interval_secs: Option<u64>,
}

/// 合并后的持久化可靠性配置
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurabilityConfig {
    pub events_fsync: FsyncPolicy,
    pub cancel_grace_ms: u64,
    pub heartbeat_interval_secs: u64,
}

impl Default for DurabilityConfig {
    fn default() -> Self {
        Self {
            events_fsync: FsyncPolicy::Critical,
            cancel_grace_ms: 5_000,
            heartbeat_interval_secs: 5,
        }
    }
}

impl DurabilitySection {
    /// 解析并校验配置
    pub fn resolve(&self) -> AppResult<DurabilityConfig> {
        let mut config = DurabilityConfig::default();
        if let Some(policy) = self.events_fsync {
            config.events_fsync = policy;
        }
        if let Some(value) = self.cancel_grace_ms {
            validate_cancel_grace_ms(value)?;
            config.cancel_grace_ms = value;
        }
        if let Some(value) = self.heartbeat_interval_secs {
            validate_heartbeat_interval(value)?;
            config.heartbeat_interval_secs = value;
        }
        Ok(config)
    }
}

fn validate_max_concurrency(value: u32) -> AppResult<()> {
    if value == 0 || value > 64 {
        return Err(AppError::msg(format!(
            "provider_runtime.max_concurrency 必须在 1～64 之间，当前为 {value}"
        )));
    }
    Ok(())
}

fn validate_stream_idle_timeout(value: u64) -> AppResult<()> {
    if value > 3_600 {
        return Err(AppError::msg(format!(
            "stream_idle_timeout_secs 必须在 0～3600 之间（0 表示关闭），当前为 {value}"
        )));
    }
    Ok(())
}

fn validate_cancel_grace_ms(value: u64) -> AppResult<()> {
    if value > 600_000 {
        return Err(AppError::msg(format!(
            "cancel_grace_ms 必须在 0～600000 之间，当前为 {value}"
        )));
    }
    Ok(())
}

fn validate_heartbeat_interval(value: u64) -> AppResult<()> {
    if value > 3_600 {
        return Err(AppError::msg(format!(
            "heartbeat_interval_secs 必须在 0～3600 之间（0 表示关闭），当前为 {value}"
        )));
    }
    Ok(())
}

/// 合并后的完整运行配置
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub provider: ProviderKind,
    /// Worker 角色模型（`--model`）
    pub model: String,
    /// Planner 角色模型（未单独指定时等于 `model`）
    pub planner_model: String,
    /// Verifier 角色模型（未单独指定时等于 `model`）
    pub verifier_model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub cwd: PathBuf,
    pub home_dir: PathBuf,
    pub yolo: bool,
    pub max_turns: u32,
    pub max_tokens: u64,
    pub max_output_tokens: u32,
    pub system_prompt: String,
    pub resume: Option<String>,
    pub print: bool,
    pub list_sessions: bool,
    pub prompt: Vec<String>,
    /// 模型档案注册表（M2.0）
    pub models: ModelProfileRegistry,
    /// Provider 运行配置（M2.0）
    pub provider_runtime: ProviderRuntimeConfig,
    /// 持久化与取消可靠性配置（M2.0）
    pub durability: DurabilityConfig,
    /// 审计配置（M2.0）
    pub audit: AuditConfig,
    /// 可观测性配置（M2.0）
    pub observability: ObservabilityConfig,
    /// 上下文引擎配置（M2.1）
    pub context: crate::context::ContextConfig,
}

impl AppConfig {
    /// 解析指定模型的档案（未配置时按协议返回默认档案）
    pub fn model_profile(&self, model: &str) -> ModelProfile {
        self.models.resolve(model, self.provider)
    }

    /// 构造 Provider 传输选项（M2.0 流式空闲超时）
    pub fn provider_runtime_options(&self) -> ProviderRuntimeOptions {
        ProviderRuntimeOptions::from_idle_timeout_secs(
            self.provider_runtime.stream_idle_timeout_secs,
        )
    }
}

/// 环境变量读取函数类型（便于测试注入）
pub type EnvReader<'a> = &'a dyn Fn(&str) -> Option<String>;

/// 配置文件路径：`<home>/config.toml`
pub fn config_file_path(home_dir: &Path) -> PathBuf {
    home_dir.join("config.toml")
}

/// 缺少 API Key 时面向用户的中文提示
pub fn missing_api_key_message(provider: ProviderKind) -> String {
    let specific = match provider {
        ProviderKind::OpenAi => "OPENAI_API_KEY",
        ProviderKind::Anthropic => "ANTHROPIC_API_KEY",
    };
    format!(
        "缺少 API Key：请通过 --api-key、环境变量 QIHIVE_API_KEY（或 {specific}）或配置文件 ~/.qihive/config.toml 中的 api_key 提供。"
    )
}

/// 读取配置文件；文件不存在时返回默认配置
pub fn load_file_config(path: &Path) -> AppResult<FileConfig> {
    if !path.exists() {
        return Ok(FileConfig::default());
    }
    let text = std::fs::read_to_string(path)
        .map_err(|err| AppError::msg(format!("读取配置文件失败（{}）：{err}", path.display())))?;
    toml::from_str::<FileConfig>(&text)
        .map_err(|err| AppError::msg(format!("配置文件格式错误（{}）：{err}", path.display())))
}

/// 将进程环境变量收集为映射，供 `resolve_config` 使用
pub fn process_env_map() -> HashMap<String, String> {
    std::env::vars().collect()
}

/// 合并命令行、环境变量与文件配置，并做合法性校验。
pub fn resolve_config(
    cli: &Cli,
    env: EnvReader<'_>,
    file: &FileConfig,
    current_dir: &Path,
    home_dir: &Path,
) -> AppResult<AppConfig> {
    let provider = resolve_provider(cli, env, file)?;
    let model = first_non_empty([
        cli.model.clone(),
        env_non_empty(env, "QIHIVE_MODEL"),
        file.model.clone(),
    ])
    .unwrap_or_else(|| provider.default_model().to_string());
    let planner_model = first_non_empty([
        cli.planner_model.clone(),
        env_non_empty(env, "QIHIVE_PLANNER_MODEL"),
        file.planner_model.clone(),
    ])
    .unwrap_or_else(|| model.clone());
    let verifier_model = first_non_empty([
        cli.verifier_model.clone(),
        env_non_empty(env, "QIHIVE_VERIFIER_MODEL"),
        file.verifier_model.clone(),
    ])
    .unwrap_or_else(|| model.clone());
    let base_url = first_non_empty([
        cli.base_url.clone(),
        env_non_empty(env, "QIHIVE_BASE_URL"),
        file.base_url.clone(),
    ])
    .unwrap_or_else(|| provider.default_base_url().to_string());
    validate_base_url(&base_url)?;

    let api_key = resolve_api_key(cli, env, file, provider);
    let yolo = resolve_yolo(cli, env, file)?;
    let max_turns = resolve_number(
        cli.max_turns,
        env,
        "QIHIVE_MAX_TURNS",
        file.max_turns,
        DEFAULT_MAX_TURNS,
    )?;
    let max_tokens = resolve_number(
        cli.max_tokens,
        env,
        "QIHIVE_MAX_TOKENS",
        file.max_tokens,
        DEFAULT_MAX_TOKENS,
    )?;
    let max_output_tokens = resolve_number(
        cli.max_output_tokens,
        env,
        "QIHIVE_MAX_OUTPUT_TOKENS",
        file.max_output_tokens,
        DEFAULT_MAX_OUTPUT_TOKENS,
    )?;
    validate_limits(max_turns, max_tokens, max_output_tokens)?;

    let system_prompt = first_non_empty([
        env_non_empty(env, "QIHIVE_SYSTEM_PROMPT"),
        file.system_prompt.clone(),
    ])
    .unwrap_or_else(|| DEFAULT_SYSTEM_PROMPT.to_string());

    let cwd = resolve_cwd(cli, env, current_dir)?;
    if let Some(id) = &cli.resume {
        validate_session_id(id)?;
    }

    let models = ModelProfileRegistry::from_config(&file.models, provider)?;
    let mut provider_runtime = file
        .provider_runtime
        .as_ref()
        .map(ProviderRuntimeSection::resolve)
        .transpose()?
        .unwrap_or_default();
    if let Some(value) = cli.stream_idle_timeout_secs {
        validate_stream_idle_timeout(value)?;
        provider_runtime.stream_idle_timeout_secs = value;
    }
    let mut durability = file
        .durability
        .as_ref()
        .map(DurabilitySection::resolve)
        .transpose()?
        .unwrap_or_default();
    if let Some(policy) = cli.events_fsync {
        durability.events_fsync = policy;
    }
    if let Some(value) = cli.cancel_grace_ms {
        validate_cancel_grace_ms(value)?;
        durability.cancel_grace_ms = value;
    }
    if let Some(value) = cli.heartbeat_interval_secs {
        validate_heartbeat_interval(value)?;
        durability.heartbeat_interval_secs = value;
    }
    let audit = file
        .audit
        .as_ref()
        .map(AuditSection::resolve)
        .transpose()?
        .unwrap_or_default();
    let observability = file.observability.clone().unwrap_or_default().resolve(
        env_non_empty(env, "QIHIVE_LOG"),
        env_non_empty(env, "QIHIVE_LOG_FORMAT"),
    )?;
    let context = file.context.clone().unwrap_or_default().resolve(cli, env)?;

    Ok(AppConfig {
        provider,
        model,
        planner_model,
        verifier_model,
        base_url: base_url.trim().trim_end_matches('/').to_string(),
        api_key,
        cwd,
        home_dir: home_dir.to_path_buf(),
        yolo,
        max_turns,
        max_tokens,
        max_output_tokens,
        system_prompt,
        resume: cli.resume.clone(),
        print: cli.print,
        list_sessions: cli.list_sessions,
        prompt: cli.prompt.clone(),
        models,
        provider_runtime,
        durability,
        audit,
        observability,
        context,
    })
}

fn resolve_provider(cli: &Cli, env: EnvReader<'_>, file: &FileConfig) -> AppResult<ProviderKind> {
    if let Some(provider) = cli.provider {
        return Ok(provider);
    }
    if let Some(raw) = env_non_empty(env, "QIHIVE_PROVIDER") {
        return ProviderKind::parse(&raw).ok_or_else(|| {
            AppError::msg(format!(
                "环境变量 QIHIVE_PROVIDER 的值不合法：{raw}（可选 openai 或 anthropic）"
            ))
        });
    }
    Ok(file.provider.unwrap_or(ProviderKind::OpenAi))
}

fn resolve_api_key(
    cli: &Cli,
    env: EnvReader<'_>,
    file: &FileConfig,
    provider: ProviderKind,
) -> Option<String> {
    let provider_env = match provider {
        ProviderKind::OpenAi => "OPENAI_API_KEY",
        ProviderKind::Anthropic => "ANTHROPIC_API_KEY",
    };
    first_non_empty([
        cli.api_key.clone(),
        env_non_empty(env, "QIHIVE_API_KEY"),
        env_non_empty(env, provider_env),
        file.api_key.clone(),
    ])
}

fn resolve_yolo(cli: &Cli, env: EnvReader<'_>, file: &FileConfig) -> AppResult<bool> {
    if cli.yolo {
        return Ok(true);
    }
    if let Some(raw) = env_non_empty(env, "QIHIVE_YOLO") {
        return parse_bool(&raw).ok_or_else(|| {
            AppError::msg(format!(
                "环境变量 QIHIVE_YOLO 的值不合法：{raw}（可选 true/false）"
            ))
        });
    }
    Ok(file.yolo.unwrap_or(false))
}

fn resolve_number<T>(
    cli_value: Option<T>,
    env: EnvReader<'_>,
    env_name: &str,
    file_value: Option<T>,
    default_value: T,
) -> AppResult<T>
where
    T: std::str::FromStr + Copy,
{
    if let Some(value) = cli_value {
        return Ok(value);
    }
    if let Some(raw) = env_non_empty(env, env_name) {
        return raw.trim().parse::<T>().map_err(|_| {
            AppError::msg(format!(
                "环境变量 {env_name} 的值不合法：{raw}（应为正整数）"
            ))
        });
    }
    Ok(file_value.unwrap_or(default_value))
}

fn validate_base_url(base_url: &str) -> AppResult<()> {
    let trimmed = base_url.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(())
    } else {
        Err(AppError::msg(format!(
            "base_url 不合法：{base_url}（必须以 http:// 或 https:// 开头）"
        )))
    }
}

fn validate_limits(max_turns: u32, max_tokens: u64, max_output_tokens: u32) -> AppResult<()> {
    if max_turns == 0 || max_turns > 1000 {
        return Err(AppError::msg(format!(
            "max_turns 必须在 1～1000 之间，当前为 {max_turns}"
        )));
    }
    if max_tokens == 0 {
        return Err(AppError::msg("max_tokens 必须大于 0"));
    }
    if max_output_tokens == 0 {
        return Err(AppError::msg("max_output_tokens 必须大于 0"));
    }
    Ok(())
}

fn resolve_cwd(cli: &Cli, env: EnvReader<'_>, current_dir: &Path) -> AppResult<PathBuf> {
    let raw = if let Some(dir) = &cli.cwd {
        dir.clone()
    } else if let Some(value) = env_non_empty(env, "QIHIVE_CWD") {
        PathBuf::from(value)
    } else {
        current_dir.to_path_buf()
    };
    let absolute = if raw.is_absolute() {
        raw
    } else {
        current_dir.join(raw)
    };
    if !absolute.exists() {
        return Err(AppError::msg(format!(
            "工作目录不存在：{}",
            absolute.display()
        )));
    }
    if !absolute.is_dir() {
        return Err(AppError::msg(format!(
            "工作目录不是目录：{}",
            absolute.display()
        )));
    }
    absolute
        .canonicalize()
        .map_err(|err| AppError::msg(format!("无法解析工作目录 {}：{err}", absolute.display())))
}

fn env_non_empty(env: EnvReader<'_>, name: &str) -> Option<String> {
    env(name)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn first_non_empty(values: impl IntoIterator<Item = Option<String>>) -> Option<String> {
    values
        .into_iter()
        .flatten()
        .map(|value| value.trim().to_string())
        .find(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn parse_cli(args: &[&str]) -> Cli {
        let mut full = vec!["qihive"];
        full.extend_from_slice(args);
        Cli::try_parse_from(full).expect("命令行参数应可解析")
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        move |key| map.get(key).cloned()
    }

    #[test]
    fn test_resolve_config_cli_overrides_env_and_file() {
        let cli = parse_cli(&[
            "--provider",
            "anthropic",
            "--model",
            "cli-model",
            "--base-url",
            "http://cli.local/v1/",
            "--api-key",
            "cli-key",
            "--max-turns",
            "5",
            "--yolo",
            "--max-tokens",
            "900",
            "--max-output-tokens",
            "111",
        ]);
        let env = env_from(&[
            ("QIHIVE_PROVIDER", "openai"),
            ("QIHIVE_MODEL", "env-model"),
            ("QIHIVE_BASE_URL", "http://env.local/v1"),
            ("QIHIVE_API_KEY", "env-key"),
            ("QIHIVE_MAX_TURNS", "6"),
            ("QIHIVE_MAX_TOKENS", "800"),
            ("QIHIVE_MAX_OUTPUT_TOKENS", "222"),
            ("QIHIVE_YOLO", "false"),
        ]);
        let file = FileConfig {
            provider: Some(ProviderKind::OpenAi),
            model: Some("file-model".into()),
            planner_model: None,
            verifier_model: None,
            base_url: Some("http://file.local/v1".into()),
            api_key: Some("file-key".into()),
            yolo: Some(false),
            max_turns: Some(7),
            max_tokens: Some(700),
            max_output_tokens: Some(333),
            system_prompt: None,
            ..FileConfig::default()
        };
        let cwd = std::env::temp_dir();
        let config = resolve_config(&cli, &env, &file, &cwd, &cwd).expect("配置应解析成功");
        assert_eq!(config.provider, ProviderKind::Anthropic);
        assert_eq!(config.model, "cli-model");
        assert_eq!(config.base_url, "http://cli.local/v1");
        assert_eq!(config.api_key.as_deref(), Some("cli-key"));
        assert_eq!(config.max_turns, 5);
        assert_eq!(config.max_tokens, 900);
        assert_eq!(config.max_output_tokens, 111);
        assert!(config.yolo);
    }

    #[test]
    fn test_resolve_config_env_overrides_file() {
        let cli = parse_cli(&[]);
        let env = env_from(&[
            ("QIHIVE_PROVIDER", "anthropic"),
            ("QIHIVE_MODEL", "env-model"),
            ("QIHIVE_BASE_URL", "http://env.local/v1"),
            ("QIHIVE_API_KEY", "env-key"),
            ("QIHIVE_MAX_TURNS", "6"),
            ("QIHIVE_YOLO", "true"),
        ]);
        let file = FileConfig {
            provider: Some(ProviderKind::OpenAi),
            model: Some("file-model".into()),
            planner_model: None,
            verifier_model: None,
            base_url: Some("http://file.local/v1".into()),
            api_key: Some("file-key".into()),
            yolo: Some(false),
            max_turns: Some(7),
            max_tokens: Some(700),
            max_output_tokens: Some(333),
            system_prompt: Some("文件系统提示".into()),
            ..FileConfig::default()
        };
        let cwd = std::env::temp_dir();
        let config = resolve_config(&cli, &env, &file, &cwd, &cwd).expect("配置应解析成功");
        assert_eq!(config.provider, ProviderKind::Anthropic);
        assert_eq!(config.model, "env-model");
        assert_eq!(config.base_url, "http://env.local/v1");
        assert_eq!(config.api_key.as_deref(), Some("env-key"));
        assert_eq!(config.max_turns, 6);
        assert_eq!(config.max_tokens, 700);
        assert_eq!(config.max_output_tokens, 333);
        assert!(config.yolo);
        assert_eq!(config.system_prompt, "文件系统提示");
    }

    #[test]
    fn test_resolve_config_falls_back_to_file_then_defaults() {
        let cli = parse_cli(&[]);
        let file = FileConfig {
            provider: Some(ProviderKind::Anthropic),
            model: Some("file-model".into()),
            planner_model: None,
            verifier_model: None,
            base_url: None,
            api_key: Some("file-key".into()),
            yolo: Some(true),
            max_turns: Some(9),
            max_tokens: None,
            max_output_tokens: None,
            system_prompt: None,
            ..FileConfig::default()
        };
        let cwd = std::env::temp_dir();
        let config = resolve_config(&cli, &no_env, &file, &cwd, &cwd).expect("配置应解析成功");
        assert_eq!(config.provider, ProviderKind::Anthropic);
        assert_eq!(config.model, "file-model");
        assert_eq!(config.base_url, ProviderKind::Anthropic.default_base_url());
        assert_eq!(config.api_key.as_deref(), Some("file-key"));
        assert!(config.yolo);
        assert_eq!(config.max_turns, 9);
        assert_eq!(config.max_tokens, DEFAULT_MAX_TOKENS);
        assert_eq!(config.max_output_tokens, DEFAULT_MAX_OUTPUT_TOKENS);
        assert_eq!(config.system_prompt, DEFAULT_SYSTEM_PROMPT);
    }

    #[test]
    fn test_resolve_config_default_model_follows_provider() {
        let cli = parse_cli(&["--provider", "anthropic"]);
        let cwd = std::env::temp_dir();
        let config = resolve_config(&cli, &no_env, &FileConfig::default(), &cwd, &cwd)
            .expect("配置应解析成功");
        assert_eq!(config.provider, ProviderKind::Anthropic);
        assert_eq!(config.model, ProviderKind::Anthropic.default_model());
        assert_eq!(config.base_url, ProviderKind::Anthropic.default_base_url());
    }

    #[test]
    fn test_resolve_config_provider_specific_env_key() {
        let cli = parse_cli(&[]);
        let env = env_from(&[("OPENAI_API_KEY", "from-openai-env")]);
        let cwd = std::env::temp_dir();
        let config =
            resolve_config(&cli, &env, &FileConfig::default(), &cwd, &cwd).expect("配置应解析成功");
        assert_eq!(config.api_key.as_deref(), Some("from-openai-env"));
    }

    #[test]
    fn test_resolve_config_role_models_priority_and_fallback() {
        let cwd = std::env::temp_dir();
        // 未指定时回退到 --model
        let cli = parse_cli(&["--model", "shared-model"]);
        let config = resolve_config(&cli, &no_env, &FileConfig::default(), &cwd, &cwd).unwrap();
        assert_eq!(config.model, "shared-model");
        assert_eq!(config.planner_model, "shared-model");
        assert_eq!(config.verifier_model, "shared-model");

        // 文件 < 环境变量 < 命令行
        let file = FileConfig {
            planner_model: Some("file-planner".into()),
            verifier_model: Some("file-verifier".into()),
            ..FileConfig::default()
        };
        let env = env_from(&[
            ("QIHIVE_PLANNER_MODEL", "env-planner"),
            ("QIHIVE_VERIFIER_MODEL", "env-verifier"),
        ]);
        let cli = parse_cli(&["--model", "shared-model"]);
        let config = resolve_config(&cli, &env, &file, &cwd, &cwd).unwrap();
        assert_eq!(config.planner_model, "env-planner");
        assert_eq!(config.verifier_model, "env-verifier");

        let cli = parse_cli(&[
            "--model",
            "shared-model",
            "--planner-model",
            "cli-planner",
            "--verifier-model",
            "cli-verifier",
        ]);
        let config = resolve_config(&cli, &env, &file, &cwd, &cwd).unwrap();
        assert_eq!(config.planner_model, "cli-planner");
        assert_eq!(config.verifier_model, "cli-verifier");
    }

    #[test]
    fn test_resolve_config_rejects_invalid_env_provider_and_limits() {
        let cli = parse_cli(&[]);
        let env = env_from(&[("QIHIVE_PROVIDER", "gemini")]);
        let cwd = std::env::temp_dir();
        let err = resolve_config(&cli, &env, &FileConfig::default(), &cwd, &cwd).unwrap_err();
        assert!(err.to_string().contains("QIHIVE_PROVIDER"));

        let cli = parse_cli(&["--max-turns", "0"]);
        let err = resolve_config(&cli, &no_env, &FileConfig::default(), &cwd, &cwd).unwrap_err();
        assert!(err.to_string().contains("max_turns"));
    }

    #[test]
    fn test_load_file_config_reads_toml_and_reports_unknown_field() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            "provider = \"anthropic\"\nmodel = \"claude-x\"\nyolo = true\nmax_turns = 3\n",
        )
        .unwrap();
        let file = load_file_config(&path).expect("配置应可解析");
        assert_eq!(file.provider, Some(ProviderKind::Anthropic));
        assert_eq!(file.model.as_deref(), Some("claude-x"));
        assert_eq!(file.yolo, Some(true));
        assert_eq!(file.max_turns, Some(3));

        let role_path = dir.path().join("role.toml");
        std::fs::write(
            &role_path,
            "model = \"shared\"\nplanner_model = \"planner-x\"\nverifier_model = \"verifier-x\"\n",
        )
        .unwrap();
        let role_file = load_file_config(&role_path).expect("角色模型配置应可解析");
        assert_eq!(role_file.planner_model.as_deref(), Some("planner-x"));
        assert_eq!(role_file.verifier_model.as_deref(), Some("verifier-x"));

        let bad = dir.path().join("bad.toml");
        std::fs::write(&bad, "unknown_field = 1\n").unwrap();
        let err = load_file_config(&bad).unwrap_err();
        assert!(err.to_string().contains("配置文件格式错误"));

        assert!(load_file_config(&dir.path().join("missing.toml")).is_ok());
    }

    #[test]
    fn test_load_m2_config_sections_and_model_profiles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
provider = "openai"
model = "demo-model"
max_turns = 10

[models."demo-model"]
provider = "openai"
context_window = 64000
max_output_tokens = 4096
input_price_micros_per_mtok = 400000
output_price_micros_per_mtok = "1.60"
max_concurrency = 4
tier = "standard"

[provider_runtime]
max_concurrency = 12
queue_timeout_secs = 120
stream_idle_timeout_secs = 45
default_rpm = 60
default_tpm = 100000

[durability]
events_fsync = "always"
cancel_grace_ms = 1500
heartbeat_interval_secs = 2

[audit]
enabled = true
global_retention_days = 15
hash_chain = true

[observability]
trace = "full"
trace_max_events = 5000
log_level = "info"
log_format = "json"
log_retention_days = 7
"#,
        )
        .unwrap();
        let file = load_file_config(&path).expect("M2.0 配置应可解析");
        let cli = parse_cli(&["--cwd", dir.path().to_str().unwrap()]);
        let env = env_from(&[("QIHIVE_LOG", "debug")]);
        let config = resolve_config(&cli, &env, &file, dir.path(), dir.path()).unwrap();
        let profile = config.model_profile("demo-model");
        assert_eq!(profile.context_window, 64_000);
        assert_eq!(profile.input_price_micros_per_mtok, Some(400_000));
        assert_eq!(profile.output_price_micros_per_mtok, Some(1_600_000));
        assert_eq!(profile.max_concurrency, Some(4));
        assert_eq!(config.provider_runtime.max_concurrency, 12);
        assert_eq!(config.provider_runtime.stream_idle_timeout_secs, 45);
        assert_eq!(config.provider_runtime.default_rpm, 60);
        assert_eq!(config.durability.events_fsync, FsyncPolicy::Always);
        assert_eq!(config.durability.cancel_grace_ms, 1500);
        assert_eq!(config.durability.heartbeat_interval_secs, 2);
        assert!(config.audit.enabled);
        assert_eq!(config.audit.global_retention_days, 15);
        assert!(config.audit.hash_chain);
        assert_eq!(config.observability.trace.as_str(), "full");
        assert_eq!(config.observability.trace_max_events, 5000);
        assert_eq!(config.observability.log_level, "debug");
        assert_eq!(config.observability.log_format.as_str(), "json");
        assert_eq!(config.observability.log_retention_days, 7);
        let options = config.provider_runtime_options();
        assert_eq!(
            options.stream_idle_timeout,
            Some(std::time::Duration::from_secs(45))
        );
    }

    #[test]
    fn test_m2_cli_overrides_and_validation() {
        let dir = tempfile::tempdir().unwrap();
        let cli = parse_cli(&[
            "--cwd",
            dir.path().to_str().unwrap(),
            "--stream-idle-timeout-secs",
            "0",
            "--events-fsync",
            "never",
            "--cancel-grace-ms",
            "0",
            "--heartbeat-interval-secs",
            "0",
        ]);
        let config = resolve_config(
            &cli,
            &no_env,
            &FileConfig::default(),
            dir.path(),
            dir.path(),
        )
        .unwrap();
        assert_eq!(config.provider_runtime.stream_idle_timeout_secs, 0);
        assert_eq!(config.durability.events_fsync, FsyncPolicy::Never);
        assert_eq!(config.durability.cancel_grace_ms, 0);
        assert_eq!(config.durability.heartbeat_interval_secs, 0);
        assert!(config
            .provider_runtime_options()
            .stream_idle_timeout
            .is_none());

        let bad_cli = parse_cli(&["--stream-idle-timeout-secs", "99999"]);
        let err = resolve_config(
            &bad_cli,
            &no_env,
            &FileConfig::default(),
            dir.path(),
            dir.path(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("stream_idle_timeout_secs"));

        let bad_file = toml::from_str::<FileConfig>(
            r#"
[models."bad"]
context_window = 100
max_output_tokens = 200
"#,
        )
        .unwrap();
        let err = resolve_config(&parse_cli(&[]), &no_env, &bad_file, dir.path(), dir.path())
            .unwrap_err();
        assert!(err.to_string().contains("max_output_tokens"));

        let bad_toml =
            toml::from_str::<FileConfig>("[provider_runtime]\nunknown = 1\n").unwrap_err();
        assert!(bad_toml.to_string().contains("unknown"));
    }
}
