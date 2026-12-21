//! 配置加载与合并：命令行参数 > 环境变量 > `~/.qihive/config.toml`。
//!
//! 为了让优先级逻辑可单元测试，解析函数接受注入的环境变量读取闭包，
//! 不直接依赖全局进程环境。

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::cli::Cli;
use crate::error::{AppError, AppResult};
use crate::provider::ProviderKind;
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
}
