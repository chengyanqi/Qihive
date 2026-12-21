//! 配置优先级集成测试：命令行参数 > 环境变量 > 配置文件 > 默认值。

use std::collections::HashMap;

use clap::Parser;
use qihive::cli::Cli;
use qihive::config::{config_file_path, load_file_config, resolve_config};
use qihive::provider::ProviderKind;

#[test]
fn test_config_priority_cli_over_env_over_file() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let work = dir.path().join("work");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    let config_path = config_file_path(&home);
    std::fs::write(
        &config_path,
        r#"
provider = "openai"
model = "file-model"
base_url = "http://file.local/v1"
api_key = "file-key"
yolo = false
max_turns = 3
max_tokens = 3000
max_output_tokens = 300
"#,
    )
    .unwrap();
    let file = load_file_config(&config_path).unwrap();
    let env: HashMap<String, String> = [
        ("QIHIVE_PROVIDER", "anthropic"),
        ("QIHIVE_MODEL", "env-model"),
        ("QIHIVE_API_KEY", "env-key"),
        ("QIHIVE_MAX_TURNS", "4"),
        ("QIHIVE_YOLO", "true"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    let env_reader = |key: &str| env.get(key).cloned();
    let cli = Cli::try_parse_from([
        "qihive",
        "--model",
        "cli-model",
        "--cwd",
        work.to_str().unwrap(),
    ])
    .unwrap();
    let resolved = resolve_config(&cli, &env_reader, &file, dir.path(), &home).unwrap();

    // CLI 覆盖环境变量与文件
    assert_eq!(resolved.model, "cli-model");
    // 环境变量覆盖文件
    assert_eq!(resolved.provider, ProviderKind::Anthropic);
    assert_eq!(resolved.api_key.as_deref(), Some("env-key"));
    assert_eq!(resolved.max_turns, 4);
    assert!(resolved.yolo);
    // 文件覆盖默认值
    assert_eq!(resolved.base_url, "http://file.local/v1");
    assert_eq!(resolved.max_tokens, 3000);
    assert_eq!(resolved.max_output_tokens, 300);
    // 工作目录来自 CLI 且已被规范化
    assert_eq!(resolved.cwd, work.canonicalize().unwrap());
}

#[test]
fn test_config_without_file_and_env_uses_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let file = load_file_config(&config_file_path(dir.path())).unwrap();
    let cli = Cli::try_parse_from(["qihive"]).unwrap();
    let no_env = |_: &str| None;
    let resolved = resolve_config(&cli, &no_env, &file, dir.path(), dir.path()).unwrap();
    assert_eq!(resolved.provider, ProviderKind::OpenAi);
    assert_eq!(resolved.model, ProviderKind::OpenAi.default_model());
    assert_eq!(resolved.base_url, ProviderKind::OpenAi.default_base_url());
    assert_eq!(resolved.max_turns, 24);
    assert_eq!(resolved.max_tokens, 200_000);
    assert!(!resolved.yolo);
}
