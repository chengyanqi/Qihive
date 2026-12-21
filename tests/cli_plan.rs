//! `qihive plan` CLI 集成测试：覆盖 `--plan-file` 严格校验、JSON/人类可读输出与退出码。

use std::fs;
use std::process::Command;

use qihive::cluster::Plan;
use serde_json::{json, Value};

fn qihive_bin() -> &'static str {
    env!("CARGO_BIN_EXE_qihive")
}

fn valid_plan() -> Value {
    json!({
        "goal": "实现登录功能",
        "tasks": [
            {
                "id": "api",
                "title": "定义登录接口",
                "description": "创建登录请求与响应结构",
                "kind": "implement",
                "write_scope": ["src/auth.rs"],
                "acceptance_criteria": ["cargo check 通过"],
                "verify_commands": ["cargo check"]
            },
            {
                "id": "tests",
                "title": "编写登录测试",
                "description": "覆盖登录流程",
                "kind": "test",
                "depends_on": ["api"],
                "acceptance_criteria": ["cargo test 通过"]
            }
        ]
    })
}

fn run_plan(cwd: &std::path::Path, home: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(qihive_bin())
        .args(args)
        .current_dir(cwd)
        .env("QIHIVE_HOME", home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .env_remove("ANTHROPIC_API_KEY")
        .output()
        .expect("应能启动 qihive 二进制")
}

#[test]
fn test_cli_plan_file_json_output_and_exit_zero() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    fs::write(dir.path().join("plan.json"), valid_plan().to_string()).unwrap();

    let output = run_plan(
        dir.path(),
        &home,
        &["plan", "--plan-file", "plan.json", "--json"],
    );
    assert!(
        output.status.success(),
        "退出码应成功，stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let plan: Plan = serde_json::from_str(&stdout).expect("stdout 应为合法 Plan JSON");
    assert_eq!(plan.metadata.planner, "plan_file");
    assert_eq!(plan.goal, "实现登录功能");
    assert_eq!(plan.tasks.len(), 2);
    assert_eq!(plan.tasks[1].depends_on, vec!["api"]);
    assert_eq!(plan.tasks[0].verify_commands, vec!["cargo check"]);
}

#[test]
fn test_cli_plan_file_invalid_plan_exits_four_with_errors() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let mut invalid = valid_plan();
    invalid["tasks"][1]["depends_on"] = json!(["ghost"]);
    fs::write(dir.path().join("bad.json"), invalid.to_string()).unwrap();

    let output = run_plan(dir.path(), &home, &["plan", "--plan-file", "bad.json"]);
    assert_eq!(output.status.code(), Some(4));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("计划校验失败"), "stderr={stderr}");
    assert!(stderr.contains("不存在的任务"), "stderr={stderr}");
    assert!(stderr.contains("ghost"), "stderr={stderr}");
}

#[test]
fn test_cli_plan_file_human_output_contains_summary_and_layers() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    fs::write(dir.path().join("plan.json"), valid_plan().to_string()).unwrap();

    let output = run_plan(dir.path(), &home, &["plan", "--plan-file", "plan.json"]);
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("规划来源：本地计划文件"), "stdout={stdout}");
    assert!(stdout.contains("目标：实现登录功能"));
    assert!(stdout.contains("- api · 定义登录接口"));
    assert!(stdout.contains("依赖：api"));
    assert!(stdout.contains("拓扑分层"));
    assert!(stdout.contains("第 1 层：api（定义登录接口）"));
    assert!(stdout.contains("第 2 层：tests（编写登录测试）"));
}

#[test]
fn test_cli_plan_rejects_invalid_verify_command_with_warning() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let mut plan = valid_plan();
    plan["tasks"][0]["verify_commands"] = json!(["git push origin main", "cargo check"]);
    fs::write(dir.path().join("plan.json"), plan.to_string()).unwrap();

    let output = run_plan(
        dir.path(),
        &home,
        &["plan", "--plan-file", "plan.json", "--json"],
    );
    assert!(output.status.success());
    let parsed: Plan = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(parsed.tasks[0].verify_commands, vec!["cargo check"]);
    assert!(parsed
        .metadata
        .warnings
        .iter()
        .any(|warning| warning.contains("git push")));
}

#[test]
fn test_cli_plan_without_prompt_reports_chinese_error() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let output = run_plan(dir.path(), &home, &["plan"]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("请提供要规划的任务描述"), "stderr={stderr}");
}

#[test]
fn test_cli_help_lists_plan_command_and_options() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let top = run_plan(dir.path(), &home, &["--help"]);
    assert!(top.status.success());
    let top_stdout = String::from_utf8_lossy(&top.stdout);
    assert!(top_stdout.contains("Commands:") || top_stdout.contains("plan"));
    assert!(top_stdout.contains("plan"));

    let help = run_plan(dir.path(), &home, &["plan", "--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    for needle in [
        "--agents",
        "--max-tasks",
        "--plan-file",
        "--planner-fallback",
        "--json",
    ] {
        assert!(
            help_stdout.contains(needle),
            "帮助缺少 {needle}：{help_stdout}"
        );
    }
}
