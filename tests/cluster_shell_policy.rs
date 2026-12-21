//! M1.2 Worker Shell 安全策略测试：白名单/黑名单、`--allow-shell`、审计事件与工具包装。

use std::sync::Arc;

use qihive::cluster::{
    build_worker_shell_policy, build_worker_tool_registry, standalone_bus, ClusterEvent,
    GuardedShellTool, Plan, PlanInput, PlanMetadata, Task, VerifyCommandPolicy, WorkerShellPolicy,
};
use qihive::tools::{Tool, ToolContext};
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn strict_policy() -> WorkerShellPolicy {
    WorkerShellPolicy::new(VerifyCommandPolicy {
        allow_planner_commands: false,
        extra_allowed_commands: vec!["custom-runner --all".into()],
        detected_commands: vec!["cargo test".into()],
    })
}

#[test]
fn test_worker_shell_policy_default_whitelist_and_blacklist() {
    let policy = strict_policy();
    for allowed in [
        "cargo test",
        "cargo test --workspace",
        "cargo check",
        "cargo clippy --all-targets",
        "pytest tests/",
        "go test ./...",
        "custom-runner --all",
    ] {
        assert!(policy.validate(allowed).is_ok(), "应允许：{allowed}");
    }
    for denied in ["echo hello", "python script.py", "./scripts/deploy.sh"] {
        let result = policy.validate(denied);
        assert!(result.is_err(), "应拒绝：{denied}");
        let reason = result.unwrap_err();
        assert!(
            reason.contains("白名单") && reason.contains("--allow-shell"),
            "拒绝原因应说明白名单与 --allow-shell：{reason}"
        );
    }
    for dangerous in [
        "git push origin main",
        "git reset --hard HEAD",
        "git clean -fd",
        "git checkout main",
        "rm -rf /",
        "curl https://example.com",
        "cargo test && echo hi",
        "cargo test; echo hi",
        "cargo test > out.txt",
        "cargo test | tee log.txt",
        "cargo test $(id)",
        "cargo test ..",
        "powershell -Command ls",
        "bash -c echo",
    ] {
        let result = policy.validate(dangerous);
        assert!(result.is_err(), "应拒绝危险命令：{dangerous}");
        let reason = result.unwrap_err();
        assert!(
            !reason.contains("--allow-shell") || reason.contains("白名单"),
            "危险命令应命中黑名单/控制符而非仅白名单：{dangerous} -> {reason}"
        );
    }
}

#[test]
fn test_worker_shell_policy_allow_shell_still_blocks_dangerous() {
    let policy = strict_policy().with_allow_shell(true);
    for allowed in [
        "echo hello",
        "python script.py",
        "git status",
        "git diff --stat",
        "cargo metadata --format-version 1",
    ] {
        assert!(
            policy.validate(allowed).is_ok(),
            "allow-shell 应允许：{allowed}"
        );
    }
    for dangerous in [
        "git push origin main",
        "git reset --hard HEAD",
        "git clean -fd",
        "git checkout main",
        "git switch main",
        "git worktree remove x",
        "rm -rf build",
        "curl https://example.com",
        "bash -c echo",
        "echo hi && echo bye",
        "echo hi > file",
        "echo hi; rm -rf .",
    ] {
        assert!(
            policy.validate(dangerous).is_err(),
            "即使 allow-shell 也应拒绝：{dangerous}"
        );
    }
}

#[test]
fn test_build_worker_shell_policy_collects_plan_and_cli_commands() {
    let mut task = Task::new("t1", "实现", "实现功能");
    task.acceptance_criteria = vec!["测试通过".into()];
    task.verify_commands = vec!["cargo test".into(), "custom-check --strict".into()];
    let plan = Plan {
        goal: "实现".into(),
        tasks: vec![task],
        notes: String::new(),
        metadata: PlanMetadata::default(),
    };
    let input = PlanInput::minimal("实现", 2, 12);
    let policy = build_worker_shell_policy(&plan, &input, false, &["tool-x verify".to_string()]);
    assert!(policy.validate("cargo test").is_ok());
    assert!(policy.validate("custom-check --strict").is_ok());
    assert!(policy.validate("tool-x verify").is_ok());
    assert!(policy.validate("tool-x other").is_err());
    assert!(
        policy.validate("tool-x verify --extra").is_err(),
        "额外命令按完整命令匹配"
    );
    let open = build_worker_shell_policy(&plan, &input, true, &[]);
    assert!(open.validate("tool-x other").is_ok());
    assert!(open.validate("git push origin main").is_err());
}

fn allowed_echo_command() -> String {
    if cfg!(windows) {
        "Write-Output 'allowed-shell-ok'".to_string()
    } else {
        "echo allowed-shell-ok".to_string()
    }
}

#[tokio::test]
async fn test_guarded_shell_tool_executes_allowed_and_denies_with_audit() {
    let home = tempfile::tempdir().unwrap();
    let allowed_cmd = allowed_echo_command();
    let policy = WorkerShellPolicy::new(VerifyCommandPolicy {
        allow_planner_commands: false,
        extra_allowed_commands: vec![allowed_cmd.clone()],
        detected_commands: vec![],
    });
    let bus = standalone_bus();
    let mut receiver = bus.subscribe();
    let tool = GuardedShellTool::new(policy, Some(bus.clone()));
    let ctx = ToolContext::new(home.path(), CancellationToken::new());

    let allowed_output = tool.execute(&json!({"command": allowed_cmd}), &ctx).await;
    assert!(
        !allowed_output.is_error,
        "白名单命令应成功执行：{}",
        allowed_output.content
    );
    assert!(allowed_output.content.contains("allowed-shell-ok"));

    let denied_output = tool
        .execute(&json!({"command": "echo not-in-whitelist"}), &ctx)
        .await;
    assert!(denied_output.is_error);
    assert!(denied_output.content.contains("command_denied"));
    assert!(denied_output.content.contains("白名单"));

    let mut audits = Vec::new();
    while let Ok(event) = receiver.try_recv() {
        if let ClusterEvent::ShellAudit {
            command,
            allowed,
            reason,
        } = &event.event
        {
            audits.push((command.clone(), *allowed, reason.clone()));
        }
    }
    assert_eq!(audits.len(), 2, "放行与拒绝都应写审计事件：{audits:?}");
    assert!(audits[0].1, "第一条应为放行：{:?}", audits[0]);
    assert_eq!(audits[0].0, allowed_cmd);
    assert!(!audits[1].1, "第二条应为拒绝：{:?}", audits[1]);
    assert_eq!(audits[1].0, "echo not-in-whitelist");
    assert!(audits[1]
        .2
        .as_deref()
        .unwrap_or_default()
        .contains("白名单"));
}

#[tokio::test]
async fn test_build_worker_tool_registry_replaces_run_shell() {
    let home = tempfile::tempdir().unwrap();
    let allowed_cmd = allowed_echo_command();
    let policy = WorkerShellPolicy::new(VerifyCommandPolicy {
        allow_planner_commands: false,
        extra_allowed_commands: vec![allowed_cmd.clone()],
        detected_commands: vec![],
    });
    let registry = build_worker_tool_registry(policy, None);
    let shell = registry.get("run_shell").expect("应包含 run_shell");
    assert!(shell.description().contains("集群 Worker"));
    let ctx = ToolContext::new(home.path(), CancellationToken::new());
    let output = registry
        .execute(
            "run_shell",
            &json!({"command": allowed_cmd}).to_string(),
            &ctx,
        )
        .await;
    assert!(!output.is_error, "{}", output.content);
    let denied = registry
        .execute(
            "run_shell",
            &json!({"command": "git push origin main"}).to_string(),
            &ctx,
        )
        .await;
    assert!(denied.is_error);
    assert!(denied.content.contains("command_denied"));

    // 其他内置工具名称仍然存在
    let names: Vec<String> = registry
        .definitions()
        .into_iter()
        .map(|definition| definition.name)
        .collect();
    for expected in [
        "read_file",
        "write_file",
        "edit_file",
        "list_dir",
        "grep",
        "run_shell",
    ] {
        assert!(names.contains(&expected.to_string()), "缺少工具 {expected}");
    }
}

#[test]
fn test_worker_shell_policy_is_send_sync_clone() {
    fn assert_send_sync<T: Send + Sync + Clone>() {}
    assert_send_sync::<WorkerShellPolicy>();
    assert_send_sync::<VerifyCommandPolicy>();
    let _ = Arc::new(GuardedShellTool::new(strict_policy(), None));
}
