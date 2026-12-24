//! M2.0 底座集成测试：输出落盘、审计日志、fsync/心跳与旧快照兼容。

use std::fs;
use std::sync::Arc;

use qihive::cluster::{
    run_dir, ClusterEvent, FsyncPolicy, HeartbeatInfo, RunBudget, RunMeta, RunSnapshot, RunStatus,
    RunStore, RunSummary, TaskSnapshot, TaskStatus,
};
use qihive::context::{OutputSpillStore, SpillConfig};
use qihive::provider::RouterMode;
use qihive::security::{AuditConfig, AuditLogger};
use qihive::tools::shell::RunShellTool;
use qihive::tools::{Tool, ToolContext};
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn sample_meta(run_id: &str) -> RunMeta {
    RunMeta {
        run_id: run_id.to_string(),
        goal: "M2.0 底座测试".to_string(),
        repo_root: ".".to_string(),
        base_commit: "0".repeat(40),
        current_branch: "main".to_string(),
        working_tree_dirty: false,
        provider: "openai".to_string(),
        model: "mock".to_string(),
        agents: 1,
        max_attempts: 2,
        created_at: "2026-12-21T00:00:00Z".to_string(),
        updated_at: "2026-12-21T00:00:01Z".to_string(),
    }
}

#[tokio::test]
async fn test_run_shell_keeps_inline_format_and_spills_full_output() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(OutputSpillStore::new(
        dir.path().join("outputs"),
        SpillConfig {
            threshold_bytes: 64,
            preview_chars: 20,
            max_file_bytes: 1024 * 1024,
        },
    ));
    let ctx = ToolContext::new(dir.path(), CancellationToken::new()).with_spill(store.clone());
    let long = "A".repeat(200);
    let output = RunShellTool
        .execute(&json!({"command": format!("echo {long}")}), &ctx)
        .await;
    assert!(!output.is_error, "命令应成功：{}", output.content);
    assert!(output.content.contains("退出码: 0"));
    assert!(
        output.content.contains(&long),
        "工具返回内容应保持 M0/M1 原格式（不替换为落盘信封）"
    );
    let records = store.records();
    assert_eq!(records.len(), 1, "只有 stdout 超过阈值，应落盘 1 个文件");
    assert_eq!(records[0].stream, "stdout");
    let written = fs::read_to_string(&records[0].path).unwrap();
    assert!(written.contains(&long));
    assert_eq!(records[0].bytes, written.len() as u64);
}

#[test]
fn test_cluster_event_bus_writes_shell_audit_with_redaction() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let run_id = "run-audit-1";
    let store = Arc::new(std::sync::Mutex::new(
        RunStore::create(&home, &RunSnapshot::new(sample_meta(run_id))).unwrap(),
    ));
    let run_path = run_dir(&home, run_id);
    let audit = Arc::new(AuditLogger::new(
        Some(&run_path),
        Some(&home),
        Some(run_id.to_string()),
        AuditConfig::default(),
    ));
    let bus = qihive::cluster::shared_bus_with_audit(store.clone(), audit);
    bus.emit(ClusterEvent::ShellAudit {
        command: "echo sk-1234567890abcdef".to_string(),
        allowed: true,
        reason: None,
    })
    .unwrap();
    let audit_text = fs::read_to_string(run_path.join("audit.jsonl")).unwrap();
    assert!(audit_text.contains("\"decision\":\"allow\""));
    assert!(!audit_text.contains("sk-1234567890abcdef"));
    assert!(audit_text.contains("[REDACTED]"));
    let global_dir = home.join("audit");
    let global_files: Vec<_> = fs::read_dir(&global_dir)
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("jsonl"))
        .collect();
    assert_eq!(global_files.len(), 1);
    let global_text = fs::read_to_string(global_files[0].path()).unwrap();
    assert!(global_text.contains(run_id));
}

#[test]
fn test_fsync_policy_classifies_critical_events_and_store_heartbeat() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let run_id = "run-fsync-1";
    let mut store = RunStore::create(&home, &RunSnapshot::new(sample_meta(run_id))).unwrap();
    assert_eq!(store.events_fsync(), FsyncPolicy::Critical);
    store.set_events_fsync(FsyncPolicy::Always);
    assert_eq!(store.events_fsync(), FsyncPolicy::Always);

    let started = ClusterEvent::RunStarted {
        run_id: run_id.to_string(),
        goal: "测试".into(),
        repo_root: ".".into(),
        base_commit: "0".repeat(40),
        agents: 1,
        budget_total_tokens: 1000,
    };
    let terminal = ClusterEvent::TaskStatusChanged {
        task_id: "t1".into(),
        from: TaskStatus::Running,
        to: TaskStatus::Completed,
        attempt: 1,
        reason: None,
    };
    let shell = ClusterEvent::ShellAudit {
        command: "cargo test".into(),
        allowed: true,
        reason: None,
    };
    let fatal_error = ClusterEvent::Error {
        scope: "run".into(),
        code: "x".into(),
        message: "x".into(),
        fatal: true,
    };
    assert!(!FsyncPolicy::Critical.should_sync(&started));
    assert!(FsyncPolicy::Critical.should_sync(&terminal));
    assert!(FsyncPolicy::Critical.should_sync(&shell));
    assert!(FsyncPolicy::Critical.should_sync(&fatal_error));
    assert!(FsyncPolicy::Always.should_sync(&started));
    assert!(!FsyncPolicy::Never.should_sync(&terminal));

    store.append_event(&started).unwrap();
    store.append_event(&terminal).unwrap();
    assert_eq!(store.read_events().unwrap().len(), 2);

    let heartbeat = HeartbeatInfo {
        run_id: run_id.to_string(),
        pid: 4242,
        updated_at: "2026-12-21T00:00:02Z".to_string(),
        updated_at_unix: 1_795_000_000,
        active_tasks: 0,
    };
    store.write_heartbeat(&heartbeat).unwrap();
    let text = fs::read_to_string(store.heartbeat_path()).unwrap();
    let decoded: HeartbeatInfo = serde_json::from_str(&text).unwrap();
    assert_eq!(decoded, heartbeat);
}

#[test]
fn test_old_json_fixtures_are_compatible_and_new_fields_have_defaults() {
    let old_run = json!({
        "run_id": "run-old",
        "goal": "旧任务",
        "repo_root": "/tmp/repo",
        "base_commit": "abc",
        "current_branch": "main",
        "working_tree_dirty": false,
        "provider": "openai",
        "model": "gpt-4.1-mini",
        "agents": 2,
        "max_attempts": 3,
        "created_at": "t0",
        "updated_at": "t1",
        "status": "completed",
        "total_tokens": 100,
        "total_turns": 2,
        "budget": {
            "max_total_tokens": 1000,
            "max_tokens_per_task": 500,
            "max_wall_secs": 1800,
            "max_task_secs": 600,
            "max_agents": 2,
            "max_attempts": 3,
            "planner_output_tokens": 4096,
            "verifier_max_tokens": 20000
        },
        "started_at_unix": 100,
        "verify_mode": "auto",
        "no_auto_verify": false,
        "verify_commands": [],
        "allow_shell": false,
        "allow_planner_commands": false,
        "keep_worktrees": false,
        "planner_model": null,
        "verifier_model": null,
        "merge_strategy": "none",
        "planner_tokens": 0,
        "verifier_tokens": 0
    });
    let snapshot: RunSnapshot = serde_json::from_value(old_run).unwrap();
    assert_eq!(snapshot.meta.run_id, "run-old");
    assert_eq!(snapshot.format_version, None);
    assert_eq!(snapshot.router_mode, RouterMode::Fixed);
    assert!(snapshot.fallback_models.is_empty());
    assert_eq!(snapshot.max_cost_micros, None);
    assert_eq!(snapshot.cost_micros, None);
    assert_eq!(snapshot.budget.max_cost_micros, None);
    assert_eq!(snapshot.budget.max_cost_per_task_micros, None);

    let old_task = json!({
        "task_id": "t1",
        "title": "旧任务",
        "status": "completed",
        "attempt": 1,
        "max_attempts": 3,
        "branch": null,
        "worktree": null,
        "base_commit": null,
        "run_base_commit": null,
        "session_id": null,
        "last_verification": null,
        "error": null,
        "updated_at": "t1"
    });
    let task: TaskSnapshot = serde_json::from_value(old_task).unwrap();
    assert!(task.context_checkpoints.is_empty());
    assert_eq!(task.output_count, 0);
    assert!(task.model_fallbacks.is_empty());
    assert!(task.scope_leases.is_empty());

    let old_summary = json!({
        "run_id": "run-old",
        "goal": "旧任务",
        "status": "completed",
        "tasks": [],
        "total_tokens": 0,
        "total_turns": 0,
        "duration_ms": 0,
        "models": {"worker": "m", "planner": "m", "verifier": "m"},
        "role_usage": {"planner_tokens": 0, "worker_tokens": 0, "verifier_tokens": 0},
        "merge": null,
        "integration_branch": null,
        "report_path": null,
        "patches_dir": null
    });
    let summary: RunSummary = serde_json::from_value(old_summary).unwrap();
    assert_eq!(summary.cost_micros, None);
    assert_eq!(summary.metrics_path, None);
    assert_eq!(summary.sandbox_backend, None);

    let old_budget: RunBudget = serde_json::from_value(json!({
        "max_total_tokens": 1000,
        "max_tokens_per_task": 500,
        "max_wall_secs": 1800,
        "max_task_secs": 600,
        "max_agents": 2,
        "max_attempts": 3,
        "planner_output_tokens": 4096,
        "verifier_max_tokens": 20000
    }))
    .unwrap();
    assert_eq!(old_budget.max_cost_micros, None);

    // 新 Run 写入 format_version=2 且新字段可往返
    let new_snapshot = RunSnapshot::new(sample_meta("run-new"));
    assert_eq!(new_snapshot.format_version, Some(2));
    assert_eq!(new_snapshot.status, RunStatus::Running);
    let value = serde_json::to_value(&new_snapshot).unwrap();
    assert_eq!(value["format_version"], 2);
    let roundtrip: RunSnapshot = serde_json::from_value(value).unwrap();
    assert_eq!(roundtrip, new_snapshot);
}
