//! M1.4 CLI 集成测试：`qihive runs` / `resume` / `attach` / `clean` 与恢复文件锁。
//! 使用编译后的 qihive 二进制与真实 git 仓库，恢复一个处于 Verifying 的持久化 Run（不访问网络）。

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use qihive::cluster::{
    AttemptCommit, ClusterEvent, GitWorktreeManager, Plan, PlanMetadata, RunBudget, RunMeta,
    RunSnapshot, RunStatus, RunStore, Task, TaskKind, TaskSnapshot, TaskStatus, VerifyMode,
    WorktreeManager,
};
use qihive::util::format_utc;

fn qihive_bin() -> &'static str {
    env!("CARGO_BIN_EXE_qihive")
}

fn git(cwd: &Path, args: &[&str]) -> std::process::Output {
    Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("应能执行 git")
}

fn git_ok(cwd: &Path, args: &[&str]) -> String {
    let output = git(cwd, args);
    assert!(
        output.status.success(),
        "git {:?} 失败：{}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn branch_exists(repo: &Path, branch: &str) -> bool {
    git(
        repo,
        &[
            "show-ref",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}"),
        ],
    )
    .status
    .success()
}

struct PreparedRun {
    run_id: String,
    repo: PathBuf,
    home: PathBuf,
    worktree: PathBuf,
    _dir: tempfile::TempDir,
}

fn prepare_verifying_run() -> PreparedRun {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    assert!(git(&repo, &["init", "-b", "main"]).status.success());
    git_ok(&repo, &["config", "user.name", "Test"]);
    git_ok(&repo, &["config", "user.email", "test@example.com"]);
    git_ok(&repo, &["config", "core.autocrlf", "false"]);
    git_ok(&repo, &["config", "commit.gpgsign", "false"]);
    fs::write(repo.join("README.md"), "# Demo\n").unwrap();
    git_ok(&repo, &["add", "-A"]);
    git_ok(&repo, &["commit", "-m", "init"]);
    let head = git_ok(&repo, &["rev-parse", "HEAD"]);
    let run_id = "run-cli-ops-1".to_string();
    let mut task = Task::new("t1", "待校验恢复任务", "创建 status.txt 并满足验收标准");
    task.kind = TaskKind::Implement;
    task.acceptance_criteria = vec!["status.txt 包含 READY".into()];
    task.verify_commands = vec!["git grep -q READY -- status.txt".into()];
    let plan = Plan {
        goal: "CLI 恢复测试".into(),
        tasks: vec![task.clone()],
        notes: String::new(),
        metadata: PlanMetadata {
            planner: "plan_file".into(),
            raw_attempts: 1,
            ..PlanMetadata::default()
        },
    };
    let now = format_utc(0);
    let meta = RunMeta {
        run_id: run_id.clone(),
        goal: plan.goal.clone(),
        repo_root: repo.to_string_lossy().into_owned(),
        base_commit: head.clone(),
        current_branch: "main".into(),
        working_tree_dirty: false,
        provider: "openai".into(),
        model: "mock-worker".into(),
        agents: 1,
        max_attempts: 2,
        created_at: now.clone(),
        updated_at: now,
    };
    let budget = RunBudget {
        max_total_tokens: 1000,
        max_tokens_per_task: 10_000,
        max_wall_secs: 1800,
        max_task_secs: 600,
        max_agents: 1,
        max_attempts: 2,
        ..RunBudget::default()
    };
    let mut run_snapshot = RunSnapshot::new(meta.clone());
    run_snapshot.status = RunStatus::Running;
    run_snapshot.budget = budget;
    run_snapshot.started_at_unix = Some(qihive::util::now_unix());
    run_snapshot.verify_mode = VerifyMode::Commands;
    run_snapshot.no_auto_verify = true;
    let store = RunStore::create(&home, &run_snapshot).unwrap();
    store.save_plan(&plan).unwrap();
    let manager = GitWorktreeManager::new(&home);
    let lease = manager.prepare(&meta, &task, &[]).unwrap();
    fs::write(lease.path.join("status.txt"), "READY\n").unwrap();
    let info = manager
        .snapshot(&lease, "qihive(t1): attempt 1 - 待校验恢复任务")
        .unwrap();
    let snapshot = TaskSnapshot {
        task_id: "t1".into(),
        title: task.title.clone(),
        status: TaskStatus::Verifying,
        attempt: 1,
        max_attempts: 2,
        branch: Some(lease.branch.clone()),
        worktree: Some(lease.path.to_string_lossy().into_owned()),
        base_commit: Some(lease.base_commit.clone()),
        run_base_commit: Some(lease.run_base_commit.clone()),
        worktree_removed: false,
        commits: vec![AttemptCommit {
            attempt: 1,
            commit_sha: info.commit_sha.clone(),
            head_sha: info.head_sha.clone(),
            diff_stat: info.diff_stat.clone(),
            diff_sha256: info.diff_sha256.clone(),
        }],
        session_id: None,
        tokens_used: 15,
        turns_used: 2,
        last_verification: None,
        error: None,
        updated_at: format_utc(0),
        context_checkpoints: Vec::new(),
        output_count: 0,
        model_fallbacks: Vec::new(),
        scope_leases: Vec::new(),
    };
    store.save_task(&snapshot).unwrap();
    let mut store = store;
    let plan_event = store
        .append_event(&ClusterEvent::PlanCreated { plan: plan.clone() })
        .unwrap();
    assert_eq!(plan_event.seq, 1);
    // 释放文件锁，避免与子进程 resume 冲突
    drop(store);
    let worktree = lease.path.clone();
    PreparedRun {
        run_id,
        repo,
        home,
        worktree,
        _dir: dir,
    }
}

fn qihive(home: &Path, args: &[&str]) -> std::process::Output {
    Command::new(qihive_bin())
        .current_dir(home.parent().unwrap())
        .env("QIHIVE_HOME", home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .env_remove("ANTHROPIC_API_KEY")
        .args(args)
        .output()
        .expect("应能启动 qihive 二进制")
}

#[test]
fn test_cli_runs_attach_resume_and_clean_flow() {
    let prepared = prepare_verifying_run();
    let home = &prepared.home;
    let repo = &prepared.repo;
    let run_id = &prepared.run_id;

    // 1) runs --json 列出历史 Run
    let output = qihive(home, &["runs", "--json"]);
    assert!(
        output.status.success(),
        "runs 应成功：{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let runs_json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(runs_json.as_array().unwrap().len(), 1);
    assert_eq!(runs_json[0]["run_id"], run_id.as_str());
    assert_eq!(runs_json[0]["status"], "running");
    let text_output = qihive(home, &["runs"]);
    assert!(text_output.status.success());
    assert!(String::from_utf8_lossy(&text_output.stdout).contains(run_id.as_str()));

    // 2) attach 非 TTY 输出摘要；--json 输出快照
    let attach = qihive(home, &["attach", run_id]);
    assert!(attach.status.success());
    let attach_text = String::from_utf8_lossy(&attach.stdout);
    assert!(attach_text.contains("待校验恢复任务"), "{attach_text}");
    assert!(attach_text.contains("校验中"), "{attach_text}");
    let attach_json = qihive(home, &["attach", run_id, "--json"]);
    assert!(attach_json.status.success());
    let snapshot_json: serde_json::Value = serde_json::from_slice(&attach_json.stdout).unwrap();
    assert_eq!(snapshot_json["run_id"], run_id.as_str());

    // 3) 并发/文件锁：持有 RunStore 锁时 resume 必须被拒绝
    {
        let held = RunStore::open_existing(home, run_id).unwrap();
        let locked = qihive(
            home,
            &[
                "resume",
                run_id,
                "--print",
                "--provider",
                "openai",
                "--model",
                "mock-worker",
                "--base-url",
                "http://127.0.0.1:1/v1",
                "--api-key",
                "test-key",
            ],
        );
        assert!(!locked.status.success());
        let stderr = String::from_utf8_lossy(&locked.stderr);
        assert!(stderr.contains("已被其他进程占用"), "stderr={stderr}");
        drop(held);
    }

    // 4) resume 恢复 Verifying 任务：沿用持久化的 --verify commands 模式，不调用模型，直接重跑命令校验
    let resumed = qihive(
        home,
        &[
            "resume",
            run_id,
            "--print",
            "--provider",
            "openai",
            "--model",
            "mock-worker",
            "--base-url",
            "http://127.0.0.1:1/v1",
            "--api-key",
            "test-key",
        ],
    );
    assert!(
        resumed.status.success(),
        "resume 应成功，exit={:?} stderr={}",
        resumed.status.code(),
        String::from_utf8_lossy(&resumed.stderr)
    );
    let stdout = String::from_utf8_lossy(&resumed.stdout);
    assert!(stdout.contains("全部完成"), "{stdout}");
    let run_dir = home.join("runs").join(run_id);
    let events_text = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
    let events: Vec<serde_json::Value> = events_text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(events
        .iter()
        .any(|event| event["event"]["type"] == "run_resumed"));
    assert!(events
        .windows(2)
        .all(|pair| pair[1]["seq"].as_u64() > pair[0]["seq"].as_u64()));
    let verification_path = run_dir.join("tasks/t1/verifications/attempt-1.json");
    assert!(verification_path.is_file());
    let verification: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&verification_path).unwrap()).unwrap();
    assert_eq!(verification["verdict"], "passed");
    assert_eq!(verification["verifier"], "command");
    let task_snapshot: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(run_dir.join("tasks/t1/task.json")).unwrap())
            .unwrap();
    assert_eq!(task_snapshot["status"], "completed");
    assert_eq!(task_snapshot["attempt"], 1);
    assert!(branch_exists(repo, &format!("qihive/{run_id}/t1")));
    assert!(!prepared.worktree.exists(), "成功任务默认清理 worktree");

    // 5) 终态 Run 再次 resume / run --resume 提示无需恢复并退出 0
    let again = qihive(
        home,
        &[
            "resume",
            run_id,
            "--print",
            "--provider",
            "openai",
            "--api-key",
            "test-key",
        ],
    );
    assert!(again.status.success());
    assert!(String::from_utf8_lossy(&again.stdout).contains("无需恢复"));
    let run_resume = qihive(
        home,
        &[
            "run",
            "--resume",
            run_id,
            "--print",
            "--provider",
            "openai",
            "--api-key",
            "test-key",
        ],
    );
    assert!(run_resume.status.success());
    assert!(String::from_utf8_lossy(&run_resume.stdout).contains("无需恢复"));

    // 6) clean：清理残留 worktree（从分支重建出的遗留 worktree），保留分支与补丁
    let store = RunStore::open_existing(home, run_id).unwrap();
    let run_snapshot = store.load_run().unwrap();
    let task_snapshot_model = store.load_task("t1").unwrap().unwrap();
    let manager = GitWorktreeManager::new(home);
    let lease = manager
        .recover_lease(
            &run_snapshot.meta,
            &Task::new("t1", "待校验恢复任务", "..."),
            &task_snapshot_model,
        )
        .unwrap()
        .expect("应从保留分支恢复出 worktree");
    assert!(lease.path.exists());
    drop(store);
    let cleaned = qihive(home, &["clean", run_id]);
    assert!(
        cleaned.status.success(),
        "clean 应成功：{}",
        String::from_utf8_lossy(&cleaned.stderr)
    );
    let clean_text = String::from_utf8_lossy(&cleaned.stdout);
    assert!(clean_text.contains("清理 worktree 1 个"), "{clean_text}");
    assert!(clean_text.contains("分支与补丁已保留"), "{clean_text}");
    assert!(!prepared.worktree.exists());
    assert!(branch_exists(repo, &format!("qihive/{run_id}/t1")));
    let all_clean = qihive(home, &["clean", "--all"]);
    assert!(all_clean.status.success());
    let invalid = qihive(home, &["clean"]);
    assert!(!invalid.status.success());
}

#[test]
fn test_cli_resume_missing_run_reports_error() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let output = qihive(
        &home,
        &[
            "resume",
            "run-not-exist",
            "--print",
            "--api-key",
            "test-key",
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Run 不存在"), "stderr={stderr}");
}

#[test]
fn test_cli_m14_subcommands_and_help_list_options() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let top = qihive(&home, &["--help"]);
    assert!(top.status.success());
    let top_text = String::from_utf8_lossy(&top.stdout);
    for sub in ["resume", "runs", "attach", "clean"] {
        assert!(
            top_text.contains(sub),
            "--help 缺少子命令 {sub}：{top_text}"
        );
    }
    for (args, needle) in [
        (vec!["run", "--help"], "--resume"),
        (vec!["resume", "--help"], "--extend-budget"),
        (vec!["runs", "--help"], "--json"),
        (vec!["attach", "--help"], "--json"),
        (vec!["clean", "--help"], "--all"),
    ] {
        let output = qihive(&home, &args);
        assert!(output.status.success(), "{args:?} --help 应成功");
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            text.contains(needle),
            "{args:?} --help 缺少 {needle}：{text}"
        );
    }
}
