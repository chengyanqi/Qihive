//! 集成合并模块测试：成功合并、冲突保留、不修改 main 与用户工作区。

use std::fs;
use std::path::Path;
use std::process::Command;

use qihive::cluster::{
    integrate_run, AttemptCommit, Plan, PlanMetadata, RunMeta, Task, TaskSnapshot, TaskStatus,
};

fn git_ok(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("应能执行 git");
    assert!(
        output.status.success(),
        "git {:?} 失败：{}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn setup_repo(path: &Path) -> String {
    git_ok(path, &["init", "-b", "main"]);
    git_ok(path, &["config", "user.name", "Test"]);
    git_ok(path, &["config", "user.email", "test@example.com"]);
    git_ok(path, &["config", "core.autocrlf", "false"]);
    git_ok(path, &["config", "commit.gpgsign", "false"]);
    fs::write(path.join("README.md"), "# Demo\n").unwrap();
    git_ok(path, &["add", "-A"]);
    git_ok(path, &["commit", "-m", "init"]);
    git_ok(path, &["rev-parse", "HEAD"])
}

fn create_branch_commit(
    repo: &Path,
    branch: &str,
    base: &str,
    file: &str,
    content: &str,
) -> String {
    let worktree = repo
        .parent()
        .unwrap()
        .join(format!("wt-{}", branch.replace('/', "-")));
    let worktree_text = worktree.to_string_lossy().into_owned();
    git_ok(
        repo,
        &["worktree", "add", "-b", branch, &worktree_text, base],
    );
    fs::write(worktree.join(file), content).unwrap();
    git_ok(&worktree, &["add", "-A"]);
    git_ok(&worktree, &["commit", "-m", &format!("change {file}")]);
    let sha = git_ok(&worktree, &["rev-parse", "HEAD"]);
    git_ok(repo, &["worktree", "remove", "--force", &worktree_text]);
    sha
}

fn make_plan(tasks: &[&str]) -> Plan {
    Plan {
        goal: "集成测试".into(),
        tasks: tasks
            .iter()
            .map(|id| Task::new(*id, format!("任务 {id}"), "描述"))
            .collect(),
        notes: String::new(),
        metadata: PlanMetadata::default(),
    }
}

fn make_run(repo: &Path, base: &str, run_id: &str) -> RunMeta {
    RunMeta {
        run_id: run_id.into(),
        goal: "集成测试".into(),
        repo_root: repo.to_string_lossy().into_owned(),
        base_commit: base.into(),
        current_branch: "main".into(),
        working_tree_dirty: false,
        provider: "openai".into(),
        model: "mock".into(),
        agents: 2,
        max_attempts: 3,
        created_at: "t0".into(),
        updated_at: "t0".into(),
    }
}

fn completed_snapshot(run_id: &str, task_id: &str, commit: String) -> TaskSnapshot {
    TaskSnapshot {
        task_id: task_id.into(),
        title: format!("任务 {task_id}"),
        status: TaskStatus::Completed,
        attempt: 1,
        max_attempts: 3,
        branch: Some(format!("qihive/{run_id}/{task_id}")),
        worktree: None,
        base_commit: None,
        run_base_commit: None,
        worktree_removed: true,
        commits: vec![AttemptCommit {
            attempt: 1,
            commit_sha: Some(commit),
            head_sha: "0".repeat(40),
            diff_stat: "1 file changed".into(),
            diff_sha256: "abc".into(),
        }],
        session_id: None,
        tokens_used: 10,
        turns_used: 1,
        last_verification: None,
        error: None,
        updated_at: "t0".into(),
        context_checkpoints: Vec::new(),
        output_count: 0,
        model_fallbacks: Vec::new(),
        scope_leases: Vec::new(),
    }
}

#[test]
fn test_integrate_run_merges_in_topo_order_without_touching_main() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    let base = setup_repo(&repo);
    let c1 = create_branch_commit(&repo, "qihive/run-int/t1", &base, "a.txt", "a\n");
    let c2 = create_branch_commit(&repo, "qihive/run-int/t2", &base, "b.txt", "b\n");
    let plan = make_plan(&["t1", "t2"]);
    let tasks = vec![
        completed_snapshot("run-int", "t1", c1),
        completed_snapshot("run-int", "t2", c2),
    ];
    let run = make_run(&repo, &base, "run-int");

    let report = integrate_run(&home, &run, &plan, &tasks).expect("集成合并应成功");
    assert_eq!(report.integration_branch, "qihive/integration/run-int");
    assert_eq!(report.merged_tasks.len(), 2);
    assert!(report.conflicts.is_empty());
    assert!(report.errors.is_empty());
    assert_eq!(
        git_ok(&repo, &["rev-parse", "main"]),
        base,
        "main 不应被修改"
    );
    assert_eq!(
        git_ok(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "main"
    );
    assert_eq!(git_ok(&repo, &["status", "--porcelain"]), "");
    assert_eq!(
        git_ok(&repo, &["show", "qihive/integration/run-int:a.txt"]),
        "a"
    );
    assert_eq!(
        git_ok(&repo, &["show", "qihive/integration/run-int:b.txt"]),
        "b"
    );
    let diff_path = report.integration_diff_path.expect("应导出集成分支补丁");
    let diff = fs::read_to_string(diff_path).unwrap();
    assert!(diff.contains("a.txt"));
    assert!(diff.contains("b.txt"));
    assert!(!home.join("worktrees/run-int/integration-merge").exists());
}

#[test]
fn test_integrate_run_records_conflict_and_keeps_branch_and_diff() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    let base = setup_repo(&repo);
    let c1 = create_branch_commit(&repo, "qihive/run-cf/t1", &base, "c.txt", "from t1\n");
    let c2 = create_branch_commit(&repo, "qihive/run-cf/t2", &base, "c.txt", "from t2\n");
    let plan = make_plan(&["t1", "t2"]);
    let tasks = vec![
        completed_snapshot("run-cf", "t1", c1),
        completed_snapshot("run-cf", "t2", c2),
    ];
    let run = make_run(&repo, &base, "run-cf");

    let report = integrate_run(&home, &run, &plan, &tasks).expect("冲突应记录在报告中而非中断");
    assert!(report.has_conflicts());
    assert_eq!(report.merged_tasks.len(), 1);
    assert_eq!(report.merged_tasks[0].task_id, "t1");
    assert_eq!(report.conflicts.len(), 1);
    assert_eq!(report.conflicts[0].task_id, "t2");
    assert!(report.conflicts[0].files.contains(&"c.txt".to_string()));
    assert!(!report.conflicts[0].message.trim().is_empty());
    assert_eq!(git_ok(&repo, &["rev-parse", "main"]), base);
    assert_eq!(
        git_ok(&repo, &["show", "qihive/integration/run-cf:c.txt"]),
        "from t1"
    );
    let diff_path = report.integration_diff_path.expect("应导出集成分支补丁");
    assert!(fs::read_to_string(diff_path).unwrap().contains("c.txt"));
    assert!(!home.join("worktrees/run-cf/integration-merge").exists());
}
