//! M1.1 GitWorktreeManager 集成测试：真实 git 仓库下的 worktree 创建/快照/diff/补丁/清理与依赖合并冲突。

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use qihive::cluster::{
    CleanupPolicy, DependencyBase, GitWorktreeManager, RunMeta, Task, WorktreeError,
    WorktreeManager,
};

fn run_git(cwd: &Path, args: &[&str]) -> std::process::Output {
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
    let output = run_git(cwd, args);
    assert!(
        output.status.success(),
        "git {:?} 失败：{}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn create_repo() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    assert!(run_git(repo, &["init", "-b", "main"]).status.success());
    git_ok(repo, &["config", "user.name", "Test"]);
    git_ok(repo, &["config", "user.email", "test@example.com"]);
    git_ok(repo, &["config", "core.autocrlf", "false"]);
    git_ok(repo, &["config", "commit.gpgsign", "false"]);
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::write(repo.join("src").join("shared.txt"), "base\n").unwrap();
    fs::write(repo.join("src").join("a.txt"), "a0\n").unwrap();
    fs::write(repo.join("src").join("b.txt"), "b0\n").unwrap();
    git_ok(repo, &["add", "-A"]);
    git_ok(repo, &["commit", "-m", "init"]);
    let head = git_ok(repo, &["rev-parse", "HEAD"]);
    (dir, head)
}

fn run_meta(repo: &Path, head: &str, run_id: &str) -> RunMeta {
    RunMeta {
        run_id: run_id.to_string(),
        goal: "测试 worktree".to_string(),
        repo_root: repo.to_string_lossy().into_owned(),
        base_commit: head.to_string(),
        current_branch: "main".to_string(),
        working_tree_dirty: false,
        provider: "openai".to_string(),
        model: "mock-model".to_string(),
        agents: 1,
        max_attempts: 3,
        created_at: "2026-12-21T00:00:00Z".to_string(),
        updated_at: "2026-12-21T00:00:00Z".to_string(),
    }
}

fn task(id: &str, deps: &[&str]) -> Task {
    let mut task = Task::new(id, format!("任务 {id}"), "测试任务");
    task.acceptance_criteria = vec!["完成".into()];
    task.depends_on = deps.iter().map(|dep| dep.to_string()).collect();
    task
}

fn branch_exists(repo: &Path, branch: &str) -> bool {
    run_git(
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

#[test]
fn test_prepare_snapshot_diff_patch_and_cleanup() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let run = run_meta(repo, &head, "run-wt-1");
    let lease = manager.prepare(&run, &task("t1", &[]), &[]).unwrap();

    assert_eq!(lease.branch, "qihive/run-wt-1/t1");
    assert_eq!(
        lease.path,
        home.path().join("worktrees").join("run-wt-1").join("t1")
    );
    assert_eq!(lease.base_commit, head);
    assert!(lease.path.is_dir());
    assert!(branch_exists(repo, &lease.branch));
    assert_eq!(
        fs::read_to_string(lease.path.join("src/shared.txt")).unwrap(),
        "base\n"
    );

    fs::write(lease.path.join("src/shared.txt"), "changed\n").unwrap();
    fs::write(lease.path.join("src/new.txt"), "new\n").unwrap();
    let snapshot = manager
        .snapshot(&lease, "qihive(t1): attempt 1 - 测试")
        .unwrap();
    let commit = snapshot.commit_sha.clone().expect("有改动应产生快照提交");
    assert_eq!(snapshot.head_sha, commit);
    assert!(snapshot.changed_files.contains(&"src/new.txt".to_string()));
    assert!(snapshot
        .changed_files
        .contains(&"src/shared.txt".to_string()));
    assert!(!snapshot.diff_stat.contains("无改动"));
    assert_eq!(snapshot.diff_sha256.len(), 64);

    let diff = manager.diff(&lease).unwrap();
    assert!(!diff.is_empty);
    assert!(diff.patch.contains("changed"));
    assert!(diff.patch.contains("src/new.txt"));
    assert_eq!(diff.sha256, snapshot.diff_sha256);

    let patch_path = home.path().join("patches").join("t1.diff");
    let exported = manager.export_patch(&lease, &patch_path).unwrap();
    assert_eq!(exported, patch_path);
    assert_eq!(fs::read_to_string(&exported).unwrap(), diff.patch);

    // 主工作区不受影响
    assert_eq!(
        fs::read_to_string(repo.join("src/shared.txt")).unwrap(),
        "base\n"
    );
    assert!(!repo.join("src/new.txt").exists());
    assert!(git_ok(repo, &["status", "--porcelain"]).is_empty());
    assert_eq!(git_ok(repo, &["rev-parse", "--abbrev-ref", "HEAD"]), "main");

    // 无改动时不产生新提交
    let again = manager.snapshot(&lease, "重复快照").unwrap();
    assert!(again.commit_sha.is_none());
    assert_eq!(again.head_sha, commit);

    // 清理 worktree，但保留分支
    let outcome = manager.cleanup(&lease, CleanupPolicy::Remove).unwrap();
    assert!(outcome.removed);
    assert!(outcome.branch_kept);
    assert!(!lease.path.exists());
    assert!(branch_exists(repo, &lease.branch));

    // Keep 策略保留 worktree
    let lease_keep = manager.prepare(&run, &task("t2", &[]), &[]).unwrap();
    let kept = manager.cleanup(&lease_keep, CleanupPolicy::Keep).unwrap();
    assert!(!kept.removed);
    assert!(lease_keep.path.is_dir());
    assert_eq!(
        git_ok(&lease_keep.path, &["rev-parse", "--abbrev-ref", "HEAD"]),
        lease_keep.branch
    );
}

#[test]
fn test_prepare_rejects_branch_and_path_conflicts() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let run = run_meta(repo, &head, "run-conflict");
    let lease = manager.prepare(&run, &task("t1", &[]), &[]).unwrap();

    let error = manager.prepare(&run, &task("t1", &[]), &[]).unwrap_err();
    assert!(matches!(error, WorktreeError::BranchExists(branch) if branch == lease.branch));

    manager.cleanup(&lease, CleanupPolicy::Remove).unwrap();
    // 分支仍存在，再次准备同任务仍应报分支冲突（不覆盖已有分支）
    let error = manager.prepare(&run, &task("t1", &[]), &[]).unwrap_err();
    assert!(matches!(error, WorktreeError::BranchExists(_)));

    // 路径已存在但分支不存在 -> 路径冲突
    let conflict_run = run_meta(repo, &head, "run-path-conflict");
    let target = manager.worktree_path(&conflict_run.run_id, "t1");
    fs::create_dir_all(&target).unwrap();
    let error = manager
        .prepare(&conflict_run, &task("t1", &[]), &[])
        .unwrap_err();
    assert!(matches!(error, WorktreeError::PathConflict(_)));
    assert!(!branch_exists(
        repo,
        &GitWorktreeManager::branch_name(&conflict_run.run_id, "t1")
    ));
}

#[test]
fn test_single_dependency_base_is_dependency_tip() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let run = run_meta(repo, &head, "run-dep-1");

    let lease_a = manager.prepare(&run, &task("a", &[]), &[]).unwrap();
    fs::write(lease_a.path.join("src/a.txt"), "from-a\n").unwrap();
    let snapshot_a = manager.snapshot(&lease_a, "qihive(a): attempt 1").unwrap();
    let commit_a = snapshot_a.commit_sha.unwrap();

    let deps = vec![DependencyBase {
        task_id: "a".to_string(),
        branch: lease_a.branch.clone(),
        commit: commit_a.clone(),
    }];
    let lease_b = manager.prepare(&run, &task("b", &["a"]), &deps).unwrap();
    assert_eq!(lease_b.base_commit, commit_a);
    assert_eq!(
        fs::read_to_string(lease_b.path.join("src/a.txt")).unwrap(),
        "from-a\n"
    );
    assert!(branch_exists(repo, &lease_b.branch));

    manager.cleanup(&lease_a, CleanupPolicy::Remove).unwrap();
    manager.cleanup(&lease_b, CleanupPolicy::Remove).unwrap();
}

#[test]
fn test_multi_dependency_prunes_ancestor_commits() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let run = run_meta(repo, &head, "run-ancestor");

    let lease_a = manager.prepare(&run, &task("a", &[]), &[]).unwrap();
    fs::write(lease_a.path.join("src/a.txt"), "from-a\n").unwrap();
    let commit_a = manager
        .snapshot(&lease_a, "qihive(a): attempt 1")
        .unwrap()
        .commit_sha
        .unwrap();
    let deps_a = vec![DependencyBase {
        task_id: "a".into(),
        branch: lease_a.branch.clone(),
        commit: commit_a.clone(),
    }];
    let lease_b = manager.prepare(&run, &task("b", &["a"]), &deps_a).unwrap();
    fs::write(lease_b.path.join("src/b.txt"), "from-b\n").unwrap();
    let commit_b = manager
        .snapshot(&lease_b, "qihive(b): attempt 1")
        .unwrap()
        .commit_sha
        .unwrap();

    // task c 同时声明依赖 a 与 b，而 a 是 b 的祖先：应剪枝为单依赖 b，无需合并提交
    let deps = vec![
        DependencyBase {
            task_id: "a".into(),
            branch: lease_a.branch.clone(),
            commit: commit_a,
        },
        DependencyBase {
            task_id: "b".into(),
            branch: lease_b.branch.clone(),
            commit: commit_b.clone(),
        },
    ];
    let lease_c = manager
        .prepare(&run, &task("c", &["a", "b"]), &deps)
        .unwrap();
    assert_eq!(lease_c.base_commit, commit_b);
    assert_eq!(
        fs::read_to_string(lease_c.path.join("src/a.txt")).unwrap(),
        "from-a\n"
    );
    assert_eq!(
        fs::read_to_string(lease_c.path.join("src/b.txt")).unwrap(),
        "from-b\n"
    );
    manager.cleanup(&lease_c, CleanupPolicy::Remove).unwrap();
}

#[test]
fn test_multi_dependency_merge_and_conflict_cleanup() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let run = run_meta(repo, &head, "run-merge");

    // 两个独立任务分别新增不同文件
    let lease_a = manager.prepare(&run, &task("a", &[]), &[]).unwrap();
    fs::write(lease_a.path.join("src/a.txt"), "from-a\n").unwrap();
    let commit_a = manager
        .snapshot(&lease_a, "qihive(a): attempt 1")
        .unwrap()
        .commit_sha
        .unwrap();
    let lease_b = manager.prepare(&run, &task("b", &[]), &[]).unwrap();
    fs::write(lease_b.path.join("src/b.txt"), "from-b\n").unwrap();
    let commit_b = manager
        .snapshot(&lease_b, "qihive(b): attempt 1")
        .unwrap()
        .commit_sha
        .unwrap();

    let deps = vec![
        DependencyBase {
            task_id: "a".into(),
            branch: lease_a.branch.clone(),
            commit: commit_a,
        },
        DependencyBase {
            task_id: "b".into(),
            branch: lease_b.branch.clone(),
            commit: commit_b,
        },
    ];
    let lease_c = manager
        .prepare(&run, &task("c", &["a", "b"]), &deps)
        .unwrap();
    assert_ne!(lease_c.base_commit, head, "多依赖应产生合并基线提交");
    assert_eq!(
        fs::read_to_string(lease_c.path.join("src/a.txt")).unwrap(),
        "from-a\n"
    );
    assert_eq!(
        fs::read_to_string(lease_c.path.join("src/b.txt")).unwrap(),
        "from-b\n"
    );
    let snapshot_c = manager.snapshot(&lease_c, "qihive(c): attempt 1").unwrap();
    assert!(snapshot_c.commit_sha.is_none());
    assert_eq!(snapshot_c.diff_stat, "无改动");
    manager.cleanup(&lease_c, CleanupPolicy::Remove).unwrap();

    // 冲突场景：x、y 修改同一文件
    let lease_x = manager.prepare(&run, &task("x", &[]), &[]).unwrap();
    fs::write(lease_x.path.join("src/shared.txt"), "from-x\n").unwrap();
    let commit_x = manager
        .snapshot(&lease_x, "qihive(x): attempt 1")
        .unwrap()
        .commit_sha
        .unwrap();
    let lease_y = manager.prepare(&run, &task("y", &[]), &[]).unwrap();
    fs::write(lease_y.path.join("src/shared.txt"), "from-y\n").unwrap();
    let commit_y = manager
        .snapshot(&lease_y, "qihive(y): attempt 1")
        .unwrap()
        .commit_sha
        .unwrap();
    let conflict_deps = vec![
        DependencyBase {
            task_id: "x".into(),
            branch: lease_x.branch.clone(),
            commit: commit_x,
        },
        DependencyBase {
            task_id: "y".into(),
            branch: lease_y.branch.clone(),
            commit: commit_y,
        },
    ];
    let error = manager
        .prepare(&run, &task("z", &["x", "y"]), &conflict_deps)
        .unwrap_err();
    match error {
        WorktreeError::MergeConflict { task_id, files } => {
            assert_eq!(task_id, "z");
            assert!(files.contains("src/shared.txt"), "冲突文件列表：{files}");
        }
        other => panic!("应返回依赖合并冲突，实际：{other:?}"),
    }
    // 冲突后应清理半成品 worktree 与分支，且不影响主工作区和依赖分支
    let z_branch = GitWorktreeManager::branch_name(&run.run_id, "z");
    assert!(!branch_exists(repo, &z_branch));
    assert!(!manager.worktree_path(&run.run_id, "z").exists());
    assert!(branch_exists(repo, &lease_x.branch));
    assert!(branch_exists(repo, &lease_y.branch));
    assert_eq!(
        fs::read_to_string(repo.join("src/shared.txt")).unwrap(),
        "base\n"
    );
    assert!(git_ok(repo, &["status", "--porcelain"]).is_empty());
}

#[test]
fn test_dirty_main_worktree_is_untouched() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    // 启动前主工作区已有未提交改动
    fs::write(repo.join("src/a.txt"), "dirty-main\n").unwrap();
    fs::write(repo.join("untracked.txt"), "keep me\n").unwrap();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let mut run = run_meta(repo, &head, "run-dirty");
    run.working_tree_dirty = true;

    let lease = manager.prepare(&run, &task("t1", &[]), &[]).unwrap();
    // Worker 只看到基线 HEAD，看不到未提交改动
    assert_eq!(
        fs::read_to_string(lease.path.join("src/a.txt")).unwrap(),
        "a0\n"
    );
    assert!(!lease.path.join("untracked.txt").exists());
    fs::write(lease.path.join("src/a.txt"), "worktree-change\n").unwrap();
    manager.snapshot(&lease, "qihive(t1): attempt 1").unwrap();
    manager.cleanup(&lease, CleanupPolicy::Remove).unwrap();

    // 用户主工作区的未提交改动保持原样
    assert_eq!(
        fs::read_to_string(repo.join("src/a.txt")).unwrap(),
        "dirty-main\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("untracked.txt")).unwrap(),
        "keep me\n"
    );
}

#[test]
fn test_invalid_path_components_are_rejected() {
    let (repo_dir, head) = create_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let run = run_meta(repo, &head, "run-valid");
    let bad_task = Task::new("../evil", "非法任务", "路径穿越");
    let error = manager.prepare(&run, &bad_task, &[]).unwrap_err();
    assert!(matches!(error, WorktreeError::UnsafePath(_)));

    let mut bad_run = run_meta(repo, &head, "run/evil");
    bad_run.run_id = "run/../evil".to_string();
    let error = manager
        .prepare(&bad_run, &task("t1", &[]), &[])
        .unwrap_err();
    assert!(matches!(error, WorktreeError::UnsafePath(_)));
}

#[test]
fn test_worktree_path_helper_and_branch_name() {
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let path: PathBuf = manager.worktree_path("run-x", "task-y");
    assert_eq!(
        path,
        home.path().join("worktrees").join("run-x").join("task-y")
    );
    assert_eq!(
        GitWorktreeManager::branch_name("run-x", "task-y"),
        "qihive/run-x/task-y"
    );
}
