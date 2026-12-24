//! M1.4 持久化恢复集成测试：
//! 真实 git 仓库 + RunStore + 调度器 resume：Completed 不重跑、Running WIP 快照后返工、
//! Verifying 重跑校验、worktree 缺失从分支恢复、预算不重置与 90% 软限制/--extend-budget 语义。

use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard};

use qihive::cluster::{
    shared_bus, AttemptCommit, BudgetLedger, CheckResult, ClusterEvent, ClusterEventBus,
    CompositeVerifier, DagScheduler, GitWorktreeManager, Issue, IssueSeverity, Plan, PlanMetadata,
    RunBudget, RunMeta, RunSnapshot, RunStatus, RunStore, Task, TaskKind, TaskSnapshot, TaskStatus,
    Verdict, VerificationResult, VerifyMode, WorkerEngine, WorktreeManager,
};
use qihive::provider::{ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent};
use qihive::resume_command::reconstruct_budget_inputs;
use qihive::tools::ToolRegistry;
use qihive::util::format_utc;
use serde_json::json;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
struct ScriptedProvider {
    scripts: Arc<Mutex<VecDeque<Vec<StreamEvent>>>>,
    requests: Arc<Mutex<Vec<ChatRequest>>>,
}

impl ScriptedProvider {
    fn new(scripts: Vec<Vec<StreamEvent>>) -> Self {
        Self {
            scripts: Arc::new(Mutex::new(scripts.into())),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Provider for ScriptedProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "mock-worker"
    }

    fn stream_chat(&self, request: ChatRequest) -> ProviderStream {
        self.requests.lock().unwrap().push(request);
        let events = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| vec![text("没有更多脚本"), done("stop")]);
        Box::pin(futures_util::stream::iter(events))
    }
}

fn text(value: &str) -> StreamEvent {
    StreamEvent::TextDelta(value.to_string())
}

fn usage(input: u64, output: u64) -> StreamEvent {
    StreamEvent::Usage {
        input_tokens: input,
        output_tokens: output,
        cached_input_tokens: 0,
        cache_creation_input_tokens: 0,
    }
}

fn done(reason: &str) -> StreamEvent {
    StreamEvent::Done {
        stop_reason: Some(reason.to_string()),
    }
}

fn tool_call(index: usize, id: &str, name: &str, arguments: serde_json::Value) -> StreamEvent {
    StreamEvent::ToolCallComplete {
        index,
        id: id.to_string(),
        name: name.to_string(),
        arguments: arguments.to_string(),
    }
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

fn setup_repo() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    assert!(git(repo, &["init", "-b", "main"]).status.success());
    git_ok(repo, &["config", "user.name", "Test"]);
    git_ok(repo, &["config", "user.email", "test@example.com"]);
    git_ok(repo, &["config", "core.autocrlf", "false"]);
    git_ok(repo, &["config", "commit.gpgsign", "false"]);
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::write(repo.join("README.md"), "# Demo\n").unwrap();
    fs::write(repo.join("src/main.rs"), "fn main() {}\n").unwrap();
    git_ok(repo, &["add", "-A"]);
    git_ok(repo, &["commit", "-m", "init"]);
    let head = git_ok(repo, &["rev-parse", "HEAD"]);
    (dir, head)
}

fn task(id: &str, title: &str, deps: &[&str], kind: TaskKind) -> Task {
    let mut item = Task::new(id, title, format!("完成 {title}"));
    item.kind = kind;
    item.acceptance_criteria = vec![format!("{title} 可验证")];
    item.depends_on = deps.iter().map(|dep| dep.to_string()).collect();
    item
}

fn plan_with(tasks: Vec<Task>) -> Plan {
    Plan {
        goal: "恢复测试".into(),
        tasks,
        notes: String::new(),
        metadata: PlanMetadata {
            planner: "test".into(),
            raw_attempts: 1,
            ..PlanMetadata::default()
        },
    }
}

fn base_meta(repo: &Path, head: &str, run_id: &str, max_attempts: u32) -> RunMeta {
    let now = format_utc(0);
    RunMeta {
        run_id: run_id.to_string(),
        goal: "恢复测试".into(),
        repo_root: repo.to_string_lossy().into_owned(),
        base_commit: head.to_string(),
        current_branch: "main".into(),
        working_tree_dirty: false,
        provider: "openai".into(),
        model: "mock-worker".into(),
        agents: 1,
        max_attempts,
        created_at: now.clone(),
        updated_at: now,
    }
}

fn base_budget(max_total_tokens: u64, max_attempts: u32) -> RunBudget {
    RunBudget {
        max_total_tokens,
        max_tokens_per_task: 100_000,
        max_wall_secs: 1800,
        max_task_secs: 600,
        max_agents: 1,
        max_attempts,
        ..RunBudget::default()
    }
}

fn snapshot_from_info(
    task: &Task,
    lease: &qihive::cluster::WorktreeLease,
    info: &qihive::cluster::SnapshotInfo,
    status: TaskStatus,
) -> TaskSnapshot {
    TaskSnapshot {
        task_id: task.id.clone(),
        title: task.title.clone(),
        status,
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
        tokens_used: 0,
        turns_used: 0,
        last_verification: None,
        error: None,
        updated_at: format_utc(0),
        context_checkpoints: Vec::new(),
        output_count: 0,
        model_fallbacks: Vec::new(),
        scope_leases: Vec::new(),
    }
}

fn lock_store(store: &Arc<Mutex<RunStore>>) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn create_persisted_run(
    home: &Path,
    meta: RunMeta,
    plan: &Plan,
    budget: RunBudget,
    snapshots: &[TaskSnapshot],
    status: RunStatus,
    total_tokens: u64,
) -> (Arc<Mutex<RunStore>>, Arc<ClusterEventBus>) {
    let mut run_snapshot = RunSnapshot::new(meta);
    run_snapshot.status = status;
    run_snapshot.total_tokens = total_tokens;
    run_snapshot.budget = budget;
    run_snapshot.started_at_unix = Some(qihive::util::now_unix());
    let store = Arc::new(Mutex::new(RunStore::create(home, &run_snapshot).unwrap()));
    {
        let guard = lock_store(&store);
        guard.save_plan(plan).unwrap();
        for snapshot in snapshots {
            guard.save_task(snapshot).unwrap();
        }
    }
    let bus = shared_bus(store.clone());
    (store, bus)
}

fn build_resume_scheduler(
    home: &Path,
    store: Arc<Mutex<RunStore>>,
    bus: Arc<ClusterEventBus>,
    ledger: Arc<BudgetLedger>,
    provider: Arc<ScriptedProvider>,
    budget: &RunBudget,
    keep_worktrees: bool,
) -> DagScheduler {
    let worker = WorkerEngine::new(
        provider,
        Arc::new(ToolRegistry::coding_default()),
        home.to_path_buf(),
        "openai",
        "mock-worker",
        "你是测试 Worker，请在独立 worktree 内完成子任务。",
        8,
        budget.max_tokens_per_task,
        1024,
    )
    .with_budget(ledger.clone());
    let worktrees: Arc<dyn WorktreeManager> = Arc::new(GitWorktreeManager::new(home));
    DagScheduler::new(worker, worktrees, store, bus, ledger, keep_worktrees)
        .with_verifier(Arc::new(CompositeVerifier::new(VerifyMode::Auto)))
}

#[tokio::test]
async fn test_resume_completed_not_rerun_running_wips_and_budget_not_reset() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let plan = plan_with(vec![
        task("t1", "已完成任务", &[], TaskKind::Implement),
        task("t2", "中断任务", &[], TaskKind::Implement),
    ]);
    let budget = base_budget(1000, 2);
    let meta = base_meta(repo, &head, "run-resume-1", 2);

    // t1：带有真实分支与已清理 worktree 的 Completed 快照
    let t1 = plan.task("t1").unwrap();
    let lease1 = manager.prepare(&meta, t1, &[]).unwrap();
    fs::write(lease1.path.join("done.txt"), "completed").unwrap();
    let info1 = manager
        .snapshot(&lease1, "qihive(t1): attempt 1 - 已完成任务")
        .unwrap();
    manager
        .cleanup(&lease1, qihive::cluster::CleanupPolicy::Remove)
        .unwrap();
    let mut snap1 = snapshot_from_info(t1, &lease1, &info1, TaskStatus::Completed);
    snap1.tokens_used = 20;
    snap1.turns_used = 2;

    // t2：Running 状态，worktree 中保留未提交 WIP
    let t2 = plan.task("t2").unwrap();
    let lease2 = manager.prepare(&meta, t2, &[]).unwrap();
    fs::write(lease2.path.join("wip.txt"), "partial-work").unwrap();
    let snap2 = TaskSnapshot {
        task_id: "t2".into(),
        title: "中断任务".into(),
        status: TaskStatus::Running,
        attempt: 1,
        max_attempts: 2,
        branch: Some(lease2.branch.clone()),
        worktree: Some(lease2.path.to_string_lossy().into_owned()),
        base_commit: Some(lease2.base_commit.clone()),
        run_base_commit: Some(lease2.run_base_commit.clone()),
        worktree_removed: false,
        commits: Vec::new(),
        session_id: None,
        tokens_used: 10,
        turns_used: 1,
        last_verification: None,
        error: None,
        updated_at: format_utc(0),
        context_checkpoints: Vec::new(),
        output_count: 0,
        model_fallbacks: Vec::new(),
        scope_leases: Vec::new(),
    };

    let (store, bus) = create_persisted_run(
        home.path(),
        meta.clone(),
        &plan,
        budget.clone(),
        &[snap1, snap2],
        RunStatus::Running,
        0,
    );
    // 已消耗预算通过持久化的 BudgetUpdated 事件恢复，不因 resume 清零
    bus.emit(ClusterEvent::BudgetUpdated {
        spent_total_tokens: 50,
        limit_total_tokens: 1000,
        spent_task_tokens: 10,
        limit_task_tokens: 100_000,
        ratio: 0.05,
    })
    .unwrap();
    let (run_tokens, task_tokens, planner, verifier) = {
        let guard = lock_store(&store);
        reconstruct_budget_inputs(&guard, &plan).unwrap()
    };
    assert_eq!(run_tokens, 50);
    assert_eq!(task_tokens.get("t1"), Some(&20));
    assert_eq!(task_tokens.get("t2"), Some(&10));
    let ledger = Arc::new(BudgetLedger::restore(
        budget.clone(),
        run_tokens,
        task_tokens,
        planner,
        verifier,
    ));
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_t2",
                "write_file",
                json!({"path": "t2.txt", "content": "final"}),
            ),
            usage(6, 2),
            done("tool_calls"),
        ],
        vec![text("恢复后完成"), usage(3, 1), done("stop")],
    ]));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus.clone(),
        ledger.clone(),
        provider.clone(),
        &budget,
        false,
    );
    let summary = scheduler
        .resume(meta, plan.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.total_tokens, 62, "恢复前 50 + 本次新增 12");
    let t1_summary = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t1")
        .unwrap();
    let t2_summary = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t2")
        .unwrap();
    assert_eq!(t1_summary.status, TaskStatus::Completed);
    assert_eq!(t1_summary.attempts, 1, "已完成任务不能重跑或增加尝试次数");
    assert_eq!(t2_summary.status, TaskStatus::Completed);
    assert_eq!(t2_summary.attempts, 2);
    assert_eq!(
        provider.request_count(),
        2,
        "只应为未完成的任务 t2 调用模型"
    );
    let request_text = provider.requests()[0]
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(request_text.contains("上次运行被中断"));
    assert!(request_text.contains("WIP"));

    // t2 分支包含 interrupted WIP 提交与第 2 次成功快照
    let branch = "qihive/run-resume-1/t2";
    let log = git_ok(repo, &["log", "--format=%s", branch]);
    assert!(log.contains("attempt 1 (interrupted)"), "提交历史：{log}");
    assert!(log.contains("attempt 2 - 中断任务"), "提交历史：{log}");
    assert_eq!(
        git_ok(repo, &["show", &format!("{branch}:wip.txt")]),
        "partial-work"
    );
    assert_eq!(
        git_ok(repo, &["show", &format!("{branch}:t2.txt")]),
        "final"
    );
    assert!(
        git_ok(repo, &["log", "--format=%s", "qihive/run-resume-1/t1"])
            .contains("attempt 1 - 已完成任务")
    );
    let t1_snapshot = lock_store(&store).load_task("t1").unwrap().unwrap();
    assert_eq!(t1_snapshot.status, TaskStatus::Completed);
    assert_eq!(t1_snapshot.attempt, 1);
    let t2_snapshot = lock_store(&store).load_task("t2").unwrap().unwrap();
    assert_eq!(t2_snapshot.status, TaskStatus::Completed);
    assert_eq!(t2_snapshot.commits.len(), 2);
    // 事件 seq 在已有日志后继续单调递增
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.windows(2).all(|pair| pair[1].seq > pair[0].seq));
    assert_eq!(events[0].seq, 1);
    assert!(lock_store(&store).load_run().unwrap().total_tokens == 62);
}

#[tokio::test]
async fn test_resume_verifying_reruns_verification_without_new_worker_attempt() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let mut verify_task = task("t1", "待校验任务", &[], TaskKind::Implement);
    verify_task.verify_commands = vec!["git grep -q READY -- status.txt".to_string()];
    verify_task.max_attempts = Some(2);
    let plan = plan_with(vec![verify_task.clone()]);
    let budget = base_budget(1000, 2);
    let meta = base_meta(repo, &head, "run-resume-verify-1", 2);
    let lease = manager.prepare(&meta, &verify_task, &[]).unwrap();
    fs::write(lease.path.join("status.txt"), "READY\n").unwrap();
    let info = manager
        .snapshot(&lease, "qihive(t1): attempt 1 - 待校验任务")
        .unwrap();
    let mut snapshot = snapshot_from_info(&verify_task, &lease, &info, TaskStatus::Verifying);
    snapshot.tokens_used = 15;
    snapshot.turns_used = 2;
    let (store, bus) = create_persisted_run(
        home.path(),
        meta.clone(),
        &plan,
        budget.clone(),
        &[snapshot],
        RunStatus::Running,
        15,
    );
    assert!(lock_store(&store)
        .load_verification("t1", 1)
        .unwrap()
        .is_none());
    let ledger = Arc::new(BudgetLedger::restore(
        budget.clone(),
        15,
        Default::default(),
        0,
        0,
    ));
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus.clone(),
        ledger,
        provider.clone(),
        &budget,
        false,
    );
    let summary = scheduler
        .resume(meta, plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Completed);
    assert_eq!(t1.attempts, 1, "重跑校验不应消耗新的 Worker 尝试");
    assert_eq!(
        provider.request_count(),
        0,
        "Verifying 恢复不应调用 Worker 模型"
    );
    let verification = lock_store(&store)
        .load_verification("t1", 1)
        .unwrap()
        .expect("应重新落盘校验结果");
    assert!(verification.ok());
    assert_eq!(verification.verdict, Verdict::Passed);
    assert_eq!(verification.verifier, "command");
    assert!(verification
        .checks
        .iter()
        .any(|check| check.name == "command:git grep -q READY -- status.txt" && check.passed));
    assert!(branch_exists(repo, "qihive/run-resume-verify-1/t1"));
    assert!(!home
        .path()
        .join("worktrees/run-resume-verify-1/t1")
        .exists());
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-resume-verify-1/t1:status.txt"]),
        "READY"
    );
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

#[tokio::test]
async fn test_resume_recovers_missing_worktree_from_branch_and_emits_reconcile_warning() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let plan = plan_with(vec![task("t1", "分支恢复任务", &[], TaskKind::Implement)]);
    let budget = base_budget(1000, 2);
    let meta = base_meta(repo, &head, "run-resume-recover-1", 2);
    let t1 = plan.task("t1").unwrap();
    let lease = manager.prepare(&meta, t1, &[]).unwrap();
    fs::write(lease.path.join("base.txt"), "from-branch").unwrap();
    let info = manager
        .snapshot(&lease, "qihive(t1): attempt 1 - 分支恢复任务")
        .unwrap();
    manager
        .cleanup(&lease, qihive::cluster::CleanupPolicy::Remove)
        .unwrap();
    let snapshot = snapshot_from_info(t1, &lease, &info, TaskStatus::Running);
    assert!(branch_exists(repo, &lease.branch));
    assert!(!lease.path.exists());
    let (store, bus) = create_persisted_run(
        home.path(),
        meta.clone(),
        &plan,
        budget.clone(),
        &[snapshot],
        RunStatus::Running,
        0,
    );
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "extra.txt", "content": "updated"}),
            ),
            usage(5, 2),
            done("tool_calls"),
        ],
        vec![text("分支恢复后完成"), usage(2, 1), done("stop")],
    ]));
    let ledger = Arc::new(BudgetLedger::restore(
        budget.clone(),
        0,
        Default::default(),
        0,
        0,
    ));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus.clone(),
        ledger,
        provider.clone(),
        &budget,
        false,
    );
    let summary = scheduler
        .resume(meta, plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks[0].attempts, 2);
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::Error { code, message, .. }
            if code == "worktree_reconcile_warning" && message.contains("缺失")
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            to: TaskStatus::Completed,
            ..
        }
    )));
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-resume-recover-1/t1:base.txt"]),
        "from-branch"
    );
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-resume-recover-1/t1:extra.txt"]),
        "updated"
    );
}

#[allow(clippy::type_complexity)]
fn create_budget_paused_run(
    repo: &Path,
    head: &str,
    home: &Path,
    run_id: &str,
) -> (
    Arc<Mutex<RunStore>>,
    Arc<ClusterEventBus>,
    Plan,
    RunMeta,
    RunBudget,
    TaskSnapshot,
    Arc<BudgetLedger>,
) {
    let plan = plan_with(vec![task("t1", "等待恢复的任务", &[], TaskKind::Docs)]);
    let budget = base_budget(100, 1);
    let meta = base_meta(repo, head, run_id, 1);
    let snapshot = TaskSnapshot {
        task_id: "t1".into(),
        title: "等待恢复的任务".into(),
        status: TaskStatus::Cancelled,
        attempt: 0,
        max_attempts: 1,
        branch: None,
        worktree: None,
        base_commit: None,
        run_base_commit: Some(head.to_string()),
        worktree_removed: false,
        commits: Vec::new(),
        session_id: None,
        tokens_used: 0,
        turns_used: 0,
        last_verification: None,
        error: None,
        updated_at: format_utc(0),
        context_checkpoints: Vec::new(),
        output_count: 0,
        model_fallbacks: Vec::new(),
        scope_leases: Vec::new(),
    };
    let (store, bus) = create_persisted_run(
        home,
        meta.clone(),
        &plan,
        budget.clone(),
        std::slice::from_ref(&snapshot),
        RunStatus::BudgetExhausted,
        92,
    );
    bus.emit(ClusterEvent::BudgetUpdated {
        spent_total_tokens: 92,
        limit_total_tokens: 100,
        spent_task_tokens: 0,
        limit_task_tokens: 100_000,
        ratio: 0.92,
    })
    .unwrap();
    let (run_tokens, task_tokens, planner, verifier) = {
        let guard = lock_store(&store);
        reconstruct_budget_inputs(&guard, &plan).unwrap()
    };
    assert_eq!(run_tokens, 92);
    let ledger = Arc::new(BudgetLedger::restore(
        budget.clone(),
        run_tokens,
        task_tokens,
        planner,
        verifier,
    ));
    (store, bus, plan, meta, budget, snapshot, ledger)
}

#[tokio::test]
async fn test_resume_at_90_percent_without_extend_stays_paused() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let (store, bus, plan, meta, budget, _snap, ledger) =
        create_budget_paused_run(repo, &head, home.path(), "run-pocket-90-1");
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        text("不应执行"),
        done("stop"),
    ]]));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus,
        ledger.clone(),
        provider.clone(),
        &budget,
        false,
    );
    let summary = scheduler
        .resume(meta, plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::BudgetExhausted);
    assert_eq!(summary.tasks[0].status, TaskStatus::Cancelled);
    assert_eq!(provider.request_count(), 0, "90% 软限制下不应派发新任务");
    assert_eq!(summary.total_tokens, 92, "恢复预算不清零");
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::RunCancelling { reason } if reason.contains("90%")
    )));
}

#[tokio::test]
async fn test_resume_with_extend_budget_continues_and_keeps_usage() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let (store, bus, plan, meta, budget, _snap, ledger) =
        create_budget_paused_run(repo, &head, home.path(), "run-pocket-90-2");
    // --extend-budget 显式追加 100 token（恢复时 total=200，已用 92 -> 46%）
    ledger.extend_run_budget(100);
    let mut effective = budget.clone();
    effective.max_total_tokens = ledger.run_limit();
    assert_eq!(effective.max_total_tokens, 200);
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        text("扩展预算后完成"),
        usage(4, 4),
        done("stop"),
    ]]));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus,
        ledger.clone(),
        provider.clone(),
        &effective,
        false,
    );
    let summary = scheduler
        .resume(meta, plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks[0].status, TaskStatus::Completed);
    assert_eq!(summary.tasks[0].attempts, 1);
    assert_eq!(provider.request_count(), 1);
    assert_eq!(summary.total_tokens, 100, "恢复前 92 + 本次新增 8");
    let run_snapshot = lock_store(&store).load_run().unwrap();
    assert_eq!(run_snapshot.total_tokens, 100);
    assert_eq!(run_snapshot.budget.max_total_tokens, 200);
    assert_eq!(run_snapshot.status, RunStatus::Completed);
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.windows(2).all(|pair| pair[1].seq > pair[0].seq));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::VerificationFinished { result, .. } if result.ok() && result.degraded
    )));
}

fn sample_failed_verification(attempt: u32, feedback: &str) -> VerificationResult {
    VerificationResult {
        task_id: "t1".into(),
        attempt,
        verifier: "command".into(),
        verdict: Verdict::Failed,
        passed: false,
        score: None,
        summary: "校验命令未通过".into(),
        checks: vec![CheckResult {
            name: "command:git grep -q FIXED -- fix.txt".into(),
            passed: false,
            exit_code: Some(1),
            duration_ms: 5,
            output_excerpt: "退出码: 1".into(),
            truncated: false,
        }],
        issues: vec![Issue {
            severity: IssueSeverity::Error,
            message: "校验命令失败".into(),
            file: None,
            line: None,
            suggestion: Some("修复 fix.txt".into()),
        }],
        feedback: Some(feedback.to_string()),
        degraded: false,
        degraded_reason: None,
        unverified: false,
        commit_sha: Some("abc".into()),
        diff_sha256: Some("def".into()),
        duration_ms: 10,
    }
}

#[tokio::test]
async fn test_resume_reworking_uses_last_verification_feedback_for_next_attempt() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let plan = plan_with(vec![task("t1", "返工恢复任务", &[], TaskKind::Implement)]);
    let budget = base_budget(1000, 3);
    let meta = base_meta(repo, &head, "run-resume-rework-1", 3);
    let t1 = plan.task("t1").unwrap();
    let lease = manager.prepare(&meta, t1, &[]).unwrap();
    fs::write(lease.path.join("fix.txt"), "BROKEN\n").unwrap();
    let info = manager
        .snapshot(&lease, "qihive(t1): attempt 1 - 返工恢复任务")
        .unwrap();
    let failed = sample_failed_verification(1, "请按反馈修复 fix.txt 并重新提交");
    let mut snapshot = snapshot_from_info(t1, &lease, &info, TaskStatus::Reworking);
    snapshot.max_attempts = 3;
    snapshot.last_verification = Some(failed.clone());
    let (store, bus) = create_persisted_run(
        home.path(),
        meta.clone(),
        &plan,
        budget.clone(),
        &[snapshot],
        RunStatus::Running,
        20,
    );
    {
        let guard = lock_store(&store);
        guard.save_verification(&failed).unwrap();
    }
    let ledger = Arc::new(BudgetLedger::restore(
        budget.clone(),
        20,
        Default::default(),
        0,
        0,
    ));
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_fix",
                "write_file",
                json!({"path": "fix.txt", "content": "FIXED\n"}),
            ),
            usage(5, 2),
            done("tool_calls"),
        ],
        vec![text("已按反馈修复"), usage(2, 1), done("stop")],
    ]));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus,
        ledger,
        provider.clone(),
        &budget,
        false,
    );
    let summary = scheduler
        .resume(meta, plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks[0].attempts, 2);
    assert_eq!(provider.request_count(), 2);
    let prompt = provider.requests()[0]
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(prompt.contains("返工反馈"), "{prompt}");
    assert!(
        prompt.contains("请按反馈修复 fix.txt 并重新提交"),
        "{prompt}"
    );
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-resume-rework-1/t1:fix.txt"]),
        "FIXED"
    );
    let task_snapshot = lock_store(&store).load_task("t1").unwrap().unwrap();
    assert_eq!(task_snapshot.status, TaskStatus::Completed);
    assert_eq!(task_snapshot.commits.len(), 2);
}

#[tokio::test]
async fn test_resume_verifying_with_complete_passed_result_completes_without_rerun() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let manager = GitWorktreeManager::new(home.path());
    let mut verify_task = task("t1", "已校验任务", &[], TaskKind::Implement);
    verify_task.verify_commands = vec!["git grep -q READY -- status.txt".to_string()];
    verify_task.max_attempts = Some(2);
    let plan = plan_with(vec![verify_task.clone()]);
    let budget = base_budget(1000, 2);
    let meta = base_meta(repo, &head, "run-resume-verify-done-1", 2);
    let lease = manager.prepare(&meta, &verify_task, &[]).unwrap();
    fs::write(lease.path.join("status.txt"), "READY\n").unwrap();
    let info = manager
        .snapshot(&lease, "qihive(t1): attempt 1 - 已校验任务")
        .unwrap();
    let passed = VerificationResult {
        task_id: "t1".into(),
        attempt: 1,
        verifier: "command".into(),
        verdict: Verdict::Passed,
        passed: true,
        score: None,
        summary: "已完成校验".into(),
        checks: Vec::new(),
        issues: Vec::new(),
        feedback: None,
        degraded: false,
        degraded_reason: None,
        unverified: false,
        commit_sha: info.commit_sha.clone(),
        diff_sha256: Some(info.diff_sha256.clone()),
        duration_ms: 999,
    };
    let mut snapshot = snapshot_from_info(&verify_task, &lease, &info, TaskStatus::Verifying);
    snapshot.last_verification = Some(passed.clone());
    let (store, bus) = create_persisted_run(
        home.path(),
        meta.clone(),
        &plan,
        budget.clone(),
        &[snapshot],
        RunStatus::Running,
        20,
    );
    {
        let guard = lock_store(&store);
        guard.save_verification(&passed).unwrap();
    }
    let before_events = lock_store(&store).read_events().unwrap().len();
    let ledger = Arc::new(BudgetLedger::restore(
        budget.clone(),
        20,
        Default::default(),
        0,
        0,
    ));
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let scheduler = build_resume_scheduler(
        home.path(),
        store.clone(),
        bus,
        ledger,
        provider.clone(),
        &budget,
        false,
    );
    let summary = scheduler
        .resume(meta, plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks[0].attempts, 1);
    assert_eq!(provider.request_count(), 0);
    let stored = lock_store(&store)
        .load_verification("t1", 1)
        .unwrap()
        .unwrap();
    assert_eq!(stored.duration_ms, 999, "已有完整通过结果不应被重跑覆盖");
    let events = lock_store(&store).read_events().unwrap();
    let after = &events[before_events..];
    assert!(!after.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::VerificationStarted { .. } | ClusterEvent::VerificationFinished { .. }
    )));
    assert!(after.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            to: TaskStatus::Completed,
            ..
        }
    )));
}
