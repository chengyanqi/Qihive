//! M1.1 / M1.2 调度闭环集成测试：
//! 真实 git 仓库 + 真实 worktree/RunStore/EventBus + 脚本化/门控 mock Provider。
//! 覆盖单任务与依赖链、多 Worker 并发上限、写范围串行化、失败重试、鉴权失败、
//! 预算 70%/90%/100%、墙钟超时与 Planner 观察者持久化/预算记账。

use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use qihive::cluster::{
    shared_bus, BudgetLedger, BusPlannerObserver, ClusterEvent, CompositeVerifier, DagScheduler,
    GitWorktreeManager, LlmPlanner, LlmVerifier, Plan, PlanInput, PlanMetadata, Planner,
    PlannerFallback, PlannerOptions, RunBudget, RunMeta, RunSnapshot, RunStatus, RunStore,
    SequencedClusterEvent, SharedRunStore, Task, TaskKind, TaskStatus, Verdict, Verifier,
    VerifyMode, VerifySettings, WorkerEngine, WorktreeManager,
};
use qihive::provider::{ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent};
use qihive::tools::ToolRegistry;
use qihive::util::format_utc;
use serde_json::{json, Value};
use tokio::sync::{broadcast, Notify, Semaphore};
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

fn tool_call(index: usize, id: &str, name: &str, arguments: Value) -> StreamEvent {
    StreamEvent::ToolCallComplete {
        index,
        id: id.to_string(),
        name: name.to_string(),
        arguments: arguments.to_string(),
    }
}

fn error_event(message: &str) -> StreamEvent {
    StreamEvent::Error {
        message: message.to_string(),
        retryable: false,
        error_class: None,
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
    fs::write(repo.join("README.md"), "# Demo\n原始内容\n").unwrap();
    fs::write(repo.join("src/main.rs"), "fn main() {}\n").unwrap();
    git_ok(repo, &["add", "-A"]);
    git_ok(repo, &["commit", "-m", "init"]);
    let head = git_ok(repo, &["rev-parse", "HEAD"]);
    (dir, head)
}

fn plan_with(tasks: Vec<Task>) -> Plan {
    Plan {
        goal: "测试集群任务".into(),
        tasks,
        notes: String::new(),
        metadata: PlanMetadata {
            planner: "test".into(),
            raw_attempts: 1,
            ..PlanMetadata::default()
        },
    }
}

fn task(id: &str, title: &str, deps: &[&str]) -> Task {
    let mut task = Task::new(id, title, format!("完成 {title}"));
    task.acceptance_criteria = vec![format!("{title} 可验证")];
    task.depends_on = deps.iter().map(|dep| dep.to_string()).collect();
    task
}

fn lock_store(store: &SharedRunStore) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct Harness {
    scheduler: DagScheduler,
    run: RunMeta,
    store: SharedRunStore,
    ledger: Arc<BudgetLedger>,
    receiver: broadcast::Receiver<Arc<SequencedClusterEvent>>,
}

fn build_harness(
    repo: &Path,
    home: &Path,
    head: &str,
    run_id: &str,
    plan: &Plan,
    provider: Arc<dyn Provider>,
    keep_worktrees: bool,
) -> Harness {
    build_harness_with(
        repo,
        home,
        head,
        run_id,
        plan,
        provider,
        keep_worktrees,
        1,
        RunBudget::default(),
    )
}

#[allow(clippy::too_many_arguments)]
fn build_harness_with(
    repo: &Path,
    home: &Path,
    head: &str,
    run_id: &str,
    plan: &Plan,
    provider: Arc<dyn Provider>,
    keep_worktrees: bool,
    agents: u32,
    budget: RunBudget,
) -> Harness {
    build_harness_custom(
        repo,
        home,
        head,
        run_id,
        plan,
        provider,
        keep_worktrees,
        agents,
        budget,
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_harness_custom(
    repo: &Path,
    home: &Path,
    head: &str,
    run_id: &str,
    plan: &Plan,
    provider: Arc<dyn Provider>,
    keep_worktrees: bool,
    agents: u32,
    budget: RunBudget,
    verifier: Option<Arc<dyn Verifier>>,
    verify_settings: Option<VerifySettings>,
) -> Harness {
    let now = format_utc(0);
    let run = RunMeta {
        run_id: run_id.to_string(),
        goal: plan.goal.clone(),
        repo_root: repo.to_string_lossy().into_owned(),
        base_commit: head.to_string(),
        current_branch: "main".to_string(),
        working_tree_dirty: false,
        provider: "openai".to_string(),
        model: "mock-worker".to_string(),
        agents,
        max_attempts: budget.max_attempts,
        created_at: now.clone(),
        updated_at: now,
    };
    let store = Arc::new(Mutex::new(
        RunStore::create(home, &RunSnapshot::new(run.clone())).unwrap(),
    ));
    lock_store(&store).save_plan(plan).unwrap();
    let bus = shared_bus(store.clone());
    let receiver = bus.subscribe();
    let ledger = Arc::new(BudgetLedger::new(budget.clone()));
    let worker = WorkerEngine::new(
        provider.clone(),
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
    let mut scheduler = DagScheduler::new(
        worker,
        worktrees,
        store.clone(),
        bus.clone(),
        ledger.clone(),
        keep_worktrees,
    );
    if let Some(verifier) = verifier {
        scheduler = scheduler.with_verifier(verifier);
    }
    if let Some(settings) = verify_settings {
        scheduler = scheduler.with_verify_settings(settings);
    }
    Harness {
        scheduler,
        run,
        store,
        ledger,
        receiver,
    }
}

fn drain_broadcast(
    receiver: &mut broadcast::Receiver<Arc<SequencedClusterEvent>>,
) -> Vec<Arc<SequencedClusterEvent>> {
    let mut events = Vec::new();
    loop {
        match receiver.try_recv() {
            Ok(event) => events.push(event),
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                panic!("广播事件丢失 {skipped} 条");
            }
            Err(_) => break,
        }
    }
    events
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
async fn test_scheduler_single_task_full_flow_and_artifacts() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![task("t1", "创建结果文件", &[])]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            text("我来创建结果文件"),
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "result.txt", "content": "hello qihive"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("结果文件已创建"), usage(20, 6), done("stop")],
    ]));
    let mut harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-single-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks.len(), 1);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.task_id, "t1");
    assert_eq!(t1.status, TaskStatus::Completed);
    assert_eq!(t1.attempts, 1);
    assert_eq!(t1.tokens_used, 41);
    assert_eq!(t1.turns_used, 2);
    let commit = t1.commit_sha.clone().expect("应产生快照提交");
    let branch = "qihive/run-single-1/t1";
    assert_eq!(t1.branch.as_deref(), Some(branch));
    let verification = t1.verification.as_ref().expect("应写入校验结果");
    assert!(verification.passed);
    assert!(verification.degraded);
    assert_eq!(verification.verifier, "static");
    assert!(verification.summary.contains("静态检查"));
    assert!(verification
        .checks
        .iter()
        .any(|check| check.name == "static:diff_check" && check.passed));
    assert!(verification
        .checks
        .iter()
        .any(|check| check.name == "static:conflict_markers" && check.passed));
    assert!(verification.commit_sha.as_deref().is_some());
    assert!(verification.diff_sha256.as_deref().is_some());
    assert!(t1.error.is_none());
    assert_eq!(provider.request_count(), 2);

    // 主工作区完全不受影响，分支与提交存在
    assert!(!repo.join("result.txt").exists());
    assert_eq!(git_ok(repo, &["status", "--porcelain"]), "");
    assert_eq!(git_ok(repo, &["rev-parse", "--abbrev-ref", "HEAD"]), "main");
    assert!(branch_exists(repo, branch));
    assert_eq!(
        git_ok(repo, &["show", &format!("{branch}:result.txt")]),
        "hello qihive"
    );
    assert_eq!(
        git_ok(repo, &["log", "-1", "--format=%s", branch]),
        "qihive(t1): attempt 1 - 创建结果文件"
    );
    assert_eq!(commit, git_ok(repo, &["rev-parse", branch]));

    // worktree 默认清理，分支保留
    let worktree_path = home
        .path()
        .join("worktrees")
        .join("run-single-1")
        .join("t1");
    assert!(!worktree_path.exists());

    // RunStore 产物
    let run_snapshot = lock_store(&harness.store).load_run().unwrap();
    assert_eq!(run_snapshot.status, RunStatus::Completed);
    assert_eq!(run_snapshot.total_tokens, 41);
    assert_eq!(run_snapshot.total_turns, 2);
    assert_eq!(lock_store(&harness.store).load_plan().unwrap(), plan);
    let task_snapshot = lock_store(&harness.store).load_task("t1").unwrap().unwrap();
    assert_eq!(task_snapshot.status, TaskStatus::Completed);
    assert!(task_snapshot.worktree_removed);
    assert_eq!(task_snapshot.commits.len(), 1);
    assert_eq!(
        task_snapshot.commits[0].commit_sha.as_deref(),
        Some(commit.as_str())
    );
    let session_id = task_snapshot
        .session_id
        .clone()
        .expect("应记录 Worker 会话");
    assert!(home
        .path()
        .join("sessions")
        .join(&session_id)
        .join("events.jsonl")
        .is_file());
    let verification_file = home
        .path()
        .join("runs")
        .join("run-single-1")
        .join("tasks")
        .join("t1")
        .join("verifications")
        .join("attempt-1.json");
    assert!(verification_file.is_file());
    assert_eq!(
        lock_store(&harness.store)
            .load_verification("t1", 1)
            .unwrap()
            .unwrap(),
        *verification
    );
    let patch_path = home
        .path()
        .join("runs")
        .join("run-single-1")
        .join("patches")
        .join("t1.diff");
    let patch = fs::read_to_string(&patch_path).unwrap();
    assert!(patch.contains("result.txt"));
    assert!(patch.contains("hello qihive"));
    let report = fs::read_to_string(harness.store.lock().unwrap().report_path()).unwrap();
    assert!(report.contains("创建结果文件"));
    assert!(report.contains(branch));
    assert!(report.contains("degraded"));
    assert!(report.contains("不自动合并"));
    assert_eq!(lock_store(&harness.store).load_summary().unwrap(), summary);

    // 广播事件与持久化事件一致，序号单调
    let broadcasted = drain_broadcast(&mut harness.receiver);
    let persisted = lock_store(&harness.store).read_events().unwrap();
    assert_eq!(broadcasted.len(), persisted.len());
    assert_eq!(
        broadcasted
            .iter()
            .map(|event| event.seq)
            .collect::<Vec<_>>(),
        persisted.iter().map(|event| event.seq).collect::<Vec<_>>()
    );
    assert!(persisted.windows(2).all(|pair| pair[1].seq > pair[0].seq));
    assert!(persisted
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::TaskReady { .. })));
    assert!(persisted
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::WorktreeCreated { branch, .. } if branch == "qihive/run-single-1/t1")));
    assert!(persisted
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::WorkerStarted { .. })));
    assert!(persisted.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::WorkerFinished {
            commit_sha: Some(_),
            ..
        }
    )));
    assert!(persisted
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::VerificationFinished { .. })));
    assert!(persisted.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::WorktreeRemoved {
            branch_kept: true,
            ..
        }
    )));
    assert!(matches!(
        persisted.last().map(|event| &event.event),
        Some(ClusterEvent::RunFinished { summary }) if summary.status == RunStatus::Completed
    ));
}

#[tokio::test]
async fn test_scheduler_sequential_dependency_uses_dependency_baseline() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut t1_task = task("t1", "创建基础文件", &[]);
    t1_task.write_scope = vec!["t1.txt".into()];
    let mut t2_task = task("t2", "基于上游修改", &["t1"]);
    t2_task.write_scope = vec!["t1.txt".into(), "t2.txt".into()];
    let plan = plan_with(vec![t1_task, t2_task]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "t1.txt", "content": "from-t1\n"}),
            ),
            done("tool_calls"),
        ],
        vec![text("t1 完成"), done("stop")],
        vec![
            tool_call(
                0,
                "call_2",
                "edit_file",
                json!({"path": "t1.txt", "old_string": "from-t1", "new_string": "edited-by-t2"}),
            ),
            tool_call(
                1,
                "call_3",
                "write_file",
                json!({"path": "t2.txt", "content": "from-t2\n"}),
            ),
            done("tool_calls"),
        ],
        vec![text("t2 完成"), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-chain-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks.len(), 2);
    assert!(summary
        .tasks
        .iter()
        .all(|task| task.status == TaskStatus::Completed));
    let t1_commit = summary.tasks[0].commit_sha.clone().unwrap();
    let t2_commit = summary.tasks[1].commit_sha.clone().unwrap();
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-chain-1/t1:t1.txt"]),
        "from-t1"
    );
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-chain-1/t2:t1.txt"]),
        "edited-by-t2"
    );
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-chain-1/t2:t2.txt"]),
        "from-t2"
    );
    let t2_snapshot = lock_store(&harness.store).load_task("t2").unwrap().unwrap();
    assert_eq!(t2_snapshot.base_commit.as_deref(), Some(t1_commit.as_str()));
    assert_eq!(t2_snapshot.commits.len(), 1);
    assert_eq!(
        t2_snapshot.commits[0].commit_sha.as_deref(),
        Some(t2_commit.as_str())
    );
    assert!(!repo.join("t1.txt").exists());
    assert!(!repo.join("t2.txt").exists());
    // t2 补丁应只包含相对其依赖基线的改动
    let t2_patch = fs::read_to_string(
        home.path()
            .join("runs")
            .join("run-chain-1")
            .join("patches")
            .join("t2.diff"),
    )
    .unwrap();
    assert!(t2_patch.contains("edited-by-t2"));
    assert!(t2_patch.contains("t2.txt"));
    assert!(!t2_patch.contains("+from-t1"));
    // 依赖就绪事件在 t1 完成后出现
    let events = lock_store(&harness.store).read_events().unwrap();
    let t2_ready_seq = events
        .iter()
        .find_map(|event| match &event.event {
            ClusterEvent::TaskReady { task_id } if task_id == "t2" => Some(event.seq),
            _ => None,
        })
        .expect("t2 应收到 TaskReady");
    let t1_done_seq = events
        .iter()
        .find_map(|event| match &event.event {
            ClusterEvent::VerificationFinished {
                task_id, result, ..
            } if task_id == "t1" && result.passed => Some(event.seq),
            _ => None,
        })
        .expect("t1 应完成校验");
    assert!(t2_ready_seq > t1_done_seq, "依赖任务应在上游完成后才就绪");
    assert_eq!(provider.request_count(), 4);
}

#[tokio::test]
async fn test_scheduler_failure_skips_downstream_and_keeps_failed_worktree() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut failing = task("t1", "会失败的任务", &[]);
    failing.max_attempts = Some(1);
    let plan = plan_with(vec![
        failing,
        task("t2", "依赖失败任务", &["t1"]),
        task("t3", "独立任务", &[]),
    ]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![error_event("模拟 Worker 网络错误")],
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "c.txt", "content": "ok"}),
            ),
            done("tool_calls"),
        ],
        vec![text("t3 完成"), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-fail-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(summary.status, RunStatus::PartiallyCompleted);
    let by_id = |id: &str| {
        summary
            .tasks
            .iter()
            .find(|task| task.task_id == id)
            .unwrap()
    };
    assert_eq!(by_id("t1").status, TaskStatus::Failed);
    assert_eq!(by_id("t2").status, TaskStatus::Skipped);
    assert_eq!(by_id("t3").status, TaskStatus::Completed);
    assert_eq!(by_id("t1").error.as_ref().unwrap().code, "worker_error");
    assert_eq!(
        by_id("t2").error.as_ref().unwrap().code,
        "dependency_failed"
    );
    assert!(by_id("t2").branch.is_none());
    assert!(by_id("t3").commit_sha.is_some());
    // t1 失败 worktree 保留；t3 成功 worktree 清理
    let t1_worktree = home.path().join("worktrees").join("run-fail-1").join("t1");
    let t3_worktree = home.path().join("worktrees").join("run-fail-1").join("t3");
    assert!(t1_worktree.is_dir(), "失败任务 worktree 应保留");
    assert!(!t3_worktree.exists());
    assert!(branch_exists(repo, "qihive/run-fail-1/t1"));
    assert!(!branch_exists(repo, "qihive/run-fail-1/t2"));
    // t2 被跳过，不应调用模型（t1 1 次 + t3 2 次）
    assert_eq!(provider.request_count(), 3);
    let report = fs::read_to_string(harness.store.lock().unwrap().report_path()).unwrap();
    assert!(report.contains("部分完成"));
    assert!(report.contains("worker_error"));
    assert!(report.contains("dependency_failed"));
    assert_eq!(
        lock_store(&harness.store).load_run().unwrap().status,
        RunStatus::PartiallyCompleted
    );
}

#[tokio::test]
async fn test_scheduler_dependency_merge_conflict_fails_task() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![
        task("t1", "修改共享文件 A", &[]),
        task("t2", "修改共享文件 B", &[]),
        task("t3", "合并上游", &["t1", "t2"]),
    ]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "README.md", "content": "# A\n"}),
            ),
            done("tool_calls"),
        ],
        vec![text("t1 完成"), done("stop")],
        vec![
            tool_call(
                0,
                "call_2",
                "write_file",
                json!({"path": "README.md", "content": "# B\n"}),
            ),
            done("tool_calls"),
        ],
        vec![text("t2 完成"), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-conflict-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(summary.status, RunStatus::PartiallyCompleted);
    let t3 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t3")
        .unwrap();
    assert_eq!(t3.status, TaskStatus::Failed);
    let error = t3.error.as_ref().unwrap();
    assert_eq!(error.code, "dependency_merge_conflict");
    assert!(
        error.message.contains("README.md"),
        "错误信息：{}",
        error.message
    );
    assert!(!branch_exists(repo, "qihive/run-conflict-1/t3"));
    assert!(!home
        .path()
        .join("worktrees")
        .join("run-conflict-1")
        .join("t3")
        .exists());
    // 主工作区保持原样
    assert_eq!(
        fs::read_to_string(repo.join("README.md")).unwrap(),
        "# Demo\n原始内容\n"
    );
    assert_eq!(provider.request_count(), 4);
}

#[tokio::test]
async fn test_scheduler_pre_cancelled_run_marks_tasks_cancelled() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![task("t1", "不会执行的任务", &[])]);
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-cancel-1",
        &plan,
        provider.clone(),
        false,
    );
    let cancel = CancellationToken::new();
    cancel.cancel();
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, cancel)
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Cancelled);
    assert_eq!(summary.tasks[0].status, TaskStatus::Cancelled);
    assert_eq!(provider.request_count(), 0);
    assert!(!home
        .path()
        .join("worktrees")
        .join("run-cancel-1")
        .join("t1")
        .exists());
    assert!(!branch_exists(repo, "qihive/run-cancel-1/t1"));
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            to: TaskStatus::Cancelled,
            ..
        }
    )));
    assert_eq!(
        lock_store(&harness.store).load_run().unwrap().status,
        RunStatus::Cancelled
    );
}

// ---------------------------------------------------------------------------
// Planner 原始输出落盘与 PlanRepairAttempt / PlanFallback 事件
// ---------------------------------------------------------------------------

fn valid_plan_value() -> Value {
    json!({
        "goal": "实现登录功能",
        "tasks": [{
            "id": "api",
            "title": "定义登录接口",
            "description": "创建登录请求与响应结构",
            "acceptance_criteria": ["cargo check 通过"],
            "verify_commands": ["cargo check"]
        }]
    })
}

fn planner_script_tool_call(args: &str) -> Vec<StreamEvent> {
    vec![
        StreamEvent::ToolCallComplete {
            index: 0,
            id: "call_plan".into(),
            name: "submit_plan".into(),
            arguments: args.to_string(),
        },
        done("stop"),
    ]
}

#[tokio::test]
async fn test_planner_observer_persists_raw_attempts_and_emits_repair_event() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-plan-repair";
    let meta = RunMeta {
        run_id: run_id.into(),
        goal: "实现登录功能".into(),
        repo_root: home.path().to_string_lossy().into_owned(),
        base_commit: "0".repeat(40),
        current_branch: "main".into(),
        working_tree_dirty: false,
        provider: "openai".into(),
        model: "mock-planner".into(),
        agents: 1,
        max_attempts: 3,
        created_at: format_utc(0),
        updated_at: format_utc(0),
    };
    let store = Arc::new(Mutex::new(
        RunStore::create(home.path(), &RunSnapshot::new(meta)).unwrap(),
    ));
    let bus = shared_bus(store.clone());
    let observer = Arc::new(BusPlannerObserver::new(store.clone(), bus.clone()));
    let invalid_args = json!({
        "goal": "实现登录功能",
        "tasks": [{
            "id": "api",
            "title": "定义登录接口",
            "description": "描述",
            "acceptance_criteria": ["cargo check 通过"],
            "depends_on": ["missing"]
        }]
    })
    .to_string();
    let provider = Arc::new(ScriptedProvider::new(vec![
        planner_script_tool_call(&invalid_args),
        planner_script_tool_call(&valid_plan_value().to_string()),
    ]));
    let planner = LlmPlanner::new(provider, PlannerOptions::default()).with_observer(observer);
    let plan = planner
        .plan(&PlanInput::minimal("实现登录功能", 1, 12))
        .await
        .unwrap();
    assert!(plan.metadata.repaired);
    assert_eq!(plan.metadata.raw_attempts, 2);

    let attempt1 = lock_store(&store)
        .load_planner_attempt(1)
        .unwrap()
        .expect("应保存第 1 次原始输出");
    assert!(attempt1.contains("missing"));
    let attempt2 = lock_store(&store)
        .load_planner_attempt(2)
        .unwrap()
        .expect("应保存第 2 次原始输出");
    assert!(attempt2.contains("\"api\""));
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::PlanRepairAttempt { attempt: 1, errors }
            if errors.iter().any(|error| error.contains("missing"))
    )));
    assert!(!events
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::PlanFallback { .. })));
}

#[tokio::test]
async fn test_planner_observer_emits_fallback_event_and_raw_attempts() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-plan-fallback";
    let meta = RunMeta {
        run_id: run_id.into(),
        goal: "给项目补 README".into(),
        repo_root: home.path().to_string_lossy().into_owned(),
        base_commit: "0".repeat(40),
        current_branch: "main".into(),
        working_tree_dirty: false,
        provider: "openai".into(),
        model: "mock-planner".into(),
        agents: 1,
        max_attempts: 3,
        created_at: format_utc(0),
        updated_at: format_utc(0),
    };
    let store = Arc::new(Mutex::new(
        RunStore::create(home.path(), &RunSnapshot::new(meta)).unwrap(),
    ));
    let bus = shared_bus(store.clone());
    let observer = Arc::new(BusPlannerObserver::new(store.clone(), bus.clone()));
    let provider = Arc::new(ScriptedProvider::new(vec![
        planner_script_tool_call("{invalid json"),
        vec![text("仍然不是合法 JSON"), done("stop")],
    ]));
    let planner = LlmPlanner::new(
        provider,
        PlannerOptions {
            fallback: PlannerFallback::SingleTask,
            ..PlannerOptions::default()
        },
    )
    .with_observer(observer);
    let plan = planner
        .plan(&PlanInput::minimal("给项目补 README", 1, 12))
        .await
        .unwrap();
    assert_eq!(plan.metadata.planner, "fallback_single");
    assert!(plan.metadata.degraded);
    assert_eq!(plan.tasks.len(), 1);
    assert!(lock_store(&store)
        .load_planner_attempt(1)
        .unwrap()
        .is_some());
    assert!(lock_store(&store)
        .load_planner_attempt(2)
        .unwrap()
        .is_some());
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::PlanRepairAttempt { attempt: 1, .. }
    )));
    assert!(events
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::PlanFallback { reason, plan } if reason.contains("降级为单任务") && plan.metadata.degraded)));
}

// ---------------------------------------------------------------------------
// M1.2 并发调度、写范围串行化、失败重试、鉴权失败、预算与墙钟
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct GateState {
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
    started: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    release: Arc<Semaphore>,
}

impl GateState {
    fn new() -> Self {
        Self {
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
            started: Arc::new(AtomicUsize::new(0)),
            notify: Arc::new(Notify::new()),
            release: Arc::new(Semaphore::new(0)),
        }
    }

    fn started_count(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }

    fn release(&self, permits: usize) {
        self.release.add_permits(permits);
    }

    async fn wait_started(&self, target: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if self.started_count() >= target {
                return;
            }
            let notified = self.notify.notified();
            if self.started_count() >= target {
                return;
            }
            tokio::time::timeout_at(deadline, notified)
                .await
                .expect("等待 Worker 启动超时");
        }
    }
}

struct GateProvider {
    state: GateState,
}

impl GateProvider {
    fn new(state: GateState) -> Self {
        Self { state }
    }
}

impl Provider for GateProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "gate-worker"
    }

    fn stream_chat(&self, _request: ChatRequest) -> ProviderStream {
        let state = self.state.clone();
        let current = state.active.fetch_add(1, Ordering::SeqCst) + 1;
        state.max_active.fetch_max(current, Ordering::SeqCst);
        state.started.fetch_add(1, Ordering::SeqCst);
        state.notify.notify_waiters();
        let first = async move { StreamEvent::TextDelta("gate-ready".to_string()) };
        let finish = async move {
            let permit = state.release.acquire().await.expect("信号量不应关闭");
            permit.forget();
            state.active.fetch_sub(1, Ordering::SeqCst);
            done("stop")
        };
        Box::pin(futures_util::stream::once(first).chain(futures_util::stream::once(finish)))
    }
}

fn idle_task(id: &str, title: &str, deps: &[&str], scope: &[&str]) -> Task {
    let mut task = task(id, title, deps);
    // 并发/串行化测试只关注调度行为：按文档任务允许无文件改动，静态检查降级通过
    task.kind = TaskKind::Docs;
    task.write_scope = scope.iter().map(|item| item.to_string()).collect();
    task
}

#[tokio::test]
async fn test_scheduler_concurrency_limit_and_dependency_readiness() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![
        idle_task("a", "任务 A", &[], &[]),
        idle_task("b", "任务 B", &[], &[]),
        idle_task("c", "任务 C", &[], &[]),
        idle_task("d", "任务 D（依赖 A、B）", &["a", "b"], &[]),
    ]);
    let state = GateState::new();
    let provider = Arc::new(GateProvider::new(state.clone()));
    let budget = RunBudget {
        max_agents: 2,
        max_total_tokens: 1_000_000,
        max_tokens_per_task: 100_000,
        max_wall_secs: 30,
        max_task_secs: 30,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-concurrent-1",
        &plan,
        provider,
        false,
        2,
        budget,
    );
    let Harness {
        scheduler,
        run,
        store,
        ..
    } = harness;
    let run_handle =
        tokio::spawn(async move { scheduler.run(run, plan, CancellationToken::new()).await });

    state.wait_started(2).await;
    assert_eq!(state.started_count(), 2, "仅应有 2 个任务进入 Worker");
    assert_eq!(state.max_active(), 2);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(state.started_count(), 2, "并发槽位满时不应派发第三个任务");

    state.release(2);
    state.wait_started(4).await;
    assert_eq!(state.max_active(), 2, "并发数绝不能超过 --agents 2");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(state.max_active() <= 2);
    state.release(2);

    let summary = run_handle.await.unwrap().unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks.len(), 4);
    assert!(summary
        .tasks
        .iter()
        .all(|task| task.status == TaskStatus::Completed));
    assert_eq!(state.max_active(), 2);

    let events = lock_store(&store).read_events().unwrap();
    let seq_of = |predicate: &dyn Fn(&ClusterEvent) -> bool| -> u64 {
        events
            .iter()
            .find(|event| predicate(&event.event))
            .map(|event| event.seq)
            .expect("应存在匹配事件")
    };
    let d_start = seq_of(
        &|event| matches!(event, ClusterEvent::WorkerStarted { task_id, .. } if task_id == "d"),
    );
    let a_done = seq_of(
        &|event| matches!(event, ClusterEvent::VerificationFinished { task_id, result, .. } if task_id == "a" && result.passed),
    );
    let b_done = seq_of(
        &|event| matches!(event, ClusterEvent::VerificationFinished { task_id, result, .. } if task_id == "b" && result.passed),
    );
    assert!(
        d_start > a_done && d_start > b_done,
        "下游任务必须等待全部依赖完成"
    );
    assert!(branch_exists(repo, "qihive/run-concurrent-1/a"));
    assert!(branch_exists(repo, "qihive/run-concurrent-1/d"));
    assert!(!home
        .path()
        .join("worktrees")
        .join("run-concurrent-1")
        .join("a")
        .exists());
}

#[tokio::test]
async fn test_scheduler_serializes_overlapping_write_scope() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![
        idle_task("a", "修改共享范围 A", &[], &["src/shared"]),
        idle_task("b", "修改共享范围 B", &[], &["src/shared/module.rs"]),
    ]);
    let state = GateState::new();
    let provider = Arc::new(GateProvider::new(state.clone()));
    let budget = RunBudget {
        max_agents: 2,
        max_total_tokens: 1_000_000,
        max_tokens_per_task: 100_000,
        max_wall_secs: 30,
        max_task_secs: 30,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-scope-1",
        &plan,
        provider,
        false,
        2,
        budget,
    );
    let Harness {
        scheduler,
        run,
        store,
        ..
    } = harness;
    let run_handle =
        tokio::spawn(async move { scheduler.run(run, plan, CancellationToken::new()).await });

    state.wait_started(1).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        state.started_count(),
        1,
        "写范围重叠的任务应串行执行，即使有空闲并发槽位"
    );
    assert_eq!(state.max_active(), 1);
    state.release(1);
    state.wait_started(2).await;
    state.release(1);
    let summary = run_handle.await.unwrap().unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(state.max_active(), 1, "重叠写范围任务的峰值并发应为 1");
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::Error { message, fatal: false, .. } if message.contains("写入范围可能重叠")
    )));
}

#[tokio::test]
async fn test_scheduler_retries_worker_failure_in_same_worktree_and_session() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut retry_task = task("t1", "失败后重试", &[]);
    retry_task.max_attempts = Some(3);
    let plan = plan_with(vec![retry_task]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![error_event("模拟 Worker 网络错误")],
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "retry.txt", "content": "attempt2"}),
            ),
            done("tool_calls"),
        ],
        vec![text("重试完成"), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-retry-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(summary.status, RunStatus::Completed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Completed);
    assert_eq!(t1.attempts, 2);
    assert!(t1.commit_sha.is_some());
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-retry-1/t1:retry.txt"]),
        "attempt2"
    );
    assert_eq!(provider.request_count(), 3, "attempt1 1 次 + attempt2 2 次");

    let events = lock_store(&harness.store).read_events().unwrap();
    let started: Vec<(u32, String)> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::WorkerStarted {
                task_id,
                attempt,
                session_id,
                ..
            } if task_id == "t1" => Some((*attempt, session_id.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(started.len(), 2);
    assert_eq!(started[0].0, 1);
    assert_eq!(started[1].0, 2);
    assert_eq!(started[0].1, started[1].1, "重试应复用同一 Worker 会话");
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            task_id,
            to: TaskStatus::Reworking,
            attempt: 1,
            ..
        } if task_id == "t1"
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::Error {
            code,
            fatal: false,
            ..
        } if code == "worker_error"
    )));

    let requests = provider.requests.lock().unwrap();
    let second_request = &requests[1];
    let retry_prompt = second_request.messages.last().unwrap();
    assert!(retry_prompt.content.contains("重试说明"));
    assert!(retry_prompt.content.contains("模拟 Worker 网络错误"));
    assert!(
        second_request.messages.len() >= 2
            && second_request.messages[0].content.contains("失败后重试"),
        "应携带第一次尝试的会话历史：{:?}",
        second_request.messages
    );
}

#[tokio::test]
async fn test_scheduler_auth_error_is_fatal_and_stops_run() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut first = task("t1", "鉴权失败任务", &[]);
    first.max_attempts = Some(3);
    let plan = plan_with(vec![first, task("t2", "下游任务", &["t1"])]);
    let provider = Arc::new(ScriptedProvider::new(vec![vec![error_event(
        "OpenAI 兼容接口返回 HTTP 401：鉴权失败：请检查 --api-key",
    )]]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-auth-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(summary.status, RunStatus::Failed);
    assert_eq!(provider.request_count(), 1, "鉴权失败不应重试");
    let t1 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t1")
        .unwrap();
    let t2 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t2")
        .unwrap();
    assert_eq!(t1.status, TaskStatus::Failed);
    assert_eq!(t1.error.as_ref().unwrap().code, "auth_error");
    assert_eq!(t2.status, TaskStatus::Skipped);
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::Error {
            code,
            fatal: true,
            ..
        } if code == "auth_error"
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::RunCancelling { reason } if reason.contains("鉴权失败")
    )));
    assert!(home
        .path()
        .join("worktrees")
        .join("run-auth-1")
        .join("t1")
        .is_dir());
    assert!(!branch_exists(repo, "qihive/run-auth-1/t2"));
}

struct HangingProvider {
    started: Arc<AtomicUsize>,
}

impl HangingProvider {
    fn new() -> Self {
        Self {
            started: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Provider for HangingProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "hanging-worker"
    }

    fn stream_chat(&self, _request: ChatRequest) -> ProviderStream {
        self.started.fetch_add(1, Ordering::SeqCst);
        Box::pin(
            futures_util::stream::iter(vec![text("挂起中的响应")])
                .chain(futures_util::stream::pending()),
        )
    }
}

struct FlakyTimeoutProvider {
    calls: Arc<AtomicUsize>,
}

impl FlakyTimeoutProvider {
    fn new() -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Provider for FlakyTimeoutProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "flaky-worker"
    }

    fn stream_chat(&self, _request: ChatRequest) -> ProviderStream {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == 1 {
            Box::pin(
                futures_util::stream::iter(vec![text("第一次尝试超时")])
                    .chain(futures_util::stream::pending()),
            )
        } else {
            Box::pin(futures_util::stream::iter(vec![
                text("第二次尝试成功"),
                done("stop"),
            ]))
        }
    }
}

#[tokio::test]
async fn test_scheduler_run_wall_clock_timeout_cancels_run() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut only = task("t1", "长任务", &[]);
    only.max_attempts = Some(3);
    let plan = plan_with(vec![only]);
    let provider = Arc::new(HangingProvider::new());
    let budget = RunBudget {
        max_agents: 1,
        max_total_tokens: 1_000_000,
        max_tokens_per_task: 100_000,
        max_wall_secs: 1,
        max_task_secs: 30,
        max_attempts: 3,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-wall-1",
        &plan,
        provider.clone(),
        false,
        1,
        budget,
    );
    let started = Instant::now();
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "Run 墙钟超时应及时触发：{elapsed:?}"
    );
    assert_eq!(summary.status, RunStatus::BudgetExhausted);
    assert_eq!(summary.tasks[0].status, TaskStatus::Cancelled);
    assert_eq!(provider.started.load(Ordering::SeqCst), 1, "取消后不应重试");
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetExhausted { scope, used, limit } if scope == "run_wall" && *used >= 1 && *limit == 1
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::RunCancelling { reason } if reason.contains("墙钟超时")
    )));
    assert_eq!(
        lock_store(&harness.store).load_run().unwrap().status,
        RunStatus::BudgetExhausted
    );
}

#[tokio::test]
async fn test_scheduler_task_wall_clock_timeout_retries_then_succeeds() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut timeout_task = task("t1", "可能超时的任务", &[]);
    // 该测试聚焦墙钟超时与重试，使用文档任务避免无 diff 的静态校验失败
    timeout_task.kind = TaskKind::Docs;
    let plan = plan_with(vec![timeout_task]);
    let provider = Arc::new(FlakyTimeoutProvider::new());
    let budget = RunBudget {
        max_agents: 1,
        max_total_tokens: 1_000_000,
        max_tokens_per_task: 100_000,
        max_wall_secs: 30,
        max_task_secs: 1,
        max_attempts: 2,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-task-wall-1",
        &plan,
        provider.clone(),
        false,
        1,
        budget,
    );
    let started = Instant::now();
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(6));
    assert_eq!(summary.status, RunStatus::Completed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Completed);
    assert_eq!(t1.attempts, 2);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::Error { code, message, fatal: false, .. }
            if code == "worker_limit" && message.contains("墙钟上限")
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            to: TaskStatus::Reworking,
            attempt: 1,
            ..
        }
    )));
    let started_attempts: Vec<u32> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::WorkerStarted {
                task_id, attempt, ..
            } if task_id == "t1" => Some(*attempt),
            _ => None,
        })
        .collect();
    assert_eq!(started_attempts, vec![1, 2]);
}

#[tokio::test]
async fn test_scheduler_run_token_budget_warnings_and_100_percent_cancel() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut task = task("t1", "预算耗尽任务", &[]);
    task.max_attempts = Some(1);
    let plan = plan_with(vec![task]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_a",
                "write_file",
                json!({"path": "a.txt", "content": "a"}),
            ),
            usage(70, 0),
            done("tool_calls"),
        ],
        vec![
            tool_call(
                0,
                "call_b",
                "write_file",
                json!({"path": "b.txt", "content": "b"}),
            ),
            usage(20, 0),
            done("tool_calls"),
        ],
        vec![
            tool_call(
                0,
                "call_c",
                "write_file",
                json!({"path": "c.txt", "content": "c"}),
            ),
            usage(10, 0),
            done("tool_calls"),
        ],
    ]));
    let budget = RunBudget {
        max_agents: 1,
        max_total_tokens: 100,
        max_tokens_per_task: 1000,
        max_wall_secs: 30,
        max_task_secs: 30,
        max_attempts: 1,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-budget-1",
        &plan,
        provider.clone(),
        false,
        1,
        budget,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::BudgetExhausted);
    assert_eq!(summary.total_tokens, 100);
    assert_eq!(harness.ledger.run_used(), 100);
    assert_eq!(summary.tasks[0].status, TaskStatus::Cancelled);
    assert_eq!(provider.request_count(), 3, "100% 耗尽后应停止继续请求模型");
    assert!(branch_exists(repo, "qihive/run-budget-1/t1"));
    assert!(home
        .path()
        .join("worktrees")
        .join("run-budget-1")
        .join("t1")
        .is_dir());

    let events = lock_store(&harness.store).read_events().unwrap();
    let mut warning_ratios: Vec<f32> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::BudgetWarning { scope, ratio, .. } if scope == "run" => Some(*ratio),
            _ => None,
        })
        .collect();
    warning_ratios.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(warning_ratios.len(), 2, "应分别发出 70% 与 90% 告警");
    assert!((warning_ratios[0] - 0.7).abs() < 0.001);
    assert!((warning_ratios[1] - 0.9).abs() < 0.001);
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetExhausted { scope, used: 100, limit: 100 } if scope == "run"
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetUpdated {
            spent_total_tokens: 100,
            limit_total_tokens: 100,
            ..
        }
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::RunCancelling { reason } if reason.contains("预算耗尽")
    )));
    // 第 3 轮的工具调用应因取消被跳过，不写入 c.txt
    let branch = "qihive/run-budget-1/t1";
    assert_eq!(git_ok(repo, &["show", &format!("{branch}:a.txt")]), "a");
    assert_eq!(git_ok(repo, &["show", &format!("{branch}:b.txt")]), "b");
    assert!(!git(repo, &["show", &format!("{branch}:c.txt")])
        .status
        .success());
}

#[tokio::test]
async fn test_scheduler_soft_budget_pause_at_90_percent_stops_dispatch() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut budget_task = task("t1", "消耗预算任务", &[]);
    // 单轮文本响应即可完成，静态校验降级通过，验证 90% 暂停派发 t2
    budget_task.kind = TaskKind::Docs;
    let plan = plan_with(vec![budget_task, task("t2", "等待派发任务", &[])]);
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        text("t1 完成"),
        usage(90, 2),
        done("stop"),
    ]]));
    let budget = RunBudget {
        max_agents: 1,
        max_total_tokens: 100,
        max_tokens_per_task: 1000,
        max_wall_secs: 30,
        max_task_secs: 30,
        max_attempts: 1,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-soft-1",
        &plan,
        provider.clone(),
        false,
        1,
        budget,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::BudgetExhausted);
    assert_eq!(summary.total_tokens, 92);
    assert_eq!(provider.request_count(), 1, "达到 90% 后不应再派发新任务");
    let t1 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t1")
        .unwrap();
    let t2 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t2")
        .unwrap();
    assert_eq!(t1.status, TaskStatus::Completed);
    assert_eq!(t2.status, TaskStatus::Cancelled);
    assert!(t2.branch.is_none());
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetWarning { scope, ratio, .. }
            if scope == "run" && *ratio >= 0.9 && *ratio < 1.0
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::RunCancelling { reason } if reason.contains("90%")
    )));
    assert_eq!(
        lock_store(&harness.store).load_run().unwrap().status,
        RunStatus::BudgetExhausted
    );
}

#[tokio::test]
async fn test_scheduler_task_token_budget_exhaustion_fails_task_without_retry() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![task("t1", "单任务预算耗尽", &[])]);
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        tool_call(
            0,
            "call_1",
            "write_file",
            json!({"path": "x.txt", "content": "x"}),
        ),
        usage(30, 25),
        done("tool_calls"),
    ]]));
    let budget = RunBudget {
        max_agents: 1,
        max_total_tokens: 1000,
        max_tokens_per_task: 50,
        max_wall_secs: 30,
        max_task_secs: 30,
        max_attempts: 3,
        ..RunBudget::default()
    };
    let harness = build_harness_with(
        repo,
        home.path(),
        &head,
        "run-task-budget-1",
        &plan,
        provider.clone(),
        false,
        1,
        budget,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Failed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Failed);
    assert_eq!(t1.attempts, 1, "单任务预算跨尝试共享，耗尽后不再重试");
    let error = t1.error.as_ref().unwrap();
    assert_eq!(error.code, "worker_limit");
    assert!(
        error.message.contains("任务 token 预算耗尽"),
        "{}",
        error.message
    );
    assert_eq!(provider.request_count(), 1);
    assert_eq!(harness.ledger.task_used("t1"), 55);
    assert_eq!(harness.ledger.run_used(), 55);
    assert!(!harness.ledger.is_run_exhausted());
    assert!(harness.ledger.is_task_exhausted("t1"));
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetExhausted { scope, used: 55, limit: 50 } if scope == "task:t1"
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetWarning { scope, ratio, .. }
            if scope == "task:t1" && *ratio >= 0.9
    )));
    assert!(!events
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::RunCancelling { .. })));
    // 失败任务保留 worktree（工具调用因取消未执行）
    assert!(home
        .path()
        .join("worktrees")
        .join("run-task-budget-1")
        .join("t1")
        .is_dir());
    assert!(!branch_exists(repo, "qihive/run-task-budget-1/t1:x.txt"));
}

#[tokio::test]
async fn test_planner_observer_records_usage_into_budget_ledger() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-planner-budget";
    let meta = RunMeta {
        run_id: run_id.into(),
        goal: "实现登录功能".into(),
        repo_root: home.path().to_string_lossy().into_owned(),
        base_commit: "0".repeat(40),
        current_branch: "main".into(),
        working_tree_dirty: false,
        provider: "openai".into(),
        model: "mock-planner".into(),
        agents: 1,
        max_attempts: 3,
        created_at: format_utc(0),
        updated_at: format_utc(0),
    };
    let store = Arc::new(Mutex::new(
        RunStore::create(home.path(), &RunSnapshot::new(meta)).unwrap(),
    ));
    let bus = shared_bus(store.clone());
    let budget = RunBudget {
        max_total_tokens: 100,
        ..RunBudget::default()
    };
    let ledger = Arc::new(BudgetLedger::new(budget));
    let observer =
        Arc::new(BusPlannerObserver::new(store.clone(), bus.clone()).with_budget(ledger.clone()));
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        StreamEvent::ToolCallComplete {
            index: 0,
            id: "call_plan".into(),
            name: "submit_plan".into(),
            arguments: valid_plan_value().to_string(),
        },
        usage(60, 10),
        done("stop"),
    ]]));
    let planner = LlmPlanner::new(provider, PlannerOptions::default()).with_observer(observer);
    let plan = planner
        .plan(&PlanInput::minimal("实现登录功能", 1, 12))
        .await
        .unwrap();
    assert_eq!(plan.tasks.len(), 1);
    assert_eq!(ledger.planner_used(), 70);
    assert_eq!(ledger.run_used(), 70);
    let events = lock_store(&store).read_events().unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetUpdated { spent_total_tokens: 70, limit_total_tokens: 100, ratio, .. }
            if (*ratio - 0.7).abs() < 0.001
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetWarning { scope, ratio, .. }
            if scope == "run" && (*ratio - 0.7).abs() < 0.001
    )));
}

// ---------------------------------------------------------------------------
// M1.3 Verifier 与返工闭环
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_scheduler_rework_after_verification_failure_same_worktree_session_and_feedback() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut rework_task = task("t1", "实现 READY 标记", &[]);
    rework_task.description = "将 target.txt 写入 READY 标记".to_string();
    rework_task.acceptance_criteria = vec!["target.txt 包含 READY".to_string()];
    rework_task.verify_commands = vec!["git grep -q READY -- target.txt".to_string()];
    rework_task.max_attempts = Some(3);
    let plan = plan_with(vec![rework_task]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_w1",
                "write_file",
                json!({"path": "target.txt", "content": "BROKEN\n"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("已写入初版"), usage(10, 5), done("stop")],
        vec![
            tool_call(
                0,
                "call_w2",
                "write_file",
                json!({"path": "target.txt", "content": "READY\n"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("已按反馈修复"), usage(10, 5), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-rework-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Completed);
    assert_eq!(t1.attempts, 2);
    let verification = t1.verification.as_ref().expect("应记录最终校验结果");
    assert!(verification.ok());
    assert_eq!(verification.attempt, 2);
    assert_eq!(verification.verifier, "command");
    assert!(!verification.degraded);
    assert_eq!(provider.request_count(), 4);

    // 第 2 次尝试的提示词确实携带上一轮校验反馈与原始任务信息
    let requests = provider.requests.lock().unwrap().clone();
    let rework_prompt = requests[2]
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(rework_prompt.contains("返工反馈"));
    assert!(rework_prompt.contains("校验命令未通过"));
    assert!(rework_prompt.contains("git grep -q READY -- target.txt"));
    assert!(rework_prompt.contains("target.txt 包含 READY"));
    assert!(rework_prompt.contains("不要重做已完成部分"));

    // 同一 worktree/分支/会话、两次快照提交、最终内容正确
    let task_snapshot = lock_store(&harness.store).load_task("t1").unwrap().unwrap();
    assert_eq!(task_snapshot.status, TaskStatus::Completed);
    assert_eq!(task_snapshot.commits.len(), 2);
    assert!(task_snapshot
        .commits
        .iter()
        .all(|commit| commit.commit_sha.is_some()));
    let session_id = task_snapshot.session_id.clone().expect("应记录会话 ID");
    assert!(branch_exists(repo, "qihive/run-rework-1/t1"));
    assert_eq!(
        git_ok(repo, &["show", "qihive/run-rework-1/t1:target.txt"]),
        "READY"
    );
    assert!(!home.path().join("worktrees/run-rework-1/t1").exists());
    assert_eq!(git_ok(repo, &["status", "--porcelain"]), "");

    let events = lock_store(&harness.store).read_events().unwrap();
    let started: Vec<(u32, String)> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::WorkerStarted {
                task_id,
                attempt,
                session_id,
                ..
            } if task_id == "t1" => Some((*attempt, session_id.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(started.len(), 2);
    assert_eq!(started[0].0, 1);
    assert_eq!(started[1].0, 2);
    assert_eq!(started[0].1, started[1].1, "返工应复用同一 Worker 会话");
    assert_eq!(started[0].1, session_id);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                &event.event,
                ClusterEvent::WorktreeCreated { task_id, .. } if task_id == "t1"
            ))
            .count(),
        1,
        "返工应复用同一 worktree"
    );
    let rework = events
        .iter()
        .find_map(|event| match &event.event {
            ClusterEvent::ReworkScheduled {
                next_attempt,
                feedback,
                ..
            } => Some((*next_attempt, feedback.clone())),
            _ => None,
        })
        .expect("应发出 ReworkScheduled 事件");
    assert_eq!(rework.0, 2);
    assert!(rework.1.contains("校验命令未通过"));
    assert!(rework.1.contains("退出码 1"));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            task_id,
            to: TaskStatus::Reworking,
            attempt: 1,
            ..
        } if task_id == "t1"
    )));
    let verification_events: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::VerificationFinished { result, .. }
                if result.task_id == "t1" && result.verifier == "command" =>
            {
                Some((result.attempt, result.verdict, result.feedback.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(verification_events.len(), 2);
    assert_eq!(verification_events[0].0, 1);
    assert_eq!(verification_events[0].1, Verdict::Failed);
    assert!(verification_events[0].2.is_some());
    assert_eq!(verification_events[1].0, 2);
    assert_eq!(verification_events[1].1, Verdict::Passed);

    let v1 = lock_store(&harness.store)
        .load_verification("t1", 1)
        .unwrap()
        .unwrap();
    assert_eq!(v1.verdict, Verdict::Failed);
    assert!(v1.feedback.is_some());
    assert!(v1
        .checks
        .iter()
        .any(|check| check.name.starts_with("command:") && !check.passed));
    let v2 = lock_store(&harness.store)
        .load_verification("t1", 2)
        .unwrap()
        .unwrap();
    assert_eq!(v2.verdict, Verdict::Passed);
    let report = fs::read_to_string(home.path().join("runs/run-rework-1/report.md")).unwrap();
    assert!(report.contains("verifier=`command`"));
    assert!(report.contains("command:git grep -q READY -- target.txt"));
    assert!(report.contains("通过"));
    assert!(report.contains("diff SHA-256"));
}

#[tokio::test]
async fn test_scheduler_verification_failure_exhausts_attempts_and_skips_downstream() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut failing_task = task("t1", "持续失败任务", &[]);
    failing_task.verify_commands = vec!["git grep -q NEVER_PRESENT -- README.md".to_string()];
    failing_task.max_attempts = Some(2);
    let plan = plan_with(vec![failing_task, task("t2", "下游任务", &["t1"])]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "fail.txt", "content": "attempt1"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("第一次尝试完成"), usage(10, 5), done("stop")],
        vec![
            tool_call(
                0,
                "call_2",
                "write_file",
                json!({"path": "fail.txt", "content": "attempt2"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("第二次尝试完成"), usage(10, 5), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-verify-fail-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Failed);
    let t1 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t1")
        .unwrap();
    let t2 = summary
        .tasks
        .iter()
        .find(|task| task.task_id == "t2")
        .unwrap();
    assert_eq!(t1.status, TaskStatus::Failed);
    assert_eq!(t1.attempts, 2);
    let error = t1.error.as_ref().expect("失败任务应记录错误");
    assert_eq!(error.code, "verification_failed");
    assert!(error.message.contains("校验未通过且已耗尽 2 次尝试"));
    assert_eq!(t2.status, TaskStatus::Skipped);
    assert_eq!(t2.error.as_ref().unwrap().code, "dependency_failed");
    assert_eq!(provider.request_count(), 4, "下游任务不应被执行");
    let task_snapshot = lock_store(&harness.store).load_task("t1").unwrap().unwrap();
    let final_verification = task_snapshot.last_verification.as_ref().unwrap();
    assert_eq!(final_verification.attempt, 2);
    assert_eq!(final_verification.verdict, Verdict::Failed);
    assert_eq!(task_snapshot.commits.len(), 2);
    assert!(home.path().join("worktrees/run-verify-fail-1/t1").exists());
    assert!(branch_exists(repo, "qihive/run-verify-fail-1/t1"));
    let requests = provider.requests.lock().unwrap().clone();
    let second_attempt_prompt = requests[2]
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(second_attempt_prompt.contains("返工反馈"));
    assert!(second_attempt_prompt.contains("NEVER_PRESENT"));
    let events = lock_store(&harness.store).read_events().unwrap();
    let rework_events: Vec<u32> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::ReworkScheduled { next_attempt, .. } => Some(*next_attempt),
            _ => None,
        })
        .collect();
    assert_eq!(rework_events, vec![2]);
    assert!(lock_store(&harness.store)
        .load_verification("t1", 1)
        .unwrap()
        .is_some());
    assert!(lock_store(&harness.store)
        .load_verification("t1", 2)
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn test_scheduler_verification_infrastructure_error_retries_once_then_fails() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let mut infra_task = task("t1", "校验基础设施错误", &[]);
    infra_task.verify_commands = vec!["rm -rf /".to_string()];
    infra_task.max_attempts = Some(3);
    let plan = plan_with(vec![infra_task]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "safe.txt", "content": "safe"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("已写入"), usage(10, 5), done("stop")],
    ]));
    let harness = build_harness(
        repo,
        home.path(),
        &head,
        "run-verify-infra-1",
        &plan,
        provider.clone(),
        false,
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Failed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Failed);
    assert_eq!(t1.attempts, 1, "校验基础设施错误不消耗代码返工次数");
    let error = t1.error.as_ref().unwrap();
    assert_eq!(error.code, "verification_error");
    assert!(error.message.contains("已重试一次"));
    assert_eq!(provider.request_count(), 2);
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(!events
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::ReworkScheduled { .. })));
    assert!(!events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::TaskStatusChanged {
            to: TaskStatus::Reworking,
            ..
        }
    )));
    let started_count = events
        .iter()
        .filter(|event| matches!(&event.event, ClusterEvent::VerificationStarted { .. }))
        .count();
    assert_eq!(started_count, 2, "校验基础设施错误应重试校验一次");
    let finished: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::VerificationFinished { result, .. } => Some(result.verdict),
            _ => None,
        })
        .collect();
    assert_eq!(finished, vec![Verdict::Error, Verdict::Error]);
    let audits: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.event {
            ClusterEvent::ShellAudit {
                command,
                allowed,
                reason,
            } if command == "rm -rf /" => Some((*allowed, reason.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(audits.len(), 2);
    assert!(audits.iter().all(|(allowed, reason)| !allowed
        && reason.as_deref().unwrap_or_default().contains("高风险程序")));
    let task_snapshot = lock_store(&harness.store).load_task("t1").unwrap().unwrap();
    assert_eq!(task_snapshot.commits.len(), 1);
    assert!(home.path().join("worktrees/run-verify-infra-1/t1").exists());
    assert!(branch_exists(repo, "qihive/run-verify-infra-1/t1"));
}

#[tokio::test]
async fn test_scheduler_verifier_usage_exhausts_task_budget_without_rework() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![task("t1", "校验耗尽任务预算", &[])]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "budget.txt", "content": "budget"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("已写入预算测试文件"), usage(5, 5), done("stop")],
        vec![
            tool_call(
                0,
                "call_verify",
                "submit_verification",
                json!({
                    "verdict": "passed",
                    "summary": "通过",
                    "issues": []
                }),
            ),
            usage(40, 20),
            done("tool_calls"),
        ],
    ]));
    let budget = RunBudget {
        max_agents: 1,
        max_total_tokens: 1_000,
        max_tokens_per_task: 50,
        max_wall_secs: 30,
        max_task_secs: 30,
        max_attempts: 3,
        ..RunBudget::default()
    };
    let llm = Arc::new(LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-worker",
        home.path().to_path_buf(),
    ));
    let verifier: Arc<dyn Verifier> =
        Arc::new(CompositeVerifier::new(VerifyMode::Auto).with_llm(llm));
    let settings = VerifySettings {
        auto_detect: false,
        ..VerifySettings::default()
    };
    let harness = build_harness_custom(
        repo,
        home.path(),
        &head,
        "run-verify-budget-1",
        &plan,
        provider.clone(),
        false,
        1,
        budget,
        Some(verifier),
        Some(settings),
    );
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Failed);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.status, TaskStatus::Failed);
    assert_eq!(t1.attempts, 1, "任务预算耗尽后不应再返工");
    let error = t1.error.as_ref().unwrap();
    assert_eq!(error.code, "worker_limit");
    assert!(error.message.contains("任务 token 预算耗尽"));
    assert_eq!(provider.request_count(), 3);
    assert_eq!(harness.ledger.task_used("t1"), 85);
    assert_eq!(harness.ledger.verifier_used(), 60);
    let events = lock_store(&harness.store).read_events().unwrap();
    assert!(!events
        .iter()
        .any(|event| matches!(&event.event, ClusterEvent::ReworkScheduled { .. })));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::BudgetExhausted { scope, .. } if scope == "task:t1"
    )));
    assert!(events.iter().any(|event| matches!(
        &event.event,
        ClusterEvent::VerificationFinished { result, .. }
            if result.verdict == Verdict::Error && result.summary.contains("预算耗尽")
    )));
    assert!(home
        .path()
        .join("worktrees/run-verify-budget-1/t1")
        .exists());
}

#[tokio::test]
async fn test_scheduler_writes_heartbeat_and_records_format_version() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![task("t1", "写心跳", &[])]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "hb.txt", "content": "ok"}),
            ),
            usage(5, 2),
            done("tool_calls"),
        ],
        vec![text("完成"), usage(5, 2), done("stop")],
    ]));
    let mut harness = build_harness(repo, home.path(), &head, "run-hb-1", &plan, provider, false);
    harness.scheduler = harness
        .scheduler
        .with_heartbeat_interval_secs(1)
        .with_cancel_grace_ms(100);
    let summary = harness
        .scheduler
        .run(harness.run.clone(), plan, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    let heartbeat_path = home
        .path()
        .join("runs")
        .join("run-hb-1")
        .join("heartbeat.json");
    let text = std::fs::read_to_string(&heartbeat_path).expect("应写入 heartbeat.json");
    let heartbeat: qihive::cluster::HeartbeatInfo = serde_json::from_str(&text).unwrap();
    assert_eq!(heartbeat.run_id, "run-hb-1");
    assert!(heartbeat.pid > 0);
    let snapshot = lock_store(&harness.store).load_run().unwrap();
    assert_eq!(
        snapshot.format_version,
        Some(qihive::cluster::RUN_FORMAT_VERSION)
    );
}
