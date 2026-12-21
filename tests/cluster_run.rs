//! M1.1 单 Worker 调度闭环集成测试：
//! 真实 git 仓库 + 真实 worktree/RunStore/EventBus + 脚本化 mock Provider。
//! 覆盖单任务完整流程、依赖链基线、失败下游跳过、依赖合并冲突与 Planner 观察者持久化。

use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard};

use qihive::cluster::{
    shared_bus, BusPlannerObserver, ClusterEvent, DagScheduler, GitWorktreeManager, LlmPlanner,
    Plan, PlanInput, PlanMetadata, Planner, PlannerFallback, PlannerOptions, RunMeta, RunSnapshot,
    RunStatus, RunStore, SequencedClusterEvent, SharedRunStore, Task, TaskStatus, WorkerEngine,
    WorktreeManager,
};
use qihive::provider::{ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent};
use qihive::tools::ToolRegistry;
use qihive::util::format_utc;
use serde_json::{json, Value};
use tokio::sync::broadcast;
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
    receiver: broadcast::Receiver<Arc<SequencedClusterEvent>>,
    provider: Arc<ScriptedProvider>,
}

fn build_harness(
    repo: &Path,
    home: &Path,
    head: &str,
    run_id: &str,
    plan: &Plan,
    provider: Arc<ScriptedProvider>,
    keep_worktrees: bool,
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
        agents: 1,
        max_attempts: 3,
        created_at: now.clone(),
        updated_at: now,
    };
    let store = Arc::new(Mutex::new(
        RunStore::create(home, &RunSnapshot::new(run.clone())).unwrap(),
    ));
    lock_store(&store).save_plan(plan).unwrap();
    let bus = shared_bus(store.clone());
    let receiver = bus.subscribe();
    let worker = WorkerEngine::new(
        provider.clone(),
        Arc::new(ToolRegistry::coding_default()),
        home.to_path_buf(),
        "openai",
        "mock-worker",
        "你是测试 Worker，请在独立 worktree 内完成子任务。",
        8,
        100_000,
        1024,
    );
    let worktrees: Arc<dyn WorktreeManager> = Arc::new(GitWorktreeManager::new(home));
    let scheduler = DagScheduler::new(
        worker,
        worktrees,
        store.clone(),
        bus.clone(),
        keep_worktrees,
    );
    Harness {
        scheduler,
        run,
        store,
        receiver,
        provider,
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
        provider,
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
    let verification = t1.verification.as_ref().expect("应写入简化校验结果");
    assert!(verification.passed);
    assert!(verification.degraded);
    assert_eq!(verification.verifier, "m1.1-diff-only");
    assert!(verification.commit_sha.as_deref().is_some());
    assert!(verification.diff_sha256.as_deref().is_some());
    assert!(t1.error.is_none());
    assert_eq!(harness.provider.request_count(), 2);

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
        provider,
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
    assert_eq!(harness.provider.request_count(), 4);
}

#[tokio::test]
async fn test_scheduler_failure_skips_downstream_and_keeps_failed_worktree() {
    let (repo_dir, head) = setup_repo();
    let repo = repo_dir.path();
    let home = tempfile::tempdir().unwrap();
    let plan = plan_with(vec![
        task("t1", "会失败的任务", &[]),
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
        provider,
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
    assert_eq!(harness.provider.request_count(), 3);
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
        provider,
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
    assert_eq!(harness.provider.request_count(), 4);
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
