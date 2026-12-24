//! M1.1 RunStore 集成测试：原子快照、事件 JSONL、Planner 原始输出、校验结果、文件锁与尾部修复。

use std::fs;
use std::io::Write;

use qihive::cluster::{
    run_dir, ClusterEvent, Plan, PlanMetadata, RunMeta, RunSnapshot, RunStatus, RunStore, Task,
    TaskSnapshot, TaskStatus, Verdict, VerificationResult,
};

fn sample_run_meta(run_id: &str) -> RunMeta {
    RunMeta {
        run_id: run_id.to_string(),
        goal: "实现 M1.1 持久化".to_string(),
        repo_root: "D:/workspace/demo".to_string(),
        base_commit: "0123456789abcdef0123456789abcdef01234567".to_string(),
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

fn sample_plan() -> Plan {
    let mut task = Task::new("t1", "实现功能", "编写核心代码");
    task.acceptance_criteria = vec!["编译通过".into()];
    Plan {
        goal: "实现功能".into(),
        tasks: vec![task],
        notes: "测试计划".into(),
        metadata: PlanMetadata {
            planner: "test".into(),
            ..PlanMetadata::default()
        },
    }
}

fn sample_task_snapshot(status: TaskStatus) -> TaskSnapshot {
    TaskSnapshot {
        task_id: "t1".into(),
        title: "实现功能".into(),
        status,
        attempt: 1,
        max_attempts: 3,
        branch: Some("qihive/run-store-1/t1".into()),
        worktree: Some("D:/home/worktrees/run-store-1/t1".into()),
        base_commit: Some("abc".into()),
        run_base_commit: Some("abc".into()),
        worktree_removed: false,
        commits: vec![],
        session_id: Some("session-1".into()),
        tokens_used: 12,
        turns_used: 2,
        last_verification: None,
        error: None,
        updated_at: "2026-12-21T00:00:01Z".into(),
        context_checkpoints: Vec::new(),
        output_count: 0,
        model_fallbacks: Vec::new(),
        scope_leases: Vec::new(),
    }
}

fn sample_verification() -> VerificationResult {
    VerificationResult {
        task_id: "t1".into(),
        attempt: 1,
        verifier: "test".into(),
        verdict: Verdict::Passed,
        passed: true,
        score: None,
        summary: "通过".into(),
        checks: vec![],
        issues: vec![],
        feedback: None,
        degraded: false,
        degraded_reason: None,
        unverified: false,
        commit_sha: Some("abc".into()),
        diff_sha256: Some("def".into()),
        duration_ms: 5,
    }
}

#[test]
fn test_run_store_roundtrip_events_tasks_verifications_and_reports() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-store-1";
    let meta = sample_run_meta(run_id);
    let mut snapshot = RunSnapshot::new(meta.clone());
    snapshot.total_tokens = 42;
    let mut store = RunStore::create(home.path(), &snapshot).unwrap();
    let expected_dir = run_dir(home.path(), run_id);
    assert_eq!(store.run_dir(), expected_dir);
    assert!(expected_dir.join("run.json").is_file());
    assert!(expected_dir.join("events.jsonl").is_file());
    assert!(expected_dir.join(".lock").is_file());
    assert_eq!(store.load_run().unwrap(), snapshot);

    // plan.json 原子写入与覆盖
    let plan = sample_plan();
    store.save_plan(&plan).unwrap();
    assert_eq!(store.load_plan().unwrap(), plan);
    let updated_plan = sample_plan();
    store.save_plan(&updated_plan).unwrap();
    assert_eq!(store.load_plan().unwrap().tasks, updated_plan.tasks);

    // 事件 JSONL 追加与 seq 单调
    let ev1 = store
        .append_event(&ClusterEvent::PlanStarted {
            planner: "test".into(),
        })
        .unwrap();
    assert_eq!(ev1.seq, 1);
    let ev2 = store
        .append_event(&ClusterEvent::PlanCreated { plan: plan.clone() })
        .unwrap();
    assert_eq!(ev2.seq, 2);
    let events = store.read_events().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].seq, 1);
    assert_eq!(events[1].seq, 2);
    assert!(matches!(events[1].event, ClusterEvent::PlanCreated { .. }));

    // Planner 原始输出
    let raw_path = store
        .save_planner_attempt(1, "{\"goal\":\"第一次\"}")
        .unwrap();
    assert_eq!(
        raw_path,
        expected_dir.join("planner").join("attempt-1.raw.txt")
    );
    assert_eq!(
        store.load_planner_attempt(1).unwrap().as_deref(),
        Some("{\"goal\":\"第一次\"}")
    );
    store
        .save_planner_attempt(1, "{\"goal\":\"覆盖后\"}")
        .unwrap();
    assert_eq!(
        store.load_planner_attempt(1).unwrap().as_deref(),
        Some("{\"goal\":\"覆盖后\"}")
    );

    // 任务快照
    let task_snapshot = sample_task_snapshot(TaskStatus::Running);
    store.save_task(&task_snapshot).unwrap();
    let loaded = store.load_task("t1").unwrap().unwrap();
    assert_eq!(loaded, task_snapshot);
    let mut completed = sample_task_snapshot(TaskStatus::Completed);
    completed.tokens_used = 99;
    store.save_task(&completed).unwrap();
    assert_eq!(store.load_task("t1").unwrap().unwrap().tokens_used, 99);
    assert_eq!(store.load_tasks().unwrap().len(), 1);

    // 校验结果
    let verification = sample_verification();
    let verification_path = store.save_verification(&verification).unwrap();
    assert_eq!(
        verification_path,
        expected_dir
            .join("tasks")
            .join("t1")
            .join("verifications")
            .join("attempt-1.json")
    );
    assert_eq!(
        store.load_verification("t1", 1).unwrap().unwrap(),
        verification
    );
    assert!(store.load_verification("t1", 2).unwrap().is_none());

    // 报告与汇总
    let report_path = store.write_report("# 报告\n").unwrap();
    assert_eq!(report_path, expected_dir.join("report.md"));
    assert_eq!(fs::read_to_string(&report_path).unwrap(), "# 报告\n");

    // 原子写不残留临时文件
    let leftovers: Vec<String> = fs::read_dir(&expected_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".tmp-"))
        .collect();
    assert!(leftovers.is_empty(), "不应残留临时文件：{leftovers:?}");

    drop(store);

    // 重新打开后 seq 从已有最大值继续
    let mut reopened = RunStore::open_existing(home.path(), run_id).unwrap();
    assert_eq!(reopened.load_run().unwrap(), snapshot);
    assert_eq!(reopened.load_plan().unwrap(), updated_plan);
    assert_eq!(reopened.load_task("t1").unwrap().unwrap().tokens_used, 99);
    let ev3 = reopened
        .append_event(&ClusterEvent::RunResumed { from_seq: 2 })
        .unwrap();
    assert_eq!(ev3.seq, 3);
    assert_eq!(reopened.read_events().unwrap().len(), 3);
}

#[test]
fn test_run_store_file_lock_prevents_concurrent_access() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-lock-1";
    let snapshot = RunSnapshot::new(sample_run_meta(run_id));
    let store = RunStore::create(home.path(), &snapshot).unwrap();

    let error = RunStore::open_existing(home.path(), run_id).unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("占用") || message.contains("文件锁"),
        "应提示文件锁被占用：{message}"
    );

    // 同一 Run ID 不能再次创建
    let create_error = RunStore::create(home.path(), &snapshot).unwrap_err();
    assert!(create_error.to_string().contains("已存在"));

    drop(store);
    let reopened = RunStore::open_existing(home.path(), run_id).unwrap();
    assert_eq!(reopened.run_id(), run_id);
}

#[test]
fn test_run_store_rejects_invalid_ids_and_missing_run() {
    let home = tempfile::tempdir().unwrap();
    let missing = RunStore::open_existing(home.path(), "run-missing").unwrap_err();
    assert!(missing.to_string().contains("不存在"));

    let invalid = RunStore::open_existing(home.path(), "../escape").unwrap_err();
    assert!(invalid.to_string().contains("不合法"));

    let bad_meta = sample_run_meta("run/bad");
    let snapshot = RunSnapshot::new(bad_meta);
    assert!(RunStore::create(home.path(), &snapshot).is_err());
}

#[test]
fn test_run_store_repairs_corrupted_trailing_event_line() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-tail-1";
    let snapshot = RunSnapshot::new(sample_run_meta(run_id));
    let mut store = RunStore::create(home.path(), &snapshot).unwrap();
    let events_path = run_dir(home.path(), run_id).join("events.jsonl");
    store
        .append_event(&ClusterEvent::PlanStarted {
            planner: "test".into(),
        })
        .unwrap();
    drop(store);

    // 模拟崩溃：最后一行只写了一部分且没有换行
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&events_path)
        .unwrap();
    file.write_all(b"{\"seq\":2,\"ts\":\"broken\"").unwrap();
    file.flush().unwrap();

    let mut reopened = RunStore::open_existing(home.path(), run_id).unwrap();
    let events = reopened.read_events().unwrap();
    assert_eq!(events.len(), 1, "残缺的最后一行应被忽略/截断");
    assert_eq!(events[0].seq, 1);

    let next = reopened
        .append_event(&ClusterEvent::RunResumed { from_seq: 1 })
        .unwrap();
    assert_eq!(next.seq, 2);
    drop(reopened);

    // 修复后再次打开应能读取完整两行，而不是中间夹着坏行
    let final_store = RunStore::open_existing(home.path(), run_id).unwrap();
    let all = final_store.read_events().unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].seq, 1);
    assert_eq!(all[1].seq, 2);
}

#[test]
fn test_run_store_persists_task_status_and_summary_roundtrip() {
    let home = tempfile::tempdir().unwrap();
    let run_id = "run-summary-1";
    let store = RunStore::create(home.path(), &RunSnapshot::new(sample_run_meta(run_id))).unwrap();
    let mut meta_snapshot = store.load_run().unwrap();
    meta_snapshot.status = RunStatus::Completed;
    meta_snapshot.total_tokens = 123;
    meta_snapshot.total_turns = 4;
    store.save_run(&meta_snapshot).unwrap();
    assert_eq!(store.load_run().unwrap().status, RunStatus::Completed);
    assert_eq!(store.load_run().unwrap().total_tokens, 123);

    // 任务目录隔离：不同任务写不同文件
    let mut t2 = sample_task_snapshot(TaskStatus::Pending);
    t2.task_id = "t2".into();
    store.save_task(&t2).unwrap();
    assert_eq!(store.load_tasks().unwrap().len(), 1);
    assert_eq!(
        store.load_task("t2").unwrap().unwrap().status,
        TaskStatus::Pending
    );
    assert!(store.task_dir("t2").join("task.json").is_file());
    assert!(!fs::read_dir(store.task_dir("t2"))
        .unwrap()
        .flatten()
        .any(|entry| entry.file_name().to_string_lossy().contains(".tmp-")));
}
