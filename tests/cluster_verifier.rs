//! M1.3 Verifier 组件集成测试：
//! 在真实临时 git 仓库中验证静态检查、CommandVerifier、LlmVerifier（只读工具/解析重试）
//! 与 CompositeVerifier 的 auto/commands/llm/none 组合行为，以及校验用量预算记账。

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use qihive::cluster::{
    standalone_bus, BudgetLedger, ClusterEvent, CompositeVerifier, LlmVerifier, RunBudget, Task,
    TaskKind, Verdict, VerificationContext, Verifier, VerifyMode, VerifySettings,
    SUBMIT_VERIFICATION_TOOL_NAME,
};
use qihive::provider::{ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent};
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
        "mock-verifier"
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

struct Fixture {
    _dir: tempfile::TempDir,
    repo: PathBuf,
    base: String,
    head: String,
    changed_files: Vec<String>,
    diff_text: String,
    diff_stat: String,
}

fn build_fixture(initial: &str, modified: Option<&str>) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    assert!(git(&repo, &["init", "-b", "main"]).status.success());
    git_ok(&repo, &["config", "user.name", "Test"]);
    git_ok(&repo, &["config", "user.email", "test@example.com"]);
    git_ok(&repo, &["config", "core.autocrlf", "false"]);
    git_ok(&repo, &["config", "commit.gpgsign", "false"]);
    fs::write(repo.join("README.md"), "# Demo\n").unwrap();
    fs::write(repo.join("status.txt"), initial).unwrap();
    git_ok(&repo, &["add", "-A"]);
    git_ok(&repo, &["commit", "-m", "init"]);
    let base = git_ok(&repo, &["rev-parse", "HEAD"]);
    let head = if let Some(content) = modified {
        fs::write(repo.join("status.txt"), content).unwrap();
        git_ok(&repo, &["add", "-A"]);
        git_ok(&repo, &["commit", "-m", "change"]);
        git_ok(&repo, &["rev-parse", "HEAD"])
    } else {
        base.clone()
    };
    let range = format!("{base}..{head}");
    let diff_text = git_ok(&repo, &["diff", "--binary", &range]);
    let diff_stat = git_ok(&repo, &["diff", "--shortstat", &range]);
    let files_text = git_ok(&repo, &["diff", "--name-only", &range]);
    let changed_files = files_text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    Fixture {
        _dir: dir,
        repo,
        base,
        head,
        changed_files,
        diff_text,
        diff_stat,
    }
}

fn task_with_commands(id: &str, commands: &[&str], kind: TaskKind) -> Task {
    let mut task = Task::new(id, "校验测试任务", "请修改 status.txt 使其满足验收标准");
    task.kind = kind;
    task.acceptance_criteria = vec!["status.txt 内容满足要求".to_string()];
    task.verify_commands = commands.iter().map(|item| item.to_string()).collect();
    task
}

fn make_context<'a>(
    fixture: &'a Fixture,
    task: &'a Task,
    ledger: &Arc<BudgetLedger>,
    settings: VerifySettings,
    bus: Option<Arc<qihive::cluster::ClusterEventBus>>,
    cancel: &CancellationToken,
) -> VerificationContext<'a> {
    VerificationContext {
        goal: "为 Demo 添加示例功能",
        task,
        attempt: 1,
        worktree: &fixture.repo,
        base_commit: &fixture.base,
        head_commit: &fixture.head,
        diff_stat: &fixture.diff_stat,
        diff_text: &fixture.diff_text,
        diff_sha256: "diff-sha-test",
        changed_files: &fixture.changed_files,
        worker_outcome: None,
        budget: ledger.clone(),
        bus,
        cancel: cancel.clone(),
        settings,
        command_checks: Vec::new(),
    }
}

fn test_ledger() -> Arc<BudgetLedger> {
    Arc::new(BudgetLedger::new(RunBudget::default()))
}

fn settings_no_auto() -> VerifySettings {
    VerifySettings {
        auto_detect: false,
        ..VerifySettings::default()
    }
}

fn passed_submission_script() -> Vec<StreamEvent> {
    vec![
        tool_call(
            0,
            "call_verify",
            SUBMIT_VERIFICATION_TOOL_NAME,
            serde_json::json!({
                "verdict": "passed",
                "score": 0.95,
                "summary": "变更满足验收标准",
                "issues": []
            }),
        ),
        usage(30, 10),
        done("tool_calls"),
    ]
}

#[tokio::test]
async fn test_composite_auto_runs_command_then_llm_and_audits() {
    let fixture = build_fixture("NOT READY\n", Some("READY\n"));
    let task = task_with_commands(
        "t1",
        &["git grep -q READY -- status.txt"],
        TaskKind::Implement,
    );
    let provider = Arc::new(ScriptedProvider::new(vec![passed_submission_script()]));
    let llm = Arc::new(LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    ));
    let verifier = CompositeVerifier::new(VerifyMode::Auto).with_llm(llm);
    let ledger = test_ledger();
    let bus = standalone_bus();
    let mut receiver = bus.subscribe();
    let cancel = CancellationToken::new();
    let ctx = make_context(
        &fixture,
        &task,
        &ledger,
        settings_no_auto(),
        Some(bus.clone()),
        &cancel,
    );

    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert!(result.passed);
    assert!(!result.degraded);
    assert_eq!(result.verifier, "composite");
    assert_eq!(result.score, Some(0.95));
    assert_eq!(result.commit_sha.as_deref(), Some(fixture.head.as_str()));
    assert_eq!(result.diff_sha256.as_deref(), Some("diff-sha-test"));
    let check_names: Vec<&str> = result
        .checks
        .iter()
        .map(|check| check.name.as_str())
        .collect();
    assert!(check_names.contains(&"static:diff_check"));
    assert!(check_names.contains(&"static:conflict_markers"));
    assert!(check_names.contains(&"command:git grep -q READY -- status.txt"));
    assert!(check_names.contains(&"llm:acceptance"));
    assert!(
        result
            .checks
            .iter()
            .find(|check| check.name.starts_with("command:"))
            .unwrap()
            .passed
    );

    // 命令先执行并通过，随后只读 LLM Verifier 调用一次
    assert_eq!(provider.request_count(), 1);
    let requests = provider.requests();
    let request = &requests[0];
    let tool_names: Vec<&str> = request
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    assert!(tool_names.contains(&SUBMIT_VERIFICATION_TOOL_NAME));
    assert!(tool_names.contains(&"read_file"));
    assert!(tool_names.contains(&"list_dir"));
    assert!(tool_names.contains(&"grep"));
    assert!(!tool_names.contains(&"write_file"));
    assert!(!tool_names.contains(&"edit_file"));
    assert!(!tool_names.contains(&"run_shell"));
    let prompt_text = request
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(prompt_text.contains("READY"));
    assert!(prompt_text.contains("CommandVerifier 预运行结果摘要"));
    assert!(prompt_text.contains("验收标准"));

    // 校验用量计入预算账本 Verifier 作用域与任务/运行总量
    assert_eq!(ledger.verifier_used(), 40);
    assert_eq!(ledger.task_used("t1"), 40);
    assert_eq!(ledger.run_used(), 40);

    // 校验命令放行写入 ShellAudit
    let mut audits = Vec::new();
    while let Ok(event) = receiver.try_recv() {
        if let ClusterEvent::ShellAudit {
            command, allowed, ..
        } = &event.event
        {
            audits.push((command.clone(), *allowed));
        }
    }
    assert!(audits
        .iter()
        .any(|(command, allowed)| command == "git grep -q READY -- status.txt" && *allowed));
}

#[tokio::test]
async fn test_composite_auto_short_circuits_on_failed_command() {
    let fixture = build_fixture("NOT READY\n", Some("STILL BROKEN\n"));
    let task = task_with_commands(
        "t1",
        &["git grep -q READY -- status.txt"],
        TaskKind::Implement,
    );
    let provider = Arc::new(ScriptedProvider::new(vec![passed_submission_script()]));
    let llm = Arc::new(LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    ));
    let verifier = CompositeVerifier::new(VerifyMode::Auto).with_llm(llm);
    let ledger = test_ledger();
    let cancel = CancellationToken::new();
    let ctx = make_context(&fixture, &task, &ledger, settings_no_auto(), None, &cancel);

    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Failed);
    assert!(!result.passed);
    assert!(!result.degraded);
    assert_eq!(result.verifier, "command");
    assert_eq!(
        provider.request_count(),
        0,
        "命令失败后不应再调用 LLM Verifier"
    );
    let feedback = result.feedback.as_ref().expect("失败结果必须包含 feedback");
    assert!(feedback.contains("校验命令未通过"));
    assert!(feedback.contains("git grep -q READY"));
    assert!(feedback.contains("退出码 1"));
    assert!(result
        .issues
        .iter()
        .any(|issue| issue.message.contains("校验命令失败")));
    let failed_check = result
        .checks
        .iter()
        .find(|check| check.name.starts_with("command:"))
        .unwrap();
    assert!(!failed_check.passed);
    assert_eq!(failed_check.exit_code, Some(1));
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "static:diff_check" && check.passed));
}

#[tokio::test]
async fn test_composite_static_checks_zero_diff_docs_conflict_marker_and_none_mode() {
    let fixture = build_fixture("NOT READY\n", Some("READY\n"));
    let ledger = test_ledger();
    let cancel = CancellationToken::new();

    // 无命令且无 LLM：静态检查通过并标记 degraded
    let task = task_with_commands("t1", &[], TaskKind::Implement);
    let verifier = CompositeVerifier::new(VerifyMode::Auto);
    let ctx = make_context(&fixture, &task, &ledger, settings_no_auto(), None, &cancel);
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert!(result.passed);
    assert!(result.degraded);
    assert_eq!(result.verifier, "static");
    assert!(result
        .degraded_reason
        .as_deref()
        .unwrap_or_default()
        .contains("静态检查"));
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "static:diff_present" && check.passed));

    // 代码任务无 diff -> 静态检查失败
    let empty_fixture = build_fixture("READY\n", None);
    let code_task = task_with_commands("t1", &[], TaskKind::Implement);
    let ctx = make_context(
        &empty_fixture,
        &code_task,
        &ledger,
        settings_no_auto(),
        None,
        &cancel,
    );
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Failed);
    assert_eq!(result.verifier, "static");
    assert!(result.degraded);
    assert!(result.summary.contains("静态检查未通过"));
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "static:diff_present" && !check.passed));

    // 纯文档任务允许无 diff，但仍标记 degraded
    let docs_task = task_with_commands("t1", &[], TaskKind::Docs);
    let ctx = make_context(
        &empty_fixture,
        &docs_task,
        &ledger,
        settings_no_auto(),
        None,
        &cancel,
    );
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert!(result.degraded);
    assert_eq!(result.verifier, "static");

    // 冲突标记扫描
    let conflict = "<<<<<<< HEAD\nREADY\n=======\nOTHER\n>>>>>>> branch\n";
    let conflict_fixture = build_fixture("NOT READY\n", Some(conflict));
    let ctx = make_context(
        &conflict_fixture,
        &task,
        &ledger,
        settings_no_auto(),
        None,
        &cancel,
    );
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Failed);
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "static:conflict_markers" && !check.passed));
    assert!(result
        .issues
        .iter()
        .any(|issue| issue.message.contains("冲突标记")
            && issue.file.as_deref() == Some("status.txt")));
    assert!(result
        .feedback
        .as_deref()
        .unwrap_or_default()
        .contains("静态检查未通过"));

    // git diff --check 空白错误
    let whitespace_fixture = build_fixture("NOT READY\n", Some("READY   \n"));
    let ctx = make_context(
        &whitespace_fixture,
        &task,
        &ledger,
        settings_no_auto(),
        None,
        &cancel,
    );
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Failed);
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "static:diff_check" && !check.passed));

    // --verify none 跳过校验并带 unverified 标记
    let none_verifier = CompositeVerifier::new(VerifyMode::None);
    let ctx = make_context(&fixture, &task, &ledger, settings_no_auto(), None, &cancel);
    let result = none_verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert!(result.passed);
    assert!(result.unverified);
    assert!(result.degraded);
    assert_eq!(result.verifier, "none");
    assert!(result.summary.contains("--verify none"));
    assert!(result.verdict_label().contains("跳过"));
}

#[tokio::test]
async fn test_llm_verifier_parse_retry_text_json_and_failures() {
    let fixture = build_fixture("NOT READY\n", Some("READY\n"));
    let task = task_with_commands("t1", &[], TaskKind::Implement);
    let ledger = test_ledger();
    let cancel = CancellationToken::new();
    let settings = settings_no_auto();

    // 第一次文本非法 JSON -> 携带 Schema 错误重试一次；第二次文本 JSON 通过
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![text("这不是合法 JSON"), done("stop")],
        vec![
            text(
                r#"{"verdict":"failed","summary":"缺少边界处理","issues":[{"severity":"error","message":"未处理空值","file":"status.txt","line":3,"suggestion":"补充空值校验"}]}"#,
            ),
            usage(20, 5),
            done("stop"),
        ],
    ]));
    let llm = LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    );
    let ctx = make_context(&fixture, &task, &ledger, settings.clone(), None, &cancel);
    let result = llm.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Failed);
    assert!(!result.passed);
    assert_eq!(result.verifier, "llm");
    assert_eq!(provider.request_count(), 2);
    let second_prompt = provider.requests()[1]
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(second_prompt.contains("上一次校验输出未通过解析"));
    assert!(second_prompt.contains("具体错误"));
    let feedback = result.feedback.as_ref().expect("失败应合成 feedback");
    assert!(feedback.contains("缺少边界处理"));
    assert!(feedback.contains("补充空值校验"));
    assert_eq!(result.issues[0].file.as_deref(), Some("status.txt"));
    assert_eq!(result.issues[0].line, Some(3));
    assert_eq!(ledger.verifier_used(), 25);
    assert_eq!(ledger.task_used("t1"), 25);

    // 两次都解析失败 -> Verdict::Error，不编造反馈
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![text("bad"), done("stop")],
        vec![text("still bad"), done("stop")],
    ]));
    let llm = LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    );
    let ctx = make_context(&fixture, &task, &ledger, settings.clone(), None, &cancel);
    let result = llm.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Error);
    assert!(!result.passed);
    assert_eq!(result.verifier, "llm");
    assert!(result.feedback.is_none());
    assert!(result.summary.contains("解析失败（已重试一次）"));
    assert_eq!(provider.request_count(), 2);
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "llm:acceptance" && !check.passed));

    // 模型调用连续报错 -> Verdict::Error
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![StreamEvent::Error {
            message: "模拟网络错误".into(),
            retryable: false,
            error_class: None,
        }],
        vec![StreamEvent::Error {
            message: "模拟网络错误".into(),
            retryable: false,
            error_class: None,
        }],
    ]));
    let llm = LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    );
    let ctx = make_context(&fixture, &task, &ledger, settings.clone(), None, &cancel);
    let result = llm.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Error);
    assert!(result.summary.contains("模型调用失败（已重试一次）"));
    assert_eq!(provider.request_count(), 2);

    // submit_verification 工具调用通过（独立只读工具集）
    let provider = Arc::new(ScriptedProvider::new(vec![passed_submission_script()]));
    let llm = LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    );
    let ctx = make_context(&fixture, &task, &ledger, settings, None, &cancel);
    let result = llm.verify(&ctx).await.unwrap();
    assert!(result.ok());
    assert_eq!(result.verifier, "llm");
    assert_eq!(result.score, Some(0.95));
    assert_eq!(provider.request_count(), 1);
    let requests = provider.requests();
    let tools: Vec<&str> = requests[0]
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    assert_eq!(
        tools,
        vec![
            "read_file",
            "list_dir",
            "grep",
            SUBMIT_VERIFICATION_TOOL_NAME
        ]
    );
}

#[tokio::test]
async fn test_composite_verify_commands_mode_and_llm_only_mode() {
    let fixture = build_fixture("NOT READY\n", Some("READY\n"));
    let ledger = test_ledger();
    let cancel = CancellationToken::new();
    let task = task_with_commands(
        "t1",
        &["git grep -q READY -- status.txt"],
        TaskKind::Implement,
    );

    // commands 模式：只跑命令，不调用 LLM
    let provider = Arc::new(ScriptedProvider::new(vec![passed_submission_script()]));
    let llm = Arc::new(LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    ));
    let verifier = CompositeVerifier::new(VerifyMode::Commands).with_llm(llm.clone());
    let ctx = make_context(&fixture, &task, &ledger, settings_no_auto(), None, &cancel);
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert_eq!(result.verifier, "command");
    assert_eq!(provider.request_count(), 0);

    // commands 模式但没有命令：静态检查降级
    let no_command_task = task_with_commands("t1", &[], TaskKind::Implement);
    let ctx = make_context(
        &fixture,
        &no_command_task,
        &ledger,
        settings_no_auto(),
        None,
        &cancel,
    );
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert!(result.degraded);
    assert_eq!(result.verifier, "static");

    // llm 模式：即使有命令也不执行命令，只做 LLM 审查
    let provider = Arc::new(ScriptedProvider::new(vec![passed_submission_script()]));
    let llm = Arc::new(LlmVerifier::new(
        provider.clone(),
        "openai",
        "mock-verifier",
        fixture.repo.join(".qihive-home"),
    ));
    let verifier = CompositeVerifier::new(VerifyMode::Llm).with_llm(llm);
    let ctx = make_context(&fixture, &task, &ledger, settings_no_auto(), None, &cancel);
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert_eq!(result.verifier, "llm");
    assert!(result
        .checks
        .iter()
        .all(|check| !check.name.starts_with("command:")));
    assert_eq!(provider.request_count(), 1);
}

#[tokio::test]
async fn test_command_verifier_detected_commands_and_cli_append() {
    let fixture = build_fixture("NOT READY\n", Some("READY\n"));
    let ledger = test_ledger();
    let cancel = CancellationToken::new();
    let task = task_with_commands("t1", &[], TaskKind::Implement);
    let settings = VerifySettings {
        auto_detect: true,
        cli_verify_commands: vec!["git grep -q READY -- status.txt".into()],
        detected_commands: vec!["git grep -q MISSING -- status.txt".into()],
        ..VerifySettings::default()
    };
    let verifier = CompositeVerifier::new(VerifyMode::Commands);
    let ctx = make_context(&fixture, &task, &ledger, settings.clone(), None, &cancel);
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Failed);
    assert_eq!(result.verifier, "command");
    let names: Vec<&str> = result
        .checks
        .iter()
        .map(|check| check.name.as_str())
        .collect();
    assert!(names.contains(&"command:git grep -q READY -- status.txt"));
    assert!(names.contains(&"command:git grep -q MISSING -- status.txt"));
    // 关闭自动探测后不再执行 detected_commands，只剩 CLI 追加命令并通过
    let mut no_auto = settings;
    no_auto.auto_detect = false;
    let ctx = make_context(&fixture, &task, &ledger, no_auto, None, &cancel);
    let result = verifier.verify(&ctx).await.unwrap();
    assert_eq!(result.verdict, Verdict::Passed);
    assert!(result
        .checks
        .iter()
        .any(|check| check.name == "command:git grep -q READY -- status.txt" && check.passed));
    assert!(!result
        .checks
        .iter()
        .any(|check| check.name.contains("MISSING")));
}
