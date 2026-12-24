//! M1.0 Planner 集成测试：使用脚本化 mock Provider 验证工具调用拆解、修复重试、回退与上下文收集。

use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use qihive::cluster::{
    collect_plan_input, load_and_validate_plan_file, LlmPlanner, PlanInput, PlanInputOptions,
    PlanValidationOptions, Planner, PlannerFallback, PlannerOptions, VerifyCommandPolicy,
};
use qihive::error::AppError;
use qihive::provider::{ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent};
use serde_json::{json, Value};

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

    fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Provider for ScriptedProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "mock-planner"
    }

    fn stream_chat(&self, request: ChatRequest) -> ProviderStream {
        self.requests.lock().unwrap().push(request);
        let events = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| vec![done()]);
        Box::pin(futures_util::stream::iter(events))
    }
}

fn done() -> StreamEvent {
    StreamEvent::Done {
        stop_reason: Some("stop".into()),
    }
}

fn text(value: &str) -> StreamEvent {
    StreamEvent::TextDelta(value.to_string())
}

fn tool_call(name: &str, arguments: Value) -> StreamEvent {
    StreamEvent::ToolCallComplete {
        index: 0,
        id: "call_plan".into(),
        name: name.into(),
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

fn valid_plan_json() -> Value {
    json!({
        "goal": "实现登录功能",
        "notes": "拆成接口与测试",
        "tasks": [
            {
                "id": "api",
                "title": "定义登录接口",
                "description": "创建登录请求与响应结构",
                "kind": "implement",
                "depends_on": [],
                "files_hint": ["src/auth.rs"],
                "write_scope": ["src/auth.rs"],
                "acceptance_criteria": ["cargo check 通过"],
                "verify_commands": ["cargo check"]
            },
            {
                "id": "tests",
                "title": "编写登录测试",
                "description": "覆盖登录成功与失败场景",
                "kind": "test",
                "depends_on": ["api"],
                "files_hint": ["tests/login.rs"],
                "write_scope": ["tests"],
                "acceptance_criteria": ["cargo test 通过"],
                "verify_commands": ["cargo test --workspace"]
            }
        ]
    })
}

fn options(fallback: PlannerFallback) -> PlannerOptions {
    PlannerOptions {
        fallback,
        ..PlannerOptions::default()
    }
}

#[tokio::test]
async fn test_llm_planner_uses_forced_submit_plan_tool_call() {
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        text("我先拆解一下任务。"),
        tool_call("submit_plan", valid_plan_json()),
        done(),
    ]]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::SingleTask));
    let input = PlanInput::minimal("实现登录功能", 3, 12);
    let plan = planner.plan(&input).await.unwrap();

    assert_eq!(plan.metadata.planner, "llm");
    assert!(!plan.metadata.repaired);
    assert!(!plan.metadata.degraded);
    assert_eq!(plan.metadata.raw_attempts, 1);
    assert!(plan.metadata.warnings.is_empty());
    assert_eq!(plan.tasks.len(), 2);
    assert_eq!(plan.tasks[0].id, "api");
    assert_eq!(plan.tasks[1].depends_on, vec!["api"]);
    assert_eq!(plan.tasks[0].verify_commands, vec!["cargo check"]);

    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.tools.len(), 1);
    assert_eq!(request.tools[0].name, "submit_plan");
    assert_eq!(
        request
            .tool_choice
            .as_ref()
            .map(|choice| choice.name.as_str()),
        Some("submit_plan")
    );
    assert_eq!(request.max_output_tokens, 4096);
    assert!(request.system.contains("submit_plan"));
    assert_eq!(request.messages.len(), 1);
    assert!(request.messages[0].content.contains("实现登录功能"));
    assert!(request.messages[0].content.contains("Cargo.toml"));
}

#[tokio::test]
async fn test_llm_planner_repairs_invalid_plan_once() {
    let mut invalid = valid_plan_json();
    invalid["tasks"][1]["depends_on"] = json!(["missing-task"]);
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![tool_call("submit_plan", invalid.clone()), done()],
        vec![tool_call("submit_plan", valid_plan_json()), done()],
    ]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::SingleTask));
    let input = PlanInput::minimal("实现登录功能", 3, 12);
    let plan = planner.plan(&input).await.unwrap();

    assert!(plan.metadata.repaired, "第二次才通过校验应标记 repaired");
    assert_eq!(plan.metadata.raw_attempts, 2);
    assert!(!plan.metadata.degraded);
    assert_eq!(plan.tasks.len(), 2);

    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    let repair_request = &requests[1];
    assert_eq!(
        repair_request
            .tool_choice
            .as_ref()
            .map(|choice| choice.name.as_str()),
        Some("submit_plan")
    );
    assert_eq!(repair_request.messages.len(), 3);
    assert_eq!(
        repair_request.messages[0].role,
        qihive::provider::Role::User
    );
    assert_eq!(
        repair_request.messages[1].role,
        qihive::provider::Role::Assistant
    );
    assert!(repair_request.messages[1].content.contains("missing-task"));
    let repair_prompt = &repair_request.messages[2].content;
    assert!(repair_prompt.contains("未通过本地校验"));
    assert!(repair_prompt.contains("unknown_dependency"));
    assert!(repair_prompt.contains("missing-task"));
}

#[tokio::test]
async fn test_llm_planner_two_invalid_responses_fallback_single_task() {
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            StreamEvent::ToolCallComplete {
                index: 0,
                id: "call_plan".into(),
                name: "submit_plan".into(),
                arguments: "not-json".into(),
            },
            done(),
        ],
        vec![text("仍然不是合法 JSON"), done()],
    ]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::SingleTask));
    let input = PlanInput::minimal("给项目补一个 README", 2, 12);
    let plan = planner.plan(&input).await.unwrap();

    assert_eq!(plan.metadata.planner, "fallback_single");
    assert!(plan.metadata.degraded);
    assert_eq!(plan.metadata.raw_attempts, 2);
    assert_eq!(plan.tasks.len(), 1);
    assert_eq!(plan.tasks[0].id, "task-1");
    assert_eq!(plan.tasks[0].title, "给项目补一个 README");
    assert_eq!(plan.tasks[0].acceptance_criteria.len(), 1);
    assert!(
        plan.tasks[0]
            .verify_commands
            .contains(&"cargo test".to_string()),
        "回退计划应保留本地探测的校验命令"
    );
    assert!(plan
        .metadata
        .warnings
        .iter()
        .any(|warning| warning.contains("降级为单任务")));
    assert_eq!(provider.requests().len(), 2);
}

#[tokio::test]
async fn test_llm_planner_abort_strategy_returns_plan_invalid_error() {
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            StreamEvent::ToolCallComplete {
                index: 0,
                id: "call_plan".into(),
                name: "submit_plan".into(),
                arguments: "not-json".into(),
            },
            done(),
        ],
        vec![text("仍然不是合法 JSON"), done()],
    ]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::Abort));
    let input = PlanInput::minimal("实现功能", 3, 12);
    let error = planner.plan(&input).await.unwrap_err();
    match error {
        AppError::PlanInvalid(message) => {
            assert!(message.contains("仍未产出合法计划"));
            assert!(message.contains("invalid_json"));
        }
        other => panic!("应返回 PlanInvalid 错误，实际：{other:?}"),
    }
    assert_eq!(provider.requests().len(), 2);
}

#[tokio::test]
async fn test_llm_planner_switches_to_text_mode_when_tool_choice_unsupported() {
    let fenced = format!("```json\n{}\n```", valid_plan_json());
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![error_event(
            "OpenAI 兼容接口返回 HTTP 400：请求参数被拒绝。服务端返回：Unrecognized request argument supplied: tool_choice",
        )],
        vec![text(&fenced), done()],
    ]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::SingleTask));
    let input = PlanInput::minimal("实现登录功能", 3, 12);
    let plan = planner.plan(&input).await.unwrap();

    assert_eq!(plan.metadata.planner, "llm");
    assert!(!plan.metadata.degraded);
    assert!(!plan.metadata.repaired);
    assert_eq!(plan.metadata.raw_attempts, 1);
    assert!(plan
        .metadata
        .warnings
        .iter()
        .any(|warning| warning.contains("tool_choice")));
    assert!(plan
        .metadata
        .warnings
        .iter()
        .any(|warning| warning.contains("文本 JSON 模式")));

    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].tool_choice.is_some());
    assert_eq!(requests[0].tools.len(), 1);
    assert!(requests[1].tool_choice.is_none());
    assert!(requests[1].tools.is_empty());
    assert!(requests[1].system.contains("json 代码块"));
}

#[tokio::test]
async fn test_llm_planner_parses_text_json_when_gateway_ignores_tool_choice() {
    let fenced = format!("这里是计划：\n```json\n{}\n```", valid_plan_json());
    let provider = Arc::new(ScriptedProvider::new(vec![vec![text(&fenced), done()]]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::SingleTask));
    let input = PlanInput::minimal("实现登录功能", 3, 12);
    let plan = planner.plan(&input).await.unwrap();
    assert_eq!(plan.metadata.planner, "llm");
    assert_eq!(plan.metadata.raw_attempts, 1);
    assert_eq!(provider.requests().len(), 1);
}

#[tokio::test]
async fn test_llm_planner_provider_auth_error_propagates_without_fallback() {
    let provider = Arc::new(ScriptedProvider::new(vec![vec![error_event(
        "Anthropic 接口返回 HTTP 401：鉴权失败：请检查 --api-key",
    )]]));
    let planner = LlmPlanner::new(provider.clone(), options(PlannerFallback::SingleTask));
    let input = PlanInput::minimal("实现登录功能", 3, 12);
    let error = planner.plan(&input).await.unwrap_err();
    match error {
        AppError::Message(message) => {
            assert!(message.contains("Planner 模型调用失败"));
            assert!(message.contains("401"));
        }
        other => panic!("鉴权错误应直接返回 Message 错误，实际：{other:?}"),
    }
    assert_eq!(provider.requests().len(), 1, "鉴权错误不应触发修复或回退");
}

#[test]
fn test_plan_file_planner_loads_valid_and_rejects_invalid_strictly() {
    let dir = tempfile::tempdir().unwrap();
    let valid_path = dir.path().join("plan.json");
    fs::write(&valid_path, valid_plan_json().to_string()).unwrap();
    let validation_options =
        PlanValidationOptions::new("plan_file", 12, VerifyCommandPolicy::default());
    let plan = load_and_validate_plan_file(&valid_path, &validation_options).unwrap();
    assert_eq!(plan.metadata.planner, "plan_file");
    assert_eq!(plan.tasks.len(), 2);

    // 兼容 qihive plan --json 输出的带 metadata 的完整 Plan JSON
    let roundtrip_path = dir.path().join("plan-with-metadata.json");
    fs::write(
        &roundtrip_path,
        serde_json::to_string_pretty(&plan).unwrap(),
    )
    .unwrap();
    let reloaded = load_and_validate_plan_file(&roundtrip_path, &validation_options).unwrap();
    assert_eq!(reloaded.metadata.planner, "plan_file");
    assert_eq!(reloaded.tasks, plan.tasks);

    let invalid_path = dir.path().join("invalid-plan.json");
    let mut invalid = valid_plan_json();
    invalid["tasks"][0]["depends_on"] = json!(["ghost"]);
    fs::write(&invalid_path, invalid.to_string()).unwrap();
    let error = load_and_validate_plan_file(&invalid_path, &validation_options).unwrap_err();
    match error {
        AppError::PlanInvalid(message) => {
            assert!(message.contains("计划校验失败"));
            assert!(message.contains("ghost"));
        }
        other => panic!("应返回 PlanInvalid 错误，实际：{other:?}"),
    }

    let missing_error =
        load_and_validate_plan_file(&dir.path().join("missing.json"), &validation_options)
            .unwrap_err();
    assert!(missing_error.to_string().contains("读取计划文件失败"));
}

fn git(cwd: &Path, args: &[&str]) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .map(|output| output.status.success())
        .unwrap_or(false)
}

#[test]
fn test_collect_plan_input_from_git_repo() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    if !git(repo, &["init", "-b", "main"]) {
        panic!("测试环境需要可用的 git 命令");
    }
    git(repo, &["config", "user.name", "Qihive Test"]);
    git(repo, &["config", "user.email", "qihive-test@example.com"]);
    fs::write(repo.join("Cargo.toml"), "[package]\nname = \"demo\"\n").unwrap();
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::write(repo.join("src/main.rs"), "fn main() {}\n").unwrap();
    fs::write(
        repo.join("README.md"),
        "# Demo 项目\n用于测试规划上下文。\n",
    )
    .unwrap();
    assert!(git(repo, &["add", "-A"]));
    assert!(git(repo, &["commit", "-m", "init"]));

    let input = collect_plan_input(
        repo,
        "为 Demo 添加登录功能",
        PlanInputOptions {
            agents: 3,
            max_tasks: 10,
            max_attempts: 3,
            verify_policy: VerifyCommandPolicy::new(),
            plan_hint: Some("保持向后兼容".into()),
        },
    )
    .unwrap();
    assert_eq!(input.goal, "为 Demo 添加登录功能");
    assert!(input.repo_root.is_some());
    assert_eq!(input.base_commit.len(), 40);
    assert_eq!(input.current_branch, "main");
    assert!(!input.working_tree_dirty);
    assert!(input.file_tree.contains(&"Cargo.toml".to_string()));
    assert!(input.file_tree.contains(&"src/".to_string()));
    assert!(input.file_tree.contains(&"src/main.rs".to_string()));
    assert_eq!(input.suggested_verify_commands, vec!["cargo test"]);
    assert_eq!(
        input.verify_command_policy.detected_commands,
        vec!["cargo test"]
    );
    assert!(input
        .key_file_excerpts
        .iter()
        .any(|excerpt| excerpt.path == "README.md" && excerpt.content.contains("Demo 项目")));
    assert_eq!(input.plan_hint.as_deref(), Some("保持向后兼容"));
    assert_eq!(input.agents, 3);
    assert_eq!(input.max_tasks, 10);

    // 工作区出现未提交改动后应被标记为 dirty
    fs::write(repo.join("new-file.txt"), "dirty").unwrap();
    let dirty_input = collect_plan_input(
        repo,
        "继续",
        PlanInputOptions {
            agents: 1,
            max_tasks: 12,
            max_attempts: 4,
            verify_policy: VerifyCommandPolicy::new(),
            plan_hint: None,
        },
    )
    .unwrap();
    assert!(dirty_input.working_tree_dirty);

    // 非 git 目录应给出清晰中文错误
    let outside = tempfile::tempdir().unwrap();
    let error = collect_plan_input(
        outside.path(),
        "目标",
        PlanInputOptions {
            agents: 1,
            max_tasks: 12,
            max_attempts: 3,
            verify_policy: VerifyCommandPolicy::new(),
            plan_hint: None,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("git 仓库"));
}

#[test]
fn test_collect_plan_input_rejects_empty_goal_and_invalid_limits() {
    let dir = tempfile::tempdir().unwrap();
    let base = PlanInputOptions {
        agents: 1,
        max_tasks: 12,
        max_attempts: 3,
        verify_policy: VerifyCommandPolicy::default(),
        plan_hint: None,
    };
    assert!(collect_plan_input(dir.path(), "   ", base.clone())
        .unwrap_err()
        .to_string()
        .contains("不能为空"));
    let mut bad_agents = base.clone();
    bad_agents.agents = 0;
    assert!(collect_plan_input(dir.path(), "目标", bad_agents).is_err());
    let mut bad_max_tasks = base.clone();
    bad_max_tasks.max_tasks = 0;
    assert!(collect_plan_input(dir.path(), "目标", bad_max_tasks).is_err());
    let mut bad_attempts = base;
    bad_attempts.max_attempts = 9;
    assert!(collect_plan_input(dir.path(), "目标", bad_attempts).is_err());
}
