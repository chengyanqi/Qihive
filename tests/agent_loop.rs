//! Agent 循环集成测试：mock Provider 驱动完整工具调用循环、权限确认、取消、预算与持久化恢复。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use qihive::agent::{
    Agent, AgentConfig, ApprovalDecision, ApprovalHandle, PermissionMode, SingleAgent,
};
use qihive::event::{AgentEvent, EventSink, FinishReason};
use qihive::provider::{ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent};
use qihive::session::Session;
use qihive::tools::ToolRegistry;
use serde_json::{json, Value};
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

    fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Provider for ScriptedProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "mock-model"
    }

    fn stream_chat(&self, request: ChatRequest) -> ProviderStream {
        self.requests.lock().unwrap().push(request);
        let events = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| vec![done("stop")]);
        Box::pin(futures_util::stream::iter(events))
    }
}

struct HangingProvider;

impl Provider for HangingProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::OpenAi
    }

    fn model(&self) -> &str {
        "hanging-model"
    }

    fn stream_chat(&self, _request: ChatRequest) -> ProviderStream {
        Box::pin(
            futures_util::stream::iter(vec![text("部分输出")])
                .chain(futures_util::stream::pending()),
        )
    }
}

#[derive(Clone, Default)]
struct EventCollector {
    events: Arc<Mutex<Vec<AgentEvent>>>,
}

impl EventCollector {
    fn all(&self) -> Vec<AgentEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl EventSink for EventCollector {
    fn emit(&self, event: AgentEvent) {
        self.events.lock().unwrap().push(event);
    }
}

fn text(value: &str) -> StreamEvent {
    StreamEvent::TextDelta(value.to_string())
}

fn tool_call(index: usize, id: &str, name: &str, arguments: Value) -> StreamEvent {
    StreamEvent::ToolCallComplete {
        index,
        id: id.to_string(),
        name: name.to_string(),
        arguments: arguments.to_string(),
    }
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

fn config(root: &Path, max_turns: u32, max_token_budget: u64) -> AgentConfig {
    AgentConfig {
        system_prompt: "你是测试助手".to_string(),
        max_turns,
        max_token_budget,
        max_output_tokens: 1024,
        root: root.to_path_buf(),
        provider_label: "openai".to_string(),
        model: "mock-model".to_string(),
    }
}

fn make_agent(
    provider: Arc<dyn Provider>,
    root: &Path,
    permission: PermissionMode,
    max_turns: u32,
    budget: u64,
) -> SingleAgent {
    SingleAgent::new(
        provider,
        Arc::new(ToolRegistry::coding_default()),
        config(root, max_turns, budget),
        permission,
    )
}

fn assert_history_tool_results_valid(history: &[qihive::provider::ChatMessage]) {
    let mut pending: Vec<String> = Vec::new();
    for message in history {
        match message.role {
            qihive::provider::Role::Assistant => {
                pending = message
                    .tool_calls
                    .iter()
                    .map(|call| call.id.clone())
                    .collect();
            }
            qihive::provider::Role::Tool => {
                let id = message.tool_call_id.clone().unwrap_or_default();
                if let Some(position) = pending.iter().position(|item| item == &id) {
                    pending.remove(position);
                }
            }
            qihive::provider::Role::User => {
                assert!(
                    pending.is_empty(),
                    "上一条助手消息的工具调用缺少结果：{pending:?}"
                );
            }
        }
    }
    assert!(
        pending.is_empty(),
        "助手消息的工具调用缺少结果：{pending:?}"
    );
}

#[tokio::test]
async fn test_agent_executes_tool_loop_and_streams_events() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            text("我来写文件"),
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "hello.txt", "content": "你好，Qihive"}),
            ),
            usage(20, 8),
            done("tool_calls"),
        ],
        vec![text("已完成"), text("写入"), usage(30, 5), done("stop")],
    ]));
    let mut agent = make_agent(provider.clone(), &root, PermissionMode::Auto, 8, 100_000);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("写一个文件", CancellationToken::new(), &collector)
        .await;

    assert_eq!(outcome.reason, FinishReason::Completed);
    assert_eq!(outcome.turns, 2);
    assert_eq!(outcome.assistant_text, "已完成写入");
    assert_eq!(outcome.input_tokens, 50);
    assert_eq!(outcome.output_tokens, 13);
    assert_eq!(
        std::fs::read_to_string(root.join("hello.txt")).unwrap(),
        "你好，Qihive"
    );

    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].messages.len(), 1);
    assert_eq!(requests[0].system, "你是测试助手");
    assert_eq!(requests[1].messages.len(), 3);
    assert_eq!(requests[1].messages[1].tool_calls[0].name, "write_file");
    assert_eq!(
        requests[1].messages[2].tool_call_id.as_deref(),
        Some("call_1")
    );
    assert!(requests[1].messages[2].content.contains("已写入"));

    let history = agent.history();
    assert_eq!(history.len(), 4);
    assert_history_tool_results_valid(history);
    assert_eq!(agent.total_usage().total(), 63);

    let events = collector.all();
    let text_events: Vec<&String> = events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::TextDelta(value) => Some(value),
            _ => None,
        })
        .collect();
    assert_eq!(text_events, vec!["我来写文件", "已完成", "写入"]);
    assert!(events
        .iter()
        .any(|event| matches!(event, AgentEvent::ToolCallStarted { id, .. } if id == "call_1")));
    assert!(events.iter().any(|event| matches!(event, AgentEvent::ToolResult { id, is_error: false, .. } if id == "call_1")));
    let finished = events
        .iter()
        .filter(|event| matches!(event, AgentEvent::TurnFinished(_)))
        .count();
    assert_eq!(finished, 1);
    assert!(matches!(events.last(), Some(AgentEvent::TurnFinished(_))));
}

#[tokio::test]
async fn test_agent_deny_mode_blocks_write_without_yolo() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "denied.txt", "content": "x"}),
            ),
            done("tool_calls"),
        ],
        vec![text("工具被拒绝，未写入文件"), done("stop")],
    ]));
    let mut agent = make_agent(provider, &root, PermissionMode::Deny, 8, 100_000);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("写文件", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::Completed);
    assert!(!root.join("denied.txt").exists());
    let history = agent.history();
    assert_history_tool_results_valid(history);
    let tool_message = history
        .iter()
        .find(|message| message.role == qihive::provider::Role::Tool)
        .unwrap();
    assert!(tool_message.is_error);
    assert!(tool_message.content.contains("permission_denied"));
    assert!(tool_message.content.contains("--yolo"));
    let events = collector.all();
    assert!(!events
        .iter()
        .any(|event| matches!(event, AgentEvent::ApprovalRequested { .. })));
}

#[tokio::test]
async fn test_agent_ask_mode_allow_session_skips_later_prompts() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "a.txt", "content": "A"}),
            ),
            tool_call(
                1,
                "call_2",
                "write_file",
                json!({"path": "b.txt", "content": "B"}),
            ),
            done("tool_calls"),
        ],
        vec![text("两个文件都写好了"), done("stop")],
    ]));
    let approvals = ApprovalHandle::new();
    let collector = EventCollector::default();
    let events_ref = collector.events.clone();
    let handle_ref = approvals.clone();
    let sink = move |event: AgentEvent| {
        if let AgentEvent::ApprovalRequested { request_id, .. } = &event {
            handle_ref.resolve(request_id, ApprovalDecision::AllowSession);
        }
        events_ref.lock().unwrap().push(event);
    };
    let mut agent = make_agent(provider, &root, PermissionMode::Ask(approvals), 8, 100_000);
    let outcome = agent
        .run_turn("写两个文件", CancellationToken::new(), &sink)
        .await;
    assert_eq!(outcome.reason, FinishReason::Completed);
    assert_eq!(std::fs::read_to_string(root.join("a.txt")).unwrap(), "A");
    assert_eq!(std::fs::read_to_string(root.join("b.txt")).unwrap(), "B");
    let events = collector.all();
    let approval_requests = events
        .iter()
        .filter(|event| matches!(event, AgentEvent::ApprovalRequested { .. }))
        .count();
    assert_eq!(approval_requests, 1, "选择“本会话全部允许”后不应再次询问");
    assert!(events.iter().any(|event| matches!(
        event,
        AgentEvent::ApprovalResolved {
            allowed: true,
            remember: true,
            ..
        }
    )));
}

#[tokio::test]
async fn test_agent_ask_mode_deny_reports_tool_error() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "deny.txt", "content": "x"}),
            ),
            done("tool_calls"),
        ],
        vec![text("好的，不写入"), done("stop")],
    ]));
    let approvals = ApprovalHandle::new();
    let collector = EventCollector::default();
    let events_ref = collector.events.clone();
    let handle_ref = approvals.clone();
    let sink = move |event: AgentEvent| {
        if let AgentEvent::ApprovalRequested { request_id, .. } = &event {
            handle_ref.resolve(request_id, ApprovalDecision::Deny);
        }
        events_ref.lock().unwrap().push(event);
    };
    let mut agent = make_agent(provider, &root, PermissionMode::Ask(approvals), 8, 100_000);
    let outcome = agent
        .run_turn("写文件", CancellationToken::new(), &sink)
        .await;
    assert_eq!(outcome.reason, FinishReason::Completed);
    assert!(!root.join("deny.txt").exists());
    let history = agent.history();
    let tool_message = history
        .iter()
        .find(|message| message.role == qihive::provider::Role::Tool)
        .unwrap();
    assert!(tool_message.content.contains("用户拒绝了工具"));
    let events = collector.all();
    assert!(events
        .iter()
        .any(|event| matches!(event, AgentEvent::ApprovalResolved { allowed: false, .. })));
}

#[tokio::test]
async fn test_agent_cancel_during_stream_returns_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(HangingProvider);
    let cancel = CancellationToken::new();
    let collector = EventCollector::default();
    let events_ref = collector.events.clone();
    let cancel_ref = cancel.clone();
    let sink = move |event: AgentEvent| {
        if matches!(event, AgentEvent::TextDelta(_)) {
            cancel_ref.cancel();
        }
        events_ref.lock().unwrap().push(event);
    };
    let mut agent = make_agent(provider, &root, PermissionMode::Auto, 8, 100_000);
    let outcome = agent.run_turn("流式输出", cancel, &sink).await;
    assert_eq!(outcome.reason, FinishReason::Cancelled);
    assert_eq!(outcome.turns, 1);
    assert_eq!(
        agent.history().len(),
        1,
        "取消时不应把不完整的助手消息写入历史"
    );
    let events = collector.all();
    assert!(!events
        .iter()
        .any(|event| matches!(event, AgentEvent::Error { .. })));
    assert!(
        matches!(events.last(), Some(AgentEvent::TurnFinished(outcome)) if outcome.reason == FinishReason::Cancelled)
    );
}

#[tokio::test]
async fn test_agent_cancel_during_tool_call_fills_cancelled_results() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        tool_call(
            0,
            "call_1",
            "write_file",
            json!({"path": "a.txt", "content": "A"}),
        ),
        tool_call(
            1,
            "call_2",
            "write_file",
            json!({"path": "b.txt", "content": "B"}),
        ),
        done("tool_calls"),
    ]]));
    let cancel = CancellationToken::new();
    let collector = EventCollector::default();
    let events_ref = collector.events.clone();
    let cancel_ref = cancel.clone();
    let sink = move |event: AgentEvent| {
        if matches!(&event, AgentEvent::ToolCallStarted { id, .. } if id == "call_1") {
            cancel_ref.cancel();
        }
        events_ref.lock().unwrap().push(event);
    };
    let mut agent = make_agent(provider.clone(), &root, PermissionMode::Auto, 8, 100_000);
    let outcome = agent.run_turn("写两个文件", cancel, &sink).await;
    assert_eq!(outcome.reason, FinishReason::Cancelled);
    assert!(!root.join("a.txt").exists());
    assert!(!root.join("b.txt").exists());
    let history = agent.history();
    assert_eq!(history.len(), 4, "助手消息的两个工具调用都应有结果");
    assert_history_tool_results_valid(history);
    for message in history
        .iter()
        .filter(|message| message.role == qihive::provider::Role::Tool)
    {
        assert!(message.is_error);
        assert!(
            message.content.contains("cancelled"),
            "取消结果：{}",
            message.content
        );
    }
    assert_eq!(provider.requests().len(), 1, "取消后不应再请求模型");
}

#[tokio::test]
async fn test_agent_max_turns_stops_loop() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("note.txt"), "hi").unwrap();
    let repeated = vec![
        tool_call(0, "call_1", "read_file", json!({"path": "note.txt"})),
        done("tool_calls"),
    ];
    let provider = Arc::new(ScriptedProvider::new(vec![repeated.clone(), repeated]));
    let mut agent = make_agent(provider.clone(), &root, PermissionMode::Auto, 2, 1_000_000);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("一直读文件", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::MaxTurns);
    assert_eq!(outcome.turns, 2);
    assert_eq!(provider.requests().len(), 2);
    assert_history_tool_results_valid(agent.history());
}

#[tokio::test]
async fn test_agent_token_budget_stops_before_tool_execution() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        text("准备写文件"),
        tool_call(
            0,
            "call_1",
            "write_file",
            json!({"path": "budget.txt", "content": "x"}),
        ),
        usage(80, 30),
        done("tool_calls"),
    ]]));
    let mut agent = make_agent(provider.clone(), &root, PermissionMode::Auto, 8, 100);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("写文件", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::TokenBudgetExceeded);
    assert_eq!(outcome.turns, 1);
    assert!(!root.join("budget.txt").exists());
    let history = agent.history();
    assert_history_tool_results_valid(history);
    let tool_message = history
        .iter()
        .find(|message| message.role == qihive::provider::Role::Tool)
        .unwrap();
    assert!(tool_message.is_error);
    assert!(tool_message.content.contains("budget_exceeded"));
    assert_eq!(provider.requests().len(), 1);
}

#[tokio::test]
async fn test_agent_stream_error_does_not_poison_history() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![vec![
        text("开始输出"),
        StreamEvent::Error {
            message: "模拟网络中断".to_string(),
            retryable: true,
            error_class: Some(qihive::provider::ModelErrorClass::Network),
        },
    ]]));
    let mut agent = make_agent(provider, &root, PermissionMode::Auto, 8, 100_000);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("测试错误", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::Error);
    assert!(outcome
        .error
        .as_deref()
        .unwrap_or_default()
        .contains("模拟网络中断"));
    assert_eq!(
        agent.history().len(),
        1,
        "流式出错后不应写入不完整的助手消息"
    );
    let events = collector.all();
    assert!(events.iter().any(
        |event| matches!(event, AgentEvent::Error { message } if message.contains("模拟网络中断"))
    ));
    assert!(
        matches!(events.last(), Some(AgentEvent::TurnFinished(outcome)) if outcome.reason == FinishReason::Error)
    );
}

#[tokio::test]
async fn test_agent_invalid_tool_arguments_become_structured_error() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            StreamEvent::ToolCallComplete {
                index: 0,
                id: "call_bad".into(),
                name: "read_file".into(),
                arguments: "{bad-json".into(),
            },
            done("tool_calls"),
        ],
        vec![text("参数有误，已停止"), done("stop")],
    ]));
    let mut agent = make_agent(provider.clone(), &root, PermissionMode::Auto, 8, 100_000);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("读文件", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::Completed);
    let history = agent.history();
    assert_history_tool_results_valid(history);
    let tool_message = history
        .iter()
        .find(|message| message.role == qihive::provider::Role::Tool)
        .unwrap();
    assert!(tool_message.is_error);
    assert!(tool_message.content.contains("invalid_args"));
    assert_eq!(provider.requests().len(), 2);
}

#[tokio::test]
async fn test_agent_persists_and_resumes_session_context() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let root = dir.path().join("work");
    std::fs::create_dir_all(&root).unwrap();
    let root = root.canonicalize().unwrap();

    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "resume.txt", "content": "持久化"}),
            ),
            usage(10, 5),
            done("tool_calls"),
        ],
        vec![text("第一次完成"), usage(12, 6), done("stop")],
    ]));
    let session = Session::create(&home, ProviderKind::OpenAi, "mock-model", &root).unwrap();
    let session_id = session.id().to_string();
    let mut agent =
        make_agent(provider.clone(), &root, PermissionMode::Auto, 8, 100_000).with_session(session);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("写文件", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::Completed);
    drop(agent);

    let reopened = Session::open(&home, &session_id).unwrap();
    assert_eq!(reopened.messages.len(), 4);
    assert_eq!(reopened.input_tokens, 22);
    assert_eq!(reopened.output_tokens, 11);

    let provider2 = Arc::new(ScriptedProvider::new(vec![vec![
        text("继续完成"),
        done("stop"),
    ]]));
    let mut resumed = make_agent(provider2.clone(), &root, PermissionMode::Auto, 8, 100_000)
        .with_session(reopened);
    let outcome2 = resumed
        .run_turn("继续", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome2.reason, FinishReason::Completed);
    let requests = provider2.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].messages.len(),
        5,
        "续聊请求应包含历史 4 条 + 新用户消息"
    );
    assert_eq!(requests[0].messages[2].role, qihive::provider::Role::Tool);
    assert_eq!(requests[0].messages[4].content, "继续");
    assert_eq!(resumed.total_usage().total(), 33);
    drop(resumed);

    let final_session = Session::open(&home, &session_id).unwrap();
    assert_eq!(final_session.messages.len(), 6);
}

#[tokio::test]
async fn test_agent_tool_result_can_include_multiple_calls_in_one_turn() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            tool_call(
                0,
                "call_1",
                "write_file",
                json!({"path": "one.txt", "content": "1"}),
            ),
            tool_call(
                1,
                "call_2",
                "edit_file",
                json!({"path": "one.txt", "old_string": "1", "new_string": "2"}),
            ),
            tool_call(2, "call_3", "list_dir", json!({"path": "."})),
            done("tool_calls"),
        ],
        vec![text("全部完成"), done("stop")],
    ]));
    let mut agent = make_agent(provider, &root, PermissionMode::Auto, 8, 100_000);
    let collector = EventCollector::default();
    let outcome = agent
        .run_turn("写并改文件", CancellationToken::new(), &collector)
        .await;
    assert_eq!(outcome.reason, FinishReason::Completed);
    assert_eq!(outcome.turns, 2);
    assert_eq!(std::fs::read_to_string(root.join("one.txt")).unwrap(), "2");
    let history = agent.history();
    assert_history_tool_results_valid(history);
    assert_eq!(history.len(), 6);
    assert!(history
        .iter()
        .any(|message| message.role == qihive::provider::Role::User));
}
