//! M2.1 上下文引擎集成测试：压缩触发、确定性回退、溢出边界、落盘检索、会话 v2 与 Prompt 缓存。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};

use qihive::agent::{Agent, AgentConfig, PermissionMode, SingleAgent};
use qihive::cluster::budget::{BudgetLedger, BudgetScope, RunBudget};
use qihive::cluster::model::RoleUsage;
use qihive::context::{
    default_model_profile, CheckpointStore, CompactionStrategy, ContextConfig, ContextEngine,
    ContextMode, OutputSpillStore, SpillConfig, TokenEstimateSource, TokenEstimator,
    COMPACTION_SUMMARY_TOOL, SUMMARY_MARKER,
};
use qihive::event::{AgentEvent, EventSink};
use qihive::provider::anthropic::build_request_body_with_cache;
use qihive::provider::{
    ChatMessage, ChatRequest, Provider, ProviderKind, ProviderStream, StreamEvent, ToolDefinition,
};
use qihive::session::Session;
use qihive::tools::output::{ListOutputsTool, ReadOutputTool, SearchOutputTool};
use qihive::tools::{Tool, ToolContext, ToolOutput, ToolRegistry};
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
            .unwrap_or_else(|| vec![StreamEvent::Done { stop_reason: None }]);
        Box::pin(futures_util::stream::iter(events))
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

fn summary_script() -> Vec<StreamEvent> {
    vec![
        StreamEvent::ToolCallComplete {
            index: 0,
            id: "sum-1".to_string(),
            name: COMPACTION_SUMMARY_TOOL.to_string(),
            arguments: json!({
                "goal_and_constraints": "实现登录接口并通过校验",
                "progress": ["完成基础框架", "补充测试"],
                "files_touched": [{"path": "src/auth.rs", "note": "登录逻辑", "changed": true}],
                "decisions": ["使用令牌校验"],
                "open_issues": [],
                "errors_and_fixes": ["修复空密码校验"],
                "pinned_snippets": ["验收：所有测试通过"]
            })
            .to_string(),
        },
        StreamEvent::Usage {
            input_tokens: 120,
            output_tokens: 40,
            cached_input_tokens: 0,
            cache_creation_input_tokens: 0,
        },
        StreamEvent::Done {
            stop_reason: Some("tool_use".to_string()),
        },
    ]
}

fn text_done(text: &str) -> Vec<StreamEvent> {
    vec![
        StreamEvent::TextDelta(text.to_string()),
        StreamEvent::Usage {
            input_tokens: 20,
            output_tokens: 10,
            cached_input_tokens: 0,
            cache_creation_input_tokens: 0,
        },
        StreamEvent::Done {
            stop_reason: Some("stop".to_string()),
        },
    ]
}

fn large_history() -> Vec<ChatMessage> {
    let mut history = vec![ChatMessage::user(
        "实现登录接口并通过全部测试，禁止修改无关模块。",
    )];
    for index in 0..10 {
        history.push(ChatMessage::user(format!(
            "第 {index} 轮补充说明：{}",
            "需要保留业务约束并记录关键决策。".repeat(18)
        )));
        history.push(ChatMessage::assistant(
            format!(
                "第 {index} 轮处理结果：{}",
                "已检查相关文件并整理修改方案。".repeat(18)
            ),
            vec![],
        ));
    }
    history
}

fn compact_engine(provider: Option<Arc<ScriptedProvider>>, dir: &Path) -> Arc<ContextEngine> {
    let config = ContextConfig {
        context_window_override: Some(4_000),
        max_output_tokens_override: Some(256),
        keep_recent_turns: 2,
        ..Default::default()
    };
    let estimator = Arc::new(TokenEstimator::new(config.estimate_safety_ratio));
    let mut engine = ContextEngine::new(
        config,
        default_model_profile("mock-model", ProviderKind::OpenAi),
        "mock-model",
        estimator,
        Some("t1".to_string()),
    )
    .with_checkpoint_store(CheckpointStore::new(dir.join("context")));
    if let Some(provider) = provider {
        engine = engine.with_summarizer(provider, "mock-model");
    }
    Arc::new(engine)
}

#[test]
fn test_token_estimator_cjk_calibration_and_safety() {
    let estimator = TokenEstimator::new(0.15);
    let ascii = TokenEstimator::estimate_text_tokens("hello world 12345");
    let cjk = TokenEstimator::estimate_text_tokens("你好世界，这是中文测试内容");
    assert!(cjk > ascii);
    let messages = vec![ChatMessage::user("请总结这段长对话的内容")];
    let tools: Vec<ToolDefinition> = Vec::new();
    let first = estimator.estimate_request("mock-model", "系统提示", &tools, &messages);
    assert_eq!(first.source, TokenEstimateSource::Heuristic);
    let update = estimator
        .calibrate("mock-model", first.tokens, first.tokens * 2)
        .unwrap();
    assert!(update.factor > 1.0);
    let second = estimator.estimate_request("mock-model", "系统提示", &tools, &messages);
    assert_eq!(second.source, TokenEstimateSource::Calibrated);
    assert!(second.tokens > first.tokens);
}

#[tokio::test]
async fn test_context_engine_compacts_at_80_percent_with_summarizer() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![summary_script()]));
    let engine = compact_engine(Some(provider.clone()), dir.path());
    let history = large_history();
    let sink = EventCollector::default();
    let cancel = CancellationToken::new();
    let outcome = engine
        .project_for_request(&history, "系统提示", &[], 256, false, &cancel, &sink)
        .await;
    assert!(outcome.overflow.is_none());
    assert!(!outcome.checkpoints.is_empty());
    let checkpoint = &outcome.checkpoints[0];
    assert_eq!(checkpoint.id, "cmp-1-1");
    assert!(!checkpoint.degraded);
    assert_eq!(
        checkpoint.summary.goal_and_constraints,
        "实现登录接口并通过校验"
    );
    assert!(checkpoint.before_tokens > checkpoint.after_tokens);
    assert!(checkpoint.after_tokens <= 2_000);
    assert!(outcome.messages[0].content.contains(SUMMARY_MARKER));
    assert!(outcome.messages.len() < history.len());
    assert!(dir
        .path()
        .join("context")
        .join("compaction-1.json")
        .exists());
    assert!(dir.path().join("context").join("latest.json").exists());
    assert_eq!(provider.requests().len(), 1);
    let events = sink.all();
    assert!(events
        .iter()
        .any(|event| matches!(event, AgentEvent::ContextCompactionStarted { .. })));
    assert!(events.iter().any(|event| matches!(
        event,
        AgentEvent::ContextCompactionFinished {
            strategy: CompactionStrategy::Summarize,
            degraded: false,
            ..
        }
    )));
}

#[tokio::test]
async fn test_context_engine_summarizer_failure_falls_back_degraded() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![text_done("无法提交结构化摘要")]));
    let engine = compact_engine(Some(provider.clone()), dir.path());
    let history = large_history();
    let sink = EventCollector::default();
    let outcome = engine
        .project_for_request(
            &history,
            "系统提示",
            &[],
            256,
            false,
            &CancellationToken::new(),
            &sink,
        )
        .await;
    assert!(outcome.overflow.is_none());
    let checkpoint = outcome.checkpoints.last().unwrap();
    assert!(checkpoint.degraded);
    assert_eq!(
        checkpoint.degraded_reason.as_deref(),
        Some("summarizer_failed")
    );
    assert!(outcome.messages[0].content.contains(SUMMARY_MARKER));
    assert!(sink.all().iter().any(|event| matches!(
        event,
        AgentEvent::ContextCompactionFinished {
            strategy: CompactionStrategy::DeterministicFallback,
            degraded: true,
            ..
        }
    )));
    assert!(!provider.requests().is_empty());
}

#[tokio::test]
async fn test_context_engine_budget_exhausted_falls_back_without_calling_summarizer() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![summary_script()]));
    let engine = compact_engine(Some(provider.clone()), dir.path());
    let history = large_history();
    let sink = EventCollector::default();
    let outcome = engine
        .project_for_request(
            &history,
            "系统提示",
            &[],
            256,
            true,
            &CancellationToken::new(),
            &sink,
        )
        .await;
    assert!(provider.requests().is_empty());
    let checkpoint = outcome.checkpoints.last().unwrap();
    assert!(checkpoint.degraded);
    assert_eq!(
        checkpoint.degraded_reason.as_deref(),
        Some("budget_exhausted")
    );
}

#[tokio::test]
async fn test_context_engine_overflow_when_cannot_compact() {
    let config = ContextConfig {
        context_window_override: Some(1_200),
        max_output_tokens_override: Some(128),
        keep_recent_turns: 50,
        ..Default::default()
    };
    let estimator = Arc::new(TokenEstimator::new(0.15));
    let engine = ContextEngine::new(
        config,
        default_model_profile("mock-model", ProviderKind::OpenAi),
        "mock-model",
        estimator,
        None,
    );
    let history = large_history();
    let sink = EventCollector::default();
    let outcome = engine
        .project_for_request(
            &history,
            "系统提示",
            &[],
            128,
            false,
            &CancellationToken::new(),
            &sink,
        )
        .await;
    let overflow = outcome.overflow.expect("应返回结构化上下文溢出");
    assert!(overflow.message.contains("context_overflow"));
}

#[tokio::test]
async fn test_legacy_mode_keeps_history_unchanged() {
    let config = ContextConfig {
        mode: ContextMode::Legacy,
        context_window_override: Some(1_200),
        ..Default::default()
    };
    let engine = ContextEngine::new(
        config,
        default_model_profile("mock-model", ProviderKind::OpenAi),
        "mock-model",
        Arc::new(TokenEstimator::new(0.15)),
        None,
    );
    let history = large_history();
    let sink = EventCollector::default();
    let outcome = engine
        .project_for_request(
            &history,
            "系统提示",
            &[],
            128,
            false,
            &CancellationToken::new(),
            &sink,
        )
        .await;
    assert!(outcome.overflow.is_none());
    assert!(outcome.checkpoints.is_empty());
    assert_eq!(outcome.messages.len(), history.len());
    assert!(sink.all().is_empty());
}

#[tokio::test]
async fn test_single_agent_long_dialogue_compacts_and_records_session_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProvider::new(vec![
        summary_script(),
        text_done("任务完成"),
    ]));
    let home = dir.path().join("home");
    let mut session =
        Session::create(&home, ProviderKind::OpenAi, "mock-model", dir.path()).unwrap();
    for message in large_history() {
        session.append_message(&message).unwrap();
    }
    let session_id = session.id().to_string();
    let engine = compact_engine(Some(provider.clone()), &dir.path().join("run"));
    let config = AgentConfig {
        system_prompt: "你是编码助手".to_string(),
        max_turns: 4,
        max_token_budget: 1_000_000,
        max_output_tokens: 256,
        root: dir.path().to_path_buf(),
        provider_label: "openai".to_string(),
        model: "mock-model".to_string(),
    };
    let tools = Arc::new(ToolRegistry::coding_default());
    let mut agent = SingleAgent::new(provider.clone(), tools, config, PermissionMode::Auto)
        .with_session(session)
        .with_context_engine(engine);
    let outcome = agent
        .run_turn(
            "请继续完成任务",
            CancellationToken::new(),
            &EventCollector::default(),
        )
        .await;
    assert!(outcome.error.is_none());
    let history = agent.history();
    assert!(history
        .iter()
        .all(|message| !message.content.contains(SUMMARY_MARKER)));
    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].tool_choice.as_ref().unwrap().name,
        COMPACTION_SUMMARY_TOOL
    );
    assert!(requests[1].messages[0].content.contains(SUMMARY_MARKER));
    let session_file = home.join("sessions").join(&session_id).join("events.jsonl");
    let text = std::fs::read_to_string(session_file).unwrap();
    assert!(text.contains("context_compaction"));
    assert!(text.contains("cmp-1-1"));
    let reopened = Session::open(&home, &session_id).unwrap();
    assert_eq!(reopened.checkpoints.len(), 1);
}

#[tokio::test]
async fn test_spill_store_and_output_tools_search_full_content() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(OutputSpillStore::new(
        dir.path().join("outputs"),
        SpillConfig {
            threshold_bytes: 64,
            preview_chars: 50,
            max_file_bytes: 1024 * 1024,
        },
    ));
    let mut content = String::new();
    for index in 1..=80 {
        content.push_str(&format!("普通日志行 {index} filler filler\n"));
    }
    content.push_str("关键错误：connection refused 发生在端口 5432\n");
    let record = store
        .spill_text_with_meta("stdout", &content, "run_shell", Some("t1"), Some("call-1"))
        .unwrap()
        .unwrap();
    let ctx = ToolContext::new(dir.path(), CancellationToken::new()).with_spill(store.clone());
    let search = SearchOutputTool
        .execute(
            &json!({"query": "connection refused", "context_lines": 1}),
            &ctx,
        )
        .await;
    assert!(!search.is_error);
    assert!(search.content.contains("匹配总数: 1"));
    assert!(search.content.contains("connection refused"));
    assert!(search.content.contains(&record.output_id));
    let read = ReadOutputTool
        .execute(
            &json!({"output_id": record.output_id, "offset": 80, "limit": 2}),
            &ctx,
        )
        .await;
    assert!(!read.is_error);
    assert!(read.content.contains("关键错误"));
    let listed = ListOutputsTool
        .execute(&json!({"task_id": "t1"}), &ctx)
        .await;
    assert!(!listed.is_error);
    assert!(listed.content.contains(&record.output_id));
    assert!(listed.content.contains("run_shell"));
}

struct BigOutputTool;

#[async_trait::async_trait]
impl Tool for BigOutputTool {
    fn name(&self) -> &'static str {
        "big_tool"
    }

    fn description(&self) -> &'static str {
        "返回大段输出用于测试落盘"
    }

    fn parameters(&self) -> Value {
        json!({"type": "object", "properties": {}})
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, _args: &Value) -> String {
        "big_tool".to_string()
    }

    async fn execute(&self, _args: &Value, _ctx: &ToolContext) -> ToolOutput {
        let mut text = String::new();
        for index in 1..=60 {
            text.push_str(&format!("大输出第 {index} 行 filler filler filler\n"));
        }
        text.push_str("NEEDLE_IN_SPILLED_OUTPUT\n");
        ToolOutput::ok(text)
    }
}

#[tokio::test]
async fn test_agent_spills_large_tool_output_and_search_finds_full_text() {
    let dir = tempfile::tempdir().unwrap();
    let config = ContextConfig {
        context_window_override: Some(16_000),
        tool_output_spill_bytes: 256,
        tool_output_preview_chars: 80,
        keep_recent_turns: 2,
        ..Default::default()
    };
    let mut registry = ToolRegistry::new();
    registry.register(Arc::new(BigOutputTool));
    registry.register(Arc::new(SearchOutputTool));
    registry.register(Arc::new(ReadOutputTool));
    let provider = Arc::new(ScriptedProvider::new(vec![
        vec![
            StreamEvent::ToolCallComplete {
                index: 0,
                id: "call-big".to_string(),
                name: "big_tool".to_string(),
                arguments: "{}".to_string(),
            },
            StreamEvent::Usage {
                input_tokens: 100,
                output_tokens: 20,
                cached_input_tokens: 0,
                cache_creation_input_tokens: 0,
            },
            StreamEvent::Done {
                stop_reason: Some("tool_use".to_string()),
            },
        ],
        vec![
            StreamEvent::ToolCallComplete {
                index: 0,
                id: "call-search".to_string(),
                name: "search_output".to_string(),
                arguments: json!({"query": "NEEDLE_IN_SPILLED_OUTPUT"}).to_string(),
            },
            StreamEvent::Usage {
                input_tokens: 50,
                output_tokens: 10,
                cached_input_tokens: 0,
                cache_creation_input_tokens: 0,
            },
            StreamEvent::Done {
                stop_reason: Some("tool_use".to_string()),
            },
        ],
        text_done("已找到落盘内容"),
    ]));
    let spill = Arc::new(
        OutputSpillStore::new(dir.path().join("outputs"), config.spill_config())
            .with_max_files(config.max_spill_files_per_task),
    );
    let engine = Arc::new(
        ContextEngine::new(
            config,
            default_model_profile("mock-model", ProviderKind::OpenAi),
            "mock-model",
            Arc::new(TokenEstimator::new(0.15)),
            Some("t1".to_string()),
        )
        .with_spill(spill.clone()),
    );
    let agent_config = AgentConfig {
        system_prompt: "你是编码助手".to_string(),
        max_turns: 5,
        max_token_budget: 1_000_000,
        max_output_tokens: 256,
        root: dir.path().to_path_buf(),
        provider_label: "openai".to_string(),
        model: "mock-model".to_string(),
    };
    let sink = EventCollector::default();
    let mut agent = SingleAgent::new(
        provider.clone(),
        Arc::new(registry),
        agent_config,
        PermissionMode::Auto,
    )
    .with_context_engine(engine);
    let outcome = agent
        .run_turn("请处理大输出", CancellationToken::new(), &sink)
        .await;
    assert!(outcome.error.is_none());
    assert_eq!(outcome.reason, qihive::event::FinishReason::Completed);
    let events = sink.all();
    assert!(events.iter().any(|event| matches!(
        event,
        AgentEvent::ToolOutputSpilled { tool, .. } if tool == "big_tool"
    )));
    let requests = provider.requests();
    assert!(requests[1].messages.iter().any(|message| {
        message.role == qihive::provider::Role::Tool
            && message.content.starts_with("[tool_output_spilled]")
    }));
    let search_results = requests[2].messages.iter().any(|message| {
        message.role == qihive::provider::Role::Tool
            && message.content.contains("NEEDLE_IN_SPILLED_OUTPUT")
    });
    assert!(search_results);
    let records = spill.records();
    assert_eq!(records.len(), 1);
    let spilled = std::fs::read_to_string(&records[0].path).unwrap();
    assert!(spilled.contains("NEEDLE_IN_SPILLED_OUTPUT"));
}

#[test]
fn test_anthropic_prompt_cache_control_body() {
    let request = ChatRequest {
        system: "稳定系统提示词".to_string(),
        messages: vec![ChatMessage::user("你好")],
        tools: vec![
            ToolDefinition {
                name: "read_file".to_string(),
                description: "读取文件".to_string(),
                parameters: json!({"type": "object"}),
            },
            ToolDefinition {
                name: "grep".to_string(),
                description: "搜索".to_string(),
                parameters: json!({"type": "object"}),
            },
        ],
        max_output_tokens: 256,
        tool_choice: None,
    };
    let cached = build_request_body_with_cache("claude-test", &request, true);
    assert_eq!(cached["system"][0]["cache_control"]["type"], "ephemeral");
    assert_eq!(cached["tools"][1]["cache_control"]["type"], "ephemeral");
    assert!(cached["tools"][0].get("cache_control").is_none());
    let plain = build_request_body_with_cache("claude-test", &request, false);
    assert!(plain["system"].is_string());
    assert!(plain["tools"][1].get("cache_control").is_none());
}

#[test]
fn test_compaction_tokens_budget_and_role_usage() {
    let ledger = BudgetLedger::new(RunBudget::default());
    let accounting = ledger.record_usage(
        &BudgetScope::Compaction {
            task_id: Some("t1".to_string()),
        },
        100,
        50,
    );
    assert_eq!(accounting.run_used, 150);
    assert_eq!(ledger.compaction_used(), 150);
    assert_eq!(ledger.worker_used(), 0);
    let role = ledger.role_usage();
    assert_eq!(
        role,
        RoleUsage {
            planner_tokens: 0,
            worker_tokens: 0,
            verifier_tokens: 0,
            compaction_tokens: 150,
        }
    );
    assert_eq!(role.total(), 150);
}
