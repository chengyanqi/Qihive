//! Provider HTTP 集成测试：使用本地 mock HTTP 服务器验证两种协议的流式解析、请求头与重试。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use qihive::provider::anthropic::AnthropicProvider;
use qihive::provider::openai::OpenAiProvider;
use qihive::provider::{
    build_http_client, ChatMessage, ChatRequest, Provider, ProviderStream, StreamEvent,
    ToolDefinition,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone)]
struct CapturedRequest {
    head: String,
    body: String,
}

impl CapturedRequest {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("请求体应为合法 JSON")
    }

    fn header(&self, name: &str) -> Option<String> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim()
                .eq_ignore_ascii_case(name)
                .then(|| value.trim().to_string())
        })
    }

    fn request_line(&self) -> &str {
        self.head.lines().next().unwrap_or_default()
    }
}

async fn read_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = find_bytes(&buffer, b"\r\n\r\n") {
            break position;
        }
        let count = stream.read(&mut temp).await.ok()?;
        if count == 0 {
            return None;
        }
        buffer.extend_from_slice(&temp[..count]);
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let content_length = head
        .lines()
        .skip(1)
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            if key.trim().eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let count = stream.read(&mut temp).await.ok()?;
        if count == 0 {
            break;
        }
        buffer.extend_from_slice(&temp[..count]);
    }
    let body_end = (body_start + content_length).min(buffer.len());
    let body = String::from_utf8_lossy(&buffer[body_start..body_end]).to_string();
    Some(CapturedRequest { head, body })
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn send_json(stream: &mut TcpStream, status: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
}

async fn send_sse(stream: &mut TcpStream, chunks: &[String]) {
    let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
    stream.write_all(header.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    for chunk in chunks {
        stream.write_all(chunk.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn split_chunks(text: &str, chunk_chars: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    chars
        .chunks(chunk_chars.max(1))
        .map(|chunk| chunk.iter().collect())
        .collect()
}

async fn collect_stream(mut stream: ProviderStream) -> Vec<StreamEvent> {
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event);
    }
    events
}

fn sample_request() -> ChatRequest {
    ChatRequest {
        system: "系统提示".to_string(),
        messages: vec![ChatMessage::user("你好")],
        tools: vec![ToolDefinition {
            name: "read_file".to_string(),
            description: "读取文件".to_string(),
            parameters: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
        }],
        max_output_tokens: 512,
        tool_choice: None,
    }
}

#[tokio::test]
async fn test_openai_provider_streams_sse_with_tool_call_and_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::<CapturedRequest>::new()));
    let captured_server = captured.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_request(&mut stream).await.unwrap();
        captured_server.lock().unwrap().push(request);
        let event1 = format!(
            "data: {}\n\n",
            json!({"choices": [{"delta": {"content": "你好"}}]})
        );
        let event2 = format!(
            "data: {}\n\n",
            json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": "read_file", "arguments": "{\"path\":\"a.txt\"}"}}]}, "finish_reason": "tool_calls"}]})
        );
        let event3 = format!(
            "data: {}\n\n",
            json!({"choices": [], "usage": {"prompt_tokens": 11, "completion_tokens": 7}})
        );
        let payload = format!("{event1}{event2}{event3}data: [DONE]\n\n");
        send_sse(&mut stream, &split_chunks(&payload, 13)).await;
    });

    let provider = OpenAiProvider::new(
        build_http_client().unwrap(),
        base_url,
        "test-key",
        "test-model",
    );
    let events = collect_stream(provider.stream_chat(sample_request())).await;
    server.await.unwrap();

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0]
        .request_line()
        .starts_with("POST /v1/chat/completions "));
    assert_eq!(
        requests[0].header("authorization").as_deref(),
        Some("Bearer test-key")
    );
    let body = requests[0].json();
    assert_eq!(body["model"], "test-model");
    assert_eq!(body["stream"], true);
    assert_eq!(body["stream_options"]["include_usage"], true);
    assert_eq!(body["messages"][0]["role"], "system");
    assert_eq!(body["messages"][1]["role"], "user");
    assert_eq!(body["tools"][0]["function"]["name"], "read_file");

    assert!(events.contains(&StreamEvent::TextDelta("你好".to_string())));
    assert!(events.contains(&StreamEvent::ToolCallComplete {
        index: 0,
        id: "call_1".to_string(),
        name: "read_file".to_string(),
        arguments: r#"{"path":"a.txt"}"#.to_string(),
    }));
    assert!(events.contains(&StreamEvent::Usage {
        input_tokens: 11,
        output_tokens: 7,
        cached_input_tokens: 0,
        cache_creation_input_tokens: 0,
    }));
    assert!(matches!(
        events.last(),
        Some(StreamEvent::Done { stop_reason: Some(reason) }) if reason == "tool_calls"
    ));
    assert!(!events
        .iter()
        .any(|event| matches!(event, StreamEvent::Error { .. })));
}

#[tokio::test]
async fn test_anthropic_provider_streams_sse_tool_use_and_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::<CapturedRequest>::new()));
    let captured_server = captured.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_request(&mut stream).await.unwrap();
        captured_server.lock().unwrap().push(request);
        let payload = [
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-test\",\"stop_reason\":null,\"usage\":{\"input_tokens\":30,\"output_tokens\":1}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"我来读取\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read_file\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"a.txt\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":19}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        ]
        .concat();
        send_sse(&mut stream, &split_chunks(&payload, 29)).await;
    });

    let provider = AnthropicProvider::new(
        build_http_client().unwrap(),
        base_url,
        "test-key",
        "claude-test",
    );
    let events = collect_stream(provider.stream_chat(sample_request())).await;
    server.await.unwrap();

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].request_line().starts_with("POST /v1/messages "));
    assert_eq!(requests[0].header("x-api-key").as_deref(), Some("test-key"));
    assert_eq!(
        requests[0].header("anthropic-version").as_deref(),
        Some("2023-06-01")
    );
    let body = requests[0].json();
    assert_eq!(body["model"], "claude-test");
    assert_eq!(body["max_tokens"], 512);
    assert_eq!(body["stream"], true);
    assert_eq!(body["system"], "系统提示");
    assert_eq!(body["messages"][0]["content"][0]["text"], "你好");
    assert_eq!(body["tools"][0]["input_schema"]["type"], "object");

    assert!(events.contains(&StreamEvent::TextDelta("我来读取".to_string())));
    assert!(events.contains(&StreamEvent::ToolCallComplete {
        index: 1,
        id: "toolu_1".to_string(),
        name: "read_file".to_string(),
        arguments: r#"{"path":"a.txt"}"#.to_string(),
    }));
    assert!(events.contains(&StreamEvent::Usage {
        input_tokens: 30,
        output_tokens: 19,
        cached_input_tokens: 0,
        cache_creation_input_tokens: 0,
    }));
    assert!(matches!(
        events.last(),
        Some(StreamEvent::Done { stop_reason: Some(reason) }) if reason == "tool_use"
    ));
    assert!(!events
        .iter()
        .any(|event| matches!(event, StreamEvent::Error { .. })));
}

#[tokio::test]
async fn test_provider_retries_once_on_500_then_succeeds() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let attempts = Arc::new(Mutex::new(0usize));
    let attempts_server = attempts.clone();
    let server = tokio::spawn(async move {
        for index in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _request = read_request(&mut stream).await.unwrap();
            if index == 0 {
                send_json(
                    &mut stream,
                    "500 Internal Server Error",
                    r#"{"error":"temporary"}"#,
                )
                .await;
            } else {
                let payload = "data: {\"choices\":[{\"delta\":{\"content\":\"重试成功\"}}]}\n\ndata: [DONE]\n\n";
                send_sse(&mut stream, &[payload.to_string()]).await;
            }
            *attempts_server.lock().unwrap() += 1;
        }
    });

    let provider = OpenAiProvider::new(
        build_http_client().unwrap(),
        base_url,
        "test-key",
        "test-model",
    );
    let events = collect_stream(provider.stream_chat(sample_request())).await;
    server.await.unwrap();
    assert_eq!(*attempts.lock().unwrap(), 2);
    assert!(events.contains(&StreamEvent::TextDelta("重试成功".to_string())));
    assert!(!events
        .iter()
        .any(|event| matches!(event, StreamEvent::Error { .. })));
    assert!(matches!(events.last(), Some(StreamEvent::Done { .. })));
}

#[tokio::test]
async fn test_provider_retries_once_then_reports_chinese_http_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let attempts = Arc::new(Mutex::new(0usize));
    let attempts_server = attempts.clone();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _request = read_request(&mut stream).await.unwrap();
            send_json(
                &mut stream,
                "503 Service Unavailable",
                r#"{"error":"overloaded"}"#,
            )
            .await;
            *attempts_server.lock().unwrap() += 1;
        }
    });

    let provider = OpenAiProvider::new(
        build_http_client().unwrap(),
        base_url,
        "test-key",
        "test-model",
    );
    let events = collect_stream(provider.stream_chat(sample_request())).await;
    server.await.unwrap();
    assert_eq!(*attempts.lock().unwrap(), 2, "应自动重试一次");
    let error = events
        .iter()
        .find_map(|event| match event {
            StreamEvent::Error {
                message, retryable, ..
            } => Some((message.clone(), *retryable)),
            _ => None,
        })
        .expect("应产生 Error 事件");
    assert!(error.0.contains("HTTP 503"), "错误信息：{}", error.0);
    assert!(error.0.contains("模型服务暂时不可用"));
    assert!(error.0.contains("已自动重试 1 次仍失败"));
    assert!(error.1);
}

#[tokio::test]
async fn test_provider_auth_error_is_chinese_and_not_retried() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let attempts = Arc::new(Mutex::new(0usize));
    let attempts_server = attempts.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _request = read_request(&mut stream).await.unwrap();
        send_json(
            &mut stream,
            "401 Unauthorized",
            r#"{"error":{"message":"invalid api key"}}"#,
        )
        .await;
        *attempts_server.lock().unwrap() += 1;
    });

    let provider = AnthropicProvider::new(
        build_http_client().unwrap(),
        base_url,
        "bad-key",
        "claude-test",
    );
    let events = collect_stream(provider.stream_chat(sample_request())).await;
    server.await.unwrap();
    assert_eq!(*attempts.lock().unwrap(), 1, "401 不应重试");
    let error = events
        .iter()
        .find_map(|event| match event {
            StreamEvent::Error {
                message, retryable, ..
            } => Some((message.clone(), *retryable)),
            _ => None,
        })
        .expect("应产生 Error 事件");
    assert!(error.0.contains("HTTP 401"), "错误信息：{}", error.0);
    assert!(error.0.contains("鉴权失败"));
    assert!(error.0.contains("api-key"));
    assert!(error.0.contains("invalid api key"));
    assert!(!error.1);
}

#[tokio::test]
async fn test_openai_provider_with_planner_sends_forced_tool_choice() {
    use qihive::cluster::{LlmPlanner, PlanInput, Planner, PlannerOptions};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::<CapturedRequest>::new()));
    let captured_server = captured.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_request(&mut stream).await.unwrap();
        captured_server.lock().unwrap().push(request);
        let plan_arguments = json!({
            "goal": "实现登录",
            "tasks": [{
                "id": "login",
                "title": "登录接口",
                "description": "实现登录接口与请求结构",
                "acceptance_criteria": ["cargo check 通过"],
                "verify_commands": ["cargo check"]
            }]
        })
        .to_string();
        let chunks = vec![
            format!(
                "data: {}\n\n",
                json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call_plan", "type": "function", "function": {"name": "submit_plan", "arguments": ""}}]}}]})
            ),
            format!(
                "data: {}\n\n",
                json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"arguments": plan_arguments}}]}, "finish_reason": "tool_calls"}]})
            ),
            format!(
                "data: {}\n\n",
                json!({"choices": [], "usage": {"prompt_tokens": 50, "completion_tokens": 20}})
            ),
            "data: [DONE]\n\n".to_string(),
        ];
        send_sse(&mut stream, &chunks).await;
    });

    let provider = OpenAiProvider::new(
        build_http_client().unwrap(),
        base_url,
        "test-key",
        "planner-model",
    );
    let planner = LlmPlanner::new(Arc::new(provider), PlannerOptions::default());
    let input = PlanInput::minimal("实现登录", 3, 12);
    let plan = planner
        .plan(&input)
        .await
        .expect("Planner 应解析出合法计划");
    server.await.unwrap();

    assert_eq!(plan.metadata.planner, "llm");
    assert_eq!(plan.metadata.raw_attempts, 1);
    assert_eq!(plan.tasks.len(), 1);
    assert_eq!(plan.tasks[0].id, "login");
    assert_eq!(plan.tasks[0].verify_commands, vec!["cargo check"]);

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let body = requests[0].json();
    assert_eq!(body["model"], "planner-model");
    assert_eq!(body["stream"], true);
    assert_eq!(body["tool_choice"]["type"], "function");
    assert_eq!(body["tool_choice"]["function"]["name"], "submit_plan");
    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    assert_eq!(body["tools"][0]["function"]["name"], "submit_plan");
    let system_prompt = body["messages"][0]["content"].as_str().unwrap();
    assert!(system_prompt.contains("submit_plan"));
    let user_prompt = body["messages"][1]["content"].as_str().unwrap();
    assert!(user_prompt.contains("实现登录"));
}

#[tokio::test]
async fn test_provider_stream_idle_timeout_reports_error_class() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let attempts = Arc::new(Mutex::new(0usize));
    let attempts_server = attempts.clone();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _request = read_request(&mut stream).await.unwrap();
            *attempts_server.lock().unwrap() += 1;
            tokio::spawn(async move {
                let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n\r\n";
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.flush().await;
                // 保持连接但不发送任何数据，触发流式空闲超时
                tokio::time::sleep(Duration::from_secs(2)).await;
            });
        }
    });
    let provider = OpenAiProvider::new(
        build_http_client().unwrap(),
        base_url,
        "test-key",
        "test-model",
    )
    .with_stream_idle_timeout(Some(Duration::from_millis(120)));
    let events = collect_stream(provider.stream_chat(sample_request())).await;
    server.await.unwrap();
    assert_eq!(*attempts.lock().unwrap(), 2, "未输出内容前应自动重试一次");
    let error = events
        .iter()
        .find_map(|event| match event {
            StreamEvent::Error {
                message,
                retryable,
                error_class,
            } => Some((message.clone(), *retryable, *error_class)),
            _ => None,
        })
        .expect("应产生 Error 事件");
    assert!(error.0.contains("空闲超时"), "错误信息：{}", error.0);
    assert!(error.1);
    assert_eq!(
        error.2,
        Some(qihive::provider::ModelErrorClass::StreamIdleTimeout)
    );
}
