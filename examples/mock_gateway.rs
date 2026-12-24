//! 本地 mock 模型网关（仅用于开发自测与演示，不属于正式功能）。
//!
//! 同时支持两种协议：OpenAI 兼容（/v1/chat/completions）与 Anthropic（/v1/messages）。
//! 脚本按工具结果数量推进：
//! 1. write_file 创建 qihive-demo.txt
//! 2. edit_file 把 Hello 替换为“你好”
//! 3. read_file 读取文件
//! 4. run_shell 执行命令查看文件内容
//! 5. 输出最终答复
//!
//! 另支持 M1.3 独立 Verifier 请求：当请求 tools 含 `submit_verification` 时返回校验结论；
//! 可通过环境变量 `MOCK_GATEWAY_VERIFY_FAIL_FIRST=<N>` 让前 N 次校验返回 failed 以演示返工闭环。
//!
//! 用法：`cargo run --example mock_gateway -- openai 18080`
//!       `cargo run --example mock_gateway -- anthropic 18080`

use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::thread::sleep;
use std::time::Duration;

use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    OpenAi,
    Anthropic,
}

struct MockConfig {
    protocol: Protocol,
    conflict: bool,
    log_path: Option<PathBuf>,
}

impl MockConfig {
    fn log(&self, line: &str) {
        let text = format!("{line}\n");
        let _ = io::stderr().write_all(text.as_bytes());
        if let Some(path) = &self.log_path {
            if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
                let _ = file.write_all(text.as_bytes());
            }
        }
    }
}

fn request_model(request: &Value) -> String {
    request
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("(未指定)")
        .to_string()
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let protocol = match args.next().as_deref() {
        Some("anthropic") => Protocol::Anthropic,
        Some("openai") | None => Protocol::OpenAi,
        Some(other) => {
            eprintln!("未知协议：{other}（可选 openai / anthropic）");
            std::process::exit(2);
        }
    };
    let port: u16 = args
        .next()
        .and_then(|value| value.parse().ok())
        .unwrap_or(18080);
    let listener = TcpListener::bind(("127.0.0.1", port))?;
    let name = match protocol {
        Protocol::OpenAi => "openai",
        Protocol::Anthropic => "anthropic",
    };
    println!("mock 网关已启动：协议={name}，base_url=http://127.0.0.1:{port}/v1（Ctrl+C 退出）");
    println!(
        "示例：qihive --provider {name} --model mock-model --base-url http://127.0.0.1:{port}/v1 --api-key mock-key --print --yolo \"请演示读写文件并执行命令\""
    );
    let config = MockConfig {
        protocol,
        conflict: std::env::var("MOCK_GATEWAY_CONFLICT")
            .map(|value| {
                matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes"
                )
            })
            .unwrap_or(false),
        log_path: std::env::var("MOCK_GATEWAY_LOG")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from),
    };
    if config.conflict {
        println!("冲突演示模式已开启（MOCK_GATEWAY_CONFLICT=1）：所有任务写入同一文件 qihive-conflict.txt");
    }
    let mut verify_fail_remaining = std::env::var("MOCK_GATEWAY_VERIFY_FAIL_FIRST")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    for incoming in listener.incoming() {
        let mut stream = incoming?;
        if let Err(err) = handle_connection(&config, &mut stream, &mut verify_fail_remaining) {
            eprintln!("[mock] 处理请求失败：{err}");
        }
    }
    Ok(())
}

fn handle_connection(
    config: &MockConfig,
    stream: &mut TcpStream,
    verify_fail_remaining: &mut usize,
) -> io::Result<()> {
    let protocol = config.protocol;
    let request = match read_request(stream)? {
        Some(value) => value,
        None => return Ok(()),
    };
    let model = request_model(&request);
    if is_compaction_request(protocol, &request) {
        config.log(&format!(
            "[mock] role=summarizer protocol={protocol:?} model={model} tools=submit_compaction_summary"
        ));
        let chunks = match protocol {
            Protocol::OpenAi => build_openai_compaction_chunks(),
            Protocol::Anthropic => build_anthropic_compaction_chunks(),
        };
        return write_sse_chunks(stream, &chunks);
    }
    if is_planner_request(protocol, &request) {
        config.log(&format!(
            "[mock] role=planner protocol={protocol:?} model={model} tools=submit_plan"
        ));
        let plan = demo_plan();
        let argument_text = plan.to_string();
        let chunks = match protocol {
            Protocol::OpenAi => build_openai_planner_chunks(&argument_text),
            Protocol::Anthropic => build_anthropic_planner_chunks(&argument_text),
        };
        return write_sse_chunks(stream, &chunks);
    }
    if is_verifier_request(protocol, &request) {
        let fail = *verify_fail_remaining > 0;
        if fail {
            *verify_fail_remaining -= 1;
        }
        config.log(&format!(
            "[mock] role=verifier protocol={protocol:?} model={model} verdict={}",
            if fail { "failed" } else { "passed" }
        ));
        let chunks = match protocol {
            Protocol::OpenAi => build_openai_verifier_chunks(fail),
            Protocol::Anthropic => build_anthropic_verifier_chunks(fail),
        };
        return write_sse_chunks(stream, &chunks);
    }
    let tool_results = count_tool_results(protocol, &request);
    log_tool_results(protocol, &request);
    let task_id = extract_task_id(&request);
    config.log(&format!(
        "[mock] role=worker protocol={protocol:?} model={model} task={} tool_results={tool_results}",
        task_id.as_deref().unwrap_or("-")
    ));
    let demo_suffix = task_id
        .as_deref()
        .map(|task_id| format!("-{task_id}"))
        .unwrap_or_default();
    let (preamble, tool, final_text) = plan_step(
        tool_results,
        task_id.as_deref(),
        &demo_suffix,
        config.conflict,
    );
    let chunks = match protocol {
        Protocol::OpenAi => build_openai_chunks(tool_results, preamble, tool, final_text),
        Protocol::Anthropic => build_anthropic_chunks(tool_results, preamble, tool, final_text),
    };
    write_sse_chunks(stream, &chunks)
}

fn write_sse_chunks(stream: &mut TcpStream, chunks: &[String]) -> io::Result<()> {
    let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
    stream.write_all(header.as_bytes())?;
    stream.flush()?;
    for chunk in chunks {
        stream.write_all(chunk.as_bytes())?;
        stream.flush()?;
        sleep(Duration::from_millis(35));
    }
    Ok(())
}

fn is_compaction_request(protocol: Protocol, request: &Value) -> bool {
    let Some(tools) = request.get("tools").and_then(Value::as_array) else {
        return false;
    };
    match protocol {
        Protocol::OpenAi => tools.iter().any(|tool| {
            tool.pointer("/function/name").and_then(Value::as_str)
                == Some("submit_compaction_summary")
        }),
        Protocol::Anthropic => tools.iter().any(|tool| {
            tool.get("name").and_then(Value::as_str) == Some("submit_compaction_summary")
        }),
    }
}

fn compaction_summary_argument() -> String {
    json!({
        "goal_and_constraints": "演示：为 Qihive 添加示例功能，并通过校验",
        "progress": ["已创建示例文件", "已完成编辑与读取"],
        "files_touched": [{"path": "qihive-demo.txt", "note": "示例文件", "changed": true}],
        "decisions": ["保持演示步骤简洁"],
        "open_issues": [],
        "errors_and_fixes": [],
        "pinned_snippets": ["最终需汇报修改的文件和验证结果"]
    })
    .to_string()
}

fn build_openai_compaction_chunks() -> Vec<String> {
    let argument_text = compaction_summary_argument();
    let mut chunks = vec![
        sse_data(json!({
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": "开始压缩历史。"}}]
        })),
        sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "id": "call_compact_demo",
                "type": "function",
                "function": {"name": "submit_compaction_summary", "arguments": ""}
            }]}}]
        })),
    ];
    let parts = split_text(&argument_text, (argument_text.chars().count() / 2).max(1));
    for part in &parts {
        chunks.push(sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "function": {"arguments": part}
            }]}}]
        })));
    }
    chunks.push(sse_data(json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
    })));
    chunks.push(sse_data(json!({
        "choices": [],
        "usage": {"prompt_tokens": 180, "completion_tokens": 60}
    })));
    chunks.push("data: [DONE]\n\n".to_string());
    chunks
}

fn build_anthropic_compaction_chunks() -> Vec<String> {
    let argument_text = compaction_summary_argument();
    let mut chunks = Vec::new();
    chunks.push(sse_event(
        "message_start",
        json!({
            "type": "message_start",
            "message": {
                "id": "msg_compact_demo",
                "type": "message",
                "role": "assistant",
                "content": [],
                "model": "mock-claude",
                "stop_reason": null,
                "stop_sequence": null,
                "usage": {"input_tokens": 190, "output_tokens": 1}
            }
        }),
    ));
    chunks.push(sse_event(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {
                "type": "tool_use",
                "id": "toolu_compact_demo",
                "name": "submit_compaction_summary",
                "input": {}
            }
        }),
    ));
    let parts = split_text(&argument_text, (argument_text.chars().count() / 2).max(1));
    for part in &parts {
        chunks.push(sse_event(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": part}
            }),
        ));
    }
    chunks.push(sse_event(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 0}),
    ));
    chunks.push(sse_event(
        "message_delta",
        json!({
            "type": "message_delta",
            "delta": {"stop_reason": "tool_use", "stop_sequence": null},
            "usage": {"output_tokens": 60}
        }),
    ));
    chunks.push(sse_event("message_stop", json!({"type": "message_stop"})));
    chunks
}

fn is_planner_request(protocol: Protocol, request: &Value) -> bool {
    let Some(tools) = request.get("tools").and_then(Value::as_array) else {
        return false;
    };
    match protocol {
        Protocol::OpenAi => tools.iter().any(|tool| {
            tool.pointer("/function/name").and_then(Value::as_str) == Some("submit_plan")
        }),
        Protocol::Anthropic => tools
            .iter()
            .any(|tool| tool.get("name").and_then(Value::as_str) == Some("submit_plan")),
    }
}

fn is_verifier_request(protocol: Protocol, request: &Value) -> bool {
    let Some(tools) = request.get("tools").and_then(Value::as_array) else {
        return false;
    };
    match protocol {
        Protocol::OpenAi => tools.iter().any(|tool| {
            tool.pointer("/function/name").and_then(Value::as_str) == Some("submit_verification")
        }),
        Protocol::Anthropic => tools
            .iter()
            .any(|tool| tool.get("name").and_then(Value::as_str) == Some("submit_verification")),
    }
}

fn verifier_result_argument(fail: bool) -> String {
    if fail {
        json!({
            "verdict": "failed",
            "score": 0.4,
            "summary": "模拟校验未通过：仍需修复",
            "issues": [{
                "severity": "error",
                "message": "mock 网关模拟缺陷：目标文件内容未满足验收标准",
                "file": "qihive-demo.txt",
                "suggestion": "请根据反馈修复目标文件后重新提交"
            }],
            "feedback": "mock 网关模拟：上一轮校验未通过，请修复目标文件后重新提交。"
        })
        .to_string()
    } else {
        json!({
            "verdict": "passed",
            "score": 1.0,
            "summary": "mock 校验通过：变更符合任务要求",
            "issues": []
        })
        .to_string()
    }
}

fn build_openai_verifier_chunks(fail: bool) -> Vec<String> {
    let argument_text = verifier_result_argument(fail);
    let mut chunks = vec![
        sse_data(json!({
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": "开始独立审查。"}}]
        })),
        sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "id": "call_verify_demo",
                "type": "function",
                "function": {"name": "submit_verification", "arguments": ""}
            }]}}]
        })),
    ];
    let parts = split_text(&argument_text, (argument_text.chars().count() / 2).max(1));
    for part in &parts {
        chunks.push(sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "function": {"arguments": part}
            }]}}]
        })));
    }
    chunks.push(sse_data(json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
    })));
    chunks.push(sse_data(json!({
        "choices": [],
        "usage": {"prompt_tokens": 150, "completion_tokens": 40}
    })));
    chunks.push("data: [DONE]\n\n".to_string());
    chunks
}

fn build_anthropic_verifier_chunks(fail: bool) -> Vec<String> {
    let argument_text = verifier_result_argument(fail);
    let mut chunks = Vec::new();
    chunks.push(sse_event(
        "message_start",
        json!({
            "type": "message_start",
            "message": {
                "id": "msg_verify_demo",
                "type": "message",
                "role": "assistant",
                "content": [],
                "model": "mock-claude",
                "stop_reason": null,
                "stop_sequence": null,
                "usage": {"input_tokens": 160, "output_tokens": 1}
            }
        }),
    ));
    chunks.push(sse_event(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {
                "type": "tool_use",
                "id": "toolu_verify_demo",
                "name": "submit_verification",
                "input": {}
            }
        }),
    ));
    let parts = split_text(&argument_text, (argument_text.chars().count() / 2).max(1));
    for part in &parts {
        chunks.push(sse_event(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": part}
            }),
        ));
    }
    chunks.push(sse_event(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 0}),
    ));
    chunks.push(sse_event(
        "message_delta",
        json!({
            "type": "message_delta",
            "delta": {"stop_reason": "tool_use", "stop_sequence": null},
            "usage": {"output_tokens": 40}
        }),
    ));
    chunks.push(sse_event("message_stop", json!({"type": "message_stop"})));
    chunks
}

fn demo_plan() -> Value {
    json!({
        "goal": "演示：为 Qihive 添加示例功能",
        "notes": "mock 网关生成的演示计划（t1 → t2/t3 → t4）",
        "tasks": [
            {
                "id": "t1",
                "title": "定义数据结构",
                "description": "在 src/model.rs 中定义示例功能所需的数据结构",
                "kind": "implement",
                "depends_on": [],
                "files_hint": ["src/model.rs"],
                "write_scope": ["src/model.rs"],
                "acceptance_criteria": ["cargo check 通过"],
                "verify_commands": ["cargo check"],
                "priority": 0
            },
            {
                "id": "t2",
                "title": "实现核心逻辑",
                "description": "在 src/service.rs 中实现示例功能核心逻辑",
                "kind": "implement",
                "depends_on": ["t1"],
                "files_hint": ["src/service.rs"],
                "write_scope": ["src/service.rs"],
                "acceptance_criteria": ["相关单元测试通过"],
                "verify_commands": ["cargo test"],
                "max_attempts": 2
            },
            {
                "id": "t3",
                "title": "编写单元测试",
                "description": "在 tests/ 下补充示例功能的单元测试",
                "kind": "test",
                "depends_on": ["t1"],
                "files_hint": ["tests/"],
                "write_scope": ["tests/"],
                "acceptance_criteria": ["cargo test 全部通过"],
                "verify_commands": ["cargo test"]
            },
            {
                "id": "t4",
                "title": "更新文档",
                "description": "在 README.md 中说明新增示例功能的用法",
                "kind": "docs",
                "depends_on": ["t2", "t3"],
                "files_hint": ["README.md"],
                "write_scope": ["README.md"],
                "acceptance_criteria": ["文档清晰说明新功能"],
                "verify_commands": []
            }
        ]
    })
}

fn build_openai_planner_chunks(argument_text: &str) -> Vec<String> {
    let mut chunks = vec![
        sse_data(json!({
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": "我先拆解任务。"}}]
        })),
        sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "id": "call_plan_demo",
                "type": "function",
                "function": {"name": "submit_plan", "arguments": ""}
            }]}}]
        })),
    ];
    let parts = split_text(argument_text, (argument_text.chars().count() / 2).max(1));
    for part in &parts {
        chunks.push(sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "function": {"arguments": part}
            }]}}]
        })));
    }
    chunks.push(sse_data(json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
    })));
    chunks.push(sse_data(json!({
        "choices": [],
        "usage": {"prompt_tokens": 320, "completion_tokens": 180}
    })));
    chunks.push("data: [DONE]\n\n".to_string());
    chunks
}

fn build_anthropic_planner_chunks(argument_text: &str) -> Vec<String> {
    let mut chunks = Vec::new();
    chunks.push(sse_event(
        "message_start",
        json!({
            "type": "message_start",
            "message": {
                "id": "msg_plan_demo",
                "type": "message",
                "role": "assistant",
                "content": [],
                "model": "mock-claude",
                "stop_reason": null,
                "stop_sequence": null,
                "usage": {"input_tokens": 340, "output_tokens": 1}
            }
        }),
    ));
    chunks.push(sse_event(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {
                "type": "tool_use",
                "id": "toolu_plan_demo",
                "name": "submit_plan",
                "input": {}
            }
        }),
    ));
    let parts = split_text(argument_text, (argument_text.chars().count() / 2).max(1));
    for part in &parts {
        chunks.push(sse_event(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": part}
            }),
        ));
    }
    chunks.push(sse_event(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 0}),
    ));
    chunks.push(sse_event(
        "message_delta",
        json!({
            "type": "message_delta",
            "delta": {"stop_reason": "tool_use", "stop_sequence": null},
            "usage": {"output_tokens": 190}
        }),
    ));
    chunks.push(sse_event("message_stop", json!({"type": "message_stop"})));
    chunks
}

fn extract_task_id(request: &Value) -> Option<String> {
    let text = request.get("messages")?.to_string();
    let marker = "任务 ID：";
    let start = text.find(marker)? + marker.len();
    let task_id: String = text[start..]
        .chars()
        .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '-')
        .collect();
    if task_id.is_empty() {
        None
    } else {
        Some(task_id)
    }
}

fn plan_step(
    step: usize,
    task_id: Option<&str>,
    demo_suffix: &str,
    conflict: bool,
) -> (&'static str, Option<(&'static str, Value)>, &'static str) {
    let task_label = task_id.unwrap_or("unknown");
    let file_name = if conflict {
        "qihive-conflict.txt".to_string()
    } else {
        format!("qihive-demo{demo_suffix}.txt")
    };
    let shell_command = if cfg!(windows) {
        format!("Get-Content -Raw -Encoding UTF8 {file_name}")
    } else {
        format!("cat {file_name}")
    };
    if conflict {
        let initial_content = format!("来源：{task_label}\n");
        let edited_content = format!("完成：{task_label}");
        return match step {
            0 => (
                "我先创建冲突演示文件。",
                Some((
                    "write_file",
                    json!({"path": file_name, "content": initial_content}),
                )),
                "",
            ),
            1 => (
                "修改冲突演示文件内容。",
                Some((
                    "edit_file",
                    json!({
                        "path": file_name,
                        "old_string": format!("来源：{task_label}"),
                        "new_string": edited_content
                    }),
                )),
                "",
            ),
            2 => (
                "读取文件确认修改结果。",
                Some(("read_file", json!({"path": file_name}))),
                "",
            ),
            3 => (
                "执行命令查看文件内容。",
                Some((
                    "run_shell",
                    json!({"command": shell_command, "timeout_secs": 15}),
                )),
                "",
            ),
            _ => (
                "",
                None,
                "已完成冲突演示任务的端到端修改（所有任务写入同一文件以触发合并冲突）。",
            ),
        };
    }
    match step {
        0 => (
            "我先创建演示文件。",
            Some((
                "write_file",
                json!({"path": file_name, "content": "Hello, Qihive!\n"}),
            )),
            "",
        ),
        1 => (
            "接着把问候语替换成中文。",
            Some((
                "edit_file",
                json!({
                    "path": file_name,
                    "old_string": "Hello",
                    "new_string": "你好"
                }),
            )),
            "",
        ),
        2 => (
            "读取文件确认修改结果。",
            Some(("read_file", json!({"path": file_name}))),
            "",
        ),
        3 => (
            "执行命令查看文件内容。",
            Some((
                "run_shell",
                json!({"command": shell_command, "timeout_secs": 15}),
            )),
            "",
        ),
        _ => (
            "",
            None,
            "已完成端到端演示：写入并编辑了演示文件，读取文件并执行命令验证了内容。",
        ),
    }
}

fn read_request(stream: &mut TcpStream) -> io::Result<Option<Value>> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = find_bytes(&buffer, b"\r\n\r\n") {
            break position;
        }
        let count = stream.read(&mut temp)?;
        if count == 0 {
            return Ok(None);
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
        let count = stream.read(&mut temp)?;
        if count == 0 {
            break;
        }
        buffer.extend_from_slice(&temp[..count]);
    }
    let body_end = (body_start + content_length).min(buffer.len());
    let value = serde_json::from_slice(&buffer[body_start..body_end]).unwrap_or_else(|_| json!({}));
    Ok(Some(value))
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn count_tool_results(protocol: Protocol, request: &Value) -> usize {
    let Some(messages) = request.get("messages").and_then(Value::as_array) else {
        return 0;
    };
    // 只统计“最后一条用户提示词”之后的工具结果：
    // 返工会在同一会话追加新的用户提示词，此时 Worker 演示脚本应从第 1 步重新开始。
    match protocol {
        Protocol::OpenAi => {
            let start = messages
                .iter()
                .rposition(|message| message.get("role").and_then(Value::as_str) == Some("user"))
                .map(|index| index + 1)
                .unwrap_or(0);
            messages[start..]
                .iter()
                .filter(|message| message.get("role").and_then(Value::as_str) == Some("tool"))
                .count()
        }
        Protocol::Anthropic => {
            let start = messages
                .iter()
                .rposition(|message| {
                    message.get("role").and_then(Value::as_str) == Some("user")
                        && message
                            .get("content")
                            .and_then(Value::as_array)
                            .map(|blocks| {
                                blocks.iter().any(|block| {
                                    block.get("type").and_then(Value::as_str) == Some("text")
                                })
                            })
                            .unwrap_or(false)
                })
                .map(|index| index + 1)
                .unwrap_or(0);
            messages[start..]
                .iter()
                .filter_map(|message| message.get("content").and_then(Value::as_array))
                .flatten()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_result"))
                .count()
        }
    }
}

fn log_tool_results(protocol: Protocol, request: &Value) {
    let Some(messages) = request.get("messages").and_then(Value::as_array) else {
        return;
    };
    match protocol {
        Protocol::OpenAi => {
            for message in messages {
                if message.get("role").and_then(Value::as_str) == Some("tool") {
                    let content = message.get("content").and_then(Value::as_str).unwrap_or("");
                    eprintln!("[mock] 工具结果：{}", preview(content));
                }
            }
        }
        Protocol::Anthropic => {
            for message in messages {
                if let Some(blocks) = message.get("content").and_then(Value::as_array) {
                    for block in blocks {
                        if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                            let content =
                                block.get("content").and_then(Value::as_str).unwrap_or("");
                            eprintln!("[mock] 工具结果：{}", preview(content));
                        }
                    }
                }
            }
        }
    }
}

fn preview(text: &str) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut result: String = collapsed.chars().take(160).collect();
    if collapsed.chars().count() > 160 {
        result.push('…');
    }
    result
}

fn split_text(text: &str, chunk_chars: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    chars
        .chunks(chunk_chars.max(1))
        .map(|chunk| chunk.iter().collect())
        .collect()
}

fn sse_data(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn sse_event(name: &str, value: Value) -> String {
    format!("event: {name}\ndata: {value}\n\n")
}

fn build_openai_chunks(
    step: usize,
    preamble: &str,
    tool: Option<(&str, Value)>,
    final_text: &str,
) -> Vec<String> {
    let mut chunks = Vec::new();
    let input_tokens = 120 + step as u64 * 40;
    if let Some((name, arguments)) = tool {
        if !preamble.is_empty() {
            chunks.push(sse_data(json!({
                "choices": [{"index": 0, "delta": {"role": "assistant", "content": preamble}}]
            })));
        }
        let call_id = format!("call_demo_{step}");
        chunks.push(sse_data(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [{
                "index": 0,
                "id": call_id,
                "type": "function",
                "function": {"name": name, "arguments": ""}
            }]}}]
        })));
        let argument_text = arguments.to_string();
        let parts = split_text(&argument_text, (argument_text.chars().count() / 2).max(1));
        for part in &parts {
            chunks.push(sse_data(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {"arguments": part}
                }]}}]
            })));
        }
        chunks.push(sse_data(json!({
            "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
        })));
        chunks.push(sse_data(json!({
            "choices": [],
            "usage": {"prompt_tokens": input_tokens, "completion_tokens": 45 + step as u64 * 12}
        })));
    } else {
        for part in split_text(final_text, 8) {
            chunks.push(sse_data(json!({
                "choices": [{"index": 0, "delta": {"content": part}}]
            })));
        }
        chunks.push(sse_data(json!({
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
        })));
        chunks.push(sse_data(json!({
            "choices": [],
            "usage": {"prompt_tokens": input_tokens, "completion_tokens": 36}
        })));
    }
    chunks.push("data: [DONE]\n\n".to_string());
    chunks
}

fn build_anthropic_chunks(
    step: usize,
    preamble: &str,
    tool: Option<(&str, Value)>,
    final_text: &str,
) -> Vec<String> {
    let mut chunks = Vec::new();
    let input_tokens = 130 + step as u64 * 40;
    chunks.push(sse_event(
        "message_start",
        json!({
            "type": "message_start",
            "message": {
                "id": format!("msg_demo_{step}"),
                "type": "message",
                "role": "assistant",
                "content": [],
                "model": "mock-claude",
                "stop_reason": null,
                "stop_sequence": null,
                "usage": {"input_tokens": input_tokens, "output_tokens": 1}
            }
        }),
    ));
    if let Some((name, arguments)) = tool {
        if !preamble.is_empty() {
            chunks.push(sse_event(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "text", "text": ""}
                }),
            ));
            chunks.push(sse_event(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "text_delta", "text": preamble}
                }),
            ));
            chunks.push(sse_event(
                "content_block_stop",
                json!({"type": "content_block_stop", "index": 0}),
            ));
        }
        chunks.push(sse_event(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 1,
                "content_block": {
                    "type": "tool_use",
                    "id": format!("toolu_demo_{step}"),
                    "name": name,
                    "input": {}
                }
            }),
        ));
        let argument_text = arguments.to_string();
        let parts = split_text(&argument_text, (argument_text.chars().count() / 2).max(1));
        for part in &parts {
            chunks.push(sse_event(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 1,
                    "delta": {"type": "input_json_delta", "partial_json": part}
                }),
            ));
        }
        chunks.push(sse_event(
            "content_block_stop",
            json!({"type": "content_block_stop", "index": 1}),
        ));
        chunks.push(sse_event(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use", "stop_sequence": null},
                "usage": {"output_tokens": 45 + step as u64 * 12}
            }),
        ));
    } else {
        chunks.push(sse_event(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""}
            }),
        ));
        for part in split_text(final_text, 8) {
            chunks.push(sse_event(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "text_delta", "text": part}
                }),
            ));
        }
        chunks.push(sse_event(
            "content_block_stop",
            json!({"type": "content_block_stop", "index": 0}),
        ));
        chunks.push(sse_event(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                "usage": {"output_tokens": 30}
            }),
        ));
    }
    chunks.push(sse_event("message_stop", json!({"type": "message_stop"})));
    chunks
}
