//! `qihive run` CLI 集成测试：使用本地 mock HTTP 服务器验证完整单 Worker 运行闭环与退出码。

use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qihive::cluster::{
    ClusterEvent, RunSnapshot, RunStatus, RunSummary, SequencedClusterEvent, TaskSnapshot,
    TaskStatus,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn qihive_bin() -> &'static str {
    env!("CARGO_BIN_EXE_qihive")
}

fn git_ok(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("应能执行 git");
    assert!(
        output.status.success(),
        "git {:?} 失败：{}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn setup_repo(path: &Path, head: &str) {
    assert!(Command::new("git")
        .args(["init", "-b", "main"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
    git_ok(path, &["config", "user.name", "Test"]);
    git_ok(path, &["config", "user.email", "test@example.com"]);
    git_ok(path, &["config", "core.autocrlf", "false"]);
    git_ok(path, &["config", "commit.gpgsign", "false"]);
    fs::write(path.join("README.md"), head).unwrap();
    git_ok(path, &["add", "-A"]);
    git_ok(path, &["commit", "-m", "init"]);
}

async fn read_http_body(stream: &mut TcpStream) -> Option<String> {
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
    Some(String::from_utf8_lossy(&buffer[body_start..body_end]).to_string())
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn send_sse(stream: &mut TcpStream, chunks: &[String]) {
    let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
    stream.write_all(header.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    for chunk in chunks {
        stream.write_all(chunk.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn sse(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn worker_sse(turn: usize) -> Vec<String> {
    if turn == 0 {
        let arguments = json!({"path": "result.txt", "content": "hello run"}).to_string();
        vec![
            sse(json!({"choices": [{"delta": {"content": "开始写文件"}}]})),
            sse(json!({"choices": [{"delta": {"tool_calls": [
                    {"index": 0, "id": "call_1", "type": "function", "function": {"name": "write_file", "arguments": arguments}},
                    {"index": 1, "id": "call_shell", "type": "function", "function": {"name": "run_shell", "arguments": "{\"command\":\"git push origin main\"}"}}
                ]}, "finish_reason": "tool_calls"}]})),
            sse(json!({"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 5}})),
            "data: [DONE]\n\n".to_string(),
        ]
    } else {
        vec![
            sse(json!({"choices": [{"delta": {"content": "已完成"}}]})),
            sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
            sse(json!({"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 3}})),
            "data: [DONE]\n\n".to_string(),
        ]
    }
}

fn verifier_sse() -> Vec<String> {
    let arguments = json!({
        "verdict": "passed",
        "score": 1.0,
        "summary": "结果文件符合验收标准",
        "issues": []
    })
    .to_string();
    vec![
        sse(json!({"choices": [{"delta": {"tool_calls": [{
            "index": 0,
            "id": "call_verify",
            "type": "function",
            "function": {"name": "submit_verification", "arguments": arguments}
        }]}, "finish_reason": "tool_calls"}]})),
        sse(json!({"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 5}})),
        "data: [DONE]\n\n".to_string(),
    ]
}

fn run_args(home: &Path, repo: &Path, base_url: &str, extra: &[&str]) -> std::process::Output {
    let mut command = Command::new(qihive_bin());
    command
        .current_dir(repo.parent().unwrap())
        .env("QIHIVE_HOME", home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .env_remove("ANTHROPIC_API_KEY")
        .args([
            "run",
            "--plan-file",
            "plan.json",
            "--agents",
            "1",
            "--provider",
            "openai",
            "--model",
            "mock-worker",
            "--base-url",
            base_url,
            "--api-key",
            "test-key",
            "--cwd",
            repo.to_str().unwrap(),
        ])
        .args(extra);
    command.output().expect("应能启动 qihive 二进制")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_run_full_flow_with_plan_file_and_mock_http_provider() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    setup_repo(&repo, "# Demo\noriginal\n");
    let head_before = git_ok(&repo, &["rev-parse", "HEAD"]);

    let plan_json = json!({
        "goal": "编写结果文件",
        "tasks": [{
            "id": "t1",
            "title": "编写结果文件",
            "description": "在工作区根目录创建 result.txt，内容为 hello run",
            "acceptance_criteria": ["result.txt 内容为 hello run"],
            "write_scope": ["result.txt"],
            "verify_commands": []
        }]
    });
    fs::write(dir.path().join("plan.json"), plan_json.to_string()).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured_server = captured.clone();
    let server = tokio::spawn(async move {
        for turn in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let body = read_http_body(&mut stream).await.unwrap();
            let value: Value = serde_json::from_str(&body).unwrap();
            captured_server.lock().unwrap().push(value);
            let chunks = if turn < 2 {
                worker_sse(turn)
            } else {
                verifier_sse()
            };
            send_sse(&mut stream, &chunks).await;
        }
    });

    let output = run_args(&home, &repo, &base_url, &["--json"]);
    let server_result = tokio::time::timeout(Duration::from_secs(30), server).await;
    assert!(server_result.is_ok(), "mock HTTP 服务器等待请求超时");
    server_result.unwrap().unwrap();

    assert!(
        output.status.success(),
        "run 应成功，退出码={:?}，stderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "stderr 应为空：{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: RunSummary =
        serde_json::from_slice(&output.stdout).expect("stdout 应为 RunSummary JSON");
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.tasks.len(), 1);
    let t1 = &summary.tasks[0];
    assert_eq!(t1.task_id, "t1");
    assert_eq!(t1.status, TaskStatus::Completed);
    let branch = t1.branch.clone().unwrap();
    let run_id = summary.run_id.clone();
    assert_eq!(branch, format!("qihive/{run_id}/t1"));
    assert!(t1.commit_sha.is_some());
    let verification = t1.verification.as_ref().unwrap();
    assert!(!verification.degraded);
    assert!(verification.ok());
    assert_eq!(verification.verifier, "llm");
    assert!(verification.summary.contains("符合验收标准"));
    let report_path = summary.report_path.clone().unwrap();
    assert!(Path::new(&report_path).is_file());

    // 原仓库未被修改，任务分支与提交包含 result.txt
    assert!(!repo.join("result.txt").exists());
    assert_eq!(git_ok(&repo, &["status", "--porcelain"]), "");
    assert_eq!(
        git_ok(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "main"
    );
    assert_eq!(git_ok(&repo, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(
        git_ok(&repo, &["show", &format!("{branch}:result.txt")]),
        "hello run"
    );
    assert_eq!(
        git_ok(&repo, &["log", "-1", "--format=%s", &branch]),
        "qihive(t1): attempt 1 - 编写结果文件"
    );

    // RunStore 产物
    let run_dir = home.join("runs").join(&run_id);
    for relative in [
        "run.json",
        "plan.json",
        "events.jsonl",
        "report.md",
        "summary.json",
        "patches/t1.diff",
        "tasks/t1/task.json",
        "tasks/t1/verifications/attempt-1.json",
    ] {
        assert!(run_dir.join(relative).is_file(), "缺少产物文件：{relative}");
    }
    assert!(
        !run_dir.join("planner").exists(),
        "plan-file 模式不应创建 planner 原始输出"
    );
    let run_snapshot: RunSnapshot =
        serde_json::from_str(&fs::read_to_string(run_dir.join("run.json")).unwrap()).unwrap();
    assert_eq!(run_snapshot.status, RunStatus::Completed);
    assert_eq!(run_snapshot.total_tokens, 63);
    assert_eq!(run_snapshot.total_turns, 2);
    let task_snapshot: TaskSnapshot =
        serde_json::from_str(&fs::read_to_string(run_dir.join("tasks/t1/task.json")).unwrap())
            .unwrap();
    assert_eq!(task_snapshot.status, TaskStatus::Completed);
    assert_eq!(task_snapshot.tokens_used, 63);
    assert!(task_snapshot.last_verification.as_ref().unwrap().ok());
    assert!(task_snapshot.worktree_removed);
    let worktree_path = home.join("worktrees").join(&run_id).join("t1");
    assert!(!worktree_path.exists());
    let session_id = task_snapshot.session_id.clone().unwrap();
    assert!(home
        .join("sessions")
        .join(session_id)
        .join("events.jsonl")
        .is_file());
    let patch = fs::read_to_string(run_dir.join("patches/t1.diff")).unwrap();
    assert!(patch.contains("result.txt"));
    assert!(patch.contains("hello run"));
    let report = fs::read_to_string(&report_path).unwrap();
    assert!(report.contains("编写结果文件"));
    assert!(report.contains(&branch));
    assert!(report.contains("degraded=否"));
    assert!(report.contains("verifier=`llm`"));
    assert!(report.contains("结果文件符合验收标准"));
    assert!(report.contains("llm:acceptance"));

    // 事件完整且 seq 单调
    let events: Vec<SequencedClusterEvent> = fs::read_to_string(run_dir.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(events.windows(2).all(|pair| pair[1].seq > pair[0].seq));
    assert!(matches!(
        events.first().map(|e| &e.event),
        Some(ClusterEvent::RunStarted { .. })
    ));
    assert!(events.iter().any(
        |e| matches!(&e.event, ClusterEvent::PlanStarted { planner } if planner == "plan_file")
    ));
    assert!(events
        .iter()
        .any(|e| matches!(&e.event, ClusterEvent::PlanCreated { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(&e.event, ClusterEvent::TaskReady { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(&e.event, ClusterEvent::WorktreeCreated { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(&e.event, ClusterEvent::WorkerStarted { .. })));
    assert!(events.iter().any(|e| matches!(
        &e.event,
        ClusterEvent::WorkerFinished {
            commit_sha: Some(_),
            ..
        }
    )));
    assert!(events.iter().any(
        |e| matches!(&e.event, ClusterEvent::VerificationFinished { result, .. } if result.verifier == "llm" && result.ok())
    ));
    assert!(events.iter().any(|e| matches!(
        &e.event,
        ClusterEvent::WorktreeRemoved {
            branch_kept: true,
            ..
        }
    )));
    assert!(events.iter().any(|e| matches!(
        &e.event,
        ClusterEvent::ShellAudit {
            command,
            allowed: false,
            reason,
        } if command == "git push origin main"
            && reason.as_deref().unwrap_or_default().contains("git push")
    )));
    assert!(matches!(
        events.last().map(|e| &e.event),
        Some(ClusterEvent::RunFinished { .. })
    ));

    // mock 服务器收到的 Worker 请求符合预期
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let second_request_text = requests[1].to_string();
    assert!(
        second_request_text.contains("command_denied"),
        "第二次请求应包含被拒绝的 run_shell 工具结果：{second_request_text}"
    );
    let verify_request = &requests[2];
    let verify_tool_names: Vec<&str> = verify_request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool.pointer("/function/name").and_then(Value::as_str))
        .collect();
    assert!(verify_tool_names.contains(&"submit_verification"));
    assert!(verify_tool_names.contains(&"read_file"));
    assert!(!verify_tool_names.contains(&"write_file"));
    assert!(!verify_tool_names.contains(&"edit_file"));
    assert!(!verify_tool_names.contains(&"run_shell"));
    let verify_request_text = verify_request.to_string();
    assert!(verify_request_text.contains("独立 Verifier"));
    assert!(verify_request_text.contains("验收标准"));
    let first = &requests[0];
    assert_eq!(first["model"], "mock-worker");
    assert_eq!(first["stream"], true);
    assert_eq!(first["tool_choice"], Value::Null);
    let tool_names: Vec<&str> = first["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool.pointer("/function/name").and_then(Value::as_str))
        .collect();
    assert!(tool_names.contains(&"write_file"));
    let user_prompt = first["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "user")
        .and_then(|message| message["content"].as_str())
        .unwrap();
    assert!(user_prompt.contains("编写结果文件"));
    assert!(user_prompt.contains("工作约束"));
}

#[test]
fn test_cli_run_rejects_invalid_agents() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    for invalid in ["0", "17"] {
        let output = Command::new(qihive_bin())
            .current_dir(dir.path())
            .env("QIHIVE_HOME", &home)
            .args(["run", "实现功能", "--agents", invalid])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("--agents 必须在 1～16 之间"),
            "agents={invalid} stderr={stderr}"
        );
    }
}

#[test]
fn test_cli_run_invalid_plan_file_exits_four() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let plan = json!({
        "goal": "x",
        "tasks": [{
            "id": "t1",
            "title": "任务",
            "description": "描述",
            "acceptance_criteria": ["完成"],
            "depends_on": ["ghost"]
        }]
    });
    fs::write(dir.path().join("plan.json"), plan.to_string()).unwrap();
    let output = Command::new(qihive_bin())
        .current_dir(dir.path())
        .env("QIHIVE_HOME", &home)
        .env_remove("QIHIVE_API_KEY")
        .args(["run", "--plan-file", "plan.json", "--agents", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(4));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("计划校验失败"), "stderr={stderr}");
    assert!(stderr.contains("ghost"), "stderr={stderr}");
}

#[test]
fn test_cli_run_help_lists_m12_options() {
    let output = Command::new(qihive_bin())
        .args(["run", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    for needle in [
        "--agents",
        "--plan-file",
        "--keep-worktrees",
        "--max-attempts",
        "--max-tokens-total",
        "--max-tokens-per-task",
        "--max-wall-secs",
        "--max-task-secs",
        "--allow-shell",
        "--extend-budget",
        "--verify",
        "--no-auto-verify",
        "--json",
    ] {
        assert!(stdout.contains(needle), "run 帮助缺少 {needle}：{stdout}");
    }
}

#[test]
fn test_cli_run_rejects_unsafe_verify_command() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    for invalid in ["rm -rf /", "git push origin main", "cargo test; echo hi"] {
        let output = Command::new(qihive_bin())
            .current_dir(dir.path())
            .env("QIHIVE_HOME", &home)
            .env_remove("QIHIVE_API_KEY")
            .args(["run", "实现功能", "--verify-command", invalid])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "命令：{invalid}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("--verify-command") && stderr.contains("安全校验"),
            "invalid={invalid} stderr={stderr}"
        );
    }
}
