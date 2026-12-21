//! M1.5 CLI 集成测试：角色模型分离、integration 合并（成功/冲突）、qihive diff、--plan-review。

use std::fs;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qihive::cluster::{RunStatus, RunSummary, TaskStatus};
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

fn git_ref_exists(cwd: &Path, reference: &str) -> bool {
    Command::new("git")
        .args(["show-ref", "--verify", "--quiet", reference])
        .current_dir(cwd)
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn setup_repo(path: &Path) -> String {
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
    fs::write(path.join("README.md"), "# Demo\n").unwrap();
    git_ok(path, &["add", "-A"]);
    git_ok(path, &["commit", "-m", "init"]);
    git_ok(path, &["rev-parse", "HEAD"])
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
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn sse(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn split_text(text: &str, chunk_chars: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    chars
        .chunks(chunk_chars.max(1))
        .map(|chunk| chunk.iter().collect())
        .collect()
}

fn tool_call_sse(
    name: &str,
    arguments: &str,
    prompt_tokens: u64,
    completion_tokens: u64,
) -> Vec<String> {
    let mut chunks = vec![sse(json!({
        "choices": [{"delta": {"role": "assistant", "content": "开始处理。"}}]
    }))];
    chunks.push(sse(json!({
        "choices": [{"delta": {"tool_calls": [{
            "index": 0,
            "id": "call_mock",
            "type": "function",
            "function": {"name": name, "arguments": ""}
        }]}}]
    })));
    for part in split_text(arguments, (arguments.chars().count() / 2).max(1)) {
        chunks.push(sse(json!({
            "choices": [{"delta": {"tool_calls": [{
                "index": 0,
                "function": {"arguments": part}
            }]}}]
        })));
    }
    chunks.push(sse(json!({
        "choices": [{"delta": {}, "finish_reason": "tool_calls"}]
    })));
    chunks.push(sse(json!({
        "choices": [],
        "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens}
    })));
    chunks.push("data: [DONE]\n\n".to_string());
    chunks
}

fn final_text_sse(text: &str, prompt_tokens: u64, completion_tokens: u64) -> Vec<String> {
    let mut chunks: Vec<String> = split_text(text, 6)
        .into_iter()
        .map(|part| sse(json!({"choices": [{"delta": {"content": part}}]})))
        .collect();
    chunks.push(sse(json!({
        "choices": [{"delta": {}, "finish_reason": "stop"}]
    })));
    chunks.push(sse(json!({
        "choices": [],
        "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens}
    })));
    chunks.push("data: [DONE]\n\n".to_string());
    chunks
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerMode {
    RoleTest,
    MultiFile,
    Conflict,
}

fn has_tool(request: &Value, name: &str) -> bool {
    request
        .get("tools")
        .and_then(Value::as_array)
        .map(|tools| {
            tools
                .iter()
                .any(|tool| tool.pointer("/function/name").and_then(Value::as_str) == Some(name))
        })
        .unwrap_or(false)
}

fn extract_task_id(request: &Value) -> String {
    let text = request
        .get("messages")
        .map(Value::to_string)
        .unwrap_or_default();
    let marker = "任务 ID：";
    let Some(start) = text.find(marker) else {
        return "unknown".to_string();
    };
    let rest = &text[start + marker.len()..];
    let task_id: String = rest
        .chars()
        .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '-')
        .collect();
    if task_id.is_empty() {
        "unknown".to_string()
    } else {
        task_id
    }
}

fn count_tool_results(request: &Value) -> usize {
    let Some(messages) = request.get("messages").and_then(Value::as_array) else {
        return 0;
    };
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

async fn spawn_mock_openai(
    mode: WorkerMode,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured_server = captured.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let Some(body) = read_http_body(&mut stream).await else {
                continue;
            };
            let request: Value = serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
            captured_server.lock().unwrap().push(request.clone());
            let chunks = if has_tool(&request, "submit_plan") {
                let plan = json!({
                    "goal": "编写结果文件",
                    "tasks": [{
                        "id": "t1",
                        "title": "编写结果文件",
                        "description": "在工作区根目录创建 result.txt",
                        "acceptance_criteria": ["result.txt 存在且内容正确"],
                        "kind": "implement",
                        "depends_on": [],
                        "write_scope": ["result.txt"],
                        "verify_commands": []
                    }]
                });
                tool_call_sse("submit_plan", &plan.to_string(), 300, 100)
            } else if has_tool(&request, "submit_verification") {
                let result = json!({
                    "verdict": "passed",
                    "score": 1.0,
                    "summary": "结果符合验收标准",
                    "issues": []
                });
                tool_call_sse("submit_verification", &result.to_string(), 150, 50)
            } else {
                let task_id = extract_task_id(&request);
                let turn = count_tool_results(&request);
                if turn == 0 {
                    let (path, content) = match mode {
                        WorkerMode::RoleTest => ("result.txt".to_string(), "hello\n".to_string()),
                        WorkerMode::MultiFile => {
                            (format!("{task_id}.txt"), format!("content {task_id}\n"))
                        }
                        WorkerMode::Conflict => {
                            ("conflict.txt".to_string(), format!("task {task_id}\n"))
                        }
                    };
                    let arguments = json!({"path": path, "content": content}).to_string();
                    tool_call_sse("write_file", &arguments, 100, 20)
                } else {
                    final_text_sse("已完成修改", 100, 20)
                }
            };
            send_sse(&mut stream, &chunks).await;
        }
    });
    (base_url, captured, handle)
}

fn run_cli(home: &Path, cwd: &Path, repo: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(qihive_bin());
    command
        .current_dir(cwd)
        .env("QIHIVE_HOME", home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("QIHIVE_PLANNER_MODEL")
        .env_remove("QIHIVE_VERIFIER_MODEL")
        .stdin(Stdio::null())
        .args([
            "run",
            "--agents",
            "1",
            "--provider",
            "openai",
            "--model",
            "worker-model",
            "--base-url",
            "http://127.0.0.1:9/v1",
            "--api-key",
            "test-key",
            "--cwd",
            repo.to_str().unwrap(),
        ])
        .args(args);
    command.output().expect("应能启动 qihive 二进制")
}

fn write_plan(path: &Path, tasks: Value) {
    fs::write(
        path,
        json!({"goal": "M1.5 测试计划", "tasks": tasks}).to_string(),
    )
    .unwrap();
}

fn two_task_plan() -> Value {
    json!([
        {
            "id": "t1",
            "title": "任务一",
            "description": "创建任务一文件",
            "acceptance_criteria": ["t1.txt 存在"],
            "write_scope": ["t1.txt"],
            "verify_commands": []
        },
        {
            "id": "t2",
            "title": "任务二",
            "description": "创建任务二文件",
            "acceptance_criteria": ["t2.txt 存在"],
            "write_scope": ["t2.txt"],
            "verify_commands": []
        }
    ])
}

fn run_diff(home: &Path, cwd: &Path, args: &[&str]) -> Output {
    Command::new(qihive_bin())
        .current_dir(cwd)
        .env("QIHIVE_HOME", home)
        .args(["diff"])
        .args(args)
        .output()
        .expect("应能启动 qihive diff")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_role_models_and_usage_are_recorded_per_role() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    setup_repo(&repo);
    let (base_url, captured, server) = spawn_mock_openai(WorkerMode::RoleTest).await;

    let output = Command::new(qihive_bin())
        .current_dir(dir.path())
        .env("QIHIVE_HOME", &home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .stdin(Stdio::null())
        .args([
            "run",
            "编写结果文件",
            "--agents",
            "1",
            "--provider",
            "openai",
            "--model",
            "worker-model",
            "--planner-model",
            "planner-model",
            "--verifier-model",
            "verifier-model",
            "--verify",
            "llm",
            "--no-auto-verify",
            "--base-url",
            &base_url,
            "--api-key",
            "test-key",
            "--cwd",
            repo.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "run 应成功，code={:?} stderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: RunSummary =
        serde_json::from_slice(&output.stdout).expect("stdout 应为 RunSummary JSON");
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.models.worker, "worker-model");
    assert_eq!(summary.models.planner, "planner-model");
    assert_eq!(summary.models.verifier, "verifier-model");
    assert_eq!(summary.role_usage.planner_tokens, 400);
    assert_eq!(summary.role_usage.worker_tokens, 240);
    assert_eq!(summary.role_usage.verifier_tokens, 200);
    assert_eq!(summary.role_usage.total(), 840);
    assert_eq!(summary.total_tokens, 840);

    let requests = captured.lock().unwrap().clone();
    let planner: Vec<&Value> = requests
        .iter()
        .filter(|request| has_tool(request, "submit_plan"))
        .collect();
    let verifier: Vec<&Value> = requests
        .iter()
        .filter(|request| has_tool(request, "submit_verification"))
        .collect();
    let workers: Vec<&Value> = requests
        .iter()
        .filter(|request| {
            !has_tool(request, "submit_plan") && !has_tool(request, "submit_verification")
        })
        .collect();
    assert_eq!(planner.len(), 1);
    assert_eq!(planner[0]["model"], "planner-model");
    assert_eq!(verifier.len(), 1);
    assert_eq!(verifier[0]["model"], "verifier-model");
    assert_eq!(workers.len(), 2);
    assert!(workers
        .iter()
        .all(|request| request["model"] == "worker-model"));

    let run_dir = home.join("runs").join(&summary.run_id);
    let summary_file: RunSummary =
        serde_json::from_str(&fs::read_to_string(run_dir.join("summary.json")).unwrap()).unwrap();
    assert_eq!(summary_file.models.planner, "planner-model");
    assert_eq!(summary_file.role_usage.verifier_tokens, 200);
    let report = fs::read_to_string(run_dir.join("report.md")).unwrap();
    assert!(report.contains("Planner=`planner-model`"));
    assert!(report.contains("Worker=`worker-model`"));
    assert!(report.contains("Verifier=`verifier-model`"));
    assert!(report.contains("Planner 400 / Worker 240 / Verifier 200"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_role_models_from_config_file() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    setup_repo(&repo);
    let (base_url, captured, server) = spawn_mock_openai(WorkerMode::RoleTest).await;
    fs::write(
        home.join("config.toml"),
        format!(
            "provider = \"openai\"\nmodel = \"cfg-worker\"\nplanner_model = \"cfg-planner\"\nverifier_model = \"cfg-verifier\"\nbase_url = \"{base_url}\"\napi_key = \"cfg-key\"\n"
        ),
    )
    .unwrap();
    let output = Command::new(qihive_bin())
        .current_dir(dir.path())
        .env("QIHIVE_HOME", &home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .stdin(Stdio::null())
        .args([
            "run",
            "编写结果文件",
            "--agents",
            "1",
            "--verify",
            "llm",
            "--no-auto-verify",
            "--cwd",
            repo.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "run 应成功，code={:?} stderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: RunSummary = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary.models.worker, "cfg-worker");
    assert_eq!(summary.models.planner, "cfg-planner");
    assert_eq!(summary.models.verifier, "cfg-verifier");
    let requests = captured.lock().unwrap().clone();
    assert!(requests
        .iter()
        .any(|request| has_tool(request, "submit_plan") && request["model"] == "cfg-planner"));
    assert!(requests
        .iter()
        .any(|request| has_tool(request, "submit_verification")
            && request["model"] == "cfg-verifier"));
    assert!(requests
        .iter()
        .any(|request| !has_tool(request, "submit_plan")
            && !has_tool(request, "submit_verification")
            && request["model"] == "cfg-worker"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_integration_merge_success_diff_and_plan_review_yes() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    let head_before = setup_repo(&repo);
    write_plan(&dir.path().join("plan.json"), two_task_plan());
    let (base_url, _captured, server) = spawn_mock_openai(WorkerMode::MultiFile).await;

    let output = Command::new(qihive_bin())
        .current_dir(dir.path())
        .env("QIHIVE_HOME", &home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .stdin(Stdio::null())
        .args([
            "run",
            "--plan-file",
            "plan.json",
            "--agents",
            "2",
            "--provider",
            "openai",
            "--model",
            "worker-model",
            "--base-url",
            &base_url,
            "--api-key",
            "test-key",
            "--cwd",
            repo.to_str().unwrap(),
            "--verify",
            "none",
            "--merge-strategy",
            "integration",
            "--plan-review",
            "--yes",
            "--print",
            "--json",
        ])
        .output()
        .unwrap();
    server.abort();
    assert_eq!(
        output.status.code(),
        Some(0),
        "run 应成功，stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("已通过 --yes 自动确认计划"),
        "stderr={stderr}"
    );
    let summary: RunSummary =
        serde_json::from_slice(&output.stdout).expect("stdout 应为 RunSummary JSON");
    assert_eq!(summary.status, RunStatus::Completed);
    let run_id = summary.run_id.clone();
    let integration_branch = format!("qihive/integration/{run_id}");
    assert_eq!(
        summary.integration_branch.as_deref(),
        Some(integration_branch.as_str())
    );
    let merge = summary.merge.as_ref().expect("应包含合并报告");
    assert!(merge.conflicts.is_empty());
    assert_eq!(merge.merged_tasks.len(), 2);
    assert_eq!(merge.integration_branch, integration_branch);

    // main 与用户工作区未被修改，集成分支包含两个任务改动
    assert_eq!(git_ok(&repo, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(
        git_ok(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "main"
    );
    assert_eq!(git_ok(&repo, &["status", "--porcelain"]), "");
    assert!(!repo.join("t1.txt").exists());
    assert!(git_ref_exists(
        &repo,
        &format!("refs/heads/{integration_branch}")
    ));
    assert_eq!(
        git_ok(&repo, &["show", &format!("{integration_branch}:t1.txt")]),
        "content t1"
    );
    assert_eq!(
        git_ok(&repo, &["show", &format!("{integration_branch}:t2.txt")]),
        "content t2"
    );

    let run_dir = home.join("runs").join(&run_id);
    assert!(run_dir.join("integration.diff").is_file());
    assert!(run_dir.join("patches/t1.diff").is_file());
    assert!(run_dir.join("patches/t2.diff").is_file());
    let report = fs::read_to_string(run_dir.join("report.md")).unwrap();
    assert!(report.contains("## 集成合并"));
    assert!(report.contains(&integration_branch));
    assert!(report.contains("合并冲突**：无"));
    let summary_file = fs::read_to_string(run_dir.join("summary.json")).unwrap();
    assert!(summary_file.contains("\"merge\""));

    // qihive diff：整次 Run（优先集成分支 diff）
    let run_diff_output = run_diff(&home, dir.path(), &[&run_id]);
    assert!(run_diff_output.status.success());
    let run_diff_text = String::from_utf8_lossy(&run_diff_output.stdout);
    assert!(run_diff_text.contains("集成分支"));
    assert!(run_diff_text.contains("t1.txt"));
    assert!(run_diff_text.contains("t2.txt"));

    // 单任务 diff
    let task_diff_output = run_diff(&home, dir.path(), &[&run_id, "--task", "t1"]);
    assert!(task_diff_output.status.success());
    let task_diff_text = String::from_utf8_lossy(&task_diff_output.stdout);
    assert!(task_diff_text.contains("任务 t1"));
    assert!(task_diff_text.contains("t1.txt"));
    assert!(!task_diff_text.contains("t2.txt"));

    // --stat 统计
    let stat_output = run_diff(&home, dir.path(), &[&run_id, "--task", "t1", "--stat"]);
    assert!(stat_output.status.success());
    let stat_text = String::from_utf8_lossy(&stat_output.stdout);
    assert!(stat_text.contains("t1.txt | +1 -0"), "stat={stat_text}");
    assert!(stat_text.contains("合计：1 个文件，+1 / -0"));

    // 导出补丁（--output / --export）
    let export_path = dir.path().join("out/t1.patch");
    let export_output = run_diff(
        &home,
        dir.path(),
        &[
            &run_id,
            "--task",
            "t1",
            "--output",
            export_path.to_str().unwrap(),
        ],
    );
    assert!(export_output.status.success());
    assert!(String::from_utf8_lossy(&export_output.stdout).contains("已导出补丁"));
    let exported = fs::read_to_string(&export_path).unwrap();
    assert!(exported.contains("diff --git a/t1.txt b/t1.txt"));
    let alias_output = run_diff(
        &home,
        dir.path(),
        &[&run_id, "--task", "t2", "--export", "t2.patch"],
    );
    assert!(alias_output.status.success());
    assert!(dir.path().join("t2.patch").is_file());

    // 不存在的任务应失败
    let missing = run_diff(&home, dir.path(), &[&run_id, "--task", "ghost"]);
    assert_eq!(missing.status.code(), Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_integration_merge_conflict_exit_code_and_report() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    let head_before = setup_repo(&repo);
    write_plan(&dir.path().join("plan.json"), two_task_plan());
    let (base_url, _captured, server) = spawn_mock_openai(WorkerMode::Conflict).await;

    let output = Command::new(qihive_bin())
        .current_dir(dir.path())
        .env("QIHIVE_HOME", &home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .stdin(Stdio::null())
        .args([
            "run",
            "--plan-file",
            "plan.json",
            "--agents",
            "1",
            "--provider",
            "openai",
            "--model",
            "worker-model",
            "--base-url",
            &base_url,
            "--api-key",
            "test-key",
            "--cwd",
            repo.to_str().unwrap(),
            "--verify",
            "none",
            "--merge-strategy",
            "integration",
            "--print",
            "--json",
        ])
        .output()
        .unwrap();
    server.abort();
    assert_eq!(
        output.status.code(),
        Some(5),
        "合并冲突应返回退出码 5，stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: RunSummary =
        serde_json::from_slice(&output.stdout).expect("stdout 应为 RunSummary JSON");
    assert_eq!(summary.status, RunStatus::Completed);
    let run_id = summary.run_id.clone();
    let integration_branch = format!("qihive/integration/{run_id}");
    let merge = summary.merge.as_ref().expect("应包含合并报告");
    assert_eq!(merge.conflicts.len(), 1);
    assert_eq!(merge.conflicts[0].task_id, "t2");
    assert!(merge.conflicts[0]
        .files
        .contains(&"conflict.txt".to_string()));
    assert_eq!(merge.merged_tasks.len(), 1);
    assert_eq!(merge.merged_tasks[0].task_id, "t1");
    assert!(summary
        .tasks
        .iter()
        .all(|task| task.status == TaskStatus::Completed));

    // main 不变，集成分支只包含 t1 的改动，任务补丁全部保留
    assert_eq!(git_ok(&repo, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(git_ok(&repo, &["status", "--porcelain"]), "");
    assert_eq!(
        git_ok(
            &repo,
            &["show", &format!("{integration_branch}:conflict.txt")]
        ),
        "task t1"
    );
    let run_dir = home.join("runs").join(&run_id);
    assert!(run_dir.join("patches/t1.diff").is_file());
    assert!(run_dir.join("patches/t2.diff").is_file());
    let report = fs::read_to_string(run_dir.join("report.md")).unwrap();
    assert!(report.contains("合并冲突"));
    assert!(report.contains("conflict.txt"));
    assert!(report.contains("退出码 5"));
    assert!(report.contains("t2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_default_merge_strategy_none_does_not_create_integration_branch() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    setup_repo(&repo);
    write_plan(
        &dir.path().join("plan.json"),
        json!([{
            "id": "t1",
            "title": "任务一",
            "description": "创建任务一文件",
            "acceptance_criteria": ["t1.txt 存在"],
            "write_scope": ["t1.txt"],
            "verify_commands": []
        }]),
    );
    let (base_url, _captured, server) = spawn_mock_openai(WorkerMode::MultiFile).await;
    let output = Command::new(qihive_bin())
        .current_dir(dir.path())
        .env("QIHIVE_HOME", &home)
        .env_remove("QIHIVE_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .stdin(Stdio::null())
        .args([
            "run",
            "--plan-file",
            "plan.json",
            "--agents",
            "1",
            "--provider",
            "openai",
            "--model",
            "worker-model",
            "--base-url",
            &base_url,
            "--api-key",
            "test-key",
            "--cwd",
            repo.to_str().unwrap(),
            "--verify",
            "none",
            "--print",
            "--json",
        ])
        .output()
        .unwrap();
    server.abort();
    assert_eq!(output.status.code(), Some(0));
    let summary: RunSummary = serde_json::from_slice(&output.stdout).unwrap();
    assert!(summary.merge.is_none());
    assert!(summary.integration_branch.is_none());
    let run_dir = home.join("runs").join(&summary.run_id);
    assert!(!run_dir.join("integration.diff").exists());
    assert!(!git_ref_exists(
        &repo,
        &format!("refs/heads/qihive/integration/{}", summary.run_id)
    ));
}

#[test]
fn test_cli_plan_review_non_interactive_exits_six_without_worktrees() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&repo).unwrap();
    setup_repo(&repo);
    write_plan(
        &dir.path().join("plan.json"),
        json!([{
            "id": "t1",
            "title": "任务一",
            "description": "创建任务一文件",
            "acceptance_criteria": ["t1.txt 存在"],
            "write_scope": ["t1.txt"],
            "verify_commands": []
        }]),
    );
    let output = run_cli(
        &home,
        dir.path(),
        &repo,
        &[
            "--plan-file",
            "plan.json",
            "--plan-review",
            "--verify",
            "none",
            "--print",
        ],
    );
    assert_eq!(
        output.status.code(),
        Some(6),
        "非交互 --plan-review 应返回退出码 6，stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("--plan-review 需要交互式终端确认"),
        "stderr={stderr}"
    );
    assert!(stderr.contains("未创建 worktree"), "stderr={stderr}");
    assert!(
        !home.join("worktrees").exists()
            || fs::read_dir(home.join("worktrees"))
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(true),
        "拒绝计划后不应创建任何 worktree"
    );
    let run_dir = fs::read_dir(home.join("runs"))
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .expect("应存在 Run 目录");
    let run_json: Value =
        serde_json::from_str(&fs::read_to_string(run_dir.join("run.json")).unwrap()).unwrap();
    assert_eq!(run_json["status"], "cancelled");
    assert!(run_dir.join("plan.json").is_file());
    assert!(!run_dir.join("tasks").exists());
    let report = fs::read_to_string(run_dir.join("report.md")).unwrap();
    assert!(report.contains("已取消"));
}
