//! 内置工具集成测试：文件读写编辑、搜索、路径越界拒绝、命令执行超时与截断。

use std::fs;
use std::time::{Duration, Instant};

use qihive::tools::{ToolContext, ToolRegistry};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

fn make_ctx(root: &std::path::Path) -> ToolContext {
    ToolContext::new(root, CancellationToken::new())
}

async fn run(
    registry: &ToolRegistry,
    name: &str,
    args: Value,
    ctx: &ToolContext,
) -> (String, bool) {
    let output = registry.execute(name, &args.to_string(), ctx).await;
    (output.content, output.is_error)
}

#[tokio::test]
async fn test_file_tools_write_read_edit_list_grep_flow() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();

    let (content, is_error) = run(
        &registry,
        "write_file",
        json!({"path": "src/a.txt", "content": "hello\nworld\n"}),
        &ctx,
    )
    .await;
    assert!(!is_error, "写入应成功：{content}");
    assert!(root.join("src").join("a.txt").exists());

    let (content, is_error) = run(&registry, "read_file", json!({"path": "src/a.txt"}), &ctx).await;
    assert!(!is_error);
    assert_eq!(content, "hello\nworld");

    let (content, is_error) = run(
        &registry,
        "read_file",
        json!({"path": "src/a.txt", "offset": 2, "limit": 1}),
        &ctx,
    )
    .await;
    assert!(!is_error);
    assert_eq!(content, "world");

    let (content, is_error) = run(
        &registry,
        "edit_file",
        json!({"path": "src/a.txt", "old_string": "world", "new_string": "Qihive"}),
        &ctx,
    )
    .await;
    assert!(!is_error, "唯一替换应成功：{content}");
    assert_eq!(
        fs::read_to_string(root.join("src/a.txt")).unwrap(),
        "hello\nQihive\n"
    );

    let (content, is_error) = run(
        &registry,
        "edit_file",
        json!({"path": "src/a.txt", "old_string": "missing", "new_string": "x"}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(
        content.contains("not_found"),
        "未找到应返回结构化错误：{content}"
    );

    let (content, is_error) = run(
        &registry,
        "edit_file",
        json!({"path": "src/a.txt", "old_string": "l", "new_string": "x"}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(
        content.contains("多处") || content.contains("处匹配"),
        "多处匹配应报错：{content}"
    );

    let (content, is_error) = run(&registry, "list_dir", json!({"path": "."}), &ctx).await;
    assert!(!is_error);
    assert!(content.contains("[目录] src/"));
    let (content, is_error) = run(&registry, "list_dir", json!({"path": "src"}), &ctx).await;
    assert!(!is_error);
    assert!(content.contains("[文件] a.txt"));

    let (content, is_error) = run(
        &registry,
        "grep",
        json!({"pattern": "qihive", "ignore_case": true}),
        &ctx,
    )
    .await;
    assert!(!is_error);
    assert!(
        content.contains("src/a.txt:2: Qihive"),
        "grep 结果：{content}"
    );

    let (content, is_error) = run(&registry, "grep", json!({"pattern": "("}), &ctx).await;
    assert!(is_error);
    assert!(content.contains("invalid_args"));
}

#[tokio::test]
async fn test_grep_skips_default_ignored_directories() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    fs::create_dir_all(root.join("target")).unwrap();
    fs::write(root.join("target/hidden.txt"), "needle-token\n").unwrap();
    fs::write(root.join("visible.txt"), "needle-token\n").unwrap();
    let registry = ToolRegistry::coding_default();
    let ctx = make_ctx(&root);
    let (content, is_error) =
        run(&registry, "grep", json!({"pattern": "needle-token"}), &ctx).await;
    assert!(!is_error);
    assert!(content.contains("visible.txt:1:"));
    assert!(
        !content.contains("hidden.txt"),
        "target 目录应被跳过：{content}"
    );
}

#[tokio::test]
async fn test_tools_reject_path_escape_and_absolute_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("work");
    fs::create_dir_all(&root).unwrap();
    let root = root.canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();

    let (content, is_error) = run(
        &registry,
        "write_file",
        json!({"path": "../escape.txt", "content": "bad"}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(
        content.contains("path_escape"),
        "应返回 path_escape：{content}"
    );
    assert!(!dir.path().join("escape.txt").exists());

    let absolute = dir.path().join("escape.txt");
    let (content, is_error) = run(
        &registry,
        "read_file",
        json!({"path": absolute.to_string_lossy()}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(content.contains("path_escape"));

    let (content, is_error) = run(&registry, "list_dir", json!({"path": ".."}), &ctx).await;
    assert!(is_error);
    assert!(content.contains("path_escape"));

    let (content, is_error) = run(
        &registry,
        "grep",
        json!({"pattern": "x", "path": "../"}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(content.contains("path_escape"));

    let (content, is_error) = run(
        &registry,
        "edit_file",
        json!({"path": "a/../../b", "old_string": "a", "new_string": "b"}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(content.contains("path_escape"));
}

#[tokio::test]
async fn test_edit_file_handles_crlf_file_with_lf_old_string() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    fs::write(root.join("win.txt"), "line1\r\nline2\r\n").unwrap();
    let registry = ToolRegistry::coding_default();
    let ctx = make_ctx(&root);
    let (content, is_error) = run(
        &registry,
        "edit_file",
        json!({"path": "win.txt", "old_string": "line1\nline2", "new_string": "A\nB"}),
        &ctx,
    )
    .await;
    assert!(!is_error, "CRLF 兼容替换应成功：{content}");
    assert_eq!(
        fs::read_to_string(root.join("win.txt")).unwrap(),
        "A\r\nB\r\n"
    );
}

#[tokio::test]
async fn test_unknown_tool_and_invalid_arguments_return_structured_errors() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();

    let output = registry.execute("not_exists", "{}", &ctx).await;
    assert!(output.is_error);
    assert!(output.content.contains("unknown_tool"));

    let output = registry.execute("read_file", "{not json", &ctx).await;
    assert!(output.is_error);
    assert!(output.content.contains("invalid_args"));

    let output = registry.execute("read_file", "[]", &ctx).await;
    assert!(output.is_error);
    assert!(output.content.contains("invalid_args"));

    let output = registry.execute("read_file", "{}", &ctx).await;
    assert!(output.is_error);
    assert!(output.content.contains("缺少必填参数"));
}

#[tokio::test]
async fn test_run_shell_echo_nonzero_exit_and_invalid_args() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();

    let (echo_cmd, fail_cmd) = if cfg!(windows) {
        ("Write-Output 'hello-qihive'", "Write-Output 'oops'; exit 3")
    } else {
        ("echo hello-qihive", "echo oops; exit 3")
    };
    let (content, is_error) = run(&registry, "run_shell", json!({"command": echo_cmd}), &ctx).await;
    assert!(!is_error, "echo 应成功：{content}");
    assert!(content.contains("退出码: 0"));
    assert!(content.contains("hello-qihive"));

    let (content, is_error) = run(&registry, "run_shell", json!({"command": fail_cmd}), &ctx).await;
    assert!(is_error, "非零退出码应标记失败");
    assert!(content.contains("退出码: 3"));
    assert!(content.contains("oops"));

    let (content, is_error) = run(
        &registry,
        "run_shell",
        json!({"command": echo_cmd, "timeout_secs": 0}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(content.contains("invalid_args"));
    assert!(content.contains("timeout_secs"));
}

#[tokio::test]
async fn test_run_shell_timeout_kills_process() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();
    let sleep_cmd = if cfg!(windows) {
        "Start-Sleep -Seconds 10"
    } else {
        "sleep 10"
    };
    let started = Instant::now();
    let (content, is_error) = run(
        &registry,
        "run_shell",
        json!({"command": sleep_cmd, "timeout_secs": 1}),
        &ctx,
    )
    .await;
    let elapsed = started.elapsed();
    assert!(is_error, "超时应返回错误：{content}");
    assert!(
        content.contains("timeout"),
        "应包含 timeout 错误码：{content}"
    );
    assert!(content.contains("超时"));
    assert!(
        elapsed < Duration::from_secs(6),
        "超时后应及时终止，实际耗时 {:?}",
        elapsed
    );
}

#[tokio::test]
async fn test_run_shell_truncates_long_output() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();
    let long_cmd = if cfg!(windows) {
        "Write-Output ('x' * 20000)"
    } else {
        "head -c 20000 /dev/zero | tr '\\0' 'x'"
    };
    let (content, is_error) = run(
        &registry,
        "run_shell",
        json!({"command": long_cmd, "timeout_secs": 20}),
        &ctx,
    )
    .await;
    assert!(!is_error, "生成长输出应成功：{content}");
    assert!(
        content.contains("输出已截断"),
        "应提示截断：{}",
        &content[..content.len().min(200)]
    );
    assert!(
        content.len() < 40_000,
        "输出应被截断，实际长度 {}",
        content.len()
    );
}

#[tokio::test]
async fn test_run_shell_cancel_during_execution() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let cancel = CancellationToken::new();
    let ctx = ToolContext::new(&root, cancel.clone());
    let registry = ToolRegistry::coding_default();
    let sleep_cmd = if cfg!(windows) {
        "Start-Sleep -Seconds 10"
    } else {
        "sleep 10"
    };
    let cancel_clone = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        cancel_clone.cancel();
    });
    let started = Instant::now();
    let (content, is_error) = run(
        &registry,
        "run_shell",
        json!({"command": sleep_cmd, "timeout_secs": 30}),
        &ctx,
    )
    .await;
    assert!(is_error);
    assert!(
        content.contains("cancelled"),
        "应返回 cancelled 错误码：{content}"
    );
    assert!(started.elapsed() < Duration::from_secs(6));
}

#[tokio::test]
async fn test_run_shell_strips_sensitive_environment_variables() {
    let expected_names = [
        "QIHIVE_API_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GITHUB_TOKEN",
        "GH_TOKEN",
    ];
    for name in expected_names {
        assert!(
            qihive::tools::shell::SENSITIVE_ENV_VARS.contains(&name),
            "敏感变量列表应包含 {name}"
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ctx = make_ctx(&root);
    let registry = ToolRegistry::coding_default();
    let command = if cfg!(windows) {
        "Write-Output ('key=[' + [Environment]::GetEnvironmentVariable('OPENAI_API_KEY') + ']')"
    } else {
        r#"printf 'key=[%s]' "$OPENAI_API_KEY""#
    };
    let (content, is_error) = run(&registry, "run_shell", json!({"command": command}), &ctx).await;
    assert!(!is_error, "命令应成功：{content}");
    assert!(
        content.contains("key=[]"),
        "子进程不应读取到敏感环境变量：{content}"
    );
}
