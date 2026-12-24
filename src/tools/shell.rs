//! run_shell 工具：带超时、取消与输出截断上限的命令执行。
//!
//! Windows 优先使用 PowerShell（`powershell.exe -NoProfile -NonInteractive -Command`），
//! 若找不到 powershell.exe 则回退到 `cmd.exe /C`；类 Unix 系统使用 `sh -c`。
//! 该工具不是操作系统级沙箱，因此默认需要用户确认（或 `--yolo` 显式放行）。

use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;

use super::{optional_u64, required_str, Tool, ToolContext, ToolError, ToolOutput};
use crate::context::SpillWriter;
use crate::sandbox::ProcessGuard;
use crate::util::truncate_chars;

/// 默认命令超时（秒）
const DEFAULT_TIMEOUT_SECS: u64 = 30;
/// 允许的最大超时（秒）
const MAX_TIMEOUT_SECS: u64 = 300;
/// 每个输出流（stdout / stderr）最多保留的字节数
const MAX_CAPTURE_BYTES: usize = 16_000;

/// 执行 Shell 命令
pub struct RunShellTool;

#[async_trait]
impl Tool for RunShellTool {
    fn name(&self) -> &'static str {
        "run_shell"
    }

    fn description(&self) -> &'static str {
        "在当前工作目录执行一条 Shell 命令并返回退出码、stdout 与 stderr。\
Windows 使用 PowerShell（找不到时回退 cmd），类 Unix 使用 sh。\
支持 timeout_secs（默认 30，最大 300），输出超过上限会被截断。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "要执行的命令文本"},
                "timeout_secs": {"type": "integer", "description": "超时秒数（1-300），默认 30"}
            },
            "required": ["command"],
            "additionalProperties": false
        })
    }

    fn approval_summary(&self, args: &Value) -> String {
        let command = args.get("command").and_then(Value::as_str).unwrap_or("?");
        let timeout = args
            .get("timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_TIMEOUT_SECS);
        format!(
            "执行命令（超时 {timeout} 秒）：{}",
            truncate_chars(command, 300)
        )
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        let started = Instant::now();
        let command = args
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let result = run_shell_impl(args, ctx).await;
        if let Some(audit) = &ctx.audit {
            let (allowed, exit_code, reason) = match &result {
                Ok(output) => (
                    true,
                    parse_shell_exit_code(&output.content),
                    output.is_error.then(|| "命令执行失败".to_string()),
                ),
                Err(err) => (false, None, Some(err.to_string())),
            };
            let _ = audit.record_shell(
                None,
                None,
                &command,
                allowed,
                reason.as_deref(),
                exit_code,
                Some(started.elapsed().as_millis() as u64),
            );
        }
        match result {
            Ok(output) => output,
            Err(err) => err.into_output(),
        }
    }
}

fn parse_shell_exit_code(content: &str) -> Option<i32> {
    let first_line = content.lines().next()?;
    let value = first_line.strip_prefix("退出码:")?.trim();
    value.parse::<i32>().ok()
}

#[derive(Debug, Default)]
struct Captured {
    text: String,
    truncated: bool,
}

/// 子进程结束方式
enum WaitOutcome {
    Exited(std::io::Result<ExitStatus>),
    TimedOut,
    Cancelled,
}

async fn run_shell_impl(args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
    if ctx.cancel.is_cancelled() {
        return Err(ToolError::Cancelled("操作已取消".to_string()));
    }
    let command_text = required_str(args, "command")?;
    if command_text.trim().is_empty() {
        return Err(ToolError::InvalidArgs("`command` 不能为空".to_string()));
    }
    let timeout_secs = optional_u64(args, "timeout_secs")?.unwrap_or(DEFAULT_TIMEOUT_SECS);
    if timeout_secs == 0 || timeout_secs > MAX_TIMEOUT_SECS {
        return Err(ToolError::InvalidArgs(format!(
            "`timeout_secs` 必须在 1～{MAX_TIMEOUT_SECS} 之间"
        )));
    }
    let mut child = spawn_shell(&ctx.root, command_text)
        .map_err(|err| ToolError::Io(format!("启动 Shell 失败：{err}")))?;
    let guard = ProcessGuard::attach(&child);
    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| ToolError::Io("无法捕获子进程 stdout".to_string()))?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| ToolError::Io("无法捕获子进程 stderr".to_string()))?;
    let stdout_spill = ctx.spill.as_ref().map(|store| store.start_writer("stdout"));
    let stderr_spill = ctx.spill.as_ref().map(|store| store.start_writer("stderr"));
    let stdout_task = tokio::spawn(read_limited(stdout_pipe, MAX_CAPTURE_BYTES, stdout_spill));
    let stderr_task = tokio::spawn(read_limited(stderr_pipe, MAX_CAPTURE_BYTES, stderr_spill));

    let outcome = wait_with_limits(&mut child, timeout_secs, &ctx.cancel).await;
    match outcome {
        WaitOutcome::Exited(Ok(status)) => {
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(ToolOutput {
                content: format_shell_output(status.code(), &stdout, &stderr),
                is_error: !status.success(),
            })
        }
        WaitOutcome::Exited(Err(err)) => {
            guard
                .terminate(&mut child, Duration::from_millis(500))
                .await;
            Err(ToolError::Io(format!("等待 Shell 进程失败：{err}")))
        }
        WaitOutcome::TimedOut => {
            guard
                .terminate(&mut child, Duration::from_millis(2000))
                .await;
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(timeout_output(
                &format!("命令执行超时（{timeout_secs} 秒），已终止进程"),
                &stdout,
                &stderr,
            ))
        }
        WaitOutcome::Cancelled => {
            guard
                .terminate(&mut child, Duration::from_millis(2000))
                .await;
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(timeout_output("命令已取消，已终止进程", &stdout, &stderr))
        }
    }
}

async fn wait_with_limits(
    child: &mut Child,
    timeout_secs: u64,
    cancel: &tokio_util::sync::CancellationToken,
) -> WaitOutcome {
    let deadline = tokio::time::sleep(Duration::from_secs(timeout_secs));
    tokio::pin!(deadline);
    tokio::select! {
        status = child.wait() => WaitOutcome::Exited(status),
        _ = &mut deadline => WaitOutcome::TimedOut,
        _ = cancel.cancelled() => WaitOutcome::Cancelled,
    }
}

/// 持续读取管道，只保留前 `limit` 字节，其余继续读走以避免子进程阻塞；
/// 若提供落盘写入器，则把完整输出流式写入落盘文件（M2.0 基础）。
async fn read_limited<R: AsyncRead + Unpin>(
    mut reader: R,
    limit: usize,
    mut spill: Option<SpillWriter>,
) -> Captured {
    let mut buffer = [0u8; 4096];
    let mut kept: Vec<u8> = Vec::new();
    let mut truncated = false;
    loop {
        match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(count) => {
                if let Some(writer) = &mut spill {
                    let _ = writer.write(&buffer[..count]);
                }
                if kept.len() < limit {
                    let take = (limit - kept.len()).min(count);
                    kept.extend_from_slice(&buffer[..take]);
                    if take < count {
                        truncated = true;
                    }
                } else {
                    truncated = true;
                }
            }
        }
    }
    if let Some(writer) = spill {
        let _ = writer.finish();
    }
    Captured {
        text: String::from_utf8_lossy(&kept).into_owned(),
        truncated,
    }
}

/// 等待读取任务结束；若后台子进程占用管道导致迟迟不结束，则超时后放弃
async fn collect_reader(mut handle: JoinHandle<Captured>) -> Captured {
    match tokio::time::timeout(Duration::from_millis(500), &mut handle).await {
        Ok(Ok(captured)) => captured,
        _ => {
            handle.abort();
            Captured::default()
        }
    }
}

fn format_shell_output(exit_code: Option<i32>, stdout: &Captured, stderr: &Captured) -> String {
    let code_text = exit_code
        .map(|code| code.to_string())
        .unwrap_or_else(|| "未知（进程可能被信号终止）".to_string());
    format!(
        "退出码: {code_text}\nstdout:\n{}\nstderr:\n{}",
        format_stream(stdout),
        format_stream(stderr)
    )
}

fn format_stream(captured: &Captured) -> String {
    let mut text = if captured.text.is_empty() {
        "(空)".to_string()
    } else {
        captured.text.trim_end().to_string()
    };
    if captured.truncated {
        text.push_str(&format!(
            "\n...[输出已截断，仅保留前 {MAX_CAPTURE_BYTES} 字节]"
        ));
    }
    text
}

fn timeout_output(message: &str, stdout: &Captured, stderr: &Captured) -> ToolOutput {
    let code = if message.contains("取消") {
        "cancelled"
    } else {
        "timeout"
    };
    ToolOutput::error_with_details(
        code,
        message,
        json!({
            "stdout": stdout.text,
            "stderr": stderr.text,
            "stdout_truncated": stdout.truncated,
            "stderr_truncated": stderr.truncated
        }),
    )
}

fn spawn_shell(root: &Path, command_text: &str) -> std::io::Result<Child> {
    #[cfg(windows)]
    {
        // Windows PowerShell 5.1 重定向到管道时默认使用系统代码页（中文环境为 GBK），
        // 这里强制控制台输出编码为 UTF-8，避免中文输出在工具结果中变成乱码。
        let wrapped = format!(
            "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false); $OutputEncoding = [Console]::OutputEncoding; {command_text}"
        );
        let mut powershell = Command::new("powershell.exe");
        powershell.args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            &wrapped,
        ]);
        configure_command(&mut powershell, root);
        match powershell.spawn() {
            Ok(child) => Ok(child),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let mut cmd = Command::new("cmd.exe");
                cmd.args(["/D", "/S", "/C", command_text]);
                configure_command(&mut cmd, root);
                cmd.spawn()
            }
            Err(err) => Err(err),
        }
    }
    #[cfg(not(windows))]
    {
        let mut shell = Command::new("sh");
        shell.args(["-c", command_text]);
        shell.process_group(0);
        configure_command(&mut shell, root);
        shell.spawn()
    }
}

/// 非交互命令执行结果（供 Verifier / 集群内部命令复用同一套进程捕获与清洗逻辑）
#[derive(Debug, Clone, Default)]
pub struct ShellCommandResult {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub timed_out: bool,
    pub cancelled: bool,
    pub duration_ms: u64,
}

/// 在指定工作目录执行一条命令并返回结构化结果（不经过 `run_shell` 工具与交互确认）。
///
/// - 复用与 `run_shell` 相同的 Shell 选择、敏感环境变量清洗、UTF-8 输出处理与超时/取消逻辑；
/// - 启动 Shell 失败时返回 `Err(中文原因)`，由调用方归类为校验基础设施错误；
/// - 超时/取消返回 `Ok`，通过 `timed_out`/`cancelled` 字段区分。
pub async fn run_command_capture(
    root: &Path,
    command_text: &str,
    timeout_secs: u64,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<ShellCommandResult, String> {
    let started = Instant::now();
    if cancel.is_cancelled() {
        return Ok(ShellCommandResult {
            cancelled: true,
            duration_ms: 0,
            ..ShellCommandResult::default()
        });
    }
    let mut child = spawn_shell(root, command_text)
        .map_err(|err| format!("启动 Shell 失败（{}）：{err}", root.display()))?;
    let guard = ProcessGuard::attach(&child);
    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| "无法捕获子进程 stdout".to_string())?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| "无法捕获子进程 stderr".to_string())?;
    let stdout_task = tokio::spawn(read_limited(stdout_pipe, MAX_CAPTURE_BYTES, None));
    let stderr_task = tokio::spawn(read_limited(stderr_pipe, MAX_CAPTURE_BYTES, None));

    let outcome = wait_with_limits(&mut child, timeout_secs.max(1), cancel).await;
    match outcome {
        WaitOutcome::Exited(Ok(status)) => {
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(ShellCommandResult {
                exit_code: status.code(),
                stdout: stdout.text,
                stderr: stderr.text,
                stdout_truncated: stdout.truncated,
                stderr_truncated: stderr.truncated,
                timed_out: false,
                cancelled: false,
                duration_ms: started.elapsed().as_millis() as u64,
            })
        }
        WaitOutcome::Exited(Err(err)) => {
            guard
                .terminate(&mut child, Duration::from_millis(500))
                .await;
            Err(format!("等待 Shell 进程失败：{err}"))
        }
        WaitOutcome::TimedOut => {
            guard
                .terminate(&mut child, Duration::from_millis(2000))
                .await;
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(ShellCommandResult {
                exit_code: None,
                stdout: stdout.text,
                stderr: stderr.text,
                stdout_truncated: stdout.truncated,
                stderr_truncated: stderr.truncated,
                timed_out: true,
                cancelled: false,
                duration_ms: started.elapsed().as_millis() as u64,
            })
        }
        WaitOutcome::Cancelled => {
            guard
                .terminate(&mut child, Duration::from_millis(2000))
                .await;
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(ShellCommandResult {
                exit_code: None,
                stdout: stdout.text,
                stderr: stderr.text,
                stdout_truncated: stdout.truncated,
                stderr_truncated: stderr.truncated,
                timed_out: false,
                cancelled: true,
                duration_ms: started.elapsed().as_millis() as u64,
            })
        }
    }
}

fn configure_command(command: &mut Command, root: &Path) {
    command
        .current_dir(root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // 清洗敏感环境变量，避免 Worker/模型诱导的命令读取 API Key 或 Git 凭据
    for name in SENSITIVE_ENV_VARS {
        command.env_remove(name);
    }
    #[cfg(windows)]
    {
        // CREATE_NO_WINDOW：避免在 TUI 中执行命令时弹出控制台窗口
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    #[cfg(not(windows))]
    {
        let _ = root;
    }
}

/// 子进程环境中必须剔除的敏感变量
pub const SENSITIVE_ENV_VARS: &[&str] = &[
    "QIHIVE_API_KEY",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GITHUB_TOKEN",
    "GH_TOKEN",
];
