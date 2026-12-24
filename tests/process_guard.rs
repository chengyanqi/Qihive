//! M2.0 进程树清理集成测试：超时/取消时终止 Shell 及其派生的孙进程。

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use qihive::tools::shell::run_command_capture;
use tokio_util::sync::CancellationToken;

async fn wait_for_file(path: &Path, timeout: Duration) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < timeout {
        if path.exists()
            && fs::read_to_string(path)
                .map(|s| !s.trim().is_empty())
                .unwrap_or(false)
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[cfg(windows)]
fn prepare_spawn_script(dir: &Path, pid_file: &Path) -> (String, String) {
    let script_path = dir.join("spawn_grandchild.ps1");
    let pid_path = pid_file.to_string_lossy().replace('\\', "/");
    let script = format!(
        "$child = Start-Process -FilePath \"powershell.exe\" -ArgumentList @(\"-NoProfile\",\"-Command\",\"Start-Sleep -Seconds 30\") -PassThru -WindowStyle Hidden\nSet-Content -Path '{pid_path}' -Value $child.Id\nStart-Sleep -Seconds 30\n"
    );
    fs::write(&script_path, script).unwrap();
    let script_for_cmd = script_path.to_string_lossy().replace('\\', "/");
    (format!("& '{script_for_cmd}'"), pid_path)
}

#[cfg(windows)]
fn read_pid(pid_file: &Path) -> Option<u32> {
    fs::read_to_string(pid_file).ok()?.trim().parse().ok()
}

#[cfg(windows)]
fn pid_alive(pid: u32) -> bool {
    let output = std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output();
    match output {
        Ok(output) => {
            let text = String::from_utf8_lossy(&output.stdout);
            text.contains(&pid.to_string())
        }
        Err(_) => false,
    }
}

#[cfg(unix)]
fn prepare_spawn_script(_dir: &Path, pid_file: &Path) -> (String, String) {
    let pid_path = pid_file.to_string_lossy().replace('\'', "'\\''");
    (
        format!("sleep 30 & echo $! > '{pid_path}'; wait"),
        pid_file.to_string_lossy().into_owned(),
    )
}

#[cfg(unix)]
fn read_pid(pid_file: &Path) -> Option<u32> {
    fs::read_to_string(pid_file).ok()?.trim().parse().ok()
}

#[cfg(unix)]
fn pid_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return false;
        };
        // 状态字段位于最后一个 ')' 之后，Z 表示僵尸进程（已退出）
        if let Some(rest) = stat.rsplit_once(')') {
            let state = rest.1.trim_start().chars().next().unwrap_or('?');
            return state != 'Z';
        }
        return false;
    }
    #[cfg(not(target_os = "linux"))]
    {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
}

fn wait_pid_dead(pid: u32, timeout: Duration) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < timeout {
        if !pid_alive(pid) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    !pid_alive(pid)
}

#[tokio::test]
async fn test_process_guard_kills_grandchild_on_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let pid_file: PathBuf = dir.path().join("grandchild.pid");
    let (command, _) = prepare_spawn_script(dir.path(), &pid_file);
    let result = run_command_capture(dir.path(), &command, 2, &CancellationToken::new())
        .await
        .expect("命令应能启动");
    assert!(result.timed_out, "应在超时后返回 timed_out");
    assert!(
        wait_for_file(&pid_file, Duration::from_secs(3)).await,
        "应记录孙进程 PID"
    );
    let pid = read_pid(&pid_file).expect("PID 应为数字");
    assert!(
        wait_pid_dead(pid, Duration::from_secs(3)),
        "超时后孙进程 {pid} 应被终止"
    );
}

#[tokio::test]
async fn test_process_guard_kills_grandchild_on_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let pid_file: PathBuf = dir.path().join("grandchild_cancel.pid");
    let (command, _) = prepare_spawn_script(dir.path(), &pid_file);
    let cancel = CancellationToken::new();
    let cancel_for_task = cancel.clone();
    let root = dir.path().to_path_buf();
    let task =
        tokio::spawn(
            async move { run_command_capture(&root, &command, 30, &cancel_for_task).await },
        );
    assert!(
        wait_for_file(&pid_file, Duration::from_secs(5)).await,
        "应记录孙进程 PID"
    );
    let pid = read_pid(&pid_file).expect("PID 应为数字");
    assert!(pid_alive(pid), "取消前孙进程应存活");
    cancel.cancel();
    let result = task.await.unwrap().expect("命令应能启动");
    assert!(result.cancelled, "取消后应返回 cancelled");
    assert!(
        wait_pid_dead(pid, Duration::from_secs(3)),
        "取消后孙进程 {pid} 应被终止"
    );
}
