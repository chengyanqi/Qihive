//! 审计日志最小结构（M2.0）：记录 Shell 执行与权限决策到 Run 级与全局按天 JSONL。
//!
//! - Run 级：`<run-dir>/audit.jsonl`
//! - 全局级：`<home>/audit/audit-YYYYMMDD.jsonl`（按保留天数清理）
//! - 可选轻量哈希链：`prev_hash` 指向同文件上一条记录的 SHA-256（默认关闭）
//! - 写入前统一脱敏；写入失败由调用方决定是否降级（不阻断任务）

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::policy::{PermissionDecisionKind, PermissionTier};
use super::redact::redact_text;
use crate::error::{AppError, AppResult};
use crate::util::{format_compact, format_utc, now_unix};

/// 审计配置
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditConfig {
    pub enabled: bool,
    pub global_retention_days: u32,
    pub hash_chain: bool,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            global_retention_days: 30,
            hash_chain: false,
        }
    }
}

/// `config.toml` 的 `[audit]` 段
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuditSection {
    pub enabled: Option<bool>,
    pub global_retention_days: Option<u32>,
    pub hash_chain: Option<bool>,
}

impl AuditSection {
    /// 解析并校验配置
    pub fn resolve(&self) -> AppResult<AuditConfig> {
        let mut config = AuditConfig::default();
        if let Some(enabled) = self.enabled {
            config.enabled = enabled;
        }
        if let Some(days) = self.global_retention_days {
            if days > 3650 {
                return Err(AppError::msg(format!(
                    "audit.global_retention_days 必须在 0～3650 之间，当前为 {days}"
                )));
            }
            config.global_retention_days = days;
        }
        if let Some(hash_chain) = self.hash_chain {
            config.hash_chain = hash_chain;
        }
        Ok(config)
    }
}

/// 单条审计记录
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub id: String,
    pub ts: String,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
    pub role: Option<String>,
    pub actor: String,
    pub tool: String,
    pub tier: PermissionTier,
    pub arguments_summary: String,
    pub arguments_sha256: String,
    pub decision: PermissionDecisionKind,
    pub reason: String,
    pub policy_source: String,
    pub sandbox_backend: Option<String>,
    pub exit_code: Option<i32>,
    pub duration_ms: Option<u64>,
    pub prev_hash: Option<String>,
}

#[derive(Debug, Default)]
struct AuditState {
    counter: u64,
    prev_hash: Option<String>,
}

/// 审计日志写入器（可跨线程共享）
#[derive(Debug)]
pub struct AuditLogger {
    run_path: Option<PathBuf>,
    global_dir: Option<PathBuf>,
    run_id: Option<String>,
    config: AuditConfig,
    state: Mutex<AuditState>,
}

impl AuditLogger {
    /// 创建审计写入器；禁用时所有写入为 no-op
    pub fn new(
        run_dir: Option<&Path>,
        home_dir: Option<&Path>,
        run_id: Option<String>,
        config: AuditConfig,
    ) -> Self {
        if !config.enabled {
            return Self {
                run_path: None,
                global_dir: None,
                run_id,
                config,
                state: Mutex::new(AuditState::default()),
            };
        }
        let run_path = run_dir.map(|dir| dir.join("audit.jsonl"));
        let global_dir = home_dir.map(|dir| dir.join("audit"));
        if let Some(dir) = &global_dir {
            let _ = fs::create_dir_all(dir);
            if config.global_retention_days > 0 {
                prune_global_audit(dir, config.global_retention_days);
            }
        }
        let mut state = AuditState::default();
        if config.hash_chain {
            if let Some(path) = &run_path {
                state.prev_hash = last_line_hash(path);
            }
        }
        Self {
            run_path,
            global_dir,
            run_id,
            config,
            state: Mutex::new(state),
        }
    }

    /// 是否启用
    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    /// Run 级审计文件路径
    pub fn run_path(&self) -> Option<&Path> {
        self.run_path.as_deref()
    }

    /// 记录一条 Shell 执行/拒绝审计
    #[allow(clippy::too_many_arguments)]
    pub fn record_shell(
        &self,
        task_id: Option<&str>,
        role: Option<&str>,
        command: &str,
        allowed: bool,
        reason: Option<&str>,
        exit_code: Option<i32>,
        duration_ms: Option<u64>,
    ) -> AppResult<()> {
        let record = AuditRecord {
            id: String::new(),
            ts: String::new(),
            run_id: self.run_id.clone(),
            task_id: task_id.map(str::to_string),
            role: role.map(str::to_string),
            actor: "model".to_string(),
            tool: "run_shell".to_string(),
            tier: PermissionTier::ProcessExec,
            arguments_summary: redact_text(command),
            arguments_sha256: sha256_hex(command.as_bytes()),
            decision: if allowed {
                PermissionDecisionKind::Allow
            } else {
                PermissionDecisionKind::Deny
            },
            reason: redact_text(reason.unwrap_or("")),
            policy_source: "shell_policy".to_string(),
            sandbox_backend: None,
            exit_code,
            duration_ms,
            prev_hash: None,
        };
        self.record(record)
    }

    /// 记录一条权限决策审计
    #[allow(clippy::too_many_arguments)]
    pub fn record_permission(
        &self,
        task_id: Option<&str>,
        tool: &str,
        tier: PermissionTier,
        summary: &str,
        decision: PermissionDecisionKind,
        reason: &str,
        policy_source: &str,
    ) -> AppResult<()> {
        let record = AuditRecord {
            id: String::new(),
            ts: String::new(),
            run_id: self.run_id.clone(),
            task_id: task_id.map(str::to_string),
            role: None,
            actor: "user".to_string(),
            tool: tool.to_string(),
            tier,
            arguments_summary: redact_text(summary),
            arguments_sha256: sha256_hex(summary.as_bytes()),
            decision,
            reason: redact_text(reason),
            policy_source: policy_source.to_string(),
            sandbox_backend: None,
            exit_code: None,
            duration_ms: None,
            prev_hash: None,
        };
        self.record(record)
    }

    /// 写入一条审计记录（补齐 id/ts/prev_hash 并同时追加 Run 级与全局文件）
    pub fn record(&self, mut record: AuditRecord) -> AppResult<()> {
        if !self.config.enabled {
            return Ok(());
        }
        let line = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.counter = state.counter.saturating_add(1);
            record.id = format!("audit-{}", state.counter);
            record.ts = format_utc(now_unix());
            if self.run_id.is_some() {
                record.run_id = record.run_id.or_else(|| self.run_id.clone());
            }
            if self.config.hash_chain {
                record.prev_hash = state.prev_hash.clone();
            }
            let line = serde_json::to_string(&record)?;
            if self.config.hash_chain {
                state.prev_hash = Some(sha256_hex(line.as_bytes()));
            }
            line
        };
        if let Some(path) = &self.run_path {
            append_line(path, &line)?;
        }
        if let Some(dir) = &self.global_dir {
            let path = dir.join(global_audit_file_name());
            append_line(&path, &line)?;
        }
        Ok(())
    }
}

fn append_line(path: &Path, line: &str) -> AppResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            AppError::msg(format!(
                "创建审计日志目录失败（{}）：{err}",
                parent.display()
            ))
        })?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| AppError::msg(format!("打开审计日志失败（{}）：{err}", path.display())))?;
    file.write_all(line.as_bytes())
        .and_then(|_| file.write_all(b"\n"))
        .and_then(|_| file.flush())
        .map_err(|err| AppError::msg(format!("写入审计日志失败（{}）：{err}", path.display())))
}

fn global_audit_file_name() -> String {
    let compact = format_compact(now_unix());
    let date = compact.split('-').next().unwrap_or("00000000");
    format!("audit-{date}.jsonl")
}

fn last_line_hash(path: &Path) -> Option<String> {
    let text = fs::read_to_string(path).ok()?;
    let line = text.lines().rev().find(|line| !line.trim().is_empty())?;
    Some(sha256_hex(line.as_bytes()))
}

fn prune_global_audit(dir: &Path, retention_days: u32) {
    let max_age = u64::from(retention_days).saturating_mul(86_400);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("jsonl") {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let modified = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs())
            .unwrap_or(now);
        if now.saturating_sub(modified) > max_age {
            let _ = fs::remove_file(path);
        }
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut output = String::with_capacity(digest.len() * 2);
    for byte in digest {
        output.push_str(&format!("{byte:02x}"));
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_audit_logger_writes_run_and_global_with_redaction() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("runs").join("run-1");
        fs::create_dir_all(&run_dir).unwrap();
        let home = dir.path().join("home");
        let logger = AuditLogger::new(
            Some(&run_dir),
            Some(&home),
            Some("run-1".into()),
            AuditConfig::default(),
        );
        assert!(logger.enabled());
        logger
            .record_shell(
                Some("t1"),
                Some("worker"),
                "echo sk-1234567890abcdef",
                true,
                None,
                Some(0),
                Some(12),
            )
            .unwrap();
        let run_text = fs::read_to_string(run_dir.join("audit.jsonl")).unwrap();
        assert!(run_text.contains("\"decision\":\"allow\""));
        assert!(!run_text.contains("sk-1234567890abcdef"));
        assert!(run_text.contains("[REDACTED]"));
        let global_dir = home.join("audit");
        let files: Vec<_> = fs::read_dir(&global_dir).unwrap().flatten().collect();
        assert_eq!(files.len(), 1);
        let global_text = fs::read_to_string(files[0].path()).unwrap();
        assert!(global_text.contains("\"run_id\":\"run-1\""));
    }

    #[test]
    fn test_audit_logger_hash_chain_and_disabled() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        fs::create_dir_all(&run_dir).unwrap();
        let config = AuditConfig {
            enabled: true,
            global_retention_days: 30,
            hash_chain: true,
        };
        let logger = AuditLogger::new(Some(&run_dir), None, Some("run-1".into()), config);
        logger
            .record_permission(
                None,
                "run_shell",
                PermissionTier::ProcessExec,
                "cargo test",
                PermissionDecisionKind::Allow,
                "",
                "default",
            )
            .unwrap();
        logger
            .record_permission(
                None,
                "run_shell",
                PermissionTier::ProcessExec,
                "rm -rf /",
                PermissionDecisionKind::Deny,
                "危险命令",
                "default",
            )
            .unwrap();
        let text = fs::read_to_string(run_dir.join("audit.jsonl")).unwrap();
        let records: Vec<AuditRecord> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), 2);
        assert!(records[0].prev_hash.is_none());
        assert!(records[1].prev_hash.is_some());
        assert_eq!(records[1].decision, PermissionDecisionKind::Deny);

        let disabled = AuditLogger::new(
            Some(&run_dir),
            None,
            None,
            AuditConfig {
                enabled: false,
                ..AuditConfig::default()
            },
        );
        assert!(!disabled.enabled());
        disabled
            .record_shell(None, None, "echo hi", true, None, None, None)
            .unwrap();
    }

    #[test]
    fn test_audit_section_resolve_validation() {
        let section = AuditSection {
            enabled: Some(false),
            global_retention_days: Some(7),
            hash_chain: Some(true),
        };
        let config = section.resolve().unwrap();
        assert!(!config.enabled);
        assert_eq!(config.global_retention_days, 7);
        assert!(config.hash_chain);

        let bad = AuditSection {
            global_retention_days: Some(99999),
            ..AuditSection::default()
        };
        assert!(bad.resolve().is_err());
    }
}
