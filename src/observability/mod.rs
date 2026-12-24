//! 可观测性配置与指标骨架（M2.0）。
//!
//! M2.0 先提供配置解析与内存指标聚合骨架；`metrics.json` / `trace.jsonl` / 日志文件 /
//! `qihive stats` / `qihive doctor` 在 M2.5 完善。

use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};

use crate::cluster::model::ClusterEvent;
use crate::error::{AppError, AppResult};
use crate::event::AgentEvent;

/// 默认 trace 最大事件数
pub const DEFAULT_TRACE_MAX_EVENTS: u64 = 100_000;
/// 默认日志保留天数
pub const DEFAULT_LOG_RETENTION_DAYS: u32 = 14;

/// Trace 记录级别
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TraceLevel {
    Off,
    #[default]
    Summary,
    Full,
}

impl TraceLevel {
    /// 配置/报告中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Summary => "summary",
            Self::Full => "full",
        }
    }

    /// 从字符串解析
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "summary" => Some(Self::Summary),
            "full" => Some(Self::Full),
            _ => None,
        }
    }
}

/// 日志输出格式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl LogFormat {
    /// 配置/报告中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }

    /// 从字符串解析
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "text" => Some(Self::Text),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

/// 合并后的可观测性配置
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    pub trace: TraceLevel,
    pub trace_max_events: u64,
    pub log_level: String,
    pub log_format: LogFormat,
    pub log_retention_days: u32,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            trace: TraceLevel::Summary,
            trace_max_events: DEFAULT_TRACE_MAX_EVENTS,
            log_level: "warn".to_string(),
            log_format: LogFormat::Text,
            log_retention_days: DEFAULT_LOG_RETENTION_DAYS,
        }
    }
}

/// `config.toml` 的 `[observability]` 段
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObservabilitySection {
    pub trace: Option<String>,
    pub trace_max_events: Option<u64>,
    pub log_level: Option<String>,
    pub log_format: Option<String>,
    pub log_retention_days: Option<u32>,
}

impl ObservabilitySection {
    /// 解析并校验配置；环境变量 `QIHIVE_LOG` / `QIHIVE_LOG_FORMAT` 可覆盖文件值
    pub fn resolve(
        &self,
        env_log_level: Option<String>,
        env_log_format: Option<String>,
    ) -> AppResult<ObservabilityConfig> {
        let mut config = ObservabilityConfig::default();
        if let Some(raw) = &self.trace {
            config.trace = TraceLevel::parse(raw).ok_or_else(|| {
                AppError::msg(format!(
                    "observability.trace 的值不合法：{raw}（可选 off / summary / full）"
                ))
            })?;
        }
        if let Some(value) = self.trace_max_events {
            if value == 0 || value > 10_000_000 {
                return Err(AppError::msg(format!(
                    "observability.trace_max_events 必须在 1～10000000 之间，当前为 {value}"
                )));
            }
            config.trace_max_events = value;
        }
        if let Some(value) = self.log_retention_days {
            if value == 0 || value > 3650 {
                return Err(AppError::msg(format!(
                    "observability.log_retention_days 必须在 1～3650 之间，当前为 {value}"
                )));
            }
            config.log_retention_days = value;
        }
        if let Some(raw) = &self.log_format {
            config.log_format = LogFormat::parse(raw).ok_or_else(|| {
                AppError::msg(format!(
                    "observability.log_format 的值不合法：{raw}（可选 text / json）"
                ))
            })?;
        }
        if let Some(raw) = env_log_format.filter(|value| !value.trim().is_empty()) {
            config.log_format = LogFormat::parse(&raw).ok_or_else(|| {
                AppError::msg(format!(
                    "环境变量 QIHIVE_LOG_FORMAT 的值不合法：{raw}（可选 text / json）"
                ))
            })?;
        }
        if let Some(raw) = &self.log_level {
            config.log_level = validate_log_level(raw)?;
        }
        if let Some(raw) = env_log_level.filter(|value| !value.trim().is_empty()) {
            config.log_level = validate_log_level(&raw)?;
        }
        Ok(config)
    }
}

fn validate_log_level(raw: &str) -> AppResult<String> {
    let normalized = raw.trim().to_ascii_lowercase();
    if matches!(
        normalized.as_str(),
        "error" | "warn" | "info" | "debug" | "trace"
    ) {
        Ok(normalized)
    } else {
        Err(AppError::msg(format!(
            "日志级别不合法：{raw}（可选 error / warn / info / debug / trace）"
        )))
    }
}

/// Run 级基础指标骨架（M2.0 内存聚合；M2.5 扩展并持久化到 metrics.json）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMetrics {
    pub schema_version: u32,
    pub run_id: String,
    pub total_tokens: u64,
    pub total_turns: u32,
    pub model_calls: u64,
    pub tool_calls: u64,
    pub retries: u64,
    pub verifications_passed: u64,
    pub verifications_failed: u64,
    pub verifications_error: u64,
    pub shell_audits_allowed: u64,
    pub shell_audits_denied: u64,
}

impl RunMetrics {
    /// 创建空指标
    pub fn new(run_id: impl Into<String>) -> Self {
        Self {
            schema_version: 1,
            run_id: run_id.into(),
            total_tokens: 0,
            total_turns: 0,
            model_calls: 0,
            tool_calls: 0,
            retries: 0,
            verifications_passed: 0,
            verifications_failed: 0,
            verifications_error: 0,
            shell_audits_allowed: 0,
            shell_audits_denied: 0,
        }
    }

    /// 根据集群事件累计基础计数
    pub fn observe(&mut self, event: &ClusterEvent) {
        match event {
            ClusterEvent::Agent { event, .. } => match event {
                AgentEvent::Usage {
                    input_tokens,
                    output_tokens,
                    ..
                } => {
                    self.model_calls = self.model_calls.saturating_add(1);
                    self.total_tokens = self
                        .total_tokens
                        .saturating_add(*input_tokens)
                        .saturating_add(*output_tokens);
                }
                AgentEvent::ToolResult { .. } => {
                    self.tool_calls = self.tool_calls.saturating_add(1);
                }
                AgentEvent::TurnFinished(outcome) => {
                    self.total_turns = self.total_turns.saturating_add(outcome.turns);
                }
                _ => {}
            },
            ClusterEvent::BudgetUpdated {
                spent_total_tokens, ..
            } => {
                self.total_tokens = self.total_tokens.max(*spent_total_tokens);
            }
            ClusterEvent::VerificationFinished { result, .. } => match result.verdict {
                crate::cluster::Verdict::Passed => {
                    self.verifications_passed = self.verifications_passed.saturating_add(1);
                }
                crate::cluster::Verdict::Failed => {
                    self.verifications_failed = self.verifications_failed.saturating_add(1);
                }
                crate::cluster::Verdict::Error => {
                    self.verifications_error = self.verifications_error.saturating_add(1);
                }
            },
            ClusterEvent::ShellAudit { allowed, .. } => {
                if *allowed {
                    self.shell_audits_allowed = self.shell_audits_allowed.saturating_add(1);
                } else {
                    self.shell_audits_denied = self.shell_audits_denied.saturating_add(1);
                }
            }
            _ => {}
        }
    }
}

/// 线程安全的指标采集器（M2.0 骨架）
#[derive(Debug)]
pub struct MetricsCollector {
    metrics: Mutex<RunMetrics>,
}

impl MetricsCollector {
    /// 创建采集器
    pub fn new(run_id: impl Into<String>) -> Self {
        Self {
            metrics: Mutex::new(RunMetrics::new(run_id)),
        }
    }

    fn lock(&self) -> MutexGuard<'_, RunMetrics> {
        self.metrics
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// 记录一个事件
    pub fn observe(&self, event: &ClusterEvent) {
        self.lock().observe(event);
    }

    /// 获取当前指标快照
    pub fn snapshot(&self) -> RunMetrics {
        self.lock().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::model::{ClusterEvent, Verdict, VerificationResult};
    use crate::event::AgentEvent;
    use crate::provider::Usage;

    #[test]
    fn test_observability_section_resolve_defaults_and_env_override() {
        let section = ObservabilitySection::default();
        let config = section.resolve(None, None).unwrap();
        assert_eq!(config, ObservabilityConfig::default());

        let section = ObservabilitySection {
            trace: Some("full".into()),
            trace_max_events: Some(500),
            log_level: Some("info".into()),
            log_format: Some("json".into()),
            log_retention_days: Some(7),
        };
        let config = section
            .resolve(Some("debug".into()), Some("text".into()))
            .unwrap();
        assert_eq!(config.trace, TraceLevel::Full);
        assert_eq!(config.trace_max_events, 500);
        assert_eq!(config.log_level, "debug");
        assert_eq!(config.log_format, LogFormat::Text);
        assert_eq!(config.log_retention_days, 7);

        let bad = ObservabilitySection {
            trace: Some("verbose".into()),
            ..ObservabilitySection::default()
        };
        assert!(bad.resolve(None, None).is_err());
    }

    #[test]
    fn test_metrics_collector_observes_core_events() {
        let collector = MetricsCollector::new("run-1");
        collector.observe(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::Usage {
                input_tokens: 10,
                output_tokens: 5,
                cached_input_tokens: 0,
                cache_creation_input_tokens: 0,
                total_input_tokens: 10,
                total_output_tokens: 5,
            },
        });
        collector.observe(&ClusterEvent::Agent {
            task_id: "t1".into(),
            worker_id: "w1".into(),
            attempt: 1,
            event: AgentEvent::ToolResult {
                id: "call-1".into(),
                name: "read_file".into(),
                content: "ok".into(),
                is_error: false,
            },
        });
        collector.observe(&ClusterEvent::VerificationFinished {
            task_id: "t1".into(),
            attempt: 1,
            result: VerificationResult {
                task_id: "t1".into(),
                attempt: 1,
                verifier: "command".into(),
                verdict: Verdict::Passed,
                passed: true,
                score: None,
                summary: "通过".into(),
                checks: Vec::new(),
                issues: Vec::new(),
                feedback: None,
                degraded: false,
                degraded_reason: None,
                unverified: false,
                commit_sha: None,
                diff_sha256: None,
                duration_ms: 1,
            },
        });
        collector.observe(&ClusterEvent::ShellAudit {
            command: "cargo test".into(),
            allowed: true,
            reason: None,
        });
        let snapshot = collector.snapshot();
        assert_eq!(snapshot.model_calls, 1);
        assert_eq!(snapshot.total_tokens, 15);
        assert_eq!(snapshot.tool_calls, 1);
        assert_eq!(snapshot.verifications_passed, 1);
        assert_eq!(snapshot.shell_audits_allowed, 1);
        // 确保 Usage 类型字段与指标骨架保持同步
        let usage = Usage {
            input_tokens: 1,
            output_tokens: 2,
            ..Usage::default()
        };
        assert_eq!(usage.total(), 3);
    }
}
