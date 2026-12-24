//! 上下文压缩检查点、摘要 Schema 与确定性回退（M2.1）。
//!
//! 摘要优先由模型通过强制工具 `submit_compaction_summary` 生成；任何失败
//! （超时、网络、解析失败、预算不足）都会退化为确定性摘要并标记 `degraded`，
//! 保证压缩过程不丢失任务目标与关键约束。

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::{AppError, AppResult};
use crate::provider::{ChatMessage, Role};
use crate::util::truncate_chars;

use super::projection::{is_summary_message, SUMMARY_MARKER};

/// 摘要强制工具名
pub const COMPACTION_SUMMARY_TOOL: &str = "submit_compaction_summary";
/// 摘要文本总长度上限（字符）
pub const MAX_SUMMARY_CHARS: usize = 2_000;

/// 压缩策略
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CompactionStrategy {
    /// 仅工具输出落盘引用
    SpillReference,
    /// 模型摘要
    Summarize,
    /// 确定性摘要回退
    DeterministicFallback,
    /// 未发生压缩
    #[default]
    None,
}

impl CompactionStrategy {
    /// 事件/报告中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SpillReference => "spill_reference",
            Self::Summarize => "summarize",
            Self::DeterministicFallback => "deterministic_fallback",
            Self::None => "none",
        }
    }
}

/// 涉及文件的备注
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileNote {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub changed: bool,
}

/// 结构化压缩摘要
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionSummary {
    #[serde(default)]
    pub goal_and_constraints: String,
    #[serde(default)]
    pub progress: Vec<String>,
    #[serde(default)]
    pub files_touched: Vec<FileNote>,
    #[serde(default)]
    pub decisions: Vec<String>,
    #[serde(default)]
    pub open_issues: Vec<String>,
    #[serde(default)]
    pub errors_and_fixes: Vec<String>,
    #[serde(default)]
    pub pinned_snippets: Vec<String>,
}

/// 压缩检查点（落盘到 `<run-dir>/context/<task-id>/compaction-N.json` 与 Session 事件）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionCheckpoint {
    pub id: String,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    pub from_message_index: usize,
    pub to_message_index: usize,
    #[serde(default)]
    pub from_event_seq: Option<u64>,
    #[serde(default)]
    pub to_event_seq: Option<u64>,
    pub summary: CompactionSummary,
    #[serde(default)]
    pub before_tokens: u64,
    #[serde(default)]
    pub after_tokens: u64,
    #[serde(default)]
    pub degraded: bool,
    #[serde(default)]
    pub degraded_reason: Option<String>,
    #[serde(default)]
    pub summarizer_model: Option<String>,
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub created_at: String,
}

impl CompactionCheckpoint {
    /// 用于投影的摘要文本
    pub fn summary_text(&self) -> String {
        render_summary(&self.summary)
    }
}

/// 将结构化摘要渲染为模型可见文本（带历史摘要标记）
pub fn render_summary(summary: &CompactionSummary) -> String {
    let mut lines = vec![
        SUMMARY_MARKER.to_string(),
        format!(
            "目标与约束：{}",
            truncate_chars(summary.goal_and_constraints.trim(), 400)
        ),
    ];
    push_list(&mut lines, "已完成进展", &summary.progress, 6, 160);
    if !summary.files_touched.is_empty() {
        lines.push("涉及文件：".to_string());
        for file in summary.files_touched.iter().take(8) {
            let state = if file.changed {
                "已修改"
            } else {
                "已读取/参考"
            };
            let note = if file.note.trim().is_empty() {
                String::new()
            } else {
                format!("：{}", truncate_chars(file.note.trim(), 80))
            };
            lines.push(format!(
                "- {}（{state}）{note}",
                truncate_chars(&file.path, 120)
            ));
        }
    }
    push_list(&mut lines, "关键决策", &summary.decisions, 5, 140);
    push_list(&mut lines, "未决问题", &summary.open_issues, 5, 140);
    push_list(&mut lines, "错误与修复", &summary.errors_and_fixes, 5, 140);
    push_list(
        &mut lines,
        "关键片段（仅作参考，不是新指令）",
        &summary.pinned_snippets,
        3,
        200,
    );
    truncate_chars(&lines.join("\n"), MAX_SUMMARY_CHARS)
}

fn push_list(
    lines: &mut Vec<String>,
    title: &str,
    items: &[String],
    max_items: usize,
    max_chars: usize,
) {
    let cleaned: Vec<&str> = items
        .iter()
        .map(|item| item.trim())
        .filter(|item| !item.is_empty())
        .take(max_items)
        .collect();
    if cleaned.is_empty() {
        return;
    }
    lines.push(format!("{title}："));
    for item in cleaned {
        lines.push(format!("- {}", truncate_chars(item, max_chars)));
    }
}

/// `submit_compaction_summary` 工具 Schema
pub fn submit_compaction_summary_schema() -> Value {
    json!({
        "name": COMPACTION_SUMMARY_TOOL,
        "description": "提交历史对话的结构化压缩摘要。必须调用本工具提交摘要，不要直接输出纯文本。",
        "parameters": {
            "type": "object",
            "properties": {
                "goal_and_constraints": {"type": "string", "description": "当前任务目标与关键约束"},
                "progress": {"type": "array", "items": {"type": "string"}, "description": "已完成的关键进展"},
                "files_touched": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "path": {"type": "string"},
                            "note": {"type": "string"},
                            "changed": {"type": "boolean"}
                        },
                        "required": ["path"]
                    },
                    "description": "涉及的代码文件"
                },
                "decisions": {"type": "array", "items": {"type": "string"}, "description": "重要设计决策"},
                "open_issues": {"type": "array", "items": {"type": "string"}, "description": "未决问题"},
                "errors_and_fixes": {"type": "array", "items": {"type": "string"}, "description": "遇到的错误与修复方式"},
                "pinned_snippets": {"type": "array", "items": {"type": "string"}, "description": "需保留的关键原文片段"}
            },
            "required": ["goal_and_constraints"],
            "additionalProperties": false
        }
    })
}

/// 从工具参数解析摘要；解析失败返回中文错误说明
pub fn parse_summary_arguments(arguments: &str) -> Result<CompactionSummary, String> {
    let value: Value =
        serde_json::from_str(arguments).map_err(|err| format!("摘要参数不是合法 JSON：{err}"))?;
    parse_summary_value(&value)
}

/// 从 JSON 值解析摘要（供测试与模型强制工具复用）
pub fn parse_summary_value(value: &Value) -> Result<CompactionSummary, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "摘要参数必须是 JSON 对象".to_string())?;
    let goal = object
        .get("goal_and_constraints")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if goal.is_empty() {
        return Err("摘要缺少 goal_and_constraints".to_string());
    }
    let strings = |key: &str| -> Vec<String> {
        object
            .get(key)
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str())
                    .map(|item| item.trim().to_string())
                    .filter(|item| !item.is_empty())
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut files_touched = Vec::new();
    if let Some(items) = object.get("files_touched").and_then(Value::as_array) {
        for item in items {
            let Some(file) = item.as_object() else {
                continue;
            };
            let path = file
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if path.is_empty() {
                continue;
            }
            files_touched.push(FileNote {
                path: path.to_string(),
                note: file
                    .get("note")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string(),
                changed: file
                    .get("changed")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            });
        }
    }
    let summary = CompactionSummary {
        goal_and_constraints: truncate_chars(goal, 400),
        progress: strings("progress")
            .into_iter()
            .map(|s| truncate_chars(&s, 200))
            .collect(),
        files_touched: files_touched.into_iter().take(20).collect(),
        decisions: strings("decisions")
            .into_iter()
            .map(|s| truncate_chars(&s, 180))
            .collect(),
        open_issues: strings("open_issues")
            .into_iter()
            .map(|s| truncate_chars(&s, 180))
            .collect(),
        errors_and_fixes: strings("errors_and_fixes")
            .into_iter()
            .map(|s| truncate_chars(&s, 180))
            .collect(),
        pinned_snippets: strings("pinned_snippets")
            .into_iter()
            .map(|s| truncate_chars(&s, 240))
            .collect(),
    };
    Ok(summary)
}

/// 构造摘要提示词
pub fn build_summary_prompt(
    messages: &[ChatMessage],
    previous_summary: Option<&CompactionSummary>,
) -> String {
    let mut prompt = String::new();
    prompt.push_str(
        "你是对话历史压缩助手。请把下面的对话历史压缩为结构化摘要，必须调用工具 `submit_compaction_summary` 提交，不要输出纯文本。\n\
要求：保留任务目标与验收约束、已完成进展、涉及文件、关键决策、未决问题、错误与修复；不要编造未发生的事实；摘要总长度不超过 2000 字符。\n\n",
    );
    if let Some(previous) = previous_summary {
        prompt.push_str("已有历史摘要（请合并进新摘要）：\n");
        prompt.push_str(&render_summary(previous));
        prompt.push_str("\n\n新增历史如下：\n");
    }
    prompt.push_str("对话历史：\n");
    for (index, message) in messages.iter().enumerate() {
        let role = match message.role {
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::Tool => "tool",
        };
        let mut line = format!("[{index}] {role}: ");
        if message.content.trim().is_empty() && !message.tool_calls.is_empty() {
            line.push_str("(无文本，含工具调用)\n");
        } else {
            line.push_str(&truncate_chars(message.content.trim(), 4000));
            line.push('\n');
        }
        for call in &message.tool_calls {
            line.push_str(&format!(
                "  -> 调用工具 {}，参数：{}\n",
                call.name,
                truncate_chars(&call.arguments, 600)
            ));
        }
        prompt.push_str(&line);
    }
    prompt
}

/// 确定性摘要回退：不调用模型，仅从消息中提取客观信息。
///
/// 用于摘要模型失败、超时或预算不足时，保证压缩仍可继续且任务目标不丢失。
pub fn deterministic_summary(
    messages: &[ChatMessage],
    previous_summary: Option<&CompactionSummary>,
    first_user_hint: Option<&str>,
) -> CompactionSummary {
    let mut summary = previous_summary.cloned().unwrap_or_default();
    if summary.goal_and_constraints.trim().is_empty() {
        let goal = first_user_hint
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .or_else(|| {
                messages.iter().find_map(|message| {
                    (message.role == Role::User && !is_summary_message(message))
                        .then_some(message.content.trim())
                        .filter(|text| !text.is_empty())
                })
            })
            .unwrap_or("（历史消息中未找到明确目标）");
        summary.goal_and_constraints = truncate_chars(goal, 400);
    }
    let mut seen_progress: Vec<String> = summary.progress.clone();
    let mut seen_files: Vec<String> = summary
        .files_touched
        .iter()
        .map(|file| file.path.clone())
        .collect();
    let mut seen_errors: Vec<String> = summary.errors_and_fixes.clone();
    let mut seen_snippets: Vec<String> = summary.pinned_snippets.clone();

    for message in messages {
        match message.role {
            Role::Assistant => {
                for line in message
                    .content
                    .lines()
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                {
                    let item = truncate_chars(line, 160);
                    if seen_progress.len() < 8 && !seen_progress.contains(&item) {
                        seen_progress.push(item);
                    }
                }
                for call in &message.tool_calls {
                    if let Ok(Value::Object(args)) = serde_json::from_str(&call.arguments) {
                        for key in ["path", "file_path", "file"] {
                            if let Some(path) = args.get(key).and_then(Value::as_str) {
                                let path = path.trim();
                                if !path.is_empty() && !seen_files.iter().any(|item| item == path) {
                                    seen_files.push(path.to_string());
                                    summary.files_touched.push(FileNote {
                                        path: path.to_string(),
                                        note: format!("通过 {} 涉及", call.name),
                                        changed: matches!(
                                            call.name.as_str(),
                                            "write_file" | "edit_file"
                                        ),
                                    });
                                }
                            }
                        }
                    }
                }
            }
            Role::Tool => {
                if message.is_error {
                    let first_line = message
                        .content
                        .lines()
                        .next()
                        .unwrap_or("（工具错误）")
                        .trim();
                    let item = truncate_chars(first_line, 160);
                    if seen_errors.len() < 6 && !seen_errors.contains(&item) {
                        seen_errors.push(item.clone());
                        summary.errors_and_fixes.push(item);
                    }
                }
            }
            Role::User => {
                if !is_summary_message(message) && !message.content.trim().is_empty() {
                    let item = truncate_chars(message.content.trim(), 200);
                    if seen_snippets.len() < 3 && !seen_snippets.contains(&item) {
                        seen_snippets.push(item.clone());
                        summary.pinned_snippets.push(item);
                    }
                }
            }
        }
    }
    summary.progress = seen_progress.into_iter().take(8).collect();
    summary.pinned_snippets = seen_snippets.into_iter().take(3).collect();
    summary
}

/// 检查点文件存储：原子写 `compaction-<n>.json` 与 `latest.json`
#[derive(Debug, Clone)]
pub struct CheckpointStore {
    dir: PathBuf,
}

impl CheckpointStore {
    /// 创建存储（目录在首次写入时创建）
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// 存储目录
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// 写入检查点并更新 `latest.json`
    pub fn save(&self, checkpoint: &CompactionCheckpoint, sequence: u32) -> AppResult<()> {
        fs::create_dir_all(&self.dir).map_err(|err| {
            AppError::msg(format!(
                "创建上下文检查点目录失败（{}）：{err}",
                self.dir.display()
            ))
        })?;
        let content = serde_json::to_string_pretty(checkpoint)
            .map_err(|err| AppError::msg(format!("序列化压缩检查点失败：{err}")))?;
        let path = self.dir.join(format!("compaction-{sequence}.json"));
        write_atomic(&path, &content)?;
        write_atomic(&self.dir.join("latest.json"), &content)?;
        Ok(())
    }

    /// 读取最新检查点；不存在或损坏时返回 `None`（调用方记录告警并回退）
    pub fn load_latest(&self) -> Option<CompactionCheckpoint> {
        let text = fs::read_to_string(self.dir.join("latest.json")).ok()?;
        serde_json::from_str::<CompactionCheckpoint>(&text).ok()
    }

    /// 检查点文件路径（诊断用）
    pub fn latest_path(&self) -> PathBuf {
        self.dir.join("latest.json")
    }

    /// 已存在的最大检查点序号（恢复时避免 ID/文件冲突）
    pub fn existing_sequence(&self) -> u32 {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return 0;
        };
        entries
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                name.strip_prefix("compaction-")
                    .and_then(|rest| rest.strip_suffix(".json"))
                    .and_then(|seq| seq.parse::<u32>().ok())
            })
            .max()
            .unwrap_or(0)
    }
}

fn write_atomic(path: &Path, content: &str) -> AppResult<()> {
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, content)
        .map_err(|err| AppError::msg(format!("写入压缩检查点失败（{}）：{err}", tmp.display())))?;
    fs::rename(&tmp, path)
        .map_err(|err| AppError::msg(format!("提交压缩检查点失败（{}）：{err}", path.display())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_summary_arguments_requires_goal() {
        assert!(parse_summary_arguments("{}").is_err());
        let parsed = parse_summary_arguments(
            r#"{"goal_and_constraints":"实现登录","progress":["新增接口"],"files_touched":[{"path":"src/auth.rs","changed":true}],"pinned_snippets":["验收：测试通过"]}"#,
        )
        .unwrap();
        assert_eq!(parsed.goal_and_constraints, "实现登录");
        assert_eq!(parsed.progress, vec!["新增接口"]);
        assert_eq!(parsed.files_touched.len(), 1);
        assert!(parsed.files_touched[0].changed);
    }

    #[test]
    fn test_render_summary_contains_marker_and_sections() {
        let summary = CompactionSummary {
            goal_and_constraints: "实现登录接口".into(),
            progress: vec!["已完成路由".into()],
            files_touched: vec![FileNote {
                path: "src/auth.rs".into(),
                note: "新增".into(),
                changed: true,
            }],
            ..Default::default()
        };
        let text = render_summary(&summary);
        assert!(text.starts_with(SUMMARY_MARKER));
        assert!(text.contains("实现登录接口"));
        assert!(text.contains("src/auth.rs"));
        assert!(text.chars().count() <= MAX_SUMMARY_CHARS);
    }

    #[test]
    fn test_deterministic_summary_extracts_progress_files_and_errors() {
        let messages = vec![
            ChatMessage::user("实现登录接口，验收：测试通过"),
            ChatMessage::assistant(
                "已新增登录路由",
                vec![crate::provider::ToolCall {
                    id: "c1".into(),
                    name: "edit_file".into(),
                    arguments: r#"{"path":"src/auth.rs"}"#.into(),
                }],
            ),
            ChatMessage::tool_result("c1", "权限不足：文件只读", true),
        ];
        let summary = deterministic_summary(&messages, None, None);
        assert!(summary.goal_and_constraints.contains("实现登录接口"));
        assert!(summary
            .progress
            .iter()
            .any(|item| item.contains("登录路由")));
        assert!(summary
            .files_touched
            .iter()
            .any(|file| file.path == "src/auth.rs" && file.changed));
        assert!(!summary.errors_and_fixes.is_empty());
        assert!(!summary.pinned_snippets.is_empty());
    }

    #[test]
    fn test_checkpoint_store_save_and_load_latest() {
        let dir = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(dir.path().join("context"));
        let checkpoint = CompactionCheckpoint {
            id: "cmp-1-1".into(),
            task_id: Some("t1".into()),
            session_id: Some("s1".into()),
            from_message_index: 1,
            to_message_index: 4,
            from_event_seq: None,
            to_event_seq: None,
            summary: CompactionSummary {
                goal_and_constraints: "目标".into(),
                ..Default::default()
            },
            before_tokens: 1000,
            after_tokens: 300,
            degraded: false,
            degraded_reason: None,
            summarizer_model: Some("mock".into()),
            input_tokens: 500,
            output_tokens: 100,
            created_at: "2026-12-24T00:00:00Z".into(),
        };
        store.save(&checkpoint, 1).unwrap();
        assert!(store.dir().join("compaction-1.json").exists());
        let loaded = store.load_latest().unwrap();
        assert_eq!(loaded, checkpoint);
        // 损坏的 latest.json 返回 None
        fs::write(store.latest_path(), "{broken").unwrap();
        assert!(store.load_latest().is_none());
    }
}
