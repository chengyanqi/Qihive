//! 会话持久化：事件以 JSONL 追加写入 `~/.qihive/sessions/<id>/events.jsonl`。
//!
//! 记录会话元信息（首行）、对话消息、累计 token 用量与上下文压缩检查点（v2）。
//! JSONL 追加写入天然支持崩溃恢复：恢复时若最后一行是不完整 JSON 会被忽略。

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::error::{AppError, AppResult};
use crate::provider::{ChatMessage, ProviderKind};
use crate::util::{
    format_utc, make_session_id, now_unix, single_line_preview, validate_session_id,
};

/// 会话文件格式版本
pub const SESSION_FORMAT_VERSION: u32 = 2;

/// JSONL 中的单条事件
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum SessionEvent {
    /// 会话元信息，始终为第一行
    SessionMeta {
        version: u32,
        id: String,
        created_at: String,
        provider: String,
        model: String,
        cwd: String,
    },
    /// 一条对话消息（用户 / 助手 / 工具结果）
    Message { message: ChatMessage },
    /// 当前会话累计 token 用量快照
    Usage {
        input_tokens: u64,
        output_tokens: u64,
    },
    /// 上下文压缩检查点（v2，M2.1）
    ContextCompaction {
        checkpoint: crate::context::CompactionCheckpoint,
    },
    /// 未知事件类型（向前兼容：忽略而不导致会话损坏）
    #[serde(other)]
    Unknown,
}

/// 会话元信息
#[derive(Debug, Clone)]
pub struct SessionMeta {
    pub version: u32,
    pub id: String,
    pub created_at: String,
    pub provider: ProviderKind,
    pub model: String,
    pub cwd: String,
}

/// 一个已打开、可追加写入的会话
pub struct Session {
    pub meta: SessionMeta,
    pub messages: Vec<ChatMessage>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// 历史压缩检查点（按写入顺序）
    pub checkpoints: Vec<crate::context::CompactionCheckpoint>,
    path: PathBuf,
    file: File,
}

impl Session {
    /// 新建会话并写入元信息行
    pub fn create(
        home_dir: &Path,
        provider: ProviderKind,
        model: &str,
        cwd: &Path,
    ) -> AppResult<Self> {
        let root = sessions_dir(home_dir);
        fs::create_dir_all(&root).map_err(|err| {
            AppError::msg(format!("创建会话目录失败（{}）：{err}", root.display()))
        })?;
        let (id, dir) = allocate_session_dir(&root)?;
        let path = dir.join("events.jsonl");
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(&path)
            .map_err(|err| {
                AppError::msg(format!("创建会话文件失败（{}）：{err}", path.display()))
            })?;
        let meta = SessionMeta {
            version: SESSION_FORMAT_VERSION,
            id,
            created_at: format_utc(now_unix()),
            provider,
            model: model.to_string(),
            cwd: cwd.to_string_lossy().to_string(),
        };
        let mut session = Self {
            meta,
            messages: Vec::new(),
            input_tokens: 0,
            output_tokens: 0,
            checkpoints: Vec::new(),
            path,
            file,
        };
        let meta_line = json!({
            "type": "session_meta",
            "version": session.meta.version,
            "id": session.meta.id,
            "created_at": session.meta.created_at,
            "provider": session.meta.provider.label(),
            "model": session.meta.model,
            "cwd": session.meta.cwd,
        });
        session.write_line(&meta_line.to_string())?;
        Ok(session)
    }

    /// 打开已有会话并恢复消息与累计用量
    pub fn open(home_dir: &Path, id: &str) -> AppResult<Self> {
        validate_session_id(id)?;
        let path = sessions_dir(home_dir).join(id).join("events.jsonl");
        if !path.exists() {
            return Err(AppError::msg(format!(
                "会话不存在：{id}（查找路径：{}）",
                path.display()
            )));
        }
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取会话文件失败（{}）：{err}", path.display()))
        })?;
        let (loaded, repair) = parse_events(&text, &path)?;
        apply_tail_repair(&path, repair)?;
        let file = OpenOptions::new().append(true).open(&path).map_err(|err| {
            AppError::msg(format!("打开会话文件失败（{}）：{err}", path.display()))
        })?;
        Ok(Self {
            meta: loaded.meta,
            messages: loaded.messages,
            input_tokens: loaded.input_tokens,
            output_tokens: loaded.output_tokens,
            checkpoints: loaded.checkpoints,
            path,
            file,
        })
    }

    /// 会话 ID
    pub fn id(&self) -> &str {
        &self.meta.id
    }

    /// 会话事件文件路径
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 追加一条消息并刷新到磁盘
    pub fn append_message(&mut self, message: &ChatMessage) -> AppResult<()> {
        let line = json!({"type": "message", "message": message}).to_string();
        self.write_line(&line)?;
        self.messages.push(message.clone());
        Ok(())
    }

    /// 追加历史压缩检查点事件并刷新到磁盘
    pub fn append_compaction(
        &mut self,
        checkpoint: &crate::context::CompactionCheckpoint,
    ) -> AppResult<()> {
        let event = SessionEvent::ContextCompaction {
            checkpoint: checkpoint.clone(),
        };
        let line = serde_json::to_string(&event)
            .map_err(|err| AppError::msg(format!("序列化压缩检查点失败：{err}")))?;
        self.write_line(&line)?;
        self.checkpoints.push(checkpoint.clone());
        Ok(())
    }

    /// 最近一次压缩检查点
    pub fn latest_checkpoint(&self) -> Option<&crate::context::CompactionCheckpoint> {
        self.checkpoints.last()
    }

    /// 追加累计用量快照并刷新到磁盘
    pub fn append_usage(&mut self, input_tokens: u64, output_tokens: u64) -> AppResult<()> {
        let line = json!({
            "type": "usage",
            "input_tokens": input_tokens,
            "output_tokens": output_tokens
        })
        .to_string();
        self.write_line(&line)?;
        self.input_tokens = input_tokens;
        self.output_tokens = output_tokens;
        Ok(())
    }

    fn write_line(&mut self, line: &str) -> AppResult<()> {
        let result = self
            .file
            .write_all(line.as_bytes())
            .and_then(|_| self.file.write_all(b"\n"))
            .and_then(|_| self.file.flush());
        result.map_err(|err| {
            AppError::msg(format!(
                "写入会话文件失败（{}）：{err}",
                self.path.display()
            ))
        })
    }
}

fn allocate_session_dir(root: &Path) -> AppResult<(String, PathBuf)> {
    for _ in 0..8 {
        let id = make_session_id();
        let dir = root.join(&id);
        match fs::create_dir(&dir) {
            Ok(()) => return Ok((id, dir)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(AppError::msg(format!(
                    "创建会话目录失败（{}）：{err}",
                    dir.display()
                )));
            }
        }
    }
    Err(AppError::msg("无法生成唯一的会话 ID，请稍后重试"))
}

struct LoadedEvents {
    meta: SessionMeta,
    messages: Vec<ChatMessage>,
    input_tokens: u64,
    output_tokens: u64,
    checkpoints: Vec<crate::context::CompactionCheckpoint>,
}

/// 打开会话时对文件尾部的修复动作：保证后续追加不会产生损坏的中间行
enum TailRepair {
    None,
    /// 截断到最后一行残缺 JSON 之前
    Truncate(usize),
    /// 文件末尾缺少换行符时先补一个换行
    AppendNewline,
}

fn apply_tail_repair(path: &Path, repair: TailRepair) -> AppResult<()> {
    let map_err = |err: std::io::Error| {
        AppError::msg(format!("修复会话文件失败（{}）：{err}", path.display()))
    };
    match repair {
        TailRepair::None => Ok(()),
        TailRepair::Truncate(offset) => {
            let file = OpenOptions::new().write(true).open(path).map_err(map_err)?;
            file.set_len(offset as u64).map_err(map_err)?;
            let _ = file.sync_all();
            Ok(())
        }
        TailRepair::AppendNewline => {
            let mut file = OpenOptions::new()
                .append(true)
                .open(path)
                .map_err(map_err)?;
            file.write_all(b"\n").map_err(map_err)?;
            file.flush().map_err(map_err)?;
            Ok(())
        }
    }
}

fn parse_events(text: &str, path: &Path) -> AppResult<(LoadedEvents, TailRepair)> {
    let lines: Vec<&str> = text.lines().collect();
    let last_line = lines.iter().rposition(|line| !line.trim().is_empty());
    let mut meta: Option<SessionMeta> = None;
    let mut messages = Vec::new();
    let mut input_tokens = 0;
    let mut output_tokens = 0;
    let mut checkpoints = Vec::new();
    let mut repair = TailRepair::None;

    for (index, raw_line) in lines.iter().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let event = match serde_json::from_str::<SessionEvent>(line) {
            Ok(event) => event,
            Err(_) if Some(index) == last_line => {
                // 容忍崩溃导致的最后一行残缺；记录截断位置，避免后续追加把坏行夹在中间
                let offset: usize = text.split_inclusive('\n').take(index).map(str::len).sum();
                repair = TailRepair::Truncate(offset);
                break;
            }
            Err(err) => {
                return Err(AppError::msg(format!(
                    "会话文件损坏（{} 第 {} 行）：{err}",
                    path.display(),
                    index + 1
                )));
            }
        };
        match event {
            SessionEvent::SessionMeta {
                version,
                id,
                created_at,
                provider,
                model,
                cwd,
            } => {
                let provider = ProviderKind::parse(&provider).ok_or_else(|| {
                    AppError::msg(format!("会话文件中的 provider 不合法：{provider}"))
                })?;
                meta = Some(SessionMeta {
                    version,
                    id,
                    created_at,
                    provider,
                    model,
                    cwd,
                });
            }
            SessionEvent::Message { message } => messages.push(message),
            SessionEvent::Usage {
                input_tokens: input,
                output_tokens: output,
            } => {
                input_tokens = input;
                output_tokens = output;
            }
            SessionEvent::ContextCompaction { checkpoint } => checkpoints.push(checkpoint),
            SessionEvent::Unknown => {}
        }
    }
    let meta = meta.ok_or_else(|| {
        AppError::msg(format!(
            "会话文件缺少元信息（{}），无法恢复",
            path.display()
        ))
    })?;
    if matches!(repair, TailRepair::None) && !text.is_empty() && !text.ends_with('\n') {
        repair = TailRepair::AppendNewline;
    }
    // 校验检查点：摘要完整且范围不越界，否则丢弃（损坏检查点不阻断会话恢复）
    let message_count = messages.len();
    checkpoints.retain(|checkpoint| {
        checkpoint.to_message_index <= message_count
            && checkpoint.from_message_index <= checkpoint.to_message_index
            && !checkpoint.summary.goal_and_constraints.trim().is_empty()
    });
    Ok((
        LoadedEvents {
            meta,
            messages,
            input_tokens,
            output_tokens,
            checkpoints,
        },
        repair,
    ))
}

/// 会话列表中的摘要信息
#[derive(Debug, Clone)]
pub struct SessionSummary {
    pub id: String,
    pub model: String,
    pub provider: String,
    pub created_at: String,
    pub updated_at: String,
    pub cwd: String,
    pub message_count: usize,
    pub preview: String,
}

/// 扫描会话目录，按更新时间倒序返回摘要列表
pub fn list_sessions(home_dir: &Path) -> AppResult<Vec<SessionSummary>> {
    let root = sessions_dir(home_dir);
    if !root.exists() {
        return Ok(Vec::new());
    }
    let read_dir = fs::read_dir(&root)
        .map_err(|err| AppError::msg(format!("读取会话目录失败（{}）：{err}", root.display())))?;
    let mut summaries = Vec::new();
    for entry in read_dir.flatten() {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let id = entry.file_name().to_string_lossy().into_owned();
        if validate_session_id(&id).is_err() {
            continue;
        }
        let path = dir.join("events.jsonl");
        if let Some(summary) = summarize_session(&id, &path) {
            summaries.push(summary);
        }
    }
    summaries.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| right.id.cmp(&left.id))
    });
    Ok(summaries)
}

fn summarize_session(id: &str, path: &Path) -> Option<SessionSummary> {
    let text = fs::read_to_string(path).ok()?;
    let (loaded, _) = parse_events(&text, path).ok()?;
    let updated_secs = fs::metadata(path)
        .ok()
        .and_then(|meta| meta.modified().ok())
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    let preview = loaded
        .messages
        .iter()
        .find(|message| message.role == crate::provider::Role::User)
        .map(|message| single_line_preview(&message.content, 50))
        .unwrap_or_else(|| "（暂无用户消息）".to_string());
    Some(SessionSummary {
        id: id.to_string(),
        model: loaded.meta.model,
        provider: loaded.meta.provider.label().to_string(),
        created_at: loaded.meta.created_at,
        updated_at: format_utc(updated_secs),
        cwd: loaded.meta.cwd,
        message_count: loaded.messages.len(),
        preview,
    })
}

/// 会话根目录：`<home>/sessions`
pub fn sessions_dir(home_dir: &Path) -> PathBuf {
    home_dir.join("sessions")
}

/// 把会话列表格式化为终端表格文本
pub fn format_session_list(summaries: &[SessionSummary]) -> String {
    if summaries.is_empty() {
        return "暂无会话记录。".to_string();
    }
    let mut lines = vec![format!(
        "{:<24} {:<18} {:<10} {:<10} 摘要",
        "会话 ID", "更新时间(UTC)", "消息数", "模型"
    )];
    for item in summaries {
        lines.push(format!(
            "{:<24} {:<18} {:<10} {:<10} {}",
            item.id,
            item.updated_at,
            item.message_count,
            crate::util::truncate_chars(&item.model, 10),
            item.preview
        ));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{Role, ToolCall};

    #[test]
    fn test_session_create_append_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().join("work");
        fs::create_dir_all(&cwd).unwrap();
        let (id, path) = {
            let mut session =
                Session::create(dir.path(), ProviderKind::OpenAi, "test-model", &cwd).unwrap();
            session.append_message(&ChatMessage::user("你好")).unwrap();
            session
                .append_message(&ChatMessage::assistant(
                    "我来看看",
                    vec![ToolCall {
                        id: "call_1".into(),
                        name: "read_file".into(),
                        arguments: r#"{"path":"a.txt"}"#.into(),
                    }],
                ))
                .unwrap();
            session
                .append_message(&ChatMessage::tool_result("call_1", "文件内容", false))
                .unwrap();
            session.append_usage(10, 20).unwrap();
            (session.id().to_string(), session.path().to_path_buf())
        };
        let reopened = Session::open(dir.path(), &id).unwrap();
        assert_eq!(reopened.meta.id, id);
        assert_eq!(reopened.meta.model, "test-model");
        assert_eq!(reopened.meta.provider, ProviderKind::OpenAi);
        assert_eq!(reopened.messages.len(), 3);
        assert_eq!(reopened.messages[0].role, Role::User);
        assert_eq!(reopened.messages[1].tool_calls[0].name, "read_file");
        assert_eq!(reopened.messages[2].tool_call_id.as_deref(), Some("call_1"));
        assert_eq!(reopened.input_tokens, 10);
        assert_eq!(reopened.output_tokens, 20);
        assert!(path.ends_with("events.jsonl"));
    }

    #[test]
    fn test_session_open_tolerates_corrupted_trailing_line() {
        let dir = tempfile::tempdir().unwrap();
        let session =
            Session::create(dir.path(), ProviderKind::Anthropic, "m", dir.path()).unwrap();
        let id = session.id().to_string();
        let path = session.path().to_path_buf();
        drop(session);
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"type\":\"message\",\"message\":{\"role\":\"user\"")
            .unwrap();
        file.flush().unwrap();
        let mut reopened = Session::open(dir.path(), &id).unwrap();
        assert_eq!(reopened.messages.len(), 0);
        assert_eq!(reopened.meta.provider, ProviderKind::Anthropic);
        // 恢复后继续追加，坏行必须已被截断，不能夹在合法记录之间
        reopened
            .append_message(&ChatMessage::user("修复后继续"))
            .unwrap();
        drop(reopened);
        let again = Session::open(dir.path(), &id).unwrap();
        assert_eq!(again.messages.len(), 1);
        assert_eq!(again.messages[0].content, "修复后继续");
    }

    #[test]
    fn test_session_open_repairs_missing_trailing_newline() {
        let dir = tempfile::tempdir().unwrap();
        let mut session =
            Session::create(dir.path(), ProviderKind::OpenAi, "m", dir.path()).unwrap();
        session
            .append_message(&ChatMessage::user("第一条"))
            .unwrap();
        let id = session.id().to_string();
        let path = session.path().to_path_buf();
        drop(session);
        // 去掉文件末尾换行符，模拟合法但未以换行结尾的 JSONL
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.ends_with('\n'));
        fs::write(&path, &text[..text.len() - 1]).unwrap();
        let mut reopened = Session::open(dir.path(), &id).unwrap();
        reopened
            .append_message(&ChatMessage::user("第二条"))
            .unwrap();
        drop(reopened);
        let again = Session::open(dir.path(), &id).unwrap();
        assert_eq!(again.messages.len(), 2);
        assert_eq!(again.messages[1].content, "第二条");
    }

    #[test]
    fn test_session_list_sessions_returns_summary() {
        let dir = tempfile::tempdir().unwrap();
        let mut session =
            Session::create(dir.path(), ProviderKind::OpenAi, "m1", dir.path()).unwrap();
        session
            .append_message(&ChatMessage::user("帮我读取 README"))
            .unwrap();
        let id = session.id().to_string();
        let summaries = list_sessions(dir.path()).unwrap();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].id, id);
        assert_eq!(summaries[0].message_count, 1);
        assert!(summaries[0].preview.contains("帮我读取 README"));
        assert!(format_session_list(&summaries).contains(&id));
    }

    #[test]
    fn test_session_open_rejects_invalid_id_and_missing_session() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Session::open(dir.path(), "../evil").is_err());
        assert!(Session::open(dir.path(), "missing-id").is_err());
    }
}
