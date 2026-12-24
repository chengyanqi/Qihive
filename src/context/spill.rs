//! 工具输出落盘、索引与全文检索（M2.0 基础 + M2.1 增强）。
//!
//! - 输出不超过阈值时不落盘，保持原有内联格式；
//! - 超过阈值时流式写入 `<root>/<output-id>-<stream>.txt`，写入前按行脱敏，
//!   同时保留头尾预览与 `<root>/index.jsonl` 索引；
//! - 单文件超过上限时停止写入并标记 `truncated_at_limit`；
//! - `search_output` / `read_output` / `list_outputs` 复用本模块的检索与分页读取。

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AppError, AppResult};
use crate::security::redact_text;
use crate::util::truncate_chars;

/// 默认落盘阈值（字节）
pub const DEFAULT_SPILL_THRESHOLD_BYTES: usize = 8_192;
/// 默认头尾预览字符数
pub const DEFAULT_SPILL_PREVIEW_CHARS: usize = 1_500;
/// 默认单文件上限（字节）
pub const DEFAULT_SPILL_MAX_FILE_BYTES: usize = 32 * 1024 * 1024;
/// 索引文件名
pub const INDEX_FILE_NAME: &str = "index.jsonl";

/// 落盘配置（保持 M2.0 字段以兼容既有调用与测试）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpillConfig {
    pub threshold_bytes: usize,
    pub preview_chars: usize,
    pub max_file_bytes: usize,
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self {
            threshold_bytes: DEFAULT_SPILL_THRESHOLD_BYTES,
            preview_chars: DEFAULT_SPILL_PREVIEW_CHARS,
            max_file_bytes: DEFAULT_SPILL_MAX_FILE_BYTES,
        }
    }
}

/// 单个输出流的落盘记录
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpillRecord {
    pub output_id: String,
    #[serde(default)]
    pub tool: String,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub call_id: Option<String>,
    pub stream: String,
    pub path: String,
    pub bytes: u64,
    pub lines: u64,
    pub sha256: String,
    pub truncated_at_limit: bool,
    #[serde(default)]
    pub sanitized: bool,
    #[serde(default)]
    pub spilled_at: String,
    pub preview_head: String,
    pub preview_tail: String,
}

/// 分页读取结果
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputRead {
    pub output_id: String,
    pub total_lines: usize,
    pub offset: usize,
    pub lines: Vec<String>,
    pub has_more: bool,
}

/// 单条检索命中
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchMatch {
    pub output_id: String,
    pub line_no: usize,
    pub line: String,
    pub before: Vec<String>,
    pub after: Vec<String>,
}

/// 检索结果
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchOutcome {
    pub matches: Vec<SearchMatch>,
    pub total_matches: usize,
    pub truncated: bool,
}

/// 输出落盘存储
#[derive(Debug)]
pub struct OutputSpillStore {
    root: PathBuf,
    config: SpillConfig,
    counter: AtomicU64,
    records: Mutex<Vec<SpillRecord>>,
    max_files: AtomicU64,
}

impl OutputSpillStore {
    /// 创建落盘存储并加载已有索引（M0/M1 恢复时保持可见）
    pub fn new(root: impl Into<PathBuf>, config: SpillConfig) -> Self {
        let root = root.into();
        let records = load_index(&root).unwrap_or_default();
        let max_seq = records
            .iter()
            .filter_map(|record| record.output_id.strip_prefix("out-"))
            .filter_map(|suffix| suffix.parse::<u64>().ok())
            .max()
            .unwrap_or(0);
        Self {
            root,
            config,
            counter: AtomicU64::new(max_seq),
            records: Mutex::new(records),
            max_files: AtomicU64::new(200),
        }
    }

    /// 设置单任务保留的落盘文件上限（0 表示不清理）
    pub fn with_max_files(self, max_files: usize) -> Self {
        self.max_files.store(max_files as u64, Ordering::Relaxed);
        self
    }

    /// 落盘根目录
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// 落盘配置
    pub fn config(&self) -> SpillConfig {
        self.config
    }

    /// 已落盘的记录快照
    pub fn records(&self) -> Vec<SpillRecord> {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 按 output_id 查找记录
    pub fn get_record(&self, output_id: &str) -> Option<SpillRecord> {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .find(|record| record.output_id == output_id)
            .cloned()
    }

    /// 列出记录（按 task_id 过滤，最新在前）
    pub fn list_records(&self, task_id: Option<&str>, limit: usize) -> Vec<SpillRecord> {
        let records = self
            .records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        records
            .iter()
            .rev()
            .filter(|record| task_id.is_none_or(|id| record.task_id.as_deref() == Some(id)))
            .take(limit)
            .cloned()
            .collect()
    }

    fn next_output_id(&self) -> String {
        let seq = self.counter.fetch_add(1, Ordering::Relaxed) + 1;
        format!("out-{seq:06}")
    }

    /// 将完整文本落盘（不超过阈值返回 None；超过阈值返回落盘记录）
    pub fn spill_text(
        self: &Arc<Self>,
        stream: &str,
        text: &str,
    ) -> AppResult<Option<SpillRecord>> {
        self.spill_text_with_meta(stream, text, "unknown", None, None)
    }

    /// 带工具/任务元数据地落盘完整文本
    pub fn spill_text_with_meta(
        self: &Arc<Self>,
        stream: &str,
        text: &str,
        tool: &str,
        task_id: Option<&str>,
        call_id: Option<&str>,
    ) -> AppResult<Option<SpillRecord>> {
        let mut writer = self.start_writer_with_meta(stream, tool, task_id, call_id);
        writer
            .write(text.as_bytes())
            .map_err(|err| AppError::msg(format!("写入输出落盘文件失败：{err}")))?;
        writer
            .finish()
            .map_err(|err| AppError::msg(format!("完成输出落盘失败：{err}")))
    }

    /// 创建流式写入器（供 Shell 等边读边写）
    pub fn start_writer(self: &Arc<Self>, stream: impl Into<String>) -> SpillWriter {
        self.start_writer_with_meta(stream, "unknown", None, None)
    }

    /// 创建带元数据的流式写入器
    pub fn start_writer_with_meta(
        self: &Arc<Self>,
        stream: impl Into<String>,
        tool: &str,
        task_id: Option<&str>,
        call_id: Option<&str>,
    ) -> SpillWriter {
        SpillWriter::new(
            self.clone(),
            stream.into(),
            tool.to_string(),
            task_id.map(str::to_string),
            call_id.map(str::to_string),
        )
    }

    /// 回填记录的工具/任务元数据（如 Shell 流式写入时未知调用上下文）
    pub fn annotate_record(
        &self,
        output_id: &str,
        tool: &str,
        task_id: Option<&str>,
        call_id: Option<&str>,
    ) {
        let mut records = self
            .records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut changed = false;
        if let Some(record) = records
            .iter_mut()
            .find(|record| record.output_id == output_id)
        {
            if record.tool.trim().is_empty() || record.tool == "unknown" {
                record.tool = tool.to_string();
                changed = true;
            }
            if record.task_id.is_none() && task_id.is_some() {
                record.task_id = task_id.map(str::to_string);
                changed = true;
            }
            if record.call_id.is_none() && call_id.is_some() {
                record.call_id = call_id.map(str::to_string);
                changed = true;
            }
        }
        if changed {
            let snapshot = records.clone();
            drop(records);
            let _ = self.write_index(&snapshot);
        }
    }

    fn push_record(&self, record: SpillRecord) {
        let snapshot = {
            let mut records = self
                .records
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            records.push(record);
            let max_files = self.max_files.load(Ordering::Relaxed) as usize;
            if max_files > 0 && records.len() > max_files {
                while records.len() > max_files {
                    if let Some(oldest) = records.first().cloned() {
                        let _ = fs::remove_file(&oldest.path);
                    }
                    records.remove(0);
                }
            }
            records.clone()
        };
        let _ = self.write_index(&snapshot);
    }

    fn write_index(&self, records: &[SpillRecord]) -> std::io::Result<()> {
        fs::create_dir_all(&self.root)?;
        let mut content = String::new();
        for record in records {
            if let Ok(line) = serde_json::to_string(record) {
                content.push_str(&line);
                content.push('\n');
            }
        }
        let path = self.root.join(INDEX_FILE_NAME);
        let tmp = self.root.join(format!("{INDEX_FILE_NAME}.tmp"));
        fs::write(&tmp, content)?;
        fs::rename(&tmp, &path)
    }

    /// 生成模型可见的落盘信封（M2.1 使用）
    pub fn envelope(record: &SpillRecord, tool: &str) -> String {
        format!(
            "[tool_output_spilled]\noutput_id: {}\ntool: {}\nstream: {}\nbytes: {}\nlines: {}\nsha256: {}\ntruncated_at_limit: {}\npreview_head:\n{}\npreview_tail:\n{}\nhint: 完整内容已落盘，可使用 search_output/read_output/list_outputs 检索或分页读取。",
            record.output_id,
            tool,
            record.stream,
            record.bytes,
            record.lines,
            record.sha256,
            record.truncated_at_limit,
            record.preview_head,
            record.preview_tail
        )
    }

    /// 分页读取落盘文件（offset 从 1 开始）
    pub fn read_output(
        &self,
        output_id: &str,
        offset: usize,
        limit: usize,
    ) -> AppResult<OutputRead> {
        let record = self
            .get_record(output_id)
            .ok_or_else(|| AppError::msg(format!("not_found：未找到输出 {output_id}")))?;
        let text = fs::read_to_string(&record.path).map_err(|err| {
            AppError::msg(format!(
                "not_found：读取输出文件失败（{}）：{err}",
                record.path
            ))
        })?;
        let all_lines: Vec<String> = text.lines().map(str::to_string).collect();
        let total_lines = all_lines.len();
        let start = offset.max(1).saturating_sub(1);
        let lines = all_lines
            .iter()
            .skip(start)
            .take(limit)
            .cloned()
            .collect::<Vec<_>>();
        let has_more = start + lines.len() < total_lines;
        Ok(OutputRead {
            output_id: record.output_id,
            total_lines,
            offset: offset.max(1),
            lines,
            has_more,
        })
    }

    /// 在落盘文件中检索（默认字面量匹配，可选正则）
    #[allow(clippy::too_many_arguments)]
    pub fn search_output(
        &self,
        query: &str,
        output_id: Option<&str>,
        max_results: usize,
        context_lines: usize,
        use_regex: bool,
    ) -> AppResult<SearchOutcome> {
        if query.is_empty() {
            return Err(AppError::msg("invalid_args：`query` 不能为空"));
        }
        let regex = if use_regex {
            Some(
                regex::RegexBuilder::new(query)
                    .case_insensitive(true)
                    .build()
                    .map_err(|err| {
                        AppError::msg(format!("invalid_args：正则表达式不合法：{err}"))
                    })?,
            )
        } else {
            None
        };
        let needle = query.to_lowercase();
        let records: Vec<SpillRecord> = if let Some(id) = output_id {
            self.get_record(id)
                .map(|record| vec![record])
                .unwrap_or_default()
        } else {
            self.records
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        };
        if output_id.is_some() && records.is_empty() {
            return Err(AppError::msg(format!(
                "not_found：未找到输出 {}",
                output_id.unwrap_or_default()
            )));
        }
        let mut matches = Vec::new();
        let mut total_matches = 0usize;
        let mut truncated = false;
        for record in records {
            let Ok(text) = fs::read_to_string(&record.path) else {
                continue;
            };
            let lines: Vec<&str> = text.lines().collect();
            for (index, line) in lines.iter().enumerate() {
                let hit = match &regex {
                    Some(regex) => regex.is_match(line),
                    None => line.to_lowercase().contains(&needle),
                };
                if !hit {
                    continue;
                }
                total_matches += 1;
                if matches.len() >= max_results {
                    truncated = true;
                    continue;
                }
                let before_start = index.saturating_sub(context_lines);
                let after_end = (index + 1 + context_lines).min(lines.len());
                matches.push(SearchMatch {
                    output_id: record.output_id.clone(),
                    line_no: index + 1,
                    line: truncate_chars(line, 300),
                    before: lines[before_start..index]
                        .iter()
                        .map(|line| truncate_chars(line, 300))
                        .collect(),
                    after: lines[index + 1..after_end]
                        .iter()
                        .map(|line| truncate_chars(line, 300))
                        .collect(),
                });
            }
        }
        Ok(SearchOutcome {
            matches,
            total_matches,
            truncated,
        })
    }
}

fn load_index(root: &Path) -> AppResult<Vec<SpillRecord>> {
    let path = root.join(INDEX_FILE_NAME);
    let Ok(text) = fs::read_to_string(&path) else {
        return Ok(Vec::new());
    };
    let mut records = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(record) = serde_json::from_str::<SpillRecord>(line) {
            records.push(record);
        }
    }
    Ok(records)
}

/// 流式落盘写入器
#[derive(Debug)]
pub struct SpillWriter {
    store: Arc<OutputSpillStore>,
    stream: String,
    tool: String,
    task_id: Option<String>,
    call_id: Option<String>,
    output_id: String,
    path: PathBuf,
    pending: Vec<u8>,
    line_buffer: Vec<u8>,
    file: Option<File>,
    hasher: Sha256,
    bytes_written: u64,
    lines_written: u64,
    truncated_at_limit: bool,
    sanitized: bool,
    head_preview: Vec<u8>,
    tail_preview: Vec<u8>,
    preview_keep_bytes: usize,
}

impl SpillWriter {
    fn new(
        store: Arc<OutputSpillStore>,
        stream: String,
        tool: String,
        task_id: Option<String>,
        call_id: Option<String>,
    ) -> Self {
        let output_id = store.next_output_id();
        let safe_stream: String = stream
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                    ch
                } else {
                    '_'
                }
            })
            .collect();
        let path = store.root.join(format!("{output_id}-{safe_stream}.txt"));
        let preview_keep_bytes = store.config.preview_chars.saturating_mul(4).max(64);
        Self {
            store,
            stream,
            tool,
            task_id,
            call_id,
            output_id,
            path,
            pending: Vec::new(),
            line_buffer: Vec::new(),
            file: None,
            hasher: Sha256::new(),
            bytes_written: 0,
            lines_written: 0,
            truncated_at_limit: false,
            sanitized: false,
            head_preview: Vec::new(),
            tail_preview: Vec::new(),
            preview_keep_bytes,
        }
    }

    /// 当前是否已经触发落盘
    pub fn is_spilled(&self) -> bool {
        self.file.is_some()
    }

    /// 本次写入的 output_id
    pub fn output_id(&self) -> &str {
        &self.output_id
    }

    fn update_previews(&mut self, chunk: &[u8]) {
        if self.head_preview.len() < self.preview_keep_bytes {
            let take = (self.preview_keep_bytes - self.head_preview.len()).min(chunk.len());
            self.head_preview.extend_from_slice(&chunk[..take]);
        }
        self.tail_preview.extend_from_slice(chunk);
        if self.tail_preview.len() > self.preview_keep_bytes * 2 {
            let drain = self.tail_preview.len() - self.preview_keep_bytes;
            self.tail_preview.drain(..drain);
        }
    }

    fn write_to_file(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        let max = self.store.config.max_file_bytes as u64;
        let remaining = max.saturating_sub(self.bytes_written);
        let take = (chunk.len() as u64).min(remaining) as usize;
        if take < chunk.len() {
            self.truncated_at_limit = true;
        }
        if take == 0 {
            return Ok(());
        }
        if let Some(file) = &mut self.file {
            file.write_all(&chunk[..take])?;
            self.hasher.update(&chunk[..take]);
            self.bytes_written += take as u64;
            self.lines_written +=
                chunk[..take].iter().filter(|byte| **byte == b'\n').count() as u64;
            self.update_previews(&chunk[..take]);
        }
        Ok(())
    }

    fn ensure_file(&mut self) -> std::io::Result<()> {
        if self.file.is_some() {
            return Ok(());
        }
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&self.path)?;
        self.file = Some(file);
        // 先落盘跨阈值前缓存的完整行与残余行，再继续流式写入
        let pending = std::mem::take(&mut self.pending);
        self.write_sanitized_bytes(&pending)
    }

    /// 写入经过脱敏的字节（保持行边界）
    fn write_sanitized_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.line_buffer.extend_from_slice(bytes);
        let mut to_write = Vec::new();
        while let Some(pos) = self.line_buffer.iter().position(|b| *b == b'\n') {
            let mut line: Vec<u8> = self.line_buffer.drain(..=pos).collect();
            // 去掉换行符后脱敏再补回
            line.pop();
            let raw = String::from_utf8_lossy(&line);
            let redacted = redact_text(&raw);
            if redacted != raw {
                self.sanitized = true;
            }
            to_write.extend_from_slice(redacted.as_bytes());
            to_write.push(b'\n');
        }
        if !to_write.is_empty() {
            self.write_to_file(&to_write)?;
        }
        Ok(())
    }

    fn flush_line_buffer(&mut self) -> std::io::Result<()> {
        if self.line_buffer.is_empty() {
            return Ok(());
        }
        let line = std::mem::take(&mut self.line_buffer);
        let raw = String::from_utf8_lossy(&line);
        let redacted = redact_text(&raw);
        if redacted != raw {
            self.sanitized = true;
        }
        self.write_to_file(redacted.as_bytes())
    }

    /// 写入一段字节（超过阈值后自动落盘）
    pub fn write(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        if self.file.is_none() {
            self.pending.extend_from_slice(chunk);
            if self.pending.len() <= self.store.config.threshold_bytes {
                return Ok(());
            }
            self.ensure_file()?;
            return Ok(());
        }
        self.write_sanitized_bytes(chunk)
    }

    /// 结束写入：未超过阈值返回 None；否则刷盘并登记落盘记录
    pub fn finish(mut self) -> std::io::Result<Option<SpillRecord>> {
        if self.file.is_none() {
            return Ok(None);
        }
        self.flush_line_buffer()?;
        let Some(mut file) = self.file.take() else {
            return Ok(None);
        };
        file.flush()?;
        drop(file);
        let record = SpillRecord {
            output_id: self.output_id.clone(),
            tool: self.tool.clone(),
            task_id: self.task_id.clone(),
            call_id: self.call_id.clone(),
            stream: self.stream.clone(),
            path: self.path.to_string_lossy().into_owned(),
            bytes: self.bytes_written,
            lines: self.lines_written,
            sha256: finalize_hex(self.hasher),
            truncated_at_limit: self.truncated_at_limit,
            sanitized: self.sanitized,
            spilled_at: crate::util::format_utc(crate::util::now_unix()),
            preview_head: truncate_chars(
                &String::from_utf8_lossy(&self.head_preview),
                self.store.config.preview_chars,
            ),
            preview_tail: truncate_chars(
                &String::from_utf8_lossy(&self.tail_preview),
                self.store.config.preview_chars,
            ),
        };
        self.store.push_record(record.clone());
        Ok(Some(record))
    }
}

fn finalize_hex(hasher: Sha256) -> String {
    let digest = hasher.finalize();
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
    fn test_spill_below_threshold_does_not_write_file() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(OutputSpillStore::new(dir.path(), SpillConfig::default()));
        let result = store.spill_text("stdout", "hello world").unwrap();
        assert!(result.is_none());
        assert!(store.records().is_empty());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn test_spill_above_threshold_writes_full_content_and_preview() {
        let dir = tempfile::tempdir().unwrap();
        let config = SpillConfig {
            threshold_bytes: 32,
            preview_chars: 10,
            max_file_bytes: 1024,
        };
        let store = Arc::new(OutputSpillStore::new(dir.path(), config));
        let content = "行1\n行2\n".repeat(20);
        let record = store.spill_text("stdout", &content).unwrap().unwrap();
        let written = fs::read_to_string(&record.path).unwrap();
        assert_eq!(written, content);
        assert_eq!(record.bytes, content.len() as u64);
        assert_eq!(record.lines, content.matches('\n').count() as u64);
        assert!(record.preview_head.starts_with("行1"));
        assert!(record.preview_tail.contains("行2"));
        assert!(!record.preview_tail.is_empty());
        assert!(!record.truncated_at_limit);
        assert_eq!(store.records().len(), 1);
        let envelope = OutputSpillStore::envelope(&record, "run_shell");
        assert!(envelope.contains("output_id: out-000001"));
        assert!(envelope.contains("tool: run_shell"));
    }

    #[test]
    fn test_spill_writer_truncates_at_file_limit() {
        let dir = tempfile::tempdir().unwrap();
        let config = SpillConfig {
            threshold_bytes: 10,
            preview_chars: 5,
            max_file_bytes: 20,
        };
        let store = Arc::new(OutputSpillStore::new(dir.path(), config));
        let mut writer = store.start_writer("stdout");
        writer
            .write(b"0123456789abcdefghijklmnopqrstuvwxyz")
            .unwrap();
        let record = writer.finish().unwrap().unwrap();
        assert!(record.truncated_at_limit);
        assert_eq!(record.bytes, 20);
        let written = fs::read_to_string(&record.path).unwrap();
        assert_eq!(written, "0123456789abcdefghij");
    }

    #[test]
    fn test_spill_redacts_secrets_before_writing() {
        let dir = tempfile::tempdir().unwrap();
        let config = SpillConfig {
            threshold_bytes: 8,
            preview_chars: 100,
            max_file_bytes: 1024,
        };
        let store = Arc::new(OutputSpillStore::new(dir.path(), config));
        let content = format!("api_key=sk-{}\n{}", "a".repeat(40), "普通输出\n".repeat(10));
        let record = store
            .spill_text_with_meta("stdout", &content, "run_shell", Some("t1"), Some("c1"))
            .unwrap()
            .unwrap();
        let written = fs::read_to_string(&record.path).unwrap();
        assert!(record.sanitized);
        assert!(!written.contains(&"a".repeat(40)));
        assert!(written.contains("[REDACTED]") || written.contains("REDACTED"));
        assert!(written.contains("普通输出"));
        assert!(record.preview_head.contains("REDACTED"));
    }

    #[test]
    fn test_spill_search_and_read_output_across_index_reload() {
        let dir = tempfile::tempdir().unwrap();
        let config = SpillConfig {
            threshold_bytes: 8,
            preview_chars: 50,
            max_file_bytes: 1024 * 1024,
        };
        let store = Arc::new(OutputSpillStore::new(dir.path(), config));
        let mut content = String::new();
        for index in 1..=30 {
            content.push_str(&format!("第 {index} 行：普通日志 filler filler\n"));
        }
        content.push_str("关键错误：connection refused 发生在端口 5432\n");
        let record = store
            .spill_text_with_meta("stdout", &content, "run_shell", Some("t1"), Some("c9"))
            .unwrap()
            .unwrap();
        assert!(!record.tool.is_empty());
        // 模拟恢复：新 store 从 index.jsonl 加载
        let reloaded = Arc::new(OutputSpillStore::new(dir.path(), config));
        let outcome = reloaded
            .search_output("connection refused", None, 10, 1, false)
            .unwrap();
        assert_eq!(outcome.total_matches, 1);
        assert_eq!(outcome.matches[0].line_no, 31);
        assert_eq!(outcome.matches[0].before.len(), 1);
        let page = reloaded.read_output(&record.output_id, 30, 2).unwrap();
        assert_eq!(page.total_lines, 31);
        assert_eq!(page.lines.len(), 2);
        assert!(!page.has_more);
        let first_page = reloaded.read_output(&record.output_id, 30, 1).unwrap();
        assert!(first_page.has_more);
    }

    #[test]
    fn test_spill_regex_search_and_truncate_limit() {
        let dir = tempfile::tempdir().unwrap();
        let config = SpillConfig {
            threshold_bytes: 8,
            preview_chars: 50,
            max_file_bytes: 1024 * 1024,
        };
        let store = Arc::new(OutputSpillStore::new(dir.path(), config));
        let content = (1..=10)
            .map(|index| format!("error-{index} at worker-{index}\n"))
            .collect::<String>();
        store.spill_text("stdout", &content).unwrap().unwrap();
        let outcome = store.search_output(r"error-\d+", None, 3, 0, true).unwrap();
        assert_eq!(outcome.matches.len(), 3);
        assert_eq!(outcome.total_matches, 10);
        assert!(outcome.truncated);
        assert!(store.search_output("[", None, 3, 0, true).is_err());
    }
}
