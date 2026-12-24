//! 工具输出落盘基础结构（M2.0 内部基础；M2.1 接入 Agent 边界信封与全文检索）。
//!
//! - 输出不超过阈值时不落盘，保持原有内联格式；
//! - 超过阈值时流式写入 `<root>/<output-id>-<stream>.txt`，同时保留头尾预览；
//! - 单文件超过上限时停止写入并标记 `truncated_at_limit`；
//! - 记录写入内存索引，供后续 M2.1 检索/信封与 M2.2 FTS 索引使用。

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AppError, AppResult};
use crate::util::truncate_chars;

/// 默认落盘阈值（字节）
pub const DEFAULT_SPILL_THRESHOLD_BYTES: usize = 8_192;
/// 默认头尾预览字符数
pub const DEFAULT_SPILL_PREVIEW_CHARS: usize = 1_500;
/// 默认单文件上限（字节）
pub const DEFAULT_SPILL_MAX_FILE_BYTES: usize = 32 * 1024 * 1024;

/// 落盘配置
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
    pub stream: String,
    pub path: String,
    pub bytes: u64,
    pub lines: u64,
    pub sha256: String,
    pub truncated_at_limit: bool,
    pub preview_head: String,
    pub preview_tail: String,
}

/// 输出落盘存储
#[derive(Debug)]
pub struct OutputSpillStore {
    root: PathBuf,
    config: SpillConfig,
    counter: AtomicU64,
    records: Mutex<Vec<SpillRecord>>,
}

impl OutputSpillStore {
    /// 创建落盘存储（根目录在首次写入时创建）
    pub fn new(root: impl Into<PathBuf>, config: SpillConfig) -> Self {
        Self {
            root: root.into(),
            config,
            counter: AtomicU64::new(0),
            records: Mutex::new(Vec::new()),
        }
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
        let mut writer = self.start_writer(stream);
        writer
            .write(text.as_bytes())
            .map_err(|err| AppError::msg(format!("写入输出落盘文件失败：{err}")))?;
        writer
            .finish()
            .map_err(|err| AppError::msg(format!("完成输出落盘失败：{err}")))
    }

    /// 创建流式写入器（供 Shell 等边读边写）
    pub fn start_writer(self: &Arc<Self>, stream: impl Into<String>) -> SpillWriter {
        SpillWriter::new(self.clone(), stream.into())
    }

    fn push_record(&self, record: SpillRecord) {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(record);
    }

    /// 生成模型可见的落盘信封（M2.1 使用；M2.0 先提供稳定格式）
    pub fn envelope(record: &SpillRecord, tool: &str) -> String {
        format!(
            "[tool_output_spilled]\noutput_id: {}\ntool: {}\nstream: {}\nbytes: {}\nlines: {}\nsha256: {}\ntruncated_at_limit: {}\npreview_head:\n{}\npreview_tail:\n{}\nhint: 完整内容已落盘，可使用检索/分页读取工具查看。",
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
}

/// 流式落盘写入器
#[derive(Debug)]
pub struct SpillWriter {
    store: Arc<OutputSpillStore>,
    stream: String,
    output_id: String,
    path: PathBuf,
    pending: Vec<u8>,
    file: Option<File>,
    hasher: Sha256,
    bytes_written: u64,
    lines_written: u64,
    truncated_at_limit: bool,
    head_preview: Vec<u8>,
    tail_preview: Vec<u8>,
    preview_keep_bytes: usize,
}

impl SpillWriter {
    fn new(store: Arc<OutputSpillStore>, stream: String) -> Self {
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
            output_id,
            path,
            pending: Vec::new(),
            file: None,
            hasher: Sha256::new(),
            bytes_written: 0,
            lines_written: 0,
            truncated_at_limit: false,
            head_preview: Vec::new(),
            tail_preview: Vec::new(),
            preview_keep_bytes,
        }
    }

    /// 当前是否已经触发落盘
    pub fn is_spilled(&self) -> bool {
        self.file.is_some()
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
        }
        Ok(())
    }

    /// 写入一段字节（超过阈值后自动落盘）
    pub fn write(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.update_previews(chunk);
        if self.file.is_none() {
            self.pending.extend_from_slice(chunk);
            if self.pending.len() <= self.store.config.threshold_bytes {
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
            let pending = std::mem::take(&mut self.pending);
            self.write_to_file(&pending)?;
            return Ok(());
        }
        self.write_to_file(chunk)
    }

    /// 结束写入：未超过阈值返回 None；否则刷盘并登记落盘记录
    pub fn finish(mut self) -> std::io::Result<Option<SpillRecord>> {
        let Some(mut file) = self.file.take() else {
            return Ok(None);
        };
        file.flush()?;
        drop(file);
        let record = SpillRecord {
            output_id: self.output_id.clone(),
            stream: self.stream.clone(),
            path: self.path.to_string_lossy().into_owned(),
            bytes: self.bytes_written,
            lines: self.lines_written,
            sha256: finalize_hex(self.hasher),
            truncated_at_limit: self.truncated_at_limit,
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
}
