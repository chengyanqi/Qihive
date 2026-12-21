//! 文件系统类内置工具：read_file / write_file / edit_file / list_dir / grep。

use std::fs;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use regex::{Regex, RegexBuilder};
use serde_json::{json, Value};

use super::path::{relative_display, resolve_path};
use super::{
    optional_bool, optional_str, optional_u64, required_str, Tool, ToolContext, ToolError,
    ToolOutput,
};

/// read_file 单次最多返回的字符数
const MAX_READ_CHARS: usize = 100_000;
/// 文件超过该大小直接拒绝 read_file，避免内存占用过大
const MAX_READ_BYTES: u64 = 4 * 1024 * 1024;
/// grep 默认/最大结果数
const DEFAULT_GREP_RESULTS: u64 = 100;
const MAX_GREP_RESULTS: u64 = 1000;
/// 每行匹配预览的最大字符数
const MAX_GREP_LINE_CHARS: usize = 300;
/// list_dir 最多展示的条目数
const MAX_LIST_ENTRIES: usize = 1000;
/// grep 递归时跳过的目录名
const GREP_SKIP_DIRS: &[&str] = &[".git", "target", "node_modules", ".qihive"];

fn ensure_not_cancelled(ctx: &ToolContext) -> Result<(), ToolError> {
    if ctx.cancel.is_cancelled() {
        Err(ToolError::Cancelled("操作已取消".to_string()))
    } else {
        Ok(())
    }
}

fn map_io_error(err: std::io::Error, action: &str, display: &str) -> ToolError {
    match err.kind() {
        std::io::ErrorKind::NotFound => {
            ToolError::NotFound(format!("{action}失败：{display} 不存在"))
        }
        std::io::ErrorKind::PermissionDenied => {
            ToolError::Io(format!("{action}失败：没有权限访问 {display}"))
        }
        _ => ToolError::Io(format!("{action}失败（{display}）：{err}")),
    }
}

// ---------------------------------------------------------------------------
// read_file
// ---------------------------------------------------------------------------

/// 读取文本文件，可按行号切片
pub struct ReadFileTool;

#[async_trait]
impl Tool for ReadFileTool {
    fn name(&self) -> &'static str {
        "read_file"
    }

    fn description(&self) -> &'static str {
        "读取工作目录内的文本文件。可通过 offset（从 1 开始的行号）与 limit（最多读取行数）读取片段。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对于工作目录的文件路径"},
                "offset": {"type": "integer", "description": "起始行号（从 1 开始，可选）"},
                "limit": {"type": "integer", "description": "最多读取的行数（可选）"}
            },
            "required": ["path"],
            "additionalProperties": false
        })
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, args: &Value) -> String {
        format!(
            "读取文件 {}",
            args.get("path").and_then(Value::as_str).unwrap_or("?")
        )
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match read_file_impl(args, ctx) {
            Ok(output) => output,
            Err(err) => err.into_output(),
        }
    }
}

fn read_file_impl(args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
    ensure_not_cancelled(ctx)?;
    let raw_path = required_str(args, "path")?;
    let resolved = resolve_path(&ctx.root, raw_path)?;
    let display = relative_display(&ctx.root, &resolved);
    let meta = fs::metadata(&resolved).map_err(|err| map_io_error(err, "读取文件", &display))?;
    if meta.is_dir() {
        return Err(ToolError::Failed(format!(
            "{display} 是目录，请使用 list_dir 查看目录内容"
        )));
    }
    if meta.len() > MAX_READ_BYTES {
        return Err(ToolError::Failed(format!(
            "文件过大（{} 字节，上限 {} 字节），请使用 grep 定位或 run_shell 处理",
            meta.len(),
            MAX_READ_BYTES
        )));
    }
    let bytes = fs::read(&resolved).map_err(|err| map_io_error(err, "读取文件", &display))?;
    if bytes.iter().take(8192).any(|byte| *byte == 0) {
        return Err(ToolError::Failed(format!(
            "{display} 看起来是二进制文件，无法作为文本读取"
        )));
    }
    let text = String::from_utf8_lossy(&bytes);
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return Ok(ToolOutput::ok(String::new()));
    }
    let offset = optional_u64(args, "offset")?.unwrap_or(1);
    if offset == 0 {
        return Err(ToolError::InvalidArgs("`offset` 从 1 开始".to_string()));
    }
    let start = (offset - 1) as usize;
    if start >= lines.len() {
        return Ok(ToolOutput::ok(format!(
            "（offset={offset} 超出范围，文件 {display} 共 {} 行，内容为空）",
            lines.len()
        )));
    }
    let limit = optional_u64(args, "limit")?;
    if let Some(0) = limit {
        return Err(ToolError::InvalidArgs("`limit` 必须大于 0".to_string()));
    }
    let end = match limit {
        Some(count) => start.saturating_add(count as usize).min(lines.len()),
        None => lines.len(),
    };
    let joined = lines[start..end].join("\n");
    let mut output = crate::util::truncate_chars(&joined, MAX_READ_CHARS);
    if joined.chars().count() > MAX_READ_CHARS {
        output.push_str(&format!(
            "\n...[输出已截断：仅显示前 {MAX_READ_CHARS} 个字符，文件共 {} 行]",
            lines.len()
        ));
    } else if end < lines.len() {
        output.push_str(&format!(
            "\n...[已读取第 {}-{} 行，文件共 {} 行]",
            start + 1,
            end,
            lines.len()
        ));
    }
    Ok(ToolOutput::ok(output))
}

// ---------------------------------------------------------------------------
// write_file
// ---------------------------------------------------------------------------

/// 创建或覆盖写入文件（自动创建父目录）
pub struct WriteFileTool;

#[async_trait]
impl Tool for WriteFileTool {
    fn name(&self) -> &'static str {
        "write_file"
    }

    fn description(&self) -> &'static str {
        "创建或完整覆盖写入一个文本文件，必要时自动创建父目录。修改已存在文件前建议先 read_file。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对于工作目录的文件路径"},
                "content": {"type": "string", "description": "要写入的完整文本内容"}
            },
            "required": ["path", "content"],
            "additionalProperties": false
        })
    }

    fn approval_summary(&self, args: &Value) -> String {
        let path = args.get("path").and_then(Value::as_str).unwrap_or("?");
        let chars = args
            .get("content")
            .and_then(Value::as_str)
            .map(|text| text.chars().count())
            .unwrap_or(0);
        format!("写入文件 {path}（{chars} 字符）")
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match write_file_impl(args, ctx) {
            Ok(output) => output,
            Err(err) => err.into_output(),
        }
    }
}

fn write_file_impl(args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
    ensure_not_cancelled(ctx)?;
    let raw_path = required_str(args, "path")?;
    let content = required_str(args, "content")?;
    let resolved = resolve_path(&ctx.root, raw_path)?;
    let display = relative_display(&ctx.root, &resolved);
    if resolved.is_dir() {
        return Err(ToolError::Failed(format!("{display} 是目录，无法写入")));
    }
    if let Some(parent) = resolved.parent() {
        fs::create_dir_all(parent).map_err(|err| map_io_error(err, "创建父目录", &display))?;
    }
    fs::write(&resolved, content.as_bytes())
        .map_err(|err| map_io_error(err, "写入文件", &display))?;
    let lines = content.lines().count();
    Ok(ToolOutput::ok(format!(
        "已写入 {display}（{} 字节，{lines} 行）",
        content.len()
    )))
}

// ---------------------------------------------------------------------------
// edit_file
// ---------------------------------------------------------------------------

/// 按唯一字符串替换编辑文件
pub struct EditFileTool;

#[async_trait]
impl Tool for EditFileTool {
    fn name(&self) -> &'static str {
        "edit_file"
    }

    fn description(&self) -> &'static str {
        "在文件中用 new_string 唯一替换 old_string。old_string 必须在文件中恰好出现一次，找不到或多处匹配都会报错。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对于工作目录的文件路径"},
                "old_string": {"type": "string", "description": "要被替换的原文（必须唯一匹配）"},
                "new_string": {"type": "string", "description": "替换后的新文本"}
            },
            "required": ["path", "old_string", "new_string"],
            "additionalProperties": false
        })
    }

    fn approval_summary(&self, args: &Value) -> String {
        let path = args.get("path").and_then(Value::as_str).unwrap_or("?");
        let old_len = args
            .get("old_string")
            .and_then(Value::as_str)
            .map(|text| text.chars().count())
            .unwrap_or(0);
        let new_len = args
            .get("new_string")
            .and_then(Value::as_str)
            .map(|text| text.chars().count())
            .unwrap_or(0);
        format!("编辑文件 {path}（唯一替换 {old_len} 字符 → {new_len} 字符）")
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match edit_file_impl(args, ctx) {
            Ok(output) => output,
            Err(err) => err.into_output(),
        }
    }
}

fn edit_file_impl(args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
    ensure_not_cancelled(ctx)?;
    let raw_path = required_str(args, "path")?;
    let old_string = required_str(args, "old_string")?;
    let new_string = required_str(args, "new_string")?;
    if old_string.is_empty() {
        return Err(ToolError::InvalidArgs(
            "`old_string` 不能为空字符串".to_string(),
        ));
    }
    let resolved = resolve_path(&ctx.root, raw_path)?;
    let display = relative_display(&ctx.root, &resolved);
    let content = fs::read_to_string(&resolved).map_err(|err| match err.kind() {
        std::io::ErrorKind::NotFound => ToolError::NotFound(format!("文件不存在：{display}")),
        std::io::ErrorKind::InvalidData => {
            ToolError::Io(format!("{display} 不是有效的 UTF-8 文本文件"))
        }
        _ => map_io_error(err, "读取文件", &display),
    })?;
    let updated = replace_unique(&content, old_string, new_string, &display)?;
    fs::write(&resolved, updated.as_bytes())
        .map_err(|err| map_io_error(err, "写入文件", &display))?;
    Ok(ToolOutput::ok(format!(
        "已更新 {display}：替换 1 处（{} 字符 → {} 字符）",
        old_string.chars().count(),
        new_string.chars().count()
    )))
}

/// 唯一替换核心逻辑；对 CRLF 文件自动兼容模型给出的 LF 文本。
fn replace_unique(content: &str, old: &str, new: &str, display: &str) -> Result<String, ToolError> {
    let direct_count = content.matches(old).count();
    if direct_count == 1 {
        return Ok(content.replacen(old, new, 1));
    }
    if direct_count > 1 {
        return Err(ToolError::Failed(format!(
            "edit_file 失败：在 {display} 中找到 {direct_count} 处匹配，要求唯一匹配；请提供更长的上下文"
        )));
    }
    // 兼容 Windows CRLF 文件：read_file 输出的内容按 LF 展示，模型给出的 old_string 通常也是 LF
    if content.contains("\r\n") && !old.contains('\r') {
        let normalized = content.replace("\r\n", "\n");
        let normalized_count = normalized.matches(old).count();
        if normalized_count == 1 {
            let new_normalized = new.replace("\r\n", "\n");
            let replaced = normalized.replacen(old, &new_normalized, 1);
            return Ok(replaced.replace('\n', "\r\n"));
        }
        if normalized_count > 1 {
            return Err(ToolError::Failed(format!(
                "edit_file 失败：在 {display} 中找到 {normalized_count} 处匹配，要求唯一匹配；请提供更长的上下文"
            )));
        }
    }
    Err(ToolError::NotFound(format!(
        "edit_file 失败：在 {display} 中未找到 old_string 指定的文本"
    )))
}

// ---------------------------------------------------------------------------
// list_dir
// ---------------------------------------------------------------------------

/// 列出目录内容
pub struct ListDirTool;

#[async_trait]
impl Tool for ListDirTool {
    fn name(&self) -> &'static str {
        "list_dir"
    }

    fn description(&self) -> &'static str {
        "列出工作目录内某个目录的直接子项（目录、文件及大小），默认列出工作目录根。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对于工作目录的目录路径，默认 \".\""}
            },
            "additionalProperties": false
        })
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, args: &Value) -> String {
        format!(
            "列出目录 {}",
            args.get("path").and_then(Value::as_str).unwrap_or(".")
        )
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match list_dir_impl(args, ctx) {
            Ok(output) => output,
            Err(err) => err.into_output(),
        }
    }
}

fn list_dir_impl(args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
    ensure_not_cancelled(ctx)?;
    let raw_path = optional_str(args, "path")?.unwrap_or(".");
    let resolved = resolve_path(&ctx.root, raw_path)?;
    let display = relative_display(&ctx.root, &resolved);
    let meta = fs::metadata(&resolved).map_err(|err| map_io_error(err, "列出目录", &display))?;
    if !meta.is_dir() {
        return Err(ToolError::Failed(format!("{display} 不是目录")));
    }
    let read_dir =
        fs::read_dir(&resolved).map_err(|err| map_io_error(err, "列出目录", &display))?;
    let mut entries: Vec<(bool, String, String)> = Vec::new();
    for entry in read_dir {
        ensure_not_cancelled(ctx)?;
        let entry = entry.map_err(|err| map_io_error(err, "读取目录项", &display))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let file_type = entry
            .file_type()
            .map_err(|err| map_io_error(err, "读取文件类型", &name))?;
        if file_type.is_dir() {
            entries.push((true, name.clone(), format!("[目录] {name}/")));
        } else if file_type.is_symlink() {
            entries.push((false, name.clone(), format!("[链接] {name}")));
        } else {
            let size = entry.metadata().map(|info| info.len()).unwrap_or(0);
            entries.push((false, name.clone(), format!("[文件] {name}（{size} 字节）")));
        }
    }
    entries.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
    let total = entries.len();
    if total == 0 {
        return Ok(ToolOutput::ok(format!("目录 {display} 为空")));
    }
    let mut lines: Vec<String> = entries
        .into_iter()
        .take(MAX_LIST_ENTRIES)
        .map(|(_, _, line)| line)
        .collect();
    if total > MAX_LIST_ENTRIES {
        lines.push(format!(
            "...[共 {total} 项，仅展示前 {MAX_LIST_ENTRIES} 项]"
        ));
    }
    Ok(ToolOutput::ok(format!(
        "目录 {display}（共 {total} 项）：\n{}",
        lines.join("\n")
    )))
}

// ---------------------------------------------------------------------------
// grep
// ---------------------------------------------------------------------------

/// 递归正则文本搜索
pub struct GrepTool;

#[async_trait]
impl Tool for GrepTool {
    fn name(&self) -> &'static str {
        "grep"
    }

    fn description(&self) -> &'static str {
        "递归搜索工作目录内文本文件的正则匹配行，返回“相对路径:行号: 内容”。自动跳过 .git、target、node_modules 等目录与二进制文件。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "pattern": {"type": "string", "description": "正则表达式"},
                "path": {"type": "string", "description": "搜索的文件或目录（相对工作目录），默认 \".\""},
                "ignore_case": {"type": "boolean", "description": "是否忽略大小写，默认 false"},
                "max_results": {"type": "integer", "description": "最多返回的匹配行数（1-1000），默认 100"}
            },
            "required": ["pattern"],
            "additionalProperties": false
        })
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, args: &Value) -> String {
        format!(
            "搜索文本 {}",
            args.get("pattern").and_then(Value::as_str).unwrap_or("?")
        )
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match grep_impl(args, ctx) {
            Ok(output) => output,
            Err(err) => err.into_output(),
        }
    }
}

struct GrepState<'a> {
    regex: &'a Regex,
    root: &'a Path,
    results: Vec<String>,
    max_results: usize,
    truncated: bool,
    skipped_large: usize,
}

fn grep_impl(args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
    ensure_not_cancelled(ctx)?;
    let pattern = required_str(args, "pattern")?;
    if pattern.is_empty() {
        return Err(ToolError::InvalidArgs("`pattern` 不能为空".to_string()));
    }
    let raw_path = optional_str(args, "path")?.unwrap_or(".");
    let ignore_case = optional_bool(args, "ignore_case")?.unwrap_or(false);
    let max_results = optional_u64(args, "max_results")?.unwrap_or(DEFAULT_GREP_RESULTS);
    if max_results == 0 || max_results > MAX_GREP_RESULTS {
        return Err(ToolError::InvalidArgs(format!(
            "`max_results` 必须在 1～{MAX_GREP_RESULTS} 之间"
        )));
    }
    let regex = RegexBuilder::new(pattern)
        .case_insensitive(ignore_case)
        .build()
        .map_err(|err| ToolError::InvalidArgs(format!("正则表达式不合法：{err}")))?;
    let resolved = resolve_path(&ctx.root, raw_path)?;
    let display = relative_display(&ctx.root, &resolved);
    let meta = fs::metadata(&resolved).map_err(|err| map_io_error(err, "搜索", &display))?;
    let mut state = GrepState {
        regex: &regex,
        root: &ctx.root,
        results: Vec::new(),
        max_results: max_results as usize,
        truncated: false,
        skipped_large: 0,
    };
    if meta.is_dir() {
        search_directory(&resolved, ctx, &mut state)?;
    } else {
        search_file(&resolved, ctx, &mut state)?;
    }
    if state.results.is_empty() {
        let mut message = format!("未找到匹配项（模式：{pattern}，路径：{display}）");
        if state.skipped_large > 0 {
            message.push_str(&format!(
                "；另有 {} 个大文件因超过 4MB 被跳过",
                state.skipped_large
            ));
        }
        return Ok(ToolOutput::ok(message));
    }
    let mut output = state.results.join("\n");
    if state.truncated {
        output.push_str(&format!(
            "\n...[结果已截断：已达到上限 {max_results} 条，请缩小搜索范围或提高 max_results]"
        ));
    }
    if state.skipped_large > 0 {
        output.push_str(&format!(
            "\n...[有 {} 个大于 4MB 的文件被跳过]",
            state.skipped_large
        ));
    }
    Ok(ToolOutput::ok(output))
}

fn search_directory(
    dir: &Path,
    ctx: &ToolContext,
    state: &mut GrepState<'_>,
) -> Result<(), ToolError> {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        ensure_not_cancelled(ctx)?;
        if state.truncated {
            break;
        }
        let read_dir = fs::read_dir(&current)
            .map_err(|err| map_io_error(err, "读取目录", &current.display().to_string()))?;
        let mut children: Vec<PathBuf> = Vec::new();
        for entry in read_dir {
            let entry = entry
                .map_err(|err| map_io_error(err, "读取目录项", &current.display().to_string()))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .map_err(|err| map_io_error(err, "读取文件类型", &path.display().to_string()))?;
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                let name = entry.file_name();
                let skipped = GREP_SKIP_DIRS.iter().any(|item| name == *item);
                if !skipped {
                    children.push(path);
                }
            } else if file_type.is_file() {
                children.push(path);
            }
        }
        children.sort();
        for child in children.into_iter().rev() {
            if state.truncated {
                break;
            }
            if child.is_dir() {
                stack.push(child);
            } else {
                search_file(&child, ctx, state)?;
            }
        }
    }
    Ok(())
}

fn search_file(path: &Path, ctx: &ToolContext, state: &mut GrepState<'_>) -> Result<(), ToolError> {
    if state.truncated {
        return Ok(());
    }
    ensure_not_cancelled(ctx)?;
    let meta = match fs::metadata(path) {
        Ok(meta) => meta,
        Err(_) => return Ok(()),
    };
    if meta.len() > 4 * 1024 * 1024 {
        state.skipped_large += 1;
        return Ok(());
    }
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(_) => return Ok(()),
    };
    if bytes.iter().take(8192).any(|byte| *byte == 0) {
        return Ok(());
    }
    let text = String::from_utf8_lossy(&bytes);
    let relative = relative_display(state.root, path);
    for (index, line) in text.lines().enumerate() {
        if state.regex.is_match(line) {
            let preview = crate::util::truncate_chars(line.trim_end(), MAX_GREP_LINE_CHARS);
            state
                .results
                .push(format!("{relative}:{}: {preview}", index + 1));
            if state.results.len() >= state.max_results {
                state.truncated = true;
                return Ok(());
            }
        }
    }
    Ok(())
}
