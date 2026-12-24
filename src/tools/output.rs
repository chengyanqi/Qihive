//! 落盘工具输出的检索、分页读取与列举工具（M2.1）。
//!
//! 这些工具只读、无需审批，帮助 Agent 在工具输出被落盘替换为预览信封后，
//! 仍能通过全文检索和分页读取取回完整内容。

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::context::OutputSpillStore;
use crate::tools::{
    optional_bool, optional_str, optional_u64, required_str, Tool, ToolContext, ToolError,
    ToolOutput,
};

fn require_store(ctx: &ToolContext) -> Result<&std::sync::Arc<OutputSpillStore>, ToolError> {
    ctx.spill.as_ref().ok_or_else(|| {
        ToolError::Failed(
            "当前未启用工具输出落盘存储（context.mode=legacy 或 tool_output_spill_bytes=0）"
                .to_string(),
        )
    })
}

/// `search_output`：在落盘输出中做全文检索（默认字面量，可选正则）
pub struct SearchOutputTool;

#[async_trait]
impl Tool for SearchOutputTool {
    fn name(&self) -> &'static str {
        "search_output"
    }

    fn description(&self) -> &'static str {
        "在已落盘的工具完整输出中全文检索（默认忽略大小写字面量匹配，regex=true 启用正则）。返回 output_id:行号: 内容，并附带上下文行。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "检索关键字或正则表达式"},
                "output_id": {"type": "string", "description": "可选，限定某个落盘输出 ID"},
                "max_results": {"type": "integer", "minimum": 1, "maximum": 100, "description": "最多返回命中数，默认 20"},
                "context_lines": {"type": "integer", "minimum": 0, "maximum": 5, "description": "命中行前后附带上下文行数，默认 1"},
                "regex": {"type": "boolean", "description": "是否按正则检索，默认 false（字面量）"}
            },
            "required": ["query"]
        })
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, args: &Value) -> String {
        let query = args.get("query").and_then(Value::as_str).unwrap_or("");
        format!("search_output: {query}")
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match self.execute_inner(args, ctx) {
            Ok(output) => ToolOutput::ok(output),
            Err(err) => err.into_output(),
        }
    }
}

impl SearchOutputTool {
    fn execute_inner(&self, args: &Value, ctx: &ToolContext) -> Result<String, ToolError> {
        let store = require_store(ctx)?;
        let query = required_str(args, "query")?.trim();
        if query.is_empty() {
            return Err(ToolError::InvalidArgs("`query` 不能为空".to_string()));
        }
        let output_id = optional_str(args, "output_id")?;
        let max_results = optional_u64(args, "max_results")?
            .unwrap_or(20)
            .clamp(1, 100) as usize;
        let context_lines = optional_u64(args, "context_lines")?
            .unwrap_or(1)
            .clamp(0, 5) as usize;
        let use_regex = optional_bool(args, "regex")?.unwrap_or(false);
        let outcome = store
            .search_output(query, output_id, max_results, context_lines, use_regex)
            .map_err(|err| ToolError::Failed(err.to_string()))?;
        let mut lines = Vec::new();
        lines.push(format!(
            "匹配总数: {}，返回: {}，已截断: {}",
            outcome.total_matches,
            outcome.matches.len(),
            outcome.truncated
        ));
        if outcome.matches.is_empty() {
            lines.push("未找到匹配内容，可使用 list_outputs 查看可用 output_id。".to_string());
            return Ok(lines.join("\n"));
        }
        for item in outcome.matches {
            lines.push(format!(
                "{}:{}: {}",
                item.output_id, item.line_no, item.line
            ));
            for (offset, line) in item.before.iter().enumerate() {
                let line_no = item.line_no.saturating_sub(item.before.len() - offset);
                lines.push(format!("  {line_no}-: {line}"));
            }
            for (offset, line) in item.after.iter().enumerate() {
                lines.push(format!("  {}-: {line}", item.line_no + offset + 1));
            }
        }
        Ok(lines.join("\n"))
    }
}

/// `read_output`：分页读取落盘输出
pub struct ReadOutputTool;

#[async_trait]
impl Tool for ReadOutputTool {
    fn name(&self) -> &'static str {
        "read_output"
    }

    fn description(&self) -> &'static str {
        "按行分页读取已落盘的工具完整输出。offset 从 1 开始，limit 默认 100（最大 500）。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "output_id": {"type": "string", "description": "落盘输出 ID，如 out-000001"},
                "offset": {"type": "integer", "minimum": 1, "description": "起始行号（从 1 开始），默认 1"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500, "description": "读取行数，默认 100"}
            },
            "required": ["output_id"]
        })
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, args: &Value) -> String {
        let id = args.get("output_id").and_then(Value::as_str).unwrap_or("");
        format!("read_output: {id}")
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match self.execute_inner(args, ctx) {
            Ok(output) => ToolOutput::ok(output),
            Err(err) => err.into_output(),
        }
    }
}

impl ReadOutputTool {
    fn execute_inner(&self, args: &Value, ctx: &ToolContext) -> Result<String, ToolError> {
        let store = require_store(ctx)?;
        let output_id = required_str(args, "output_id")?.trim();
        if output_id.is_empty() {
            return Err(ToolError::InvalidArgs("`output_id` 不能为空".to_string()));
        }
        let offset = optional_u64(args, "offset")?.unwrap_or(1).max(1) as usize;
        let limit = optional_u64(args, "limit")?.unwrap_or(100).clamp(1, 500) as usize;
        let page = store.read_output(output_id, offset, limit).map_err(|err| {
            let text = err.to_string();
            if text.starts_with("not_found：") {
                ToolError::NotFound(text.trim_start_matches("not_found：").to_string())
            } else {
                ToolError::Io(text)
            }
        })?;
        let end = page.offset + page.lines.len().saturating_sub(1);
        let mut lines = vec![format!(
            "output_id: {}，第 {}-{} 行，共 {} 行，has_more: {}",
            page.output_id,
            page.offset,
            end.min(page.total_lines),
            page.total_lines,
            page.has_more
        )];
        for (index, line) in page.lines.iter().enumerate() {
            lines.push(format!("{}: {}", page.offset + index, line));
        }
        if page.has_more {
            lines.push(format!(
                "提示：继续读取请使用 offset={}",
                page.offset + page.lines.len()
            ));
        }
        Ok(lines.join("\n"))
    }
}

/// `list_outputs`：列出当前任务/运行中已落盘的输出
pub struct ListOutputsTool;

#[async_trait]
impl Tool for ListOutputsTool {
    fn name(&self) -> &'static str {
        "list_outputs"
    }

    fn description(&self) -> &'static str {
        "列出已落盘的工具输出（按最新优先）。可选按 task_id 过滤，limit 默认 20（最大 200）。"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "可选，按任务 ID 过滤"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 200, "description": "返回条数，默认 20"}
            }
        })
    }

    fn read_only(&self) -> bool {
        true
    }

    fn approval_summary(&self, _args: &Value) -> String {
        "list_outputs".to_string()
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        match self.execute_inner(args, ctx) {
            Ok(output) => ToolOutput::ok(output),
            Err(err) => err.into_output(),
        }
    }
}

impl ListOutputsTool {
    fn execute_inner(&self, args: &Value, ctx: &ToolContext) -> Result<String, ToolError> {
        let store = require_store(ctx)?;
        let task_id = optional_str(args, "task_id")?;
        let limit = optional_u64(args, "limit")?.unwrap_or(20).clamp(1, 200) as usize;
        let records = store.list_records(task_id, limit);
        if records.is_empty() {
            return Ok("当前没有已落盘的工具输出。".to_string());
        }
        let mut lines = vec![format!("共 {} 条落盘输出（最新优先）：", records.len())];
        for record in records {
            let preview = record
                .preview_head
                .lines()
                .next()
                .unwrap_or("")
                .chars()
                .take(80)
                .collect::<String>();
            lines.push(format!(
                "{} | tool={} | stream={} | bytes={} | lines={} | truncated={} | 预览: {}",
                record.output_id,
                if record.tool.trim().is_empty() {
                    "unknown"
                } else {
                    record.tool.as_str()
                },
                record.stream,
                record.bytes,
                record.lines,
                record.truncated_at_limit,
                preview
            ));
        }
        Ok(lines.join("\n"))
    }
}
