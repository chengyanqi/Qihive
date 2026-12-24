//! 内置工具系统：Tool trait、注册表、结构化输出与错误定义。

pub mod fs;
pub mod output;
pub mod path;
pub mod shell;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{json, Value};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::provider::ToolDefinition;

/// 工具执行上下文
#[derive(Debug, Clone)]
pub struct ToolContext {
    /// 已规范化的工作目录根路径
    pub root: PathBuf,
    /// 取消令牌（Ctrl+C / Esc 时触发）
    pub cancel: CancellationToken,
    /// 可选的输出落盘存储（M2.0 基础；集群/单 Agent 可按需注入）
    pub spill: Option<std::sync::Arc<crate::context::OutputSpillStore>>,
    /// 可选的审计日志写入器（M2.0 基础）
    pub audit: Option<std::sync::Arc<crate::security::AuditLogger>>,
}

impl ToolContext {
    /// 创建上下文；若根目录可规范化则自动规范化
    pub fn new(root: impl Into<PathBuf>, cancel: CancellationToken) -> Self {
        let raw = root.into();
        let root = raw.canonicalize().unwrap_or(raw);
        Self {
            root,
            cancel,
            spill: None,
            audit: None,
        }
    }

    /// 注入输出落盘存储
    pub fn with_spill(mut self, spill: std::sync::Arc<crate::context::OutputSpillStore>) -> Self {
        self.spill = Some(spill);
        self
    }

    /// 注入审计日志写入器
    pub fn with_audit(mut self, audit: std::sync::Arc<crate::security::AuditLogger>) -> Self {
        self.audit = Some(audit);
        self
    }
}

/// 工具执行结果：成功时 content 为纯文本；失败时为结构化 JSON 错误字符串。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolOutput {
    pub content: String,
    pub is_error: bool,
}

impl ToolOutput {
    /// 成功结果
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
        }
    }

    /// 失败结果（`{"ok":false,"error":{"code":"...","message":"..."}}`）
    pub fn error(code: &str, message: impl Into<String>) -> Self {
        Self::error_with_details(code, message, Value::Null)
    }

    /// 带额外诊断字段的失败结果
    pub fn error_with_details(code: &str, message: impl Into<String>, details: Value) -> Self {
        let mut error = serde_json::Map::new();
        error.insert("code".into(), json!(code));
        error.insert("message".into(), json!(message.into()));
        if let Value::Object(extra) = details {
            for (key, value) in extra {
                error.insert(key, value);
            }
        }
        Self {
            content: json!({"ok": false, "error": Value::Object(error)}).to_string(),
            is_error: true,
        }
    }
}

/// 工具层错误分类，最终会被序列化为结构化 JSON 返回给模型
#[derive(Debug, Error, Clone)]
pub enum ToolError {
    /// 参数缺失或类型错误
    #[error("{0}")]
    InvalidArgs(String),
    /// 路径越界或路径非法
    #[error("{0}")]
    PathEscape(String),
    /// 目标不存在
    #[error("{0}")]
    NotFound(String),
    /// 文件系统 IO 错误
    #[error("{0}")]
    Io(String),
    /// 通用业务失败（例如 edit_file 多处匹配）
    #[error("{0}")]
    Failed(String),
    /// 命令执行超时
    #[error("{0}")]
    Timeout(String),
    /// 操作被取消
    #[error("{0}")]
    Cancelled(String),
}

impl ToolError {
    /// 结构化错误码
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArgs(_) => "invalid_args",
            Self::PathEscape(_) => "path_escape",
            Self::NotFound(_) => "not_found",
            Self::Io(_) => "io_error",
            Self::Failed(_) => "tool_error",
            Self::Timeout(_) => "timeout",
            Self::Cancelled(_) => "cancelled",
        }
    }

    /// 转换为返回给模型的 ToolOutput
    pub fn into_output(self) -> ToolOutput {
        ToolOutput::error(self.code(), self.to_string())
    }
}

/// 工具抽象。M1 的 MCP 工具或集群专用工具可实现该 trait 后注册到 `ToolRegistry`。
#[async_trait]
pub trait Tool: Send + Sync {
    /// 工具名（暴露给模型）
    fn name(&self) -> &'static str;
    /// 工具说明
    fn description(&self) -> &'static str;
    /// JSON Schema 参数定义
    fn parameters(&self) -> Value;
    /// 是否为只读工具（只读工具无需确认）
    fn read_only(&self) -> bool {
        false
    }
    /// 需要用户确认时展示的摘要
    fn approval_summary(&self, args: &Value) -> String;
    /// 执行工具；任何失败都应通过 `ToolOutput` 返回，不应 panic
    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput;
}

/// 工具注册表
pub struct ToolRegistry {
    tools: HashMap<&'static str, Arc<dyn Tool>>,
    order: Vec<&'static str>,
}

impl ToolRegistry {
    /// 创建空注册表
    pub fn new() -> Self {
        Self {
            tools: HashMap::new(),
            order: Vec::new(),
        }
    }

    /// 注册一个工具（同名工具会被覆盖，不重复添加顺序项）
    pub fn register(&mut self, tool: Arc<dyn Tool>) {
        let name = tool.name();
        if !self.tools.contains_key(name) {
            self.order.push(name);
        }
        self.tools.insert(name, tool);
    }

    /// 创建 M0 编码场景默认工具集
    pub fn coding_default() -> Self {
        let mut registry = Self::new();
        registry.register(Arc::new(fs::ReadFileTool));
        registry.register(Arc::new(fs::WriteFileTool));
        registry.register(Arc::new(fs::EditFileTool));
        registry.register(Arc::new(fs::ListDirTool));
        registry.register(Arc::new(fs::GrepTool));
        registry.register(Arc::new(shell::RunShellTool));
        registry.register(Arc::new(output::SearchOutputTool));
        registry.register(Arc::new(output::ReadOutputTool));
        registry.register(Arc::new(output::ListOutputsTool));
        registry
    }

    /// 按注册顺序导出工具定义
    pub fn definitions(&self) -> Vec<ToolDefinition> {
        self.order
            .iter()
            .filter_map(|name| self.tools.get(name))
            .map(|tool| ToolDefinition {
                name: tool.name().to_string(),
                description: tool.description().to_string(),
                parameters: tool.parameters(),
            })
            .collect()
    }

    /// 按名称查找工具
    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }

    /// 解析 JSON 参数并执行工具，返回结构化结果
    pub async fn execute(&self, name: &str, arguments: &str, ctx: &ToolContext) -> ToolOutput {
        let Some(tool) = self.get(name) else {
            return ToolOutput::error("unknown_tool", format!("未知工具：{name}"));
        };
        let trimmed = arguments.trim();
        let args: Value = if trimmed.is_empty() {
            json!({})
        } else {
            match serde_json::from_str(trimmed) {
                Ok(value) => value,
                Err(err) => {
                    return ToolOutput::error(
                        "invalid_args",
                        format!("工具 `{name}` 的参数不是合法 JSON：{err}"),
                    );
                }
            }
        };
        if !args.is_object() {
            return ToolOutput::error(
                "invalid_args",
                format!("工具 `{name}` 的参数必须是 JSON 对象"),
            );
        }
        tool.execute(&args, ctx).await
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// 读取必填字符串参数
pub fn required_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    let value = args
        .get(key)
        .ok_or_else(|| ToolError::InvalidArgs(format!("缺少必填参数 `{key}`")))?;
    value
        .as_str()
        .ok_or_else(|| ToolError::InvalidArgs(format!("参数 `{key}` 必须是字符串")))
}

/// 读取可选字符串参数
pub fn optional_str<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.as_str())),
        Some(_) => Err(ToolError::InvalidArgs(format!("参数 `{key}` 必须是字符串"))),
    }
}

/// 读取可选无符号整数参数
pub fn optional_u64(args: &Value, key: &str) -> Result<Option<u64>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| ToolError::InvalidArgs(format!("参数 `{key}` 必须是非负整数"))),
    }
}

/// 读取可选布尔参数
pub fn optional_bool(args: &Value, key: &str) -> Result<Option<bool>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(ToolError::InvalidArgs(format!("参数 `{key}` 必须是布尔值"))),
    }
}
