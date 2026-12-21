//! 统一的应用层错误类型。
//!
//! 工具错误、Provider 流式错误会以结构化事件返回给 Agent，
//! 这里只处理启动、配置、会话持久化等应用级失败。

use thiserror::Error;

/// 应用级错误，所有面向用户的错误信息均使用中文。
#[derive(Debug, Error)]
pub enum AppError {
    /// 带上下文的通用错误信息
    #[error("{0}")]
    Message(String),

    /// 标准 IO 错误
    #[error("文件系统操作失败：{0}")]
    Io(#[from] std::io::Error),

    /// JSON 序列化/反序列化错误
    #[error("JSON 解析失败：{0}")]
    Json(#[from] serde_json::Error),

    /// 计划校验失败（CLI 通常映射为退出码 4）
    #[error("{0}")]
    PlanInvalid(String),
}

impl AppError {
    /// 构造通用错误
    pub fn msg(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

/// 应用层统一 Result
pub type AppResult<T> = Result<T, AppError>;
