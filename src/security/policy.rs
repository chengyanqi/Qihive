//! 权限分级基础类型（M2.0 先定义枚举，规则引擎与审批流在 M2.4 实现）。

use serde::{Deserialize, Serialize};

/// 工具权限分级
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionTier {
    /// 只读工具
    ReadOnly,
    /// 工作区写入
    WorkspaceWrite,
    /// 进程执行
    ProcessExec,
    /// 外部能力（MCP 等）
    External,
    /// 破坏性操作
    Destructive,
}

impl PermissionTier {
    /// 配置/审计中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::WorkspaceWrite => "workspace_write",
            Self::ProcessExec => "process_exec",
            Self::External => "external",
            Self::Destructive => "destructive",
        }
    }
}

/// 权限决策类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionDecisionKind {
    Allow,
    Ask,
    Deny,
}

impl PermissionDecisionKind {
    /// 配置/审计中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Ask => "ask",
            Self::Deny => "deny",
        }
    }
}
