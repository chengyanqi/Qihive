//! 安全基础模块：脱敏、审计日志与权限分级基础类型（M2.0 底座；权限规则引擎在 M2.4 完善）。

pub mod audit;
pub mod policy;
pub mod redact;

pub use audit::{AuditConfig, AuditLogger, AuditRecord, AuditSection};
pub use policy::{PermissionDecisionKind, PermissionTier};
pub use redact::{redact_text, Redactor};
