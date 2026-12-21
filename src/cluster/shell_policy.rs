//! M1.2 集群 Worker 的 Shell 命令安全策略。
//!
//! - 默认（`--allow-shell` 未开启）：`run_shell` 仅允许内置安全校验命令前缀（cargo test/check/build/clippy、
//!   pytest、go test、npm test 等）、本地探测命令与计划/参数中明确允许的校验命令；
//! - `--allow-shell`：允许自定义命令，但仍禁止 shell 控制符（`; & | $ > <` 等）、高危程序与危险 git 命令；
//! - 所有放行/拒绝都通过 `ClusterEvent::ShellAudit` 写入事件流（events.jsonl）作为审计日志。
//!
//! 说明：这不是操作系统级沙箱，只提供命令级策略与审计。

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use super::event::ClusterEventBus;
use super::model::{ClusterEvent, Plan};
use super::planner::{
    validate_command_safety, validate_verify_command, PlanInput, VerifyCommandPolicy,
};
use crate::tools::shell::RunShellTool;
use crate::tools::{Tool, ToolContext, ToolOutput, ToolRegistry};

/// Worker 的 Shell 命令策略
#[derive(Debug, Clone)]
pub struct WorkerShellPolicy {
    /// 是否显式放开白名单（仍执行黑名单与控制符检查）
    pub allow_shell: bool,
    /// 白名单/探测/额外允许命令
    pub verify_policy: VerifyCommandPolicy,
}

impl WorkerShellPolicy {
    /// 创建默认严格策略
    pub fn new(verify_policy: VerifyCommandPolicy) -> Self {
        Self {
            allow_shell: false,
            verify_policy,
        }
    }

    /// 设置是否允许自定义 Shell 命令
    pub fn with_allow_shell(mut self, allow_shell: bool) -> Self {
        self.allow_shell = allow_shell;
        self
    }

    /// 校验单条命令；`Ok(())` 放行，`Err(reason)` 为中文拒绝原因
    pub fn validate(&self, command: &str) -> Result<(), String> {
        validate_command_safety(command)?;
        if self.allow_shell {
            return Ok(());
        }
        let policy = VerifyCommandPolicy {
            allow_planner_commands: false,
            ..self.verify_policy.clone()
        };
        validate_verify_command(command, &policy).map_err(|reason| {
            format!(
                "命令不在集群默认允许的校验命令白名单内（{reason}）；如需执行自定义 Shell 命令请显式添加 --allow-shell"
            )
        })
    }
}

/// 从计划与上下文构建 Worker Shell 策略：
/// 允许内置白名单 + 本地探测命令 + 计划任务声明的校验命令 + 命令行 `--verify-command` 额外命令。
pub fn build_worker_shell_policy(
    plan: &Plan,
    plan_input: &PlanInput,
    allow_shell: bool,
    cli_verify_commands: &[String],
) -> WorkerShellPolicy {
    let mut extra: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    let mut push_unique = |command: &String| {
        let normalized = command.trim();
        if !normalized.is_empty() && seen.insert(normalized.to_string()) {
            extra.push(normalized.to_string());
        }
    };
    for command in cli_verify_commands {
        push_unique(command);
    }
    for command in &plan_input.suggested_verify_commands {
        push_unique(command);
    }
    for task in &plan.tasks {
        for command in &task.verify_commands {
            push_unique(command);
        }
    }
    let verify_policy = VerifyCommandPolicy {
        allow_planner_commands: false,
        extra_allowed_commands: extra,
        detected_commands: plan_input.suggested_verify_commands.clone(),
    };
    WorkerShellPolicy {
        allow_shell,
        verify_policy,
    }
}

/// 带策略与审计的 `run_shell` 包装工具
pub struct GuardedShellTool {
    inner: RunShellTool,
    policy: WorkerShellPolicy,
    audit: Option<Arc<ClusterEventBus>>,
}

impl GuardedShellTool {
    /// 创建受控 Shell 工具
    pub fn new(policy: WorkerShellPolicy, audit: Option<Arc<ClusterEventBus>>) -> Self {
        Self {
            inner: RunShellTool,
            policy,
            audit,
        }
    }

    fn audit(&self, command: &str, result: &Result<(), String>) {
        let Some(bus) = &self.audit else {
            return;
        };
        let _ = bus.emit_best_effort(ClusterEvent::ShellAudit {
            command: command.to_string(),
            allowed: result.is_ok(),
            reason: result.as_ref().err().cloned(),
        });
    }
}

#[async_trait]
impl Tool for GuardedShellTool {
    fn name(&self) -> &'static str {
        "run_shell"
    }

    fn description(&self) -> &'static str {
        "在当前工作目录执行 Shell 命令。集群 Worker 默认仅允许白名单内的构建/测试命令；\
         --allow-shell 可放开自定义命令，但始终拒绝危险 git 命令、高危程序与 shell 控制符。"
    }

    fn parameters(&self) -> Value {
        self.inner.parameters()
    }

    fn read_only(&self) -> bool {
        false
    }

    fn approval_summary(&self, args: &Value) -> String {
        self.inner.approval_summary(args)
    }

    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput {
        let command = args.get("command").and_then(Value::as_str).unwrap_or("");
        let check = self.policy.validate(command);
        self.audit(command, &check);
        match check {
            Ok(()) => self.inner.execute(args, ctx).await,
            Err(reason) => ToolOutput::error(
                "command_denied",
                format!("命令被集群安全策略拒绝：{reason}"),
            ),
        }
    }
}

/// 构建集群 Worker 使用的工具注册表（替换默认 `run_shell` 为受控版本）
pub fn build_worker_tool_registry(
    policy: WorkerShellPolicy,
    audit: Option<Arc<ClusterEventBus>>,
) -> ToolRegistry {
    let mut registry = ToolRegistry::coding_default();
    registry.register(Arc::new(GuardedShellTool::new(policy, audit)));
    registry
}
