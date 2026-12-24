//! `qihive plan` 子命令：只做任务规划与计划校验，不创建 worktree、不执行 Worker。
//!
//! 对应 M1.0 里程碑；支持：
//! - LLM 规划（`submit_plan` 工具调用 + 校验修复重试 + 单任务/中止回退）；
//! - `--plan-file` 本地计划严格校验（不回退）；
//! - 人类可读摘要与 `--json` 输出。

use std::path::Path;

use crate::cli::{Cli, PlanArgs};
use crate::cluster::{
    collect_plan_input, load_and_validate_plan_file, Dag, LlmPlanner, Plan, PlanInputOptions,
    PlanValidationOptions, Planner, PlannerOptions, VerifyCommandPolicy, MAX_TASKS_LIMIT,
};
use crate::config::{
    config_file_path, load_file_config, missing_api_key_message, process_env_map, resolve_config,
    AppConfig,
};
use crate::error::{AppError, AppResult};
use crate::provider::{build_http_client, create_provider_with_options};

/// 执行 `qihive plan`，返回进程退出码（0 成功、1 由上层处理、4 计划校验失败）。
pub async fn run_plan_command(args: &PlanArgs, root: &Cli, home: &Path) -> AppResult<i32> {
    validate_plan_cli(args)?;
    let merged = merge_plan_cli(root, args);
    let current_dir = std::env::current_dir()
        .map_err(|err| AppError::msg(format!("无法获取当前工作目录：{err}")))?;
    let file_config = load_file_config(&config_file_path(home))?;
    let env_map = process_env_map();
    let env_reader = |key: &str| env_map.get(key).cloned();
    let config = resolve_config(&merged, &env_reader, &file_config, &current_dir, home)?;
    let policy = build_command_policy(args);

    let plan_result = if let Some(plan_file) = &args.plan_file {
        load_plan_file(plan_file, &current_dir, args, policy)
    } else {
        generate_plan(args, &config, policy).await
    };
    let plan = match plan_result {
        Ok(plan) => plan,
        Err(AppError::PlanInvalid(message)) => {
            eprintln!("{message}");
            return Ok(4);
        }
        Err(err) => return Err(err),
    };
    print_plan_output(&plan, args.json)?;
    Ok(0)
}

fn validate_plan_cli(args: &PlanArgs) -> AppResult<()> {
    if args.agents == 0 || args.agents > 16 {
        return Err(AppError::msg(format!(
            "--agents 必须在 1～16 之间，当前为 {}",
            args.agents
        )));
    }
    if args.max_tasks == 0 || args.max_tasks > MAX_TASKS_LIMIT {
        return Err(AppError::msg(format!(
            "--max-tasks 必须在 1～{MAX_TASKS_LIMIT} 之间，当前为 {}",
            args.max_tasks
        )));
    }
    Ok(())
}

fn merge_plan_cli(root: &Cli, args: &PlanArgs) -> Cli {
    let mut merged = root.clone();
    merged.provider = args.provider.or(root.provider);
    merged.model = args.model.clone().or_else(|| root.model.clone());
    merged.planner_model = args
        .planner_model
        .clone()
        .or_else(|| root.planner_model.clone());
    merged.base_url = args.base_url.clone().or_else(|| root.base_url.clone());
    merged.api_key = args.api_key.clone().or_else(|| root.api_key.clone());
    merged.cwd = args.cwd.clone().or_else(|| root.cwd.clone());
    merged.prompt = args.prompt.clone();
    merged.resume = None;
    merged.print = false;
    merged.list_sessions = false;
    merged.command = None;
    merged
}

fn build_command_policy(args: &PlanArgs) -> VerifyCommandPolicy {
    VerifyCommandPolicy {
        allow_planner_commands: args.allow_planner_commands,
        extra_allowed_commands: args.verify_commands.clone(),
        detected_commands: Vec::new(),
    }
}

fn load_plan_file(
    plan_file: &Path,
    current_dir: &Path,
    args: &PlanArgs,
    policy: VerifyCommandPolicy,
) -> AppResult<Plan> {
    let path = if plan_file.is_absolute() {
        plan_file.to_path_buf()
    } else {
        current_dir.join(plan_file)
    };
    let options = PlanValidationOptions::new("plan_file", args.max_tasks, policy);
    load_and_validate_plan_file(&path, &options)
}

async fn generate_plan(
    args: &PlanArgs,
    config: &AppConfig,
    policy: VerifyCommandPolicy,
) -> AppResult<Plan> {
    let goal = args.prompt.join(" ");
    let goal = goal.trim();
    if goal.is_empty() {
        return Err(AppError::msg(
            "请提供要规划的任务描述，例如：qihive plan \"实现登录功能\"",
        ));
    }
    let api_key = config
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| AppError::msg(missing_api_key_message(config.provider)))?;
    let client = build_http_client().map_err(AppError::msg)?;
    let provider = create_provider_with_options(
        client,
        config.provider,
        &config.base_url,
        &api_key,
        &config.planner_model,
        config.provider_runtime_options().with_prompt_cache(
            config
                .model_profile(&config.planner_model)
                .supports_prompt_cache,
        ),
    );
    let input_options = PlanInputOptions {
        agents: args.agents,
        max_tasks: args.max_tasks,
        max_attempts: 3,
        verify_policy: policy,
        plan_hint: args.plan_hint.clone(),
    };
    let input = collect_plan_input(&config.cwd, goal, input_options)?;
    let planner = LlmPlanner::new(
        provider,
        PlannerOptions {
            fallback: args.planner_fallback,
            ..PlannerOptions::default()
        },
    );
    planner.plan(&input).await
}

fn print_plan_output(plan: &Plan, json_output: bool) -> AppResult<()> {
    if json_output {
        let text = serde_json::to_string_pretty(plan)?;
        println!("{text}");
    } else {
        print!("{}", format_plan_human(plan));
    }
    Ok(())
}

/// 把计划格式化为面向终端的中文摘要
pub fn format_plan_human(plan: &Plan) -> String {
    let mut output = String::new();
    output.push_str(&format!(
        "规划来源：{}\n",
        planner_label(&plan.metadata.planner)
    ));
    if plan.metadata.repaired {
        output.push_str("校验状态：经过修复重试后通过\n");
    }
    if plan.metadata.degraded {
        output.push_str("提示：本次为降级回退计划，请人工确认任务范围\n");
    }
    if plan.metadata.raw_attempts > 0 {
        output.push_str(&format!("规划尝试次数：{}\n", plan.metadata.raw_attempts));
    }
    output.push_str(&format!("目标：{}\n", plan.goal));
    if !plan.notes.trim().is_empty() {
        output.push_str(&format!("备注：{}\n", plan.notes.trim()));
    }
    output.push_str(&format!("\n任务列表（共 {} 个）：\n", plan.tasks.len()));
    for task in &plan.tasks {
        output.push_str(&format_task(task));
    }
    if let Ok(dag) = Dag::from_plan(plan) {
        output.push_str("\n拓扑分层（同层任务可并行）：\n");
        for (index, layer) in dag.layers().iter().enumerate() {
            let names: Vec<String> = layer
                .iter()
                .map(|id| match plan.task(id) {
                    Some(task) => format!("{id}（{}）", task.title),
                    None => id.clone(),
                })
                .collect();
            output.push_str(&format!("  第 {} 层：{}\n", index + 1, names.join("、")));
        }
    }
    if !plan.metadata.warnings.is_empty() {
        output.push_str(&format!(
            "\n警告（共 {} 条）：\n",
            plan.metadata.warnings.len()
        ));
        for warning in &plan.metadata.warnings {
            output.push_str(&format!("  - {warning}\n"));
        }
    }
    output
}

fn planner_label(planner: &str) -> &str {
    match planner {
        "llm" => "LLM 规划",
        "plan_file" => "本地计划文件（--plan-file）",
        "fallback_single" => "单任务回退（模型规划失败后降级）",
        "" => "未知",
        other => other,
    }
}

fn format_task(task: &crate::cluster::Task) -> String {
    let mut output = String::new();
    output.push_str(&format!(
        "- {} · {} [{}，优先级 {}]\n",
        task.id,
        task.title,
        task.kind.label(),
        task.priority
    ));
    let description = task.description.replace('\n', "\n          ");
    output.push_str(&format!("    描述：{description}\n"));
    if task.depends_on.is_empty() {
        output.push_str("    依赖：无\n");
    } else {
        output.push_str(&format!("    依赖：{}\n", task.depends_on.join("、")));
    }
    if !task.write_scope.is_empty() {
        output.push_str(&format!("    写入范围：{}\n", task.write_scope.join("、")));
    }
    if !task.files_hint.is_empty() {
        output.push_str(&format!("    相关文件：{}\n", task.files_hint.join("、")));
    }
    if let Some(attempts) = task.max_attempts {
        output.push_str(&format!("    最大尝试次数：{attempts}\n"));
    }
    output.push_str("    验收标准：\n");
    for criterion in &task.acceptance_criteria {
        output.push_str(&format!("      - {criterion}\n"));
    }
    if !task.verify_commands.is_empty() {
        output.push_str(&format!(
            "    校验命令：{}\n",
            task.verify_commands.join("；")
        ));
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{Plan, PlanMetadata, Task};

    fn sample_plan() -> Plan {
        let mut first = Task::new("t1", "定义接口", "创建登录接口");
        first.acceptance_criteria = vec!["cargo check 通过".into()];
        first.write_scope = vec!["src/auth.rs".into()];
        first.verify_commands = vec!["cargo check".into()];
        let mut second = Task::new("t2", "编写测试", "覆盖登录场景");
        second.depends_on = vec!["t1".into()];
        second.acceptance_criteria = vec!["cargo test 通过".into()];
        Plan {
            goal: "实现登录".into(),
            tasks: vec![first, second],
            notes: "示例".into(),
            metadata: PlanMetadata {
                planner: "llm".into(),
                repaired: true,
                degraded: false,
                raw_attempts: 2,
                warnings: vec!["示例警告".into()],
            },
        }
    }

    #[test]
    fn test_format_plan_human_contains_tasks_layers_and_warnings() {
        let output = format_plan_human(&sample_plan());
        assert!(output.contains("规划来源：LLM 规划"));
        assert!(output.contains("经过修复重试后通过"));
        assert!(output.contains("- t1 · 定义接口"));
        assert!(output.contains("依赖：t1") || output.contains("依赖：无"));
        assert!(output.contains("第 1 层：t1（定义接口）"));
        assert!(output.contains("第 2 层：t2（编写测试）"));
        assert!(output.contains("示例警告"));
    }

    #[test]
    fn test_format_plan_human_marks_degraded_fallback() {
        let plan = Plan {
            goal: "目标".into(),
            tasks: vec![Task::new("task-1", "目标", "目标")],
            notes: String::new(),
            metadata: PlanMetadata {
                planner: "fallback_single".into(),
                repaired: false,
                degraded: true,
                raw_attempts: 2,
                warnings: vec![],
            },
        };
        let output = format_plan_human(&plan);
        assert!(output.contains("单任务回退"));
        assert!(output.contains("降级回退计划"));
    }
}
