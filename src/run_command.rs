//! `qihive run` 子命令（M1.2）：多 Worker 并发集群运行闭环。
//!
//! 流程：解析配置与预算 → 收集仓库上下文 → Planner 生成/校验计划（原始输出落盘、修复/回退事件、
//! Planner 用量记账）→ 创建 RunStore 与事件总线 → `DagScheduler` 并发执行任务（独立 worktree、
//! 快照提交、失败重试、预算/墙钟控制、diff-only 校验记录、补丁导出、清理策略）→ 输出 RunSummary。

use std::collections::HashMap;
use std::io::IsTerminal;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use tokio_util::sync::CancellationToken;

use crate::cli::{Cli, RunArgs};
use crate::cluster::{
    build_run_summary, build_worker_shell_policy, build_worker_tool_registry, collect_plan_input,
    ensure_no_persist_error, load_and_validate_plan_file, render_report_markdown, shared_bus,
    validate_command_safety, BudgetLedger, BusPlannerObserver, ClusterEvent, ClusterEventBus,
    CompositeVerifier, DagScheduler, GitWorktreeManager, LlmPlanner, LlmVerifier, Plan, PlanInput,
    PlanInputOptions, PlanMetadata, PlanValidationOptions, Planner, PlannerOptions, RunBudget,
    RunMeta, RunSnapshot, RunStatus, RunStore, RunSummary, SharedRunStore, Verifier,
    VerifyCommandPolicy, VerifyMode, VerifySettings, WorkerEngine, WorktreeManager,
    DEFAULT_MAX_AGENTS, DEFAULT_MAX_ATTEMPTS, DEFAULT_MAX_TASK_SECS, DEFAULT_MAX_TOKENS_PER_TASK,
    DEFAULT_MAX_TOTAL_TOKENS, DEFAULT_MAX_WALL_SECS, MAX_TASKS_LIMIT,
};
use crate::config::{
    config_file_path, load_file_config, missing_api_key_message, process_env_map, resolve_config,
    AppConfig,
};
use crate::error::{AppError, AppResult};
use crate::provider::{build_http_client, create_provider};
use crate::tools::ToolRegistry;
use crate::util::{format_utc, make_run_id, now_unix};

/// 执行 `qihive run`，返回进程退出码（0 全成功、1 失败、2 部分成功、3 取消/预算耗尽、4 计划校验失败）
pub async fn run_run_command(args: &RunArgs, root: &Cli, home: &Path) -> AppResult<i32> {
    validate_run_cli(args)?;
    let budget = build_run_budget(args)?;
    let ledger = Arc::new(BudgetLedger::new(budget.clone()));
    let started_at = Instant::now();
    let (config, policy, current_dir) = load_run_settings(args, root, home)?;
    let (preloaded_plan, plan_input) =
        match prepare_plan_input(args, &config, &policy, &current_dir).await {
            Ok(value) => value,
            Err(AppError::PlanInvalid(message)) => {
                eprintln!("{message}");
                return Ok(4);
            }
            Err(err) => return Err(err),
        };
    let provider = build_worker_provider(&config)?;
    let run_meta = build_run_meta(args, &config, &plan_input);
    let mut initial_snapshot = RunSnapshot::new(run_meta.clone());
    initial_snapshot.budget = budget.clone();
    initial_snapshot.started_at_unix = Some(now_unix());
    initial_snapshot.verify_mode = effective_verify(args);
    initial_snapshot.no_auto_verify = args.no_auto_verify;
    initial_snapshot.verify_commands = args.verify_commands.clone();
    initial_snapshot.allow_shell = args.allow_shell;
    initial_snapshot.allow_planner_commands = args.allow_planner_commands;
    initial_snapshot.keep_worktrees = args.keep_worktrees;
    let store = Arc::new(Mutex::new(RunStore::create(home, &initial_snapshot)?));
    let bus = shared_bus(store.clone());
    emit_run_started(&bus, &run_meta, budget.max_total_tokens)?;

    let plan = match acquire_plan(
        preloaded_plan,
        args,
        &plan_input,
        provider.clone(),
        &store,
        &bus,
        &budget,
        &ledger,
    )
    .await
    {
        Ok(plan) => plan,
        Err(err) => return handle_plan_failure(err, &run_meta, &store, &bus, started_at),
    };
    let mut shell_input = plan_input.clone();
    if args.no_auto_verify {
        shell_input.suggested_verify_commands.clear();
    }
    let shell_policy =
        build_worker_shell_policy(&plan, &shell_input, args.allow_shell, &args.verify_commands);
    let tools = Arc::new(build_worker_tool_registry(shell_policy, Some(bus.clone())));
    let verify_settings = VerifySettings {
        auto_detect: !args.no_auto_verify,
        cli_verify_commands: args.verify_commands.clone(),
        detected_commands: if args.no_auto_verify {
            Vec::new()
        } else {
            plan_input.suggested_verify_commands.clone()
        },
        verifier_max_tokens: budget.verifier_max_tokens,
    };
    let verifier = build_run_verifier(args, &config, home, provider.clone());
    execute_run_and_finalize(
        args,
        home,
        &config,
        provider,
        tools,
        verifier,
        verify_settings,
        run_meta,
        plan,
        store,
        bus,
        budget,
        ledger,
        started_at,
    )
    .await
}

fn build_run_verifier(
    args: &RunArgs,
    config: &AppConfig,
    home: &Path,
    provider: Arc<dyn crate::provider::Provider>,
) -> Arc<dyn Verifier> {
    let verify_mode = effective_verify(args);
    let mut composite = CompositeVerifier::new(verify_mode);
    if matches!(verify_mode, VerifyMode::Auto | VerifyMode::Llm) {
        let llm = LlmVerifier::new(
            provider,
            config.provider.label(),
            config.model.clone(),
            home.to_path_buf(),
        );
        composite = composite.with_llm(Arc::new(llm));
    }
    Arc::new(composite)
}

type RunSettings = (AppConfig, VerifyCommandPolicy, std::path::PathBuf);

fn load_run_settings(args: &RunArgs, root: &Cli, home: &Path) -> AppResult<RunSettings> {
    let merged = merge_run_cli(root, args);
    let current_dir = std::env::current_dir()
        .map_err(|err| AppError::msg(format!("无法获取当前工作目录：{err}")))?;
    let file_config = load_file_config(&config_file_path(home))?;
    let env_map = process_env_map();
    let env_reader = |key: &str| env_map.get(key).cloned();
    let config = resolve_config(&merged, &env_reader, &file_config, &current_dir, home)?;
    Ok((config, build_run_policy(args), current_dir))
}

pub(crate) fn build_worker_provider(
    config: &AppConfig,
) -> AppResult<Arc<dyn crate::provider::Provider>> {
    let api_key = config
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| AppError::msg(missing_api_key_message(config.provider)))?;
    let client = build_http_client().map_err(AppError::msg)?;
    Ok(create_provider(
        client,
        config.provider,
        &config.base_url,
        &api_key,
        &config.model,
    ))
}

fn emit_run_started(
    bus: &Arc<ClusterEventBus>,
    run_meta: &RunMeta,
    budget_total_tokens: u64,
) -> AppResult<()> {
    bus.emit(ClusterEvent::RunStarted {
        run_id: run_meta.run_id.clone(),
        goal: run_meta.goal.clone(),
        repo_root: run_meta.repo_root.clone(),
        base_commit: run_meta.base_commit.clone(),
        agents: run_meta.agents,
        budget_total_tokens,
    })?;
    Ok(())
}

fn handle_plan_failure(
    err: AppError,
    run_meta: &RunMeta,
    store: &SharedRunStore,
    bus: &Arc<ClusterEventBus>,
    started_at: Instant,
) -> AppResult<i32> {
    let duration_ms = started_at.elapsed().as_millis() as u64;
    let is_invalid = matches!(err, AppError::PlanInvalid(_));
    let (code, message) = match &err {
        AppError::PlanInvalid(message) => ("plan_invalid", message.clone()),
        other => ("planner_error", other.to_string()),
    };
    let _ = finalize_failed_run(
        run_meta,
        store,
        bus,
        None,
        RunStatus::Failed,
        code,
        &message,
        duration_ms,
    );
    if is_invalid {
        eprintln!("{message}");
        Ok(4)
    } else {
        Err(err)
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_run_and_finalize(
    args: &RunArgs,
    home: &Path,
    config: &AppConfig,
    provider: Arc<dyn crate::provider::Provider>,
    tools: Arc<ToolRegistry>,
    verifier: Arc<dyn Verifier>,
    verify_settings: VerifySettings,
    run_meta: RunMeta,
    plan: Plan,
    store: SharedRunStore,
    bus: Arc<ClusterEventBus>,
    budget: RunBudget,
    ledger: Arc<BudgetLedger>,
    started_at: Instant,
) -> AppResult<i32> {
    let worker = WorkerEngine::new(
        provider,
        tools,
        home.to_path_buf(),
        config.provider.label(),
        config.model.clone(),
        config.system_prompt.clone(),
        config.max_turns,
        budget.max_tokens_per_task,
        config.max_output_tokens,
    )
    .with_budget(ledger.clone());
    let worktrees: Arc<dyn WorktreeManager> = Arc::new(GitWorktreeManager::new(home));
    let use_tui = !args.print
        && !args.json
        && std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal();
    let task_cancels = if use_tui {
        Some(Arc::new(std::sync::Mutex::new(HashMap::<
            String,
            CancellationToken,
        >::new())))
    } else {
        None
    };
    let mut scheduler = DagScheduler::new(
        worker,
        worktrees,
        store.clone(),
        bus.clone(),
        ledger,
        args.keep_worktrees,
    )
    .with_verifier(verifier)
    .with_verify_settings(verify_settings);
    if let Some(registry) = &task_cancels {
        scheduler = scheduler.with_task_cancel_registry(registry.clone());
    }
    let cancel = CancellationToken::new();
    let signal_token = cancel.clone();
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal_token.cancel();
        }
    });
    let plan_for_failure = plan.clone();
    let result = if use_tui {
        let state = {
            let guard = lock_store(&store);
            crate::tui::cluster::ClusterAppState::from_store(&guard, &run_meta, &budget, false)
        };
        let scheduler = Arc::new(scheduler);
        let cancel_for_task = cancel.clone();
        let run_meta_for_task = run_meta.clone();
        let plan_for_task = plan.clone();
        let future = async move {
            scheduler
                .run(run_meta_for_task, plan_for_task, cancel_for_task)
                .await
        };
        crate::tui::cluster::run_tui_with_scheduler(
            state,
            bus.clone(),
            cancel.clone(),
            future,
            task_cancels,
        )
        .await
    } else {
        scheduler.run(run_meta.clone(), plan, cancel).await
    };
    signal_task.abort();
    match result {
        Ok(summary) => {
            if !use_tui {
                print_run_output(&summary, args.json)?;
            }
            Ok(exit_code_for_status(summary.status))
        }
        Err(err) => {
            let duration_ms = started_at.elapsed().as_millis() as u64;
            let _ = finalize_failed_run(
                &run_meta,
                &store,
                &bus,
                Some(&plan_for_failure),
                RunStatus::Failed,
                "run_failed",
                &err.to_string(),
                duration_ms,
            );
            Err(err)
        }
    }
}

pub(crate) fn effective_verify(args: &RunArgs) -> VerifyMode {
    args.verify.unwrap_or(VerifyMode::Auto)
}

pub(crate) fn effective_agents(args: &RunArgs) -> u32 {
    args.agents.unwrap_or(DEFAULT_MAX_AGENTS)
}

pub(crate) fn effective_max_attempts(args: &RunArgs) -> u32 {
    args.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS)
}

fn validate_run_cli(args: &RunArgs) -> AppResult<()> {
    let agents = effective_agents(args);
    if agents == 0 || agents > 16 {
        return Err(AppError::msg(format!(
            "--agents 必须在 1～16 之间，当前为 {agents}"
        )));
    }
    if args.max_tasks == 0 || args.max_tasks > MAX_TASKS_LIMIT {
        return Err(AppError::msg(format!(
            "--max-tasks 必须在 1～{MAX_TASKS_LIMIT} 之间，当前为 {}",
            args.max_tasks
        )));
    }
    let max_attempts = effective_max_attempts(args);
    if max_attempts == 0 || max_attempts > 4 {
        return Err(AppError::msg(format!(
            "--max-attempts 必须在 1～4 之间，当前为 {max_attempts}"
        )));
    }
    for command in &args.verify_commands {
        validate_command_safety(command).map_err(|reason| {
            AppError::msg(format!(
                "--verify-command `{command}` 未通过安全校验：{reason}"
            ))
        })?;
    }
    Ok(())
}

fn build_run_budget(args: &RunArgs) -> AppResult<RunBudget> {
    let mut budget = RunBudget {
        max_total_tokens: args.max_tokens_total.unwrap_or(DEFAULT_MAX_TOTAL_TOKENS),
        max_tokens_per_task: args
            .max_tokens_per_task
            .unwrap_or(DEFAULT_MAX_TOKENS_PER_TASK),
        max_wall_secs: args.max_wall_secs.unwrap_or(DEFAULT_MAX_WALL_SECS),
        max_task_secs: args.max_task_secs.unwrap_or(DEFAULT_MAX_TASK_SECS),
        max_agents: effective_agents(args),
        max_attempts: effective_max_attempts(args),
        ..RunBudget::default()
    };
    if let Some(extra) = args.extend_budget {
        budget.max_total_tokens = budget.max_total_tokens.saturating_add(extra);
    }
    budget
        .validate()
        .map_err(|reason| AppError::msg(format!("预算参数不合法：{reason}")))?;
    Ok(budget)
}

fn merge_run_cli(root: &Cli, args: &RunArgs) -> Cli {
    let mut merged = root.clone();
    merged.provider = args.provider.or(root.provider);
    merged.model = args.model.clone().or_else(|| root.model.clone());
    merged.base_url = args.base_url.clone().or_else(|| root.base_url.clone());
    merged.api_key = args.api_key.clone().or_else(|| root.api_key.clone());
    merged.cwd = args.cwd.clone().or_else(|| root.cwd.clone());
    merged.max_turns = args.max_turns.or(root.max_turns);
    merged.max_output_tokens = args.max_output_tokens.or(root.max_output_tokens);
    merged.prompt = args.prompt.clone();
    merged.resume = None;
    merged.print = false;
    merged.list_sessions = false;
    merged.command = None;
    merged
}

fn build_run_policy(args: &RunArgs) -> VerifyCommandPolicy {
    VerifyCommandPolicy {
        allow_planner_commands: args.allow_planner_commands,
        extra_allowed_commands: args.verify_commands.clone(),
        detected_commands: Vec::new(),
    }
}

async fn prepare_plan_input(
    args: &RunArgs,
    config: &AppConfig,
    policy: &VerifyCommandPolicy,
    current_dir: &Path,
) -> AppResult<(Option<Plan>, PlanInput)> {
    let input_options = PlanInputOptions {
        agents: effective_agents(args),
        max_tasks: args.max_tasks,
        max_attempts: effective_max_attempts(args),
        verify_policy: policy.clone(),
        plan_hint: args.plan_hint.clone(),
    };
    if let Some(plan_file) = &args.plan_file {
        let path = if plan_file.is_absolute() {
            plan_file.clone()
        } else {
            current_dir.join(plan_file)
        };
        let options = PlanValidationOptions::new("plan_file", args.max_tasks, policy.clone());
        let plan = load_and_validate_plan_file(&path, &options)?;
        let input = collect_plan_input(&config.cwd, &plan.goal, input_options)?;
        return Ok((Some(plan), input));
    }
    let goal = args.prompt.join(" ");
    let goal = goal.trim();
    if goal.is_empty() {
        return Err(AppError::msg(
            "请提供要运行的任务描述，例如：qihive run \"实现登录功能\" --agents 1",
        ));
    }
    let input = collect_plan_input(&config.cwd, goal, input_options)?;
    Ok((None, input))
}

#[allow(clippy::too_many_arguments)]
async fn acquire_plan(
    preloaded: Option<Plan>,
    args: &RunArgs,
    plan_input: &PlanInput,
    provider: Arc<dyn crate::provider::Provider>,
    store: &SharedRunStore,
    bus: &Arc<ClusterEventBus>,
    budget: &RunBudget,
    ledger: &Arc<BudgetLedger>,
) -> AppResult<Plan> {
    if let Some(plan) = preloaded {
        bus.emit(ClusterEvent::PlanStarted {
            planner: "plan_file".to_string(),
        })?;
        save_plan(store, &plan)?;
        bus.emit(ClusterEvent::PlanCreated { plan: plan.clone() })?;
        return Ok(plan);
    }
    let observer =
        Arc::new(BusPlannerObserver::new(store.clone(), bus.clone()).with_budget(ledger.clone()));
    let planner = LlmPlanner::new(
        provider,
        PlannerOptions {
            fallback: args.planner_fallback,
            max_output_tokens: budget.planner_output_tokens,
            ..PlannerOptions::default()
        },
    )
    .with_observer(observer);
    bus.emit(ClusterEvent::PlanStarted {
        planner: "llm".to_string(),
    })?;
    let plan = planner.plan(plan_input).await?;
    ensure_no_persist_error(bus)?;
    save_plan(store, &plan)?;
    bus.emit(ClusterEvent::PlanCreated { plan: plan.clone() })?;
    Ok(plan)
}

fn save_plan(store: &SharedRunStore, plan: &Plan) -> AppResult<()> {
    let guard = lock_store(store);
    guard.save_plan(plan)
}

fn build_run_meta(args: &RunArgs, config: &AppConfig, input: &PlanInput) -> RunMeta {
    let now = format_utc(now_unix());
    let repo_root = input
        .repo_root
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| config.cwd.to_string_lossy().into_owned());
    RunMeta {
        run_id: make_run_id(),
        goal: input.goal.clone(),
        repo_root,
        base_commit: input.base_commit.clone(),
        current_branch: input.current_branch.clone(),
        working_tree_dirty: input.working_tree_dirty,
        provider: config.provider.label().to_string(),
        model: config.model.clone(),
        agents: effective_agents(args),
        max_attempts: effective_max_attempts(args),
        created_at: now.clone(),
        updated_at: now,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_failed_run(
    run: &RunMeta,
    store: &SharedRunStore,
    bus: &ClusterEventBus,
    plan: Option<&Plan>,
    status: RunStatus,
    code: &str,
    message: &str,
    duration_ms: u64,
) -> AppResult<RunSummary> {
    let _ = bus.emit_best_effort(ClusterEvent::Error {
        scope: "run".to_string(),
        code: code.to_string(),
        message: message.to_string(),
        fatal: true,
    });
    let fallback_plan;
    let plan_ref = match plan {
        Some(plan) => plan,
        None => {
            fallback_plan = Plan {
                goal: run.goal.clone(),
                tasks: Vec::new(),
                notes: "未生成计划".to_string(),
                metadata: PlanMetadata {
                    planner: "none".to_string(),
                    ..PlanMetadata::default()
                },
            };
            &fallback_plan
        }
    };
    let (report_path, patches_dir) = {
        let guard = lock_store(store);
        (
            guard.report_path().to_string_lossy().into_owned(),
            guard.patches_dir().to_string_lossy().into_owned(),
        )
    };
    let summary = build_run_summary(
        run,
        plan_ref,
        &[],
        status,
        duration_ms,
        Some(report_path),
        Some(patches_dir),
    );
    let report = render_report_markdown(run, plan_ref, &summary, &[]);
    {
        let guard = lock_store(store);
        guard.write_report(&report)?;
        guard.save_summary(&summary)?;
        let previous = guard.load_run().ok();
        let mut meta = run.clone();
        meta.updated_at = format_utc(now_unix());
        let run_snapshot = RunSnapshot {
            meta,
            status,
            total_tokens: 0,
            total_turns: 0,
            budget: previous
                .as_ref()
                .map(|item| item.budget.clone())
                .unwrap_or_default(),
            started_at_unix: previous
                .as_ref()
                .and_then(|item| item.started_at_unix)
                .or_else(|| Some(now_unix())),
            verify_mode: previous
                .as_ref()
                .map(|item| item.verify_mode)
                .unwrap_or_default(),
            no_auto_verify: previous
                .as_ref()
                .map(|item| item.no_auto_verify)
                .unwrap_or(false),
            verify_commands: previous
                .as_ref()
                .map(|item| item.verify_commands.clone())
                .unwrap_or_default(),
            allow_shell: previous
                .as_ref()
                .map(|item| item.allow_shell)
                .unwrap_or(false),
            allow_planner_commands: previous
                .as_ref()
                .map(|item| item.allow_planner_commands)
                .unwrap_or(false),
            keep_worktrees: previous
                .as_ref()
                .map(|item| item.keep_worktrees)
                .unwrap_or(false),
        };
        guard.save_run(&run_snapshot)?;
    }
    let _ = bus.emit_best_effort(ClusterEvent::RunFinished {
        summary: summary.clone(),
    });
    Ok(summary)
}

pub(crate) fn print_run_output(summary: &RunSummary, json_output: bool) -> AppResult<()> {
    if json_output {
        println!("{}", serde_json::to_string_pretty(summary)?);
    } else {
        print!("{}", format_run_output(summary));
    }
    Ok(())
}

pub(crate) fn format_run_output(summary: &RunSummary) -> String {
    let mut output = String::new();
    output.push_str(&format!(
        "Run {} 结束：{}（{}）\n",
        summary.run_id,
        summary.status.label(),
        status_code_text(summary.status)
    ));
    output.push_str(&format!("目标：{}\n", summary.goal));
    output.push_str(&format!(
        "任务数量：{}，耗时：{} ms，模型调用：{} 轮，用量：{} tokens\n",
        summary.tasks.len(),
        summary.duration_ms,
        summary.total_turns,
        summary.total_tokens
    ));
    output.push_str("\n任务结果：\n");
    for task in &summary.tasks {
        let commit = task
            .commit_sha
            .as_deref()
            .map(|sha| sha.chars().take(8).collect::<String>())
            .unwrap_or_else(|| "无改动".to_string());
        output.push_str(&format!(
            "- {} · {}：{}（尝试 {}，提交 {}，分支 {}，{} tokens）\n",
            task.task_id,
            task.title,
            task.status.label(),
            task.attempts,
            commit,
            task.branch.as_deref().unwrap_or("-"),
            task.tokens_used
        ));
        if let Some(verification) = &task.verification {
            output.push_str(&format!(
                "    校验：{}（verifier={}，degraded={}）— {}\n",
                verification.verdict_label(),
                verification.verifier,
                if verification.degraded { "是" } else { "否" },
                verification.summary
            ));
        }
        if let Some(error) = &task.error {
            output.push_str(&format!("    错误：{} - {}\n", error.code, error.message));
        }
    }
    output.push_str("\n产物：\n");
    if let Some(path) = &summary.report_path {
        output.push_str(&format!("- 报告：{path}\n"));
    }
    if let Some(path) = &summary.patches_dir {
        output.push_str(&format!("- 补丁目录：{path}\n"));
    }
    output.push_str("\n说明：M1.3 支持多 Worker 并发（--agents N）与独立 Verifier（命令 / 只读 LLM / Composite），校验失败会在同一 worktree/分支/会话内携带反馈自动返工；不自动合并到用户分支。\n");
    output
}

fn status_code_text(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Completed => "退出码 0",
        RunStatus::PartiallyCompleted => "退出码 2",
        RunStatus::Cancelled | RunStatus::BudgetExhausted => "退出码 3",
        RunStatus::Failed | RunStatus::Running => "退出码 1",
    }
}

pub(crate) fn exit_code_for_status(status: RunStatus) -> i32 {
    match status {
        RunStatus::Completed => 0,
        RunStatus::PartiallyCompleted => 2,
        RunStatus::Cancelled | RunStatus::BudgetExhausted => 3,
        RunStatus::Failed | RunStatus::Running => 1,
    }
}

fn lock_store(store: &SharedRunStore) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
