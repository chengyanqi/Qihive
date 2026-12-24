//! `qihive run` 子命令（M1.2）：多 Worker 并发集群运行闭环。
//!
//! 流程：解析配置与预算 → 收集仓库上下文 → Planner 生成/校验计划（原始输出落盘、修复/回退事件、
//! Planner 用量记账）→ 创建 RunStore 与事件总线 → `DagScheduler` 并发执行任务（独立 worktree、
//! 快照提交、失败重试、预算/墙钟控制、diff-only 校验记录、补丁导出、清理策略）→ 输出 RunSummary。

use std::collections::HashMap;
use std::io::{IsTerminal, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use tokio_util::sync::CancellationToken;

use crate::cli::{Cli, RunArgs};
use crate::cluster::{
    build_run_summary, build_worker_shell_policy, build_worker_tool_registry, collect_plan_input,
    ensure_no_persist_error, load_and_validate_plan_file, render_report_markdown, run_dir,
    shared_bus_with_audit, validate_command_safety, BudgetLedger, BusPlannerObserver, ClusterEvent,
    ClusterEventBus, CompositeVerifier, DagScheduler, GitWorktreeManager, LlmPlanner, LlmVerifier,
    MergeStrategy, ModelRoles, Plan, PlanInput, PlanInputOptions, PlanMetadata,
    PlanValidationOptions, Planner, PlannerOptions, RunBudget, RunMeta, RunSnapshot, RunStatus,
    RunStore, RunSummary, SharedRunStore, Verifier, VerifyCommandPolicy, VerifyMode,
    VerifySettings, WorkerEngine, WorktreeManager, DEFAULT_MAX_AGENTS, DEFAULT_MAX_ATTEMPTS,
    DEFAULT_MAX_TASK_SECS, DEFAULT_MAX_TOKENS_PER_TASK, DEFAULT_MAX_TOTAL_TOKENS,
    DEFAULT_MAX_WALL_SECS, MAX_TASKS_LIMIT,
};
use crate::config::{
    config_file_path, load_file_config, missing_api_key_message, process_env_map, resolve_config,
    AppConfig,
};
use crate::error::{AppError, AppResult};
use crate::provider::{build_http_client, create_provider_with_options};
use crate::security::AuditLogger;
use crate::tools::ToolRegistry;
use crate::util::{format_utc, make_run_id, now_unix};

/// 计划确认被拒绝或非交互未确认时的退出码
pub const EXIT_PLAN_REJECTED: i32 = 6;
/// 集成合并发生冲突时的退出码
pub const EXIT_MERGE_CONFLICT: i32 = 5;

/// 按角色构建 Provider（同一协议/地址/密钥，不同模型名）
pub(crate) struct RoleProviders {
    pub planner: Arc<dyn crate::provider::Provider>,
    pub worker: Arc<dyn crate::provider::Provider>,
    pub verifier: Arc<dyn crate::provider::Provider>,
    pub summarizer: Arc<dyn crate::provider::Provider>,
    pub summarizer_model: String,
}

/// 执行 `qihive run`，返回进程退出码（0 全成功、1 失败、2 部分成功、3 取消/预算耗尽、
/// 4 计划校验失败、5 集成合并冲突、6 计划确认被拒绝/非交互未确认）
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
    let providers = build_role_providers(&config)?;
    let run_meta = build_run_meta(args, &config, &plan_input);
    let merge_strategy = effective_merge_strategy(args);
    let mut initial_snapshot = RunSnapshot::new(run_meta.clone());
    initial_snapshot.budget = budget.clone();
    initial_snapshot.started_at_unix = Some(now_unix());
    initial_snapshot.verify_mode = effective_verify(args);
    initial_snapshot.no_auto_verify = args.no_auto_verify;
    initial_snapshot.verify_commands = args.verify_commands.clone();
    initial_snapshot.allow_shell = args.allow_shell;
    initial_snapshot.allow_planner_commands = args.allow_planner_commands;
    initial_snapshot.keep_worktrees = args.keep_worktrees;
    initial_snapshot.planner_model = Some(config.planner_model.clone());
    initial_snapshot.verifier_model = Some(config.verifier_model.clone());
    initial_snapshot.merge_strategy = merge_strategy;
    let store = Arc::new(Mutex::new(RunStore::create(home, &initial_snapshot)?));
    {
        let mut guard = lock_store(&store);
        guard.set_events_fsync(config.durability.events_fsync);
    }
    let run_dir_path = run_dir(home, &run_meta.run_id);
    let audit = Arc::new(AuditLogger::new(
        Some(&run_dir_path),
        Some(home),
        Some(run_meta.run_id.clone()),
        config.audit.clone(),
    ));
    let bus = shared_bus_with_audit(store.clone(), audit.clone());
    emit_run_started(&bus, &run_meta, budget.max_total_tokens)?;

    let plan = match acquire_plan(
        preloaded_plan,
        args,
        &plan_input,
        providers.planner.clone(),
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
    if args.plan_review {
        match review_plan(args, &plan)? {
            PlanReviewOutcome::Approved => {}
            outcome => {
                let message = match outcome {
                    PlanReviewOutcome::NonInteractive => {
                        "--plan-review 需要交互式终端确认；非交互场景请显式添加 --yes 确认计划。未创建 worktree、未执行任务。"
                    }
                    PlanReviewOutcome::Rejected => {
                        "用户拒绝执行该计划，未创建 worktree、未执行任务。"
                    }
                    PlanReviewOutcome::Approved => "",
                };
                if outcome == PlanReviewOutcome::NonInteractive {
                    eprintln!("{message}");
                }
                let _ = finalize_failed_run(
                    &run_meta,
                    &store,
                    &bus,
                    Some(&plan),
                    RunStatus::Cancelled,
                    "plan_rejected",
                    message,
                    started_at.elapsed().as_millis() as u64,
                );
                return Ok(EXIT_PLAN_REJECTED);
            }
        }
    }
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
    let verifier = build_run_verifier(
        args,
        &config,
        home,
        &run_dir_path,
        providers.verifier.clone(),
        providers.summarizer.clone(),
    );
    execute_run_and_finalize(
        args,
        home,
        &config,
        providers.worker,
        providers.summarizer,
        providers.summarizer_model,
        tools,
        verifier,
        verify_settings,
        run_meta,
        plan,
        store,
        bus,
        budget,
        ledger,
        audit,
        started_at,
    )
    .await
}

fn build_run_verifier(
    args: &RunArgs,
    config: &AppConfig,
    home: &Path,
    run_dir: &Path,
    provider: Arc<dyn crate::provider::Provider>,
    summarizer: Arc<dyn crate::provider::Provider>,
) -> Arc<dyn Verifier> {
    let verify_mode = effective_verify(args);
    let mut composite = CompositeVerifier::new(verify_mode);
    if matches!(verify_mode, VerifyMode::Auto | VerifyMode::Llm) {
        let llm = LlmVerifier::new(
            provider,
            config.provider.label(),
            config.verifier_model.clone(),
            home.to_path_buf(),
        )
        .with_context(crate::cluster::verifier::verifier_context_options(
            config,
            summarizer,
            run_dir.to_path_buf(),
        ));
        composite = composite.with_llm(Arc::new(llm));
    }
    Arc::new(composite)
}

/// 按角色模型名创建 Provider（Planner / Worker / Verifier 各自独立模型）
pub(crate) fn build_role_providers(config: &AppConfig) -> AppResult<RoleProviders> {
    let api_key = config
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| AppError::msg(missing_api_key_message(config.provider)))?;
    let client = build_http_client().map_err(AppError::msg)?;
    let runtime_options = config.provider_runtime_options();
    let make = |model: &str| {
        create_provider_with_options(
            client.clone(),
            config.provider,
            &config.base_url,
            &api_key,
            model,
            runtime_options.with_prompt_cache(config.model_profile(model).supports_prompt_cache),
        )
    };
    let summarizer_model = if config.context.summarizer_model.trim().is_empty() {
        config.model.clone()
    } else {
        config.context.summarizer_model.trim().to_string()
    };
    Ok(RoleProviders {
        planner: make(&config.planner_model),
        worker: make(&config.model),
        verifier: make(&config.verifier_model),
        summarizer: make(&summarizer_model),
        summarizer_model,
    })
}

/// 计划确认结果
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanReviewOutcome {
    Approved,
    Rejected,
    NonInteractive,
}

/// 运行前展示规划结果并请求确认；非交互场景拒绝执行（需显式 `--yes`）
fn review_plan(args: &RunArgs, plan: &Plan) -> AppResult<PlanReviewOutcome> {
    let interactive =
        std::io::stdin().is_terminal() && std::io::stdout().is_terminal() && !args.json;
    if args.yes {
        let mut err = std::io::stderr().lock();
        let _ = writeln!(err, "{}", crate::plan_command::format_plan_human(plan));
        let _ = writeln!(err, "已通过 --yes 自动确认计划。");
        return Ok(PlanReviewOutcome::Approved);
    }
    let mut input = std::io::stdin().lock();
    let mut err = std::io::stderr().lock();
    prompt_plan_review(plan, interactive, &mut input, &mut err)
}

/// 可测试的计划确认交互：展示计划并读取 y/n
pub fn prompt_plan_review(
    plan: &Plan,
    interactive: bool,
    input: &mut dyn std::io::BufRead,
    output: &mut dyn std::io::Write,
) -> AppResult<PlanReviewOutcome> {
    if !interactive {
        return Ok(PlanReviewOutcome::NonInteractive);
    }
    write!(output, "{}", crate::plan_command::format_plan_human(plan))
        .map_err(|err| AppError::msg(format!("输出计划失败：{err}")))?;
    write!(output, "\n确认按此计划执行？[y/N]：")
        .map_err(|err| AppError::msg(format!("输出确认提示失败：{err}")))?;
    output
        .flush()
        .map_err(|err| AppError::msg(format!("刷新确认提示失败：{err}")))?;
    let mut line = String::new();
    let read = input
        .read_line(&mut line)
        .map_err(|err| AppError::msg(format!("读取计划确认输入失败：{err}")))?;
    if read == 0 {
        return Ok(PlanReviewOutcome::Rejected);
    }
    let answer = line.trim().to_ascii_lowercase();
    if matches!(answer.as_str(), "y" | "yes" | "是") {
        Ok(PlanReviewOutcome::Approved)
    } else {
        Ok(PlanReviewOutcome::Rejected)
    }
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
    summarizer_provider: Arc<dyn crate::provider::Provider>,
    summarizer_model: String,
    tools: Arc<ToolRegistry>,
    verifier: Arc<dyn Verifier>,
    verify_settings: VerifySettings,
    run_meta: RunMeta,
    plan: Plan,
    store: SharedRunStore,
    bus: Arc<ClusterEventBus>,
    budget: RunBudget,
    ledger: Arc<BudgetLedger>,
    audit: Arc<AuditLogger>,
    started_at: Instant,
) -> AppResult<i32> {
    let run_dir_path = {
        let guard = lock_store(&store);
        guard.run_dir().to_path_buf()
    };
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
    .with_budget(ledger.clone())
    .with_audit(audit.clone())
    .with_context(crate::cluster::worker::WorkerContextOptions {
        config: config.context.clone(),
        profile: config.model_profile(&config.model),
        summarizer_provider,
        summarizer_model,
        run_dir: run_dir_path,
    });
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
    .with_verify_settings(verify_settings)
    .with_integration(effective_merge_strategy(args), home.to_path_buf())
    .with_role_models(ModelRoles {
        worker: config.model.clone(),
        planner: config.planner_model.clone(),
        verifier: config.verifier_model.clone(),
    })
    .with_cancel_grace_ms(config.durability.cancel_grace_ms)
    .with_heartbeat_interval_secs(config.durability.heartbeat_interval_secs);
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
            Ok(exit_code_for_summary(&summary))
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

pub(crate) fn effective_merge_strategy(args: &RunArgs) -> MergeStrategy {
    args.merge_strategy.unwrap_or(MergeStrategy::None)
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
    merged.planner_model = args
        .planner_model
        .clone()
        .or_else(|| root.planner_model.clone());
    merged.verifier_model = args
        .verifier_model
        .clone()
        .or_else(|| root.verifier_model.clone());
    merged.base_url = args.base_url.clone().or_else(|| root.base_url.clone());
    merged.api_key = args.api_key.clone().or_else(|| root.api_key.clone());
    merged.cwd = args.cwd.clone().or_else(|| root.cwd.clone());
    merged.max_turns = args.max_turns.or(root.max_turns);
    merged.max_output_tokens = args.max_output_tokens.or(root.max_output_tokens);
    merged.stream_idle_timeout_secs = args
        .stream_idle_timeout_secs
        .or(root.stream_idle_timeout_secs);
    merged.events_fsync = args.events_fsync.or(root.events_fsync);
    merged.cancel_grace_ms = args.cancel_grace_ms.or(root.cancel_grace_ms);
    merged.heartbeat_interval_secs = args
        .heartbeat_interval_secs
        .or(root.heartbeat_interval_secs);
    merged.context_mode = args.context_mode.or(root.context_mode);
    merged.context_window = args.context_window.or(root.context_window);
    merged.compact_trigger_ratio = args.compact_trigger_ratio.or(root.compact_trigger_ratio);
    merged.keep_recent_turns = args.keep_recent_turns.or(root.keep_recent_turns);
    merged.tool_output_spill_bytes = args
        .tool_output_spill_bytes
        .or(root.tool_output_spill_bytes);
    merged.summarizer_model = args
        .summarizer_model
        .clone()
        .or_else(|| root.summarizer_model.clone());
    merged.no_context_compaction = args.no_context_compaction || root.no_context_compaction;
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
        let snapshot_defaults = previous
            .clone()
            .unwrap_or_else(|| RunSnapshot::new(meta.clone()));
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
            planner_model: previous
                .as_ref()
                .and_then(|item| item.planner_model.clone()),
            verifier_model: previous
                .as_ref()
                .and_then(|item| item.verifier_model.clone()),
            merge_strategy: previous
                .as_ref()
                .map(|item| item.merge_strategy)
                .unwrap_or_default(),
            planner_tokens: previous
                .as_ref()
                .map(|item| item.planner_tokens)
                .unwrap_or(0),
            verifier_tokens: previous
                .as_ref()
                .map(|item| item.verifier_tokens)
                .unwrap_or(0),
            compaction_tokens: summary.role_usage.compaction_tokens,
            ..snapshot_defaults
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
        "模型角色：Planner={}，Worker={}，Verifier={}\n",
        summary.models.planner, summary.models.worker, summary.models.verifier
    ));
    output.push_str(&format!(
        "任务数量：{}，耗时：{} ms，模型调用：{} 轮，用量：{} tokens（Planner {} / Worker {} / Verifier {} / Compaction {}）\n",
        summary.tasks.len(),
        summary.duration_ms,
        summary.total_turns,
        summary.total_tokens,
        summary.role_usage.planner_tokens,
        summary.role_usage.worker_tokens,
        summary.role_usage.verifier_tokens,
        summary.role_usage.compaction_tokens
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
    if let Some(merge) = &summary.merge {
        output.push_str(&format!(
            "- 集成合并：{}（合并 {} 个任务，跳过 {} 个，冲突 {} 个）\n",
            merge.integration_branch,
            merge.merged_tasks.len(),
            merge.skipped_tasks.len(),
            merge.conflicts.len()
        ));
        for conflict in &merge.conflicts {
            output.push_str(&format!(
                "    冲突任务 {}（分支 {}）：{}\n",
                conflict.task_id,
                conflict.branch,
                conflict.files.join("、")
            ));
        }
        for error in &merge.errors {
            output.push_str(&format!("    合并错误：{error}\n"));
        }
        if let Some(path) = &merge.integration_diff_path {
            output.push_str(&format!("- 集成分支补丁：{path}\n"));
        }
    }
    output.push_str("\n说明：M1.5 支持角色模型分离、独立 Verifier、集成合并（--merge-strategy integration 仅写 qihive/* 分支，不修改 main、不 push）与 qihive diff / --plan-review；默认仍不自动合并到用户分支。\n");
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

/// 综合 Run 状态与集成合并冲突计算退出码（冲突优先返回 5）
pub(crate) fn exit_code_for_summary(summary: &RunSummary) -> i32 {
    if summary
        .merge
        .as_ref()
        .is_some_and(|merge| merge.has_conflicts())
    {
        return EXIT_MERGE_CONFLICT;
    }
    exit_code_for_status(summary.status)
}

fn lock_store(store: &SharedRunStore) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{PlanMetadata, Task};

    fn sample_plan() -> Plan {
        let mut task = Task::new("t1", "实现功能", "实现示例功能");
        task.acceptance_criteria = vec!["测试通过".into()];
        Plan {
            goal: "实现示例功能".into(),
            tasks: vec![task],
            notes: String::new(),
            metadata: PlanMetadata::default(),
        }
    }

    #[test]
    fn test_prompt_plan_review_interactive_yes_no_and_eof() {
        let plan = sample_plan();
        let mut output = Vec::new();
        let mut input = std::io::Cursor::new(b"y\n".to_vec());
        let outcome = prompt_plan_review(&plan, true, &mut input, &mut output).unwrap();
        assert_eq!(outcome, PlanReviewOutcome::Approved);
        let text = String::from_utf8(output).unwrap();
        assert!(text.contains("确认按此计划执行？[y/N]"));
        assert!(text.contains("实现功能"));

        for answer in [b"n\n".to_vec(), b"\n".to_vec(), Vec::new()] {
            let mut output = Vec::new();
            let mut input = std::io::Cursor::new(answer);
            let outcome = prompt_plan_review(&plan, true, &mut input, &mut output).unwrap();
            assert_eq!(outcome, PlanReviewOutcome::Rejected);
        }

        let mut output = Vec::new();
        let mut input = std::io::Cursor::new(b"YES\n".to_vec());
        let outcome = prompt_plan_review(&plan, true, &mut input, &mut output).unwrap();
        assert_eq!(outcome, PlanReviewOutcome::Approved);
    }

    #[test]
    fn test_prompt_plan_review_non_interactive_returns_non_interactive() {
        let plan = sample_plan();
        let mut output = Vec::new();
        let mut input = std::io::Cursor::new(b"y\n".to_vec());
        let outcome = prompt_plan_review(&plan, false, &mut input, &mut output).unwrap();
        assert_eq!(outcome, PlanReviewOutcome::NonInteractive);
        assert!(output.is_empty());
    }
}
