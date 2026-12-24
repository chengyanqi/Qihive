//! M1.4 集群管理子命令：`resume` / `runs` / `attach` / `clean`。
//!
//! - `resume`：打开已有 Run（独占文件锁），重建预算账本，对账 worktree/分支与任务状态后继续执行；
//! - `runs`：列出 `<QIHIVE_HOME>/runs/*` 历史 Run 状态；
//! - `attach`：只读观察已有 Run（TUI 回放历史事件；非 TTY 输出摘要）；
//! - `clean`：清理 Run 残留 worktree（默认保留分支与补丁）。

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::cli::{AttachArgs, CleanArgs, Cli, ResumeArgs, RunsArgs};
use crate::cluster::{
    build_worker_shell_policy, build_worker_tool_registry, detect_verify_commands, run_dir,
    runs_dir, shared_bus_with_audit, BudgetLedger, ClusterEvent, CompositeVerifier, DagScheduler,
    GitWorktreeManager, LlmVerifier, MergeStrategy, ModelRoles, Plan, PlanInput, RunMeta,
    RunSnapshot, RunStatus, RunStore, TaskId, Verifier, VerifyCommandPolicy, VerifyMode,
    VerifySettings, WorkerEngine, WorktreeManager,
};
use crate::config::{
    config_file_path, load_file_config, process_env_map, resolve_config, AppConfig,
};
use crate::error::{AppError, AppResult};
use crate::event::AgentEvent;
use crate::provider::ProviderKind;
use crate::run_command::{
    build_role_providers, exit_code_for_summary, finalize_failed_run, print_run_output,
};
use crate::security::AuditLogger;
use crate::util::{format_utc, now_unix};

fn lock_store(store: &Arc<Mutex<RunStore>>) -> MutexGuard<'_, RunStore> {
    store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 从 RunStore 事件与任务快照重建预算用量：`(run_tokens, task_tokens, planner_tokens, verifier_tokens)`。
pub fn reconstruct_budget_inputs(
    store: &RunStore,
    plan: &Plan,
) -> AppResult<(u64, BTreeMap<TaskId, u64>, u64, u64)> {
    let snapshot = store.load_run()?;
    let events = store.read_events()?;
    let mut latest_budget_total = 0u64;
    let mut worker_tokens: BTreeMap<TaskId, u64> = BTreeMap::new();
    for sequenced in &events {
        match &sequenced.event {
            ClusterEvent::BudgetUpdated {
                spent_total_tokens, ..
            } => {
                latest_budget_total = latest_budget_total.max(*spent_total_tokens);
            }
            ClusterEvent::Agent {
                task_id,
                event:
                    AgentEvent::Usage {
                        input_tokens,
                        output_tokens,
                        ..
                    },
                ..
            } => {
                let entry = worker_tokens.entry(task_id.clone()).or_insert(0);
                *entry = entry
                    .saturating_add(*input_tokens)
                    .saturating_add(*output_tokens);
            }
            _ => {}
        }
    }
    let run_tokens = snapshot.total_tokens.max(latest_budget_total);
    let planner_tokens = snapshot.planner_tokens;
    let verifier_tokens = snapshot.verifier_tokens;
    let persisted_tasks = store.load_tasks()?;
    let mut task_tokens: BTreeMap<TaskId, u64> = BTreeMap::new();
    let task_ids = plan.tasks.iter().map(|task| task.id.clone()).chain(
        persisted_tasks
            .iter()
            .map(|snapshot| snapshot.task_id.clone()),
    );
    for task_id in task_ids {
        let snapshot_tokens = persisted_tasks
            .iter()
            .find(|item| item.task_id == task_id)
            .map(|item| item.tokens_used)
            .unwrap_or(0);
        let event_tokens = worker_tokens.get(&task_id).copied().unwrap_or(0);
        let used = snapshot_tokens.max(event_tokens);
        if used > 0 {
            task_tokens.insert(task_id, used);
        }
    }
    Ok((run_tokens, task_tokens, planner_tokens, verifier_tokens))
}

/// `qihive resume <RUN_ID>`：恢复一次未完成/取消/预算耗尽的 Run。
pub async fn run_resume_command(args: &ResumeArgs, root: &Cli, home: &Path) -> AppResult<i32> {
    let store = Arc::new(Mutex::new(RunStore::open_existing(home, &args.run_id)?));
    let snapshot = {
        let guard = lock_store(&store);
        guard.load_run()?
    };
    let plan = {
        let guard = lock_store(&store);
        guard.load_plan()?
    };
    if is_terminal_for_resume(snapshot.status) {
        if args.json {
            if let Ok(summary) = lock_store(&store).load_summary() {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!("{}", serde_json::to_string_pretty(&snapshot)?);
            }
        } else {
            println!(
                "Run {} 已处于终态（{}），无需恢复。",
                args.run_id,
                snapshot.status.label()
            );
        }
        return Ok(0);
    }
    let effective = build_resume_context(args, root, home, &store, &snapshot, &plan)?;
    let ResumeContext {
        config,
        worker_provider,
        summarizer_provider,
        run_dir_path,
        ledger,
        budget,
        run_meta,
        keep_worktrees,
        merge_strategy,
        verify_settings,
        verifier,
        tools,
        elapsed_offset_secs,
        audit,
    } = effective;
    let bus = shared_bus_with_audit(store.clone(), audit.clone());
    let from_seq = {
        let guard = lock_store(&store);
        guard
            .read_events()?
            .last()
            .map(|event| event.seq.saturating_add(1))
            .unwrap_or(1)
    };
    bus.emit(ClusterEvent::RunResumed { from_seq })?;
    bus.emit(ClusterEvent::RunStarted {
        run_id: run_meta.run_id.clone(),
        goal: run_meta.goal.clone(),
        repo_root: run_meta.repo_root.clone(),
        base_commit: run_meta.base_commit.clone(),
        agents: run_meta.agents,
        budget_total_tokens: budget.max_total_tokens,
    })?;

    let worker = WorkerEngine::new(
        worker_provider,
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
    .with_context(crate::cluster::worker::worker_context_options(
        &config,
        summarizer_provider,
        run_dir_path,
    ));
    let worktrees: Arc<dyn WorktreeManager> = Arc::new(GitWorktreeManager::new(home));
    let scheduler = DagScheduler::new(
        worker,
        worktrees,
        store.clone(),
        bus.clone(),
        ledger.clone(),
        keep_worktrees,
    )
    .with_verifier(verifier)
    .with_verify_settings(verify_settings)
    .with_initial_elapsed_secs(elapsed_offset_secs)
    .with_integration(merge_strategy, home.to_path_buf())
    .with_role_models(ModelRoles {
        worker: config.model.clone(),
        planner: config.planner_model.clone(),
        verifier: config.verifier_model.clone(),
    })
    .with_cancel_grace_ms(config.durability.cancel_grace_ms)
    .with_heartbeat_interval_secs(config.durability.heartbeat_interval_secs);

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
    let scheduler = if let Some(registry) = &task_cancels {
        scheduler.with_task_cancel_registry(registry.clone())
    } else {
        scheduler
    };
    let cancel = CancellationToken::new();
    let signal_token = cancel.clone();
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal_token.cancel();
        }
    });
    let plan_for_failure = plan.clone();
    let started_at = std::time::Instant::now();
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
                .resume(run_meta_for_task, plan_for_task, cancel_for_task)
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
        scheduler.resume(run_meta.clone(), plan, cancel).await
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
            let _ = finalize_failed_run(
                &run_meta,
                &store,
                &bus,
                Some(&plan_for_failure),
                RunStatus::Failed,
                "run_failed",
                &err.to_string(),
                started_at.elapsed().as_millis() as u64,
            );
            Err(err)
        }
    }
}

struct ResumeContext {
    config: AppConfig,
    worker_provider: Arc<dyn crate::provider::Provider>,
    summarizer_provider: Arc<dyn crate::provider::Provider>,
    run_dir_path: PathBuf,
    ledger: Arc<BudgetLedger>,
    budget: crate::cluster::RunBudget,
    run_meta: RunMeta,
    keep_worktrees: bool,
    merge_strategy: MergeStrategy,
    verify_settings: VerifySettings,
    verifier: Arc<dyn Verifier>,
    tools: Arc<crate::tools::ToolRegistry>,
    elapsed_offset_secs: u64,
    audit: Arc<AuditLogger>,
}

#[allow(clippy::too_many_arguments)]
fn build_resume_context(
    args: &ResumeArgs,
    root: &Cli,
    home: &Path,
    store: &Arc<Mutex<RunStore>>,
    snapshot: &RunSnapshot,
    plan: &Plan,
) -> AppResult<ResumeContext> {
    let repo_root = PathBuf::from(&snapshot.meta.repo_root);
    let mut budget = snapshot.budget.clone();
    if let Some(agents) = args.agents {
        if agents == 0 || agents > 16 {
            return Err(AppError::msg(format!(
                "--agents 必须在 1～16 之间，当前为 {agents}"
            )));
        }
        budget.max_agents = agents;
    }
    if let Some(max_attempts) = args.max_attempts {
        if max_attempts == 0 || max_attempts > 4 {
            return Err(AppError::msg(format!(
                "--max-attempts 必须在 1～4 之间，当前为 {max_attempts}"
            )));
        }
        budget.max_attempts = max_attempts;
    }
    let (run_tokens, task_tokens, planner_tokens, verifier_tokens) = {
        let guard = lock_store(store);
        reconstruct_budget_inputs(&guard, plan)?
    };
    let compaction_tokens = snapshot.compaction_tokens;
    let ledger = BudgetLedger::restore_with_compaction(
        budget.clone(),
        run_tokens,
        task_tokens,
        planner_tokens,
        verifier_tokens,
        compaction_tokens,
    );
    if let Some(extra) = args.extend_budget {
        budget.max_total_tokens = ledger.extend_run_budget(extra);
    }
    budget
        .validate()
        .map_err(|reason| AppError::msg(format!("预算参数不合法：{reason}")))?;
    let effective_budget = ledger.budget();

    let verify_mode = args.verify.unwrap_or(snapshot.verify_mode);
    let verify_commands = merge_commands(&snapshot.verify_commands, &args.verify_commands);
    let no_auto_verify = snapshot.no_auto_verify || args.no_auto_verify;
    let allow_shell = snapshot.allow_shell || args.allow_shell;
    let allow_planner_commands = snapshot.allow_planner_commands || args.allow_planner_commands;
    let keep_worktrees = snapshot.keep_worktrees || args.keep_worktrees;
    let merge_strategy = args.merge_strategy.unwrap_or(snapshot.merge_strategy);

    let config = resolve_resume_config(args, root, home, &repo_root, snapshot)?;
    let providers = build_role_providers(&config)?;
    let mut run_meta = snapshot.meta.clone();
    run_meta.agents = effective_budget.max_agents;
    run_meta.max_attempts = effective_budget.max_attempts;
    run_meta.updated_at = format_utc(now_unix());
    if run_meta.repo_root.is_empty() {
        run_meta.repo_root = repo_root.to_string_lossy().into_owned();
    }
    let detected_commands = if no_auto_verify {
        Vec::new()
    } else {
        detect_verify_commands(&repo_root)
    };
    let mut plan_input = PlanInput::minimal(
        run_meta.goal.clone(),
        run_meta.agents,
        plan.tasks.len().max(1),
    );
    plan_input.repo_root = Some(repo_root);
    plan_input.base_commit = run_meta.base_commit.clone();
    plan_input.current_branch = run_meta.current_branch.clone();
    plan_input.max_attempts = run_meta.max_attempts;
    plan_input.suggested_verify_commands = detected_commands.clone();
    plan_input.verify_command_policy = VerifyCommandPolicy {
        allow_planner_commands,
        extra_allowed_commands: verify_commands.clone(),
        detected_commands: detected_commands.clone(),
    };
    let shell_policy = build_worker_shell_policy(plan, &plan_input, allow_shell, &verify_commands);
    {
        let mut guard = lock_store(store);
        guard.set_events_fsync(config.durability.events_fsync);
    }
    let run_dir_path = run_dir(home, &args.run_id);
    let audit = Arc::new(AuditLogger::new(
        Some(&run_dir_path),
        Some(home),
        Some(args.run_id.clone()),
        config.audit.clone(),
    ));
    let bus = shared_bus_with_audit(store.clone(), audit.clone());
    let tools = Arc::new(build_worker_tool_registry(shell_policy, Some(bus)));
    let verify_settings = VerifySettings {
        auto_detect: !no_auto_verify,
        cli_verify_commands: verify_commands.clone(),
        detected_commands,
        verifier_max_tokens: effective_budget.verifier_max_tokens,
    };
    let verifier = build_verifier_for_mode(
        verify_mode,
        &config,
        home,
        &run_dir_path,
        providers.verifier.clone(),
        providers.summarizer.clone(),
    );
    let mut updated_snapshot = snapshot.clone();
    updated_snapshot.meta = run_meta.clone();
    updated_snapshot.status = RunStatus::Running;
    updated_snapshot.budget = effective_budget.clone();
    updated_snapshot.verify_mode = verify_mode;
    updated_snapshot.no_auto_verify = no_auto_verify;
    updated_snapshot.verify_commands = verify_commands.clone();
    updated_snapshot.allow_shell = allow_shell;
    updated_snapshot.allow_planner_commands = allow_planner_commands;
    updated_snapshot.keep_worktrees = keep_worktrees;
    updated_snapshot.merge_strategy = merge_strategy;
    updated_snapshot.planner_model = Some(config.planner_model.clone());
    updated_snapshot.verifier_model = Some(config.verifier_model.clone());
    updated_snapshot.planner_tokens = planner_tokens;
    updated_snapshot.verifier_tokens = verifier_tokens;
    updated_snapshot.compaction_tokens = compaction_tokens;
    let started_at_unix = updated_snapshot.started_at_unix.unwrap_or_else(now_unix);
    updated_snapshot.started_at_unix = Some(started_at_unix);
    {
        let guard = lock_store(store);
        guard.save_run(&updated_snapshot)?;
    }
    let elapsed_offset_secs = now_unix().saturating_sub(started_at_unix);
    Ok(ResumeContext {
        config,
        worker_provider: providers.worker,
        summarizer_provider: providers.summarizer,
        run_dir_path,
        ledger: Arc::new(ledger),
        budget: effective_budget,
        run_meta,
        keep_worktrees,
        merge_strategy,
        verify_settings,
        verifier,
        tools,
        elapsed_offset_secs,
        audit,
    })
}

fn resolve_resume_config(
    args: &ResumeArgs,
    root: &Cli,
    home: &Path,
    repo_root: &Path,
    snapshot: &RunSnapshot,
) -> AppResult<AppConfig> {
    let meta = &snapshot.meta;
    let file_config = load_file_config(&config_file_path(home))?;
    let env_map = process_env_map();
    let env_reader = |key: &str| env_map.get(key).cloned();
    let mut merged = root.clone();
    merged.provider = args
        .provider
        .or(root.provider)
        .or_else(|| ProviderKind::parse(&meta.provider));
    merged.model = args
        .model
        .clone()
        .or_else(|| root.model.clone())
        .or_else(|| Some(meta.model.clone()));
    merged.planner_model = args
        .planner_model
        .clone()
        .or_else(|| root.planner_model.clone())
        .or_else(|| snapshot.planner_model.clone());
    merged.verifier_model = args
        .verifier_model
        .clone()
        .or_else(|| root.verifier_model.clone())
        .or_else(|| snapshot.verifier_model.clone());
    merged.base_url = args.base_url.clone().or_else(|| root.base_url.clone());
    merged.api_key = args.api_key.clone().or_else(|| root.api_key.clone());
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
    merged.cwd = Some(repo_root.to_path_buf());
    merged.prompt.clear();
    merged.resume = None;
    merged.command = None;
    merged.print = false;
    merged.list_sessions = false;
    resolve_config(&merged, &env_reader, &file_config, repo_root, home)
}

fn build_verifier_for_mode(
    mode: VerifyMode,
    config: &AppConfig,
    home: &Path,
    run_dir: &Path,
    provider: Arc<dyn crate::provider::Provider>,
    summarizer: Arc<dyn crate::provider::Provider>,
) -> Arc<dyn Verifier> {
    let mut composite = CompositeVerifier::new(mode);
    if matches!(mode, VerifyMode::Auto | VerifyMode::Llm) {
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

fn merge_commands(existing: &[String], extra: &[String]) -> Vec<String> {
    let mut merged = Vec::new();
    for command in existing.iter().chain(extra.iter()) {
        let trimmed = command.trim();
        if !trimmed.is_empty() && !merged.iter().any(|item: &String| item == trimmed) {
            merged.push(trimmed.to_string());
        }
    }
    merged
}

fn is_terminal_for_resume(status: RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Completed | RunStatus::Failed | RunStatus::PartiallyCompleted
    )
}

// ---------------------------------------------------------------------------
// qihive runs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
struct RunListEntry {
    run_id: String,
    status: RunStatus,
    goal: String,
    updated_at: String,
    provider: String,
    model: String,
    agents: u32,
    total_tokens: u64,
    total_turns: u32,
}

/// `qihive runs [--json]`：列出历史 Run
pub fn run_runs_command(args: &RunsArgs, home: &Path) -> AppResult<i32> {
    let root = runs_dir(home);
    let mut entries = Vec::new();
    if root.is_dir() {
        let mut dirs: Vec<PathBuf> = fs::read_dir(&root)
            .map_err(|err| {
                AppError::msg(format!("读取 runs 目录失败（{}）：{err}", root.display()))
            })?
            .flatten()
            .filter(|entry| entry.path().is_dir())
            .map(|entry| entry.path())
            .collect();
        dirs.sort();
        for dir in dirs {
            let run_path = dir.join("run.json");
            let Ok(text) = fs::read_to_string(&run_path) else {
                continue;
            };
            let Ok(snapshot) = serde_json::from_str::<RunSnapshot>(&text) else {
                continue;
            };
            entries.push(RunListEntry {
                run_id: snapshot.meta.run_id.clone(),
                status: snapshot.status,
                goal: snapshot.meta.goal.clone(),
                updated_at: snapshot.meta.updated_at.clone(),
                provider: snapshot.meta.provider.clone(),
                model: snapshot.meta.model.clone(),
                agents: snapshot.meta.agents,
                total_tokens: snapshot.total_tokens,
                total_turns: snapshot.total_turns,
            });
        }
    }
    entries.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
    if args.json {
        println!("{}", serde_json::to_string_pretty(&entries)?);
        return Ok(0);
    }
    if entries.is_empty() {
        println!("没有历史 Run（目录：{}）", root.display());
        return Ok(0);
    }
    println!("历史 Run（共 {} 个）：", entries.len());
    println!("Run ID | 状态 | 更新时间 | Providers / Model | 并发 | 用量 | 目标");
    for entry in &entries {
        println!(
            "{} | {} | {} | {} / {} | {} | {} tokens / {} 轮 | {}",
            entry.run_id,
            entry.status.label(),
            entry.updated_at,
            entry.provider,
            entry.model,
            entry.agents,
            entry.total_tokens,
            entry.total_turns,
            entry.goal.replace('\n', " ")
        );
    }
    Ok(0)
}

// ---------------------------------------------------------------------------
// qihive attach
// ---------------------------------------------------------------------------

/// 只读加载 Run 的 run.json / plan.json / 任务快照 / 事件
pub fn load_run_readonly(
    home: &Path,
    run_id: &str,
) -> AppResult<(
    RunSnapshot,
    Plan,
    Vec<crate::cluster::TaskSnapshot>,
    Vec<crate::cluster::SequencedClusterEvent>,
)> {
    let dir = runs_dir(home).join(run_id);
    if !dir.is_dir() {
        return Err(AppError::msg(format!("Run 不存在：{run_id}")));
    }
    let read_json = |name: &str| -> AppResult<String> {
        let path = dir.join(name);
        fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取 {} 失败（{}）：{err}", name, path.display()))
        })
    };
    let snapshot: RunSnapshot = serde_json::from_str(&read_json("run.json")?)?;
    let plan: Plan = serde_json::from_str(&read_json("plan.json")?)?;
    let tasks = crate::cluster::store::read_tasks_from_dir(&dir)?;
    let events = crate::cluster::store::read_events_from_dir(&dir)?;
    Ok((snapshot, plan, tasks, events))
}

/// `qihive attach <RUN_ID>`：只读观察已有 Run（TTY 下启动 TUI 回放；非 TTY 输出摘要）
pub async fn run_attach_command(args: &AttachArgs, home: &Path) -> AppResult<i32> {
    let (snapshot, plan, tasks, events) = load_run_readonly(home, &args.run_id)?;
    if args.json || !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        if args.json {
            let summary = serde_json::to_string_pretty(&snapshot)?;
            println!("{summary}");
        } else {
            print_attach_summary(&snapshot, &plan, &tasks);
        }
        return Ok(0);
    }
    crate::tui::cluster::run_attach_tui(snapshot, plan, tasks, events).await?;
    Ok(0)
}

fn print_attach_summary(
    snapshot: &RunSnapshot,
    _plan: &Plan,
    tasks: &[crate::cluster::TaskSnapshot],
) {
    println!("Run {} · {}", snapshot.meta.run_id, snapshot.status.label());
    println!("目标：{}", snapshot.meta.goal);
    println!(
        "Provider / 模型：{} / {}，并发上限 {}，tokens {}，轮次 {}",
        snapshot.meta.provider,
        snapshot.meta.model,
        snapshot.meta.agents,
        snapshot.total_tokens,
        snapshot.total_turns
    );
    println!("更新时间：{}", snapshot.meta.updated_at);
    println!("任务状态：");
    for task in tasks {
        let verification = task
            .last_verification
            .as_ref()
            .map(|result| result.verdict_label())
            .unwrap_or("-");
        println!(
            "- {} · {}：{}（尝试 {}，校验 {}，tokens {}）",
            task.task_id,
            task.title,
            task.status.label(),
            task.attempt,
            verification,
            task.tokens_used
        );
        if let Some(error) = &task.error {
            println!("    错误：{} - {}", error.code, error.message);
        }
    }
}

// ---------------------------------------------------------------------------
// qihive clean
// ---------------------------------------------------------------------------

/// `qihive clean <RUN_ID> | --all`：清理残留 worktree（保留分支与补丁）
pub fn run_clean_command(args: &CleanArgs, home: &Path) -> AppResult<i32> {
    if args.all && args.run_id.is_some() {
        return Err(AppError::msg("--all 与 RUN_ID 不能同时指定"));
    }
    if !args.all && args.run_id.is_none() {
        return Err(AppError::msg(
            "请指定要清理的 RUN_ID，或使用 --all 清理全部 Run",
        ));
    }
    let run_ids: Vec<String> = if args.all {
        let root = runs_dir(home);
        if !root.is_dir() {
            println!("没有历史 Run 需要清理。");
            return Ok(0);
        }
        let mut ids: Vec<String> = fs::read_dir(&root)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|entry| entry.path().is_dir())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        ids.sort();
        ids
    } else {
        vec![args.run_id.clone().unwrap_or_default()]
    };
    for run_id in run_ids {
        match clean_single_run(home, &run_id) {
            Ok(report) => println!("{report}"),
            Err(err) => {
                if args.all {
                    eprintln!("跳过 Run {run_id}：{err}");
                } else {
                    return Err(err);
                }
            }
        }
    }
    Ok(0)
}

fn clean_single_run(home: &Path, run_id: &str) -> AppResult<String> {
    let store = RunStore::open_existing(home, run_id)?;
    let snapshot = store.load_run()?;
    let tasks = store.load_tasks()?;
    let manager = GitWorktreeManager::new(home);
    let mut removed_count = 0usize;
    let mut warnings = Vec::new();
    for mut task in tasks {
        match manager.cleanup_task_worktree(&snapshot.meta, &task) {
            Ok(outcome) => {
                if outcome.removed {
                    removed_count += 1;
                    if let Some(updated) = store.load_task(&task.task_id)? {
                        task = updated;
                    }
                    task.worktree_removed = true;
                    task.updated_at = format_utc(now_unix());
                    store.save_task(&task)?;
                }
            }
            Err(err) => warnings.push(format!("{}：{err}", task.task_id)),
        }
    }
    let repo_root = PathBuf::from(&snapshot.meta.repo_root);
    if let Err(err) = manager.prune_worktrees(&repo_root) {
        warnings.push(format!("worktree prune 失败：{err}"));
    }
    let run_worktrees = home.join("worktrees").join(run_id);
    if run_worktrees.is_dir()
        && fs::read_dir(&run_worktrees)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false)
    {
        let _ = fs::remove_dir(&run_worktrees);
    }
    let mut report = format!("Run {run_id}：清理 worktree {removed_count} 个（分支与补丁已保留）");
    if !warnings.is_empty() {
        report.push_str(&format!("；警告：{}", warnings.join("；")));
    }
    Ok(report)
}
