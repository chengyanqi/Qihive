//! Qihive 二进制入口：解析参数、加载配置、会话与 Provider，分发到 TUI 或 --print 模式。

use std::io::{IsTerminal, Read};
use std::sync::Arc;

use clap::Parser;

use qihive::agent::{AgentConfig, ApprovalHandle, PermissionMode, SingleAgent};
use qihive::cli::{Cli, Commands};
use qihive::config::{
    config_file_path, load_file_config, missing_api_key_message, process_env_map, resolve_config,
    AppConfig,
};
use qihive::context::{
    CheckpointStore, ContextEngine, ContextMode, OutputSpillStore, TokenEstimator,
};
use qihive::diff_command::run_diff_command;
use qihive::error::{AppError, AppResult};
use qihive::plan_command::run_plan_command;
use qihive::print::run_print;
use qihive::provider::{build_http_client, create_provider_with_options};
use qihive::resume_command::{
    run_attach_command, run_clean_command, run_resume_command, run_runs_command,
};
use qihive::run_command::run_run_command;
use qihive::security::AuditLogger;
use qihive::session::{format_session_list, list_sessions, Session};
use qihive::tools::ToolRegistry;
use qihive::tui::run_tui;
use qihive::tui::state::StatusInfo;
use qihive::util::qihive_home;

#[tokio::main]
async fn main() {
    let code = match run().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("错误：{err}");
            1
        }
    };
    std::process::exit(code);
}

async fn run() -> AppResult<i32> {
    let cli = Cli::parse();
    let home = qihive_home();
    if let Some(Commands::Plan(args)) = &cli.command {
        return run_plan_command(args, &cli, &home).await;
    }
    if let Some(Commands::Run(args)) = &cli.command {
        if let Some(run_id) = &args.resume {
            let resume_args = qihive::cli::ResumeArgs::from_run_args(run_id, args);
            return run_resume_command(&resume_args, &cli, &home).await;
        }
        return run_run_command(args, &cli, &home).await;
    }
    if let Some(Commands::Resume(args)) = &cli.command {
        return run_resume_command(args, &cli, &home).await;
    }
    if let Some(Commands::Runs(args)) = &cli.command {
        return run_runs_command(args, &home);
    }
    if let Some(Commands::Attach(args)) = &cli.command {
        return run_attach_command(args, &home).await;
    }
    if let Some(Commands::Clean(args)) = &cli.command {
        return run_clean_command(args, &home);
    }
    if let Some(Commands::Diff(args)) = &cli.command {
        return run_diff_command(args, &home);
    }
    if cli.list_sessions {
        let summaries = list_sessions(&home)?;
        println!("{}", format_session_list(&summaries));
        return Ok(0);
    }

    let current_dir = std::env::current_dir()
        .map_err(|err| AppError::msg(format!("无法获取当前工作目录：{err}")))?;
    let file_config = load_file_config(&config_file_path(&home))?;
    let env_map = process_env_map();
    let env_reader = |key: &str| env_map.get(key).cloned();
    let config = resolve_config(&cli, &env_reader, &file_config, &current_dir, &home)?;
    if !config.print && !config.prompt.is_empty() {
        return Err(AppError::msg(
            "位置参数提示词仅用于 --print 模式；交互模式请直接运行 qihive，并在 TUI 中输入消息。",
        ));
    }
    launch(config).await
}

async fn launch(config: AppConfig) -> AppResult<i32> {
    let api_key = config
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| AppError::msg(missing_api_key_message(config.provider)))?;
    let client = build_http_client().map_err(AppError::msg)?;
    let runtime_options = config.provider_runtime_options();
    let provider = create_provider_with_options(
        client.clone(),
        config.provider,
        &config.base_url,
        &api_key,
        &config.model,
        runtime_options
            .with_prompt_cache(config.model_profile(&config.model).supports_prompt_cache),
    );
    let summarizer_model = if config.context.summarizer_model.trim().is_empty() {
        config.model.clone()
    } else {
        config.context.summarizer_model.trim().to_string()
    };
    let summarizer_provider = if summarizer_model == config.model {
        provider.clone()
    } else {
        create_provider_with_options(
            client,
            config.provider,
            &config.base_url,
            &api_key,
            &summarizer_model,
            runtime_options.with_prompt_cache(
                config
                    .model_profile(&summarizer_model)
                    .supports_prompt_cache,
            ),
        )
    };
    let audit = Arc::new(AuditLogger::new(
        None,
        Some(&config.home_dir),
        None,
        config.audit.clone(),
    ));
    let tools = Arc::new(ToolRegistry::coding_default());
    let agent_config = AgentConfig {
        system_prompt: config.system_prompt.clone(),
        max_turns: config.max_turns,
        max_token_budget: config.max_tokens,
        max_output_tokens: config.max_output_tokens,
        root: config.cwd.clone(),
        provider_label: config.provider.label().to_string(),
        model: config.model.clone(),
    };

    if !config.print && (!std::io::stdin().is_terminal() || !std::io::stdout().is_terminal()) {
        return Err(AppError::msg(
            "当前不是交互式终端，无法启动 TUI；请使用 --print 进入非交互模式。",
        ));
    }

    let (session, history) = open_or_create_session(&config)?;
    let session_id = session.id().to_string();
    let input_tokens = session.input_tokens;
    let output_tokens = session.output_tokens;
    let context_engine = if config.context.mode == ContextMode::Managed {
        let session_root = config.home_dir.join("sessions").join(&session_id);
        let spill = Arc::new(
            OutputSpillStore::new(session_root.join("outputs"), config.context.spill_config())
                .with_max_files(config.context.max_spill_files_per_task),
        );
        let estimator = Arc::new(TokenEstimator::new(config.context.estimate_safety_ratio));
        let mut engine = ContextEngine::new(
            config.context.clone(),
            config.model_profile(&config.model),
            config.model.clone(),
            estimator,
            None,
        )
        .with_spill(spill)
        .with_checkpoint_store(CheckpointStore::new(session_root.join("context")))
        .with_summarizer(summarizer_provider, summarizer_model);
        if config.context.max_compactions_per_request == 0 {
            engine = engine.without_compaction();
        }
        Some(Arc::new(engine))
    } else {
        None
    };

    if config.print {
        let prompt = collect_print_prompt(&config.prompt)?;
        let permission = if config.yolo {
            PermissionMode::Auto
        } else {
            PermissionMode::Deny
        };
        let mut agent = SingleAgent::new(provider, tools, agent_config, permission)
            .with_session(session)
            .with_audit(audit.clone());
        if let Some(engine) = context_engine {
            agent = agent.with_context_engine(engine);
        }
        return run_print(&mut agent, prompt).await;
    }

    let approvals = ApprovalHandle::new();
    let permission = if config.yolo {
        PermissionMode::Auto
    } else {
        PermissionMode::Ask(approvals.clone())
    };
    let mut agent = SingleAgent::new(provider, tools, agent_config, permission)
        .with_session(session)
        .with_audit(audit);
    if let Some(engine) = context_engine {
        agent = agent.with_context_engine(engine);
    }
    let status = StatusInfo {
        provider: config.provider.label().to_string(),
        model: config.model.clone(),
        cwd: config.cwd.to_string_lossy().to_string(),
        yolo: config.yolo,
        session_id,
        budget: config.max_tokens,
        turn: 0,
        input_tokens,
        output_tokens,
    };
    run_tui(agent, approvals, status, &history).await?;
    Ok(0)
}

fn open_or_create_session(
    config: &AppConfig,
) -> AppResult<(Session, Vec<qihive::provider::ChatMessage>)> {
    if let Some(id) = &config.resume {
        let session = Session::open(&config.home_dir, id).map_err(|err| {
            AppError::msg(format!(
                "{err}。可使用 qihive --list-sessions 查看已保存的会话。"
            ))
        })?;
        let history = session.messages.clone();
        return Ok((session, history));
    }
    let session = Session::create(
        &config.home_dir,
        config.provider,
        &config.model,
        &config.cwd,
    )?;
    Ok((session, Vec::new()))
}

fn collect_print_prompt(args: &[String]) -> AppResult<String> {
    if !args.is_empty() {
        let joined = args.join(" ");
        let trimmed = joined.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
        return Err(AppError::msg("--print 模式的提示词不能为空。"));
    }
    if std::io::stdin().is_terminal() {
        return Err(AppError::msg(
            "--print 模式需要提示词：请作为参数传入（例如 qihive --print \"介绍一下这个项目\"），或通过标准输入提供。",
        ));
    }
    let mut buffer = String::new();
    std::io::stdin()
        .read_to_string(&mut buffer)
        .map_err(|err| AppError::msg(format!("读取标准输入失败：{err}")))?;
    let trimmed = buffer.trim();
    if trimmed.is_empty() {
        return Err(AppError::msg("标准输入为空，--print 模式需要非空提示词。"));
    }
    Ok(trimmed.to_string())
}
