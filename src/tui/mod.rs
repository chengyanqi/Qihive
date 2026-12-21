//! TUI 入口：终端初始化/恢复、输入线程、Agent 工作任务与事件循环。

pub mod cluster;
pub mod render;
pub mod state;
pub mod text;

use std::io::{self, IsTerminal};

use crossterm::cursor;
use crossterm::event::{self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyEvent};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::Terminal;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::agent::{Agent, ApprovalHandle, SingleAgent};
use crate::error::{AppError, AppResult};
use crate::event::{AgentEvent, EventSink};
use crate::provider::ChatMessage;

use state::{AgentCommand, AppState, StatusInfo};

/// 启动 TUI 主循环，退出时恢复终端状态。
pub async fn run_tui(
    agent: SingleAgent,
    approvals: ApprovalHandle,
    status: StatusInfo,
    history: &[ChatMessage],
) -> AppResult<()> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(AppError::msg(
            "当前不是交互式终端，无法启动 TUI；请使用 --print 进入非交互模式。",
        ));
    }
    enable_raw_mode().map_err(|err| AppError::msg(format!("启用终端原始模式失败：{err}")))?;
    let mut stdout = io::stdout();
    if let Err(err) = execute!(
        stdout,
        EnterAlternateScreen,
        EnableBracketedPaste,
        cursor::Hide
    ) {
        let _ = disable_raw_mode();
        return Err(AppError::msg(format!("初始化终端界面失败：{err}")));
    }
    let mut terminal = match Terminal::new(CrosstermBackend::new(stdout)) {
        Ok(terminal) => terminal,
        Err(err) => {
            let _ = disable_raw_mode();
            let _ = execute!(io::stdout(), LeaveAlternateScreen, cursor::Show);
            return Err(AppError::msg(format!("创建终端界面失败：{err}")));
        }
    };
    let result = event_loop(&mut terminal, agent, approvals, status, history)
        .await
        .map(|_| ());
    let _ = disable_raw_mode();
    let _ = execute!(
        terminal.backend_mut(),
        DisableBracketedPaste,
        LeaveAlternateScreen,
        cursor::Show
    );
    let _ = terminal.show_cursor();
    result
}

enum InputEvent {
    Key(KeyEvent),
    Paste(String),
}

enum LoopEvent {
    Input(InputEvent),
    Agent(AgentEvent),
    Redraw,
}

struct ChannelSink(UnboundedSender<AgentEvent>);

impl EventSink for ChannelSink {
    fn emit(&self, event: AgentEvent) {
        let _ = self.0.send(event);
    }
}

async fn event_loop<B: Backend>(
    terminal: &mut Terminal<B>,
    agent: SingleAgent,
    approvals: ApprovalHandle,
    status: StatusInfo,
    history: &[ChatMessage],
) -> AppResult<()> {
    let (loop_tx, mut loop_rx) = mpsc::unbounded_channel::<LoopEvent>();
    spawn_input_thread(loop_tx.clone());
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<AgentCommand>();
    let (agent_tx, mut agent_rx) = mpsc::unbounded_channel::<AgentEvent>();
    let worker = tokio::spawn(agent_worker(agent, cmd_rx, agent_tx));
    let forward_tx = loop_tx.clone();
    let forwarder = tokio::spawn(async move {
        while let Some(event) = agent_rx.recv().await {
            if forward_tx.send(LoopEvent::Agent(event)).is_err() {
                break;
            }
        }
    });

    let mut app = AppState::new(status, history);
    if !history.is_empty() {
        app.push_notice(format!(
            "已恢复会话 {}（{} 条历史消息）",
            app.status.session_id,
            history.len()
        ));
    }

    let result = run_draw_loop(terminal, &mut app, &mut loop_rx, &cmd_tx, &approvals).await;
    worker.abort();
    forwarder.abort();
    result
}

async fn run_draw_loop<B: Backend>(
    terminal: &mut Terminal<B>,
    app: &mut AppState,
    loop_rx: &mut UnboundedReceiver<LoopEvent>,
    cmd_tx: &UnboundedSender<AgentCommand>,
    approvals: &ApprovalHandle,
) -> AppResult<()> {
    loop {
        if app.dirty {
            terminal
                .draw(|frame| render::draw(frame, app))
                .map_err(|err| AppError::msg(format!("绘制界面失败：{err}")))?;
            app.dirty = false;
        }
        let Some(event) = loop_rx.recv().await else {
            break;
        };
        match event {
            LoopEvent::Input(InputEvent::Key(key)) => app.handle_key(key, cmd_tx, approvals),
            LoopEvent::Input(InputEvent::Paste(text)) => app.handle_paste(&text),
            LoopEvent::Agent(agent_event) => app.handle_agent_event(agent_event),
            LoopEvent::Redraw => app.dirty = true,
        }
        if app.should_quit {
            break;
        }
    }
    Ok(())
}

async fn agent_worker(
    mut agent: SingleAgent,
    mut cmd_rx: UnboundedReceiver<AgentCommand>,
    event_tx: UnboundedSender<AgentEvent>,
) {
    let sink = ChannelSink(event_tx);
    while let Some(command) = cmd_rx.recv().await {
        match command {
            AgentCommand::Prompt { text, cancel } => {
                let _ = agent.run_turn(&text, cancel, &sink).await;
            }
        }
    }
}

fn spawn_input_thread(tx: UnboundedSender<LoopEvent>) {
    std::thread::spawn(move || loop {
        match event::read() {
            Ok(Event::Key(key)) => {
                if tx.send(LoopEvent::Input(InputEvent::Key(key))).is_err() {
                    break;
                }
            }
            Ok(Event::Paste(text)) => {
                if tx.send(LoopEvent::Input(InputEvent::Paste(text))).is_err() {
                    break;
                }
            }
            Ok(Event::Resize(_, _)) => {
                if tx.send(LoopEvent::Redraw).is_err() {
                    break;
                }
            }
            Ok(_) => {}
            Err(_) => break,
        }
    });
}
