//! TUI 绘制层：对话区（流式文本 + 工具卡片）、多行输入框、状态栏与确认弹窗。

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph};
use ratatui::Frame;
use unicode_width::UnicodeWidthChar;

use super::state::{AppState, ChatItem, ToolStatus};
use super::text::{display_width, layout_input, wrap_text, InputLayout};

/// 输入框最多展示的可视行数
const MAX_INPUT_LINES: usize = 6;
/// 工具结果展开时最多渲染的行数
const MAX_EXPANDED_RESULT_LINES: usize = 120;

/// 绘制整个界面
pub fn draw(frame: &mut Frame, app: &mut AppState) {
    let area = frame.area();
    let input_width = area.width.saturating_sub(3).max(1) as usize;
    let input_layout = layout_input(&app.input, app.cursor, input_width);
    let input_lines = input_layout.lines.len().clamp(1, MAX_INPUT_LINES) as u16;
    let max_input_height = area.height.saturating_sub(4).max(3);
    let input_height = (input_lines + 2).min(max_input_height).min(area.height);
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Min(3),
            Constraint::Length(input_height),
            Constraint::Length(1),
        ])
        .split(area);
    draw_conversation(frame, app, chunks[0]);
    draw_input(frame, app, chunks[1], &input_layout, input_width);
    draw_status(frame, app, chunks[2]);
    draw_approval_modal(frame, app, area);
}

fn draw_conversation(frame: &mut Frame, app: &mut AppState, area: Rect) {
    let inner_width = area.width.saturating_sub(2).max(1) as usize;
    let inner_height = area.height.saturating_sub(2).max(1) as usize;
    let lines = build_conversation_lines(app, inner_width);
    app.viewport_height = inner_height;
    app.max_scroll = lines.len().saturating_sub(inner_height);
    if app.follow {
        app.scroll = app.max_scroll;
    } else {
        app.scroll = app.scroll.min(app.max_scroll);
    }
    let title = Span::styled(
        format!(" Qihive · 会话 {} ", app.status.session_id),
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    );
    let block = Block::default().borders(Borders::ALL).title(title);
    let paragraph = Paragraph::new(lines)
        .block(block)
        .scroll((app.scroll.min(u16::MAX as usize) as u16, 0));
    frame.render_widget(paragraph, area);
}

fn build_conversation_lines(app: &AppState, width: usize) -> Vec<Line<'static>> {
    if app.items.is_empty() {
        return welcome_lines(width);
    }
    let mut lines: Vec<Line<'static>> = Vec::new();
    for (index, item) in app.items.iter().enumerate() {
        if index > 0 {
            lines.push(Line::default());
        }
        match item {
            ChatItem::User { text } => {
                push_peer(&mut lines, "你 › ", "     ", text, width, Color::Cyan)
            }
            ChatItem::Assistant { text, streaming } => {
                push_assistant(&mut lines, text, *streaming, width)
            }
            ChatItem::Tool {
                name,
                arguments,
                summary,
                status,
                result,
                is_error,
                ..
            } => push_tool(
                &mut lines,
                name,
                arguments,
                summary,
                *status,
                result.as_deref(),
                *is_error,
                app.expand_tools,
                width,
            ),
            ChatItem::Notice { text } => {
                push_notice(&mut lines, "提示 › ", text, width, Color::Yellow, false)
            }
            ChatItem::Error { text } => {
                push_notice(&mut lines, "错误 › ", text, width, Color::Red, true)
            }
        }
    }
    lines
}

fn welcome_lines(width: usize) -> Vec<Line<'static>> {
    let text = "欢迎使用 Qihive（M0 单 Agent 内核）。输入编码任务后按 Enter 发送，模型可流式回答并调用工具读写文件、搜索或执行命令。";
    let mut lines = vec![Line::from(Span::styled(
        "Qihive",
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    ))];
    for part in wrap_text(text, width.saturating_sub(2).max(8)) {
        lines.push(Line::from(Span::styled(
            format!("  {part}"),
            Style::default().fg(Color::Gray),
        )));
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "快捷键：Enter 发送 · Shift+Enter / Alt+Enter / Ctrl+J 换行 · Esc / Ctrl+C 取消 · PageUp/PageDown 滚动 · Ctrl+T 展开/折叠工具输出 · Ctrl+Q 退出",
        Style::default().fg(Color::DarkGray),
    )));
    lines
}

fn push_peer(
    lines: &mut Vec<Line<'static>>,
    prefix: &str,
    continuation: &str,
    text: &str,
    width: usize,
    color: Color,
) {
    let content_width = width.saturating_sub(display_width(prefix)).max(8);
    let wrapped = wrap_text(text, content_width);
    for (index, part) in wrapped.iter().enumerate() {
        let lead = if index == 0 {
            Span::styled(
                prefix.to_string(),
                Style::default().fg(color).add_modifier(Modifier::BOLD),
            )
        } else {
            Span::raw(continuation.to_string())
        };
        lines.push(Line::from(vec![lead, Span::raw(part.clone())]));
    }
}

fn push_assistant(lines: &mut Vec<Line<'static>>, text: &str, streaming: bool, width: usize) {
    let prefix = "Qihive › ";
    let continuation = "         ";
    let content_width = width.saturating_sub(display_width(prefix)).max(8);
    let wrapped = wrap_text(text, content_width);
    let last_index = wrapped.len().saturating_sub(1);
    for (index, part) in wrapped.iter().enumerate() {
        let lead = if index == 0 {
            Span::styled(
                prefix.to_string(),
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::raw(continuation.to_string())
        };
        let mut spans = vec![lead, Span::raw(part.clone())];
        if streaming && index == last_index {
            spans.push(Span::styled(
                "▍",
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ));
        }
        lines.push(Line::from(spans));
    }
}

fn tool_status_style(status: ToolStatus) -> (Style, Color) {
    let color = match status {
        ToolStatus::Running => Color::Yellow,
        ToolStatus::WaitingApproval => Color::Magenta,
        ToolStatus::Done => Color::Green,
        ToolStatus::Error => Color::Red,
        ToolStatus::Denied => Color::Yellow,
        ToolStatus::Skipped => Color::DarkGray,
    };
    (
        Style::default().fg(color).add_modifier(Modifier::BOLD),
        color,
    )
}

#[allow(clippy::too_many_arguments)]
fn push_tool(
    lines: &mut Vec<Line<'static>>,
    name: &str,
    arguments: &str,
    summary: &str,
    status: ToolStatus,
    result: Option<&str>,
    is_error: bool,
    expanded: bool,
    width: usize,
) {
    let (status_style, _) = tool_status_style(status);
    let label = format!("[{}]", status.label());
    let detail = if !summary.is_empty() {
        summary.to_string()
    } else if !arguments.trim().is_empty() {
        truncate_display(&single_line(arguments), 100)
    } else {
        String::new()
    };
    let header = if detail.is_empty() {
        name.to_string()
    } else {
        format!("{name} · {detail}")
    };
    let prefix_width = display_width(&label) + 1;
    let content_width = width.saturating_sub(prefix_width).max(8);
    let wrapped = wrap_text(&header, content_width);
    for (index, part) in wrapped.iter().enumerate() {
        let lead = if index == 0 {
            Span::styled(label.clone(), status_style)
        } else {
            Span::raw(" ".repeat(prefix_width))
        };
        lines.push(Line::from(vec![
            lead,
            Span::raw(" ".to_string()),
            Span::styled(part.clone(), Style::default().add_modifier(Modifier::BOLD)),
        ]));
    }
    let Some(result) = result else {
        return;
    };
    let result_color = if is_error {
        Color::LightRed
    } else {
        Color::Gray
    };
    if expanded {
        push_expanded_result(lines, result, width, result_color);
    } else {
        push_collapsed_result(lines, result, width, result_color);
    }
}

fn push_collapsed_result(lines: &mut Vec<Line<'static>>, result: &str, width: usize, color: Color) {
    let normalized = single_line(result);
    let line_count = result.lines().count();
    let available = width.saturating_sub(6).max(10);
    let was_long = display_width(&normalized) > available;
    let preview = truncate_display(&normalized, available);
    let suffix = if was_long || line_count > 1 {
        " …"
    } else {
        ""
    };
    lines.push(Line::from(vec![
        Span::raw("    "),
        Span::styled("↳ ", Style::default().fg(Color::DarkGray)),
        Span::styled(format!("{preview}{suffix}"), Style::default().fg(color)),
    ]));
}

fn push_expanded_result(lines: &mut Vec<Line<'static>>, result: &str, width: usize, color: Color) {
    let content_width = width.saturating_sub(6).max(8);
    let mut rendered = 0usize;
    for raw_line in result.lines() {
        if rendered >= MAX_EXPANDED_RESULT_LINES {
            lines.push(Line::from(Span::styled(
                format!("    …（结果过长，仅显示前 {MAX_EXPANDED_RESULT_LINES} 行）"),
                Style::default().fg(Color::DarkGray),
            )));
            break;
        }
        for part in wrap_text(raw_line, content_width) {
            lines.push(Line::from(vec![
                Span::raw("    "),
                Span::styled(part, Style::default().fg(color)),
            ]));
            rendered += 1;
        }
    }
    if result.is_empty() {
        lines.push(Line::from(vec![
            Span::raw("    "),
            Span::styled("(空)", Style::default().fg(Color::DarkGray)),
        ]));
    }
}

fn push_notice(
    lines: &mut Vec<Line<'static>>,
    prefix: &str,
    text: &str,
    width: usize,
    color: Color,
    bold: bool,
) {
    let mut style = Style::default().fg(color);
    if bold {
        style = style.add_modifier(Modifier::BOLD);
    }
    let content_width = width.saturating_sub(display_width(prefix)).max(8);
    for (index, part) in wrap_text(text, content_width).iter().enumerate() {
        let lead = if index == 0 {
            Span::styled(prefix.to_string(), style)
        } else {
            Span::raw(" ".repeat(display_width(prefix)))
        };
        lines.push(Line::from(vec![lead, Span::styled(part.clone(), style)]));
    }
}

fn draw_input(
    frame: &mut Frame,
    app: &AppState,
    area: Rect,
    layout: &InputLayout,
    layout_width: usize,
) {
    let inner_height = area.height.saturating_sub(2).max(1) as usize;
    let start = layout
        .cursor_line
        .saturating_sub(inner_height.saturating_sub(1));
    let placeholder = "输入消息… Enter 发送，Shift+Enter 换行";
    let lines: Vec<Line<'static>> = if app.input.is_empty() {
        vec![Line::from(Span::styled(
            placeholder,
            Style::default().fg(Color::DarkGray),
        ))]
    } else {
        layout
            .lines
            .iter()
            .skip(start)
            .take(inner_height)
            .map(|line| Line::from(Span::raw(line.clone())))
            .collect()
    };
    let title_text = if app.busy {
        " 输入（正在生成：Esc / Ctrl+C 取消 · Ctrl+Q 退出） "
    } else {
        " 输入（Enter 发送 · Shift+Enter 换行 · PgUp/PgDn 滚动 · Ctrl+T 工具输出 · Ctrl+Q 退出） "
    };
    let border_color = if app.busy {
        Color::DarkGray
    } else {
        Color::Blue
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(border_color))
        .title(Span::styled(
            title_text,
            Style::default().fg(Color::DarkGray),
        ));
    frame.render_widget(Paragraph::new(lines).block(block), area);
    if app.pending_approval.is_some() || area.height < 3 || area.width < 4 {
        return;
    }
    let col = layout.cursor_col.min(layout_width) as u16;
    let row = layout.cursor_line.saturating_sub(start) as u16;
    let x = area.x + 1 + col;
    let y = area.y + 1 + row;
    if x < area.x + area.width.saturating_sub(1) && y < area.y + area.height.saturating_sub(1) {
        frame.set_cursor_position((x, y));
    }
}

fn draw_status(frame: &mut Frame, app: &AppState, area: Rect) {
    let status = &app.status;
    let total = status.input_tokens.saturating_add(status.output_tokens);
    let mode = if status.yolo {
        Span::styled(
            "[YOLO]",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled("[确认]", Style::default().fg(Color::Yellow))
    };
    let busy = if app.busy {
        Span::styled(" ● 生成中", Style::default().fg(Color::Yellow))
    } else {
        Span::raw("")
    };
    let cwd = truncate_display_left(&status.cwd, 34);
    let spans = vec![
        Span::styled(
            " Qihive ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        Span::styled(
            format!("{}/{}", status.provider, status.model),
            Style::default().fg(Color::Cyan),
        ),
        Span::raw(" │ "),
        Span::raw(format!("轮次 {}", status.turn)),
        Span::raw(" │ "),
        Span::raw(format!(
            "Token 入{} 出{} 共{}/{}",
            status.input_tokens, status.output_tokens, total, status.budget
        )),
        Span::raw(" │ "),
        mode,
        Span::raw(" │ "),
        Span::styled(format!("目录 {cwd}"), Style::default().fg(Color::DarkGray)),
        busy,
    ];
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn draw_approval_modal(frame: &mut Frame, app: &AppState, area: Rect) {
    let Some(pending) = &app.pending_approval else {
        return;
    };
    let width = area.width.saturating_sub(4).clamp(24, 78).min(area.width);
    let inner_width = width.saturating_sub(2).max(8) as usize;
    let mut lines: Vec<Line<'static>> = vec![Line::from(vec![
        Span::styled("工具：", Style::default().fg(Color::Gray)),
        Span::styled(
            pending.tool.clone(),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
    ])];
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "请求摘要：",
        Style::default().fg(Color::Gray),
    )));
    for part in wrap_text(&pending.summary, inner_width.saturating_sub(2)) {
        lines.push(Line::from(Span::raw(format!("  {part}"))));
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "是否允许执行？",
        Style::default().add_modifier(Modifier::BOLD),
    )));
    lines.push(Line::from(vec![
        Span::styled(
            "[y]",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" 允许  "),
        Span::styled(
            "[n]",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
        Span::raw(" 拒绝  "),
        Span::styled(
            "[a]",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" 本会话全部允许  "),
        Span::styled("[Esc]", Style::default().fg(Color::DarkGray)),
        Span::raw(" 取消生成"),
    ]));
    let height = (lines.len() as u16 + 2).min(area.height.max(1));
    let width = width.max(1);
    let rect = Rect::new(
        area.x + area.width.saturating_sub(width) / 2,
        area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    );
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Yellow))
        .title(Span::styled(
            " 需要确认 ",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ));
    frame.render_widget(Paragraph::new(lines).block(block), rect);
}

fn single_line(text: &str) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed
}

fn truncate_display(text: &str, max_width: usize) -> String {
    if display_width(text) <= max_width {
        return text.to_string();
    }
    if max_width == 0 {
        return String::new();
    }
    let budget = max_width.saturating_sub(1);
    let mut result = String::new();
    let mut used = 0usize;
    for ch in text.chars() {
        let width = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + width > budget {
            break;
        }
        result.push(ch);
        used += width;
    }
    result.push('…');
    result
}

fn truncate_display_left(text: &str, max_width: usize) -> String {
    if display_width(text) <= max_width {
        return text.to_string();
    }
    if max_width == 0 {
        return String::new();
    }
    let budget = max_width.saturating_sub(1);
    let chars: Vec<char> = text.chars().collect();
    let mut kept: Vec<char> = Vec::new();
    let mut used = 0usize;
    for ch in chars.into_iter().rev() {
        let width = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + width > budget {
            break;
        }
        kept.push(ch);
        used += width;
    }
    kept.reverse();
    format!("…{}", kept.into_iter().collect::<String>())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::AgentEvent;
    use crate::tui::state::StatusInfo;
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    fn sample_status() -> StatusInfo {
        StatusInfo {
            provider: "openai".into(),
            model: "mock-model".into(),
            cwd: "D:\\workspace\\demo".into(),
            yolo: false,
            session_id: "20261221-100000-abcd".into(),
            budget: 200_000,
            turn: 0,
            input_tokens: 12,
            output_tokens: 34,
        }
    }

    fn screen(app: &mut AppState, width: u16, height: u16) -> String {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| draw(frame, app)).unwrap();
        let buffer = terminal.backend().buffer();
        let mut lines = Vec::new();
        for y in 0..buffer.area.height {
            let mut line = String::new();
            let mut skip_cells = 0usize;
            for x in 0..buffer.area.width {
                if skip_cells > 0 {
                    skip_cells -= 1;
                    continue;
                }
                let cell = &buffer[(x, y)];
                let symbol = cell.symbol();
                line.push_str(symbol);
                // 宽字符占据两个终端单元，跳过其后的占位单元，还原逻辑文本
                skip_cells = display_width(symbol).saturating_sub(1);
            }
            lines.push(line);
        }
        lines.join("\n")
    }

    #[test]
    fn test_render_shows_streaming_text_tool_modal_and_status() {
        let mut app = AppState::new(sample_status(), &[]);
        app.handle_agent_event(AgentEvent::TurnStarted { turn: 1 });
        app.handle_agent_event(AgentEvent::TextDelta("正在检查文件".into()));
        app.handle_agent_event(AgentEvent::ToolCallStarted {
            id: "call_1".into(),
            name: "write_file".into(),
            arguments: "{}".into(),
            summary: "写入文件 a.txt（3 字符）".into(),
            read_only: false,
        });
        app.handle_agent_event(AgentEvent::ApprovalRequested {
            request_id: "approval-1".into(),
            call_id: "call_1".into(),
            tool: "write_file".into(),
            summary: "写入文件 a.txt（3 字符）".into(),
        });
        let output = screen(&mut app, 100, 30);
        assert!(
            output.contains("正在检查文件"),
            "应显示流式文本：\n{output}"
        );
        assert!(output.contains("write_file"), "应显示工具名：\n{output}");
        assert!(output.contains("等待确认"), "应显示工具状态：\n{output}");
        assert!(output.contains("需要确认"), "应显示确认弹窗：\n{output}");
        assert!(output.contains("[y]"), "弹窗应包含快捷键提示：\n{output}");
        assert!(
            output.contains("openai/mock-model"),
            "状态栏应显示协议与模型：\n{output}"
        );
        assert!(output.contains("轮次 1"), "状态栏应显示轮次：\n{output}");
        assert!(
            output.contains("Token 入12 出34 共46/200000"),
            "状态栏应显示用量：\n{output}"
        );
        assert!(
            output.contains("目录 D:\\workspace\\demo"),
            "状态栏应显示工作目录：\n{output}"
        );
    }

    #[test]
    fn test_render_tool_result_collapses_and_expands() {
        let mut app = AppState::new(sample_status(), &[]);
        let content = format!("开头{}\n结尾标记", "x".repeat(150));
        app.handle_agent_event(AgentEvent::ToolCallStarted {
            id: "call_1".into(),
            name: "read_file".into(),
            arguments: "{}".into(),
            summary: "读取文件 big.txt".into(),
            read_only: true,
        });
        app.handle_agent_event(AgentEvent::ToolResult {
            id: "call_1".into(),
            name: "read_file".into(),
            content,
            is_error: false,
        });
        let collapsed = screen(&mut app, 80, 20);
        assert!(
            collapsed.contains("[完成]"),
            "应显示工具完成状态：\n{collapsed}"
        );
        assert!(
            collapsed.contains("开头"),
            "折叠时应显示结果预览：\n{collapsed}"
        );
        assert!(
            !collapsed.contains("结尾标记"),
            "折叠时不应显示末尾内容：\n{collapsed}"
        );
        app.expand_tools = true;
        let expanded = screen(&mut app, 80, 30);
        assert!(
            expanded.contains("结尾标记"),
            "展开时应显示完整结果：\n{expanded}"
        );
    }

    #[test]
    fn test_render_narrow_terminals_does_not_panic() {
        let mut app = AppState::new(sample_status(), &[]);
        app.input = "这是一段很长的中文输入内容，用于测试换行与光标定位。"
            .repeat(4)
            .chars()
            .collect();
        app.cursor = app.input.len();
        app.handle_agent_event(AgentEvent::ToolCallStarted {
            id: "call_1".into(),
            name: "run_shell".into(),
            arguments: "{}".into(),
            summary: "执行命令（超时 30 秒）：echo hello".into(),
            read_only: false,
        });
        app.handle_agent_event(AgentEvent::ApprovalRequested {
            request_id: "approval-1".into(),
            call_id: "call_1".into(),
            tool: "run_shell".into(),
            summary: "执行命令（超时 30 秒）：echo hello".into(),
        });
        for (width, height) in [(20, 8), (32, 10), (60, 6), (120, 40)] {
            let output = screen(&mut app, width, height);
            assert!(!output.is_empty());
        }
    }

    #[test]
    fn test_render_empty_state_shows_welcome_and_yolo_mode() {
        let mut status = sample_status();
        status.yolo = true;
        let mut app = AppState::new(status, &[]);
        let output = screen(&mut app, 100, 25);
        assert!(output.contains("欢迎使用 Qihive"));
        assert!(output.contains("[YOLO]"));
    }
}
