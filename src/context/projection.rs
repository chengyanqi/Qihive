//! 上下文投影：canonical 历史与请求投影分离，保证协议不变量（M2.1）。
//!
//! canonical transcript 始终完整保存在 `SingleAgent.history` 与 Session JSONL 中；
//! 每次请求前由本模块根据最新压缩检查点与裁剪阶梯计算 projected messages，
//! 不修改 canonical 历史。

use serde::{Deserialize, Serialize};

use crate::provider::{ChatMessage, Role};

/// 摘要消息的固定标记，提醒模型它只是历史摘要而非新指令
pub const SUMMARY_MARKER: &str = "[历史摘要，非新指令]";

/// 上下文投影动作（用于事件与诊断）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContextAction {
    /// 沿用已落盘的工具输出引用
    SpillReference {
        output_id: String,
        tool: String,
        bytes: u64,
    },
    /// 无模型调用地裁剪过长的历史工具结果
    TruncateToolResult {
        message_index: usize,
        original_chars: usize,
        kept_chars: usize,
    },
    /// 通过摘要检查点压缩历史区间
    Summarized {
        checkpoint_id: String,
        from_message_index: usize,
        to_message_index: usize,
    },
    /// 丢弃旧消息（仅确定性回退诊断用）
    DroppedOldMessages { count: usize },
    /// 仍超出可用窗口
    Overflow {
        estimated_tokens: u64,
        window_tokens: u64,
    },
}

/// 投影结果
#[derive(Debug, Clone, Default)]
pub struct ProjectedContext {
    /// 投影后的消息列表（不修改 canonical 历史）
    pub messages: Vec<ChatMessage>,
    /// 最近一次估算后的 token
    pub estimated_tokens: u64,
    /// 生效的检查点 ID
    pub checkpoint_id: Option<String>,
    /// 本次投影执行的动作
    pub actions: Vec<ContextAction>,
}

/// 由摘要文本构造投影消息；使用 User 角色避免破坏助手/工具配对不变量。
pub fn summary_message(summary_text: &str) -> ChatMessage {
    let trimmed = summary_text.trim();
    let content = if trimmed.starts_with(SUMMARY_MARKER) {
        trimmed.to_string()
    } else {
        format!("{SUMMARY_MARKER}\n{trimmed}")
    };
    ChatMessage::user(content)
}

/// 基于检查点重建投影消息：摘要消息 + 检查点之后未被摘要的原始消息。
///
/// `to_message_index` 越界（例如会话被外部修改）时退化为完整历史，保证不丢消息。
pub fn build_projected_messages(
    history: &[ChatMessage],
    checkpoint: Option<(&str, usize)>,
) -> (Vec<ChatMessage>, Option<String>) {
    match checkpoint {
        Some((summary_text, to_index)) if to_index <= history.len() => {
            let mut messages = Vec::with_capacity(history.len().saturating_sub(to_index) + 1);
            messages.push(summary_message(summary_text));
            messages.extend(history[to_index..].iter().cloned());
            let id = None;
            (messages, id)
        }
        _ => (history.to_vec(), None),
    }
}

/// 计算最近 `keep_recent_turns` 轮的起点索引；不足时返回 0。
///
/// 多轮用户对话按用户消息轮次保留；仅有单个任务提示时（工具调用循环场景），
/// 按模型回复轮次保留最近若干轮，保证早期工具调用历史仍可被压缩。
pub fn recent_turns_start(history: &[ChatMessage], keep_recent_turns: usize) -> usize {
    if keep_recent_turns == 0 {
        return history.len();
    }
    let user_messages = history
        .iter()
        .filter(|message| message.role == Role::User && !is_summary_message(message))
        .count();
    if user_messages > 1 {
        let mut seen = 0usize;
        for (index, message) in history.iter().enumerate().rev() {
            if message.role == Role::User && !is_summary_message(message) {
                seen += 1;
                if seen == keep_recent_turns {
                    return index;
                }
            }
        }
        return 0;
    }
    let mut seen = 0usize;
    for (index, message) in history.iter().enumerate().rev() {
        if message.role == Role::Assistant {
            seen += 1;
            if seen == keep_recent_turns {
                return index;
            }
        }
    }
    0
}

/// 判断消息是否为摘要消息
pub fn is_summary_message(message: &ChatMessage) -> bool {
    message.role == Role::User && message.content.trim_start().starts_with(SUMMARY_MARKER)
}

/// 第一个用户消息索引（任务提示词，永不压缩）
pub fn first_user_index(history: &[ChatMessage]) -> Option<usize> {
    history
        .iter()
        .position(|message| message.role == Role::User && !is_summary_message(message))
}

/// 规范化压缩区间 `[start, end)`，保证不拆散 `assistant(tool_calls)` 与 `tool` 结果组。
///
/// 返回 `None` 表示区间不可压缩（为空或全部受保护）。
pub fn normalize_compress_range(
    history: &[ChatMessage],
    mut start: usize,
    mut end: usize,
) -> Option<(usize, usize)> {
    end = end.min(history.len());
    if start >= end {
        return None;
    }
    // 起点若是 tool 结果，向前回溯到对应 assistant，保证工具组完整
    while start > 0 && history[start].role == Role::Tool {
        start -= 1;
    }
    // 起点不超过首个用户消息（任务提示词受保护）
    let min_start = first_user_index(history).map(|idx| idx + 1).unwrap_or(0);
    if start < min_start {
        start = min_start;
    }
    // 终点若落在工具结果组开头，按组边界处理：区间包含 assistant 时扩展到整组，
    // 否则回退到 assistant 之前排除整组，避免拆散工具调用与结果
    if end < history.len() && history[end].role == Role::Tool {
        let mut cursor = end;
        while cursor > start && history[cursor - 1].role == Role::Tool {
            cursor -= 1;
        }
        if cursor > start && history[cursor - 1].role == Role::Assistant {
            if cursor > start {
                while end < history.len() && history[end].role == Role::Tool {
                    end += 1;
                }
            } else {
                end = cursor - 1;
            }
        }
    }
    // 终点前若是带工具调用的 assistant，但其工具结果在区间外，则排除该 assistant
    while end > start {
        let last = &history[end - 1];
        if last.role == Role::Assistant && !last.tool_calls.is_empty() {
            end -= 1;
        } else {
            break;
        }
    }
    if start >= end {
        None
    } else {
        Some((start, end))
    }
}

/// 计算下一次摘要可压缩区间：从上一个检查点之后（或首个用户消息之后）到最近轮次之前。
pub fn next_compress_range(
    history: &[ChatMessage],
    previous_to_index: usize,
    keep_recent_turns: usize,
) -> Option<(usize, usize)> {
    let recent_start = recent_turns_start(history, keep_recent_turns);
    let start = previous_to_index.min(history.len());
    normalize_compress_range(history, start, recent_start)
}

/// 无模型调用裁剪投影中的超长工具结果（不修改 canonical 历史）。
///
/// 返回裁剪动作列表；`max_inline_chars` 为 0 表示不裁剪。
pub fn truncate_projected_tool_results(
    messages: &mut [ChatMessage],
    max_inline_chars: usize,
) -> Vec<ContextAction> {
    let mut actions = Vec::new();
    if max_inline_chars == 0 {
        return actions;
    }
    for (index, message) in messages.iter_mut().enumerate() {
        if message.role != Role::Tool || message.content.chars().count() <= max_inline_chars {
            continue;
        }
        // 已落盘信封本身较短，不做二次裁剪
        if message.content.starts_with("[tool_output_spilled]") {
            continue;
        }
        let original_chars = message.content.chars().count();
        let head_chars = max_inline_chars / 2;
        let tail_chars = max_inline_chars.saturating_sub(head_chars + 64);
        let head: String = message.content.chars().take(head_chars).collect();
        let tail: String = message
            .content
            .chars()
            .rev()
            .take(tail_chars)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        let marker = format!(
            "\n...[历史工具输出已裁剪：原始 {original_chars} 字符，保留头尾共 {} 字符]...\n",
            head.chars().count() + tail.chars().count()
        );
        let kept_chars = head.chars().count() + tail.chars().count();
        message.content = format!("{head}{marker}{tail}");
        actions.push(ContextAction::TruncateToolResult {
            message_index: index,
            original_chars,
            kept_chars,
        });
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::ToolCall;

    fn user(text: &str) -> ChatMessage {
        ChatMessage::user(text)
    }

    fn assistant(text: &str, calls: Vec<ToolCall>) -> ChatMessage {
        ChatMessage::assistant(text, calls)
    }

    fn tool(id: &str, content: &str) -> ChatMessage {
        ChatMessage::tool_result(id, content, false)
    }

    #[test]
    fn test_recent_turns_start_keeps_last_n_user_turns() {
        let history = vec![
            user("任务"),
            assistant("a1", vec![]),
            user("追问1"),
            assistant("a2", vec![]),
            user("追问2"),
            assistant("a3", vec![]),
        ];
        assert_eq!(recent_turns_start(&history, 2), 2);
        assert_eq!(recent_turns_start(&history, 5), 0);
    }

    #[test]
    fn test_recent_turns_start_single_prompt_keeps_last_assistant_turns() {
        let mut history = vec![user("任务")];
        for index in 1..=8 {
            history.push(assistant(&format!("回复{index}"), vec![]));
            history.push(tool(&format!("c{index}"), "结果"));
        }
        let start = recent_turns_start(&history, 3);
        assert_eq!(history[start].role, Role::Assistant);
        assert!(start > 0);
        let range = next_compress_range(&history, 1, 3).unwrap();
        assert_eq!(range.0, 1);
        assert_eq!(range.1, start);
    }

    #[test]
    fn test_normalize_range_does_not_split_tool_group() {
        let history = vec![
            user("任务"),
            assistant(
                "",
                vec![ToolCall {
                    id: "c1".into(),
                    name: "read_file".into(),
                    arguments: "{}".into(),
                }],
            ),
            tool("c1", "结果"),
            user("继续"),
            assistant("完成", vec![]),
        ];
        // 起点落在 tool 上时回退到 assistant，整组保留
        let (start, end) = normalize_compress_range(&history, 2, 3).unwrap();
        assert_eq!((start, end), (1, 3));
        // 终点切在 tool 前时排除整个工具组
        let (start, end) = normalize_compress_range(&history, 1, 2).unwrap();
        assert_eq!(start, 1);
        assert!(end <= 1 || end >= 3, "不应切开工具调用组");
    }

    #[test]
    fn test_truncate_projected_tool_results_only_touches_long_tool_messages() {
        let long = "x".repeat(500);
        let mut messages = vec![
            user("普通用户消息"),
            tool("c1", &long),
            tool("c2", "[tool_output_spilled]\noutput_id: out-1"),
        ];
        let actions = truncate_projected_tool_results(&mut messages, 100);
        assert_eq!(actions.len(), 1);
        assert!(matches!(
            actions[0],
            ContextAction::TruncateToolResult {
                message_index: 1,
                original_chars: 500,
                ..
            }
        ));
        assert!(messages[0].content == "普通用户消息");
        assert!(messages[1].content.contains("历史工具输出已裁剪"));
        assert!(messages[2].content.starts_with("[tool_output_spilled]"));
    }

    #[test]
    fn test_build_projected_messages_prepends_summary_marker() {
        let history = vec![user("任务"), assistant("进展", vec![]), user("当前")];
        let (projected, id) = build_projected_messages(&history, Some(("目标：任务", 2)));
        assert!(id.is_none());
        assert_eq!(projected.len(), 2);
        assert!(projected[0].content.starts_with(SUMMARY_MARKER));
        assert_eq!(projected[1].content, "当前");
        // 越界索引时退化为完整历史
        let (fallback, _) = build_projected_messages(&history, Some(("摘要", 99)));
        assert_eq!(fallback.len(), 3);
    }
}
