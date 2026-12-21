//! TUI 文本排版辅助：按终端显示宽度换行（兼容中文宽字符）与输入框光标定位。

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// 计算字符在终端中的显示宽度（Tab 按 4 个空格处理）
fn char_width(ch: char) -> usize {
    match ch {
        '\t' => 4,
        '\r' => 0,
        _ => UnicodeWidthChar::width(ch).unwrap_or(0),
    }
}

/// 字符串的终端显示宽度
pub fn display_width(text: &str) -> usize {
    UnicodeWidthStr::width(text)
}

/// 按显示宽度对文本换行，保留显式换行符产生的空行。
pub fn wrap_text(text: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    if text.is_empty() {
        return vec![String::new()];
    }
    let mut lines = Vec::new();
    for paragraph in text.split('\n') {
        if paragraph.is_empty() {
            lines.push(String::new());
            continue;
        }
        wrap_paragraph(paragraph, width, &mut lines);
    }
    lines
}

fn wrap_paragraph(paragraph: &str, width: usize, lines: &mut Vec<String>) {
    let mut current = String::new();
    let mut current_width = 0usize;
    for ch in paragraph.chars() {
        if ch == '\r' {
            continue;
        }
        if ch == '\t' {
            let spaces = 4 - (current_width % 4);
            for _ in 0..spaces {
                if current_width > 0 && current_width + 1 > width {
                    lines.push(std::mem::take(&mut current));
                    current_width = 0;
                }
                current.push(' ');
                current_width += 1;
            }
            continue;
        }
        let w = char_width(ch);
        if current_width > 0 && current_width + w > width {
            lines.push(std::mem::take(&mut current));
            current_width = 0;
        }
        current.push(ch);
        current_width += w;
    }
    lines.push(current);
}

/// 输入框的排版结果
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputLayout {
    /// 每个可视行（按显示宽度换行后的文本）
    pub lines: Vec<String>,
    /// 光标所在的可视行索引
    pub cursor_line: usize,
    /// 光标在可视行内的显示列
    pub cursor_col: usize,
}

/// 计算多行输入框的换行结果与光标位置（输入内容用 `Vec<char>` 表示）
pub fn layout_input(chars: &[char], cursor: usize, width: usize) -> InputLayout {
    let width = width.max(1);
    let cursor = cursor.min(chars.len());
    let mut lines: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut current_width = 0usize;
    let mut line_index = 0usize;
    let mut cursor_line = 0usize;
    let mut cursor_col = 0usize;
    if cursor == 0 {
        cursor_line = 0;
        cursor_col = 0;
    }
    for (index, ch) in chars.iter().enumerate() {
        if *ch == '\r' {
            continue;
        }
        if *ch == '\n' {
            lines.push(std::mem::take(&mut current));
            current_width = 0;
            line_index += 1;
            if cursor == index + 1 {
                cursor_line = line_index;
                cursor_col = 0;
            }
            continue;
        }
        let w = char_width(*ch);
        if current_width > 0 && current_width + w > width {
            lines.push(std::mem::take(&mut current));
            current_width = 0;
            line_index += 1;
            if cursor == index {
                cursor_line = line_index;
                cursor_col = 0;
            }
        }
        current.push(*ch);
        current_width += w;
        if cursor == index + 1 {
            cursor_line = line_index;
            cursor_col = current_width.min(width);
        }
    }
    lines.push(current);
    InputLayout {
        lines,
        cursor_line,
        cursor_col: cursor_col.min(width),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wrap_text_handles_chinese_display_width() {
        // 每个中文字符宽度为 2，宽度 5 时一行最多放 2 个中文字符
        let lines = wrap_text("你好世界", 5);
        assert_eq!(lines, vec!["你好", "世界"]);
        let lines = wrap_text("ab\n\ncd", 10);
        assert_eq!(lines, vec!["ab", "", "cd"]);
    }

    #[test]
    fn test_wrap_text_keeps_ascii_words_splitting_by_char() {
        let lines = wrap_text("abcdef", 4);
        assert_eq!(lines, vec!["abcd", "ef"]);
        assert_eq!(wrap_text("", 10), vec![""]);
    }

    #[test]
    fn test_layout_input_cursor_positions_with_newline_and_wrap() {
        let chars: Vec<char> = "你好\nabc".chars().collect();
        let layout = layout_input(&chars, 5, 4);
        // "你好" 宽 4 占第一行；换行后 "abc" 占第二行，光标在第二行第 2 列（a、b 之后）
        assert_eq!(layout.lines, vec!["你好", "abc"]);
        assert_eq!(layout.cursor_line, 1);
        assert_eq!(layout.cursor_col, 2);

        let layout = layout_input(&chars, 2, 4);
        assert_eq!(layout.cursor_line, 0);
        assert_eq!(layout.cursor_col, 4);

        let layout = layout_input(&chars, 3, 4);
        assert_eq!(layout.cursor_line, 1);
        assert_eq!(layout.cursor_col, 0);

        let layout = layout_input(&[], 0, 10);
        assert_eq!(layout.lines, vec![""]);
        assert_eq!(layout.cursor_col, 0);
    }

    #[test]
    fn test_layout_input_wraps_long_line_and_tracks_cursor() {
        let chars: Vec<char> = "abcdef".chars().collect();
        let layout = layout_input(&chars, 6, 4);
        assert_eq!(layout.lines, vec!["abcd", "ef"]);
        assert_eq!(layout.cursor_line, 1);
        assert_eq!(layout.cursor_col, 2);
    }
}
