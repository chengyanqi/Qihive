//! Server-Sent Events（SSE）字节流解析器。
//!
//! 不依赖第三方 SSE crate：按行缓冲字节、识别 `event:` / `data:` / 注释与空行分帧，
//! 能正确处理 TCP 拆包（包括拆在 CRLF 或多字节 UTF-8 字符中间）与单包多事件。

/// 一帧完整的 SSE 事件
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseFrame {
    /// `event:` 字段（若存在）
    pub event: Option<String>,
    /// 多行 `data:` 以换行拼接后的内容
    pub data: String,
}

/// 增量式 SSE 解析器
#[derive(Debug, Default)]
pub struct SseParser {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    event: Option<String>,
    started: bool,
}

impl SseParser {
    /// 创建空解析器
    pub fn new() -> Self {
        Self::default()
    }

    /// 喂入一段字节，返回本次新产生的完整事件。
    pub fn push(&mut self, chunk: &[u8]) -> Vec<SseFrame> {
        let mut frames = Vec::new();
        if !self.started && !chunk.is_empty() {
            self.started = true;
            // 去掉可能存在的 UTF-8 BOM
            if chunk.starts_with(&[0xEF, 0xBB, 0xBF]) {
                self.buffer.extend_from_slice(&chunk[3..]);
            } else {
                self.buffer.extend_from_slice(chunk);
            }
        } else {
            self.buffer.extend_from_slice(chunk);
        }
        while let Some(pos) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let mut line_bytes: Vec<u8> = self.buffer.drain(..=pos).collect();
            line_bytes.pop(); // 去掉 '\n'
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes).into_owned();
            self.process_line(&line, &mut frames);
        }
        frames
    }

    /// 流结束时调用：处理末尾没有换行符的残余行，并派发未结束的事件。
    pub fn finish(&mut self) -> Vec<SseFrame> {
        let mut frames = Vec::new();
        if !self.buffer.is_empty() {
            let mut line_bytes = std::mem::take(&mut self.buffer);
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes).into_owned();
            self.process_line(&line, &mut frames);
        }
        self.dispatch(&mut frames);
        frames
    }

    fn process_line(&mut self, line: &str, frames: &mut Vec<SseFrame>) {
        if line.is_empty() {
            self.dispatch(frames);
            return;
        }
        if line.starts_with(':') {
            // SSE 注释/心跳行
            return;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match field {
            "event" => self.event = Some(value.to_string()),
            "data" => self.data_lines.push(value.to_string()),
            _ => {}
        }
    }

    fn dispatch(&mut self, frames: &mut Vec<SseFrame>) {
        let data_lines = std::mem::take(&mut self.data_lines);
        let event = self.event.take();
        if data_lines.is_empty() && event.is_none() {
            return;
        }
        frames.push(SseFrame {
            event,
            data: data_lines.join("\n"),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(event: Option<&str>, data: &str) -> SseFrame {
        SseFrame {
            event: event.map(str::to_string),
            data: data.to_string(),
        }
    }

    #[test]
    fn test_sse_parser_multiple_events_in_one_chunk() {
        let mut parser = SseParser::new();
        let frames = parser.push(b"data: {\"a\":1}\n\ndata: {\"b\":2}\n\n");
        assert_eq!(
            frames,
            vec![frame(None, "{\"a\":1}"), frame(None, "{\"b\":2}")]
        );
    }

    #[test]
    fn test_sse_parser_split_across_chunks_with_crlf() {
        let mut parser = SseParser::new();
        let mut frames = Vec::new();
        frames.extend(parser.push(b"event: message_st"));
        frames.extend(parser.push(b"art\r"));
        frames.extend(parser.push(b"\ndata: {\"type\":\"mess"));
        frames.extend(parser.push(b"age_start\"}\r\n\r\n"));
        assert_eq!(
            frames,
            vec![frame(Some("message_start"), "{\"type\":\"message_start\"}")]
        );
    }

    #[test]
    fn test_sse_parser_multibyte_utf8_split_inside_character() {
        let mut parser = SseParser::new();
        let payload = "data: {\"text\":\"你好\"}\n\n".as_bytes();
        // 故意在多字节字符内部拆包
        let split = payload.len() - 8;
        let mut frames = parser.push(&payload[..split]);
        assert!(frames.is_empty());
        frames.extend(parser.push(&payload[split..]));
        assert_eq!(frames, vec![frame(None, "{\"text\":\"你好\"}")]);
    }

    #[test]
    fn test_sse_parser_comments_multiline_data_and_finish() {
        let mut parser = SseParser::new();
        let mut frames = parser.push(b": keep-alive\n\nevent: error\ndata: line1\ndata: line2");
        assert!(frames.is_empty());
        frames.extend(parser.finish());
        assert_eq!(frames, vec![frame(Some("error"), "line1\nline2")]);
    }
}
