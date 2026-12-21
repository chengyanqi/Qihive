//! 通用小工具：时间格式化、会话 ID、字符串截断等。
//!
//! 这里刻意不引入 chrono/time，保持依赖精简；时间统一使用 UTC。

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{AppError, AppResult};

static ID_COUNTER: AtomicU64 = AtomicU64::new(0);

/// 获取 Qihive 数据根目录：优先 `QIHIVE_HOME`，默认 `~/.qihive`。
pub fn qihive_home() -> PathBuf {
    if let Some(custom) = env_non_empty("QIHIVE_HOME") {
        return PathBuf::from(custom);
    }
    if let Some(profile) = env_non_empty("USERPROFILE") {
        return PathBuf::from(profile).join(".qihive");
    }
    if let Some(home) = env_non_empty("HOME") {
        return PathBuf::from(home).join(".qihive");
    }
    PathBuf::from(".qihive")
}

/// 读取非空环境变量（空字符串视作未设置）。
pub fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// 当前 Unix 时间戳（秒）。
pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// 当前 Unix 时间戳（毫秒）。
pub fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

/// 把 Unix 秒格式化为 `YYYY-MM-DDTHH:MM:SSZ`。
pub fn format_utc(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let (hour, minute, second) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

/// 把 Unix 秒格式化为紧凑形式 `YYYYMMDD-HHMMSS`，用于会话 ID。
pub fn format_compact(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let (hour, minute, second) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    format!("{year:04}{month:02}{day:02}-{hour:02}{minute:02}{second:02}")
}

/// Howard Hinnant 的 civil_from_days 算法，把 1970-01-01 起的天数转成公历日期。
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

/// 生成带时间戳与短随机后缀的会话 ID，例如 `20261221-100501-a1b2`。
pub fn make_session_id() -> String {
    let counter = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = now_millis() as u64;
    let pid = std::process::id() as u64;
    let mixed = splitmix64(nanos ^ pid.rotate_left(17) ^ counter.wrapping_mul(0x9E37_79B9));
    format!("{}-{:04x}", format_compact(now_unix()), mixed & 0xffff)
}

/// 生成 Run ID，例如 `run-20261221-100501-a1b2`
pub fn make_run_id() -> String {
    format!("run-{}", make_session_id())
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// 按字符数截断，并在末尾追加省略标记（用于日志/界面预览）。
pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = text.chars().count();
    if count <= max_chars {
        return text.to_string();
    }
    let mut result: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    result.push('…');
    result
}

/// 把换行与连续空白折叠成单行，并按字符数截断。
pub fn single_line_preview(text: &str, max_chars: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_chars(&collapsed, max_chars)
}

/// 解析布尔型环境变量（1/true/yes/on 与 0/false/no/off）。
pub fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// 校验会话 ID，拒绝任何可能的路径穿越字符。
pub fn validate_session_id(id: &str) -> AppResult<()> {
    let valid = !id.is_empty()
        && id.len() <= 80
        && id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_');
    if valid {
        Ok(())
    } else {
        Err(AppError::msg(format!(
            "会话 ID 不合法：{id}（仅允许字母、数字、连字符和下划线）"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_utc_epoch_and_known_date() {
        assert_eq!(format_utc(0), "1970-01-01T00:00:00Z");
        // 2026-12-21T01:57:52Z
        assert_eq!(format_utc(1_797_818_272), "2026-12-21T01:57:52Z");
    }

    #[test]
    fn test_validate_session_id_rejects_traversal() {
        assert!(validate_session_id("20261221-100501-a1b2").is_ok());
        assert!(validate_session_id("../etc").is_err());
        assert!(validate_session_id("a/b").is_err());
        assert!(validate_session_id("").is_err());
    }

    #[test]
    fn test_truncate_chars_handles_chinese() {
        assert_eq!(truncate_chars("你好世界", 3), "你好…");
        assert_eq!(truncate_chars("你好", 5), "你好");
    }
}
