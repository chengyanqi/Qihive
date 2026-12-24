//! 敏感信息脱敏工具（M2.0 基础）。
//!
//! 用于审计日志、事件摘要、落盘输出与记忆内容；作为纵深防御，不保证覆盖所有自定义格式。

use std::sync::OnceLock;

use regex::Regex;

/// 脱敏工具命名空间
pub struct Redactor;

impl Redactor {
    /// 对文本执行脱敏
    pub fn redact(text: &str) -> String {
        redact_text(text)
    }
}

/// 对文本执行脱敏：替换常见密钥、Bearer Token、URL 凭据、PEM 私钥与环境变量赋值
pub fn redact_text(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let mut output = text.to_string();
    // PEM 私钥块（先处理，避免内部内容被其他规则部分替换）
    output = pem_regex().replace_all(&output, "[REDACTED]").into_owned();
    output = bearer_regex()
        .replace_all(&output, "Bearer [REDACTED]")
        .into_owned();
    output = url_credentials_regex()
        .replace_all(&output, "${1}[REDACTED]@")
        .into_owned();
    output = api_key_regex()
        .replace_all(&output, "[REDACTED]")
        .into_owned();
    output = github_token_regex()
        .replace_all(&output, "[REDACTED]")
        .into_owned();
    output = env_assignment_regex()
        .replace_all(&output, "${1}[REDACTED]")
        .into_owned();
    output = json_secret_regex()
        .replace_all(&output, "${1}[REDACTED]")
        .into_owned();
    output
}

fn pem_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
        )
        .expect("PEM 脱敏正则应合法")
    })
}

fn bearer_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}").expect("Bearer 脱敏正则应合法")
    })
}

fn url_credentials_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]+):([^/\s@]+)@")
            .expect("URL 凭据脱敏正则应合法")
    })
}

fn api_key_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\bsk-[A-Za-z0-9_-]{8,}").expect("API Key 脱敏正则应合法"))
}

fn github_token_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\b(?:gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{20,})")
            .expect("GitHub Token 脱敏正则应合法")
    })
}

fn env_assignment_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?im)^(\s*(?:export\s+)?[A-Za-z0-9_]*(?:KEY|TOKEN|SECRET|PASSWORD|PASSWD)[A-Za-z0-9_]*\s*=\s*)([^\s#]+)",
        )
        .expect("环境变量脱敏正则应合法")
    })
}

fn json_secret_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"(?i)("?(?:api[_-]?key|token|secret|password|passwd)"?\s*[:=]\s*"?)([^"\s,}]+)"#,
        )
        .expect("JSON 密钥脱敏正则应合法")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redact_common_secret_patterns() {
        let text = "OPENAI_API_KEY=sk-1234567890abcdef\nAuthorization: Bearer abcdefghijklmnop\nurl=https://user:pass@example.com/x";
        let redacted = redact_text(text);
        assert!(!redacted.contains("sk-1234567890abcdef"));
        assert!(!redacted.contains("abcdefghijklmnop"));
        assert!(!redacted.contains("user:pass@"));
        assert!(redacted.contains("[REDACTED]"));
        assert!(redacted.contains("https://[REDACTED]@example.com/x"));
    }

    #[test]
    fn test_redact_github_token_pem_and_json_fields() {
        let pem =
            "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\n-----END RSA PRIVATE KEY-----";
        let text = format!(
            "token=ghp_1234567890abcdefghijklmnop\npem={pem}\n{{\"api_key\":\"secret-value\",\"ok\":1}}"
        );
        let redacted = redact_text(&text);
        assert!(!redacted.contains("ghp_1234567890abcdefghijklmnop"));
        assert!(!redacted.contains("MIIEowIBAAKCAQEA"));
        assert!(!redacted.contains("secret-value"));
        assert!(redacted.contains("\"ok\":1"));
    }

    #[test]
    fn test_redact_keeps_normal_command_unchanged() {
        let command = "cargo test --all-targets";
        assert_eq!(redact_text(command), command);
        assert_eq!(redact_text(""), "");
    }
}
