//! 基于 reqwest 的通用 SSE 流式传输层。
//!
//! 职责：
//! 1. 构造 HTTP 请求并检查状态码；
//! 2. 对网络错误、429/408/5xx 自动重试一次；
//! 3. 边收边解析：字节流 → `SseParser` → 各协议解码器 → 统一 `StreamEvent`；
//! 4. 对连接失败、非 200、流中断给出清晰的中文错误提示。
//!
//! 注意：重试只在“尚未向调用方输出任何内容事件”时进行，避免重复文本。

use std::time::Duration;

use async_stream::stream;
use futures_util::StreamExt;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use tokio::time::sleep;

use super::routing::DEFAULT_STREAM_IDLE_TIMEOUT_SECS;
use super::sse::{SseFrame, SseParser};
use super::types::{ModelErrorClass, StreamEvent};
use super::ProviderStream;
use crate::util::single_line_preview;

/// 各协议解码器需要实现的帧处理接口
pub trait SseDecoder: Send {
    /// 处理一个完整 SSE 帧，产出零个或多个统一事件
    fn handle_frame(&mut self, frame: &SseFrame) -> Vec<StreamEvent>;

    /// 流结束时收尾（补发工具调用完成、用量、Done 等）
    fn finish(&mut self) -> Vec<StreamEvent>;
}

/// 一次 SSE 请求的传输配置
#[derive(Clone)]
pub struct TransportConfig {
    /// 用于错误提示的协议名称，例如 "OpenAI 兼容接口"
    pub label: &'static str,
    /// 完整请求地址
    pub url: String,
    /// 额外的 HTTP 请求头（如鉴权头）
    pub headers: Vec<(String, String)>,
    /// JSON 请求体
    pub body: Value,
    /// 最多尝试次数（默认 2 = 首次 + 重试一次）
    pub max_attempts: usize,
    /// 重试前等待时间
    pub retry_delay: Duration,
    /// 流式读取空闲超时（M2.0；None 表示关闭）
    pub stream_idle_timeout: Option<Duration>,
}

impl TransportConfig {
    /// 使用默认重试策略（最多尝试 2 次，间隔 250ms）创建配置
    pub fn new(
        label: &'static str,
        url: String,
        headers: Vec<(String, String)>,
        body: Value,
    ) -> Self {
        Self {
            label,
            url,
            headers,
            body,
            max_attempts: 2,
            retry_delay: Duration::from_millis(250),
            stream_idle_timeout: Some(Duration::from_secs(DEFAULT_STREAM_IDLE_TIMEOUT_SECS)),
        }
    }
}

/// 发起带一次自动重试的 SSE 流式请求，事件会随网络到达实时产出。
pub fn stream_sse<D, F>(client: Client, config: TransportConfig, make_decoder: F) -> ProviderStream
where
    D: SseDecoder + 'static,
    F: Fn() -> D + Send + 'static,
{
    Box::pin(stream! {
        let cfg = config;
        let max_attempts = cfg.max_attempts.max(1);
        let mut attempt = 1usize;
        while attempt <= max_attempts {
            let response = match send_once(&client, &cfg).await {
                Ok(response) => response,
                Err(failure) => {
                    if failure.retryable && attempt < max_attempts {
                        attempt += 1;
                        sleep(cfg.retry_delay).await;
                        continue;
                    }
                    yield StreamEvent::Error {
                        message: append_retry_note(failure.message, attempt),
                        retryable: failure.retryable,
                        error_class: Some(failure.error_class),
                    };
                    return;
                }
            };
            let mut decoder = make_decoder();
            let mut parser = SseParser::new();
            let mut body = response.bytes_stream();
            let mut emitted_content = false;
            let mut interrupted: Option<String> = None;
            let mut idle_timed_out = false;

            loop {
                let next = match cfg.stream_idle_timeout {
                    Some(limit) => match tokio::time::timeout(limit, body.next()).await {
                        Ok(item) => item,
                        Err(_) => {
                            idle_timed_out = true;
                            break;
                        }
                    },
                    None => body.next().await,
                };
                let Some(chunk) = next else {
                    break;
                };
                match chunk {
                    Ok(bytes) => {
                        for frame in parser.push(&bytes) {
                            for event in decoder.handle_frame(&frame) {
                                if event.is_content() {
                                    emitted_content = true;
                                }
                                yield event;
                            }
                        }
                    }
                    Err(err) => {
                        interrupted = Some(err.to_string());
                        break;
                    }
                }
            }

            if idle_timed_out {
                if !emitted_content && attempt < max_attempts {
                    attempt += 1;
                    sleep(cfg.retry_delay).await;
                    continue;
                }
                yield StreamEvent::Error {
                    message: build_stream_idle_timeout_message(
                        cfg.label,
                        cfg.stream_idle_timeout.unwrap_or_default(),
                        emitted_content,
                    ),
                    retryable: true,
                    error_class: Some(ModelErrorClass::StreamIdleTimeout),
                };
                return;
            }

            if let Some(error_text) = interrupted {
                if !emitted_content && attempt < max_attempts {
                    attempt += 1;
                    sleep(cfg.retry_delay).await;
                    continue;
                }
                let error_class = if error_text.to_ascii_lowercase().contains("timed out") {
                    ModelErrorClass::Timeout
                } else {
                    ModelErrorClass::Network
                };
                yield StreamEvent::Error {
                    message: build_stream_interrupt_message(
                        cfg.label,
                        &error_text,
                        emitted_content,
                        attempt,
                    ),
                    retryable: true,
                    error_class: Some(error_class),
                };
                return;
            }

            for frame in parser.finish() {
                for event in decoder.handle_frame(&frame) {
                    yield event;
                }
            }
            for event in decoder.finish() {
                yield event;
            }
            return;
        }
    })
}

/// 连接阶段失败的统一描述
struct SendFailure {
    message: String,
    retryable: bool,
    error_class: ModelErrorClass,
}

/// 发送单次请求；非 2xx 状态和网络错误都转换成中文错误。
async fn send_once(
    client: &Client,
    cfg: &TransportConfig,
) -> Result<reqwest::Response, SendFailure> {
    let mut builder = client
        .post(&cfg.url)
        .header("content-type", "application/json")
        .header("accept", "text/event-stream");
    for (name, value) in &cfg.headers {
        builder = builder.header(name.as_str(), value.as_str());
    }
    match builder.json(&cfg.body).send().await {
        Ok(response) if response.status().is_success() => Ok(response),
        Ok(response) => {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            let error_class = ModelErrorClass::classify_status(status.as_u16(), &body);
            Err(SendFailure {
                message: build_http_error(cfg.label, &cfg.url, status, &body),
                retryable: is_retryable_status(status),
                error_class,
            })
        }
        Err(err) => {
            let error_class = if err.is_timeout() {
                ModelErrorClass::Timeout
            } else {
                ModelErrorClass::Network
            };
            Err(SendFailure {
                message: format!(
                    "无法连接{}（{url}）：{detail}。可能原因：网络不通、代理配置异常或 --base-url 不正确。",
                    cfg.label,
                    url = cfg.url,
                    detail = err
                ),
                retryable: true,
                error_class,
            })
        }
    }
}

/// 429/408/5xx 视为可重试
fn is_retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
}

/// 在最终失败信息后补充重试次数说明
fn append_retry_note(message: String, attempt: usize) -> String {
    if attempt > 1 {
        format!("{message}（已自动重试 {} 次仍失败）", attempt - 1)
    } else {
        message
    }
}

/// 把非 2xx 响应转换成清晰的中文提示
pub fn build_http_error(label: &str, url: &str, status: StatusCode, body: &str) -> String {
    let code = status.as_u16();
    let snippet = single_line_preview(body, 300);
    let detail = if snippet.is_empty() {
        "（响应体为空）".to_string()
    } else {
        snippet
    };
    let hint = match code {
        401 | 403 => {
            "鉴权失败：请检查 --api-key、环境变量 QIHIVE_API_KEY 或配置文件中的 api_key 是否正确。"
        }
        404 => "接口地址不存在：请检查 --base-url 是否为服务根地址（默认已包含 /v1）。",
        408 | 429 => "请求超时或被限流：请稍后重试，或检查账户额度与并发限制。",
        400 | 422 => "请求参数被拒绝：请检查模型名、工具定义或上下文长度是否符合服务要求。",
        500..=599 => "模型服务暂时不可用：请稍后重试或联系服务提供方。",
        _ => "接口返回了异常状态码。",
    };
    format!("{label}返回 HTTP {code}：{hint} 请求地址：{url}。服务端返回：{detail}")
}

/// 构造流式空闲超时提示
fn build_stream_idle_timeout_message(
    label: &str,
    timeout: Duration,
    emitted_content: bool,
) -> String {
    let secs = timeout.as_secs();
    if emitted_content {
        format!(
            "{label}响应流空闲超时（{secs} 秒未收到新数据）：已显示收到的部分内容，为避免重复未自动重试。"
        )
    } else {
        format!("{label}响应流空闲超时（{secs} 秒未收到新数据），请检查网络或服务端状态。")
    }
}

/// 构造流中断提示
fn build_stream_interrupt_message(
    label: &str,
    error: &str,
    emitted_content: bool,
    attempt: usize,
) -> String {
    if emitted_content {
        format!("{label}响应流在输出过程中中断：{error}。已显示收到的部分内容，为避免重复未自动重试，请重新发送。")
    } else if attempt > 1 {
        format!(
            "{label}响应流中断：{error}。已自动重试 {} 次仍失败，请检查网络或服务端状态。",
            attempt - 1
        )
    } else {
        format!("{label}响应流中断：{error}。")
    }
}
