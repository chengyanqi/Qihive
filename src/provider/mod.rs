//! Provider 抽象层：屏蔽 OpenAI 兼容协议与 Anthropic Messages API 的差异，
//! 向 Agent 循环输出统一的 `StreamEvent` 流。

pub mod anthropic;
pub mod openai;
pub mod routing;
pub mod sse;
pub mod transport;
pub mod types;

pub use routing::{ProviderRuntimeOptions, RouterMode, DEFAULT_STREAM_IDLE_TIMEOUT_SECS};
pub use types::{
    ChatMessage, ChatRequest, ModelErrorClass, ProviderKind, Role, StreamEvent, ToolCall,
    ToolChoice, ToolDefinition, Usage,
};

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::Stream;
use reqwest::Client;

/// 统一的流式事件流类型
pub type ProviderStream = Pin<Box<dyn Stream<Item = StreamEvent> + Send>>;

/// 模型服务 Provider 抽象。
///
/// M1 若需要多模型路由、重试中间件或请求日志，可在此 trait 之上再包一层装饰器。
pub trait Provider: Send + Sync {
    /// 协议类型
    fn kind(&self) -> ProviderKind;

    /// 当前使用的模型名
    fn model(&self) -> &str;

    /// 发起一次流式对话请求。错误通过 `StreamEvent::Error` 返回，不 panic。
    fn stream_chat(&self, request: ChatRequest) -> ProviderStream;
}

/// 构建共享的 HTTP 客户端（仅设置连接超时，不限制流式读取总时长）。
pub fn build_http_client() -> Result<Client, String> {
    Client::builder()
        .connect_timeout(Duration::from_secs(20))
        .build()
        .map_err(|err| format!("初始化 HTTP 客户端失败：{err}"))
}

/// 按协议类型创建 Provider 实例（默认传输选项：流式空闲超时 90 秒）
pub fn create_provider(
    client: Client,
    kind: ProviderKind,
    base_url: &str,
    api_key: &str,
    model: &str,
) -> Arc<dyn Provider> {
    create_provider_with_options(
        client,
        kind,
        base_url,
        api_key,
        model,
        ProviderRuntimeOptions::default(),
    )
}

/// 按协议类型创建带传输选项的 Provider 实例
pub fn create_provider_with_options(
    client: Client,
    kind: ProviderKind,
    base_url: &str,
    api_key: &str,
    model: &str,
    options: ProviderRuntimeOptions,
) -> Arc<dyn Provider> {
    match kind {
        ProviderKind::OpenAi => Arc::new(
            openai::OpenAiProvider::new(client, base_url, api_key, model)
                .with_stream_idle_timeout(options.stream_idle_timeout),
        ),
        ProviderKind::Anthropic => Arc::new(
            anthropic::AnthropicProvider::new(client, base_url, api_key, model)
                .with_stream_idle_timeout(options.stream_idle_timeout)
                .with_prompt_cache(options.prompt_cache),
        ),
    }
}
