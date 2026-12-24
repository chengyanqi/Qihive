//! 模型路由骨架（M2.0 仅定义基础类型与默认配置，复杂度评分、降级链与熔断在 M2.3 实现）。

use serde::{Deserialize, Serialize};

/// 路由模式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RouterMode {
    /// 默认：沿用 M1.5 角色模型（--model / --planner-model / --verifier-model）
    #[default]
    Fixed,
    /// 按任务复杂度与预算压力在 cheap / standard / strong 档位间选择（M2.3）
    Tiered,
}

impl RouterMode {
    /// 配置/报告中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Tiered => "tiered",
        }
    }

    /// 从字符串解析（不区分大小写）
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "fixed" => Some(Self::Fixed),
            "tiered" => Some(Self::Tiered),
            _ => None,
        }
    }
}

/// 默认流式空闲超时（秒）：服务端建立连接后长时间不发送数据时触发错误
pub const DEFAULT_STREAM_IDLE_TIMEOUT_SECS: u64 = 90;

/// Provider 传输运行配置（M2.0）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderRuntimeOptions {
    /// 流式读取空闲超时；None 表示关闭
    pub stream_idle_timeout: Option<std::time::Duration>,
    /// 是否启用 Prompt 缓存（Anthropic 显式 `cache_control`）
    pub prompt_cache: bool,
}

impl Default for ProviderRuntimeOptions {
    fn default() -> Self {
        Self {
            stream_idle_timeout: Some(std::time::Duration::from_secs(
                DEFAULT_STREAM_IDLE_TIMEOUT_SECS,
            )),
            prompt_cache: false,
        }
    }
}

impl ProviderRuntimeOptions {
    /// 由秒数构造（0 表示关闭）
    pub fn from_idle_timeout_secs(secs: u64) -> Self {
        Self {
            stream_idle_timeout: if secs == 0 {
                None
            } else {
                Some(std::time::Duration::from_secs(secs))
            },
            prompt_cache: false,
        }
    }

    /// 设置是否启用 Prompt 缓存
    pub fn with_prompt_cache(mut self, prompt_cache: bool) -> Self {
        self.prompt_cache = prompt_cache;
        self
    }
}
