//! 模型档案与配置解析（M2.0 基础；TokenEstimator 与校准在 M2.1 实现）。
//!
//! 价格字段使用「每百万 token 的微美元」整数，避免浮点累计误差：
//! - TOML 整数直接视为微美元（如 `400000` 表示 0.40 USD / 百万 token）；
//! - TOML 十进制字符串视为 USD（如 `"0.40"` 解析为 `400000` 微美元）。

use std::collections::HashMap;
use std::fmt;

use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize};

use crate::error::{AppError, AppResult};
use crate::provider::ProviderKind;

/// 模型档位（M2.3 路由使用）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ModelTier {
    Cheap,
    #[default]
    Standard,
    Strong,
}

impl ModelTier {
    /// 配置/报告中的名称
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cheap => "cheap",
            Self::Standard => "standard",
            Self::Strong => "strong",
        }
    }

    /// 从字符串解析（不区分大小写）
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "cheap" => Some(Self::Cheap),
            "standard" => Some(Self::Standard),
            "strong" => Some(Self::Strong),
            _ => None,
        }
    }
}

impl fmt::Display for ModelTier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// 模型能力与价格档案（内置默认 + `[models.<name>]` 覆盖）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelProfile {
    pub id: String,
    pub provider: ProviderKind,
    pub base_url: Option<String>,
    pub api_key_env: Option<String>,
    pub context_window: u32,
    pub max_output_tokens: u32,
    pub supports_tools: bool,
    pub supports_tool_choice: bool,
    pub supports_prompt_cache: bool,
    pub input_price_micros_per_mtok: Option<u64>,
    pub cached_input_price_micros_per_mtok: Option<u64>,
    pub output_price_micros_per_mtok: Option<u64>,
    pub max_concurrency: Option<u32>,
    pub rpm: Option<u32>,
    pub tpm: Option<u64>,
    pub tier: ModelTier,
}

/// 根据模型名与协议生成默认档案（未知模型使用保守默认值）
pub fn default_model_profile(id: &str, provider: ProviderKind) -> ModelProfile {
    let lower = id.to_ascii_lowercase();
    let (context_window, max_output_tokens, supports_prompt_cache, tier) =
        if lower.starts_with("claude") {
            (200_000, 8_192, true, ModelTier::Strong)
        } else if lower.starts_with("gpt") {
            (128_000, 16_384, true, ModelTier::Standard)
        } else {
            (128_000, 8_192, false, ModelTier::Standard)
        };
    ModelProfile {
        id: id.to_string(),
        provider,
        base_url: None,
        api_key_env: None,
        context_window,
        max_output_tokens,
        supports_tools: true,
        supports_tool_choice: true,
        supports_prompt_cache,
        input_price_micros_per_mtok: None,
        cached_input_price_micros_per_mtok: None,
        output_price_micros_per_mtok: None,
        max_concurrency: None,
        rpm: None,
        tpm: None,
        tier,
    }
}

/// `[models.<name>]` 配置段（所有字段可选）
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelProfileConfig {
    pub provider: Option<ProviderKind>,
    pub base_url: Option<String>,
    pub api_key_env: Option<String>,
    pub context_window: Option<u32>,
    pub max_output_tokens: Option<u32>,
    pub supports_tools: Option<bool>,
    pub supports_tool_choice: Option<bool>,
    pub supports_prompt_cache: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_price")]
    pub input_price_micros_per_mtok: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_price")]
    pub cached_input_price_micros_per_mtok: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_price")]
    pub output_price_micros_per_mtok: Option<u64>,
    pub max_concurrency: Option<u32>,
    pub rpm: Option<u32>,
    pub tpm: Option<u64>,
    pub tier: Option<ModelTier>,
}

impl ModelProfileConfig {
    /// 合并默认档案并校验字段
    pub fn resolve(&self, id: &str, default_provider: ProviderKind) -> AppResult<ModelProfile> {
        if id.trim().is_empty() {
            return Err(AppError::msg("模型档案名称不能为空"));
        }
        let provider = self.provider.unwrap_or(default_provider);
        let mut profile = default_model_profile(id, provider);
        if let Some(base_url) = &self.base_url {
            let trimmed = base_url.trim();
            if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
                return Err(AppError::msg(format!(
                    "模型档案 {id} 的 base_url 不合法：{base_url}（必须以 http:// 或 https:// 开头）"
                )));
            }
            profile.base_url = Some(trimmed.trim_end_matches('/').to_string());
        }
        if let Some(env_name) = &self.api_key_env {
            let trimmed = env_name.trim();
            if trimmed.is_empty() {
                return Err(AppError::msg(format!(
                    "模型档案 {id} 的 api_key_env 不能为空字符串"
                )));
            }
            profile.api_key_env = Some(trimmed.to_string());
        }
        if let Some(value) = self.context_window {
            if value == 0 || value > 2_000_000 {
                return Err(AppError::msg(format!(
                    "模型档案 {id} 的 context_window 必须在 1～2000000 之间，当前为 {value}"
                )));
            }
            profile.context_window = value;
        }
        if let Some(value) = self.max_output_tokens {
            if value == 0 || value > 1_000_000 {
                return Err(AppError::msg(format!(
                    "模型档案 {id} 的 max_output_tokens 必须在 1～1000000 之间，当前为 {value}"
                )));
            }
            profile.max_output_tokens = value;
        }
        if profile.max_output_tokens > profile.context_window {
            return Err(AppError::msg(format!(
                "模型档案 {id} 的 max_output_tokens（{}）不能大于 context_window（{}）",
                profile.max_output_tokens, profile.context_window
            )));
        }
        if let Some(value) = self.supports_tools {
            profile.supports_tools = value;
        }
        if let Some(value) = self.supports_tool_choice {
            profile.supports_tool_choice = value;
        }
        if let Some(value) = self.supports_prompt_cache {
            profile.supports_prompt_cache = value;
        }
        profile.input_price_micros_per_mtok = self.input_price_micros_per_mtok;
        profile.cached_input_price_micros_per_mtok = self.cached_input_price_micros_per_mtok;
        profile.output_price_micros_per_mtok = self.output_price_micros_per_mtok;
        if let Some(value) = self.max_concurrency {
            if value == 0 || value > 64 {
                return Err(AppError::msg(format!(
                    "模型档案 {id} 的 max_concurrency 必须在 1～64 之间，当前为 {value}"
                )));
            }
            profile.max_concurrency = Some(value);
        }
        profile.rpm = self.rpm.filter(|value| *value > 0);
        profile.tpm = self.tpm.filter(|value| *value > 0);
        if let Some(tier) = self.tier {
            profile.tier = tier;
        }
        Ok(profile)
    }
}

/// 模型档案注册表（配置档案 + 未知模型默认回退）
#[derive(Debug, Clone, Default)]
pub struct ModelProfileRegistry {
    profiles: HashMap<String, ModelProfile>,
}

impl ModelProfileRegistry {
    /// 从配置构建并校验所有档案
    pub fn from_config(
        models: &HashMap<String, ModelProfileConfig>,
        default_provider: ProviderKind,
    ) -> AppResult<Self> {
        let mut profiles = HashMap::new();
        for (id, config) in models {
            let profile = config.resolve(id, default_provider)?;
            profiles.insert(id.clone(), profile);
        }
        Ok(Self { profiles })
    }

    /// 查询指定模型的档案；未配置时按协议生成默认档案
    pub fn resolve(&self, id: &str, default_provider: ProviderKind) -> ModelProfile {
        self.profiles
            .get(id)
            .cloned()
            .unwrap_or_else(|| default_model_profile(id, default_provider))
    }

    /// 是否显式配置了该模型档案
    pub fn contains(&self, id: &str) -> bool {
        self.profiles.contains_key(id)
    }

    /// 已配置的模型数量
    pub fn len(&self) -> usize {
        self.profiles.len()
    }

    /// 是否没有显式配置的档案
    pub fn is_empty(&self) -> bool {
        self.profiles.is_empty()
    }

    /// 已配置模型 ID 列表（排序）
    pub fn ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.profiles.keys().cloned().collect();
        ids.sort();
        ids
    }
}

/// 反序列化可选价格：整数视为微美元；浮点或字符串视为 USD/Mtok 并转换为微美元
fn deserialize_optional_price<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    struct PriceVisitor;

    impl<'de> Visitor<'de> for PriceVisitor {
        type Value = Option<u64>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("整数微美元、浮点数或十进制字符串（USD/百万 token）")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            if value < 0 {
                return Err(E::custom("价格不能为负数"));
            }
            Ok(Some(value as u64))
        }

        fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            if !value.is_finite() || value < 0.0 {
                return Err(E::custom("价格必须是非负有限数值"));
            }
            Ok(Some((value * 1_000_000.0).round() as u64))
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            parse_usd_decimal_to_micros(value)
                .map(Some)
                .map_err(E::custom)
        }
    }

    deserializer.deserialize_option(PriceVisitor)
}

/// 把十进制 USD 字符串解析为微美元（最多 6 位小数，更多位四舍五入）
pub fn parse_usd_decimal_to_micros(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("价格字符串不能为空".to_string());
    }
    let (whole, fraction) = match trimmed.split_once('.') {
        Some((whole, fraction)) => (whole, fraction),
        None => (trimmed, ""),
    };
    if whole.is_empty() && fraction.is_empty() {
        return Err(format!("价格格式不合法：{raw}"));
    }
    if !whole.chars().all(|ch| ch.is_ascii_digit())
        || !fraction.chars().all(|ch| ch.is_ascii_digit())
    {
        return Err(format!("价格格式不合法：{raw}（应为非负十进制数）"));
    }
    let whole_value: u64 = if whole.is_empty() {
        0
    } else {
        whole.parse().map_err(|_| format!("价格数值过大：{raw}"))?
    };
    let micros = whole_value
        .checked_mul(1_000_000)
        .ok_or_else(|| format!("价格数值过大：{raw}"))?;
    let mut fraction_micros = 0u64;
    let mut digits = fraction.chars();
    for _ in 0..6 {
        let digit = digits.next().map(|ch| ch as u64 - '0' as u64).unwrap_or(0);
        fraction_micros = fraction_micros * 10 + digit;
    }
    // 第 7 位及以后四舍五入
    if let Some(next) = digits.next() {
        if next as u64 - '0' as u64 >= 5 {
            fraction_micros = fraction_micros.saturating_add(1);
        }
    }
    micros
        .checked_add(fraction_micros)
        .ok_or_else(|| format!("价格数值过大：{raw}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_profiles_follow_provider_and_model_family() {
        let openai = default_model_profile("gpt-4.1-mini", ProviderKind::OpenAi);
        assert_eq!(openai.context_window, 128_000);
        assert_eq!(openai.max_output_tokens, 16_384);
        assert!(openai.supports_prompt_cache);
        assert_eq!(openai.input_price_micros_per_mtok, None);

        let anthropic = default_model_profile("claude-sonnet-4-5", ProviderKind::Anthropic);
        assert_eq!(anthropic.context_window, 200_000);
        assert_eq!(anthropic.max_output_tokens, 8_192);
        assert_eq!(anthropic.tier, ModelTier::Strong);

        let unknown = default_model_profile("my-local-model", ProviderKind::OpenAi);
        assert_eq!(unknown.context_window, 128_000);
        assert_eq!(unknown.max_output_tokens, 8_192);
        assert!(!unknown.supports_prompt_cache);
    }

    #[test]
    fn test_parse_usd_decimal_to_micros() {
        assert_eq!(parse_usd_decimal_to_micros("0.40").unwrap(), 400_000);
        assert_eq!(parse_usd_decimal_to_micros("3").unwrap(), 3_000_000);
        assert_eq!(parse_usd_decimal_to_micros("0.0000005").unwrap(), 1);
        assert_eq!(parse_usd_decimal_to_micros(".25").unwrap(), 250_000);
        assert!(parse_usd_decimal_to_micros("-1").is_err());
        assert!(parse_usd_decimal_to_micros("abc").is_err());
    }

    #[test]
    fn test_model_profile_config_resolves_and_validates() {
        let config: ModelProfileConfig = toml::from_str(
            r#"
provider = "openai"
context_window = 64000
max_output_tokens = 4096
input_price_micros_per_mtok = 400000
output_price_micros_per_mtok = "1.60"
max_concurrency = 4
tier = "cheap"
supports_prompt_cache = false
"#,
        )
        .unwrap();
        let profile = config.resolve("demo", ProviderKind::OpenAi).unwrap();
        assert_eq!(profile.context_window, 64_000);
        assert_eq!(profile.input_price_micros_per_mtok, Some(400_000));
        assert_eq!(profile.output_price_micros_per_mtok, Some(1_600_000));
        assert_eq!(profile.max_concurrency, Some(4));
        assert_eq!(profile.tier, ModelTier::Cheap);
        assert!(!profile.supports_prompt_cache);

        let invalid: ModelProfileConfig =
            toml::from_str("context_window = 100\nmax_output_tokens = 200\n").unwrap();
        let err = invalid.resolve("demo", ProviderKind::OpenAi).unwrap_err();
        assert!(err.to_string().contains("max_output_tokens"));
    }

    #[test]
    fn test_registry_from_config_and_fallback() {
        let mut models = HashMap::new();
        models.insert(
            "custom".to_string(),
            ModelProfileConfig {
                context_window: Some(32_000),
                max_output_tokens: Some(2_000),
                ..ModelProfileConfig::default()
            },
        );
        let registry = ModelProfileRegistry::from_config(&models, ProviderKind::OpenAi).unwrap();
        assert!(registry.contains("custom"));
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.ids(), vec!["custom".to_string()]);
        let custom = registry.resolve("custom", ProviderKind::Anthropic);
        assert_eq!(custom.provider, ProviderKind::OpenAi);
        assert_eq!(custom.context_window, 32_000);
        let fallback = registry.resolve("other", ProviderKind::Anthropic);
        assert_eq!(fallback.context_window, 128_000);
        let claude = registry.resolve("claude-sonnet-4-5", ProviderKind::Anthropic);
        assert_eq!(claude.context_window, 200_000);
    }
}
