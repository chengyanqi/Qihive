//! 上下文引擎公共模块（M2.0 先提供模型档案基础结构，token 估算/压缩/落盘检索在 M2.1 实现）。

pub mod spill;
pub mod tokens;

pub use spill::{
    OutputSpillStore, SpillConfig, SpillRecord, SpillWriter, DEFAULT_SPILL_MAX_FILE_BYTES,
    DEFAULT_SPILL_PREVIEW_CHARS, DEFAULT_SPILL_THRESHOLD_BYTES,
};
pub use tokens::{
    default_model_profile, ModelProfile, ModelProfileConfig, ModelProfileRegistry, ModelTier,
};
