//! 上下文引擎公共模块（M2.1：模型档案、token 估算、投影、摘要压缩与输出落盘检索）。

pub mod compact;
pub mod engine;
pub mod projection;
pub mod spill;
pub mod tokens;

pub use compact::{
    deterministic_summary, render_summary, CheckpointStore, CompactionCheckpoint,
    CompactionStrategy, CompactionSummary, FileNote, COMPACTION_SUMMARY_TOOL, MAX_SUMMARY_CHARS,
};
pub use engine::{ContextConfig, ContextEngine, ContextMode, ContextOverflow, ProjectionOutcome};
pub use projection::{
    build_projected_messages, summary_message, ContextAction, ProjectedContext, SUMMARY_MARKER,
};
pub use spill::{
    OutputRead, OutputSpillStore, SearchMatch, SearchOutcome, SpillConfig, SpillRecord,
    SpillWriter, DEFAULT_SPILL_MAX_FILE_BYTES, DEFAULT_SPILL_PREVIEW_CHARS,
    DEFAULT_SPILL_THRESHOLD_BYTES,
};
pub use tokens::{
    default_model_profile, CalibrationUpdate, ModelProfile, ModelProfileConfig,
    ModelProfileRegistry, ModelTier, TokenEstimate, TokenEstimateSource, TokenEstimator,
};
