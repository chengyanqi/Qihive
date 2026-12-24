//! M1.2 预算账本：Run / Task / Planner / Verifier token 预算与 70%/90%/100% 阈值。
//!
//! - 账本线程安全（内部 `Mutex`），由事件总线适配器（Worker/Planner 观察者）实时扣减；
//! - 70%/90% 软阈值各自只产生一次 `BudgetWarning`，100% 只产生一次 `BudgetExhausted`；
//! - Run 总量耗尽触发 Run 级取消；单任务耗尽仅触发该任务取消；
//! - 墙钟预算（Run / Task 秒数）由调度器通过定时器与 `max_task_secs` 超时控制。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};

use super::model::{RoleUsage, TaskId};

/// 70% 软告警阈值
pub const WARN_SOFT_RATIO: f32 = 0.7;
/// 90% 硬告警阈值（同时暂停派发新任务）
pub const WARN_HARD_RATIO: f32 = 0.9;
/// 调度器暂停派发新任务的阈值（与 90% 告警一致）
pub const PAUSE_DISPATCH_RATIO: f32 = 0.9;

/// 默认 Run 总 token 预算
pub const DEFAULT_MAX_TOTAL_TOKENS: u64 = 1_000_000;
/// 默认单任务 token 预算
pub const DEFAULT_MAX_TOKENS_PER_TASK: u64 = 200_000;
/// 默认 Run 墙钟上限（秒）
pub const DEFAULT_MAX_WALL_SECS: u64 = 1800;
/// 默认单任务墙钟上限（秒，按尝试计）
pub const DEFAULT_MAX_TASK_SECS: u64 = 600;
/// 默认并发 Worker 上限
pub const DEFAULT_MAX_AGENTS: u32 = 3;
/// 默认每任务最大尝试次数
pub const DEFAULT_MAX_ATTEMPTS: u32 = 3;
/// 默认 Planner 单次最大输出 token
pub const DEFAULT_PLANNER_OUTPUT_TOKENS: u32 = 4096;
/// 默认 Verifier token 预算（M1.3 使用）
pub const DEFAULT_VERIFIER_MAX_TOKENS: u64 = 20_000;

/// Run 预算配置（对应设计文档 `RunBudget`）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunBudget {
    /// Run 总 token 预算（输入 + 输出，含 Planner / Worker / Verifier）
    pub max_total_tokens: u64,
    /// 单任务 token 预算（含该任务所有 Worker 尝试与校验分摊）
    pub max_tokens_per_task: u64,
    /// Run 墙钟上限（秒）
    pub max_wall_secs: u64,
    /// 单任务单次尝试墙钟上限（秒）
    pub max_task_secs: u64,
    /// 并发 Worker 上限（1～16）
    pub max_agents: u32,
    /// 每任务最大尝试次数（1～4）
    pub max_attempts: u32,
    /// Planner 单次最大输出 token
    pub planner_output_tokens: u32,
    /// Verifier 单次最大 token 预算（M1.3 使用）
    pub verifier_max_tokens: u64,
    /// Run 费用上限（微美元；M2.0 占位，M2.3 启用；None 表示不限制）
    #[serde(default)]
    pub max_cost_micros: Option<u64>,
    /// 单任务费用上限（微美元；M2.0 占位，M2.3 启用；None 表示不单独限制）
    #[serde(default)]
    pub max_cost_per_task_micros: Option<u64>,
}

impl Default for RunBudget {
    fn default() -> Self {
        Self {
            max_total_tokens: DEFAULT_MAX_TOTAL_TOKENS,
            max_tokens_per_task: DEFAULT_MAX_TOKENS_PER_TASK,
            max_wall_secs: DEFAULT_MAX_WALL_SECS,
            max_task_secs: DEFAULT_MAX_TASK_SECS,
            max_agents: DEFAULT_MAX_AGENTS,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            planner_output_tokens: DEFAULT_PLANNER_OUTPUT_TOKENS,
            verifier_max_tokens: DEFAULT_VERIFIER_MAX_TOKENS,
            max_cost_micros: None,
            max_cost_per_task_micros: None,
        }
    }
}

impl RunBudget {
    /// 校验预算配置合法性，返回中文错误
    pub fn validate(&self) -> Result<(), String> {
        if self.max_total_tokens == 0 {
            return Err("max_total_tokens 必须大于 0".to_string());
        }
        if self.max_tokens_per_task == 0 {
            return Err("max_tokens_per_task 必须大于 0".to_string());
        }
        if self.max_wall_secs == 0 {
            return Err("max_wall_secs 必须大于 0".to_string());
        }
        if self.max_task_secs == 0 {
            return Err("max_task_secs 必须大于 0".to_string());
        }
        if self.max_agents == 0 || self.max_agents > 16 {
            return Err(format!(
                "max_agents 必须在 1～16 之间，当前为 {}",
                self.max_agents
            ));
        }
        if self.max_attempts == 0 || self.max_attempts > 4 {
            return Err(format!(
                "max_attempts 必须在 1～4 之间，当前为 {}",
                self.max_attempts
            ));
        }
        if self.planner_output_tokens == 0 {
            return Err("planner_output_tokens 必须大于 0".to_string());
        }
        if self.max_cost_micros == Some(0) {
            return Err("max_cost_micros 必须大于 0（或省略表示不限制）".to_string());
        }
        if self.max_cost_per_task_micros == Some(0) {
            return Err("max_cost_per_task_micros 必须大于 0（或省略表示不限制）".to_string());
        }
        Ok(())
    }
}

/// 预算记账作用域
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BudgetScope {
    /// Run 级别（保留）
    Run,
    /// Planner 模型调用
    Planner,
    /// Worker（按任务累计，跨尝试共享任务预算）
    Worker(TaskId),
    /// Verifier（M1.3 使用；同时计入所在任务预算）
    Verifier { task_id: TaskId, attempt: u32 },
    /// 上下文摘要压缩（M2.1；同时计入 Run 与可选的任务预算）
    Compaction { task_id: Option<TaskId> },
}

/// 软阈值告警信息
#[derive(Debug, Clone, PartialEq)]
pub struct BudgetWarningInfo {
    /// "run" 或 "task:<id>"
    pub scope: String,
    pub used: u64,
    pub limit: u64,
    pub ratio: f32,
}

/// 100% 耗尽信息
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetExhaustedInfo {
    /// "run" 或 "task:<id>"
    pub scope: String,
    pub used: u64,
    pub limit: u64,
}

/// 一次记账的结果：累计快照、阈值告警与耗尽事件
#[derive(Debug, Clone, PartialEq)]
pub struct BudgetAccounting {
    pub scope: BudgetScope,
    pub run_used: u64,
    pub run_limit: u64,
    pub ratio: f32,
    /// 本次记账涉及的任务（Planner / Run 作用域为 None）
    pub task_id: Option<TaskId>,
    pub task_used: u64,
    pub task_limit: u64,
    pub task_ratio: f32,
    /// 本次新跨过的 70%/90% 告警（每个阈值只出现一次）
    pub warnings: Vec<BudgetWarningInfo>,
    /// 本次新触发的 Run 预算耗尽（只出现一次）
    pub exhausted_run: Option<BudgetExhaustedInfo>,
    /// 本次新触发的任务预算耗尽（每个任务只出现一次）
    pub exhausted_task: Option<BudgetExhaustedInfo>,
    /// 当前是否已达到 Run 100% 上限（每次记账都反映真实状态）
    pub run_exhausted: bool,
    /// 当前是否已达到任务 100% 上限
    pub task_exhausted: bool,
}

#[derive(Debug)]
struct LedgerInner {
    budget: RunBudget,
    run_tokens: u64,
    planner_tokens: u64,
    verifier_tokens: u64,
    compaction_tokens: u64,
    task_tokens: BTreeMap<TaskId, u64>,
    run_warn_70: bool,
    run_warn_90: bool,
    task_warn_70: BTreeSet<TaskId>,
    task_warn_90: BTreeSet<TaskId>,
    run_exhausted_emitted: bool,
    task_exhausted_emitted: BTreeSet<TaskId>,
}

/// 线程安全的预算账本
#[derive(Debug)]
pub struct BudgetLedger {
    inner: Mutex<LedgerInner>,
}

impl BudgetLedger {
    /// 创建账本
    pub fn new(budget: RunBudget) -> Self {
        Self {
            inner: Mutex::new(LedgerInner {
                budget,
                run_tokens: 0,
                planner_tokens: 0,
                verifier_tokens: 0,
                compaction_tokens: 0,
                task_tokens: BTreeMap::new(),
                run_warn_70: false,
                run_warn_90: false,
                task_warn_70: BTreeSet::new(),
                task_warn_90: BTreeSet::new(),
                run_exhausted_emitted: false,
                task_exhausted_emitted: BTreeSet::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LedgerInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// 从持久化用量恢复账本：已消耗 token 不清零，并初始化阈值标记避免重复告警
    pub fn restore(
        budget: RunBudget,
        run_tokens: u64,
        task_tokens: BTreeMap<TaskId, u64>,
        planner_tokens: u64,
        verifier_tokens: u64,
    ) -> Self {
        Self::restore_with_compaction(
            budget,
            run_tokens,
            task_tokens,
            planner_tokens,
            verifier_tokens,
            0,
        )
    }

    /// 从持久化用量恢复账本（含 M2.1 上下文压缩用量）
    pub fn restore_with_compaction(
        budget: RunBudget,
        run_tokens: u64,
        task_tokens: BTreeMap<TaskId, u64>,
        planner_tokens: u64,
        verifier_tokens: u64,
        compaction_tokens: u64,
    ) -> Self {
        let run_ratio = ratio(run_tokens, budget.max_total_tokens);
        let run_warn_70 = run_ratio >= WARN_SOFT_RATIO;
        let run_warn_90 = run_ratio >= WARN_HARD_RATIO;
        let run_exhausted_emitted =
            budget.max_total_tokens > 0 && run_tokens >= budget.max_total_tokens;
        let mut task_warn_70 = BTreeSet::new();
        let mut task_warn_90 = BTreeSet::new();
        let mut task_exhausted_emitted = BTreeSet::new();
        for (task_id, used) in &task_tokens {
            let ratio = ratio(*used, budget.max_tokens_per_task);
            if ratio >= WARN_SOFT_RATIO {
                task_warn_70.insert(task_id.clone());
            }
            if ratio >= WARN_HARD_RATIO {
                task_warn_90.insert(task_id.clone());
            }
            if budget.max_tokens_per_task > 0 && *used >= budget.max_tokens_per_task {
                task_exhausted_emitted.insert(task_id.clone());
            }
        }
        Self {
            inner: Mutex::new(LedgerInner {
                budget,
                run_tokens,
                planner_tokens,
                verifier_tokens,
                compaction_tokens,
                task_tokens,
                run_warn_70,
                run_warn_90,
                task_warn_70,
                task_warn_90,
                run_exhausted_emitted,
                task_exhausted_emitted,
            }),
        }
    }

    /// 当前预算配置快照
    pub fn budget(&self) -> RunBudget {
        self.lock().budget.clone()
    }

    /// 追加 Run 总 token 预算（`--extend-budget` / 恢复时显式追加）
    pub fn extend_run_budget(&self, extra_tokens: u64) -> u64 {
        let mut inner = self.lock();
        inner.budget.max_total_tokens = inner.budget.max_total_tokens.saturating_add(extra_tokens);
        let ratio = ratio(inner.run_tokens, inner.budget.max_total_tokens);
        if ratio < WARN_SOFT_RATIO {
            inner.run_warn_70 = false;
        }
        if ratio < WARN_HARD_RATIO {
            inner.run_warn_90 = false;
        }
        if inner.run_tokens < inner.budget.max_total_tokens {
            inner.run_exhausted_emitted = false;
        }
        inner.budget.max_total_tokens
    }

    /// 记录一次模型响应的 token 用量（输入 + 输出），返回累计结果与新增告警/耗尽事件
    pub fn record_usage(
        &self,
        scope: &BudgetScope,
        input_tokens: u64,
        output_tokens: u64,
    ) -> BudgetAccounting {
        let delta = input_tokens.saturating_add(output_tokens);
        let mut inner = self.lock();
        let task_id = match scope {
            BudgetScope::Run => {
                inner.run_tokens = inner.run_tokens.saturating_add(delta);
                None
            }
            BudgetScope::Planner => {
                inner.run_tokens = inner.run_tokens.saturating_add(delta);
                inner.planner_tokens = inner.planner_tokens.saturating_add(delta);
                None
            }
            BudgetScope::Worker(task_id) => {
                inner.run_tokens = inner.run_tokens.saturating_add(delta);
                add_task_tokens(&mut inner.task_tokens, task_id, delta);
                Some(task_id.clone())
            }
            BudgetScope::Verifier { task_id, .. } => {
                inner.run_tokens = inner.run_tokens.saturating_add(delta);
                inner.verifier_tokens = inner.verifier_tokens.saturating_add(delta);
                add_task_tokens(&mut inner.task_tokens, task_id, delta);
                Some(task_id.clone())
            }
            BudgetScope::Compaction { task_id } => {
                inner.run_tokens = inner.run_tokens.saturating_add(delta);
                inner.compaction_tokens = inner.compaction_tokens.saturating_add(delta);
                match task_id {
                    Some(id) if !id.is_empty() => {
                        add_task_tokens(&mut inner.task_tokens, id, delta);
                        Some(id.clone())
                    }
                    _ => None,
                }
            }
        };
        let run_used = inner.run_tokens;
        let run_limit = inner.budget.max_total_tokens;
        let run_ratio = ratio(run_used, run_limit);
        let task_used = task_id
            .as_ref()
            .map(|id| inner.task_tokens.get(id).copied().unwrap_or(0))
            .unwrap_or(0);
        let task_limit = inner.budget.max_tokens_per_task;
        let task_ratio = if task_id.is_some() {
            ratio(task_used, task_limit)
        } else {
            0.0
        };
        let warnings = collect_warnings(&mut inner, task_id.as_deref(), task_used, task_limit);
        let run_exhausted = run_limit > 0 && run_used >= run_limit;
        let exhausted_run = if run_exhausted && !inner.run_exhausted_emitted {
            inner.run_exhausted_emitted = true;
            Some(BudgetExhaustedInfo {
                scope: "run".to_string(),
                used: run_used,
                limit: run_limit,
            })
        } else {
            None
        };
        let task_exhausted = match &task_id {
            Some(id) => task_limit > 0 && task_used >= task_limit && !id.is_empty(),
            None => false,
        };
        let exhausted_task = match &task_id {
            Some(id) if task_exhausted => {
                if inner.task_exhausted_emitted.insert(id.clone()) {
                    Some(BudgetExhaustedInfo {
                        scope: format!("task:{id}"),
                        used: task_used,
                        limit: task_limit,
                    })
                } else {
                    None
                }
            }
            _ => None,
        };
        BudgetAccounting {
            scope: scope.clone(),
            run_used,
            run_limit,
            ratio: run_ratio,
            task_id,
            task_used,
            task_limit,
            task_ratio,
            warnings,
            exhausted_run,
            exhausted_task,
            run_exhausted,
            task_exhausted,
        }
    }

    /// Run 已消耗 token
    pub fn run_used(&self) -> u64 {
        self.lock().run_tokens
    }

    /// Run token 上限
    pub fn run_limit(&self) -> u64 {
        self.lock().budget.max_total_tokens
    }

    /// Run token 使用比例（0.0～）
    pub fn run_ratio(&self) -> f32 {
        let inner = self.lock();
        ratio(inner.run_tokens, inner.budget.max_total_tokens)
    }

    /// Planner 已消耗 token
    pub fn planner_used(&self) -> u64 {
        self.lock().planner_tokens
    }

    /// Verifier 已消耗 token
    pub fn verifier_used(&self) -> u64 {
        self.lock().verifier_tokens
    }

    /// 上下文摘要压缩已消耗 token（M2.1）
    pub fn compaction_used(&self) -> u64 {
        self.lock().compaction_tokens
    }

    /// Worker 已消耗 token（Run 总量扣除 Planner、Verifier 与上下文压缩）
    pub fn worker_used(&self) -> u64 {
        let inner = self.lock();
        inner
            .run_tokens
            .saturating_sub(inner.planner_tokens)
            .saturating_sub(inner.verifier_tokens)
            .saturating_sub(inner.compaction_tokens)
    }

    /// 按角色统计的 token 用量快照
    pub fn role_usage(&self) -> RoleUsage {
        let inner = self.lock();
        RoleUsage {
            planner_tokens: inner.planner_tokens,
            worker_tokens: inner
                .run_tokens
                .saturating_sub(inner.planner_tokens)
                .saturating_sub(inner.verifier_tokens)
                .saturating_sub(inner.compaction_tokens),
            verifier_tokens: inner.verifier_tokens,
            compaction_tokens: inner.compaction_tokens,
        }
    }

    /// 某任务已消耗 token
    pub fn task_used(&self, task_id: &str) -> u64 {
        self.lock().task_tokens.get(task_id).copied().unwrap_or(0)
    }

    /// 某任务 token 使用比例
    pub fn task_ratio(&self, task_id: &str) -> f32 {
        let inner = self.lock();
        let used = inner.task_tokens.get(task_id).copied().unwrap_or(0);
        ratio(used, inner.budget.max_tokens_per_task)
    }

    /// Run 是否已耗尽
    pub fn is_run_exhausted(&self) -> bool {
        let inner = self.lock();
        inner.budget.max_total_tokens > 0 && inner.run_tokens >= inner.budget.max_total_tokens
    }

    /// 某任务是否已耗尽
    pub fn is_task_exhausted(&self, task_id: &str) -> bool {
        let inner = self.lock();
        inner.budget.max_tokens_per_task > 0
            && inner.task_tokens.get(task_id).copied().unwrap_or(0)
                >= inner.budget.max_tokens_per_task
    }
}

fn add_task_tokens(tokens: &mut BTreeMap<TaskId, u64>, task_id: &str, delta: u64) {
    let entry = tokens.entry(task_id.to_string()).or_insert(0);
    *entry = entry.saturating_add(delta);
}

fn ratio(used: u64, limit: u64) -> f32 {
    if limit == 0 {
        return 1.0;
    }
    (used as f64 / limit as f64) as f32
}

fn collect_warnings(
    inner: &mut LedgerInner,
    task_id: Option<&str>,
    task_used: u64,
    task_limit: u64,
) -> Vec<BudgetWarningInfo> {
    let mut warnings = Vec::new();
    let run_ratio = ratio(inner.run_tokens, inner.budget.max_total_tokens);
    if !inner.run_warn_70 && run_ratio >= WARN_SOFT_RATIO {
        inner.run_warn_70 = true;
        warnings.push(BudgetWarningInfo {
            scope: "run".to_string(),
            used: inner.run_tokens,
            limit: inner.budget.max_total_tokens,
            ratio: run_ratio,
        });
    }
    if !inner.run_warn_90 && run_ratio >= WARN_HARD_RATIO {
        inner.run_warn_90 = true;
        warnings.push(BudgetWarningInfo {
            scope: "run".to_string(),
            used: inner.run_tokens,
            limit: inner.budget.max_total_tokens,
            ratio: run_ratio,
        });
    }
    if let Some(task_id) = task_id {
        let task_ratio = ratio(task_used, task_limit);
        if !inner.task_warn_70.contains(task_id) && task_ratio >= WARN_SOFT_RATIO {
            inner.task_warn_70.insert(task_id.to_string());
            warnings.push(BudgetWarningInfo {
                scope: format!("task:{task_id}"),
                used: task_used,
                limit: task_limit,
                ratio: task_ratio,
            });
        }
        if !inner.task_warn_90.contains(task_id) && task_ratio >= WARN_HARD_RATIO {
            inner.task_warn_90.insert(task_id.to_string());
            warnings.push(BudgetWarningInfo {
                scope: format!("task:{task_id}"),
                used: task_used,
                limit: task_limit,
                ratio: task_ratio,
            });
        }
    }
    warnings
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(total: u64, per_task: u64) -> RunBudget {
        RunBudget {
            max_total_tokens: total,
            max_tokens_per_task: per_task,
            ..RunBudget::default()
        }
    }

    #[test]
    fn test_run_budget_defaults_and_validation() {
        let defaults = RunBudget::default();
        assert_eq!(defaults.max_total_tokens, 1_000_000);
        assert_eq!(defaults.max_tokens_per_task, 200_000);
        assert_eq!(defaults.max_wall_secs, 1800);
        assert_eq!(defaults.max_task_secs, 600);
        assert_eq!(defaults.max_agents, 3);
        assert_eq!(defaults.max_attempts, 3);
        assert!(defaults.validate().is_ok());

        let mut bad = defaults.clone();
        bad.max_agents = 0;
        assert!(bad.validate().unwrap_err().contains("max_agents"));
        let mut bad = defaults.clone();
        bad.max_attempts = 5;
        assert!(bad.validate().unwrap_err().contains("max_attempts"));
        let mut bad = defaults;
        bad.max_wall_secs = 0;
        assert!(bad.validate().unwrap_err().contains("max_wall_secs"));
    }

    #[test]
    fn test_ledger_emits_threshold_warnings_once_and_exhaustion_once() {
        let ledger = BudgetLedger::new(budget(100, 1000));
        let scope = BudgetScope::Worker("t1".into());
        let first = ledger.record_usage(&scope, 60, 10);
        assert_eq!(first.run_used, 70);
        assert_eq!(first.task_used, 70);
        assert_eq!(first.warnings.len(), 1);
        assert_eq!(first.warnings[0].scope, "run");
        assert!((first.warnings[0].ratio - 0.7).abs() < 0.001);
        assert!(first.exhausted_run.is_none());
        assert!(!first.run_exhausted);

        let second = ledger.record_usage(&scope, 10, 10);
        assert_eq!(second.run_used, 90);
        assert_eq!(second.warnings.len(), 1, "90% 告警");
        assert!((second.warnings[0].ratio - 0.9).abs() < 0.001);
        assert!(!second.run_exhausted);

        let third = ledger.record_usage(&scope, 5, 5);
        assert_eq!(third.run_used, 100);
        assert!(third.run_exhausted);
        assert_eq!(third.exhausted_run.as_ref().unwrap().scope, "run");
        assert_eq!(third.exhausted_run.as_ref().unwrap().used, 100);
        assert_eq!(third.warnings.len(), 0, "阈值告警不应重复");

        let fourth = ledger.record_usage(&scope, 1, 0);
        assert_eq!(fourth.run_used, 101);
        assert!(fourth.run_exhausted);
        assert!(fourth.exhausted_run.is_none(), "耗尽事件只应发出一次");
        assert_eq!(ledger.run_used(), 101);
        assert!(ledger.is_run_exhausted());
        assert_eq!(ledger.task_used("t1"), 101);
        assert!((ledger.run_ratio() - 1.01).abs() < 0.001);
    }

    #[test]
    fn test_ledger_planner_and_verifier_scopes() {
        let ledger = BudgetLedger::new(budget(1000, 100));
        let planner = ledger.record_usage(&BudgetScope::Planner, 100, 50);
        assert_eq!(planner.run_used, 150);
        assert_eq!(planner.task_used, 0);
        assert!(planner.task_id.is_none());
        assert_eq!(planner.ratio, 0.15);
        assert_eq!(ledger.planner_used(), 150);

        let verifier = ledger.record_usage(
            &BudgetScope::Verifier {
                task_id: "t2".into(),
                attempt: 1,
            },
            20,
            10,
        );
        assert_eq!(verifier.run_used, 180);
        assert_eq!(verifier.task_used, 30);
        assert_eq!(verifier.task_id.as_deref(), Some("t2"));
        assert_eq!(ledger.verifier_used(), 30);
        assert_eq!(ledger.task_used("t2"), 30);

        // 按角色统计：Worker = Run 总量 - Planner - Verifier
        let worker = ledger.record_usage(&BudgetScope::Worker("t1".into()), 40, 10);
        assert_eq!(worker.run_used, 230);
        let usage = ledger.role_usage();
        assert_eq!(usage.planner_tokens, 150);
        assert_eq!(usage.worker_tokens, 50);
        assert_eq!(usage.verifier_tokens, 30);
        assert_eq!(usage.total(), 230);
        assert_eq!(ledger.worker_used(), 50);
    }

    #[test]
    fn test_ledger_task_budget_exhaustion_is_isolated_and_deduplicated() {
        let ledger = BudgetLedger::new(budget(1000, 50));
        let scope = BudgetScope::Worker("t1".into());
        let accounting = ledger.record_usage(&scope, 30, 25);
        assert_eq!(accounting.task_used, 55);
        assert!(accounting.task_exhausted);
        assert!(!accounting.run_exhausted);
        let exhausted = accounting.exhausted_task.as_ref().unwrap();
        assert_eq!(exhausted.scope, "task:t1");
        assert_eq!(exhausted.limit, 50);
        assert!(accounting
            .warnings
            .iter()
            .any(|warning| warning.scope == "task:t1" && warning.ratio >= WARN_HARD_RATIO));
        assert!(ledger.is_task_exhausted("t1"));
        assert!(!ledger.is_task_exhausted("t2"));

        let again = ledger.record_usage(&scope, 1, 0);
        assert!(again.task_exhausted);
        assert!(again.exhausted_task.is_none());
        let other = ledger.record_usage(&BudgetScope::Worker("t2".into()), 10, 0);
        assert!(!other.task_exhausted);
        assert_eq!(other.task_used, 10);
    }

    #[test]
    fn test_ledger_restore_preserves_usage_and_does_not_duplicate_warnings() {
        let mut tasks = BTreeMap::new();
        tasks.insert("t1".to_string(), 80u64);
        tasks.insert("t2".to_string(), 20u64);
        let ledger = BudgetLedger::restore(budget(1000, 100), 800, tasks, 50, 30);
        assert_eq!(ledger.run_used(), 800);
        assert_eq!(ledger.task_used("t1"), 80);
        assert_eq!(ledger.task_used("t2"), 20);
        assert_eq!(ledger.planner_used(), 50);
        assert_eq!(ledger.verifier_used(), 30);
        // 恢复后继续记账不应重复发出 70% 告警
        let next = ledger.record_usage(&BudgetScope::Worker("t2".into()), 10, 0);
        assert!(!next.warnings.iter().any(|warning| warning.scope == "run"));
        assert_eq!(next.run_used, 810);
        // 追加预算后比例下降，恢复后继续记账可重新触发软告警
        let ledger = BudgetLedger::restore(budget(100, 100), 95, BTreeMap::new(), 0, 0);
        assert!(!ledger.is_task_exhausted("none"));
        ledger.extend_run_budget(100);
        let next = ledger.record_usage(&BudgetScope::Run, 20, 0);
        assert_eq!(next.run_used, 115);
        assert!(!next.run_exhausted);
    }

    #[test]
    fn test_ledger_extend_budget_resets_thresholds() {
        let ledger = BudgetLedger::new(budget(100, 100));
        let scope = BudgetScope::Worker("t1".into());
        let _ = ledger.record_usage(&scope, 70, 0);
        let _ = ledger.record_usage(&scope, 20, 0);
        let exhausted = ledger.record_usage(&scope, 10, 0);
        assert!(exhausted.run_exhausted);
        assert_eq!(ledger.extend_run_budget(100), 200);
        assert!(!ledger.is_run_exhausted());
        assert_eq!(ledger.run_ratio(), 0.5);
        let next = ledger.record_usage(&scope, 50, 0);
        assert_eq!(next.run_used, 150);
        assert!(!next.run_exhausted);
        assert!(next
            .warnings
            .iter()
            .any(|warning| warning.scope == "run" && (warning.ratio - 0.75).abs() < 0.001));
    }
}
