//! M1.0 的 DAG 调度骨架：纯内存状态机。
//!
//! 负责维护任务状态迁移、就绪任务计算、并发槽位选择与失败下游传播。
//! M1.1 的异步 `DagScheduler` 将在此状态机之上接入 Worker、Worktree 与事件总线。

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use super::dag::{Dag, DagError};
use super::model::{Plan, TaskId, TaskStatus};

/// 调度状态机错误
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    /// 未知任务 ID
    #[error("未知任务：{0}")]
    UnknownTask(String),
    /// 非法的状态迁移
    #[error("任务 {task} 不能从状态「{}」迁移到「{}」", .from.label(), .to.label())]
    InvalidTransition {
        task: TaskId,
        from: TaskStatus,
        to: TaskStatus,
    },
}

/// 基于任务 DAG 的调度状态骨架
#[derive(Debug, Clone)]
pub struct DagSchedule {
    dag: Dag,
    statuses: BTreeMap<TaskId, TaskStatus>,
}

impl DagSchedule {
    /// 基于已校验的 DAG 创建初始状态：无依赖任务立即进入 `Ready`，其余为 `Pending`。
    pub fn new(dag: Dag) -> Self {
        let statuses = dag
            .topo_order()
            .iter()
            .map(|id| (id.clone(), TaskStatus::Pending))
            .collect();
        let mut schedule = Self { dag, statuses };
        schedule.refresh_ready();
        schedule
    }

    /// 从计划构建调度状态（只校验 DAG，其余字段由 Planner 校验负责）
    pub fn from_plan(plan: &Plan) -> Result<Self, Vec<DagError>> {
        Ok(Self::new(Dag::from_plan(plan)?))
    }

    /// 引用底层 DAG
    pub fn dag(&self) -> &Dag {
        &self.dag
    }

    /// 查询任务状态
    pub fn status(&self, id: &str) -> Option<TaskStatus> {
        self.statuses.get(id).copied()
    }

    /// 查询全部任务状态（按任务 ID 排序）
    pub fn statuses(&self) -> &BTreeMap<TaskId, TaskStatus> {
        &self.statuses
    }

    /// 统计各状态的任务数量
    pub fn status_counts(&self) -> BTreeMap<TaskStatus, usize> {
        let mut counts = BTreeMap::new();
        for status in self.statuses.values() {
            *counts.entry(*status).or_insert(0) += 1;
        }
        counts
    }

    /// 当前所有 `Ready` 任务，按「优先级升序、拓扑位置升序」排序
    pub fn ready_tasks(&self) -> Vec<TaskId> {
        let mut ready: Vec<(u8, usize, TaskId)> = self
            .dag
            .topo_order()
            .iter()
            .filter(|id| self.status(id) == Some(TaskStatus::Ready))
            .map(|id| {
                let priority = self.dag.task(id).map(|task| task.priority).unwrap_or(0);
                let position = self.dag.position(id).unwrap_or(usize::MAX);
                (priority, position, id.clone())
            })
            .collect();
        ready.sort_by_key(|(priority, position, _)| (*priority, *position));
        ready.into_iter().map(|(_, _, id)| id).collect()
    }

    /// 在 `running` 个 Worker 已占用、并发上限为 `max_agents` 时，选出本轮可启动的任务
    pub fn next_runnable(&self, running: usize, max_agents: u32) -> Vec<TaskId> {
        let available = (max_agents as usize).saturating_sub(running);
        if available == 0 {
            return Vec::new();
        }
        self.ready_tasks().into_iter().take(available).collect()
    }

    /// 把依赖已全部完成的 `Pending` 任务标记为 `Ready`，返回新就绪的任务
    pub fn refresh_ready(&mut self) -> Vec<TaskId> {
        let completed: BTreeSet<TaskId> = self
            .statuses
            .iter()
            .filter(|(_, status)| **status == TaskStatus::Completed)
            .map(|(id, _)| id.clone())
            .collect();
        let mut newly_ready = Vec::new();
        for id in self.dag.topo_order() {
            if self.status(id) != Some(TaskStatus::Pending) {
                continue;
            }
            let dependencies = self.dag.dependencies(id);
            if dependencies.iter().all(|dep| completed.contains(dep)) {
                self.statuses.insert(id.clone(), TaskStatus::Ready);
                newly_ready.push(id.clone());
            }
        }
        newly_ready
    }

    /// 启动任务：允许从 `Ready` 或 `Reworking` 进入 `Running`
    pub fn start_task(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(
            id,
            &[TaskStatus::Ready, TaskStatus::Reworking],
            TaskStatus::Running,
        )
    }

    /// 进入校验：`Running` → `Verifying`
    pub fn begin_verification(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(id, &[TaskStatus::Running], TaskStatus::Verifying)
    }

    /// 安排返工：`Verifying` → `Reworking`
    pub fn request_rework(&mut self, id: &str) -> Result<(), ScheduleError> {
        self.transition(id, &[TaskStatus::Verifying], TaskStatus::Reworking)
    }

    /// 校验通过：`Verifying` → `Completed`，并刷新新就绪的下游任务
    pub fn complete_task(&mut self, id: &str) -> Result<Vec<TaskId>, ScheduleError> {
        self.transition(id, &[TaskStatus::Verifying], TaskStatus::Completed)?;
        Ok(self.refresh_ready())
    }

    /// 标记任务失败，并把其所有未进入终态的下游任务标记为 `Skipped`
    pub fn fail_task(&mut self, id: &str) -> Result<Vec<TaskId>, ScheduleError> {
        let from = self.require_status(id)?;
        if from.is_terminal() {
            return Err(ScheduleError::InvalidTransition {
                task: id.to_string(),
                from,
                to: TaskStatus::Failed,
            });
        }
        self.statuses.insert(id.to_string(), TaskStatus::Failed);
        let mut skipped = Vec::new();
        for downstream in self.dag.downstream(id) {
            if let Some(status) = self.statuses.get_mut(&downstream) {
                if !status.is_terminal() {
                    *status = TaskStatus::Skipped;
                    skipped.push(downstream);
                }
            }
        }
        Ok(skipped)
    }

    /// 取消所有未进入终态的任务（已完成/失败/跳过保持不变）
    pub fn cancel_all(&mut self) -> Vec<TaskId> {
        let mut cancelled = Vec::new();
        for id in self.dag.topo_order() {
            if let Some(status) = self.statuses.get_mut(id) {
                if !status.is_terminal() {
                    *status = TaskStatus::Cancelled;
                    cancelled.push(id.clone());
                }
            }
        }
        cancelled
    }

    /// 是否所有任务都已进入终态
    pub fn is_finished(&self) -> bool {
        self.statuses.values().all(|status| status.is_terminal())
    }

    fn transition(
        &mut self,
        id: &str,
        allowed_from: &[TaskStatus],
        to: TaskStatus,
    ) -> Result<(), ScheduleError> {
        let from = self.require_status(id)?;
        if !allowed_from.contains(&from) {
            return Err(ScheduleError::InvalidTransition {
                task: id.to_string(),
                from,
                to,
            });
        }
        self.statuses.insert(id.to_string(), to);
        Ok(())
    }

    fn require_status(&self, id: &str) -> Result<TaskStatus, ScheduleError> {
        self.statuses
            .get(id)
            .copied()
            .ok_or_else(|| ScheduleError::UnknownTask(id.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::model::Task;

    fn sample_plan() -> Plan {
        let mut a = Task::new("a", "任务 A", "无依赖");
        a.acceptance_criteria = vec!["完成".into()];
        let mut b = Task::new("b", "任务 B", "依赖 A");
        b.depends_on = vec!["a".into()];
        b.acceptance_criteria = vec!["完成".into()];
        let mut c = Task::new("c", "任务 C", "依赖 A");
        c.depends_on = vec!["a".into()];
        c.acceptance_criteria = vec!["完成".into()];
        let mut d = Task::new("d", "任务 D", "依赖 B 与 C");
        d.depends_on = vec!["b".into(), "c".into()];
        d.acceptance_criteria = vec!["完成".into()];
        Plan {
            goal: "测试调度".into(),
            tasks: vec![a, b, c, d],
            notes: String::new(),
            metadata: Default::default(),
        }
    }

    #[test]
    fn test_schedule_initial_ready_and_dependency_completion() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Ready));
        assert_eq!(schedule.status("b"), Some(TaskStatus::Pending));
        assert_eq!(schedule.ready_tasks(), vec!["a".to_string()]);
        assert!(schedule.next_runnable(0, 0).is_empty());
        assert_eq!(schedule.next_runnable(0, 2), vec!["a".to_string()]);

        schedule.start_task("a").unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Running));
        assert!(schedule.next_runnable(1, 1).is_empty());
        assert!(schedule.next_runnable(0, 2).is_empty());

        schedule.begin_verification("a").unwrap();
        let newly_ready = schedule.complete_task("a").unwrap();
        assert_eq!(newly_ready, vec!["b".to_string(), "c".to_string()]);
        assert_eq!(
            schedule.next_runnable(0, 2),
            vec!["b".to_string(), "c".to_string()]
        );

        schedule.start_task("b").unwrap();
        schedule.start_task("c").unwrap();
        schedule.begin_verification("b").unwrap();
        // 只有 b 完成时 d 仍需等待 c
        assert!(schedule.complete_task("b").unwrap().is_empty());
        schedule.begin_verification("c").unwrap();
        assert_eq!(schedule.complete_task("c").unwrap(), vec!["d".to_string()]);
        assert_eq!(schedule.status("d"), Some(TaskStatus::Ready));
        assert!(!schedule.is_finished());
        assert_eq!(
            schedule.status_counts().get(&TaskStatus::Completed),
            Some(&3)
        );
    }

    #[test]
    fn test_schedule_rework_transitions() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.request_rework("a").unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Reworking));
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        assert_eq!(schedule.status("a"), Some(TaskStatus::Completed));
    }

    #[test]
    fn test_schedule_fail_task_skips_downstream_only() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        // b、c 已 Ready；b 失败后 d 应被跳过，c 不受影响
        let skipped = schedule.fail_task("b").unwrap();
        assert_eq!(skipped, vec!["d".to_string()]);
        assert_eq!(schedule.status("b"), Some(TaskStatus::Failed));
        assert_eq!(schedule.status("d"), Some(TaskStatus::Skipped));
        assert_eq!(schedule.status("c"), Some(TaskStatus::Ready));
        assert!(schedule.ready_tasks().contains(&"c".to_string()));
        assert!(!schedule.ready_tasks().contains(&"b".to_string()));

        // 已完成任务不可再次标记失败
        let err = schedule.fail_task("a").unwrap_err();
        assert!(matches!(err, ScheduleError::InvalidTransition { .. }));
    }

    #[test]
    fn test_schedule_invalid_transitions_and_unknown_task() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        let err = schedule.start_task("b").unwrap_err();
        assert!(matches!(
            err,
            ScheduleError::InvalidTransition {
                from: TaskStatus::Pending,
                to: TaskStatus::Running,
                ..
            }
        ));
        assert!(matches!(
            schedule.start_task("missing").unwrap_err(),
            ScheduleError::UnknownTask(id) if id == "missing"
        ));
        assert!(schedule.complete_task("a").is_err());
    }

    #[test]
    fn test_schedule_cancel_all_keeps_terminal_statuses() {
        let mut schedule = DagSchedule::from_plan(&sample_plan()).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        schedule.start_task("b").unwrap();
        let cancelled = schedule.cancel_all();
        assert_eq!(
            cancelled,
            vec!["b".to_string(), "c".to_string(), "d".to_string()]
        );
        assert_eq!(schedule.status("a"), Some(TaskStatus::Completed));
        assert_eq!(schedule.status("b"), Some(TaskStatus::Cancelled));
        assert!(schedule.is_finished());
    }

    #[test]
    fn test_schedule_next_runnable_uses_priority_within_ready() {
        let mut plan = sample_plan();
        plan.tasks[2].priority = 0; // c 优先级高于 b（默认 0 与 0 相同，让 b 更低优先级）
        plan.tasks[1].priority = 9; // b 后续调度
        let mut schedule = DagSchedule::from_plan(&plan).unwrap();
        schedule.start_task("a").unwrap();
        schedule.begin_verification("a").unwrap();
        schedule.complete_task("a").unwrap();
        assert_eq!(schedule.next_runnable(0, 1), vec!["c".to_string()]);
        assert_eq!(
            schedule.next_runnable(0, 2),
            vec!["c".to_string(), "b".to_string()]
        );
    }
}
