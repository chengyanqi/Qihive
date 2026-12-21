//! 任务 DAG：依赖校验、拓扑分层、就绪计算、下游传播与写入范围冲突检测。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use thiserror::Error;

use super::model::{Plan, Task, TaskId};

/// 任务依赖图默认允许的最大依赖深度（边数，无依赖任务深度为 0）
pub const DEFAULT_MAX_DEPTH: usize = 16;

/// DAG 构建与校验错误
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DagError {
    /// 任务 ID 重复
    #[error("任务 ID 重复：{0}")]
    DuplicateTaskId(String),
    /// 依赖了不存在的任务
    #[error("任务 {task} 依赖了不存在的任务 {dependency}")]
    UnknownDependency { task: String, dependency: String },
    /// 任务依赖自身
    #[error("任务 {0} 不能依赖自身")]
    SelfDependency(String),
    /// 同一依赖被重复声明
    #[error("任务 {task} 重复声明了依赖 {dependency}")]
    DuplicateDependency { task: String, dependency: String },
    /// 依赖关系存在环
    #[error("任务依赖存在环：{}", format_cycle(.0))]
    Cycle(Vec<String>),
    /// 依赖深度超过上限
    #[error("任务 {task} 的依赖深度 {depth} 超过上限 {max}")]
    DepthLimitExceeded {
        task: String,
        depth: usize,
        max: usize,
    },
}

fn format_cycle(path: &[String]) -> String {
    path.join(" -> ")
}

/// 写入范围冲突描述（无依赖关系的两个任务可能修改同一路径前缀）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeConflict {
    pub task_a: TaskId,
    pub task_b: TaskId,
    /// 发生重叠的范围对（a 的范围，b 的范围）
    pub overlaps: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
struct DagNode {
    task: Task,
    depth: usize,
}

/// 已校验通过的任务依赖图
#[derive(Debug, Clone)]
pub struct Dag {
    nodes: BTreeMap<TaskId, DagNode>,
    topo_order: Vec<TaskId>,
    layers: Vec<Vec<TaskId>>,
    positions: BTreeMap<TaskId, usize>,
    dependents: BTreeMap<TaskId, Vec<TaskId>>,
}

impl Dag {
    /// 使用默认最大深度构建 DAG
    pub fn build(tasks: &[Task]) -> Result<Self, Vec<DagError>> {
        Self::build_with_depth_limit(tasks, DEFAULT_MAX_DEPTH)
    }

    /// 从已通过校验的计划构建 DAG
    pub fn from_plan(plan: &Plan) -> Result<Self, Vec<DagError>> {
        Self::build(&plan.tasks)
    }

    /// 使用指定的最大依赖深度构建 DAG，收集全部依赖错误。
    pub fn build_with_depth_limit(tasks: &[Task], max_depth: usize) -> Result<Self, Vec<DagError>> {
        let (unique, id_to_index, mut errors) = collect_unique_tasks(tasks);
        validate_dependency_references(&unique, &id_to_index, &mut errors);
        if !errors.is_empty() {
            return Err(errors);
        }
        let (topo, depth_by_index) = kahn_topological_sort(&unique, &id_to_index);
        if topo.len() < unique.len() {
            let path = find_cycle(&unique, &id_to_index).unwrap_or_default();
            return Err(vec![DagError::Cycle(path)]);
        }
        let depth_errors: Vec<DagError> = unique
            .iter()
            .enumerate()
            .filter(|(index, _)| depth_by_index[*index] > max_depth)
            .map(|(index, (_, task))| DagError::DepthLimitExceeded {
                task: task.id.clone(),
                depth: depth_by_index[index],
                max: max_depth,
            })
            .collect();
        if !depth_errors.is_empty() {
            return Err(depth_errors);
        }
        Ok(assemble_dag(&unique, &topo, &depth_by_index))
    }

    /// 任务数量
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// 是否没有任务
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// 按 ID 查找任务
    pub fn task(&self, id: &str) -> Option<&Task> {
        self.nodes.get(id).map(|node| &node.task)
    }

    /// 按拓扑顺序遍历任务
    pub fn tasks(&self) -> impl Iterator<Item = &Task> {
        self.topo_order
            .iter()
            .filter_map(|id| self.nodes.get(id).map(|node| &node.task))
    }

    /// 拓扑顺序（同层内按计划原始顺序排列）
    pub fn topo_order(&self) -> &[TaskId] {
        &self.topo_order
    }

    /// 拓扑分层：第 0 层为无依赖任务
    pub fn layers(&self) -> &[Vec<TaskId>] {
        &self.layers
    }

    /// 任务的直接依赖
    pub fn dependencies(&self, id: &str) -> &[TaskId] {
        self.nodes
            .get(id)
            .map(|node| node.task.depends_on.as_slice())
            .unwrap_or(&[])
    }

    /// 直接依赖该任务的下游任务
    pub fn dependents(&self, id: &str) -> &[TaskId] {
        self.dependents.get(id).map(Vec::as_slice).unwrap_or(&[])
    }

    /// 任务深度（无依赖任务为 0）
    pub fn depth(&self, id: &str) -> Option<usize> {
        self.nodes.get(id).map(|node| node.depth)
    }

    /// 任务在拓扑顺序中的位置
    pub fn position(&self, id: &str) -> Option<usize> {
        self.positions.get(id).copied()
    }

    /// 计算当前已完成集合下已就绪的任务（未完成且所有依赖均已完成），
    /// 按「优先级升序、拓扑位置升序」排序。
    pub fn ready_tasks(&self, completed: &BTreeSet<TaskId>) -> Vec<TaskId> {
        let mut ready: Vec<(u8, usize, &TaskId)> = self
            .topo_order
            .iter()
            .enumerate()
            .filter(|(_, id)| !completed.contains(*id))
            .filter(|(_, id)| {
                self.task(id)
                    .map(|task| task.depends_on.iter().all(|dep| completed.contains(dep)))
                    .unwrap_or(false)
            })
            .map(|(position, id)| {
                let priority = self.task(id).map(|task| task.priority).unwrap_or(0);
                (priority, position, id)
            })
            .collect();
        ready.sort_by_key(|(priority, position, _)| (*priority, *position));
        ready.into_iter().map(|(_, _, id)| id.clone()).collect()
    }

    /// 返回某任务的严格下游集合（不含自身）
    pub fn downstream(&self, id: &str) -> BTreeSet<TaskId> {
        let mut result = BTreeSet::new();
        let mut stack: Vec<TaskId> = self.dependents(id).to_vec();
        while let Some(current) = stack.pop() {
            if result.insert(current.clone()) {
                stack.extend(self.dependents(&current).iter().cloned());
            }
        }
        result
    }

    /// `task` 是否（直接或间接）依赖 `ancestor`
    pub fn depends_on_transitively(&self, task: &str, ancestor: &str) -> bool {
        let mut visited = HashSet::new();
        let mut stack: Vec<&str> = self.dependencies(task).iter().map(String::as_str).collect();
        while let Some(current) = stack.pop() {
            if current == ancestor {
                return true;
            }
            if !visited.insert(current) {
                continue;
            }
            stack.extend(self.dependencies(current).iter().map(String::as_str));
        }
        false
    }

    /// 找出所有「无依赖关系但写入范围重叠」的任务对。
    ///
    /// 互不依赖的任务可能并行执行，若 `write_scope` 重叠则可能互相覆盖或造成合并冲突。
    pub fn write_scope_conflicts(&self) -> Vec<ScopeConflict> {
        let tasks: Vec<&Task> = self.tasks().collect();
        let mut conflicts = Vec::new();
        for (left_index, left) in tasks.iter().enumerate() {
            for right in tasks.iter().skip(left_index + 1) {
                if self.depends_on_transitively(&right.id, &left.id)
                    || self.depends_on_transitively(&left.id, &right.id)
                {
                    continue;
                }
                let overlaps = scope_overlaps(&left.write_scope, &right.write_scope);
                if !overlaps.is_empty() {
                    conflicts.push(ScopeConflict {
                        task_a: left.id.clone(),
                        task_b: right.id.clone(),
                        overlaps,
                    });
                }
            }
        }
        conflicts
    }
}

/// 计算两个写入范围列表之间的重叠对
fn scope_overlaps(left: &[String], right: &[String]) -> Vec<(String, String)> {
    let mut overlaps = Vec::new();
    for left_scope in left {
        for right_scope in right {
            if scopes_overlap(left_scope, right_scope) {
                overlaps.push((left_scope.clone(), right_scope.clone()));
            }
        }
    }
    overlaps
}

/// 判断两个规范化后的相对路径前缀是否重叠。
///
/// - `"."` 代表整个仓库，与任意范围重叠；
/// - `"src"` 与 `"src/a.rs"` 重叠；
/// - `"src/a.rs"` 与 `"src/ab.rs"` 不重叠（前缀按路径分隔符边界判断）。
pub fn scopes_overlap(left: &str, right: &str) -> bool {
    let left = left.trim().trim_end_matches('/');
    let right = right.trim().trim_end_matches('/');
    scope_contains(left, right) || scope_contains(right, left)
}

fn scope_contains(prefix: &str, path: &str) -> bool {
    if prefix == "." || path == "." {
        return true;
    }
    if prefix.is_empty() || path.is_empty() {
        return false;
    }
    if prefix == path {
        return true;
    }
    path.strip_prefix(prefix)
        .map(|rest| rest.starts_with('/'))
        .unwrap_or(false)
}

type UniqueTasks<'a> = Vec<(usize, &'a Task)>;

fn collect_unique_tasks(
    tasks: &[Task],
) -> (UniqueTasks<'_>, HashMap<String, usize>, Vec<DagError>) {
    let mut unique: Vec<(usize, &Task)> = Vec::new();
    let mut id_to_index: HashMap<String, usize> = HashMap::new();
    let mut duplicates = HashSet::new();
    let mut errors = Vec::new();
    for (index, task) in tasks.iter().enumerate() {
        if id_to_index.contains_key(&task.id) {
            if duplicates.insert(task.id.clone()) {
                errors.push(DagError::DuplicateTaskId(task.id.clone()));
            }
            continue;
        }
        id_to_index.insert(task.id.clone(), unique.len());
        unique.push((index, task));
    }
    (unique, id_to_index, errors)
}

fn validate_dependency_references(
    unique: &[(usize, &Task)],
    id_to_index: &HashMap<String, usize>,
    errors: &mut Vec<DagError>,
) {
    for (_, task) in unique {
        let mut seen_dependencies = HashSet::new();
        for dependency in &task.depends_on {
            if dependency == &task.id {
                errors.push(DagError::SelfDependency(task.id.clone()));
                continue;
            }
            if !seen_dependencies.insert(dependency.as_str()) {
                errors.push(DagError::DuplicateDependency {
                    task: task.id.clone(),
                    dependency: dependency.clone(),
                });
                continue;
            }
            if !id_to_index.contains_key(dependency) {
                errors.push(DagError::UnknownDependency {
                    task: task.id.clone(),
                    dependency: dependency.clone(),
                });
            }
        }
    }
}

fn kahn_topological_sort(
    unique: &[(usize, &Task)],
    id_to_index: &HashMap<String, usize>,
) -> (Vec<usize>, Vec<usize>) {
    let count = unique.len();
    let mut indegree: Vec<usize> = unique
        .iter()
        .map(|(_, task)| task.depends_on.len())
        .collect();
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); count];
    for (index, (_, task)) in unique.iter().enumerate() {
        for dependency in &task.depends_on {
            if let Some(&dep_index) = id_to_index.get(dependency) {
                dependents[dep_index].push(index);
            }
        }
    }
    // 就绪队列按 (深度, 原始顺序, 索引) 排序，保证同层按计划原始顺序输出
    let mut ready: BTreeSet<(usize, usize, usize)> = unique
        .iter()
        .enumerate()
        .filter(|(index, _)| indegree[*index] == 0)
        .map(|(index, (original, _))| (0usize, *original, index))
        .collect();
    let mut order = Vec::with_capacity(count);
    let mut depths = vec![0usize; count];
    while let Some((depth, _, index)) = ready.pop_first() {
        depths[index] = depth;
        order.push(index);
        for &dependent in &dependents[index] {
            indegree[dependent] -= 1;
            if indegree[dependent] == 0 {
                // 所有依赖均已处理，可以直接取出它们的深度
                let next_depth = unique[dependent]
                    .1
                    .depends_on
                    .iter()
                    .filter_map(|dep| id_to_index.get(dep))
                    .map(|dep_index| depths[*dep_index] + 1)
                    .max()
                    .unwrap_or(0);
                let original = unique[dependent].0;
                ready.insert((next_depth, original, dependent));
            }
        }
    }
    (order, depths)
}

fn find_cycle(
    unique: &[(usize, &Task)],
    id_to_index: &HashMap<String, usize>,
) -> Option<Vec<String>> {
    let count = unique.len();
    let mut state = vec![0u8; count]; // 0 未访问，1 访问中，2 已完成
    let mut stack: Vec<usize> = Vec::new();
    for start in 0..count {
        if state[start] == 0 {
            if let Some(cycle) = cycle_dfs(start, unique, id_to_index, &mut state, &mut stack) {
                let mut ids: Vec<String> = cycle
                    .iter()
                    .map(|index| unique[*index].1.id.clone())
                    .collect();
                if let Some(first) = ids.first().cloned() {
                    ids.push(first);
                }
                return Some(ids);
            }
        }
    }
    None
}

fn cycle_dfs(
    index: usize,
    unique: &[(usize, &Task)],
    id_to_index: &HashMap<String, usize>,
    state: &mut [u8],
    stack: &mut Vec<usize>,
) -> Option<Vec<usize>> {
    state[index] = 1;
    stack.push(index);
    for dependency in &unique[index].1.depends_on {
        let Some(&dep_index) = id_to_index.get(dependency) else {
            continue;
        };
        if state[dep_index] == 1 {
            if let Some(position) = stack.iter().position(|item| *item == dep_index) {
                return Some(stack[position..].to_vec());
            }
        } else if state[dep_index] == 0 {
            if let Some(cycle) = cycle_dfs(dep_index, unique, id_to_index, state, stack) {
                return Some(cycle);
            }
        }
    }
    stack.pop();
    state[index] = 2;
    None
}

fn assemble_dag(unique: &[(usize, &Task)], topo: &[usize], depth_by_index: &[usize]) -> Dag {
    let mut nodes = BTreeMap::new();
    let mut topo_order = Vec::with_capacity(topo.len());
    let mut positions = BTreeMap::new();
    let max_depth = depth_by_index.iter().copied().max().unwrap_or(0);
    let mut layers: Vec<Vec<TaskId>> = vec![Vec::new(); max_depth + 1];
    for &index in topo {
        let task = unique[index].1;
        let depth = depth_by_index[index];
        positions.insert(task.id.clone(), topo_order.len());
        topo_order.push(task.id.clone());
        layers[depth].push(task.id.clone());
        nodes.insert(
            task.id.clone(),
            DagNode {
                task: task.clone(),
                depth,
            },
        );
    }
    let mut dependents: BTreeMap<TaskId, Vec<TaskId>> = BTreeMap::new();
    for &index in topo {
        let task = unique[index].1;
        for dependency in &task.depends_on {
            dependents
                .entry(dependency.clone())
                .or_default()
                .push(task.id.clone());
        }
    }
    Dag {
        nodes,
        topo_order,
        layers,
        positions,
        dependents,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str, deps: &[&str]) -> Task {
        Task {
            id: id.to_string(),
            title: format!("任务 {id}"),
            description: format!("描述 {id}"),
            acceptance_criteria: vec!["完成".to_string()],
            kind: Default::default(),
            depends_on: deps.iter().map(|item| item.to_string()).collect(),
            files_hint: Vec::new(),
            write_scope: Vec::new(),
            verify_commands: Vec::new(),
            max_attempts: None,
            priority: 0,
        }
    }

    fn id_set(ids: &[&str]) -> BTreeSet<TaskId> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    #[test]
    fn test_dag_build_layers_topo_and_relations() {
        let tasks = vec![
            task("a", &[]),
            task("b", &["a"]),
            task("c", &["a"]),
            task("d", &["b", "c"]),
        ];
        let dag = Dag::build(&tasks).expect("DAG 应合法");
        assert_eq!(dag.len(), 4);
        assert_eq!(dag.topo_order(), &["a", "b", "c", "d"]);
        assert_eq!(
            dag.layers(),
            &vec![
                vec!["a".to_string()],
                vec!["b".to_string(), "c".to_string()],
                vec!["d".to_string()],
            ]
        );
        assert_eq!(dag.dependencies("d"), &["b".to_string(), "c".to_string()]);
        assert_eq!(dag.dependents("a"), &["b".to_string(), "c".to_string()]);
        assert_eq!(dag.depth("a"), Some(0));
        assert_eq!(dag.depth("d"), Some(2));
        let downstream = dag.downstream("a");
        assert_eq!(downstream, id_set(&["b", "c", "d"]));
        assert!(dag.depends_on_transitively("d", "a"));
        assert!(!dag.depends_on_transitively("a", "d"));
        assert!(!dag.downstream("d").contains("d"));
    }

    #[test]
    fn test_dag_reports_duplicate_self_unknown_and_duplicate_dependency() {
        let tasks = vec![
            task("a", &["a", "missing", "missing"]),
            task("a", &[]),
            task("b", &["a"]),
            task("b", &["a"]),
        ];
        let errors = Dag::build(&tasks).unwrap_err();
        assert!(errors
            .iter()
            .any(|err| matches!(err, DagError::DuplicateTaskId(id) if id == "a")));
        assert!(errors
            .iter()
            .any(|err| matches!(err, DagError::DuplicateTaskId(id) if id == "b")));
        assert!(errors
            .iter()
            .any(|err| matches!(err, DagError::SelfDependency(id) if id == "a")));
        assert!(errors.iter().any(|err| matches!(
            err,
            DagError::UnknownDependency { task, dependency } if task == "a" && dependency == "missing"
        )));
        assert!(errors.iter().any(|err| matches!(
            err,
            DagError::DuplicateDependency { task, dependency } if task == "a" && dependency == "missing"
        )));
    }

    #[test]
    fn test_dag_detects_cycle_with_path() {
        let tasks = vec![task("a", &["c"]), task("b", &["a"]), task("c", &["b"])];
        let errors = Dag::build(&tasks).unwrap_err();
        assert_eq!(errors.len(), 1);
        match &errors[0] {
            DagError::Cycle(path) => {
                assert_eq!(path.first(), path.last());
                assert_eq!(path.len(), 4);
                for id in ["a", "b", "c"] {
                    assert!(
                        path.contains(&id.to_string()),
                        "环路径应包含 {id}：{path:?}"
                    );
                }
            }
            other => panic!("应返回环错误，实际：{other:?}"),
        }
    }

    #[test]
    fn test_dag_ready_tasks_respects_priority_and_dependencies() {
        let mut tasks = vec![
            task("a", &[]),
            task("b", &["a"]),
            task("c", &["a"]),
            task("d", &["b", "c"]),
        ];
        tasks[2].priority = 0; // c
        tasks[1].priority = 5; // b
        let dag = Dag::build(&tasks).unwrap();
        assert_eq!(dag.ready_tasks(&id_set(&[])), vec!["a".to_string()]);
        assert_eq!(
            dag.ready_tasks(&id_set(&["a"])),
            vec!["c".to_string(), "b".to_string()]
        );
        assert_eq!(
            dag.ready_tasks(&id_set(&["a", "b", "c"])),
            vec!["d".to_string()]
        );
        assert!(dag.ready_tasks(&id_set(&["a", "b", "c", "d"])).is_empty());
    }

    #[test]
    fn test_dag_depth_limit() {
        let mut tasks = vec![task("t0", &[])];
        for index in 1..=17 {
            let dep = format!("t{}", index - 1);
            tasks.push(task(&format!("t{index}"), &[dep.as_str()]));
        }
        let errors = Dag::build(&tasks).unwrap_err();
        assert!(errors.iter().any(|err| matches!(
            err,
            DagError::DepthLimitExceeded { task, depth: 17, max: 16 } if task == "t17"
        )));
        assert!(Dag::build_with_depth_limit(&tasks[..4], 3).is_ok());
        assert!(Dag::build_with_depth_limit(&tasks[..4], 1).is_err());
    }

    #[test]
    fn test_scope_overlap_prefix_boundaries() {
        assert!(scopes_overlap("src", "src/a.rs"));
        assert!(scopes_overlap("src/", "src/a.rs"));
        assert!(scopes_overlap("src/a.rs", "src/a.rs"));
        assert!(scopes_overlap(".", "docs/a.md"));
        assert!(!scopes_overlap("src/a.rs", "src/ab.rs"));
        assert!(!scopes_overlap("src/a", "src/b"));
    }

    #[test]
    fn test_dag_write_scope_conflicts_ignore_dependency_pairs() {
        let mut a = task("a", &[]);
        a.write_scope = vec!["src".into()];
        let mut b = task("b", &[]);
        b.write_scope = vec!["src/b.rs".into()];
        let mut c = task("c", &["a"]);
        c.write_scope = vec!["src/a.rs".into()];
        let dag = Dag::build(&[a, b, c]).unwrap();
        let conflicts = dag.write_scope_conflicts();
        // a 与 b 无依赖且范围重叠 -> 冲突；a 与 c 有依赖、b 与 c 范围不重叠 -> 不算冲突
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].task_a, "a");
        assert_eq!(conflicts[0].task_b, "b");
        assert_eq!(
            conflicts[0].overlaps,
            vec![("src".into(), "src/b.rs".into())]
        );
    }
}
