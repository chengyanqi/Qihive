//! `qihive diff <run-id> [--task <id>] [--stat] [--output <path>]`：
//! 查看某次 Run 或某个任务的改动，并支持按文件统计与导出补丁。

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::cli::DiffArgs;
use crate::cluster::model::{Plan, TaskSnapshot};
use crate::cluster::store::{read_tasks_from_dir, runs_dir};
use crate::error::{AppError, AppResult};

/// 一个文件的增删行统计
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FileStat {
    additions: u64,
    deletions: u64,
}

/// 单个补丁来源（任务或集成分支）的统计结果
#[derive(Debug, Clone)]
struct PatchSource {
    label: String,
    patch: String,
}

/// 执行 `qihive diff`，返回退出码（0 成功；出错由上层返回 1）
pub fn run_diff_command(args: &DiffArgs, home: &Path) -> AppResult<i32> {
    if let Some(task_id) = &args.task {
        validate_task_id(task_id)?;
    }
    let run_dir = runs_dir(home).join(&args.run_id);
    if !run_dir.is_dir() {
        return Err(AppError::msg(format!(
            "Run 不存在：{}（查找路径：{}）",
            args.run_id,
            run_dir.display()
        )));
    }
    let plan = read_optional_plan(&run_dir)?;
    let tasks = read_tasks_from_dir(&run_dir).unwrap_or_default();
    let patches_dir = run_dir.join("patches");
    let integration_patch_path = run_dir.join("integration.diff");

    let (sources, export_text) = if let Some(task_id) = &args.task {
        let source = load_task_source(&patches_dir, &plan, &tasks, task_id)?;
        let export = source
            .as_ref()
            .map(|item| item.patch.clone())
            .unwrap_or_default();
        (source.into_iter().collect::<Vec<_>>(), export)
    } else if let Ok(text) = fs::read_to_string(&integration_patch_path) {
        if !text.trim().is_empty() {
            let source = PatchSource {
                label: "集成分支（integration.diff）".to_string(),
                patch: text.clone(),
            };
            (vec![source], text)
        } else {
            let (sources, export) = load_run_sources(&patches_dir, &plan, &tasks)?;
            (sources, export)
        }
    } else {
        load_run_sources(&patches_dir, &plan, &tasks)?
    };

    if let Some(output) = &args.output {
        let target = resolve_output_path(output)?;
        if let Some(parent) = target.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|err| {
                    AppError::msg(format!("创建导出目录失败（{}）：{err}", parent.display()))
                })?;
            }
        }
        fs::write(&target, export_text.as_bytes())
            .map_err(|err| AppError::msg(format!("导出补丁失败（{}）：{err}", target.display())))?;
        println!("已导出补丁：{}", target.display());
    }

    if args.stat {
        if sources.is_empty() {
            println!("暂无可统计的改动（任务未完成或没有改动）");
            return Ok(0);
        }
        for source in &sources {
            print_source_stat(source);
        }
        return Ok(0);
    }

    if args.output.is_none() {
        if sources.is_empty() {
            println!("该 Run 暂无可查看的补丁（任务未完成或没有改动）");
            return Ok(0);
        }
        for (index, source) in sources.iter().enumerate() {
            if index > 0 {
                println!();
            }
            println!("# ===== {} =====", source.label);
            print!("{}", source.patch);
            if !source.patch.ends_with('\n') {
                println!();
            }
        }
    }
    Ok(0)
}

fn read_optional_plan(run_dir: &Path) -> AppResult<Option<Plan>> {
    let path = run_dir.join("plan.json");
    if !path.exists() {
        return Ok(None);
    }
    let text = fs::read_to_string(&path).map_err(|err| {
        AppError::msg(format!("读取 plan.json 失败（{}）：{err}", path.display()))
    })?;
    let plan = serde_json::from_str::<Plan>(&text).map_err(|err| {
        AppError::msg(format!("解析 plan.json 失败（{}）：{err}", path.display()))
    })?;
    Ok(Some(plan))
}

fn load_task_source(
    patches_dir: &Path,
    plan: &Option<Plan>,
    tasks: &[TaskSnapshot],
    task_id: &str,
) -> AppResult<Option<PatchSource>> {
    let title = plan
        .as_ref()
        .and_then(|plan| plan.task(task_id))
        .map(|task| task.title.clone())
        .or_else(|| {
            tasks
                .iter()
                .find(|item| item.task_id == task_id)
                .map(|item| item.title.clone())
        });
    let patch_path = patches_dir.join(format!("{task_id}.diff"));
    if patch_path.exists() {
        let patch = fs::read_to_string(&patch_path).map_err(|err| {
            AppError::msg(format!(
                "读取任务补丁失败（{}）：{err}",
                patch_path.display()
            ))
        })?;
        let label = match &title {
            Some(title) => format!("任务 {task_id}：{title}"),
            None => format!("任务 {task_id}"),
        };
        return Ok(Some(PatchSource { label, patch }));
    }
    if title.is_none() {
        return Err(AppError::msg(format!(
            "Run 中不存在任务 {task_id}（无计划记录、任务快照或补丁文件）"
        )));
    }
    Ok(None)
}

fn load_run_sources(
    patches_dir: &Path,
    plan: &Option<Plan>,
    tasks: &[TaskSnapshot],
) -> AppResult<(Vec<PatchSource>, String)> {
    let mut ordered: Vec<(String, String)> = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    if let Some(plan) = plan {
        let order: Vec<String> = match crate::cluster::Dag::from_plan(plan) {
            Ok(dag) => dag.topo_order().to_vec(),
            Err(_) => plan.tasks.iter().map(|task| task.id.clone()).collect(),
        };
        for task_id in order {
            if let Some(task) = plan.task(&task_id) {
                seen.insert(task_id.clone());
                ordered.push((task_id, task.title.clone()));
            }
        }
    }
    for snapshot in tasks {
        if seen.insert(snapshot.task_id.clone()) {
            ordered.push((snapshot.task_id.clone(), snapshot.title.clone()));
        }
    }
    let mut sources = Vec::new();
    let mut export_parts = Vec::new();
    for (task_id, title) in ordered {
        let path = patches_dir.join(format!("{task_id}.diff"));
        if !path.exists() {
            continue;
        }
        let patch = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取任务补丁失败（{}）：{err}", path.display()))
        })?;
        if patch.trim().is_empty() {
            continue;
        }
        export_parts.push(patch.clone());
        sources.push(PatchSource {
            label: format!("任务 {task_id}：{title}"),
            patch,
        });
    }
    let mut export = export_parts.join("\n");
    if !export.is_empty() && !export.ends_with('\n') {
        export.push('\n');
    }
    Ok((sources, export))
}

fn resolve_output_path(output: &Path) -> AppResult<PathBuf> {
    if output.is_absolute() {
        return Ok(output.to_path_buf());
    }
    let cwd = std::env::current_dir()
        .map_err(|err| AppError::msg(format!("无法获取当前工作目录：{err}")))?;
    Ok(cwd.join(output))
}

fn validate_task_id(task_id: &str) -> AppResult<()> {
    if task_id.is_empty()
        || task_id.contains('/')
        || task_id.contains('\\')
        || task_id.contains("..")
        || task_id.chars().any(char::is_whitespace)
    {
        return Err(AppError::msg(format!("任务 ID 不合法：{task_id}")));
    }
    Ok(())
}

fn print_source_stat(source: &PatchSource) {
    let stats = parse_patch_stat(&source.patch);
    if stats.is_empty() {
        println!("{}：无文件改动", source.label);
        return;
    }
    let mut total_add = 0u64;
    let mut total_del = 0u64;
    println!("{}：", source.label);
    for (file, stat) in &stats {
        total_add = total_add.saturating_add(stat.additions);
        total_del = total_del.saturating_add(stat.deletions);
        println!("  {} | +{} -{}", file, stat.additions, stat.deletions);
    }
    println!(
        "  合计：{} 个文件，+{} / -{}",
        stats.len(),
        total_add,
        total_del
    );
}

fn parse_patch_stat(patch: &str) -> BTreeMap<String, FileStat> {
    let mut stats: BTreeMap<String, FileStat> = BTreeMap::new();
    let mut current: Option<String> = None;
    for line in patch.lines() {
        if let Some(rest) = line.strip_prefix("+++ ") {
            let path = rest.trim();
            if path == "/dev/null" {
                current = None;
            } else {
                let path = path.strip_prefix("b/").unwrap_or(path).to_string();
                stats.entry(path.clone()).or_default();
                current = Some(path);
            }
            continue;
        }
        if line.starts_with("--- ") {
            continue;
        }
        let Some(file) = &current else {
            continue;
        };
        if line.starts_with('+') {
            if let Some(stat) = stats.get_mut(file) {
                stat.additions += 1;
            }
        } else if line.starts_with('-') {
            if let Some(stat) = stats.get_mut(file) {
                stat.deletions += 1;
            }
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_patch_stat_counts_additions_and_deletions() {
        let patch = "diff --git a/a.txt b/a.txt\n--- a/a.txt\n+++ b/a.txt\n@@ -1,2 +1,2 @@\n-old\n+new\n keep\n";
        let stats = parse_patch_stat(patch);
        assert_eq!(stats.len(), 1);
        let stat = stats.get("a.txt").unwrap();
        assert_eq!(stat.additions, 1);
        assert_eq!(stat.deletions, 1);
    }

    #[test]
    fn test_validate_task_id_rejects_path_traversal() {
        assert!(validate_task_id("t1").is_ok());
        assert!(validate_task_id("../evil").is_err());
        assert!(validate_task_id("a/b").is_err());
        assert!(validate_task_id("").is_err());
    }
}
