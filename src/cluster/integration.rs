//! M1.5 集成分支合并：把成功任务分支按拓扑顺序合并到 `qihive/integration/<run-id>`。
//!
//! 安全约束：
//! - 只创建/更新 `qihive/integration/<run-id>` 分支，绝不修改 `main` 或用户当前分支，绝不 push；
//! - 合并操作在 `<QIHIVE_HOME>/worktrees/<run-id>/integration-merge` 临时 worktree 内进行，
//!   结束后移除临时 worktree 但保留集成分支与 `integration.diff`；
//! - 发生冲突时中止当前合并、保留冲突文件与 git 输出摘要，并继续尝试后续任务分支，
//!   各任务原有分支与补丁保持不变。

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use super::dag::Dag;
use super::model::{
    MergeConflict, MergeReport, MergeSkipped, MergeStrategy, MergeTaskStatus, MergedTask, Plan,
    RunMeta, TaskSnapshot, TaskStatus,
};
use super::store::run_dir;
use crate::error::{AppError, AppResult};

/// 集成分支名：`qihive/integration/<run-id>`
pub fn integration_branch_name(run_id: &str) -> String {
    format!("qihive/integration/{run_id}")
}

/// 执行集成合并（由调度器在 finalize 阶段调用）
pub fn integrate_run(
    home: &Path,
    run: &RunMeta,
    plan: &Plan,
    tasks: &[TaskSnapshot],
) -> AppResult<MergeReport> {
    validate_run_id(&run.run_id)?;
    let integration_branch = integration_branch_name(&run.run_id);
    let repo_root = PathBuf::from(&run.repo_root);
    if !repo_root.is_dir() {
        return Err(AppError::msg(format!(
            "仓库目录不存在，无法执行集成合并：{}",
            repo_root.display()
        )));
    }
    let git = GitRunner::new(home);
    let worktree_path = home
        .join("worktrees")
        .join(&run.run_id)
        .join("integration-merge");
    prepare_integration_worktree(
        &git,
        &repo_root,
        &worktree_path,
        &integration_branch,
        &run.base_commit,
    )?;

    let topo_order = topo_task_order(plan);
    let mut report = MergeReport {
        strategy: MergeStrategy::Integration,
        integration_branch: integration_branch.clone(),
        base_commit: run.base_commit.clone(),
        merged_tasks: Vec::new(),
        skipped_tasks: Vec::new(),
        conflicts: Vec::new(),
        errors: Vec::new(),
        integration_diff_path: None,
        diff_stat: String::new(),
    };
    let merge_result = merge_tasks(
        &git,
        &repo_root,
        &worktree_path,
        &integration_branch,
        run,
        &topo_order,
        tasks,
        &mut report,
    );
    // 无论合并过程是否出错，都尽量导出当前集成分支相对基线的 diff
    let diff_result = export_integration_diff(
        &git,
        &worktree_path,
        &run.run_id,
        &run.base_commit,
        home,
        &mut report,
    );
    cleanup_worktree(&git, &repo_root, &worktree_path);
    merge_result?;
    diff_result?;
    Ok(report)
}

fn validate_run_id(run_id: &str) -> AppResult<()> {
    if run_id.is_empty()
        || run_id.contains('/')
        || run_id.contains('\\')
        || run_id.contains("..")
        || run_id.chars().any(char::is_whitespace)
    {
        return Err(AppError::msg(format!(
            "Run ID 不合法，拒绝创建集成分支：{run_id}"
        )));
    }
    Ok(())
}

fn topo_task_order(plan: &Plan) -> Vec<String> {
    match Dag::from_plan(plan) {
        Ok(dag) => dag.topo_order().to_vec(),
        Err(_) => plan.tasks.iter().map(|task| task.id.clone()).collect(),
    }
}

fn prepare_integration_worktree(
    git: &GitRunner,
    repo_root: &Path,
    worktree_path: &Path,
    integration_branch: &str,
    base_commit: &str,
) -> AppResult<()> {
    // 清理同一 Run 之前遗留的集成临时 worktree
    let _ = git.run(repo_root, &["worktree", "prune"]);
    if worktree_path.exists() {
        let path_text = worktree_path.to_string_lossy().into_owned();
        let _ = git.run(repo_root, &["worktree", "remove", "--force", &path_text]);
        if worktree_path.exists() {
            fs::remove_dir_all(worktree_path).map_err(|err| {
                AppError::msg(format!(
                    "清理遗留集成 worktree 失败（{}）：{err}",
                    worktree_path.display()
                ))
            })?;
        }
    }
    if let Some(parent) = worktree_path.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            AppError::msg(format!(
                "创建集成 worktree 父目录失败（{}）：{err}",
                parent.display()
            ))
        })?;
    }
    // 仅删除本 Run 专属的集成分支（不会触碰 main 或其他 qihive/* 任务分支）
    let branch_ref = format!("refs/heads/{integration_branch}");
    let exists = git
        .run(repo_root, &["show-ref", "--verify", "--quiet", &branch_ref])
        .map(|output| output.status.success())
        .unwrap_or(false);
    if exists {
        let deleted = git.run(repo_root, &["branch", "-D", integration_branch])?;
        if !deleted.status.success() {
            return Err(AppError::msg(format!(
                "删除旧集成分支失败（{integration_branch}）：{}",
                stderr_summary(&deleted)
            )));
        }
    }
    let path_text = worktree_path.to_string_lossy().into_owned();
    let added = git.run(
        repo_root,
        &[
            "worktree",
            "add",
            "-b",
            integration_branch,
            &path_text,
            base_commit,
        ],
    )?;
    if !added.status.success() {
        return Err(AppError::msg(format!(
            "创建集成分支 worktree 失败（分支 {integration_branch}，基线 {base_commit}）：{}",
            stderr_summary(&added)
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn merge_tasks(
    git: &GitRunner,
    repo_root: &Path,
    worktree_path: &Path,
    integration_branch: &str,
    run: &RunMeta,
    topo_order: &[String],
    tasks: &[TaskSnapshot],
    report: &mut MergeReport,
) -> AppResult<()> {
    for task_id in topo_order {
        let Some(snapshot) = tasks.iter().find(|item| item.task_id == *task_id) else {
            report.skipped_tasks.push(MergeSkipped {
                task_id: task_id.clone(),
                branch: None,
                reason: "缺少任务快照".to_string(),
            });
            continue;
        };
        let branch = snapshot
            .branch
            .clone()
            .unwrap_or_else(|| format!("qihive/{}/{task_id}", run.run_id));
        if snapshot.status != TaskStatus::Completed {
            report.skipped_tasks.push(MergeSkipped {
                task_id: task_id.clone(),
                branch: Some(branch),
                reason: format!("任务未成功（状态：{}）", snapshot.status.label()),
            });
            continue;
        }
        let has_changes = snapshot
            .commits
            .iter()
            .any(|commit| commit.commit_sha.is_some());
        if !has_changes {
            report.merged_tasks.push(MergedTask {
                task_id: task_id.clone(),
                branch,
                commit_sha: None,
                status: MergeTaskStatus::NoChanges,
            });
            continue;
        }
        let branch_exists = git
            .run(
                repo_root,
                &[
                    "show-ref",
                    "--verify",
                    "--quiet",
                    &format!("refs/heads/{branch}"),
                ],
            )
            .map(|output| output.status.success())
            .unwrap_or(false);
        if !branch_exists {
            report.skipped_tasks.push(MergeSkipped {
                task_id: task_id.clone(),
                branch: Some(branch),
                reason: "任务分支不存在".to_string(),
            });
            continue;
        }
        let before_head = git_ok(
            git,
            worktree_path,
            &["rev-parse", "HEAD"],
            "读取集成分支 HEAD",
        )?;
        let message = format!("qihive: 合并任务 {task_id}（Run {}）", run.run_id);
        let merged = git.run(
            worktree_path,
            &["merge", "--no-ff", "--no-edit", "-m", &message, &branch],
        )?;
        if merged.status.success() {
            let after_head = git_ok(
                git,
                worktree_path,
                &["rev-parse", "HEAD"],
                "读取合并后 HEAD",
            )?;
            let status = if after_head == before_head {
                MergeTaskStatus::AlreadyUpToDate
            } else {
                MergeTaskStatus::Merged
            };
            report.merged_tasks.push(MergedTask {
                task_id: task_id.clone(),
                branch,
                commit_sha: Some(after_head),
                status,
            });
            continue;
        }
        // 失败：区分合并冲突与其他 git 错误
        let conflicts = git_ok(
            git,
            worktree_path,
            &["diff", "--name-only", "--diff-filter=U"],
            "读取冲突文件列表",
        )
        .unwrap_or_default();
        let files: Vec<String> = conflicts
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(ToString::to_string)
            .collect();
        let _ = git.run(worktree_path, &["merge", "--abort"]);
        if !files.is_empty() {
            report.conflicts.push(MergeConflict {
                task_id: task_id.clone(),
                branch,
                files,
                message: truncate_chars(&merge_output_summary(&merged), 2000),
            });
        } else {
            report.errors.push(format!(
                "合并任务 {task_id} 的分支 {branch} 失败：{}",
                truncate_chars(&merge_output_summary(&merged), 1200)
            ));
        }
        // 集成分支在冲突后应仍处于干净状态；校验当前分支未被意外切换
        let current_branch = git_ok(
            git,
            worktree_path,
            &["rev-parse", "--abbrev-ref", "HEAD"],
            "校验集成分支",
        )?;
        if current_branch != integration_branch {
            report.errors.push(format!(
                "合并中止后集成分支状态异常：当前检出 {}，期望 {integration_branch}",
                current_branch.trim()
            ));
            break;
        }
    }
    Ok(())
}

fn export_integration_diff(
    git: &GitRunner,
    worktree_path: &Path,
    run_id: &str,
    base_commit: &str,
    home: &Path,
    report: &mut MergeReport,
) -> AppResult<()> {
    let diff = git.run(worktree_path, &["diff", base_commit, "HEAD"])?;
    if !diff.status.success() {
        report
            .errors
            .push(format!("导出集成分支 diff 失败：{}", stderr_summary(&diff)));
        return Ok(());
    }
    let stat = git.run(worktree_path, &["diff", "--stat", base_commit, "HEAD"])?;
    report.diff_stat = String::from_utf8_lossy(&stat.stdout).trim_end().to_string();
    let target = run_dir(home, run_id).join("integration.diff");
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            AppError::msg(format!("创建 Run 目录失败（{}）：{err}", parent.display()))
        })?;
    }
    fs::write(&target, &diff.stdout).map_err(|err| {
        AppError::msg(format!(
            "写入集成分支补丁失败（{}）：{err}",
            target.display()
        ))
    })?;
    report.integration_diff_path = Some(target.to_string_lossy().into_owned());
    Ok(())
}

fn cleanup_worktree(git: &GitRunner, repo_root: &Path, worktree_path: &Path) {
    if worktree_path.exists() {
        let path_text = worktree_path.to_string_lossy().into_owned();
        let _ = git.run(repo_root, &["worktree", "remove", "--force", &path_text]);
        if worktree_path.exists() {
            let _ = fs::remove_dir_all(worktree_path);
        }
    }
    let _ = git.run(repo_root, &["worktree", "prune"]);
    if let Some(parent) = worktree_path.parent() {
        if fs::read_dir(parent)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false)
        {
            let _ = fs::remove_dir(parent);
        }
    }
}

fn merge_output_summary(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut parts = Vec::new();
    if !stdout.trim().is_empty() {
        parts.push(stdout.trim().to_string());
    }
    if !stderr.trim().is_empty() {
        parts.push(stderr.trim().to_string());
    }
    parts.join("\n")
}

fn stderr_summary(output: &Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if stderr.is_empty() {
        stdout
    } else {
        stderr
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut result: String = text.chars().take(max_chars).collect();
    if text.chars().count() > max_chars {
        result.push('…');
    }
    result
}

struct GitRunner {
    hooks_path: PathBuf,
}

impl GitRunner {
    fn new(home: &Path) -> Self {
        Self {
            hooks_path: home.join(".no-hooks"),
        }
    }

    fn run(&self, cwd: &Path, args: &[&str]) -> AppResult<Output> {
        Command::new("git")
            .current_dir(cwd)
            .arg("-c")
            .arg(format!("core.hooksPath={}", self.hooks_path.display()))
            .arg("-c")
            .arg("commit.gpgsign=false")
            .arg("-c")
            .arg("user.name=Qihive")
            .arg("-c")
            .arg("user.email=qihive@local")
            .env("GIT_TERMINAL_PROMPT", "0")
            .args(args)
            .output()
            .map_err(|err| AppError::msg(format!("启动 git 失败（{}）：{err}", args.join(" "))))
    }
}

fn git_ok(git: &GitRunner, cwd: &Path, args: &[&str], context: &str) -> AppResult<String> {
    let output = git.run(cwd, args)?;
    if !output.status.success() {
        return Err(AppError::msg(format!(
            "{context}失败：{}",
            stderr_summary(&output)
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .trim_end()
        .to_string())
}
