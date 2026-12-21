//! Git worktree 隔离管理：创建分支/worktree、依赖基线合并、快照提交、diff/补丁与清理。
//!
//! 关键约束：
//! - worktree 统一创建在 `<QIHIVE_HOME>/worktrees/<run-id>/<task-id>`，不写入用户主工作区；
//! - 分支统一命名为 `qihive/<run-id>/<task-id>`；
//! - 自动提交固定身份 `Qihive <qihive@local>`，禁用仓库 hooks 与签名；
//! - 依赖任务：单依赖直接基于依赖分支 tip；多依赖在任务 worktree 内做 `--no-ff` 合并，
//!   冲突时不自动解决，清理半成品 worktree/分支并返回 `MergeConflict`；
//! - 清理只删除 worktree，始终保留分支与补丁。

use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::model::{RunMeta, Task, TaskId, TaskSnapshot};

/// worktree 管理器错误
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WorktreeError {
    /// git 命令执行失败
    #[error("git 操作失败（{context}）：{stderr}")]
    Git { context: String, stderr: String },
    /// 文件系统错误
    #[error("worktree 文件系统操作失败：{0}")]
    Io(String),
    /// 目标分支已存在
    #[error("目标分支已存在：{0}")]
    BranchExists(String),
    /// 目标 worktree 路径已存在
    #[error("worktree 路径冲突（已存在）：{0}")]
    PathConflict(String),
    /// 多依赖合并冲突
    #[error("依赖分支合并冲突（任务 {task_id}）：{files}")]
    MergeConflict { task_id: TaskId, files: String },
    /// 不安全的路径组件（run_id / task_id 含路径字符）
    #[error("非法的路径组件：{0}")]
    UnsafePath(String),
}

impl WorktreeError {
    /// 结构化错误码（写入 TaskFailure.code 与 ClusterEvent::Error）
    pub fn code(&self) -> &'static str {
        match self {
            Self::Git { .. } => "workspace_error",
            Self::Io(_) => "workspace_error",
            Self::BranchExists(_) => "branch_exists",
            Self::PathConflict(_) => "worktree_path_conflict",
            Self::MergeConflict { .. } => "dependency_merge_conflict",
            Self::UnsafePath(_) => "unsafe_path",
        }
    }
}

/// 已完成依赖任务的基线提交
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyBase {
    pub task_id: TaskId,
    pub branch: String,
    pub commit: String,
}

/// 一个任务的 worktree 租约
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeLease {
    pub task_id: TaskId,
    pub repo_root: PathBuf,
    pub path: PathBuf,
    pub branch: String,
    /// 本次任务的有效基线（无依赖或单依赖时为 run base / 依赖 tip；多依赖时为内部合并提交）
    pub base_commit: String,
    /// Run 启动时的基线 commit
    pub run_base_commit: String,
}

/// 一次快照提交的结果
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotInfo {
    /// 本次是否产生了新提交；无改动时为 None
    pub commit_sha: Option<String>,
    /// 快照后的 HEAD
    pub head_sha: String,
    pub branch: String,
    pub changed_files: Vec<String>,
    pub diff_stat: String,
    pub diff_sha256: String,
}

/// 任务累计 diff 信息
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffInfo {
    pub base_commit: String,
    pub head_commit: String,
    pub patch: String,
    pub stat: String,
    pub files_changed: Vec<String>,
    pub sha256: String,
    pub is_empty: bool,
}

/// worktree 清理策略
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupPolicy {
    /// 保留 worktree（--keep-worktrees 或失败/取消任务）
    Keep,
    /// 删除 worktree 目录，但始终保留分支
    Remove,
}

/// 清理结果
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupOutcome {
    pub task_id: TaskId,
    pub path: String,
    pub branch: String,
    pub removed: bool,
    pub branch_kept: bool,
}

/// 恢复前 worktree/分支对账报告
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub task_id: TaskId,
    pub branch: String,
    pub branch_exists: bool,
    pub worktree_exists: bool,
    pub worktree_registered: bool,
    pub warnings: Vec<String>,
}

/// worktree 管理抽象（测试可注入 mock，M1.4 起支持对账与恢复）
pub trait WorktreeManager: Send + Sync {
    /// 为任务创建 worktree 与分支，并按依赖解析有效基线
    fn prepare(
        &self,
        run: &RunMeta,
        task: &Task,
        dependencies: &[DependencyBase],
    ) -> Result<WorktreeLease, WorktreeError>;

    /// 在 worktree 内暂存全部改动并创建快照提交（无改动不提交）
    fn snapshot(&self, lease: &WorktreeLease, message: &str)
        -> Result<SnapshotInfo, WorktreeError>;

    /// 计算任务基线到当前 HEAD 的累计 diff
    fn diff(&self, lease: &WorktreeLease) -> Result<DiffInfo, WorktreeError>;

    /// 导出任务累计补丁到指定路径
    fn export_patch(&self, lease: &WorktreeLease, out: &Path) -> Result<PathBuf, WorktreeError>;

    /// 按策略清理 worktree（分支保留）
    fn cleanup(
        &self,
        lease: &WorktreeLease,
        policy: CleanupPolicy,
    ) -> Result<CleanupOutcome, WorktreeError>;

    /// 尝试从已有 worktree 或分支恢复任务租约；worktree 缺失但分支存在时重建 worktree。
    /// 返回 `Ok(None)` 表示 worktree 与分支均不存在，需要重新准备。
    fn recover_lease(
        &self,
        run: &RunMeta,
        task: &Task,
        snapshot: &TaskSnapshot,
    ) -> Result<Option<WorktreeLease>, WorktreeError>;

    /// 对账 Run 的分支与 worktree 状态（只读检查，不自动强删锁文件等）。
    fn reconcile(&self, run: &RunMeta, tasks: &[TaskSnapshot]) -> Vec<ReconcileReport>;
}

/// 基于本机 `git` 命令的 WorktreeManager 实现
#[derive(Debug, Clone)]
pub struct GitWorktreeManager {
    home_dir: PathBuf,
    worktrees_root: PathBuf,
    hooks_path: PathBuf,
}

impl GitWorktreeManager {
    /// 创建管理器；worktree 位于 `<home>/worktrees/<run-id>/<task-id>`
    pub fn new(home_dir: impl Into<PathBuf>) -> Self {
        let raw = home_dir.into();
        let home_dir = if raw.is_absolute() {
            raw
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(&raw))
                .unwrap_or(raw)
        };
        let worktrees_root = home_dir.join("worktrees");
        let hooks_path = home_dir.join(".no-hooks");
        Self {
            home_dir,
            worktrees_root,
            hooks_path,
        }
    }

    /// Qihive 数据根目录
    pub fn home_dir(&self) -> &Path {
        &self.home_dir
    }

    /// worktree 根目录
    pub fn worktrees_root(&self) -> &Path {
        &self.worktrees_root
    }

    /// 任务分支名：`qihive/<run-id>/<task-id>`
    pub fn branch_name(run_id: &str, task_id: &str) -> String {
        format!("qihive/{run_id}/{task_id}")
    }

    /// 任务 worktree 路径
    pub fn worktree_path(&self, run_id: &str, task_id: &str) -> PathBuf {
        self.worktrees_root.join(run_id).join(task_id)
    }

    /// 记录 git 当前登记的 worktree 路径列表（用于恢复对账）
    fn registered_worktrees(&self, repo_root: &Path) -> Vec<PathBuf> {
        let Ok(output) = self.git(repo_root, &["worktree", "list", "--porcelain"]) else {
            return Vec::new();
        };
        if !output.status.success() {
            return Vec::new();
        }
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| {
                line.strip_prefix("worktree ")
                    .map(|value| PathBuf::from(value.trim()))
            })
            .collect()
    }

    /// 清理指定任务残留的 worktree（保留分支与补丁），供 `qihive clean` 使用
    pub fn cleanup_task_worktree(
        &self,
        run: &RunMeta,
        snapshot: &TaskSnapshot,
    ) -> Result<CleanupOutcome, WorktreeError> {
        let branch = snapshot
            .branch
            .clone()
            .unwrap_or_else(|| Self::branch_name(&run.run_id, &snapshot.task_id));
        let path = snapshot
            .worktree
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| self.worktree_path(&run.run_id, &snapshot.task_id));
        let lease = WorktreeLease {
            task_id: snapshot.task_id.clone(),
            repo_root: PathBuf::from(&run.repo_root),
            path,
            branch,
            base_commit: snapshot
                .base_commit
                .clone()
                .unwrap_or_else(|| run.base_commit.clone()),
            run_base_commit: snapshot
                .run_base_commit
                .clone()
                .unwrap_or_else(|| run.base_commit.clone()),
        };
        <Self as WorktreeManager>::cleanup(self, &lease, CleanupPolicy::Remove)
    }

    /// 清理 worktree 元数据中已失效的条目
    pub fn prune_worktrees(&self, repo_root: &Path) -> Result<(), WorktreeError> {
        if !repo_root.is_dir() {
            return Ok(());
        }
        let output = self.git(repo_root, &["worktree", "prune"])?;
        if !output.status.success() {
            return Err(WorktreeError::Git {
                context: "执行 git worktree prune".to_string(),
                stderr: stderr_summary(&output),
            });
        }
        Ok(())
    }

    fn git(&self, cwd: &Path, args: &[&str]) -> Result<Output, WorktreeError> {
        let mut command = Command::new("git");
        command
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
            .args(args);
        command
            .output()
            .map_err(|err| WorktreeError::Io(format!("启动 git 失败（{}）：{err}", args.join(" "))))
    }

    fn git_ok(&self, cwd: &Path, args: &[&str], context: &str) -> Result<String, WorktreeError> {
        let output = self.git(cwd, args)?;
        if !output.status.success() {
            return Err(WorktreeError::Git {
                context: context.to_string(),
                stderr: stderr_summary(&output),
            });
        }
        Ok(String::from_utf8_lossy(&output.stdout)
            .trim_end()
            .to_string())
    }

    fn ensure_cleanup_target(&self, lease: &WorktreeLease) -> Result<(), WorktreeError> {
        if lease.path == lease.repo_root {
            return Err(WorktreeError::UnsafePath(format!(
                "拒绝清理仓库根目录：{}",
                lease.path.display()
            )));
        }
        if !lease.path.starts_with(&self.worktrees_root) {
            return Err(WorktreeError::UnsafePath(format!(
                "worktree 路径不在 QIHIVE_HOME/worktrees 下：{}",
                lease.path.display()
            )));
        }
        if lease
            .path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err(WorktreeError::UnsafePath(format!(
                "worktree 路径包含 '..'：{}",
                lease.path.display()
            )));
        }
        Ok(())
    }
}

impl WorktreeManager for GitWorktreeManager {
    fn prepare(
        &self,
        run: &RunMeta,
        task: &Task,
        dependencies: &[DependencyBase],
    ) -> Result<WorktreeLease, WorktreeError> {
        validate_component("run_id", &run.run_id)?;
        validate_component("task_id", &task.id)?;
        let repo_root = PathBuf::from(&run.repo_root);
        if !repo_root.is_dir() {
            return Err(WorktreeError::UnsafePath(format!(
                "仓库目录不存在：{}",
                repo_root.display()
            )));
        }
        let branch = Self::branch_name(&run.run_id, &task.id);
        let path = self.worktree_path(&run.run_id, &task.id);
        ensure_branch_absent(self, &repo_root, &branch)?;
        if path.exists() {
            return Err(WorktreeError::PathConflict(path.display().to_string()));
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                WorktreeError::Io(format!(
                    "创建 worktree 父目录失败（{}）：{err}",
                    parent.display()
                ))
            })?;
        }
        let dep_commits = unique_dependency_commits(dependencies);
        for commit in &dep_commits {
            self.git_ok(
                &repo_root,
                &["cat-file", "-e", &format!("{commit}^{{commit}}")],
                &format!("校验依赖提交 {commit}"),
            )?;
        }
        let dep_commits = self.prune_redundant_dependency_commits(&repo_root, dep_commits);
        let (start_point, needs_merge) = match dep_commits.len() {
            0 => (run.base_commit.clone(), false),
            1 => (dep_commits[0].clone(), false),
            _ => (run.base_commit.clone(), true),
        };
        let path_text = path.to_string_lossy().into_owned();
        let added = self.git(
            &repo_root,
            &["worktree", "add", "-b", &branch, &path_text, &start_point],
        )?;
        if !added.status.success() {
            let _ = self.git(&repo_root, &["worktree", "remove", "--force", &path_text]);
            return Err(WorktreeError::Git {
                context: format!("创建 worktree（分支 {branch}，基线 {start_point}）"),
                stderr: stderr_summary(&added),
            });
        }
        let mut effective_base =
            self.git_ok(&path, &["rev-parse", "HEAD"], "读取 worktree HEAD")?;
        if needs_merge {
            effective_base =
                self.merge_dependencies(&repo_root, &path, &branch, task, &dep_commits)?;
        }
        Ok(WorktreeLease {
            task_id: task.id.clone(),
            repo_root,
            path,
            branch,
            base_commit: effective_base,
            run_base_commit: run.base_commit.clone(),
        })
    }

    fn snapshot(
        &self,
        lease: &WorktreeLease,
        message: &str,
    ) -> Result<SnapshotInfo, WorktreeError> {
        if !lease.path.is_dir() {
            return Err(WorktreeError::Io(format!(
                "worktree 目录不存在：{}",
                lease.path.display()
            )));
        }
        let before_head = self.git_ok(&lease.path, &["rev-parse", "HEAD"], "读取 HEAD")?;
        let status = self.git_ok(&lease.path, &["status", "--porcelain"], "检查工作区状态")?;
        let mut commit_sha = None;
        if !status.trim().is_empty() {
            self.git_ok(&lease.path, &["add", "-A"], "暂存改动")?;
            let staged = self.git(&lease.path, &["diff", "--cached", "--quiet"])?;
            match staged.status.code() {
                Some(0) => {}
                Some(1) => {
                    let committed =
                        self.git(&lease.path, &["commit", "--no-verify", "-m", message])?;
                    if !committed.status.success() {
                        return Err(WorktreeError::Git {
                            context: "创建快照提交".to_string(),
                            stderr: stderr_summary(&committed),
                        });
                    }
                    commit_sha =
                        Some(self.git_ok(&lease.path, &["rev-parse", "HEAD"], "读取快照提交")?);
                }
                _ => {
                    return Err(WorktreeError::Git {
                        context: "检查暂存区改动".to_string(),
                        stderr: stderr_summary(&staged),
                    });
                }
            }
        }
        let head_sha = commit_sha.clone().unwrap_or(before_head);
        let diff = compute_diff(self, &lease.path, &lease.base_commit, &head_sha)?;
        Ok(SnapshotInfo {
            commit_sha,
            head_sha,
            branch: lease.branch.clone(),
            changed_files: diff.files_changed,
            diff_stat: diff.stat,
            diff_sha256: diff.sha256,
        })
    }

    fn diff(&self, lease: &WorktreeLease) -> Result<DiffInfo, WorktreeError> {
        let head_sha = self.git_ok(&lease.path, &["rev-parse", "HEAD"], "读取当前 HEAD")?;
        compute_diff(self, &lease.path, &lease.base_commit, &head_sha)
    }

    fn export_patch(&self, lease: &WorktreeLease, out: &Path) -> Result<PathBuf, WorktreeError> {
        let diff = self.diff(lease)?;
        if let Some(parent) = out.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                WorktreeError::Io(format!("创建补丁目录失败（{}）：{err}", parent.display()))
            })?;
        }
        fs::write(out, diff.patch.as_bytes()).map_err(|err| {
            WorktreeError::Io(format!("写入补丁失败（{}）：{err}", out.display()))
        })?;
        Ok(out.to_path_buf())
    }

    fn cleanup(
        &self,
        lease: &WorktreeLease,
        policy: CleanupPolicy,
    ) -> Result<CleanupOutcome, WorktreeError> {
        self.ensure_cleanup_target(lease)?;
        if policy == CleanupPolicy::Keep {
            return Ok(CleanupOutcome {
                task_id: lease.task_id.clone(),
                path: lease.path.to_string_lossy().into_owned(),
                branch: lease.branch.clone(),
                removed: false,
                branch_kept: true,
            });
        }
        let path_text = lease.path.to_string_lossy().into_owned();
        let mut removed = false;
        if lease.path.exists() {
            let output = self.git(
                &lease.repo_root,
                &["worktree", "remove", "--force", &path_text],
            )?;
            if !output.status.success() {
                return Err(WorktreeError::Git {
                    context: format!("清理 worktree {}", lease.path.display()),
                    stderr: stderr_summary(&output),
                });
            }
            removed = true;
            if let Some(parent) = lease.path.parent() {
                if parent != self.worktrees_root
                    && parent.starts_with(&self.worktrees_root)
                    && fs::read_dir(parent)
                        .map(|mut entries| entries.next().is_none())
                        .unwrap_or(false)
                {
                    let _ = fs::remove_dir(parent);
                }
            }
        }
        Ok(CleanupOutcome {
            task_id: lease.task_id.clone(),
            path: path_text,
            branch: lease.branch.clone(),
            removed,
            branch_kept: true,
        })
    }

    fn recover_lease(
        &self,
        run: &RunMeta,
        task: &Task,
        snapshot: &TaskSnapshot,
    ) -> Result<Option<WorktreeLease>, WorktreeError> {
        let repo_root = PathBuf::from(&run.repo_root);
        if !repo_root.is_dir() {
            return Err(WorktreeError::Io(format!(
                "仓库根目录不存在：{}",
                repo_root.display()
            )));
        }
        let branch = snapshot
            .branch
            .clone()
            .unwrap_or_else(|| Self::branch_name(&run.run_id, &task.id));
        let path = snapshot
            .worktree
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| self.worktree_path(&run.run_id, &task.id));
        let base_commit = snapshot
            .base_commit
            .clone()
            .or_else(|| snapshot.run_base_commit.clone())
            .unwrap_or_else(|| run.base_commit.clone());
        let run_base_commit = snapshot
            .run_base_commit
            .clone()
            .unwrap_or_else(|| run.base_commit.clone());
        if path.is_dir() {
            return Ok(Some(WorktreeLease {
                task_id: task.id.clone(),
                repo_root,
                path,
                branch,
                base_commit,
                run_base_commit,
            }));
        }
        let branch_ref = format!("refs/heads/{branch}");
        let branch_exists = self
            .git(
                &repo_root,
                &["show-ref", "--verify", "--quiet", &branch_ref],
            )?
            .status
            .success();
        if !branch_exists {
            return Ok(None);
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                WorktreeError::Io(format!(
                    "创建 worktree 父目录失败（{}）：{err}",
                    parent.display()
                ))
            })?;
        }
        // 清理可能残留的 worktree 元数据后再从已有分支重建工作区
        let _ = self.git(&repo_root, &["worktree", "prune"]);
        let path_text = path.to_string_lossy().into_owned();
        let added = self.git(&repo_root, &["worktree", "add", &path_text, &branch])?;
        if !added.status.success() {
            return Err(WorktreeError::Git {
                context: format!("从已有分支恢复 worktree（分支 {branch}）"),
                stderr: stderr_summary(&added),
            });
        }
        Ok(Some(WorktreeLease {
            task_id: task.id.clone(),
            repo_root,
            path,
            branch,
            base_commit,
            run_base_commit,
        }))
    }

    fn reconcile(&self, run: &RunMeta, tasks: &[TaskSnapshot]) -> Vec<ReconcileReport> {
        let repo_root = PathBuf::from(&run.repo_root);
        let registered = self.registered_worktrees(&repo_root);
        let mut reports = Vec::new();
        for snapshot in tasks {
            let branch = snapshot
                .branch
                .clone()
                .unwrap_or_else(|| Self::branch_name(&run.run_id, &snapshot.task_id));
            let path = snapshot
                .worktree
                .as_ref()
                .map(PathBuf::from)
                .unwrap_or_else(|| self.worktree_path(&run.run_id, &snapshot.task_id));
            let branch_exists = self
                .git(
                    &repo_root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        &format!("refs/heads/{branch}"),
                    ],
                )
                .map(|output| output.status.success())
                .unwrap_or(false);
            let worktree_exists = path.is_dir();
            let worktree_registered = registered
                .iter()
                .any(|entry| normalize_path(entry) == normalize_path(&path));
            let mut warnings = Vec::new();
            if matches!(snapshot.status, super::model::TaskStatus::Completed) && !branch_exists {
                warnings.push(format!(
                    "已完成任务 {} 的分支 {} 不存在（保留原结果并告警）",
                    snapshot.task_id, branch
                ));
            } else if !branch_exists && !path.is_dir() {
                warnings.push(format!(
                    "任务 {} 的分支 {} 与 worktree 均不存在",
                    snapshot.task_id, branch
                ));
            } else if !worktree_exists && branch_exists {
                warnings.push(format!(
                    "任务 {} 的 worktree {} 缺失，将从分支 {} 恢复",
                    snapshot.task_id,
                    path.display(),
                    branch
                ));
            } else if worktree_exists && !worktree_registered {
                warnings.push(format!(
                    "任务 {} 的 worktree {} 未被 git worktree list 登记",
                    snapshot.task_id,
                    path.display()
                ));
            }
            reports.push(ReconcileReport {
                task_id: snapshot.task_id.clone(),
                branch,
                branch_exists,
                worktree_exists,
                worktree_registered,
                warnings,
            });
        }
        reports
    }
}

impl GitWorktreeManager {
    /// 若某个依赖提交是另一个依赖提交的祖先，则移除被包含的旧提交，避免无意义的合并。
    fn prune_redundant_dependency_commits(
        &self,
        repo_root: &Path,
        commits: Vec<String>,
    ) -> Vec<String> {
        if commits.len() <= 1 {
            return commits;
        }
        let mut kept = Vec::new();
        for (index, commit) in commits.iter().enumerate() {
            let mut redundant = false;
            for (other_index, other) in commits.iter().enumerate() {
                if index == other_index {
                    continue;
                }
                let is_ancestor = self
                    .git(repo_root, &["merge-base", "--is-ancestor", commit, other])
                    .map(|output| output.status.success())
                    .unwrap_or(false);
                if is_ancestor {
                    redundant = true;
                    break;
                }
            }
            if !redundant {
                kept.push(commit.clone());
            }
        }
        kept
    }

    fn merge_dependencies(
        &self,
        repo_root: &Path,
        worktree: &Path,
        branch: &str,
        task: &Task,
        commits: &[String],
    ) -> Result<String, WorktreeError> {
        let mut args = vec!["merge", "--no-ff", "--no-edit"];
        args.extend(commits.iter().map(String::as_str));
        let output = self.git(worktree, &args)?;
        if output.status.success() {
            return self.git_ok(worktree, &["rev-parse", "HEAD"], "读取依赖合并基线");
        }
        let conflicts = self
            .git(worktree, &["diff", "--name-only", "--diff-filter=U"])
            .ok()
            .map(|result| String::from_utf8_lossy(&result.stdout).trim().to_string())
            .unwrap_or_default();
        let _ = self.git(worktree, &["merge", "--abort"]);
        let path_text = worktree.to_string_lossy().into_owned();
        let _ = self.git(repo_root, &["worktree", "remove", "--force", &path_text]);
        let _ = self.git(repo_root, &["branch", "-D", branch]);
        let files = if conflicts.is_empty() {
            format!("未知（{}）", stderr_summary(&output))
        } else {
            conflicts.lines().collect::<Vec<_>>().join(", ")
        };
        Err(WorktreeError::MergeConflict {
            task_id: task.id.clone(),
            files,
        })
    }
}

fn validate_component(label: &str, value: &str) -> Result<(), WorktreeError> {
    let valid = !value.is_empty()
        && value.len() <= 80
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_');
    if valid {
        Ok(())
    } else {
        Err(WorktreeError::UnsafePath(format!(
            "{label} 不合法：{value}（仅允许字母、数字、连字符和下划线）"
        )))
    }
}

fn ensure_branch_absent(
    manager: &GitWorktreeManager,
    repo_root: &Path,
    branch: &str,
) -> Result<(), WorktreeError> {
    let reference = format!("refs/heads/{branch}");
    let output = manager.git(repo_root, &["show-ref", "--verify", "--quiet", &reference])?;
    match output.status.code() {
        Some(0) => Err(WorktreeError::BranchExists(branch.to_string())),
        Some(1) => Ok(()),
        _ => Err(WorktreeError::Git {
            context: format!("检查分支是否存在：{branch}"),
            stderr: stderr_summary(&output),
        }),
    }
}

fn unique_dependency_commits(dependencies: &[DependencyBase]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut commits = Vec::new();
    for dependency in dependencies {
        let commit = dependency.commit.trim();
        if !commit.is_empty() && seen.insert(commit.to_string()) {
            commits.push(commit.to_string());
        }
    }
    commits
}

fn compute_diff(
    manager: &GitWorktreeManager,
    cwd: &Path,
    base_commit: &str,
    head_commit: &str,
) -> Result<DiffInfo, WorktreeError> {
    let range = format!("{base_commit}..{head_commit}");
    let patch_output = manager.git(cwd, &["diff", "--binary", &range])?;
    if !patch_output.status.success() {
        return Err(WorktreeError::Git {
            context: format!("计算 diff（{range}）"),
            stderr: stderr_summary(&patch_output),
        });
    }
    let files_text = manager.git_ok(cwd, &["diff", "--name-only", &range], "列出改动文件")?;
    let files_changed: Vec<String> = files_text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    let stat_raw = manager.git_ok(cwd, &["diff", "--shortstat", &range], "统计 diff")?;
    let stat = if stat_raw.trim().is_empty() {
        "无改动".to_string()
    } else {
        stat_raw.trim().to_string()
    };
    let sha256 = sha256_hex(&patch_output.stdout);
    let is_empty = patch_output.stdout.is_empty();
    Ok(DiffInfo {
        base_commit: base_commit.to_string(),
        head_commit: head_commit.to_string(),
        patch: String::from_utf8_lossy(&patch_output.stdout).into_owned(),
        stat,
        files_changed,
        sha256,
        is_empty,
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut output = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn normalize_path(path: &Path) -> String {
    let text = path.to_string_lossy().replace('\\', "/");
    let trimmed = text.trim_end_matches('/');
    if cfg!(windows) {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

fn stderr_summary(output: &Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !stderr.is_empty() {
        return truncate_output(&stderr);
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !stdout.is_empty() {
        return truncate_output(&stdout);
    }
    format!("退出码 {:?}", output.status.code())
}

fn truncate_output(text: &str) -> String {
    const LIMIT: usize = 600;
    if text.chars().count() <= LIMIT {
        text.to_string()
    } else {
        let mut shortened: String = text.chars().take(LIMIT).collect();
        shortened.push('…');
        shortened
    }
}
