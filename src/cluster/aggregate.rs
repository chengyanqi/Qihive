//! 运行结果汇总：把任务快照组装为 `RunSummary` 与中文 Markdown 报告。
//!
//! M1.3 默认不自动合并到用户分支，报告与补丁用于人工审查；
//! 报告完整展示 Verifier 结论、检查项、问题与返工反馈。

use super::model::{
    ModelRoles, Plan, RoleUsage, RunMeta, RunStatus, RunSummary, TaskSnapshot, TaskSummary,
};

/// 根据计划、任务快照与运行状态构建 `RunSummary`
pub fn build_run_summary(
    run: &RunMeta,
    plan: &Plan,
    tasks: &[TaskSnapshot],
    status: RunStatus,
    duration_ms: u64,
    report_path: Option<String>,
    patches_dir: Option<String>,
) -> RunSummary {
    let mut ordered: Vec<TaskSummary> = Vec::new();
    for plan_task in &plan.tasks {
        let Some(snapshot) = tasks.iter().find(|item| item.task_id == plan_task.id) else {
            continue;
        };
        ordered.push(task_summary(snapshot));
    }
    for snapshot in tasks {
        if !plan.tasks.iter().any(|task| task.id == snapshot.task_id) {
            ordered.push(task_summary(snapshot));
        }
    }
    let total_tokens = tasks.iter().map(|task| task.tokens_used).sum();
    let total_turns = tasks.iter().map(|task| task.turns_used).sum();
    RunSummary {
        run_id: run.run_id.clone(),
        goal: run.goal.clone(),
        status,
        tasks: ordered,
        total_tokens,
        total_turns,
        duration_ms,
        models: ModelRoles::shared(run.model.clone()),
        role_usage: RoleUsage::default(),
        merge: None,
        integration_branch: None,
        report_path,
        patches_dir,
        cost_micros: None,
        metrics_path: None,
        sandbox_backend: None,
    }
}

fn task_summary(snapshot: &TaskSnapshot) -> TaskSummary {
    TaskSummary {
        task_id: snapshot.task_id.clone(),
        title: snapshot.title.clone(),
        status: snapshot.status,
        attempts: snapshot.attempt,
        tokens_used: snapshot.tokens_used,
        turns_used: snapshot.turns_used,
        branch: snapshot.branch.clone(),
        commit_sha: snapshot
            .commits
            .last()
            .and_then(|commit| commit.commit_sha.clone()),
        verification: snapshot.last_verification.clone(),
        error: snapshot.error.clone(),
    }
}

/// 渲染中文 Markdown 报告
pub fn render_report_markdown(
    run: &RunMeta,
    plan: &Plan,
    summary: &RunSummary,
    tasks: &[TaskSnapshot],
) -> String {
    let mut output = String::new();
    output.push_str(&format!("# Qihive Run 报告：{}\n\n", run.goal));
    output.push_str(&render_overview(run, summary));
    output.push_str(&render_plan_section(plan));
    output.push_str(&render_task_table(summary));
    output.push_str(&render_task_details(plan, tasks));
    output.push_str(&render_merge_section(summary));
    output.push_str(&render_artifacts(run, summary));
    output
}

fn render_overview(run: &RunMeta, summary: &RunSummary) -> String {
    let mut text = String::from("## 运行概览\n\n");
    text.push_str(&format!("- **Run ID**：`{}`\n", run.run_id));
    text.push_str(&format!(
        "- **状态**：{}（`{:?}`）\n",
        summary.status.label(),
        summary.status
    ));
    text.push_str(&format!("- **仓库根目录**：`{}`\n", run.repo_root));
    text.push_str(&format!("- **基线提交**：`{}`\n", run.base_commit));
    text.push_str(&format!("- **当前分支**：`{}`\n", run.current_branch));
    if run.working_tree_dirty {
        text.push_str("- **工作区提示**：启动时存在未提交改动；Worker 只看到基线提交，未提交改动不会纳入执行，也不会被修改\n");
    }
    text.push_str(&format!(
        "- **Provider / 模型**：{} / {}\n",
        run.provider, run.model
    ));
    let models = &summary.models;
    text.push_str(&format!(
        "- **角色模型**：Planner=`{}`，Worker=`{}`，Verifier=`{}`\n",
        if models.planner.is_empty() {
            run.model.as_str()
        } else {
            models.planner.as_str()
        },
        if models.worker.is_empty() {
            run.model.as_str()
        } else {
            models.worker.as_str()
        },
        if models.verifier.is_empty() {
            run.model.as_str()
        } else {
            models.verifier.as_str()
        }
    ));
    text.push_str(&format!(
        "- **Worker 并发**：配置上限 {}（多 Worker 并发与写范围冲突串行化）\n",
        run.agents
    ));
    text.push_str(&format!(
        "- **耗时 / 用量**：{} ms，{} 轮模型调用，{} tokens（Planner {} / Worker {} / Verifier {} / Compaction {}）\n",
        summary.duration_ms,
        summary.total_turns,
        summary.total_tokens,
        summary.role_usage.planner_tokens,
        summary.role_usage.worker_tokens,
        summary.role_usage.verifier_tokens,
        summary.role_usage.compaction_tokens
    ));
    text.push_str("- **阶段说明**：M1.5 支持角色模型分离（`--planner-model` / `--verifier-model`）、`--merge-strategy integration` 集成分支合并、`qihive diff` 与 `--plan-review`；独立 Verifier（静态检查 + 命令校验 + 只读 LLM 审查 / Composite）失败时在同一 worktree/分支/会话携带反馈自动返工，校验结果完整写入 `tasks/<id>/verifications/` 与 `summary.json`。无可用校验能力时会明确标记 `degraded`。\n\n");
    text
}

fn render_plan_section(plan: &Plan) -> String {
    let mut text = String::from("## 计划摘要\n\n");
    let planner = if plan.metadata.planner.is_empty() {
        "未知".to_string()
    } else {
        plan.metadata.planner.clone()
    };
    text.push_str(&format!(
        "- **规划来源**：{planner}（降级：{}，修复重试：{}，尝试次数：{}）\n",
        yes_no(plan.metadata.degraded),
        yes_no(plan.metadata.repaired),
        plan.metadata.raw_attempts
    ));
    text.push_str(&format!("- **任务数量**：{}\n", plan.tasks.len()));
    if !plan.notes.trim().is_empty() {
        text.push_str(&format!("- **规划备注**：{}\n", plan.notes.trim()));
    }
    if !plan.metadata.warnings.is_empty() {
        text.push_str("\n规划警告：\n\n");
        for warning in &plan.metadata.warnings {
            text.push_str(&format!("- {warning}\n"));
        }
    }
    text.push('\n');
    text
}

fn render_task_table(summary: &RunSummary) -> String {
    let mut text = String::from("## 任务结果\n\n");
    text.push_str("| 任务 | 标题 | 状态 | 尝试 | 校验 | 提交 | 轮次 | Tokens | 分支 |\n");
    text.push_str("| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for task in &summary.tasks {
        let commit = task
            .commit_sha
            .as_deref()
            .map(short_sha)
            .unwrap_or_else(|| "（无改动）".to_string());
        let verification = task
            .verification
            .as_ref()
            .map(|result| result.verdict_label())
            .unwrap_or("-");
        text.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | `{}` | {} | {} | `{}` |\n",
            task.task_id,
            escape_pipes(&task.title),
            task.status.label(),
            task.attempts,
            verification,
            commit,
            task.turns_used,
            task.tokens_used,
            task.branch.as_deref().unwrap_or("-")
        ));
    }
    text.push('\n');
    text
}

fn render_task_details(plan: &Plan, tasks: &[TaskSnapshot]) -> String {
    let mut text = String::from("## 任务详情\n\n");
    for plan_task in &plan.tasks {
        let Some(snapshot) = tasks.iter().find(|item| item.task_id == plan_task.id) else {
            continue;
        };
        text.push_str(&render_task_section(plan_task, snapshot));
    }
    text
}

fn render_task_section(plan_task: &super::model::Task, snapshot: &TaskSnapshot) -> String {
    let mut text = String::new();
    text.push_str(&format!(
        "### `{}` · {}\n\n",
        snapshot.task_id, snapshot.title
    ));
    text.push_str(&format!("- **状态**：{}\n", snapshot.status.label()));
    let description = plan_task.description.trim().replace('\n', " ");
    text.push_str(&format!("- **描述**：{description}\n"));
    if !plan_task.acceptance_criteria.is_empty() {
        text.push_str("- **验收标准**：\n");
        for criterion in &plan_task.acceptance_criteria {
            text.push_str(&format!("  - {criterion}\n"));
        }
    }
    if let Some(branch) = &snapshot.branch {
        text.push_str(&format!("- **分支**：`{branch}`（已保留）\n"));
    }
    if let Some(base) = &snapshot.base_commit {
        text.push_str(&format!("- **任务基线**：`{}`\n", short_sha(base)));
    }
    if let Some(commit) = snapshot.commits.last() {
        let sha = commit
            .commit_sha
            .as_deref()
            .map(short_sha)
            .unwrap_or_else(|| "（无新提交）".to_string());
        text.push_str(&format!(
            "- **快照提交**：`{}`，变更统计：{}，diff SHA-256：`{}`\n",
            sha, commit.diff_stat, commit.diff_sha256
        ));
    }
    if let Some(worktree) = &snapshot.worktree {
        let state = if snapshot.worktree_removed {
            "已清理（分支与补丁保留）"
        } else {
            "已保留（供排查）"
        };
        text.push_str(&format!("- **Worktree**：`{worktree}`（{state}）\n"));
    }
    text.push_str(&format!(
        "- **补丁**：`patches/{}.diff`\n",
        snapshot.task_id
    ));
    if let Some(verification) = &snapshot.last_verification {
        text.push_str(&render_verification_summary(verification));
    } else {
        text.push_str("- **校验**：未执行\n");
    }
    if let Some(error) = &snapshot.error {
        text.push_str(&format!(
            "- **错误**：`{}` — {}\n",
            error.code, error.message
        ));
    }
    text.push('\n');
    text
}

fn render_verification_summary(verification: &super::model::VerificationResult) -> String {
    let mut text = String::new();
    text.push_str(&format!(
        "- **校验**：{}（verifier=`{}`，degraded={}，耗时 {} ms）\n",
        verification.verdict_label(),
        verification.verifier,
        yes_no(verification.degraded),
        verification.duration_ms
    ));
    text.push_str(&format!("  - 摘要：{}\n", verification.summary.trim()));
    if let Some(score) = verification.score {
        text.push_str(&format!("  - 评分：{score:.2}\n"));
    }
    if let Some(reason) = &verification.degraded_reason {
        text.push_str(&format!("  - 降级原因：{}\n", reason.trim()));
    }
    if verification.unverified {
        text.push_str("  - 未验证提示：本次运行使用 `--verify none` 跳过了校验\n");
    }
    if let Some(commit) = &verification.commit_sha {
        text.push_str(&format!("  - 校验对象提交：`{}`\n", short_sha(commit)));
    }
    if let Some(sha) = &verification.diff_sha256 {
        text.push_str(&format!("  - diff SHA-256：`{sha}`\n"));
    }
    if !verification.checks.is_empty() {
        text.push_str("  - 检查项：\n");
        for check in &verification.checks {
            let exit = check
                .exit_code
                .map(|code| code.to_string())
                .unwrap_or_else(|| "无".to_string());
            let truncated = if check.truncated {
                "，输出已截断"
            } else {
                ""
            };
            text.push_str(&format!(
                "    - `{}`：{}（退出码 {}，耗时 {} ms{}）\n",
                check.name,
                if check.passed { "通过" } else { "未通过" },
                exit,
                check.duration_ms,
                truncated
            ));
            let excerpt = check.output_excerpt.trim();
            if !excerpt.is_empty() {
                for line in excerpt.lines() {
                    text.push_str(&format!("      > {line}\n"));
                }
            }
        }
    }
    if !verification.issues.is_empty() {
        text.push_str("  - 问题：\n");
        for issue in &verification.issues {
            let severity = match issue.severity {
                super::model::IssueSeverity::Info => "info",
                super::model::IssueSeverity::Warning => "warning",
                super::model::IssueSeverity::Error => "error",
            };
            let location = match (&issue.file, issue.line) {
                (Some(file), Some(line)) => format!("（{file}:{line}）"),
                (Some(file), None) => format!("（{file}）"),
                _ => String::new(),
            };
            text.push_str(&format!(
                "    - [{severity}] {}{}\n",
                location,
                issue.message.trim()
            ));
            if let Some(suggestion) = &issue.suggestion {
                text.push_str(&format!("      - 建议：{}\n", suggestion.trim()));
            }
        }
    }
    if let Some(feedback) = &verification.feedback {
        text.push_str(&format!(
            "  - 返工反馈：{}\n",
            feedback.trim().replace('\n', " ")
        ));
    }
    text
}

fn render_merge_section(summary: &RunSummary) -> String {
    let Some(report) = &summary.merge else {
        return String::new();
    };
    let mut text = String::from("## 集成合并\n\n");
    text.push_str(&format!(
        "- **合并策略**：{}（`{}`）\n",
        report.strategy.label(),
        report.strategy.as_str()
    ));
    text.push_str(&format!(
        "- **集成分支**：`{}`（基线 `{}`）\n",
        report.integration_branch,
        short_sha(&report.base_commit)
    ));
    if report.merged_tasks.is_empty() {
        text.push_str("- **已合并任务**：无\n");
    } else {
        text.push_str("- **已合并任务**（按拓扑顺序）：\n");
        for task in &report.merged_tasks {
            let commit = task
                .commit_sha
                .as_deref()
                .map(short_sha)
                .unwrap_or_else(|| "无新提交".to_string());
            text.push_str(&format!(
                "  - `{}`（分支 `{}`，状态：{}，提交 `{}`）\n",
                task.task_id,
                task.branch,
                task.status.label(),
                commit
            ));
        }
    }
    if !report.skipped_tasks.is_empty() {
        text.push_str("- **跳过任务**：\n");
        for skipped in &report.skipped_tasks {
            text.push_str(&format!(
                "  - `{}`（分支 {}）：{}\n",
                skipped.task_id,
                skipped
                    .branch
                    .as_deref()
                    .map(|branch| format!("`{branch}`"))
                    .unwrap_or_else(|| "无".to_string()),
                skipped.reason
            ));
        }
    }
    if report.has_conflicts() {
        text.push_str(&format!(
            "- **合并冲突**（{} 个任务，退出码 5）：\n",
            report.conflicts.len()
        ));
        for conflict in &report.conflicts {
            text.push_str(&format!(
                "  - 任务 `{}`（分支 `{}`）冲突文件：{}\n",
                conflict.task_id,
                conflict.branch,
                if conflict.files.is_empty() {
                    "（未知）".to_string()
                } else {
                    conflict
                        .files
                        .iter()
                        .map(|file| format!("`{file}`"))
                        .collect::<Vec<_>>()
                        .join("、")
                }
            ));
            for line in conflict.message.lines().take(20) {
                text.push_str(&format!("    > {line}\n"));
            }
        }
    } else {
        text.push_str("- **合并冲突**：无\n");
    }
    if !report.errors.is_empty() {
        text.push_str("- **合并错误**：\n");
        for error in &report.errors {
            text.push_str(&format!("  - {error}\n"));
        }
    }
    if !report.diff_stat.trim().is_empty() {
        text.push_str("- **集成分支变更统计**：\n\n```\n");
        text.push_str(report.diff_stat.trim_end());
        text.push_str("\n```\n");
    }
    if let Some(path) = &report.integration_diff_path {
        text.push_str(&format!("- **集成分支补丁**：`{path}`\n"));
    }
    text.push('\n');
    text
}

fn render_artifacts(run: &RunMeta, summary: &RunSummary) -> String {
    let mut text = String::from("## 产物与后续操作\n\n");
    if let Some(path) = &summary.report_path {
        text.push_str(&format!("- 报告：`{path}`\n"));
    }
    if let Some(path) = &summary.patches_dir {
        text.push_str(&format!("- 补丁目录：`{path}`\n"));
    }
    for task in &summary.tasks {
        if let Some(branch) = &task.branch {
            text.push_str(&format!(
                "- 任务分支：`{branch}`（任务 `{}`）\n",
                task.task_id
            ));
        }
    }
    if let Some(report) = &summary.merge {
        text.push_str(&format!(
            "- 集成分支：`{}`（仅 qihive/* 分支，未修改 `{}`，未 push）\n",
            report.integration_branch, run.current_branch
        ));
        text.push_str(&format!(
            "\n> 合并策略：`integration`，已尝试将成功任务分支合并到 `{}`；未修改 `{}`，未执行 git push / reset。冲突或失败信息见上方「集成合并」章节。\n",
            report.integration_branch, run.current_branch
        ));
    } else {
        text.push_str(&format!(
            "\n> 默认策略：不自动合并到 `{}` 或任何用户分支，不执行 git push / reset。请人工审查补丁与分支后再决定合并方式。\n",
            run.current_branch
        ));
    }
    text
}

fn yes_no(value: bool) -> &'static str {
    if value {
        "是"
    } else {
        "否"
    }
}

fn short_sha(sha: &str) -> String {
    sha.chars().take(8).collect()
}

fn escape_pipes(text: &str) -> String {
    text.replace('|', "\\|")
}
