//! RunStore：Run 持久化（run.json / plan.json / events.jsonl / tasks/<task-id>/task.json / 校验结果）。
//!
//! - 快照文件使用「临时文件 + sync_all + rename」原子替换；
//! - 事件以 JSONL 追加写入并逐条 flush，读取时容忍末尾残缺行；
//! - 每个 Run 目录持有独占文件锁（fs2），防止同一 Run 被多个进程并发访问。

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fs2::FileExt;
use serde::{Deserialize, Serialize};

use super::model::{
    ClusterEvent, FsyncPolicy, Plan, RunId, RunSnapshot, RunSummary, SequencedClusterEvent,
    TaskSnapshot, VerificationResult,
};
use crate::error::{AppError, AppResult};
use crate::util::{format_utc, now_unix};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// 多组件共享的 RunStore 句柄（事件总线、调度器、Planner 观察者共用）
pub type SharedRunStore = Arc<Mutex<RunStore>>;

/// Run 根目录：`<home>/runs`
pub fn runs_dir(home_dir: &Path) -> PathBuf {
    home_dir.join("runs")
}

/// 指定 Run 的目录：`<home>/runs/<run-id>`
pub fn run_dir(home_dir: &Path, run_id: &str) -> PathBuf {
    runs_dir(home_dir).join(run_id)
}

/// 心跳信息（`<run-dir>/heartbeat.json`，用于观察 Run 是否仍活跃）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatInfo {
    pub run_id: String,
    pub pid: u32,
    pub updated_at: String,
    pub updated_at_unix: u64,
    /// 当前活跃任务数（可选，M2.0 先写 0）
    #[serde(default)]
    pub active_tasks: u32,
}

/// 单个 Run 的持久化管理器（持有独占锁）
#[derive(Debug)]
pub struct RunStore {
    home_dir: PathBuf,
    run_dir: PathBuf,
    run_id: RunId,
    lock_file: File,
    event_file: File,
    next_seq: u64,
    events_fsync: FsyncPolicy,
}

impl RunStore {
    /// 新建 Run 目录、获取独占锁、初始化 events.jsonl 并写入 run.json。
    pub fn create(home_dir: &Path, snapshot: &RunSnapshot) -> AppResult<Self> {
        validate_component("run_id", &snapshot.meta.run_id)?;
        let root = runs_dir(home_dir);
        fs::create_dir_all(&root).map_err(|err| {
            AppError::msg(format!("创建 runs 目录失败（{}）：{err}", root.display()))
        })?;
        let run_dir = root.join(&snapshot.meta.run_id);
        match fs::create_dir(&run_dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(AppError::msg(format!(
                    "Run 已存在：{}（目录：{}）；如需查看请使用新的 Run 或后续恢复命令",
                    snapshot.meta.run_id,
                    run_dir.display()
                )));
            }
            Err(err) => {
                return Err(AppError::msg(format!(
                    "创建 Run 目录失败（{}）：{err}",
                    run_dir.display()
                )));
            }
        }
        let lock_file = acquire_lock(&run_dir, &snapshot.meta.run_id)?;
        let events_path = run_dir.join("events.jsonl");
        let event_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&events_path)
            .map_err(|err| {
                AppError::msg(format!(
                    "创建事件日志失败（{}）：{err}",
                    events_path.display()
                ))
            })?;
        let store = Self {
            home_dir: home_dir.to_path_buf(),
            run_dir,
            run_id: snapshot.meta.run_id.clone(),
            lock_file,
            event_file,
            next_seq: 1,
            events_fsync: FsyncPolicy::default(),
        };
        if let Err(err) = store.save_run(snapshot) {
            let dir = store.run_dir.clone();
            drop(store);
            let _ = fs::remove_dir_all(&dir);
            return Err(err);
        }
        Ok(store)
    }

    /// 打开已存在的 Run 目录并获取独占锁（存在其他进程持锁时返回中文错误）。
    pub fn open_existing(home_dir: &Path, run_id: &str) -> AppResult<Self> {
        validate_component("run_id", run_id)?;
        let run_dir = run_dir(home_dir, run_id);
        if !run_dir.is_dir() {
            return Err(AppError::msg(format!(
                "Run 不存在：{run_id}（查找路径：{}）",
                run_dir.display()
            )));
        }
        let lock_file = acquire_lock(&run_dir, run_id)?;
        let events_path = run_dir.join("events.jsonl");
        let next_seq = repair_and_next_seq(&events_path)?;
        let event_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&events_path)
            .map_err(|err| {
                AppError::msg(format!(
                    "打开事件日志失败（{}）：{err}",
                    events_path.display()
                ))
            })?;
        Ok(Self {
            home_dir: home_dir.to_path_buf(),
            run_dir,
            run_id: run_id.to_string(),
            lock_file,
            event_file,
            next_seq,
            events_fsync: FsyncPolicy::default(),
        })
    }

    /// 设置事件持久化 fsync 策略（M2.0）
    pub fn set_events_fsync(&mut self, policy: FsyncPolicy) {
        self.events_fsync = policy;
    }

    /// 当前事件持久化 fsync 策略
    pub fn events_fsync(&self) -> FsyncPolicy {
        self.events_fsync
    }

    /// 心跳文件路径：`<run-dir>/heartbeat.json`
    pub fn heartbeat_path(&self) -> PathBuf {
        self.run_dir.join("heartbeat.json")
    }

    /// 写入心跳文件（原子替换）
    pub fn write_heartbeat(&self, info: &HeartbeatInfo) -> AppResult<()> {
        let json = serde_json::to_string_pretty(info)?;
        write_atomic(&self.heartbeat_path(), json.as_bytes())
    }

    /// QIHIVE_HOME 根目录
    pub fn home_dir(&self) -> &Path {
        &self.home_dir
    }

    /// 当前 Run ID
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// 当前 Run 目录
    pub fn run_dir(&self) -> &Path {
        &self.run_dir
    }

    /// 写入 run.json 快照（原子替换）
    pub fn save_run(&self, snapshot: &RunSnapshot) -> AppResult<()> {
        let json = serde_json::to_string_pretty(snapshot)?;
        write_atomic(&self.run_dir.join("run.json"), json.as_bytes())
    }

    /// 读取 run.json 快照
    pub fn load_run(&self) -> AppResult<RunSnapshot> {
        let path = self.run_dir.join("run.json");
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取 run.json 失败（{}）：{err}", path.display()))
        })?;
        serde_json::from_str(&text).map_err(|err| {
            AppError::msg(format!("解析 run.json 失败（{}）：{err}", path.display()))
        })
    }

    /// 写入 plan.json（原子替换）
    pub fn save_plan(&self, plan: &Plan) -> AppResult<()> {
        let json = serde_json::to_string_pretty(plan)?;
        write_atomic(&self.run_dir.join("plan.json"), json.as_bytes())
    }

    /// 读取 plan.json
    pub fn load_plan(&self) -> AppResult<Plan> {
        let path = self.run_dir.join("plan.json");
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取 plan.json 失败（{}）：{err}", path.display()))
        })?;
        serde_json::from_str(&text).map_err(|err| {
            AppError::msg(format!("解析 plan.json 失败（{}）：{err}", path.display()))
        })
    }

    /// 任务目录：`<run-dir>/tasks/<task-id>`
    pub fn task_dir(&self, task_id: &str) -> PathBuf {
        self.run_dir.join("tasks").join(task_id)
    }

    /// 写入任务快照 `tasks/<task-id>/task.json`（原子替换）
    pub fn save_task(&self, task: &TaskSnapshot) -> AppResult<()> {
        validate_component("task_id", &task.task_id)?;
        let json = serde_json::to_string_pretty(task)?;
        write_atomic(
            &self.task_dir(&task.task_id).join("task.json"),
            json.as_bytes(),
        )
    }

    /// 读取单个任务快照；文件不存在返回 `None`
    pub fn load_task(&self, task_id: &str) -> AppResult<Option<TaskSnapshot>> {
        validate_component("task_id", task_id)?;
        let path = self.task_dir(task_id).join("task.json");
        if !path.exists() {
            return Ok(None);
        }
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取 task.json 失败（{}）：{err}", path.display()))
        })?;
        let snapshot = serde_json::from_str::<TaskSnapshot>(&text).map_err(|err| {
            AppError::msg(format!("解析 task.json 失败（{}）：{err}", path.display()))
        })?;
        Ok(Some(snapshot))
    }

    /// 读取全部任务快照（按任务目录名排序）
    pub fn load_tasks(&self) -> AppResult<Vec<TaskSnapshot>> {
        let tasks_dir = self.run_dir.join("tasks");
        if !tasks_dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut ids = Vec::new();
        let entries = fs::read_dir(&tasks_dir).map_err(|err| {
            AppError::msg(format!(
                "读取 tasks 目录失败（{}）：{err}",
                tasks_dir.display()
            ))
        })?;
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                ids.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        ids.sort();
        let mut snapshots = Vec::new();
        for id in ids {
            if let Some(snapshot) = self.load_task(&id)? {
                snapshots.push(snapshot);
            }
        }
        Ok(snapshots)
    }

    /// Planner 原始输出目录：`<run-dir>/planner`
    pub fn planner_dir(&self) -> PathBuf {
        self.run_dir.join("planner")
    }

    /// 保存 Planner 某次尝试的原始输出：`planner/attempt-<n>.raw.txt`
    pub fn save_planner_attempt(&self, attempt: usize, raw_output: &str) -> AppResult<PathBuf> {
        let path = self
            .planner_dir()
            .join(format!("attempt-{attempt}.raw.txt"));
        write_atomic(&path, raw_output.as_bytes())?;
        Ok(path)
    }

    /// 读取 Planner 原始输出
    pub fn load_planner_attempt(&self, attempt: usize) -> AppResult<Option<String>> {
        let path = self
            .planner_dir()
            .join(format!("attempt-{attempt}.raw.txt"));
        if !path.exists() {
            return Ok(None);
        }
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!(
                "读取 Planner 原始输出失败（{}）：{err}",
                path.display()
            ))
        })?;
        Ok(Some(text))
    }

    /// 校验结果目录：`<run-dir>/tasks/<task-id>/verifications`
    pub fn verifications_dir(&self, task_id: &str) -> PathBuf {
        self.task_dir(task_id).join("verifications")
    }

    /// 保存校验结果：`tasks/<task-id>/verifications/attempt-<n>.json`
    pub fn save_verification(&self, result: &VerificationResult) -> AppResult<PathBuf> {
        validate_component("task_id", &result.task_id)?;
        let path = self
            .verifications_dir(&result.task_id)
            .join(format!("attempt-{}.json", result.attempt));
        let json = serde_json::to_string_pretty(result)?;
        write_atomic(&path, json.as_bytes())?;
        Ok(path)
    }

    /// 读取校验结果
    pub fn load_verification(
        &self,
        task_id: &str,
        attempt: u32,
    ) -> AppResult<Option<VerificationResult>> {
        validate_component("task_id", task_id)?;
        let path = self
            .verifications_dir(task_id)
            .join(format!("attempt-{attempt}.json"));
        if !path.exists() {
            return Ok(None);
        }
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取校验结果失败（{}）：{err}", path.display()))
        })?;
        let result = serde_json::from_str::<VerificationResult>(&text).map_err(|err| {
            AppError::msg(format!("解析校验结果失败（{}）：{err}", path.display()))
        })?;
        Ok(Some(result))
    }

    /// 补丁目录：`<run-dir>/patches`
    pub fn patches_dir(&self) -> PathBuf {
        self.run_dir.join("patches")
    }

    /// 任务补丁路径：`<run-dir>/patches/<task-id>.diff`
    pub fn patch_path(&self, task_id: &str) -> PathBuf {
        self.patches_dir().join(format!("{task_id}.diff"))
    }

    /// 报告路径：`<run-dir>/report.md`
    pub fn report_path(&self) -> PathBuf {
        self.run_dir.join("report.md")
    }

    /// 汇总路径：`<run-dir>/summary.json`
    pub fn summary_path(&self) -> PathBuf {
        self.run_dir.join("summary.json")
    }

    /// 写入 report.md（原子替换）
    pub fn write_report(&self, report: &str) -> AppResult<PathBuf> {
        let path = self.report_path();
        write_atomic(&path, report.as_bytes())?;
        Ok(path)
    }

    /// 写入 summary.json（原子替换）
    pub fn save_summary(&self, summary: &RunSummary) -> AppResult<PathBuf> {
        let path = self.summary_path();
        let json = serde_json::to_string_pretty(summary)?;
        write_atomic(&path, json.as_bytes())?;
        Ok(path)
    }

    /// 读取 summary.json
    pub fn load_summary(&self) -> AppResult<RunSummary> {
        let path = self.summary_path();
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!(
                "读取 summary.json 失败（{}）：{err}",
                path.display()
            ))
        })?;
        serde_json::from_str(&text).map_err(|err| {
            AppError::msg(format!(
                "解析 summary.json 失败（{}）：{err}",
                path.display()
            ))
        })
    }

    /// 追加一条集群事件到 events.jsonl，分配单调递增的 seq 并广播返回。
    pub fn append_event(&mut self, event: &ClusterEvent) -> AppResult<SequencedClusterEvent> {
        let sequenced = SequencedClusterEvent {
            seq: self.next_seq,
            ts: format_utc(now_unix()),
            event: event.clone(),
        };
        let line = serde_json::to_string(&sequenced)?;
        let write_result = self
            .event_file
            .write_all(line.as_bytes())
            .and_then(|_| self.event_file.write_all(b"\n"))
            .and_then(|_| self.event_file.flush())
            .and_then(|_| {
                if self.events_fsync.should_sync(event) {
                    self.event_file.sync_data()
                } else {
                    Ok(())
                }
            });
        write_result.map_err(|err| {
            AppError::msg(format!(
                "写入事件日志失败（{}）：{err}",
                self.run_dir.join("events.jsonl").display()
            ))
        })?;
        self.next_seq = self.next_seq.saturating_add(1);
        Ok(sequenced)
    }

    /// 读取全部事件；容忍末尾一行不完整 JSON（模拟崩溃恢复）
    pub fn read_events(&self) -> AppResult<Vec<SequencedClusterEvent>> {
        let path = self.run_dir.join("events.jsonl");
        if !path.exists() {
            return Ok(Vec::new());
        }
        let text = fs::read_to_string(&path).map_err(|err| {
            AppError::msg(format!("读取事件日志失败（{}）：{err}", path.display()))
        })?;
        let lines: Vec<&str> = text.lines().collect();
        let last_non_empty = lines.iter().rposition(|line| !line.trim().is_empty());
        let mut events = Vec::new();
        for (index, raw_line) in lines.iter().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            match serde_json::from_str::<SequencedClusterEvent>(line) {
                Ok(event) => events.push(event),
                Err(_) if Some(index) == last_non_empty => break,
                Err(err) => {
                    return Err(AppError::msg(format!(
                        "事件日志损坏（{} 第 {} 行）：{err}",
                        path.display(),
                        index + 1
                    )));
                }
            }
        }
        Ok(events)
    }
}

/// 只读读取指定 Run 目录下的全部任务快照（不获取文件锁，供 `attach`/观察使用）
pub fn read_tasks_from_dir(run_dir: &Path) -> AppResult<Vec<TaskSnapshot>> {
    let tasks_dir = run_dir.join("tasks");
    if !tasks_dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    let entries = fs::read_dir(&tasks_dir).map_err(|err| {
        AppError::msg(format!(
            "读取 tasks 目录失败（{}）：{err}",
            tasks_dir.display()
        ))
    })?;
    for entry in entries.flatten() {
        if entry.path().is_dir() {
            ids.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    ids.sort();
    let mut snapshots = Vec::new();
    for id in ids {
        let path = tasks_dir.join(&id).join("task.json");
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        if let Ok(snapshot) = serde_json::from_str::<TaskSnapshot>(&text) {
            snapshots.push(snapshot);
        }
    }
    Ok(snapshots)
}

/// 只读读取指定 Run 目录下的 events.jsonl（容忍末尾残缺行，不获取文件锁）
pub fn read_events_from_dir(run_dir: &Path) -> AppResult<Vec<SequencedClusterEvent>> {
    let path = run_dir.join("events.jsonl");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let text = fs::read_to_string(&path)
        .map_err(|err| AppError::msg(format!("读取事件日志失败（{}）：{err}", path.display())))?;
    let lines: Vec<&str> = text.lines().collect();
    let last_non_empty = lines.iter().rposition(|line| !line.trim().is_empty());
    let mut events = Vec::new();
    for (index, raw_line) in lines.iter().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<SequencedClusterEvent>(line) {
            Ok(event) => events.push(event),
            Err(_) if Some(index) == last_non_empty => break,
            Err(err) => {
                return Err(AppError::msg(format!(
                    "事件日志损坏（{} 第 {} 行）：{err}",
                    path.display(),
                    index + 1
                )));
            }
        }
    }
    Ok(events)
}

impl Drop for RunStore {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.lock_file);
    }
}

fn validate_component(label: &str, value: &str) -> AppResult<()> {
    let valid = !value.is_empty()
        && value.len() <= 80
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_');
    if valid {
        Ok(())
    } else {
        Err(AppError::msg(format!(
            "{label} 不合法：{value}（仅允许字母、数字、连字符和下划线）"
        )))
    }
}

fn acquire_lock(run_dir: &Path, run_id: &str) -> AppResult<File> {
    let lock_path = run_dir.join(".lock");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|err| {
            AppError::msg(format!(
                "打开 Run 锁文件失败（{}）：{err}",
                lock_path.display()
            ))
        })?;
    file.try_lock_exclusive().map_err(|err| {
        AppError::msg(format!(
            "Run {run_id} 已被其他进程占用（无法获取文件锁 {}）：{err}",
            lock_path.display()
        ))
    })?;
    let _ = file.set_len(0);
    let _ = file.write_all(
        format!(
            "pid={}\ncreated_at={}\n",
            std::process::id(),
            format_utc(now_unix())
        )
        .as_bytes(),
    );
    let _ = file.flush();
    Ok(file)
}

/// 打开已有 Run 时修复 events.jsonl 尾部（截断残缺最后一行或补换行），并返回下一个 seq。
fn repair_and_next_seq(events_path: &Path) -> AppResult<u64> {
    if !events_path.exists() {
        return Ok(1);
    }
    let text = fs::read_to_string(events_path).map_err(|err| {
        AppError::msg(format!(
            "读取事件日志失败（{}）：{err}",
            events_path.display()
        ))
    })?;
    let lines: Vec<&str> = text.lines().collect();
    let last_non_empty = lines.iter().rposition(|line| !line.trim().is_empty());
    let mut max_seq = 0u64;
    let mut truncate_at = None;
    for (index, raw_line) in lines.iter().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<SequencedClusterEvent>(line) {
            Ok(event) => max_seq = max_seq.max(event.seq),
            Err(_) if Some(index) == last_non_empty => {
                let offset: usize = text.split_inclusive('\n').take(index).map(str::len).sum();
                truncate_at = Some(offset);
                break;
            }
            Err(err) => {
                return Err(AppError::msg(format!(
                    "事件日志损坏（{} 第 {} 行）：{err}",
                    events_path.display(),
                    index + 1
                )));
            }
        }
    }
    if let Some(offset) = truncate_at {
        let file = OpenOptions::new()
            .write(true)
            .open(events_path)
            .map_err(|err| {
                AppError::msg(format!(
                    "修复事件日志失败（{}）：{err}",
                    events_path.display()
                ))
            })?;
        file.set_len(offset as u64).map_err(|err| {
            AppError::msg(format!(
                "截断事件日志失败（{}）：{err}",
                events_path.display()
            ))
        })?;
        let _ = file.sync_all();
    } else if !text.is_empty() && !text.ends_with('\n') {
        let mut file = OpenOptions::new()
            .append(true)
            .open(events_path)
            .map_err(|err| {
                AppError::msg(format!(
                    "修复事件日志失败（{}）：{err}",
                    events_path.display()
                ))
            })?;
        file.write_all(b"\n").map_err(|err| {
            AppError::msg(format!(
                "补写事件日志换行失败（{}）：{err}",
                events_path.display()
            ))
        })?;
        file.flush().map_err(|err| {
            AppError::msg(format!(
                "刷新事件日志失败（{}）：{err}",
                events_path.display()
            ))
        })?;
    }
    Ok(max_seq.saturating_add(1))
}

fn write_atomic(path: &Path, bytes: &[u8]) -> AppResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|err| AppError::msg(format!("创建目录失败（{}）：{err}", parent.display())))?;
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_path = path.with_file_name(format!(".{file_name}.tmp-{}-{nonce}", std::process::id()));
    let write_result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_result {
        let _ = fs::remove_file(&temp_path);
        return Err(AppError::msg(format!(
            "写入临时快照失败（{}）：{err}",
            temp_path.display()
        )));
    }
    if let Err(err) = fs::rename(&temp_path, path) {
        let _ = fs::remove_file(&temp_path);
        return Err(AppError::msg(format!(
            "原子替换文件失败（{}）：{err}",
            path.display()
        )));
    }
    Ok(())
}
