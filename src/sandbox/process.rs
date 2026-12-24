//! 进程树治理：Windows 使用 Job Object（KILL_ON_JOB_CLOSE），类 Unix 使用进程组。
//!
//! 目标：超时、取消或正常结束时可靠终止 Shell 及其派生的孙进程，避免孤儿进程残留。
//! 说明：M2.0 只做进程树清理，不提供文件系统/网络隔离（OS 沙箱在 M2.4 实现）。

use std::time::Duration;

use tokio::process::Child;

/// 受管进程的进程树守卫
#[derive(Debug)]
pub struct ProcessGuard {
    pid: u32,
    #[cfg(windows)]
    /// 以 usize 保存 Job Object 句柄（避免裸指针导致 ProcessGuard 非 Send/Sync）
    job: Option<usize>,
    #[cfg(unix)]
    pgid: Option<i32>,
}

impl ProcessGuard {
    /// 在 `Child` 启动后立即绑定进程树（Windows 创建 Job Object 并加入子进程；Unix 记录进程组）
    pub fn attach(child: &Child) -> Self {
        let pid = child.id().unwrap_or(0);
        #[cfg(windows)]
        {
            let job = attach_windows_job(child);
            Self { pid, job }
        }
        #[cfg(unix)]
        {
            let pgid = (pid > 0).then_some(pid as i32);
            Self { pid, pgid }
        }
        #[cfg(not(any(windows, unix)))]
        {
            Self { pid }
        }
    }

    /// 子进程 PID
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// 是否成功绑定进程树守卫（Windows Job Object / Unix 进程组）
    pub fn has_tree_guard(&self) -> bool {
        #[cfg(windows)]
        {
            self.job.is_some()
        }
        #[cfg(unix)]
        {
            self.pgid.is_some()
        }
        #[cfg(not(any(windows, unix)))]
        {
            false
        }
    }

    /// 终止整棵进程树：先温和终止（Unix SIGTERM），宽限后强杀（SIGKILL / TerminateJobObject）
    pub async fn terminate(&self, child: &mut Child, grace: Duration) {
        #[cfg(windows)]
        {
            let _ = grace;
            if let Some(job) = self.job {
                // 直接终止整个 Job 中的进程树
                unsafe {
                    win_ffi::TerminateJobObject(job as win_ffi::Handle, 1);
                }
                let _ = child.wait().await;
                return;
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        #[cfg(unix)]
        {
            if let Some(pgid) = self.pgid {
                unsafe {
                    libc::kill(-pgid, libc::SIGTERM);
                }
                if !grace.is_zero() {
                    let deadline = tokio::time::Instant::now() + grace;
                    let _ = tokio::time::timeout_at(deadline, child.wait()).await;
                }
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
                let _ = child.kill().await;
                let _ = child.wait().await;
                return;
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        #[cfg(not(any(windows, unix)))]
        {
            let _ = grace;
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            if let Some(job) = self.job.take() {
                // KILL_ON_JOB_CLOSE：关闭句柄会清理仍存活的进程树
                unsafe {
                    win_ffi::CloseHandle(job as win_ffi::Handle);
                }
            }
        }
        #[cfg(unix)]
        {
            // 正常结束时也清理残留的后台进程组（进程已退出时 kill 返回 ESRCH，无副作用）
            if let Some(pgid) = self.pgid {
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            }
        }
    }
}

#[cfg(windows)]
mod win_ffi {
    //! 直接声明 kernel32 Job Object FFI，避免 windows-sys 在 MinGW 下依赖 dlltool。

    use std::ffi::c_void;

    pub type Handle = *mut c_void;
    pub type Bool = i32;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct JobObjectBasicLimitInformation {
        pub per_process_user_time_limit: i64,
        pub per_job_user_time_limit: i64,
        pub limit_flags: u32,
        pub minimum_working_set_size: usize,
        pub maximum_working_set_size: usize,
        pub active_process_limit: u32,
        pub affinity: usize,
        pub priority_class: u32,
        pub scheduling_class: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IoCounters {
        pub read_operation_count: u64,
        pub write_operation_count: u64,
        pub other_operation_count: u64,
        pub read_transfer_count: u64,
        pub write_transfer_count: u64,
        pub other_transfer_count: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct JobObjectExtendedLimitInformation {
        pub basic_limit_information: JobObjectBasicLimitInformation,
        pub io_info: IoCounters,
        pub process_memory_limit: usize,
        pub job_memory_limit: usize,
        pub peak_process_memory_used: usize,
        pub peak_job_memory_used: usize,
    }

    pub const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x2000;
    pub const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;

    #[link(name = "kernel32")]
    extern "system" {
        pub fn CreateJobObjectW(lp_job_attributes: *const c_void, lp_name: *const u16) -> Handle;
        pub fn SetInformationJobObject(
            h_job: Handle,
            job_object_information_class: i32,
            lp_job_object_information: *const c_void,
            cb_job_object_information_length: u32,
        ) -> Bool;
        pub fn AssignProcessToJobObject(h_job: Handle, h_process: Handle) -> Bool;
        pub fn TerminateJobObject(h_job: Handle, u_exit_code: u32) -> Bool;
        pub fn CloseHandle(h_object: Handle) -> Bool;
    }
}

#[cfg(windows)]
fn attach_windows_job(child: &Child) -> Option<usize> {
    use std::ffi::c_void;

    let raw_handle = child.raw_handle()?;
    unsafe {
        let job = win_ffi::CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if job.is_null() {
            return None;
        }
        let mut info = win_ffi::JobObjectExtendedLimitInformation::default();
        info.basic_limit_information.limit_flags = win_ffi::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let set_ok = win_ffi::SetInformationJobObject(
            job,
            win_ffi::JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
            &info as *const _ as *const c_void,
            std::mem::size_of::<win_ffi::JobObjectExtendedLimitInformation>() as u32,
        );
        if set_ok == 0 {
            win_ffi::CloseHandle(job);
            return None;
        }
        let assign_ok = win_ffi::AssignProcessToJobObject(job, raw_handle as win_ffi::Handle);
        if assign_ok == 0 {
            win_ffi::CloseHandle(job);
            return None;
        }
        Some(job as usize)
    }
}
