//! Windows equivalents of the Unix worker limits and private-file modes.
//! Every function fails closed: a worker or data path that cannot be confined is refused.

use std::{ffi::c_void, io, os::windows::ffi::OsStrExt, path::Path, ptr};
use windows_sys::Win32::{
    Foundation::{CloseHandle, LocalFree, ERROR_SUCCESS, HANDLE},
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            SetNamedSecurityInfoW, SDDL_REVISION_1, SE_FILE_OBJECT,
        },
        GetSecurityDescriptorDacl, GetTokenInformation, TokenUser, ACL, DACL_SECURITY_INFORMATION,
        PROTECTED_DACL_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, TOKEN_QUERY, TOKEN_USER,
    },
    System::{
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
            SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JOB_OBJECT_LIMIT_ACTIVE_PROCESS, JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOB_OBJECT_LIMIT_PROCESS_MEMORY,
            JOB_OBJECT_LIMIT_PROCESS_TIME,
        },
        Threading::{GetCurrentProcess, OpenProcessToken},
    },
};

/// Owns the job a worker runs in. Dropping it closes the last handle and the
/// kill-on-close limit terminates the worker, matching `kill_on_drop` on Unix.
pub struct WorkerJob(HANDLE);

// The handle is an owned kernel object reference with no thread affinity.
unsafe impl Send for WorkerJob {}
unsafe impl Sync for WorkerJob {}

impl Drop for WorkerJob {
    fn drop(&mut self) {
        unsafe { CloseHandle(self.0) };
    }
}

/// Confine a freshly spawned worker before it receives any command: committed
/// memory cap, 30 s of user CPU time (RLIMIT_CPU also counts kernel time), no
/// child processes, and termination when the service lets go of the job.
///
/// # Safety
/// `process` must be a live process handle owned by the caller for the duration of the call.
pub unsafe fn confine(process: HANDLE, memory_mib: u64) -> io::Result<WorkerJob> {
    unsafe {
        let job = CreateJobObjectW(ptr::null(), ptr::null());
        if job.is_null() {
            return Err(io::Error::last_os_error());
        }
        let job = WorkerJob(job);
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY
            | JOB_OBJECT_LIMIT_PROCESS_TIME
            | JOB_OBJECT_LIMIT_ACTIVE_PROCESS
            | JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION;
        limits.BasicLimitInformation.PerProcessUserTimeLimit = 30 * 10_000_000; // 100 ns units
        limits.BasicLimitInformation.ActiveProcessLimit = 1;
        limits.ProcessMemoryLimit = usize::try_from(memory_mib * 1024 * 1024)
            .map_err(|_| io::Error::other("worker memory limit out of range"))?;
        if SetInformationJobObject(
            job.0,
            JobObjectExtendedLimitInformation,
            &limits as *const _ as *const c_void,
            std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        ) == 0
            || AssignProcessToJobObject(job.0, process) == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }
}

/// Replace the DACL of a data directory or secret file with a protected one
/// granting access only to the current user and SYSTEM, the counterpart of
/// modes 0700/0600. Links are refused rather than followed.
pub fn restrict_to_owner(path: &Path) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "private path must not be a link",
        ));
    }
    let inherit = if metadata.is_dir() { "OICI" } else { "" };
    let sddl = format!(
        "D:P(A;{inherit};FA;;;{})(A;{inherit};FA;;;SY)",
        current_user_sid()?
    );
    unsafe {
        let mut descriptor: PSECURITY_DESCRIPTOR = ptr::null_mut();
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide(std::ffi::OsStr::new(&sddl)).as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            ptr::null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut present = 0;
        let mut defaulted = 0;
        let mut dacl: *mut ACL = ptr::null_mut();
        let status =
            if GetSecurityDescriptorDacl(descriptor, &mut present, &mut dacl, &mut defaulted) == 0
                || present == 0
            {
                Err(io::Error::last_os_error())
            } else {
                match SetNamedSecurityInfoW(
                    wide(path.as_os_str()).as_ptr(),
                    SE_FILE_OBJECT,
                    DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    dacl,
                    ptr::null(),
                ) {
                    ERROR_SUCCESS => Ok(()),
                    code => Err(io::Error::from_raw_os_error(code as i32)),
                }
            };
        LocalFree(descriptor as _);
        status
    }
}

fn current_user_sid() -> io::Result<String> {
    unsafe {
        let mut token: HANDLE = ptr::null_mut();
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut needed = 0u32;
        GetTokenInformation(token, TokenUser, ptr::null_mut(), 0, &mut needed);
        let mut buffer = vec![0u64; (needed as usize).div_ceil(8)];
        let ok = GetTokenInformation(
            token,
            TokenUser,
            buffer.as_mut_ptr() as *mut c_void,
            needed,
            &mut needed,
        );
        CloseHandle(token);
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        let user = &*(buffer.as_ptr() as *const TOKEN_USER);
        let mut text: *mut u16 = ptr::null_mut();
        if ConvertSidToStringSidW(user.User.Sid, &mut text) == 0 {
            return Err(io::Error::last_os_error());
        }
        let length = (0..).take_while(|&i| *text.add(i) != 0).count();
        let sid = String::from_utf16_lossy(std::slice::from_raw_parts(text, length));
        LocalFree(text as _);
        Ok(sid)
    }
}

fn wide(value: &std::ffi::OsStr) -> Vec<u16> {
    value.encode_wide().chain(Some(0)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::windows::io::AsRawHandle, process::Command, process::Stdio, time::Duration};

    #[test]
    fn dropping_the_job_terminates_the_worker() {
        let mut child = Command::new("ping")
            .args(["-n", "60", "127.0.0.1"])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let job = unsafe { confine(child.as_raw_handle() as HANDLE, 64) }.unwrap();
        drop(job);
        for _ in 0..50 {
            if child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = child.kill();
        panic!("worker outlived its job");
    }

    #[test]
    fn private_paths_stay_usable_by_their_owner() {
        let root = std::env::temp_dir().join(format!("heimdall-winsec-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let file = root.join("secret");
        std::fs::write(&file, b"x").unwrap();
        restrict_to_owner(&root).unwrap();
        restrict_to_owner(&file).unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"x");
        std::fs::remove_dir_all(&root).unwrap();
    }
}
