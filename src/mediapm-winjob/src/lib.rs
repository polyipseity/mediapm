//! Windows job-object guard that kills a spawned process tree on timeout or drop.
//!
//! This crate exists so Windows-only FFI can be linted for the
//! `x86_64-pc-windows-msvc` target on any host. The implementation is
//! available only on Windows; on other targets the crate compiles empty.

/// Converts a Win32 structure size to the `DWORD` (`u32`) expected by
/// `SetInformationJobObject`.
///
/// The real size comes from `size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()`,
/// which fits in `u32` on every supported platform; this conversion exists so
/// the call site does not truncate.
#[cfg(any(windows, test))]
fn win32_struct_size_to_u32(size: usize) -> std::io::Result<u32> {
    u32::try_from(size).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "JOBOBJECT_EXTENDED_LIMIT_INFORMATION size does not fit u32",
        )
    })
}

#[cfg(windows)]
mod windows {
    use std::io;
    use std::mem::zeroed;
    use std::os::windows::io::RawHandle;

    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject,
    };

    /// Job object that kills the whole process tree when terminated or closed.
    pub struct ChildJob(HANDLE);

    // The opaque kernel handle is only used through Win32 calls.
    unsafe impl Send for ChildJob {}
    // The handle is owned by this guard and not aliased mutably.
    unsafe impl Sync for ChildJob {}

    impl ChildJob {
        /// Creates a job and assigns `process` to it.
        ///
        /// # Errors
        ///
        /// Returns the OS error when the job object cannot be created, when the
        /// kill-on-close limit cannot be configured, or when `process` cannot be
        /// assigned to the job.
        pub fn attach(process: RawHandle) -> io::Result<Self> {
            // SAFETY: called with null name/attributes to create an anonymous job.
            let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
            if job.is_null() {
                return Err(io::Error::last_os_error());
            }

            // SAFETY: zeroed is valid for this C struct; we set the limit we need.
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

            // SAFETY: `info` points to a valid initialized struct of the passed size.
            let info_size = std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>();
            let info_size = match super::win32_struct_size_to_u32(info_size) {
                Ok(size) => size,
                Err(err) => {
                    // SAFETY: `job` is a live handle we just created.
                    unsafe { CloseHandle(job) };
                    return Err(err);
                }
            };
            // SAFETY: `info` points to a valid initialized struct of the passed size.
            let set = unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    (&raw const info).cast(),
                    info_size,
                )
            };
            if set == 0 {
                let err = io::Error::last_os_error();
                // SAFETY: `job` is a live handle we just created.
                unsafe { CloseHandle(job) };
                return Err(err);
            }

            // SAFETY: both handles are live for the duration of the call.
            let assigned = unsafe { AssignProcessToJobObject(job, process as HANDLE) };
            if assigned == 0 {
                let err = io::Error::last_os_error();
                // SAFETY: `job` is a live handle we just created.
                unsafe { CloseHandle(job) };
                return Err(err);
            }

            Ok(Self(job))
        }

        /// Terminates every process in the job.
        ///
        /// # Errors
        ///
        /// Returns the OS error when the job object cannot be terminated.
        pub fn terminate(&self) -> io::Result<()> {
            // SAFETY: `self.0` is a live job handle; exit code 1 is diagnostic only.
            let ok = unsafe { TerminateJobObject(self.0, 1) };
            if ok == 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
        }
    }

    impl Drop for ChildJob {
        fn drop(&mut self) {
            // SAFETY: `self.0` is a live handle owned by this guard.
            unsafe { CloseHandle(self.0) };
        }
    }
}

#[cfg(windows)]
pub use windows::ChildJob;

#[cfg(test)]
mod tests {
    use super::win32_struct_size_to_u32;

    #[test]
    fn win32_struct_size_to_u32_accepts_small_size() {
        let converted = win32_struct_size_to_u32(128).expect("small size fits u32");
        assert_eq!(converted, 128_u32);
    }

    #[test]
    fn win32_struct_size_to_u32_rejects_oversized_value() {
        let oversized = usize::try_from(u64::from(u32::MAX) + 1).ok();
        let Some(oversized) = oversized else {
            // On platforms where usize is smaller than this value, the
            // conversion cannot overflow; the accept-path test above still
            // covers the real call site.
            return;
        };

        let err = win32_struct_size_to_u32(oversized).expect_err("oversized value must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "JOBOBJECT_EXTENDED_LIMIT_INFORMATION size does not fit u32");
    }
}
