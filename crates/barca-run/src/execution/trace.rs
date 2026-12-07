//! `BARCA_TRACE_TIMING`: the coordinator's CPU time for a trace point and its resources at the
//! end of a run.

/// Current process RSS on Linux, lifetime peak on other Unix platforms.
pub(super) fn process_memory_pressure(budget: u64) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    line.strip_prefix("VmRSS:")?
                        .split_whitespace()
                        .next()?
                        .parse::<u64>()
                        .ok()
                })
            })
            .is_some_and(|kib| kib.saturating_mul(1024) >= budget)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        // SAFETY: getrusage initializes this plain C output struct.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
            return false;
        }
        let scale = if cfg!(target_os = "macos") { 1 } else { 1024 };
        (usage.ru_maxrss as u64).saturating_mul(scale) >= budget
    }
    #[cfg(not(unix))]
    {
        let _ = budget;
        false
    }
}

#[cfg(unix)]
pub(super) fn trace_cpu_ms() -> f64 {
    // SAFETY: getrusage writes only this initialized output struct.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return 0.;
    }
    (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.
}
#[cfg(not(unix))]
pub(super) fn trace_cpu_ms() -> f64 {
    0.
}

#[cfg(unix)]
pub(super) fn trace_resources() {
    // SAFETY: rusage is a plain C output struct and the pointer stays valid for the call.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return;
    }
    let cpu_ms = (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.;
    #[cfg(target_os = "macos")]
    let peak_kib = usage.ru_maxrss / 1024;
    #[cfg(not(target_os = "macos"))]
    let peak_kib = usage.ru_maxrss;
    // Linux rusage can retain a spawning interpreter's pre-exec high-water mark.
    // VmHWM belongs to this executable's address space alone.
    #[cfg(target_os = "linux")]
    let peak_kib = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|n| n.parse::<i64>().ok())
        })
        .unwrap_or(peak_kib);
    barca_model::errln!("[trace] coordinator resources peak_kib={peak_kib} cpu_ms={cpu_ms:.3}");
}
#[cfg(not(unix))]
pub(super) fn trace_resources() {}
