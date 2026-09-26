//! Tokio runtime sized from this container's CPU quota, not the host's cores.
//!
//! `#[tokio::main]` sizes its worker pool with `available_parallelism()`, which
//! on Linux reports the process's CPU *affinity mask*. A Docker `cpus:` limit is
//! not an affinity mask — it is a CFS bandwidth quota (`cpu.max`) and it leaves
//! the mask alone. A service capped at 0.3 CPU on an eight-core host therefore
//! starts eight workers, all runnable, all competing for less than a third of
//! one core. The kernel hands the cgroup its slice and then throttles; the
//! process spends a growing share of that slice migrating between cores and
//! waking workers that immediately park again. The waste scales with the gap
//! between the quota and the thread count, which on this deployment is large.
//!
//! The blocking pool needs the same treatment for a second reason, already
//! documented in `main.rs`: this process was measured oscillating between 15 and
//! 130 blocking threads as outbound DNS lookups came and went. Tokio retires an
//! idle blocking thread after ten seconds by default, so a workload that bursts
//! on a poll cadence pays thread creation and teardown over and over. Holding
//! them a minute lets the same threads serve successive bursts.
//!
//! `TOKIO_WORKER_THREADS` and `TOKIO_MAX_BLOCKING_THREADS` still win when set,
//! so a service can be tuned without a rebuild.

use std::fs;
use std::time::Duration;

/// How long an idle blocking thread is kept before it is retired. Tokio's
/// default is 10 s, which is shorter than the gaps between polling bursts.
const BLOCKING_THREAD_KEEP_ALIVE: Duration = Duration::from_secs(60);

/// Worker-thread count: the CPU quota rounded up, never more than the host has.
pub fn worker_threads() -> usize {
    if let Some(explicit) = env_usize("TOKIO_WORKER_THREADS") {
        return explicit.max(1);
    }
    let host = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    match cgroup_cpu_quota() {
        Some(quota) => (quota.ceil() as usize).clamp(1, host),
        None => host,
    }
}

/// Blocking-pool ceiling. The floor stays well above the worker count because
/// this pool is where every outbound DNS resolution runs, and a venue fan-out
/// wants several of those in flight at once; the ceiling is what stops the
/// 130-thread excursions.
pub fn max_blocking_threads() -> usize {
    if let Some(explicit) = env_usize("TOKIO_MAX_BLOCKING_THREADS") {
        return explicit.max(1);
    }
    (worker_threads() * 8).clamp(32, 128)
}

/// Build the process runtime. Use this instead of `#[tokio::main]`.
pub fn build() -> std::io::Result<tokio::runtime::Runtime> {
    let workers = worker_threads();
    let blocking = max_blocking_threads();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(blocking)
        .thread_keep_alive(BLOCKING_THREAD_KEEP_ALIVE)
        .thread_name("eqarb-worker")
        .enable_all()
        .build()?;
    tracing::info!(
        worker_threads = workers,
        max_blocking_threads = blocking,
        cpu_quota = ?cgroup_cpu_quota(),
        host_parallelism = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "tokio runtime sized from CPU quota"
    );
    Ok(runtime)
}

fn env_usize(key: &str) -> Option<usize> {
    std::env::var(key).ok()?.trim().parse::<usize>().ok()
}

/// The cgroup CPU quota in whole CPUs, or `None` when unlimited or unreadable.
fn cgroup_cpu_quota() -> Option<f64> {
    cgroup_v2_quota().or_else(cgroup_v1_quota)
}

/// cgroup v2: `cpu.max` holds "<quota> <period>" in microseconds, with the
/// literal `max` standing for unlimited.
fn cgroup_v2_quota() -> Option<f64> {
    let raw = fs::read_to_string("/sys/fs/cgroup/cpu.max").ok()?;
    let mut parts = raw.split_whitespace();
    let quota = parts.next()?;
    if quota == "max" {
        return None;
    }
    let quota: f64 = quota.parse().ok()?;
    let period: f64 = parts.next()?.parse().ok()?;
    (quota > 0.0 && period > 0.0).then(|| quota / period)
}

/// cgroup v1: two files, and a quota of -1 means unlimited.
fn cgroup_v1_quota() -> Option<f64> {
    let quota: f64 = fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    if quota <= 0.0 {
        return None;
    }
    let period: f64 = fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (period > 0.0).then(|| quota / period)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_explicit_override_wins_over_the_quota() {
        // SAFETY: single-threaded test that owns the variable it sets.
        unsafe { std::env::set_var("TOKIO_WORKER_THREADS", "3") };
        assert_eq!(worker_threads(), 3);
        unsafe { std::env::remove_var("TOKIO_WORKER_THREADS") };
    }

    #[test]
    fn the_blocking_pool_stays_within_its_bounds() {
        let n = max_blocking_threads();
        assert!((32..=128).contains(&n), "unexpected blocking pool size: {n}");
    }

    #[test]
    fn there_is_always_at_least_one_worker() {
        assert!(worker_threads() >= 1);
    }
}
