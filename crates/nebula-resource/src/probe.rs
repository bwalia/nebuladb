//! OS-level resource probes.
//!
//! Deliberately dependency-light: direct cgroup file reads (same
//! sources the `/metrics` memory gauges have always used), one
//! `statvfs` call for disk, and process CPU-time deltas. Every probe
//! degrades to `None` rather than erroring — a node that can't read a
//! source (macOS dev laptop, no cgroup, in-memory index) simply has no
//! pressure signal for that resource and stays `Ok` there.

use std::path::{Path, PathBuf};
use std::time::Instant;

/// One point-in-time reading of everything the manager watches.
/// `None` fields mean "source unavailable", never "zero".
#[derive(Debug, Clone, Copy, Default)]
pub struct ResourceSample {
    /// Resident bytes charged to this cgroup.
    pub memory_used: Option<u64>,
    /// cgroup hard limit; `None` when unlimited (`max`) or no cgroup.
    pub memory_limit: Option<u64>,
    /// Free bytes on the data volume (available to unprivileged writes).
    pub disk_free: Option<u64>,
    /// Total bytes on the data volume.
    pub disk_total: Option<u64>,
    /// Process CPU utilization over the last sampling window, as a
    /// fraction of ALL cores (1.0 = every core saturated by us).
    pub cpu_ratio: Option<f64>,
}

/// Stateful prober: CPU utilization is a delta between consecutive
/// calls, so the prober remembers the previous reading.
pub struct Prober {
    data_dir: Option<PathBuf>,
    last_cpu: Option<(Instant, f64)>,
    cores: f64,
}

impl Prober {
    /// `data_dir = None` (in-memory index) disables the disk probe.
    pub fn new(data_dir: Option<PathBuf>) -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get() as f64)
            .unwrap_or(1.0);
        Self {
            data_dir,
            last_cpu: None,
            cores,
        }
    }

    /// Take one sample. Does blocking file/syscall I/O — call from
    /// `spawn_blocking`, mirroring the durability-metrics sampler.
    pub fn sample(&mut self) -> ResourceSample {
        let (memory_used, memory_limit) = read_cgroup_memory();
        let (disk_free, disk_total) = match &self.data_dir {
            Some(dir) => read_disk(dir),
            None => (None, None),
        };
        let cpu_ratio = self.sample_cpu();
        ResourceSample {
            memory_used,
            memory_limit,
            disk_free,
            disk_total,
            cpu_ratio,
        }
    }

    fn sample_cpu(&mut self) -> Option<f64> {
        let now = Instant::now();
        let cpu_secs = process_cpu_seconds()?;
        let ratio = match self.last_cpu {
            Some((prev_at, prev_secs)) => {
                let wall = now.duration_since(prev_at).as_secs_f64();
                if wall <= 0.0 {
                    None
                } else {
                    Some(((cpu_secs - prev_secs).max(0.0) / wall / self.cores).min(1.0))
                }
            }
            // First call has no window to measure over.
            None => None,
        };
        self.last_cpu = Some((now, cpu_secs));
        ratio
    }
}

/// One read of the cgroup's memory accounting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupMemory {
    /// Raw `memory.current` (v2) / `memory.usage_in_bytes` (v1). It
    /// includes reclaimable page cache, so writing a large snapshot or
    /// WAL pushes it toward the limit without any real memory pressure.
    pub raw_current: Option<u64>,
    /// The kubelet's working set: `raw_current - inactive_file` (v2) or
    /// `usage_in_bytes - total_inactive_file` (v1), floored at 0. This
    /// is what the OOM killer and kubelet eviction act on, and the value
    /// every pressure / admission decision uses. Equals `raw_current`
    /// when `memory.stat` can't be read.
    pub working_set: Option<u64>,
    /// Hard limit; `None` when unlimited (`max`) or no cgroup.
    pub limit: Option<u64>,
}

/// Default cgroup mount point.
pub const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// Read `/sys/fs/cgroup` (v2 first, v1 fallback).
pub fn read_cgroup_memory_detail() -> CgroupMemory {
    read_cgroup_memory_at(Path::new(CGROUP_ROOT))
}

/// Value of `key` in a `memory.stat`-style file (`<key> <value>` lines).
fn stat_value(stat: &str, key: &str) -> Option<u64> {
    stat.lines().find_map(|l| {
        let (k, v) = l.split_once(' ')?;
        (k == key).then(|| v.trim().parse::<u64>().ok()).flatten()
    })
}

/// Read cgroup memory under `root` (a cgroup v2 dir, or a v1 hierarchy
/// root containing `memory/`). Split out so tests can point it at a
/// fake tree.
pub fn read_cgroup_memory_at(root: &Path) -> CgroupMemory {
    let read = |rel: &str| std::fs::read_to_string(root.join(rel)).ok();
    let read_u64 = |rel: &str| read(rel)?.trim().parse::<u64>().ok();
    let working = |raw: u64, stat: Option<String>, key: &str| -> u64 {
        match stat.as_deref().and_then(|s| stat_value(s, key)) {
            Some(inactive) => raw.saturating_sub(inactive),
            None => raw,
        }
    };
    // cgroup v1 reports "no limit" as a page-rounded i64::MAX; treat
    // anything absurdly large as unlimited.
    let sane = |l: &u64| *l < (1u64 << 60);
    if let Some(raw) = read_u64("memory.current") {
        return CgroupMemory {
            raw_current: Some(raw),
            working_set: Some(working(raw, read("memory.stat"), "inactive_file")),
            // A v2 `memory.max` of the literal `max` fails to parse: unlimited.
            limit: read_u64("memory.max").filter(sane),
        };
    }
    if let Some(raw) = read_u64("memory/memory.usage_in_bytes") {
        return CgroupMemory {
            raw_current: Some(raw),
            working_set: Some(working(
                raw,
                read("memory/memory.stat"),
                "total_inactive_file",
            )),
            limit: read_u64("memory/memory.limit_in_bytes").filter(sane),
        };
    }
    CgroupMemory {
        raw_current: None,
        working_set: None,
        limit: read_u64("memory.max")
            .or_else(|| read_u64("memory/memory.limit_in_bytes"))
            .filter(sane),
    }
}

/// (working set, limit). The working set, not raw `memory.current`,
/// drives pressure levels: page cache from snapshot/WAL writes is
/// reclaimable and must not read as memory pressure.
pub(crate) fn read_cgroup_memory() -> (Option<u64>, Option<u64>) {
    let m = read_cgroup_memory_detail();
    (m.working_set, m.limit)
}

/// Free/total bytes on the filesystem holding `dir`, via statvfs.
/// Uses `f_bavail` (unprivileged-available) — the WAL runs as a
/// non-root user, so root-reserved blocks are not really free.
#[cfg(unix)]
fn read_disk(dir: &Path) -> (Option<u64>, Option<u64>) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let Ok(cpath) = CString::new(dir.as_os_str().as_bytes()) else {
        return (None, None);
    };
    // SAFETY: statvfs writes into the zeroed struct on success and we
    // only read it after checking the return code.
    unsafe {
        let mut st: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(cpath.as_ptr(), &mut st) != 0 {
            return (None, None);
        }
        let frsize = st.f_frsize as u64;
        (
            Some(st.f_bavail as u64 * frsize),
            Some(st.f_blocks as u64 * frsize),
        )
    }
}

#[cfg(not(unix))]
fn read_disk(_dir: &Path) -> (Option<u64>, Option<u64>) {
    (None, None)
}

/// Total user+system CPU seconds this process has consumed.
#[cfg(unix)]
fn process_cpu_seconds() -> Option<f64> {
    // SAFETY: getrusage fills the zeroed struct on success.
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut ru) != 0 {
            return None;
        }
        let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        Some(tv(ru.ru_utime) + tv(ru.ru_stime))
    }
}

#[cfg(not(unix))]
fn process_cpu_seconds() -> Option<f64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_probe_reads_the_data_dir_filesystem() {
        let (free, total) = read_disk(Path::new("/"));
        // Any Unix machine running the tests has a root filesystem
        // with nonzero total and free <= total.
        let (free, total) = (free.unwrap(), total.unwrap());
        assert!(total > 0);
        assert!(free <= total);
    }

    #[test]
    fn cpu_probe_returns_ratio_on_second_sample() {
        let mut p = Prober::new(None);
        assert!(p.sample().cpu_ratio.is_none(), "no window on first call");
        // Burn a little CPU so the delta is nonzero-ish; we only
        // assert the ratio is in range, not its magnitude.
        let mut x = 0u64;
        for i in 0..1_000_000u64 {
            x = x.wrapping_add(i);
        }
        std::hint::black_box(x);
        let ratio = p.sample().cpu_ratio.expect("second sample has a window");
        assert!((0.0..=1.0).contains(&ratio), "ratio out of range: {ratio}");
    }

    const GIB: u64 = 1024 * 1024 * 1024;

    fn write(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, body).unwrap();
    }

    #[test]
    fn v2_working_set_excludes_inactive_file() {
        // Prod shape: 42 GiB anon, but a 21 GiB snapshot + WAL filled
        // page cache so raw memory.current reads 90 of 96 GiB.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(root, "memory.current", &format!("{}\n", 90 * GIB));
        write(root, "memory.max", &format!("{}\n", 96 * GIB));
        write(
            root,
            "memory.stat",
            &format!(
                "anon {}\nfile {}\nactive_file {}\ninactive_file {}\n",
                42 * GIB,
                48 * GIB,
                GIB,
                47 * GIB
            ),
        );
        let m = read_cgroup_memory_at(root);
        assert_eq!(m.raw_current, Some(90 * GIB));
        assert_eq!(m.working_set, Some(43 * GIB));
        assert_eq!(m.limit, Some(96 * GIB));
    }

    #[test]
    fn v2_unlimited_and_missing_stat() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(root, "memory.current", "1000\n");
        write(root, "memory.max", "max\n");
        let m = read_cgroup_memory_at(root);
        // No memory.stat: fall back to raw usage rather than no signal.
        assert_eq!(m.working_set, Some(1000));
        assert_eq!(m.limit, None);
    }

    #[test]
    fn working_set_floors_at_zero() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(root, "memory.current", "1000\n");
        write(root, "memory.stat", "inactive_file 5000\n");
        assert_eq!(read_cgroup_memory_at(root).working_set, Some(0));
    }

    #[test]
    fn v1_uses_total_inactive_file() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            root,
            "memory/memory.usage_in_bytes",
            &format!("{}\n", 80 * GIB),
        );
        write(
            root,
            "memory/memory.limit_in_bytes",
            "9223372036854771712\n",
        );
        write(
            root,
            "memory/memory.stat",
            &format!("inactive_file {}\ntotal_inactive_file {}\n", GIB, 30 * GIB),
        );
        let m = read_cgroup_memory_at(root);
        assert_eq!(m.raw_current, Some(80 * GIB));
        assert_eq!(m.working_set, Some(50 * GIB), "total_, not the local key");
        assert_eq!(m.limit, None, "v1 no-limit sentinel is unlimited");
    }

    #[test]
    fn stat_key_match_is_exact() {
        // `inactive_file` must not match `total_inactive_file` or vice versa.
        let s = "total_inactive_file 9\ninactive_file 4\n";
        assert_eq!(stat_value(s, "inactive_file"), Some(4));
        assert_eq!(stat_value(s, "total_inactive_file"), Some(9));
        assert_eq!(stat_value(s, "active_file"), None);
    }

    #[test]
    fn missing_data_dir_disables_disk_probe() {
        let mut p = Prober::new(None);
        let s = p.sample();
        assert!(s.disk_free.is_none());
        assert!(s.disk_total.is_none());
    }
}
