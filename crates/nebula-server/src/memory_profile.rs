//! Memory profile: how hard the server works to keep its resident
//! memory small (`NEBULA_MEMORY_PROFILE`, design 0014).
//!
//! | Profile | Allocator | Index trim |
//! |---|---|---|
//! | `small` (default) | jemalloc returns freed pages to the OS after ~1s, via a background thread so an idle node shrinks too | once after boot recovery, then every 15 min |
//! | `fast` | pages kept ~10s for reuse (fewer page faults under heavy churn) | off |
//!
//! The trim ([`TextIndex::trim_memory`]) releases spare capacity in
//! the HNSW adjacency lists and BM25 posting lists — ~480 B/doc on prod
//! data — in small lock-released batches, so it runs on a serving node
//! without stalling requests and never changes search results.
//!
//! Overrides: `NEBULA_MEMORY_TRIM_SECS` (0 = trimming off, including
//! the release-after-big-jobs trims below), `NEBULA_MEMORY_TRIM_BATCH`
//! (nodes/terms per lock hold), `NEBULA_MEMORY_TRIM_BULK_IDLE_SECS`
//! (default 60; 0 = no trim after bulk ingest goes idle).
//!
//! Release right after big jobs (design 0015 Phase 3): [`MemoryRelease`]
//! runs [`trim_now`] immediately after a snapshot completes and once
//! bulk ingest has been idle for `bulk_idle` after a burst, instead of
//! leaving the freed snapshot buffers / ingest slack mapped until the
//! next 15-min tick.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nebula_index::TextIndex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryProfile {
    Small,
    Fast,
}

impl MemoryProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Small => "small",
            Self::Fast => "fast",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryConfig {
    pub profile: MemoryProfile,
    /// jemalloc `dirty_decay_ms`: how long freed pages stay mapped.
    pub dirty_decay_ms: isize,
    /// jemalloc `muzzy_decay_ms`. 0 skips the `MADV_FREE` stage, whose
    /// pages still count against the cgroup until memory pressure.
    pub muzzy_decay_ms: isize,
    /// Trim once after boot recovery, before serving.
    pub trim_on_boot: bool,
    /// Periodic trim interval; `None` = off.
    pub trim_interval: Option<Duration>,
    /// HNSW nodes / BM25 terms per write-lock hold.
    pub trim_batch: usize,
    /// Trim once bulk ingest has been idle this long after a burst;
    /// `None` = off. Ignored when trimming is off.
    pub bulk_idle: Option<Duration>,
}

impl MemoryConfig {
    pub fn for_profile(profile: MemoryProfile) -> Self {
        match profile {
            MemoryProfile::Small => Self {
                profile,
                dirty_decay_ms: 1_000,
                muzzy_decay_ms: 0,
                trim_on_boot: true,
                trim_interval: Some(Duration::from_secs(900)),
                trim_batch: 20_000,
                bulk_idle: Some(Duration::from_secs(60)),
            },
            MemoryProfile::Fast => Self {
                profile,
                dirty_decay_ms: 10_000,
                muzzy_decay_ms: 10_000,
                trim_on_boot: false,
                trim_interval: None,
                trim_batch: 20_000,
                bulk_idle: Some(Duration::from_secs(60)),
            },
        }
    }

    pub fn from_env() -> Self {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Parse from any key lookup, so tests don't touch process env.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let profile = match get("NEBULA_MEMORY_PROFILE").as_deref().map(str::trim) {
            None | Some("") | Some("small") => MemoryProfile::Small,
            Some("fast") => MemoryProfile::Fast,
            Some(other) => {
                tracing::warn!(value = other, "unknown NEBULA_MEMORY_PROFILE; using small");
                MemoryProfile::Small
            }
        };
        let mut cfg = Self::for_profile(profile);
        if let Some(secs) =
            get("NEBULA_MEMORY_TRIM_SECS").and_then(|v| v.trim().parse::<u64>().ok())
        {
            cfg.trim_interval = (secs > 0).then(|| Duration::from_secs(secs));
        }
        if let Some(n) =
            get("NEBULA_MEMORY_TRIM_BATCH").and_then(|v| v.trim().parse::<usize>().ok())
        {
            cfg.trim_batch = n.max(1);
        }
        if let Some(secs) =
            get("NEBULA_MEMORY_TRIM_BULK_IDLE_SECS").and_then(|v| v.trim().parse::<u64>().ok())
        {
            cfg.bulk_idle = (secs > 0).then(|| Duration::from_secs(secs));
        }
        cfg
    }

    /// Trimming is on at all. `NEBULA_MEMORY_TRIM_SECS=0` (and the
    /// `fast` profile) turn it off, which also disables the
    /// release-after-big-jobs trims.
    pub fn trimming_enabled(&self) -> bool {
        self.trim_interval.is_some()
    }
}

/// Apply the profile's jemalloc settings to the running allocator.
/// Failures are logged, not fatal: the server works either way.
pub fn apply_allocator(cfg: &MemoryConfig) {
    if let Err(e) = jemalloc::configure(cfg.dirty_decay_ms, cfg.muzzy_decay_ms) {
        tracing::warn!(error = %e, "memory profile: allocator settings not applied");
    }
}

/// One trim pass, then hand the freed pages straight back to the OS.
/// Blocking: call from `spawn_blocking`.
pub fn trim_now(index: &TextIndex, batch: usize) {
    let stats = index.trim_memory(batch);
    jemalloc::purge();
    tracing::info!(
        graph_nodes = stats.graph_nodes,
        posting_lists = stats.posting_lists,
        took_ms = stats.took.as_millis() as u64,
        "memory profile: index trimmed"
    );
}

/// Periodic trim task, if the config enables one.
pub fn spawn_trimmer(
    index: Arc<TextIndex>,
    cfg: &MemoryConfig,
) -> Option<tokio::task::JoinHandle<()>> {
    let period = cfg.trim_interval?;
    let batch = cfg.trim_batch;
    Some(tokio::spawn(async move {
        let mut tick = tokio::time::interval(period);
        tick.tick().await; // first tick is immediate; boot trim covers it
        loop {
            tick.tick().await;
            let idx = Arc::clone(&index);
            if let Err(e) = tokio::task::spawn_blocking(move || trim_now(&idx, batch)).await {
                tracing::warn!("memory trim task panicked: {e}");
            }
        }
    }))
}

type TrimFn = Arc<dyn Fn() + Send + Sync>;

/// Immediate trims after big jobs: a completed snapshot, or bulk ingest
/// going idle after a burst. Trims are coalesced (one at a time) and run
/// on the blocking pool. Shared via `Arc` between the snapshot
/// scheduler, the admin snapshot handler and the ingest middleware.
pub struct MemoryRelease {
    trim: Option<TrimFn>,
    bulk_idle: Option<Duration>,
    epoch: Instant,
    running: AtomicBool,
    /// A bulk request arrived since the last bulk-idle trim.
    bulk_armed: AtomicBool,
    /// ms since `epoch` of the most recent bulk request.
    last_bulk_ms: AtomicU64,
    trims_started: AtomicU64,
}

impl MemoryRelease {
    /// Release disabled: every call is a no-op.
    pub fn disabled() -> Self {
        Self::with_trim(None, None)
    }

    /// Trim `index` per `cfg`; disabled when `cfg` turns trimming off.
    pub fn for_index(index: Arc<TextIndex>, cfg: &MemoryConfig) -> Self {
        if !cfg.trimming_enabled() {
            return Self::disabled();
        }
        let batch = cfg.trim_batch;
        Self::with_trim(
            Some(Arc::new(move || trim_now(&index, batch))),
            cfg.bulk_idle,
        )
    }

    /// Custom trim action (tests inject a counter).
    pub fn with_trim(trim: Option<TrimFn>, bulk_idle: Option<Duration>) -> Self {
        Self {
            trim,
            bulk_idle,
            epoch: Instant::now(),
            running: AtomicBool::new(false),
            bulk_armed: AtomicBool::new(false),
            last_bulk_ms: AtomicU64::new(0),
            trims_started: AtomicU64::new(0),
        }
    }

    pub fn enabled(&self) -> bool {
        self.trim.is_some()
    }

    pub fn trims_started(&self) -> u64 {
        self.trims_started.load(Ordering::Relaxed)
    }

    /// Start a trim on the blocking pool now, unless one is running or
    /// release is disabled. Must be called inside a tokio runtime.
    /// Returns whether a trim was started.
    pub fn release_now(self: &Arc<Self>, reason: &'static str) -> bool {
        let Some(trim) = self.trim.clone() else {
            return false;
        };
        if self.running.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.trims_started.fetch_add(1, Ordering::Relaxed);
        tracing::info!(reason, "memory release: trimming now");
        let me = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            // Reset the flag even if the trim panics.
            struct Done(Arc<MemoryRelease>);
            impl Drop for Done {
                fn drop(&mut self) {
                    self.0.running.store(false, Ordering::Release);
                }
            }
            let _done = Done(me);
            trim();
        });
        true
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    /// Record one bulk-ingest request. Cheap: two relaxed stores.
    pub fn note_bulk_ingest(&self) {
        if self.trim.is_none() || self.bulk_idle.is_none() {
            return;
        }
        self.last_bulk_ms.store(self.now_ms(), Ordering::Relaxed);
        self.bulk_armed.store(true, Ordering::Relaxed);
    }

    /// True (once per burst) when bulk ingest has gone idle for
    /// `bulk_idle`. Disarms, so the next trim needs a new burst.
    fn bulk_idle_due(&self) -> bool {
        let Some(idle) = self.bulk_idle else {
            return false;
        };
        if !self.bulk_armed.load(Ordering::Relaxed) {
            return false;
        }
        let since = self
            .now_ms()
            .saturating_sub(self.last_bulk_ms.load(Ordering::Relaxed));
        if since < idle.as_millis() as u64 {
            return false;
        }
        self.bulk_armed
            .compare_exchange(true, false, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    /// Background task that trims once bulk ingest goes idle. `None`
    /// when release or the bulk-idle trigger is disabled.
    pub fn spawn_bulk_idle_watcher(self: &Arc<Self>) -> Option<tokio::task::JoinHandle<()>> {
        let idle = self.bulk_idle?;
        self.trim.as_ref()?;
        // Check often enough that the trim lands within ~25% of `idle`.
        let tick_every = (idle / 4).clamp(Duration::from_millis(10), Duration::from_secs(15));
        let me = Arc::clone(self);
        Some(tokio::spawn(async move {
            let mut tick = tokio::time::interval(tick_every);
            loop {
                tick.tick().await;
                if me.bulk_idle_due() {
                    me.release_now("bulk_ingest_idle");
                }
            }
        }))
    }
}

#[cfg(not(target_env = "msvc"))]
mod jemalloc {
    use std::ffi::{CStr, CString};
    use std::os::raw::c_void;

    use tikv_jemalloc_sys::mallctl;

    /// `MALLCTL_ARENAS_ALL` from jemalloc.h.
    const ARENAS_ALL: u32 = 4096;

    unsafe fn write<T>(name: &CStr, mut value: T) -> Result<(), String> {
        let rc = mallctl(
            name.as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut value as *mut T as *mut c_void,
            std::mem::size_of::<T>(),
        );
        if rc == 0 {
            Ok(())
        } else {
            Err(format!("{}: errno {rc}", name.to_string_lossy()))
        }
    }

    pub(super) unsafe fn read<T: Default>(name: &CStr) -> Result<T, String> {
        let mut value = T::default();
        let mut len = std::mem::size_of::<T>();
        let rc = mallctl(
            name.as_ptr(),
            &mut value as *mut T as *mut c_void,
            &mut len,
            std::ptr::null_mut(),
            0,
        );
        if rc == 0 {
            Ok(value)
        } else {
            Err(format!("{}: errno {rc}", name.to_string_lossy()))
        }
    }

    pub(super) fn name(s: &str) -> CString {
        CString::new(s).expect("mallctl name has no NUL")
    }

    pub(super) fn configure(dirty_ms: isize, muzzy_ms: isize) -> Result<(), String> {
        // SAFETY: each name is a documented jemalloc control and each
        // value has the documented type (bool, ssize_t, unsigned).
        unsafe {
            // Without the background thread, decay only runs on
            // allocator activity, so an idle node never shrinks.
            // Linux/FreeBSD only (prod); elsewhere decay still applies
            // on the next allocator call.
            if let Err(e) = write(&name("background_thread"), true) {
                tracing::debug!(error = %e, "jemalloc background thread unavailable");
            }
            // Defaults for arenas created later...
            write(&name("arenas.dirty_decay_ms"), dirty_ms)?;
            write(&name("arenas.muzzy_decay_ms"), muzzy_ms)?;
            // ...and every arena that already exists.
            let n: u32 = read(&name("arenas.narenas"))?;
            for i in 0..n {
                // Arenas not yet initialized reject the write; they'll
                // pick up the defaults above when created.
                let _ = write(&name(&format!("arena.{i}.dirty_decay_ms")), dirty_ms);
                let _ = write(&name(&format!("arena.{i}.muzzy_decay_ms")), muzzy_ms);
            }
        }
        Ok(())
    }

    /// Release all unused dirty pages now instead of waiting for decay.
    pub(super) fn purge() {
        let n = name(&format!("arena.{ARENAS_ALL}.purge"));
        // SAFETY: `purge` takes no input or output.
        unsafe {
            mallctl(
                n.as_ptr(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
            );
        }
    }
}

#[cfg(target_env = "msvc")]
mod jemalloc {
    pub(super) fn configure(_: isize, _: isize) -> Result<(), String> {
        Err("jemalloc is not used on msvc".into())
    }
    pub(super) fn purge() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(pairs: &[(&str, &str)]) -> MemoryConfig {
        let map: std::collections::HashMap<_, _> = pairs.iter().copied().collect();
        MemoryConfig::from_lookup(|k| map.get(k).map(|v| v.to_string()))
    }

    #[test]
    fn small_is_the_default() {
        assert_eq!(cfg(&[]), MemoryConfig::for_profile(MemoryProfile::Small));
        assert_eq!(
            cfg(&[("NEBULA_MEMORY_PROFILE", "")]).profile,
            MemoryProfile::Small
        );
        assert_eq!(
            cfg(&[("NEBULA_MEMORY_PROFILE", "bogus")]).profile,
            MemoryProfile::Small
        );
    }

    #[test]
    fn fast_turns_trimming_off() {
        let c = cfg(&[("NEBULA_MEMORY_PROFILE", "fast")]);
        assert_eq!(c.profile, MemoryProfile::Fast);
        assert!(!c.trim_on_boot);
        assert_eq!(c.trim_interval, None);
    }

    #[test]
    fn overrides_apply_on_top_of_the_profile() {
        let c = cfg(&[
            ("NEBULA_MEMORY_TRIM_SECS", "0"),
            ("NEBULA_MEMORY_TRIM_BATCH", "500"),
        ]);
        assert_eq!(c.trim_interval, None);
        assert_eq!(c.trim_batch, 500);
        let c = cfg(&[
            ("NEBULA_MEMORY_PROFILE", "fast"),
            ("NEBULA_MEMORY_TRIM_SECS", "60"),
        ]);
        assert_eq!(c.trim_interval, Some(Duration::from_secs(60)));
    }

    #[test]
    fn trim_secs_zero_disables_release() {
        let c = cfg(&[("NEBULA_MEMORY_TRIM_SECS", "0")]);
        assert!(!c.trimming_enabled());
        assert!(cfg(&[]).trimming_enabled());
        assert_eq!(cfg(&[]).bulk_idle, Some(Duration::from_secs(60)));
        assert_eq!(
            cfg(&[("NEBULA_MEMORY_TRIM_BULK_IDLE_SECS", "0")]).bulk_idle,
            None
        );
    }

    fn counting_release(bulk_idle: Option<Duration>) -> (Arc<MemoryRelease>, Arc<AtomicU64>) {
        let n = Arc::new(AtomicU64::new(0));
        let n2 = Arc::clone(&n);
        let trim: TrimFn = Arc::new(move || {
            n2.fetch_add(1, Ordering::SeqCst);
        });
        (Arc::new(MemoryRelease::with_trim(Some(trim), bulk_idle)), n)
    }

    async fn wait_for(n: &AtomicU64, want: u64) {
        for _ in 0..200 {
            if n.load(Ordering::SeqCst) >= want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("trim count never reached {want}");
    }

    #[tokio::test]
    async fn release_now_runs_trim_and_disabled_is_noop() {
        let (r, n) = counting_release(None);
        assert!(r.release_now("test"));
        wait_for(&n, 1).await;
        let off = Arc::new(MemoryRelease::disabled());
        assert!(!off.release_now("test"));
        assert_eq!(off.trims_started(), 0);
    }

    #[tokio::test]
    async fn bulk_idle_trims_once_per_burst() {
        let (r, n) = counting_release(Some(Duration::from_millis(40)));
        let _w = r.spawn_bulk_idle_watcher().unwrap();
        // No burst: no trim.
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(n.load(Ordering::SeqCst), 0);
        // A burst of bulk requests keeps postponing the trim...
        for _ in 0..5 {
            r.note_bulk_ingest();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(n.load(Ordering::SeqCst), 0, "still within the idle window");
        // ...then one trim after it goes idle, and only one.
        wait_for(&n, 1).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn trim_off_means_no_release() {
        let c = cfg(&[("NEBULA_MEMORY_TRIM_SECS", "0")]);
        let emb: Arc<dyn nebula_embed::Embedder> = Arc::new(nebula_embed::MockEmbedder::new(8));
        let idx = Arc::new(
            TextIndex::new(
                emb,
                nebula_vector::Metric::Cosine,
                nebula_vector::HnswConfig::default(),
            )
            .unwrap(),
        );
        let r = Arc::new(MemoryRelease::for_index(idx, &c));
        assert!(!r.enabled());
        assert!(r.spawn_bulk_idle_watcher().is_none());
        assert!(!r.release_now("snapshot"));
    }

    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn allocator_settings_take_effect() {
        jemalloc::configure(1_234, 0).unwrap();
        // SAFETY: documented ssize_t / bool controls.
        let dirty: isize =
            unsafe { jemalloc::read(&jemalloc::name("arenas.dirty_decay_ms")) }.unwrap();
        assert_eq!(dirty, 1_234);
        #[cfg(target_os = "linux")]
        assert!(unsafe { jemalloc::read::<bool>(&jemalloc::name("background_thread")) }.unwrap());
        jemalloc::purge();
    }
}
