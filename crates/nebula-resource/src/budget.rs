//! Memory budget: snapshot admission and the "wants a bigger limit"
//! hint (design 0015 Phase 3 item 3, "the server knows its budget").
//!
//! A periodic snapshot transiently needs a lot of extra memory (up to
//! ~30 GiB on prod data, scaling with the corpus). Without a check, a
//! snapshot that starts with too little headroom drives the pod into
//! its cgroup limit and gets OOM-killed. This module:
//!
//! 1. **Estimates the snapshot peak.** [`MemoryBudget::track_peak`]
//!    samples `memory.current` while a snapshot runs and remembers the
//!    largest growth over the starting value. Until a snapshot has been
//!    observed, the estimate is seeded as `seed_fraction` x current
//!    usage (default 0.6: prod pods at 30-55 GiB peaked at up to
//!    ~30 GiB, i.e. roughly 0.55-1.0x; 0.6 plus the 1.2 margin below
//!    covers the observed cases at 0.72x).
//! 2. **Admits or defers periodic snapshots.** [`decide`] admits when
//!    `limit - current >= estimate x margin` (margin default 1.2), when
//!    there is no cgroup limit, when readings are unavailable, or when
//!    admission is turned off. Otherwise the caller defers and retries.
//! 3. **Says what it needs.** [`wants_limit`] turns a deferred snapshot
//!    or high memory pressure into one number: the cgroup limit that
//!    would admit the snapshot / relieve the pressure. An external
//!    controller reads it from `/healthz/memory` and resizes the pod in
//!    place.
//!
//! Everything that decides is a pure function over a [`MemoryReading`];
//! the OS read is behind the [`MemorySampler`] trait so tests inject
//! readings instead of needing a real cgroup.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;

use crate::{now_ms, OperatingMode, PressureLevel};

/// Byte values handed to the controller are rounded up to whole MiB.
const MIB: u64 = 1024 * 1024;

/// One reading of the cgroup's memory accounting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryReading {
    /// Working set: `memory.current - inactive_file` (v2) or
    /// `usage_in_bytes - total_inactive_file` (v1), floored at 0, the
    /// same figure the kubelet evicts on. Every decision here (headroom,
    /// admission, `wants_limit_bytes`, peak sampling) uses this, so page
    /// cache from writing a snapshot or the WAL never reads as need.
    pub current: Option<u64>,
    /// `memory.max` (v2) / `memory.limit_in_bytes` (v1). `None` when
    /// unlimited (`max`) or when there is no cgroup.
    pub limit: Option<u64>,
    /// Raw `memory.current` including page cache. Reported for
    /// debugging only; never used to decide anything.
    pub cgroup_current: Option<u64>,
}

impl MemoryReading {
    pub fn headroom(&self) -> Option<u64> {
        match (self.current, self.limit) {
            (Some(c), Some(l)) => Some(l.saturating_sub(c)),
            _ => None,
        }
    }
}

/// Source of memory readings. Production uses [`CgroupMemorySampler`];
/// tests inject fixed or scripted readings.
pub trait MemorySampler: Send + Sync {
    /// Take one reading. May do a small blocking file read.
    fn sample(&self) -> MemoryReading;
}

/// Reads cgroup v2 `memory.current`/`memory.max`, falling back to v1.
#[derive(Debug, Default, Clone, Copy)]
pub struct CgroupMemorySampler;

impl MemorySampler for CgroupMemorySampler {
    fn sample(&self) -> MemoryReading {
        let m = crate::probe::read_cgroup_memory_detail();
        MemoryReading {
            current: m.working_set,
            limit: m.limit,
            cgroup_current: m.raw_current,
        }
    }
}

/// Tunables, all env-overridable via [`BudgetConfig::from_lookup`].
#[derive(Debug, Clone, PartialEq)]
pub struct BudgetConfig {
    /// `NEBULA_SNAPSHOT_MEMORY_ADMISSION` (default `true`). `false`
    /// admits every snapshot, which is the behaviour before this module.
    pub admission_enabled: bool,
    /// `NEBULA_SNAPSHOT_HEADROOM_MARGIN` (default 1.2): headroom must be
    /// at least `estimate x margin`.
    pub headroom_margin: f64,
    /// `NEBULA_SNAPSHOT_PEAK_SEED_FRACTION` (default 0.6): estimate
    /// before any snapshot has been observed, as a fraction of current
    /// usage.
    pub seed_fraction: f64,
    /// `NEBULA_SNAPSHOT_DEFER_RETRY_SECS` (default 60): how long a
    /// deferred periodic snapshot waits before the next admission check.
    pub retry_interval: Duration,
    /// `NEBULA_SNAPSHOT_PEAK_SAMPLE_MS` (default 500): how often
    /// `memory.current` is sampled while a snapshot runs.
    pub peak_sample_interval: Duration,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            admission_enabled: true,
            headroom_margin: 1.2,
            seed_fraction: 0.6,
            retry_interval: Duration::from_secs(60),
            peak_sample_interval: Duration::from_millis(500),
        }
    }
}

impl BudgetConfig {
    pub fn from_env() -> Self {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Parse from any key lookup, so tests don't touch process env.
    /// Unparseable or out-of-range values keep the default.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let mut cfg = Self::default();
        if let Some(v) = get("NEBULA_SNAPSHOT_MEMORY_ADMISSION") {
            cfg.admission_enabled = !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "false" | "0" | "off" | "no"
            );
        }
        let f = |k: &str| get(k).and_then(|v| v.trim().parse::<f64>().ok());
        if let Some(m) = f("NEBULA_SNAPSHOT_HEADROOM_MARGIN").filter(|m| *m >= 1.0 && m.is_finite())
        {
            cfg.headroom_margin = m;
        }
        if let Some(s) =
            f("NEBULA_SNAPSHOT_PEAK_SEED_FRACTION").filter(|s| *s >= 0.0 && s.is_finite())
        {
            cfg.seed_fraction = s;
        }
        let u = |k: &str| get(k).and_then(|v| v.trim().parse::<u64>().ok());
        if let Some(s) = u("NEBULA_SNAPSHOT_DEFER_RETRY_SECS").filter(|s| *s > 0) {
            cfg.retry_interval = Duration::from_secs(s);
        }
        if let Some(ms) = u("NEBULA_SNAPSHOT_PEAK_SAMPLE_MS").filter(|ms| *ms > 0) {
            cfg.peak_sample_interval = Duration::from_millis(ms);
        }
        cfg
    }
}

/// Where the current peak estimate comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EstimateSource {
    /// Peak growth measured during the most recent snapshot.
    Observed,
    /// No snapshot observed yet: `seed_fraction x current`.
    Seed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeakEstimate {
    pub bytes: u64,
    pub source: EstimateSource,
}

/// Why a snapshot was admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitReason {
    /// `NEBULA_SNAPSHOT_MEMORY_ADMISSION=false`.
    Disabled,
    /// `memory.max = max` (or no cgroup limit at all).
    Unlimited,
    /// Limit known but usage or estimate unreadable: admit rather than
    /// block durability on a missing signal.
    NoReading,
    /// Headroom covers `estimate x margin`.
    Fits,
}

/// Outcome of an admission check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Admit(AdmitReason),
    Defer {
        current: u64,
        limit: u64,
        headroom: u64,
        /// `estimate x margin`, the headroom the snapshot needs.
        needed: u64,
        /// The limit that would admit it (`current + needed`, MiB-rounded).
        wants_limit: u64,
    },
}

impl Admission {
    pub fn admitted(&self) -> bool {
        matches!(self, Admission::Admit(_))
    }
}

fn round_up_mib(bytes: u64) -> u64 {
    bytes.div_ceil(MIB).saturating_mul(MIB)
}

fn scale(bytes: u64, factor: f64) -> u64 {
    let v = (bytes as f64 * factor).ceil();
    if v >= u64::MAX as f64 {
        u64::MAX
    } else {
        v as u64
    }
}

/// The admission rule. Pure.
pub fn decide(
    reading: MemoryReading,
    estimate: Option<u64>,
    margin: f64,
    enabled: bool,
) -> Admission {
    if !enabled {
        return Admission::Admit(AdmitReason::Disabled);
    }
    let Some(limit) = reading.limit else {
        return Admission::Admit(AdmitReason::Unlimited);
    };
    let (Some(current), Some(estimate)) = (reading.current, estimate) else {
        return Admission::Admit(AdmitReason::NoReading);
    };
    let headroom = limit.saturating_sub(current);
    let needed = scale(estimate, margin);
    if headroom >= needed {
        return Admission::Admit(AdmitReason::Fits);
    }
    Admission::Defer {
        current,
        limit,
        headroom,
        needed,
        wants_limit: round_up_mib(current.saturating_add(needed)),
    }
}

/// Why the node wants a bigger limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WantsReason {
    /// A periodic snapshot is deferred for lack of headroom.
    Snapshot,
    /// Memory pressure is at least `High`.
    Pressure,
    /// Both; the larger of the two limits is reported.
    SnapshotAndPressure,
}

/// The single limit the controller should resize to, or `None` when the
/// current limit is enough. Pure.
///
/// - Deferred snapshot: `current + estimate x margin`.
/// - Pressure `High`/`Critical`: `current / high_exit`, the limit at
///   which usage sits below the high-pressure exit watermark (so the
///   pressure level actually clears instead of hovering in the band).
///
/// Only values above the current limit are reported; with no limit or
/// no usage reading there is nothing to ask for.
pub fn wants_limit(
    reading: MemoryReading,
    snapshot_deferred: bool,
    estimate: Option<u64>,
    margin: f64,
    pressure: Option<PressureLevel>,
    high_exit: f64,
) -> Option<(u64, WantsReason)> {
    let (current, limit) = (reading.current?, reading.limit?);
    let snap = match (snapshot_deferred, estimate) {
        (true, Some(e)) => Some(round_up_mib(current.saturating_add(scale(e, margin)))),
        _ => None,
    }
    .filter(|w| *w > limit);
    let press = match pressure {
        Some(p) if p >= PressureLevel::High && high_exit > 0.0 => {
            Some(round_up_mib(scale(current, 1.0 / high_exit)))
        }
        _ => None,
    }
    .filter(|w| *w > limit);
    match (snap, press) {
        (Some(s), Some(p)) => Some((s.max(p), WantsReason::SnapshotAndPressure)),
        (Some(s), None) => Some((s, WantsReason::Snapshot)),
        (None, Some(p)) => Some((p, WantsReason::Pressure)),
        (None, None) => None,
    }
}

/// `GET /healthz/memory` body.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct MemoryStatus {
    /// Working set (`memory.current - inactive_file`).
    pub current_bytes: Option<u64>,
    /// Raw cgroup `memory.current`, page cache included (debugging only).
    pub cgroup_current_bytes: Option<u64>,
    pub limit_bytes: Option<u64>,
    pub headroom_bytes: Option<u64>,
    /// Memory pressure level ("ok" | "high" | "critical"); null when
    /// there is no limit to measure against.
    pub pressure: Option<PressureLevel>,
    pub mode: OperatingMode,
    pub snapshot_admission_enabled: bool,
    pub snapshot_headroom_margin: f64,
    pub snapshot_peak_estimate_bytes: Option<u64>,
    pub snapshot_peak_estimate_source: Option<EstimateSource>,
    pub deferred_snapshot: bool,
    /// Unix ms when the current deferral began; null when not deferred.
    pub deferred_since_ms: Option<u64>,
    pub snapshot_deferred_total: u64,
    /// The memory limit that would admit the pending snapshot or relieve
    /// high pressure; null when the current limit is enough.
    pub wants_limit_bytes: Option<u64>,
    pub wants_reason: Option<WantsReason>,
}

const NO_OBSERVATION: u64 = u64::MAX;

/// Shared snapshot-admission state. Cheap to share via `Arc`.
pub struct MemoryBudget {
    cfg: BudgetConfig,
    sampler: Arc<dyn MemorySampler>,
    /// Peak growth seen during the last tracked snapshot, or
    /// `NO_OBSERVATION`.
    observed_peak: AtomicU64,
    /// Unix ms when the pending deferral began; 0 = not deferred.
    deferred_since_ms: AtomicU64,
    deferred_total: AtomicU64,
}

impl MemoryBudget {
    pub fn new(cfg: BudgetConfig, sampler: Arc<dyn MemorySampler>) -> Self {
        Self {
            cfg,
            sampler,
            observed_peak: AtomicU64::new(NO_OBSERVATION),
            deferred_since_ms: AtomicU64::new(0),
            deferred_total: AtomicU64::new(0),
        }
    }

    /// Budget reading the real cgroup, configured from env.
    pub fn from_env() -> Self {
        Self::new(BudgetConfig::from_env(), Arc::new(CgroupMemorySampler))
    }

    pub fn config(&self) -> &BudgetConfig {
        &self.cfg
    }

    /// One reading from the sampler (a small blocking file read in prod).
    pub fn reading(&self) -> MemoryReading {
        self.sampler.sample()
    }

    /// Current peak estimate: the last observed peak if any, else the seed.
    pub fn estimate(&self, reading: MemoryReading) -> Option<PeakEstimate> {
        match self.observed_peak.load(Ordering::Relaxed) {
            NO_OBSERVATION => reading.current.map(|c| PeakEstimate {
                bytes: scale(c, self.cfg.seed_fraction),
                source: EstimateSource::Seed,
            }),
            bytes => Some(PeakEstimate {
                bytes,
                source: EstimateSource::Observed,
            }),
        }
    }

    /// Record a measured snapshot peak (growth over the starting usage).
    pub fn record_peak(&self, delta: u64) {
        // Keep the sentinel unambiguous.
        self.observed_peak
            .store(delta.min(NO_OBSERVATION - 1), Ordering::Relaxed);
    }

    pub fn deferred_since_ms(&self) -> Option<u64> {
        match self.deferred_since_ms.load(Ordering::Relaxed) {
            0 => None,
            t => Some(t),
        }
    }

    pub fn is_deferred(&self) -> bool {
        self.deferred_since_ms().is_some()
    }

    pub fn deferred_total(&self) -> u64 {
        self.deferred_total.load(Ordering::Relaxed)
    }

    fn decide_now(&self) -> (MemoryReading, Option<PeakEstimate>, Admission) {
        let reading = self.reading();
        let est = self.estimate(reading);
        let adm = decide(
            reading,
            est.map(|e| e.bytes),
            self.cfg.headroom_margin,
            self.cfg.admission_enabled,
        );
        (reading, est, adm)
    }

    /// Admission check for a *periodic* snapshot. On `Defer` the budget
    /// enters (or stays in) the deferred state and counts the deferral;
    /// on `Admit` any deferral is cleared.
    pub fn check_periodic(&self) -> Admission {
        let (_, est, adm) = self.decide_now();
        match adm {
            Admission::Admit(_) => {
                if self.deferred_since_ms.swap(0, Ordering::Relaxed) != 0 {
                    tracing::info!(
                        "snapshot admission: headroom available again; deferred snapshot admitted"
                    );
                }
            }
            Admission::Defer {
                current,
                limit,
                headroom,
                needed,
                wants_limit,
            } => {
                let _ = self.deferred_since_ms.compare_exchange(
                    0,
                    now_ms().max(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                self.deferred_total.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    current,
                    limit,
                    headroom,
                    needed,
                    wants_limit,
                    estimate_source = ?est.map(|e| e.source),
                    retry_secs = self.cfg.retry_interval.as_secs(),
                    "snapshot admission: not enough memory headroom; periodic snapshot deferred"
                );
            }
        }
        adm
    }

    /// Admission check for a manual/admin snapshot. Never blocks the
    /// snapshot and never changes the deferred state; warns when
    /// headroom is short so the operator knows the risk they took.
    pub fn check_manual(&self) -> Admission {
        let (_, est, adm) = self.decide_now();
        if let Admission::Defer {
            current,
            limit,
            headroom,
            needed,
            wants_limit,
        } = adm
        {
            tracing::warn!(
                current,
                limit,
                headroom,
                needed,
                wants_limit,
                estimate_source = ?est.map(|e| e.source),
                "snapshot admission: manual snapshot running with less headroom than its estimated peak; OOM risk"
            );
        }
        adm
    }

    /// Start measuring a snapshot's peak. Call [`PeakTracker::finish`]
    /// when the snapshot completes; the measured growth becomes the new
    /// estimate. Spawns one short-lived thread.
    pub fn track_peak(self: &Arc<Self>) -> PeakTracker {
        let baseline = self.reading().current;
        let (stop_tx, stop_rx) = mpsc::channel::<()>();
        let budget = Arc::clone(self);
        let interval = self.cfg.peak_sample_interval;
        let handle = baseline.map(|base| {
            std::thread::Builder::new()
                .name("snapshot-peak".into())
                .spawn(move || {
                    let mut peak = base;
                    loop {
                        if let Some(c) = budget.reading().current {
                            peak = peak.max(c);
                        }
                        match stop_rx.recv_timeout(interval) {
                            Err(mpsc::RecvTimeoutError::Timeout) => continue,
                            _ => break,
                        }
                    }
                    peak
                })
        });
        PeakTracker {
            budget: Arc::clone(self),
            baseline,
            stop: Some(stop_tx),
            handle: handle.and_then(|h| h.ok()),
        }
    }

    /// Assemble the `/healthz/memory` body from one reading plus the
    /// resource manager's pressure level and mode.
    pub fn status(
        &self,
        reading: MemoryReading,
        pressure: Option<PressureLevel>,
        mode: OperatingMode,
        high_exit: f64,
    ) -> MemoryStatus {
        let est = self.estimate(reading);
        let deferred_since = self.deferred_since_ms();
        let wants = wants_limit(
            reading,
            deferred_since.is_some(),
            est.map(|e| e.bytes),
            self.cfg.headroom_margin,
            pressure,
            high_exit,
        );
        MemoryStatus {
            current_bytes: reading.current,
            cgroup_current_bytes: reading.cgroup_current,
            limit_bytes: reading.limit,
            headroom_bytes: reading.headroom(),
            pressure,
            mode,
            snapshot_admission_enabled: self.cfg.admission_enabled,
            snapshot_headroom_margin: self.cfg.headroom_margin,
            snapshot_peak_estimate_bytes: est.map(|e| e.bytes),
            snapshot_peak_estimate_source: est.map(|e| e.source),
            deferred_snapshot: deferred_since.is_some(),
            deferred_since_ms: deferred_since,
            snapshot_deferred_total: self.deferred_total(),
            wants_limit_bytes: wants.map(|w| w.0),
            wants_reason: wants.map(|w| w.1),
        }
    }
}

/// Measures memory growth while a snapshot runs. Dropping it without
/// [`finish`](Self::finish) stops sampling and records nothing (a failed
/// snapshot shouldn't overwrite the estimate).
pub struct PeakTracker {
    budget: Arc<MemoryBudget>,
    baseline: Option<u64>,
    stop: Option<mpsc::Sender<()>>,
    handle: Option<std::thread::JoinHandle<u64>>,
}

impl PeakTracker {
    fn stop_and_join(&mut self) -> Option<u64> {
        drop(self.stop.take());
        self.handle.take().and_then(|h| h.join().ok())
    }

    /// Stop sampling, record the peak growth as the new estimate, and
    /// return it. `None` when usage is unreadable.
    pub fn finish(mut self) -> Option<u64> {
        let peak = self.stop_and_join()?;
        // One last reading in case the peak landed after the last tick.
        let peak = peak.max(self.budget.reading().current.unwrap_or(0));
        let delta = peak.saturating_sub(self.baseline?);
        self.budget.record_peak(delta);
        tracing::info!(
            baseline = self.baseline,
            peak,
            peak_delta = delta,
            "snapshot admission: recorded snapshot memory peak"
        );
        Some(delta)
    }
}

impl Drop for PeakTracker {
    fn drop(&mut self) {
        let _ = self.stop_and_join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    const GIB: u64 = 1024 * 1024 * 1024;

    fn r(current: Option<u64>, limit: Option<u64>) -> MemoryReading {
        MemoryReading {
            current,
            limit,
            cgroup_current: current,
        }
    }

    /// Sampler whose reading the test sets.
    struct Scripted(Mutex<MemoryReading>);
    impl Scripted {
        fn new(c: Option<u64>, l: Option<u64>) -> Arc<Self> {
            Arc::new(Self(Mutex::new(r(c, l))))
        }
        fn set(&self, c: Option<u64>, l: Option<u64>) {
            *self.0.lock() = r(c, l);
        }
    }
    impl MemorySampler for Scripted {
        fn sample(&self) -> MemoryReading {
            *self.0.lock()
        }
    }

    #[test]
    fn headroom_math_admits_and_defers_at_the_margin() {
        // 50 GiB used of 80: 30 GiB headroom. Estimate 25 GiB x 1.2 = 30.
        let reading = r(Some(50 * GIB), Some(80 * GIB));
        assert_eq!(
            decide(reading, Some(25 * GIB), 1.2, true),
            Admission::Admit(AdmitReason::Fits)
        );
        // Estimate 26 GiB needs 31.2 GiB > 30: defer.
        match decide(reading, Some(26 * GIB), 1.2, true) {
            Admission::Defer {
                headroom,
                needed,
                wants_limit,
                ..
            } => {
                assert_eq!(headroom, 30 * GIB);
                assert_eq!(needed, scale(26 * GIB, 1.2));
                assert!(wants_limit >= 50 * GIB + needed);
                assert_eq!(wants_limit % MIB, 0, "MiB-rounded");
                assert!(wants_limit - (50 * GIB + needed) < MIB);
            }
            other => panic!("expected defer, got {other:?}"),
        }
    }

    #[test]
    fn unlimited_cgroup_always_admits() {
        assert_eq!(
            decide(r(Some(500 * GIB), None), Some(400 * GIB), 1.2, true),
            Admission::Admit(AdmitReason::Unlimited)
        );
        assert_eq!(
            decide(r(None, None), None, 1.2, true),
            Admission::Admit(AdmitReason::Unlimited)
        );
    }

    #[test]
    fn flag_off_always_admits() {
        assert_eq!(
            decide(
                r(Some(79 * GIB), Some(80 * GIB)),
                Some(30 * GIB),
                1.2,
                false
            ),
            Admission::Admit(AdmitReason::Disabled)
        );
    }

    #[test]
    fn missing_usage_reading_admits() {
        assert_eq!(
            decide(r(None, Some(80 * GIB)), None, 1.2, true),
            Admission::Admit(AdmitReason::NoReading)
        );
    }

    #[test]
    fn over_limit_usage_defers_without_underflow() {
        let adm = decide(r(Some(90 * GIB), Some(80 * GIB)), Some(GIB), 1.2, true);
        assert!(matches!(adm, Admission::Defer { headroom: 0, .. }));
    }

    #[test]
    fn seed_estimate_scales_with_usage_until_observed() {
        let s = Scripted::new(Some(50 * GIB), Some(100 * GIB));
        let b = MemoryBudget::new(BudgetConfig::default(), s.clone());
        let e = b.estimate(b.reading()).unwrap();
        assert_eq!(e.source, EstimateSource::Seed);
        assert_eq!(e.bytes, 30 * GIB); // 0.6 x 50
        b.record_peak(7 * GIB);
        let e = b.estimate(b.reading()).unwrap();
        assert_eq!(
            e,
            PeakEstimate {
                bytes: 7 * GIB,
                source: EstimateSource::Observed
            }
        );
        // Observed estimates don't need a current reading.
        s.set(None, None);
        assert_eq!(b.estimate(b.reading()).unwrap().bytes, 7 * GIB);
    }

    #[test]
    fn periodic_deferral_sets_state_and_clears_on_admit() {
        let s = Scripted::new(Some(50 * GIB), Some(60 * GIB));
        let b = MemoryBudget::new(BudgetConfig::default(), s.clone());
        // Seed 30 GiB x 1.2 = 36 > 10 GiB headroom.
        assert!(!b.check_periodic().admitted());
        let since = b.deferred_since_ms().expect("deferred");
        assert_eq!(b.deferred_total(), 1);
        // A retry that still defers keeps the original timestamp.
        assert!(!b.check_periodic().admitted());
        assert_eq!(b.deferred_since_ms(), Some(since));
        assert_eq!(b.deferred_total(), 2);
        // The controller raises the limit: admitted, deferral cleared.
        s.set(Some(50 * GIB), Some(100 * GIB));
        assert!(b.check_periodic().admitted());
        assert!(!b.is_deferred());
        assert_eq!(b.deferred_total(), 2);
    }

    #[test]
    fn manual_check_warns_but_never_enters_deferred_state() {
        let s = Scripted::new(Some(50 * GIB), Some(60 * GIB));
        let b = MemoryBudget::new(BudgetConfig::default(), s);
        assert!(!b.check_manual().admitted());
        assert!(!b.is_deferred());
        assert_eq!(b.deferred_total(), 0);
    }

    #[test]
    fn wants_limit_for_deferred_snapshot() {
        let reading = r(Some(50 * GIB), Some(60 * GIB));
        let (w, why) = wants_limit(reading, true, Some(20 * GIB), 1.2, None, 0.78).unwrap();
        assert_eq!(why, WantsReason::Snapshot);
        assert!((74 * GIB..74 * GIB + MIB).contains(&w));
        // Not deferred: nothing to ask for.
        assert_eq!(
            wants_limit(reading, false, Some(20 * GIB), 1.2, None, 0.78),
            None
        );
    }

    #[test]
    fn wants_limit_for_pressure_targets_exit_watermark() {
        let reading = r(Some(90 * GIB), Some(100 * GIB));
        let (w, why) = wants_limit(
            reading,
            false,
            None,
            1.2,
            Some(PressureLevel::Critical),
            0.78,
        )
        .unwrap();
        assert_eq!(why, WantsReason::Pressure);
        // 90 / 0.78 = 115.4 GiB; usage then sits at the exit watermark.
        assert!(90.0 * GIB as f64 / w as f64 <= 0.78);
        assert!(w < 116 * GIB);
        // Ok pressure asks for nothing.
        assert_eq!(
            wants_limit(reading, false, None, 1.2, Some(PressureLevel::Ok), 0.78),
            None
        );
    }

    #[test]
    fn wants_limit_takes_the_larger_need_and_ignores_unlimited() {
        let reading = r(Some(90 * GIB), Some(100 * GIB));
        let (w, why) = wants_limit(
            reading,
            true,
            Some(30 * GIB),
            1.2,
            Some(PressureLevel::High),
            0.78,
        )
        .unwrap();
        assert_eq!(why, WantsReason::SnapshotAndPressure);
        assert!(w >= 126 * GIB); // 90 + 36 beats 90 / 0.78
        assert_eq!(
            wants_limit(
                r(Some(90 * GIB), None),
                true,
                Some(30 * GIB),
                1.2,
                Some(PressureLevel::High),
                0.78
            ),
            None
        );
    }

    #[test]
    fn peak_tracker_records_growth_over_baseline() {
        let s = Scripted::new(Some(10 * GIB), Some(100 * GIB));
        let cfg = BudgetConfig {
            peak_sample_interval: Duration::from_millis(5),
            ..BudgetConfig::default()
        };
        let b = Arc::new(MemoryBudget::new(cfg, s.clone()));
        let t = b.track_peak();
        std::thread::sleep(Duration::from_millis(30));
        s.set(Some(18 * GIB), Some(100 * GIB)); // snapshot buffers peak
        std::thread::sleep(Duration::from_millis(30));
        s.set(Some(12 * GIB), Some(100 * GIB)); // partly released
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(t.finish(), Some(8 * GIB));
        assert_eq!(
            b.estimate(b.reading()).unwrap(),
            PeakEstimate {
                bytes: 8 * GIB,
                source: EstimateSource::Observed
            }
        );
    }

    #[test]
    fn dropped_tracker_records_nothing() {
        let s = Scripted::new(Some(10 * GIB), Some(100 * GIB));
        let b = Arc::new(MemoryBudget::new(BudgetConfig::default(), s));
        drop(b.track_peak());
        assert_eq!(
            b.estimate(b.reading()).unwrap().source,
            EstimateSource::Seed
        );
    }

    #[test]
    fn decisions_use_working_set_not_page_cache() {
        // 42 GiB working set, but page cache pushes raw usage to 90 of 96.
        let reading = MemoryReading {
            current: Some(42 * GIB),
            limit: Some(96 * GIB),
            cgroup_current: Some(90 * GIB),
        };
        let s = Scripted::new(None, None);
        *s.0.lock() = reading;
        let b = Arc::new(MemoryBudget::new(BudgetConfig::default(), s));
        // Seed 0.6 x 42 = 25.2 GiB, x 1.2 = 30.24 < 54 GiB headroom.
        assert!(b.check_periodic().admitted());
        let st = b.status(
            reading,
            Some(PressureLevel::Ok),
            OperatingMode::Normal,
            0.78,
        );
        assert_eq!(st.current_bytes, Some(42 * GIB));
        assert_eq!(st.cgroup_current_bytes, Some(90 * GIB));
        assert_eq!(st.headroom_bytes, Some(54 * GIB));
        assert_eq!(st.wants_limit_bytes, None);
    }

    #[test]
    fn config_parsing() {
        let cfg = |pairs: &[(&str, &str)]| {
            let m: std::collections::HashMap<_, _> = pairs.iter().copied().collect();
            BudgetConfig::from_lookup(|k| m.get(k).map(|v| v.to_string()))
        };
        assert_eq!(cfg(&[]), BudgetConfig::default());
        assert!(!cfg(&[("NEBULA_SNAPSHOT_MEMORY_ADMISSION", "false")]).admission_enabled);
        assert!(cfg(&[("NEBULA_SNAPSHOT_MEMORY_ADMISSION", "true")]).admission_enabled);
        let c = cfg(&[
            ("NEBULA_SNAPSHOT_HEADROOM_MARGIN", "1.5"),
            ("NEBULA_SNAPSHOT_PEAK_SEED_FRACTION", "0.8"),
            ("NEBULA_SNAPSHOT_DEFER_RETRY_SECS", "120"),
            ("NEBULA_SNAPSHOT_PEAK_SAMPLE_MS", "250"),
        ]);
        assert_eq!(c.headroom_margin, 1.5);
        assert_eq!(c.seed_fraction, 0.8);
        assert_eq!(c.retry_interval, Duration::from_secs(120));
        assert_eq!(c.peak_sample_interval, Duration::from_millis(250));
        // A margin below 1 would admit snapshots that can't fit: ignored.
        assert_eq!(
            cfg(&[("NEBULA_SNAPSHOT_HEADROOM_MARGIN", "0.5")]).headroom_margin,
            1.2
        );
    }
}
