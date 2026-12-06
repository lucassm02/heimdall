use crate::store::StoreError;
use serde::Serialize;
use std::{
    collections::VecDeque,
    fs,
    sync::{Mutex, OnceLock},
    time::Duration,
};

const SAMPLE_LIMIT: usize = 512;
const NAMES: [&str; 9] = [
    "sqlite_write_wait",
    "sqlite_commit",
    "queue_wait",
    "target",
    "first_safe_row",
    "inspection",
    "serialization",
    "delivery_handoff",
    "sqlite_busy",
];

#[derive(Clone, Copy)]
pub enum Metric {
    SqliteWriteWait = 0,
    SqliteCommit = 1,
    QueueWait = 2,
    Target = 3,
    FirstSafeRow = 4,
    Inspection = 5,
    Serialization = 6,
    DeliveryHandoff = 7,
    SqliteBusy = 8,
}

#[derive(Default)]
struct Samples {
    count: u64,
    values: VecDeque<u64>,
}

#[derive(Serialize)]
pub struct MetricSummary {
    pub name: &'static str,
    pub count: u64,
    pub p95_ms: u64,
    pub max_ms: u64,
}

#[derive(Serialize)]
pub struct MetricsReport {
    pub samples: Vec<MetricSummary>,
    pub wal_bytes: u64,
    pub sample_limit: usize,
}

fn registry() -> &'static Mutex<[Samples; NAMES.len()]> {
    static REGISTRY: OnceLock<Mutex<[Samples; NAMES.len()]>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(std::array::from_fn(|_| Samples::default())))
}

pub fn observe(metric: Metric, elapsed: Duration) {
    sample(metric, elapsed.as_millis().min(u128::from(u64::MAX)) as u64);
}

pub fn count(metric: Metric) {
    sample(metric, 0);
}

pub fn sqlite_error(error: rusqlite::Error) -> StoreError {
    if matches!(error,rusqlite::Error::SqliteFailure(ref failure,_) if matches!(failure.code,rusqlite::ErrorCode::DatabaseBusy|rusqlite::ErrorCode::DatabaseLocked))
    {
        count(Metric::SqliteBusy);
        StoreError::StorageBusy
    } else {
        StoreError::Internal
    }
}

fn sample(metric: Metric, value: u64) {
    let Ok(mut guard) = registry().lock() else {
        return;
    };
    let bucket = &mut guard[metric as usize];
    bucket.count = bucket.count.saturating_add(1);
    if bucket.values.len() == SAMPLE_LIMIT {
        bucket.values.pop_front();
    }
    bucket.values.push_back(value);
}

pub fn report(db_path: &std::path::Path) -> MetricsReport {
    let guard = registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let samples = guard
        .iter()
        .enumerate()
        .map(|(index, bucket)| {
            let mut sorted: Vec<u64> = bucket.values.iter().copied().collect();
            sorted.sort_unstable();
            let p95_ms = if sorted.is_empty() {
                0
            } else {
                sorted[(sorted.len() * 95).div_ceil(100) - 1]
            };
            MetricSummary {
                name: NAMES[index],
                count: bucket.count,
                p95_ms,
                max_ms: sorted.last().copied().unwrap_or(0),
            }
        })
        .collect();
    let mut wal_path = db_path.as_os_str().to_owned();
    wal_path.push("-wal");
    let wal_bytes = fs::metadata(wal_path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    MetricsReport {
        samples,
        wal_bytes,
        sample_limit: SAMPLE_LIMIT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_have_fixed_cardinality_and_bounded_memory() {
        for _ in 0..(SAMPLE_LIMIT + 10) {
            observe(Metric::SqliteCommit, Duration::from_millis(3));
        }
        let report = report(std::path::Path::new("/missing/heimdall.db"));
        assert_eq!(report.samples.len(), NAMES.len());
        assert_eq!(report.sample_limit, SAMPLE_LIMIT);
        assert!(report.samples[Metric::SqliteCommit as usize].count >= (SAMPLE_LIMIT + 10) as u64);
        assert_eq!(report.samples[Metric::SqliteCommit as usize].p95_ms, 3);
        assert_eq!(report.wal_bytes, 0);
    }
}
