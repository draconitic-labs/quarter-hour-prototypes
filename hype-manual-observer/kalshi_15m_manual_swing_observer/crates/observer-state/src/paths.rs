use observer_domain::{ChartPoint, SourceId};
use rust_decimal::Decimal;
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroUsize,
    sync::Arc,
};
use time::OffsetDateTime;

/// Exports are cached behind an Arc and rebuilt at most once per this interval,
/// so per-event snapshots share one copy instead of cloning every path.
const EXPORT_REBUILD_INTERVAL_NS: u64 = 100_000_000;

#[derive(Debug, Clone)]
pub struct PathStore {
    max_points_per_path: NonZeroUsize,
    paths: BTreeMap<String, VecDeque<ChartPoint>>,
    dirty: bool,
    cached: Arc<BTreeMap<String, Vec<ChartPoint>>>,
    cached_at_ns: u64,
}

impl PathStore {
    pub fn new(max_points_per_path: NonZeroUsize) -> Self {
        Self {
            max_points_per_path,
            paths: BTreeMap::new(),
            dirty: false,
            cached: Arc::new(BTreeMap::new()),
            cached_at_ns: 0,
        }
    }

    pub fn push(
        &mut self,
        name: impl Into<String>,
        source_id: SourceId,
        monotonic_ns: u64,
        wall_time: Option<OffsetDateTime>,
        value: Decimal,
    ) {
        let path = self.paths.entry(name.into()).or_default();
        path.push_back(ChartPoint {
            monotonic_ns,
            wall_time,
            value,
            source_id,
        });
        while path.len() > self.max_points_per_path.get() {
            path.pop_front();
        }
        self.dirty = true;
    }

    /// Shared snapshot of every path, rebuilt at a bounded cadence.
    pub fn export_at(&mut self, now_ns: u64) -> Arc<BTreeMap<String, Vec<ChartPoint>>> {
        let stale = now_ns < self.cached_at_ns
            || now_ns.saturating_sub(self.cached_at_ns) >= EXPORT_REBUILD_INTERVAL_NS;
        if self.dirty && stale {
            self.cached = Arc::new(
                self.paths
                    .iter()
                    .map(|(name, values)| (name.clone(), values.iter().cloned().collect()))
                    .collect(),
            );
            self.cached_at_ns = now_ns;
            self.dirty = false;
        }
        self.cached.clone()
    }

    /// Immediate uncached copy; used by tests and one-shot consumers.
    pub fn export(&self) -> BTreeMap<String, Vec<ChartPoint>> {
        self.paths
            .iter()
            .map(|(name, values)| (name.clone(), values.iter().cloned().collect()))
            .collect()
    }

    pub fn points_len(&self, name: &str) -> usize {
        self.paths.get(name).map(VecDeque::len).unwrap_or(0)
    }

    pub fn latest(&self, name: &str) -> Option<&ChartPoint> {
        self.paths.get(name)?.back()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_export_is_shared_then_refreshed_on_cadence() {
        let mut store = PathStore::new(NonZeroUsize::new(10).unwrap());
        store.push("a", SourceId::new("s"), 1, None, Decimal::ONE);
        let first = store.export_at(1_000_000_000);
        assert_eq!(first.get("a").map(Vec::len), Some(1));
        store.push("a", SourceId::new("s"), 2, None, Decimal::TWO);
        // Within the rebuild interval the cached copy is reused.
        let same = store.export_at(1_000_000_000 + 1);
        assert!(Arc::ptr_eq(&first, &same));
        // After the interval elapses the new point becomes visible.
        let refreshed = store.export_at(1_000_000_000 + EXPORT_REBUILD_INTERVAL_NS);
        assert_eq!(refreshed.get("a").map(Vec::len), Some(2));
        assert_eq!(store.points_len("a"), 2);
    }
}
