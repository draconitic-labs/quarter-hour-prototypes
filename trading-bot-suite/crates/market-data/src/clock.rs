use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SourceClock {
    pub offset_ms: i64,
    pub jitter_ms: u64,
    pub observations: u64,
}
impl SourceClock {
    pub fn observe(&mut self, source_time_ms: i64, received_time_ms: i64) {
        let offset = received_time_ms.saturating_sub(source_time_ms);
        let error = offset.saturating_sub(self.offset_ms).unsigned_abs();
        self.offset_ms = if self.observations == 0 {
            offset
        } else {
            (self.offset_ms.saturating_mul(7).saturating_add(offset)) / 8
        };
        self.jitter_ms = if self.observations == 0 {
            error
        } else {
            (self.jitter_ms.saturating_mul(7).saturating_add(error)) / 8
        };
        self.observations = self.observations.saturating_add(1);
    }
    #[must_use]
    pub fn is_valid(&self, source_time_ms: i64, received_time_ms: i64) -> bool {
        received_time_ms.saturating_sub(source_time_ms).abs() < 120_000 && self.jitter_ms < 30_000
    }
}

#[derive(Debug, Clone)]
pub struct TimingStats {
    samples_us: VecDeque<u64>,
    capacity: usize,
}
impl TimingStats {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            samples_us: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }
    pub fn record(&mut self, sample_us: u64) {
        if self.samples_us.len() >= self.capacity {
            self.samples_us.pop_front();
        }
        self.samples_us.push_back(sample_us);
    }
    #[must_use]
    pub fn count(&self) -> usize {
        self.samples_us.len()
    }
    #[must_use]
    pub fn p99_us(&self) -> u64 {
        if self.samples_us.is_empty() {
            return 0;
        }
        let mut values: Vec<_> = self.samples_us.iter().copied().collect();
        values.sort_unstable();
        let index = ((values.len() * 99).saturating_sub(1) / 100).min(values.len() - 1);
        values[index]
    }
}

#[cfg(test)]
mod tests {
    use super::{SourceClock, TimingStats};
    #[test]
    fn source_clock_rejects_gross_skew_and_stats_are_bounded() {
        let mut clock = SourceClock::default();
        clock.observe(100, 110);
        assert!(clock.is_valid(100, 110));
        assert!(!clock.is_valid(0, 500_000));
        let mut stats = TimingStats::new(3);
        for value in [30, 10, 20, 40] {
            stats.record(value);
        }
        assert_eq!(stats.count(), 3);
        assert_eq!(stats.p99_us(), 40);
    }
}
