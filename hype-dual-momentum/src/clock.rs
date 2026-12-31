use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A receive-side clock that records both wall time and a process-monotonic
/// ordering time. The monotonic value is stored as nanoseconds from process
/// start and must never be compared across independent process launches.
#[derive(Debug, Clone)]
pub struct CausalClock {
    process_start: Instant,
}

impl Default for CausalClock {
    fn default() -> Self {
        Self {
            process_start: Instant::now(),
        }
    }
}

impl CausalClock {
    pub fn stamp(&self) -> ReceiveStamp {
        let wall_time = Utc::now();
        let monotonic_ns = self
            .process_start
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        ReceiveStamp {
            wall_time,
            wall_time_unix_ns: system_time_ns(SystemTime::now()),
            monotonic_ns,
        }
    }

    pub fn elapsed(&self) -> Duration {
        self.process_start.elapsed()
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ReceiveStamp {
    pub wall_time: DateTime<Utc>,
    pub wall_time_unix_ns: u64,
    pub monotonic_ns: u64,
}

fn system_time_ns(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}
