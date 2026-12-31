use std::{sync::OnceLock, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};
pub fn monotonic_ns() -> u64 { static START: OnceLock<Instant> = OnceLock::new(); START.get_or_init(Instant::now).elapsed().as_nanos().min(u64::MAX as u128) as u64 }
pub fn realtime_ms() -> i64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_millis().min(i64::MAX as u128) as i64 }
