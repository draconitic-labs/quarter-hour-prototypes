pub mod catalog;
pub mod hyperliquid;
pub mod kalshi;
pub mod normalized;
pub mod reconnect;
pub mod reconstruction;
pub mod sequence;
pub mod venues;

pub use catalog::*;
pub use normalized::*;
pub use reconstruction::*;
pub use sequence::*;
pub use venues::*;

/// One coherent live clock: Unix epoch nanoseconds.
/// Adapters must not mix Instant::elapsed() into this field.
pub fn unix_now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod clock_tests {
    #[test]
    fn unix_now_ns_is_wall_clock_not_instant_elapsed() {
        let now = super::unix_now_ns();
        // 2020-01-01 .. 2100-01-01 in nanoseconds. Instant::elapsed after a
        // few seconds of process life cannot land in this range.
        assert!(now > 1_577_836_800_000_000_000);
        assert!(now < 4_102_444_800_000_000_000);
    }
}
