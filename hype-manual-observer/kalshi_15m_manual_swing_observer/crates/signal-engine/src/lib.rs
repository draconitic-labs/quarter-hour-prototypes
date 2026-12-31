pub mod advisory;
pub mod filter;
pub mod leg;
pub mod tapes;
pub mod thesis;

pub use advisory::*;
pub use filter::*;
pub use leg::*;
pub use tapes::{cue_for, theme_for};
pub use thesis::*;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SignalThresholds {
    pub strong_entry: f64,
    pub turn_forming: f64,
    pub exhaustion: f64,
    pub min_quality: f64,
    pub hysteresis_ms: u64,
    pub display_dwell_ms: u64,
    pub entry_dwell_ms: u64,
    pub exit_dwell_ms: u64,
}

impl Default for SignalThresholds {
    fn default() -> Self {
        Self {
            strong_entry: 0.34,
            turn_forming: 0.50,
            exhaustion: 0.58,
            min_quality: 0.20,
            hysteresis_ms: 800,
            display_dwell_ms: 0,
            entry_dwell_ms: 0,
            exit_dwell_ms: 0,
        }
    }
}
