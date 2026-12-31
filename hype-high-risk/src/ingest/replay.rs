use sha2::{Digest, Sha256};

use crate::causal_event::{ContinuityState, SequenceTracker};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayStimulus {
    Snapshot(u64),
    MarketUpdate(u64),
    Duplicate(u64),
    Reconnect,
    AccountEvent(String),
    RecorderPressure,
    RecorderRecovered,
    DecisionScheduled { event_ns: u64, decision_ns: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayResult {
    pub checksum: String,
    pub invalid_intervals: Vec<(usize, usize)>,
    pub account_events: Vec<String>,
    pub max_decision_age_ns: u64,
    pub recorder_incomplete_intervals: usize,
}

pub fn deterministic_recovery_replay(stimuli: &[ReplayStimulus]) -> ReplayResult {
    let mut sequence = SequenceTracker::default();
    let mut trace = Vec::new();
    let mut invalid_start = None;
    let mut invalid_intervals = Vec::new();
    let mut account_events = Vec::new();
    let mut max_decision_age_ns = 0;
    let mut recorder_open = false;
    let mut recorder_incomplete_intervals = 0;
    for (index, stimulus) in stimuli.iter().enumerate() {
        let state = match stimulus {
            ReplayStimulus::Snapshot(value) => Some(sequence.snapshot(*value).state),
            ReplayStimulus::MarketUpdate(value) | ReplayStimulus::Duplicate(value) => {
                Some(sequence.update(*value).state)
            }
            ReplayStimulus::Reconnect => Some(sequence.recovering().state),
            ReplayStimulus::AccountEvent(id) => {
                account_events.push(id.clone());
                None
            }
            ReplayStimulus::RecorderPressure => {
                if !recorder_open {
                    recorder_incomplete_intervals += 1;
                    recorder_open = true;
                }
                None
            }
            ReplayStimulus::RecorderRecovered => {
                recorder_open = false;
                None
            }
            ReplayStimulus::DecisionScheduled {
                event_ns,
                decision_ns,
            } => {
                max_decision_age_ns =
                    max_decision_age_ns.max(decision_ns.saturating_sub(*event_ns));
                None
            }
        };
        if let Some(state) = state {
            let valid = matches!(
                state,
                ContinuityState::Continuous | ContinuityState::Duplicate
            );
            match (valid, invalid_start) {
                (false, None) => invalid_start = Some(index),
                (true, Some(start)) => {
                    invalid_intervals.push((start, index));
                    invalid_start = None;
                }
                _ => {}
            }
            trace.push(format!("{index}:{state:?}"));
        } else {
            trace.push(format!("{index}:{stimulus:?}"));
        }
    }
    if let Some(start) = invalid_start {
        invalid_intervals.push((start, stimuli.len()));
    }
    let canonical = format!("{trace:?}|{invalid_intervals:?}|{account_events:?}|{max_decision_age_ns}|{recorder_incomplete_intervals}");
    let checksum = Sha256::digest(canonical.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    ReplayResult {
        checksum,
        invalid_intervals,
        account_events,
        max_decision_age_ns,
        recorder_incomplete_intervals,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BenchmarkReducerState {
    pub last_upstream_id: Option<String>,
    pub last_sequence: Option<u64>,
    pub accepted: u64,
    pub duplicates: u64,
    pub gaps: u64,
}

impl BenchmarkReducerState {
    pub fn reduce(&mut self, upstream_id: &str, sequence: u64) -> BenchmarkReduceOutcome {
        if self.last_upstream_id.as_deref() == Some(upstream_id)
            || self.last_sequence == Some(sequence)
        {
            self.duplicates += 1;
            return BenchmarkReduceOutcome::Duplicate;
        }
        if self
            .last_sequence
            .is_some_and(|last| sequence != last.saturating_add(1))
        {
            self.gaps += 1;
            self.last_sequence = Some(sequence);
            self.last_upstream_id = Some(upstream_id.into());
            return BenchmarkReduceOutcome::Gap;
        }
        self.last_sequence = Some(sequence);
        self.last_upstream_id = Some(upstream_id.into());
        self.accepted += 1;
        BenchmarkReduceOutcome::Accepted
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BenchmarkReduceOutcome {
    Accepted,
    Duplicate,
    Gap,
}
