use observer_domain::SequenceState;

#[derive(Debug, Default, Clone)]
pub struct SequenceTracker {
    last: Option<u64>,
}

impl SequenceTracker {
    pub fn observe(&mut self, observed: Option<u64>, is_snapshot: bool) -> SequenceState {
        let Some(sequence) = observed else {
            return SequenceState::Unsequenced;
        };
        if is_snapshot {
            self.last = Some(sequence);
            return SequenceState::Snapshot { sequence };
        }
        if let Some(previous) = self.last {
            if sequence > previous + 1 {
                let state = SequenceState::Gap {
                    expected: previous + 1,
                    observed: sequence,
                };
                self.last = Some(sequence);
                return state;
            }
        }
        let previous = self.last;
        self.last = Some(sequence);
        SequenceState::Delta { sequence, previous }
    }

    pub fn mark_recovered(&mut self, sequence: u64) -> SequenceState {
        self.last = Some(sequence);
        SequenceState::Recovered {
            snapshot_sequence: sequence,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_gap_without_applying_across_it() {
        let mut tracker = SequenceTracker::default();
        let first = tracker.observe(Some(10), true);
        assert!(matches!(first, SequenceState::Snapshot { sequence: 10 }));
        let gap = tracker.observe(Some(14), false);
        assert!(matches!(
            gap,
            SequenceState::Gap {
                expected: 11,
                observed: 14
            }
        ));
    }
}
