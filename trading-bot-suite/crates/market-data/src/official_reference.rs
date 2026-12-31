use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct ReferenceObservation {
    pub interval_id: String,
    pub sample_index: u32,
    pub value: f64,
    pub official: bool,
    pub received_at_ns: u64,
}
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ReferenceState {
    pub interval_id: Option<String>,
    pub opening_value: Option<f64>,
    pub samples: BTreeMap<u32, ReferenceObservation>,
    pub provisional_count: usize,
}
impl ReferenceState {
    pub fn reset(&mut self, interval_id: impl Into<String>, opening_value: Option<f64>) {
        self.interval_id = Some(interval_id.into());
        self.opening_value = opening_value;
        self.samples.clear();
        self.provisional_count = 0;
    }
    pub fn apply(&mut self, observation: ReferenceObservation) {
        if self.interval_id.as_deref() != Some(observation.interval_id.as_str()) {
            return;
        }
        match self.samples.get(&observation.sample_index) {
            Some(existing) if existing.official && !observation.official => return,
            Some(existing)
                if existing.official == observation.official
                    && existing.received_at_ns > observation.received_at_ns =>
            {
                return;
            }
            _ => {}
        }
        if !observation.official && !self.samples.contains_key(&observation.sample_index) {
            self.provisional_count = self.provisional_count.saturating_add(1);
        }
        if observation.official
            && self
                .samples
                .get(&observation.sample_index)
                .is_some_and(|existing| !existing.official)
        {
            self.provisional_count = self.provisional_count.saturating_sub(1);
        }
        self.samples.insert(observation.sample_index, observation);
    }
    #[must_use]
    pub fn mean(&self) -> Option<f64> {
        if self.samples.is_empty() {
            None
        } else {
            Some(
                self.samples
                    .values()
                    .map(|sample| sample.value)
                    .sum::<f64>()
                    / self.samples.len() as f64,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ReferenceObservation, ReferenceState};
    #[test]
    fn official_observation_replaces_provisional_without_double_counting() {
        let mut state = ReferenceState::default();
        state.reset("m", None);
        state.apply(ReferenceObservation {
            interval_id: "m".to_owned(),
            sample_index: 1,
            value: 100.0,
            official: false,
            received_at_ns: 1,
        });
        state.apply(ReferenceObservation {
            interval_id: "m".to_owned(),
            sample_index: 1,
            value: 101.0,
            official: true,
            received_at_ns: 2,
        });
        assert_eq!(state.samples.len(), 1);
        assert_eq!(state.provisional_count, 0);
        assert_eq!(state.mean(), Some(101.0));
    }
}
