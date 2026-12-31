use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Timelike, Utc};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};

use crate::{
    contract_registry::{ComparisonSemantics, RoundingMode, RoundingSpecification, TieSemantics},
    domain::BenchmarkObservation,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalMinuteAccumulator {
    pub expected_total_samples: u32,
    pub observed_samples: u32,
    pub observed_sum: Decimal,
    pub published_running_average: Option<Decimal>,
    pub last_value: Option<Decimal>,
    pub close_time: Option<DateTime<Utc>>,
    pub samples: BTreeMap<u32, Decimal>,
}

impl Default for FinalMinuteAccumulator {
    fn default() -> Self {
        Self::new(60)
    }
}

impl FinalMinuteAccumulator {
    pub fn new(expected_total_samples: u32) -> Self {
        Self {
            expected_total_samples,
            observed_samples: 0,
            observed_sum: Decimal::ZERO,
            published_running_average: None,
            last_value: None,
            close_time: None,
            samples: BTreeMap::new(),
        }
    }

    pub fn for_market(close_time: DateTime<Utc>) -> Self {
        Self {
            close_time: Some(close_time),
            ..Self::new(60)
        }
    }

    pub fn apply_timestamped_sample(
        &mut self,
        timestamp: DateTime<Utc>,
        value: Decimal,
    ) -> Result<u32, SampleError> {
        let close = self.close_time.ok_or(SampleError::CloseTimeUnknown)?;
        if timestamp.nanosecond() != close.nanosecond() {
            return Err(SampleError::OffGridTimestamp);
        }
        let window_start = close - Duration::seconds(60);
        if timestamp <= window_start || timestamp > close {
            return Err(SampleError::OutsideFinalMinute);
        }
        let distance = (close - timestamp).num_seconds();
        let sample_number =
            u32::try_from(60 - distance).map_err(|_| SampleError::OutsideFinalMinute)?;
        if !(1..=60).contains(&sample_number) {
            return Err(SampleError::OutsideFinalMinute);
        }
        if self.samples.contains_key(&sample_number) {
            return Err(SampleError::DuplicateSample(sample_number));
        }
        self.samples.insert(sample_number, value);
        self.recompute();
        Ok(sample_number)
    }

    pub fn apply_official_observation(
        &mut self,
        observation: &BenchmarkObservation,
    ) -> Result<u32, SampleError> {
        let timestamp = observation
            .upstream_timestamp
            .ok_or(SampleError::TimestampUnknown)?;
        self.apply_timestamped_sample(timestamp, observation.value)
    }

    pub fn remaining_samples(&self) -> u32 {
        self.expected_total_samples
            .saturating_sub(self.observed_samples)
    }

    pub fn required_remaining_mean(&self, target_average: Decimal) -> Option<Decimal> {
        required_remaining_mean(
            self.expected_total_samples,
            self.observed_samples,
            self.observed_sum,
            target_average,
        )
    }

    pub fn settled_above(&self, target_average: Decimal) -> Option<bool> {
        if self.observed_samples < self.expected_total_samples || self.expected_total_samples == 0 {
            return None;
        }
        Some(self.observed_sum / Decimal::from(self.expected_total_samples) >= target_average)
    }

    fn recompute(&mut self) {
        self.observed_samples = self.samples.len() as u32;
        self.observed_sum = self.samples.values().copied().sum();
        self.last_value = self.samples.last_key_value().map(|(_, value)| *value);
        self.published_running_average = (self.observed_samples > 0)
            .then(|| self.observed_sum / Decimal::from(self.observed_samples));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SampleError {
    #[error("market close time is unknown")]
    CloseTimeUnknown,
    #[error("official observation timestamp is unknown")]
    TimestampUnknown,
    #[error("sample is outside the exact (close-60s, close] interval")]
    OutsideFinalMinute,
    #[error("sample timestamp is not aligned to the market close subsecond grid")]
    OffGridTimestamp,
    #[error("sample number {0} was already observed")]
    DuplicateSample(u32),
}

pub fn required_remaining_mean(
    total_samples: u32,
    observed_samples: u32,
    observed_sum: Decimal,
    target_average: Decimal,
) -> Option<Decimal> {
    let remaining = total_samples.checked_sub(observed_samples)?;
    if remaining == 0 {
        return None;
    }
    Some((Decimal::from(total_samples) * target_average - observed_sum) / Decimal::from(remaining))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequiredRemainingState {
    /// Exact fixed-point sum still required across every unobserved sample.
    pub required_sum: Decimal,
    pub remaining_samples: u32,
}

impl RequiredRemainingState {
    pub fn mean(self) -> Decimal {
        self.required_sum / Decimal::from(self.remaining_samples)
    }

    pub fn after_sample(self, sample: Decimal) -> Option<Self> {
        let remaining_samples = self.remaining_samples.checked_sub(1)?;
        if remaining_samples == 0 {
            return None;
        }
        Some(Self {
            required_sum: self.required_sum - sample,
            remaining_samples,
        })
    }
}

pub fn required_remaining_state(
    total_samples: u32,
    observed_samples: u32,
    observed_sum: Decimal,
    target_average: Decimal,
) -> Option<RequiredRemainingState> {
    let remaining_samples = total_samples.checked_sub(observed_samples)?;
    if remaining_samples == 0 {
        return None;
    }
    Some(RequiredRemainingState {
        required_sum: Decimal::from(total_samples) * target_average - observed_sum,
        remaining_samples,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementOutcome {
    Yes,
    No,
    Void,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactTieBoundarySet {
    pub rounded_reference: Decimal,
    pub raw_tie_lower: Decimal,
    pub raw_tie_upper: Decimal,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
    pub is_empty: bool,
    pub tie_outcome: SettlementOutcome,
}

pub fn exact_tie_boundary_set(
    opening_reference: Decimal,
    rounding: &RoundingSpecification,
    tie_semantics: TieSemantics,
) -> Result<ExactTieBoundarySet, RoundingError> {
    if rounding.precision_increment <= Decimal::ZERO {
        return Err(RoundingError::NonPositiveIncrement);
    }
    let rounded_reference = if rounding.round_opening {
        round_to_increment(opening_reference, rounding)?
    } else {
        opening_reference
    };
    let tie_outcome = match tie_semantics {
        TieSemantics::YesWins => SettlementOutcome::Yes,
        TieSemantics::NoWins => SettlementOutcome::No,
        TieSemantics::Void => SettlementOutcome::Void,
    };
    if !rounding.round_closing {
        return Ok(ExactTieBoundarySet {
            rounded_reference,
            raw_tie_lower: rounded_reference,
            raw_tie_upper: rounded_reference,
            lower_inclusive: true,
            upper_inclusive: true,
            is_empty: false,
            tie_outcome,
        });
    }
    if rounded_reference % rounding.precision_increment != Decimal::ZERO {
        return Ok(ExactTieBoundarySet {
            rounded_reference,
            raw_tie_lower: rounded_reference,
            raw_tie_upper: rounded_reference,
            lower_inclusive: false,
            upper_inclusive: false,
            is_empty: true,
            tie_outcome,
        });
    }
    let half = rounding.precision_increment / Decimal::from(2u32);
    let rounded_units = rounded_reference / rounding.precision_increment;
    let is_even_unit = (rounded_units % Decimal::from(2u32)) == Decimal::ZERO;
    let (raw_tie_lower, raw_tie_upper, lower_inclusive, upper_inclusive) = match rounding.mode {
        RoundingMode::HalfUp => (
            rounded_reference - half,
            rounded_reference + half,
            true,
            false,
        ),
        RoundingMode::HalfEven => (
            rounded_reference - half,
            rounded_reference + half,
            is_even_unit,
            is_even_unit,
        ),
        RoundingMode::Down => (
            rounded_reference,
            rounded_reference + rounding.precision_increment,
            true,
            false,
        ),
        RoundingMode::Up => (
            rounded_reference - rounding.precision_increment,
            rounded_reference,
            false,
            true,
        ),
    };
    Ok(ExactTieBoundarySet {
        rounded_reference,
        raw_tie_lower,
        raw_tie_upper,
        lower_inclusive,
        upper_inclusive,
        is_empty: false,
        tie_outcome,
    })
}

pub fn settlement_outcome(
    raw_opening: Decimal,
    raw_closing: Decimal,
    comparison: ComparisonSemantics,
    tie_semantics: TieSemantics,
    rounding: &RoundingSpecification,
) -> Result<SettlementOutcome, RoundingError> {
    let opening = if rounding.round_opening {
        round_to_increment(raw_opening, rounding)?
    } else {
        raw_opening
    };
    let closing = if rounding.round_closing {
        round_to_increment(raw_closing, rounding)?
    } else {
        raw_closing
    };
    if closing == opening {
        return Ok(match tie_semantics {
            TieSemantics::YesWins => SettlementOutcome::Yes,
            TieSemantics::NoWins => SettlementOutcome::No,
            TieSemantics::Void => SettlementOutcome::Void,
        });
    }
    let yes = match comparison {
        ComparisonSemantics::GreaterThan => closing > opening,
        ComparisonSemantics::GreaterThanOrEqual => closing >= opening,
    };
    Ok(if yes {
        SettlementOutcome::Yes
    } else {
        SettlementOutcome::No
    })
}

fn round_to_increment(
    value: Decimal,
    specification: &RoundingSpecification,
) -> Result<Decimal, RoundingError> {
    if specification.precision_increment <= Decimal::ZERO {
        return Err(RoundingError::NonPositiveIncrement);
    }
    let strategy = match specification.mode {
        RoundingMode::HalfUp => RoundingStrategy::MidpointAwayFromZero,
        RoundingMode::HalfEven => RoundingStrategy::MidpointNearestEven,
        RoundingMode::Down => RoundingStrategy::ToNegativeInfinity,
        RoundingMode::Up => RoundingStrategy::ToPositiveInfinity,
    };
    let units = (value / specification.precision_increment).round_dp_with_strategy(0, strategy);
    Ok(units * specification.precision_increment)
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RoundingError {
    #[error("rounding precision increment must be positive")]
    NonPositiveIncrement,
}
