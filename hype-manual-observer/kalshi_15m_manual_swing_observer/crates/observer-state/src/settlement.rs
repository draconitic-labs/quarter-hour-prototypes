use observer_domain::SettlementState;
use rust_decimal::Decimal;
use time::OffsetDateTime;

#[derive(Debug, Clone)]
pub struct FinalMinuteAccumulator {
    pub opening_reference: Option<Decimal>,
    pub official_instantaneous: Option<Decimal>,
    pub public_replica: Option<Decimal>,
    pub final_minute_sum: Decimal,
    pub final_minute_count: u32,
    pub window_start_exclusive: Option<OffsetDateTime>,
    pub window_end_inclusive: Option<OffsetDateTime>,
    pub close_time: OffsetDateTime,
    authoritative_window_seen: bool,
}

impl FinalMinuteAccumulator {
    pub fn new(close_time: OffsetDateTime, opening_reference: Option<Decimal>) -> Self {
        Self {
            opening_reference,
            official_instantaneous: None,
            public_replica: None,
            final_minute_sum: Decimal::ZERO,
            final_minute_count: 0,
            window_start_exclusive: Some(close_time - time::Duration::seconds(60)),
            window_end_inclusive: Some(close_time),
            close_time,
            authoritative_window_seen: false,
        }
    }

    pub fn accept_authoritative_window(&mut self, average: Decimal, count: u32) {
        self.authoritative_window_seen = true;
        self.final_minute_count = count.min(60);
        self.final_minute_sum = average * Decimal::from(self.final_minute_count);
    }

    /// Accumulate an official instantaneous tick into the final-minute window.
    /// Once the relay has supplied an authoritative window, local accumulation
    /// stops so the two mechanisms can never double-count.
    pub fn accept_local_tick(&mut self, source_time: OffsetDateTime, value: Decimal) -> bool {
        if self.authoritative_window_seen {
            return false;
        }
        let start = self.close_time - time::Duration::seconds(60);
        if source_time <= start || source_time > self.close_time || self.final_minute_count >= 60 {
            return false;
        }
        self.final_minute_sum += value;
        self.final_minute_count += 1;
        true
    }

    pub fn required_remaining_mean(&self) -> Option<Decimal> {
        let opening = self.opening_reference?;
        if self.final_minute_count >= 60 {
            return None;
        }
        let remaining = Decimal::from(60u32 - self.final_minute_count);
        Some((Decimal::from(60u32) * opening - self.final_minute_sum) / remaining)
    }

    pub fn projected_average(&self) -> Option<Decimal> {
        if self.final_minute_count == 0 {
            return self.official_instantaneous;
        }
        let assumed = self.official_instantaneous?;
        let remaining = Decimal::from(60u32 - self.final_minute_count);
        Some((self.final_minute_sum + assumed * remaining) / Decimal::from(60u32))
    }

    pub fn snapshot(&self, now: OffsetDateTime) -> SettlementState {
        let distance = self
            .opening_reference
            .zip(self.official_instantaneous)
            .map(|(o, c)| c - o);
        let percent = self.opening_reference.zip(distance).and_then(|(o, d)| {
            if o.is_zero() {
                None
            } else {
                Some(d / o * Decimal::from(100u32))
            }
        });
        SettlementState {
            opening_reference: self.opening_reference,
            official_instantaneous: self.official_instantaneous,
            public_replica: self.public_replica,
            projected_closing_average: self.projected_average(),
            final_minute_sum: self.final_minute_sum,
            final_minute_count: self.final_minute_count,
            required_remaining_mean: self.required_remaining_mean(),
            distance_from_reference: distance,
            distance_percent: percent,
            time_remaining_ms: (self.close_time - now).whole_milliseconds().max(0) as u64,
            exact_window_start_exclusive: self.window_start_exclusive,
            exact_window_end_inclusive: self.window_end_inclusive,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;
    #[test]
    fn required_mean_uses_remaining_observations() {
        let mut state = FinalMinuteAccumulator::new(
            datetime!(2026-08-12 18:45 UTC),
            Some(Decimal::new(5000, 2)),
        );
        state.final_minute_count = 30;
        state.final_minute_sum = Decimal::new(149_700, 2);
        assert_eq!(state.required_remaining_mean(), Some(Decimal::new(5010, 2)));
    }

    #[test]
    fn authoritative_window_supersedes_and_blocks_local_ticks() {
        let close = datetime!(2026-08-12 18:45 UTC);
        let mut state = FinalMinuteAccumulator::new(close, Some(Decimal::new(5000, 2)));
        assert!(state.accept_local_tick(close - time::Duration::seconds(30), Decimal::new(5000, 2)));
        assert_eq!(state.final_minute_count, 1);
        state.accept_authoritative_window(Decimal::new(5010, 2), 14);
        assert_eq!(state.final_minute_count, 14);
        assert!(
            !state.accept_local_tick(close - time::Duration::seconds(20), Decimal::new(5000, 2))
        );
        assert_eq!(state.final_minute_count, 14);
    }

    #[test]
    fn final_minute_start_is_exclusive_and_close_is_inclusive() {
        let close = datetime!(2026-08-12 18:45 UTC);
        let mut state = FinalMinuteAccumulator::new(close, Some(Decimal::new(5000, 2)));
        let start = close - time::Duration::seconds(60);
        assert!(!state.accept_local_tick(start, Decimal::new(5000, 2)));
        assert!(state.accept_local_tick(
            start + time::Duration::milliseconds(1),
            Decimal::new(5000, 2)
        ));
        assert!(state.accept_local_tick(close, Decimal::new(5000, 2)));
        assert!(!state.accept_local_tick(
            close + time::Duration::milliseconds(1),
            Decimal::new(5000, 2)
        ));
    }
}
