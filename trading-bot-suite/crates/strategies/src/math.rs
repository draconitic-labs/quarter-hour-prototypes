use bot_domain::{Asset, CausalMarketState, Outcome, SourceValue};

#[derive(Debug, Clone, Copy)]
pub(crate) struct Features {
    pub coinbase: f64,
    pub kraken: f64,
    pub spot: f64,
    pub reference: f64,
    pub kalshi_mid: f64,
    pub spread: f64,
    pub book_pressure: f64,
    pub dispersion: f64,
    pub spot_return: f64,
    pub coinbase_return: f64,
    pub kraken_return: f64,
    pub reference_return: f64,
    pub kalshi_return: f64,
    pub signed_flow: f64,
    pub drift_per_second: f64,
    pub volatility_per_sqrt_second: f64,
    pub newest_spot_age_ms: u64,
    pub oldest_spot_age_ms: u64,
    pub spot_receive_interval_ms: Option<u64>,
    pub spot_source_interval_ms: Option<u64>,
    pub spot_changed: bool,
    pub reference_changed: bool,
    pub kalshi_changed: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct FeatureTracker {
    last_coinbase: Option<f64>,
    last_kraken: Option<f64>,
    last_spot: Option<f64>,
    last_reference: Option<f64>,
    last_kalshi_mid: Option<f64>,
    last_innovation_ns: Option<u64>,
    last_coinbase_version: Option<u64>,
    last_kraken_version: Option<u64>,
    last_reference_version: Option<u64>,
    last_kalshi_version: Option<u64>,
    last_coinbase_received_ns: Option<u64>,
    last_kraken_received_ns: Option<u64>,
    last_coinbase_source_ms: Option<i64>,
    last_kraken_source_ms: Option<i64>,
    variance: f64,
    drift: Ema,
}

impl Default for FeatureTracker {
    fn default() -> Self {
        Self {
            last_coinbase: None,
            last_kraken: None,
            last_spot: None,
            last_reference: None,
            last_kalshi_mid: None,
            last_innovation_ns: None,
            last_coinbase_version: None,
            last_kraken_version: None,
            last_reference_version: None,
            last_kalshi_version: None,
            last_coinbase_received_ns: None,
            last_kraken_received_ns: None,
            last_coinbase_source_ms: None,
            last_kraken_source_ms: None,
            variance: 1e-8,
            drift: Ema::new(0.08),
        }
    }
}

impl FeatureTracker {
    pub fn update(
        &mut self,
        state: &CausalMarketState,
        config: &crate::StrategyConfig,
    ) -> Option<Features> {
        if crate::missing_required(state, config).is_some() {
            return None;
        }
        let coinbase_source = state.sources.get("coinbase-spot")?;
        let kraken_source = state.sources.get("kraken-spot")?;
        let reference_source = state.sources.get("settlement-reference-state")?;
        let kalshi_source = state.sources.get("kalshi-active-market")?;
        let (coinbase, raw_coinbase_flow) = spot_value(&coinbase_source.value)?;
        let (kraken, raw_kraken_flow) = spot_value(&kraken_source.value)?;
        let coinbase_changed = self.last_coinbase_version != Some(coinbase_source.version);
        let kraken_changed = self.last_kraken_version != Some(kraken_source.version);
        let reference_changed = self.last_reference_version != Some(reference_source.version);
        let kalshi_changed = self.last_kalshi_version != Some(kalshi_source.version);
        let coinbase_flow = if coinbase_changed {
            raw_coinbase_flow
        } else {
            0.0
        };
        let kraken_flow = if kraken_changed { raw_kraken_flow } else { 0.0 };
        let spot = f64::midpoint(coinbase, kraken);
        let reference = state.reference_value.unwrap_or(spot);
        let yes_bid = state.kalshi_book.best_wire_bid(Outcome::Yes)?;
        let yes_ask = state.kalshi_book.best_wire_ask(Outcome::Yes)?;
        let kalshi_mid = f64::midpoint(yes_bid.price.as_f64(), yes_ask.price.as_f64());
        let spread = (yes_ask.price.as_f64() - yes_bid.price.as_f64()).max(0.0);
        let total_touch = yes_bid
            .quantity
            .raw()
            .saturating_add(yes_ask.quantity.raw());
        let book_pressure = if total_touch > 0 {
            (yes_bid.quantity.raw() - yes_ask.quantity.raw()) as f64 / total_touch as f64
        } else {
            0.0
        };
        let spot_changed = coinbase_changed || kraken_changed;
        let coinbase_return = if coinbase_changed {
            log_return(coinbase, self.last_coinbase)
        } else {
            0.0
        };
        let kraken_return = if kraken_changed {
            log_return(kraken, self.last_kraken)
        } else {
            0.0
        };
        let spot_return = if spot_changed {
            log_return(spot, self.last_spot)
        } else {
            0.0
        };
        let reference_return = if reference_changed {
            log_return(reference, self.last_reference)
        } else {
            0.0
        };
        let kalshi_return = if kalshi_changed {
            logit(kalshi_mid) - self.last_kalshi_mid.map_or(logit(kalshi_mid), logit)
        } else {
            0.0
        };
        let innovation_ns = if reference_changed {
            Some(reference_source.received_at_ns)
        } else if spot_changed {
            Some(
                coinbase_source
                    .received_at_ns
                    .max(kraken_source.received_at_ns),
            )
        } else {
            None
        };
        let dt = innovation_ns.and_then(|current| {
            self.last_innovation_ns
                .map(|last| current.saturating_sub(last) as f64 / 1e9)
        });
        if dt.is_some_and(|dt| dt > 0.0) && (reference_return != 0.0 || spot_return != 0.0) {
            let innovation = if reference_return == 0.0 {
                spot_return
            } else {
                reference_return
            };
            let dt = dt.unwrap_or_default();
            let rate = innovation / dt;
            self.drift.update(rate.clamp(-0.01, 0.01));
            self.variance = 0.97 * self.variance + 0.03 * innovation * innovation / dt.max(1e-3);
        }
        let newest_changed_spot = if coinbase_changed
            && (!kraken_changed || coinbase_source.received_at_ns >= kraken_source.received_at_ns)
        {
            Some((coinbase_source, true))
        } else if kraken_changed {
            Some((kraken_source, false))
        } else {
            None
        };
        let (spot_receive_interval_ms, spot_source_interval_ms) =
            newest_changed_spot.map_or((None, None), |(source, is_coinbase)| {
                let (last_received_ns, last_source_ms) = if is_coinbase {
                    (self.last_coinbase_received_ns, self.last_coinbase_source_ms)
                } else {
                    (self.last_kraken_received_ns, self.last_kraken_source_ms)
                };
                (
                    last_received_ns
                        .map(|last| source.received_at_ns.saturating_sub(last) / 1_000_000),
                    source.source_time_ms.and_then(|current| {
                        last_source_ms
                            .and_then(|last| u64::try_from(current.saturating_sub(last)).ok())
                    }),
                )
            });
        if coinbase_changed {
            self.last_coinbase = Some(coinbase);
            self.last_coinbase_received_ns = Some(coinbase_source.received_at_ns);
            if coinbase_source.source_time_ms.is_some() {
                self.last_coinbase_source_ms = coinbase_source.source_time_ms;
            }
        }
        if kraken_changed {
            self.last_kraken = Some(kraken);
            self.last_kraken_received_ns = Some(kraken_source.received_at_ns);
            if kraken_source.source_time_ms.is_some() {
                self.last_kraken_source_ms = kraken_source.source_time_ms;
            }
        }
        if spot_changed {
            self.last_spot = Some(spot);
        }
        if reference_changed {
            self.last_reference = Some(reference);
        }
        if kalshi_changed {
            self.last_kalshi_mid = Some(kalshi_mid);
        }
        if innovation_ns.is_some() {
            self.last_innovation_ns = innovation_ns;
        }
        self.last_coinbase_version = Some(coinbase_source.version);
        self.last_kraken_version = Some(kraken_source.version);
        self.last_reference_version = Some(reference_source.version);
        self.last_kalshi_version = Some(kalshi_source.version);
        Some(Features {
            coinbase,
            kraken,
            spot,
            reference,
            kalshi_mid,
            spread,
            book_pressure,
            dispersion: (coinbase / kraken.max(1e-12)).ln().abs(),
            spot_return,
            coinbase_return,
            kraken_return,
            reference_return,
            kalshi_return,
            signed_flow: coinbase_flow + kraken_flow,
            drift_per_second: self.drift.value(),
            volatility_per_sqrt_second: self
                .variance
                .max(volatility_floor(state.asset).powi(2))
                .sqrt(),
            newest_spot_age_ms: coinbase_source
                .age_ms(state.now_ns)
                .min(kraken_source.age_ms(state.now_ns)),
            oldest_spot_age_ms: coinbase_source
                .age_ms(state.now_ns)
                .max(kraken_source.age_ms(state.now_ns)),
            spot_receive_interval_ms,
            spot_source_interval_ms,
            spot_changed,
            reference_changed,
            kalshi_changed,
        })
    }

    pub fn reset_interval(&mut self) {
        // No causal derivative or receive interval may bridge two Kalshi
        // contracts. Keeping even an unchanged spot level here would make the
        // first version in the successor market look like a new return against
        // the predecessor interval.
        *self = Self::default();
    }
}

fn spot_value(value: &SourceValue) -> Option<(f64, f64)> {
    match value {
        SourceValue::Spot {
            price,
            bid,
            ask,
            signed_flow,
        } => {
            let level = match (bid, ask) {
                (Some(bid), Some(ask)) if *bid > 0.0 && *ask >= *bid => f64::midpoint(*bid, *ask),
                _ => *price,
            };
            (level.is_finite() && level > 0.0).then_some((level, *signed_flow))
        }
        _ => None,
    }
}

fn log_return(current: f64, previous: Option<f64>) -> f64 {
    previous.map_or(0.0, |previous| {
        (current.max(1e-12) / previous.max(1e-12)).ln()
    })
}

fn volatility_floor(asset: Asset) -> f64 {
    match asset {
        Asset::Btc => 0.00008,
        Asset::Doge => 0.00018,
        Asset::Sol => 0.00014,
    }
}

pub(crate) fn structural_probability(state: &CausalMarketState, features: &Features) -> f64 {
    let Some(strike) = state
        .strike
        .filter(|strike| strike.is_finite() && *strike > 0.0)
    else {
        return 0.5;
    };
    let reference = features.reference.max(1e-12);
    let volatility = features
        .volatility_per_sqrt_second
        .max(volatility_floor(state.asset));
    if let (Some(window_average), Some(window_count)) =
        (state.reference_window_average, state.reference_window_count)
    {
        let locked = window_count.min(60);
        if locked >= 60 {
            let official_rounded = round_to_decimals(window_average, state.settlement_decimals);
            return if resolves_yes(state, official_rounded, strike) {
                1.0 - 1e-6
            } else {
                1e-6
            };
        }
        if locked > 0 {
            let remaining = f64::from(60 - locked);
            let boundary = settlement_boundary(state, strike);
            let locked_sum = f64::from(locked) * window_average;
            let forecast_mean = reference
                * (features.drift_per_second.clamp(-0.002, 0.002) * (remaining / 2.0)).exp();
            let expected_excess = remaining * forecast_mean - (60.0 * boundary - locked_sum);
            let sigma_sum = reference * volatility * remaining.sqrt();
            return normal_cdf(expected_excess / sigma_sum.max(reference * 1e-9))
                .clamp(1e-6, 1.0 - 1e-6);
        }
    }
    let remaining_seconds = state
        .close_time_ms
        .map_or(60.0, |close| {
            (close.saturating_sub((state.now_ns / 1_000_000) as i64) as f64 / 1000.0).max(0.0)
        })
        .clamp(1.0, 900.0);
    let drift_horizon = remaining_seconds.min(60.0);
    let drift_limit = 2.0 * volatility * drift_horizon.sqrt();
    let drift_adjustment = (features.drift_per_second.clamp(-0.002, 0.002) * drift_horizon)
        .clamp(-drift_limit, drift_limit);
    let expected_log = reference.ln() + drift_adjustment;
    let sigma = volatility * (remaining_seconds + 10.0).sqrt();
    normal_cdf((expected_log - settlement_boundary(state, strike).ln()) / sigma.max(1e-8))
        .clamp(1e-6, 1.0 - 1e-6)
}

fn round_to_decimals(value: f64, decimals: u32) -> f64 {
    let factor = 10_f64.powi(i32::try_from(decimals.min(12)).unwrap_or(12));
    (value * factor).round() / factor
}

fn settlement_boundary(state: &CausalMarketState, strike: f64) -> f64 {
    let unit = 10_f64.powi(-(state.settlement_decimals as i32));
    if state.equality_resolves_yes {
        strike - 0.5 * unit
    } else {
        strike + 0.5 * unit
    }
}

fn resolves_yes(state: &CausalMarketState, value: f64, strike: f64) -> bool {
    if state.equality_resolves_yes {
        value >= strike
    } else {
        value > strike
    }
}

pub(crate) fn normal_cdf(value: f64) -> f64 {
    0.5 * (1.0 + erf(value / std::f64::consts::SQRT_2))
}

fn erf(value: f64) -> f64 {
    let sign = if value < 0.0 { -1.0 } else { 1.0 };
    let value = value.abs();
    let t = 1.0 / (1.0 + 0.3275911 * value);
    let polynomial = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736)
        * t
        + 0.254829592)
        * t;
    sign * (1.0 - polynomial * (-value * value).exp())
}

pub(crate) fn logit(probability: f64) -> f64 {
    let probability = probability.clamp(1e-9, 1.0 - 1e-9);
    (probability / (1.0 - probability)).ln()
}

pub(crate) fn sign(value: f64) -> i8 {
    if value > 0.0 {
        1
    } else if value < 0.0 {
        -1
    } else {
        0
    }
}

pub(crate) fn phase_from_jet(centered: f64, velocity: f64, velocity_scale: f64) -> f64 {
    (velocity_scale * velocity).atan2(centered)
}

pub(crate) fn circular_difference(left: f64, right: f64) -> f64 {
    let two_pi = 2.0 * std::f64::consts::PI;
    let mut difference = (left - right) % two_pi;
    if difference > std::f64::consts::PI {
        difference -= two_pi;
    } else if difference <= -std::f64::consts::PI {
        difference += two_pi;
    }
    difference
}

pub(crate) fn signed_area_increment(x0: f64, y0: f64, x1: f64, y1: f64) -> f64 {
    0.5 * (x0 * y1 - y0 * x1)
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct JetState {
    pub level: f64,
    pub velocity: f64,
    pub acceleration: f64,
    pub jerk: f64,
    #[allow(dead_code)]
    pub innovation_std: f64,
}

/// A causal discrete 3-jet. Every coordinate is updated from the current and
/// prior observation only; the innovation scale makes the derivative state an
/// auditable numerical object rather than decorative differential notation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CausalJet {
    state: JetState,
    last_time_ns: u64,
    innovation_variance: f64,
    ready: bool,
    alpha: f64,
}

impl CausalJet {
    pub fn new(alpha: f64) -> Self {
        Self {
            state: JetState::default(),
            last_time_ns: 0,
            innovation_variance: 1e-12,
            ready: false,
            alpha: alpha.clamp(1e-6, 1.0),
        }
    }

    pub fn update(&mut self, observation: f64, time_ns: u64) -> JetState {
        if !observation.is_finite() {
            return self.state;
        }
        if !self.ready {
            self.state.level = observation;
            self.last_time_ns = time_ns;
            self.ready = true;
            return self.state;
        }
        if time_ns <= self.last_time_ns {
            return self.state;
        }
        let dt = (time_ns - self.last_time_ns) as f64 / 1e9;
        let previous = self.state;
        let innovation = observation - previous.level;
        let level = previous.level + self.alpha * innovation;
        let raw_velocity = (level - previous.level) / dt;
        let velocity = previous.velocity + self.alpha * (raw_velocity - previous.velocity);
        let raw_acceleration = (velocity - previous.velocity) / dt;
        let acceleration =
            previous.acceleration + self.alpha * (raw_acceleration - previous.acceleration);
        let raw_jerk = (acceleration - previous.acceleration) / dt;
        let jerk = previous.jerk + self.alpha * (raw_jerk - previous.jerk);
        self.innovation_variance =
            (1.0 - self.alpha) * self.innovation_variance + self.alpha * innovation * innovation;
        self.state = JetState {
            level,
            velocity,
            acceleration,
            jerk,
            innovation_std: self.innovation_variance.max(0.0).sqrt(),
        };
        self.last_time_ns = time_ns;
        self.state
    }

    pub fn state(&self) -> JetState {
        self.state
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct RaoBlackwellEstimate {
    pub conditional_mean: f64,
    pub conditional_variance: f64,
}

/// Conditional mean of a common Gaussian move observed through two independent
/// venue-noise channels. This is the Rao–Blackwellized version of an arbitrary
/// single-venue estimator under the declared sufficient precision statistic.
pub(crate) fn rao_blackwell_common_move(
    left: f64,
    right: f64,
    left_variance: f64,
    right_variance: f64,
) -> RaoBlackwellEstimate {
    let left_variance = left_variance.max(1e-12);
    let right_variance = right_variance.max(1e-12);
    let left_precision = 1.0 / left_variance;
    let right_precision = 1.0 / right_variance;
    let precision = left_precision + right_precision;
    RaoBlackwellEstimate {
        conditional_mean: (left_precision * left + right_precision * right) / precision,
        conditional_variance: 1.0 / precision,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RecursiveLeastSquares<const N: usize> {
    weights: [f64; N],
    covariance: [[f64; N]; N],
    forgetting: f64,
    updates: u64,
}

impl<const N: usize> RecursiveLeastSquares<N> {
    pub fn new(forgetting: f64, prior_variance: f64) -> Self {
        let mut covariance = [[0.0; N]; N];
        for (index, row) in covariance.iter_mut().enumerate() {
            row[index] = prior_variance.max(1e-9);
        }
        Self {
            weights: [0.0; N],
            covariance,
            forgetting: forgetting.clamp(0.90, 1.0),
            updates: 0,
        }
    }

    pub fn predict(&self, features: &[f64; N]) -> f64 {
        self.weights
            .iter()
            .zip(features)
            .map(|(weight, feature)| weight * feature)
            .sum()
    }

    pub fn update(&mut self, features: &[f64; N], target: f64) -> f64 {
        if !target.is_finite() || features.iter().any(|feature| !feature.is_finite()) {
            return self.predict(features);
        }
        let mut p_x = [0.0; N];
        for (row_index, row) in self.covariance.iter().enumerate() {
            p_x[row_index] = row
                .iter()
                .zip(features)
                .map(|(value, feature)| value * feature)
                .sum();
        }
        let denominator = self.forgetting
            + features
                .iter()
                .zip(p_x)
                .map(|(feature, value)| feature * value)
                .sum::<f64>();
        if denominator <= 1e-12 || !denominator.is_finite() {
            return self.predict(features);
        }
        let gain = p_x.map(|value| value / denominator);
        let prediction = self.predict(features);
        let error = target - prediction;
        for (weight, gain_value) in self.weights.iter_mut().zip(gain) {
            *weight += gain_value * error;
        }
        let old = self.covariance;
        for row in 0..N {
            for column in 0..N {
                let x_p_column = features
                    .iter()
                    .zip(old.iter())
                    .map(|(feature, old_row)| feature * old_row[column])
                    .sum::<f64>();
                self.covariance[row][column] =
                    (old[row][column] - gain[row] * x_p_column) / self.forgetting;
            }
        }
        self.updates = self.updates.saturating_add(1);
        prediction
    }

    #[cfg(test)]
    pub fn weights(&self) -> &[f64; N] {
        &self.weights
    }

    pub fn updates(&self) -> u64 {
        self.updates
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Ema {
    alpha: f64,
    value: f64,
    ready: bool,
}

impl Ema {
    pub fn new(alpha: f64) -> Self {
        Self {
            alpha: alpha.clamp(1e-9, 1.0),
            value: 0.0,
            ready: false,
        }
    }

    pub fn update(&mut self, value: f64) -> f64 {
        if self.ready {
            self.value += self.alpha * (value - self.value);
        } else {
            self.value = value;
            self.ready = true;
        }
        self.value
    }

    pub fn value(&self) -> f64 {
        self.value
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Derivative {
    last_value: f64,
    last_time_ns: u64,
    value: f64,
    ready: bool,
}

impl Derivative {
    pub fn update(&mut self, value: f64, time_ns: u64) -> f64 {
        if self.ready && time_ns > self.last_time_ns {
            let delta_seconds = (time_ns - self.last_time_ns) as f64 / 1e9;
            if delta_seconds > 0.0 {
                self.value = (value - self.last_value) / delta_seconds;
            }
        }
        self.last_value = value;
        self.last_time_ns = time_ns;
        self.ready = true;
        self.value
    }

    pub fn value(&self) -> f64 {
        self.value
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CausalJet, FeatureTracker, RecursiveLeastSquares, rao_blackwell_common_move,
        structural_probability,
    };
    use bot_domain::{
        Asset, CausalMarketState, ExecutableBook, Outcome, PriceMicros, QuantityCenticontracts,
        SourceFamily, SourceSnapshot, SourceStatus, SourceValue,
    };

    fn dummy_features() -> super::Features {
        super::Features {
            coinbase: 100.0,
            kraken: 100.0,
            spot: 100.0,
            reference: 100.0,
            kalshi_mid: 0.5,
            spread: 0.02,
            book_pressure: 0.0,
            dispersion: 0.0,
            spot_return: 0.0,
            coinbase_return: 0.0,
            kraken_return: 0.0,
            reference_return: 0.0,
            kalshi_return: 0.0,
            signed_flow: 0.0,
            drift_per_second: 0.0,
            volatility_per_sqrt_second: 0.0001,
            newest_spot_age_ms: 0,
            oldest_spot_age_ms: 0,
            spot_receive_interval_ms: None,
            spot_source_interval_ms: None,
            spot_changed: false,
            reference_changed: false,
            kalshi_changed: false,
        }
    }

    fn snapshot(
        id: &str,
        family: SourceFamily,
        value: SourceValue,
        version: u64,
        received_at_ns: u64,
    ) -> SourceSnapshot {
        SourceSnapshot {
            source_id: id.to_owned(),
            asset: Asset::Btc,
            family,
            source_time_ms: None,
            received_at_ns,
            version,
            status: SourceStatus::Ready,
            value,
        }
    }

    fn tracker_fixture() -> CausalMarketState {
        let mut state = CausalMarketState::empty(Asset::Btc, 1_000_000_000);
        state.publish(snapshot(
            "coinbase-spot",
            SourceFamily::Spot,
            SourceValue::Spot {
                price: 100.0,
                bid: Some(99.99),
                ask: Some(100.01),
                signed_flow: 0.2,
            },
            1,
            state.now_ns,
        ));
        state.publish(snapshot(
            "kraken-spot",
            SourceFamily::Spot,
            SourceValue::Spot {
                price: 100.0,
                bid: Some(99.99),
                ask: Some(100.01),
                signed_flow: -0.1,
            },
            1,
            state.now_ns,
        ));
        state.publish(snapshot(
            "settlement-reference-state",
            SourceFamily::OfficialReference,
            SourceValue::Reference {
                value: 100.0,
                official: false,
                window_average: None,
                window_count: None,
            },
            1,
            state.now_ns,
        ));
        let mut book = ExecutableBook::default();
        book.set_bid(
            Outcome::Yes,
            PriceMicros::from_decimal("0.40").unwrap(),
            QuantityCenticontracts::from_decimal("10").unwrap(),
        )
        .unwrap();
        book.set_bid(
            Outcome::No,
            PriceMicros::from_decimal("0.40").unwrap(),
            QuantityCenticontracts::from_decimal("10").unwrap(),
        )
        .unwrap();
        state.publish(snapshot(
            "kalshi-active-market",
            SourceFamily::Kalshi,
            SourceValue::KalshiBook { book },
            1,
            state.now_ns,
        ));
        state
    }

    #[test]
    fn causal_three_jet_uses_no_future_sample_and_populates_every_coordinate() {
        let mut jet = CausalJet::new(0.5);
        let first = jet.update(0.0, 1_000_000_000);
        assert_eq!(first.velocity, 0.0);
        let second = jet.update(1.0, 2_000_000_000);
        assert!(second.level > first.level);
        assert!(second.velocity > 0.0);
        assert!(second.acceleration > 0.0);
        assert!(second.jerk > 0.0);
        let duplicate_time = jet.update(-1_000.0, 2_000_000_000);
        assert_eq!(duplicate_time.level, second.level);
        assert!(second.innovation_std > 0.0);
    }

    #[test]
    fn rao_blackwell_common_move_is_symmetric_and_reduces_channel_variance() {
        let estimate = rao_blackwell_common_move(0.02, 0.00, 4.0, 1.0);
        let swapped = rao_blackwell_common_move(0.00, 0.02, 1.0, 4.0);
        assert_eq!(estimate, swapped);
        assert!((estimate.conditional_mean - 0.004).abs() < 1e-12);
        assert!(estimate.conditional_variance < 1.0);

        let equal = rao_blackwell_common_move(0.02, 0.00, 1.0, 1.0);
        assert!((equal.conditional_mean - 0.01).abs() < 1e-12);
        assert!((equal.conditional_variance - 0.5).abs() < 1e-12);
    }

    #[test]
    fn recursive_least_squares_updates_only_from_past_feature_target_pairs() {
        let mut rls = RecursiveLeastSquares::<2>::new(1.0, 10.0);
        assert_eq!(rls.predict(&[1.0, 0.0]), 0.0);
        rls.update(&[1.0, 0.0], 0.5);
        let first = rls.predict(&[1.0, 0.0]);
        assert!(first > 0.0 && first < 0.5);
        assert_eq!(rls.predict(&[0.0, 1.0]), 0.0);
        assert_eq!(rls.updates(), 1);
        assert!(rls.weights()[0] > 0.0);
    }

    #[test]
    fn completed_official_window_obeys_equality_rule() {
        let state = CausalMarketState::empty(Asset::Btc, 1_000_000_000);
        let mut false_on_equal = state.clone();
        false_on_equal.strike = Some(100.0);
        false_on_equal.reference_window_average = Some(100.0);
        false_on_equal.reference_window_count = Some(60);
        false_on_equal.equality_resolves_yes = false;
        let mut true_on_equal = false_on_equal.clone();
        true_on_equal.equality_resolves_yes = true;

        // Feature extraction is deliberately bypassed for a locked window: at
        // 60 observations no future market input can alter settlement.
        let dummy = dummy_features();
        assert!(structural_probability(&false_on_equal, &dummy) < 0.001);
        assert!(structural_probability(&true_on_equal, &dummy) > 0.999);
    }

    #[test]
    fn completed_window_is_rounded_before_the_contract_comparison() {
        let mut state = CausalMarketState::empty(Asset::Btc, 1_000_000_000);
        state.strike = Some(100.0);
        state.settlement_decimals = 2;
        state.reference_window_average = Some(99.996);
        state.reference_window_count = Some(60);
        state.equality_resolves_yes = true;
        let dummy = dummy_features();
        assert!(structural_probability(&state, &dummy) > 0.999);

        state.equality_resolves_yes = false;
        assert!(structural_probability(&state, &dummy) < 0.001);
        state.reference_window_average = Some(100.006);
        assert!(structural_probability(&state, &dummy) > 0.999);
    }

    #[test]
    fn partial_official_average_changes_required_remaining_path() {
        let mut low = CausalMarketState::empty(Asset::Btc, 1_000_000_000);
        low.strike = Some(100.0);
        low.settlement_decimals = 2;
        low.equality_resolves_yes = false;
        low.reference_window_count = Some(30);
        low.reference_window_average = Some(99.90);
        let mut high = low.clone();
        high.reference_window_average = Some(100.10);
        let dummy = dummy_features();
        assert!(structural_probability(&high, &dummy) > structural_probability(&low, &dummy));
    }

    #[test]
    fn signed_flow_is_consumed_once_per_source_version() {
        let mut tracker = FeatureTracker::default();
        let mut state = tracker_fixture();
        let config = crate::base_config("btc-latency-rescue", Asset::Btc);
        let first = tracker.update(&state, &config).unwrap();
        assert!((first.signed_flow - 0.1).abs() < 1e-12);

        state.now_ns += 100_000_000;
        let repeated = tracker.update(&state, &config).unwrap();
        assert_eq!(repeated.signed_flow, 0.0);

        let mut coinbase = state.sources["coinbase-spot"].clone();
        coinbase.version += 1;
        coinbase.received_at_ns = state.now_ns;
        state.publish(coinbase);
        let advanced = tracker.update(&state, &config).unwrap();
        assert!((advanced.signed_flow - 0.2).abs() < 1e-12);
    }

    #[test]
    fn unrelated_callbacks_cannot_change_return_rate_or_drift() {
        let config = crate::base_config("btc-dual-clock", Asset::Btc);
        let mut direct_tracker = FeatureTracker::default();
        let mut noisy_tracker = FeatureTracker::default();
        let mut direct = tracker_fixture();
        direct
            .sources
            .get_mut("coinbase-spot")
            .unwrap()
            .source_time_ms = Some(1_000);
        direct
            .sources
            .get_mut("kraken-spot")
            .unwrap()
            .source_time_ms = Some(1_000);
        let mut noisy = direct.clone();
        direct_tracker.update(&direct, &config).unwrap();
        noisy_tracker.update(&noisy, &config).unwrap();

        for step in 1..10 {
            noisy.now_ns = 1_000_000_000 + step * 100_000_000;
            let repeated = noisy_tracker.update(&noisy, &config).unwrap();
            assert_eq!(repeated.spot_return, 0.0);
            assert_eq!(repeated.reference_return, 0.0);
            assert_eq!(repeated.kalshi_return, 0.0);
        }

        for state in [&mut direct, &mut noisy] {
            state.now_ns = 2_000_000_000;
            for source_id in ["coinbase-spot", "kraken-spot"] {
                let mut source = state.sources[source_id].clone();
                source.version = 2;
                source.received_at_ns = state.now_ns;
                source.source_time_ms = Some(2_000);
                if let SourceValue::Spot {
                    price, bid, ask, ..
                } = &mut source.value
                {
                    *price = 101.0;
                    *bid = Some(100.99);
                    *ask = Some(101.01);
                }
                state.publish(source);
            }
        }
        let direct_features = direct_tracker.update(&direct, &config).unwrap();
        let noisy_features = noisy_tracker.update(&noisy, &config).unwrap();
        assert!((direct_features.spot_return - noisy_features.spot_return).abs() < 1e-12);
        assert!((direct_features.drift_per_second - noisy_features.drift_per_second).abs() < 1e-12);
        assert_eq!(direct_features.spot_receive_interval_ms, Some(1_000));
        assert_eq!(direct_features.spot_source_interval_ms, Some(1_000));
    }

    #[test]
    fn interval_reset_clears_every_spot_reference_and_clock_baseline() {
        let config = crate::base_config("btc-latency-rescue", Asset::Btc);
        let mut tracker = FeatureTracker::default();
        let mut state = tracker_fixture();
        tracker.update(&state, &config).unwrap();

        tracker.reset_interval();
        state.now_ns = 2_000_000_000;
        for source_id in [
            "coinbase-spot",
            "kraken-spot",
            "settlement-reference-state",
            "kalshi-active-market",
        ] {
            let mut source = state.sources[source_id].clone();
            source.version = source.version.saturating_add(1);
            source.received_at_ns = state.now_ns;
            source.source_time_ms = Some(2_000);
            state.publish(source);
        }

        let successor = tracker.update(&state, &config).unwrap();
        assert_eq!(successor.coinbase_return, 0.0);
        assert_eq!(successor.kraken_return, 0.0);
        assert_eq!(successor.spot_return, 0.0);
        assert_eq!(successor.reference_return, 0.0);
        assert_eq!(successor.kalshi_return, 0.0);
        assert_eq!(successor.spot_receive_interval_ms, None);
        assert_eq!(successor.spot_source_interval_ms, None);
        assert_eq!(successor.drift_per_second, 0.0);
    }
}
