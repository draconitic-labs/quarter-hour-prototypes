#![forbid(unsafe_code)]

// Authority markers: one inventory authority; paired_flip; thesis; order_intent; perfect-extrema.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as FmtWrite;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write as IoWrite};
use std::path::Path;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Event {
    pub fields: BTreeMap<String, String>,
}

fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
}

pub fn percent_encode(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut output = String::with_capacity(value.len());
    for &byte in value {
        if is_unreserved(byte) {
            output.push(byte as char);
        } else {
            output.push('%');
            output.push(HEX[(byte >> 4) as usize] as char);
            output.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    output
}

fn hex_value(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(10 + byte - b'a'),
        b'A'..=b'F' => Ok(10 + byte - b'A'),
        _ => Err("invalid percent escape".to_owned()),
    }
}

pub fn percent_decode(value: &str) -> Result<Vec<u8>, String> {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'%' {
            output.push(bytes[index]);
            index += 1;
            continue;
        }
        if index + 2 >= bytes.len() {
            return Err("truncated percent escape".to_owned());
        }
        output.push((hex_value(bytes[index + 1])? << 4) | hex_value(bytes[index + 2])?);
        index += 3;
    }
    Ok(output)
}

impl Event {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.fields.get(key).map(String::as_str)
    }

    pub fn has(&self, key: &str) -> bool {
        self.fields.contains_key(key)
    }

    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.fields.insert(key.into(), value.into());
    }

    pub fn string(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_owned()
    }

    pub fn number(&self, key: &str, default: f64) -> f64 {
        self.get(key)
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap_or(default)
    }

    pub fn integer(&self, key: &str, default: u64) -> u64 {
        self.get(key)
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(default)
    }

    pub fn serialize(&self) -> String {
        let mut output = String::from("OFLOW1");
        for (key, value) in &self.fields {
            output.push('\t');
            output.push_str(&percent_encode(key.as_bytes()));
            output.push('=');
            output.push_str(&percent_encode(value.as_bytes()));
        }
        output
    }

    pub fn parse(line: &str) -> Result<Self, String> {
        let line = line.trim_end_matches('\r');
        let mut parts = line.split('\t');
        if parts.next() != Some("OFLOW1") {
            return Err("not an OFLOW1 record".to_owned());
        }
        let mut fields = BTreeMap::new();
        for part in parts {
            let (encoded_key, encoded_value) = part
                .split_once('=')
                .ok_or_else(|| "malformed OFLOW1 field".to_owned())?;
            let key = String::from_utf8(percent_decode(encoded_key)?)
                .map_err(|_| "OFLOW1 key is not UTF-8".to_owned())?;
            let value = String::from_utf8(percent_decode(encoded_value)?)
                .map_err(|_| "OFLOW1 value is not UTF-8".to_owned())?;
            if key.is_empty() {
                return Err("empty OFLOW1 key".to_owned());
            }
            fields.insert(key, value);
        }
        Ok(Self { fields })
    }
}

pub fn clamp(value: f64, low: f64, high: f64) -> f64 {
    value.max(low).min(high)
}

pub fn sign(value: f64) -> i8 {
    if value > 0.0 {
        1
    } else if value < 0.0 {
        -1
    } else {
        0
    }
}

pub fn logit(probability: f64) -> f64 {
    let probability = clamp(probability, 1e-9, 1.0 - 1e-9);
    (probability / (1.0 - probability)).ln()
}

pub fn phase_from_jet(centered: f64, velocity: f64, velocity_scale: f64) -> f64 {
    (velocity_scale * velocity).atan2(centered)
}

pub fn circular_difference(left: f64, right: f64) -> f64 {
    let two_pi = 2.0 * std::f64::consts::PI;
    let mut difference = (left - right) % two_pi;
    if difference > std::f64::consts::PI {
        difference -= two_pi;
    } else if difference <= -std::f64::consts::PI {
        difference += two_pi;
    }
    difference
}

pub fn signed_area_increment(x0: f64, y0: f64, x1: f64, y1: f64) -> f64 {
    0.5 * (x0 * y1 - y0 * x1)
}

pub fn entropy3(probabilities: [f64; 3]) -> f64 {
    probabilities
        .into_iter()
        .filter(|probability| *probability > 1e-15)
        .map(|probability| -probability * probability.ln())
        .sum()
}

#[derive(Debug, Clone, Copy)]
pub struct Ema {
    alpha: f64,
    value: f64,
    ready: bool,
}

impl Ema {
    pub fn new(alpha: f64) -> Self {
        Self {
            alpha: clamp(alpha, 1e-9, 1.0),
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
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Derivative {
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
}

#[derive(Debug, Clone, Copy)]
pub struct Intensity {
    beta: f64,
    value: f64,
    last_time_ns: u64,
    ready: bool,
}

impl Intensity {
    pub fn new(beta: f64) -> Self {
        Self {
            beta,
            value: 0.0,
            last_time_ns: 0,
            ready: false,
        }
    }

    pub fn update(&mut self, time_ns: u64, mark: f64) -> f64 {
        self.decay_to(time_ns);
        self.value += mark;
        self.value
    }

    pub fn decay_to(&mut self, time_ns: u64) -> f64 {
        if self.ready && time_ns > self.last_time_ns {
            let delta_seconds = (time_ns - self.last_time_ns) as f64 / 1e9;
            self.value *= (-self.beta * delta_seconds).exp();
        }
        self.last_time_ns = time_ns;
        self.ready = true;
        self.value
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Book {
    pub yes_bid: f64,
    pub yes_ask: f64,
    pub no_bid: f64,
    pub no_ask: f64,
}

impl Default for Book {
    fn default() -> Self {
        Self {
            yes_bid: 0.49,
            yes_ask: 0.51,
            no_bid: 0.49,
            no_ask: 0.51,
        }
    }
}

impl Book {
    pub fn yes_mid(&self) -> f64 {
        0.5 * (self.yes_bid + self.yes_ask)
    }

    pub fn no_mid(&self) -> f64 {
        0.5 * (self.no_bid + self.no_ask)
    }
}

#[derive(Debug, Clone)]
pub struct SharedState {
    pub event_count: u64,
    pub recv_ns: u64,
    pub slot: u64,
    pub root: u64,
    pub native: f64,
    pub cex: f64,
    pub benchmark: f64,
    pub oracle: f64,
    pub book: Book,
    pub native_return: f64,
    pub cex_return: f64,
    pub benchmark_return: f64,
    pub kalshi_return: f64,
    pub buy_flow: f64,
    pub sell_flow: f64,
    pub account_conflict: f64,
    pub priority_fee: f64,
    pub inclusion_probability: f64,
    pub leader_quality: f64,
    pub slot_phase: f64,
    pub commitment: [f64; 3],
    pub route: [f64; 4],
    pub cycle_tension: f64,
    pub transport_pressure: f64,
    pub sheaf_defect: f64,
    pub tick_cross: f64,
    pub bin_cross: f64,
    pub fork_transition: f64,
    pub oracle_confidence: f64,
    pub stablecoin_basis: f64,

    pub trade_quantity: f64,
    pub fee_cost: f64,
    pub slippage_cost: f64,
    pub queue_cost: f64,
    pub round_trip_cost: f64,
    pub future_yes_bid: Option<f64>,
    pub future_no_bid: Option<f64>,

    pub seconds_remaining: f64,
    pub market_duration_seconds: f64,
    pub settlement_mode: String,
    pub settlement_threshold: f64,
    pub settlement_value: f64,
    pub observations_total: f64,
    pub observations_remaining: f64,
    pub running_sum: f64,
    pub running_mean: f64,
    pub required_remaining_mean: f64,
}

impl Default for SharedState {
    fn default() -> Self {
        Self {
            event_count: 0,
            recv_ns: 0,
            slot: 0,
            root: 0,
            native: 150.0,
            cex: 150.0,
            benchmark: 150.0,
            oracle: 150.0,
            book: Book::default(),
            native_return: 0.0,
            cex_return: 0.0,
            benchmark_return: 0.0,
            kalshi_return: 0.0,
            buy_flow: 0.0,
            sell_flow: 0.0,
            account_conflict: 0.0,
            priority_fee: 0.0,
            inclusion_probability: 0.5,
            leader_quality: 0.5,
            slot_phase: 0.0,
            commitment: [0.75, 0.20, 0.05],
            route: [0.0; 4],
            cycle_tension: 0.0,
            transport_pressure: 0.0,
            sheaf_defect: 0.0,
            tick_cross: 0.0,
            bin_cross: 0.0,
            fork_transition: 0.0,
            oracle_confidence: 0.0,
            stablecoin_basis: 0.0,
            trade_quantity: 1.0,
            fee_cost: 0.0,
            slippage_cost: 0.0,
            queue_cost: 0.0,
            round_trip_cost: 0.0,
            future_yes_bid: None,
            future_no_bid: None,
            seconds_remaining: 900.0,
            market_duration_seconds: 900.0,
            settlement_mode: "point".to_owned(),
            settlement_threshold: 0.0,
            settlement_value: 150.0,
            observations_total: 0.0,
            observations_remaining: 0.0,
            running_sum: 0.0,
            running_mean: 0.0,
            required_remaining_mean: 0.0,
        }
    }
}

impl SharedState {
    fn set_if_present(event: &Event, key: &str, destination: &mut f64) {
        if event.get(key).is_some() {
            *destination = event.number(key, *destination);
        }
    }

    pub fn reference_price(&self) -> f64 {
        if self.benchmark > 0.0 {
            self.benchmark
        } else if self.oracle > 0.0 {
            self.oracle
        } else if self.cex > 0.0 {
            self.cex
        } else {
            self.native
        }
    }

    pub fn explicit_execution_cost(&self) -> f64 {
        if self.round_trip_cost > 0.0 {
            self.round_trip_cost
        } else {
            self.fee_cost.max(0.0) + self.slippage_cost.max(0.0) + self.queue_cost.max(0.0)
        }
    }

    pub fn update(&mut self, event: &Event) {
        self.event_count += 1;
        self.recv_ns = event.integer("recv_ns", self.recv_ns);
        self.slot = event.integer("slot", self.slot);
        self.root = event.integer("root", self.root);

        let previous_native = self.native;
        let previous_cex = self.cex;
        let previous_benchmark = self.benchmark;
        let previous_yes_mid = self.book.yes_mid();
        let kind = event.get("kind").unwrap_or("");
        let lane = event.get("lane").unwrap_or("");
        let price = event.number("price", 0.0);

        if price > 0.0 {
            if lane == "native" || matches!(kind, "native_price" | "swap") {
                self.native = price;
            } else if lane == "cex" || matches!(kind, "cex_price" | "trade") {
                self.cex = price;
            } else if lane == "benchmark" || kind == "benchmark" {
                self.benchmark = price;
            } else if lane == "oracle" || kind == "oracle" {
                self.oracle = price;
            }
        }

        let yes_updated = event.has("yes_bid") || event.has("yes_ask");
        let no_updated = event.has("no_bid") || event.has("no_ask");
        Self::set_if_present(event, "yes_bid", &mut self.book.yes_bid);
        Self::set_if_present(event, "yes_ask", &mut self.book.yes_ask);
        Self::set_if_present(event, "no_bid", &mut self.book.no_bid);
        Self::set_if_present(event, "no_ask", &mut self.book.no_ask);
        self.book.yes_bid = clamp(self.book.yes_bid, 0.0, 1.0);
        self.book.yes_ask = clamp(self.book.yes_ask, 0.0, 1.0);
        self.book.no_bid = clamp(self.book.no_bid, 0.0, 1.0);
        self.book.no_ask = clamp(self.book.no_ask, 0.0, 1.0);
        if yes_updated && !no_updated {
            self.book.no_bid = clamp(1.0 - self.book.yes_ask, 0.0, 1.0);
            self.book.no_ask = clamp(1.0 - self.book.yes_bid, 0.0, 1.0);
        }

        let mark = event.number("mark", event.number("qty", 0.0)).max(0.0);
        if matches!(kind, "trade" | "swap" | "flow" | "liquidation") {
            match event.get("side") {
                Some("buy") => self.buy_flow += mark,
                Some("sell") => self.sell_flow += mark,
                _ => {}
            }
        }

        Self::set_if_present(event, "account_conflict", &mut self.account_conflict);
        Self::set_if_present(event, "priority_fee", &mut self.priority_fee);
        Self::set_if_present(event, "inclusion_probability", &mut self.inclusion_probability);
        Self::set_if_present(event, "leader_quality", &mut self.leader_quality);
        Self::set_if_present(event, "cycle_tension", &mut self.cycle_tension);
        Self::set_if_present(event, "transport_pressure", &mut self.transport_pressure);
        Self::set_if_present(event, "sheaf_defect", &mut self.sheaf_defect);
        Self::set_if_present(event, "tick_cross", &mut self.tick_cross);
        Self::set_if_present(event, "bin_cross", &mut self.bin_cross);
        Self::set_if_present(event, "fork_transition", &mut self.fork_transition);
        Self::set_if_present(event, "oracle_confidence", &mut self.oracle_confidence);
        Self::set_if_present(event, "stablecoin_basis", &mut self.stablecoin_basis);

        if event.get("slot_phase").is_some() {
            self.slot_phase = clamp(event.number("slot_phase", self.slot_phase), 0.0, 1.0);
        } else if self.recv_ns > 0 {
            self.slot_phase = (self.recv_ns % 400_000_000) as f64 / 400_000_000.0;
        }

        for (index, key) in ["route_a", "route_b", "route_c", "route_d"].iter().enumerate() {
            if event.get(key).is_some() {
                self.route[index] = event.number(key, self.route[index]);
            }
        }
        for (index, key) in ["p_processed", "p_confirmed", "p_rooted"].iter().enumerate() {
            if event.get(key).is_some() {
                self.commitment[index] = event.number(key, self.commitment[index]);
            }
        }
        let sum = self.commitment.iter().sum::<f64>().max(1e-12);
        for probability in &mut self.commitment {
            *probability = clamp(*probability / sum, 0.0, 1.0);
        }

        Self::set_if_present(event, "trade_quantity", &mut self.trade_quantity);
        Self::set_if_present(event, "fee_cost", &mut self.fee_cost);
        Self::set_if_present(event, "slippage_cost", &mut self.slippage_cost);
        Self::set_if_present(event, "queue_cost", &mut self.queue_cost);
        Self::set_if_present(event, "round_trip_cost", &mut self.round_trip_cost);
        if event.has("future_yes_bid") {
            self.future_yes_bid = Some(clamp(event.number("future_yes_bid", 0.0), 0.0, 1.0));
        }
        if event.has("future_no_bid") {
            self.future_no_bid = Some(clamp(event.number("future_no_bid", 0.0), 0.0, 1.0));
        }
        if event.get("clear_future_bids") == Some("true") {
            self.future_yes_bid = None;
            self.future_no_bid = None;
        }

        Self::set_if_present(event, "seconds_remaining", &mut self.seconds_remaining);
        Self::set_if_present(event, "market_duration_seconds", &mut self.market_duration_seconds);
        if let Some(mode) = event.get("settlement_mode") {
            self.settlement_mode = mode.to_owned();
        }
        Self::set_if_present(event, "settlement_threshold", &mut self.settlement_threshold);
        if event.has("settlement_value") {
            self.settlement_value = event.number("settlement_value", self.settlement_value);
        } else if self.benchmark > 0.0 {
            self.settlement_value = self.benchmark;
        }
        Self::set_if_present(event, "observations_total", &mut self.observations_total);
        Self::set_if_present(event, "observations_remaining", &mut self.observations_remaining);
        Self::set_if_present(event, "running_sum", &mut self.running_sum);
        Self::set_if_present(event, "running_mean", &mut self.running_mean);
        Self::set_if_present(event, "required_remaining_mean", &mut self.required_remaining_mean);

        self.trade_quantity = self.trade_quantity.max(0.0);
        self.fee_cost = self.fee_cost.max(0.0);
        self.slippage_cost = self.slippage_cost.max(0.0);
        self.queue_cost = self.queue_cost.max(0.0);
        self.round_trip_cost = self.round_trip_cost.max(0.0);
        self.seconds_remaining = self.seconds_remaining.max(0.0);
        self.market_duration_seconds = self.market_duration_seconds.max(1e-6);

        self.native_return = if previous_native > 0.0 {
            (self.native / previous_native).ln()
        } else {
            0.0
        };
        self.cex_return = if previous_cex > 0.0 {
            (self.cex / previous_cex).ln()
        } else {
            0.0
        };
        self.benchmark_return = if previous_benchmark > 0.0 {
            (self.benchmark / previous_benchmark).ln()
        } else {
            0.0
        };
        let yes_mid = self.book.yes_mid();
        self.kalshi_return = if previous_yes_mid > 0.0 && yes_mid > 0.0 {
            logit(yes_mid) - logit(previous_yes_mid)
        } else {
            0.0
        };
    }
}

#[derive(Debug, Clone, Default)]
pub struct Signal {
    pub target: f64,
    pub confidence: f64,
    pub score: f64,
    pub exhaustion: f64,
    pub reversal: f64,
    pub resumed: f64,
    pub horizon: f64,
    pub predicted_yes_bid: f64,
    pub predicted_no_bid: f64,
    pub yes_edge: f64,
    pub no_edge: f64,
    pub leader_residual: f64,
    pub boundary_sensitivity: f64,
    pub diagnostics: BTreeMap<String, f64>,
}

pub trait Strategy {
    fn name(&self) -> &'static str;
    fn update(&mut self, event: &Event, state: &SharedState) -> Signal;
}

#[derive(Debug, Clone)]
pub struct OddsConfig {
    pub enabled: bool,
    pub max_predicted_odds_move: f64,
    pub edge_scale: f64,
    pub strategy_weight: f64,
    pub leader_weight: f64,
    pub reversal_weight: f64,
    pub residual_decay: f64,
    pub kalshi_catchup_gain: f64,
    pub extra_cost: f64,
}

impl Default for OddsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_predicted_odds_move: 0.28,
            edge_scale: 0.025,
            strategy_weight: 0.78,
            leader_weight: 0.92,
            reversal_weight: 0.32,
            residual_decay: 0.90,
            kalshi_catchup_gain: 0.82,
            extra_cost: 0.0,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OddsController {
    pub config: OddsConfig,
    leader_residual: f64,
}

impl OddsController {
    fn boundary_sensitivity(state: &SharedState) -> f64 {
        if state.settlement_threshold <= 0.0 || state.market_duration_seconds <= 0.0 {
            return 1.0;
        }
        let tau = clamp(
            state.seconds_remaining / state.market_duration_seconds,
            1e-4,
            1.0,
        );
        let reference = state.reference_price();
        let mut pivot = state.settlement_threshold;
        let mut effective_tau = tau;
        if state.settlement_mode == "average" && state.required_remaining_mean > 0.0 {
            pivot = state.required_remaining_mean;
            if state.observations_total > 0.0 && state.observations_remaining > 0.0 {
                effective_tau = clamp(
                    state.observations_remaining / state.observations_total,
                    1e-4,
                    1.0,
                );
            }
        }
        let base_scale = (0.003 * reference.abs()).max(0.10);
        let uncertainty_scale = base_scale * (effective_tau + 0.02).sqrt();
        let normalized_distance = (reference - pivot).abs() / uncertainty_scale.max(1e-9);
        let near_boundary = (-0.5 * normalized_distance * normalized_distance).exp();
        let late_near_gain = 1.0 / (effective_tau + 0.03).sqrt();
        let far_saturation = 0.35 + 0.65 * effective_tau;
        clamp(
            far_saturation * (1.0 - near_boundary) + late_near_gain * near_boundary,
            0.20,
            4.0,
        )
    }

    pub fn update(&mut self, evidence: &Signal, state: &SharedState) -> Signal {
        if !self.config.enabled {
            return evidence.clone();
        }
        let upstream_return = 0.44 * state.cex_return
            + 0.34 * state.native_return
            + 0.16 * state.benchmark_return
            + 0.06 * state.stablecoin_basis;
        let source_impulse = (95.0 * upstream_return).tanh();
        let strategy_impulse = evidence.score.tanh();
        let upstream_impulse = 0.58 * strategy_impulse + 0.42 * source_impulse;
        let kalshi_catchup = (2.2 * state.kalshi_return).tanh();
        self.leader_residual = clamp(
            self.config.residual_decay * self.leader_residual
                + upstream_impulse
                - self.config.kalshi_catchup_gain * kalshi_catchup,
            -3.0,
            3.0,
        );

        let boundary = Self::boundary_sensitivity(state);
        let turn_impulse = (evidence.reversal + 0.45 * evidence.resumed
            - 0.20 * evidence.exhaustion)
            .tanh();
        let latent_move = self.config.strategy_weight * strategy_impulse
            + self.config.leader_weight * self.leader_residual.tanh()
            + self.config.reversal_weight * turn_impulse;
        let modeled_delta = clamp(
            self.config.max_predicted_odds_move * boundary * latent_move.tanh(),
            -0.45,
            0.45,
        );
        let predicted_yes_bid = state
            .future_yes_bid
            .unwrap_or_else(|| clamp(state.book.yes_bid + modeled_delta, 0.0, 1.0));
        let predicted_no_bid = state
            .future_no_bid
            .unwrap_or_else(|| clamp(state.book.no_bid - modeled_delta, 0.0, 1.0));
        let execution_cost = state.explicit_execution_cost().max(0.0)
            + self.config.extra_cost.max(0.0);
        let yes_edge = predicted_yes_bid - state.book.yes_ask - execution_cost;
        let no_edge = predicted_no_bid - state.book.no_ask - execution_cost;
        let best_edge = yes_edge.max(no_edge);
        let target = if best_edge <= 0.0 {
            0.0
        } else {
            let magnitude = (best_edge / self.config.edge_scale.max(1e-6))
                .tanh()
                .clamp(0.0, 1.0);
            if yes_edge > no_edge {
                magnitude
            } else if no_edge > yes_edge {
                -magnitude
            } else {
                f64::from(sign(latent_move)) * magnitude
            }
        };

        let mut output = evidence.clone();
        output.target = target;
        output.predicted_yes_bid = predicted_yes_bid;
        output.predicted_no_bid = predicted_no_bid;
        output.yes_edge = yes_edge;
        output.no_edge = no_edge;
        output.leader_residual = self.leader_residual;
        output.boundary_sensitivity = boundary;
        output
            .diagnostics
            .insert("raw_strategy_target".to_owned(), evidence.target);
        output
            .diagnostics
            .insert("upstream_impulse".to_owned(), upstream_impulse);
        output
            .diagnostics
            .insert("kalshi_catchup".to_owned(), kalshi_catchup);
        output
            .diagnostics
            .insert("leader_residual".to_owned(), self.leader_residual);
        output
            .diagnostics
            .insert("boundary_sensitivity".to_owned(), boundary);
        output
            .diagnostics
            .insert("predicted_yes_bid".to_owned(), predicted_yes_bid);
        output
            .diagnostics
            .insert("predicted_no_bid".to_owned(), predicted_no_bid);
        output.diagnostics.insert("yes_edge".to_owned(), yes_edge);
        output.diagnostics.insert("no_edge".to_owned(), no_edge);
        output
            .diagnostics
            .insert("execution_cost".to_owned(), execution_cost);
        output
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Yes,
    No,
}

impl Side {
    pub fn parse(value: &str) -> Option<Self> {
        if value.eq_ignore_ascii_case("yes") {
            Some(Self::Yes)
        } else if value.eq_ignore_ascii_case("no") {
            Some(Self::No)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Yes => "YES",
            Self::No => "NO",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Buy,
    Sell,
}

impl Action {
    pub fn parse(value: &str) -> Option<Self> {
        if value.eq_ignore_ascii_case("buy") {
            Some(Self::Buy)
        } else if value.eq_ignore_ascii_case("sell") {
            Some(Self::Sell)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExecutionMode {
    #[default]
    Paper,
    Reconciled,
}

impl ExecutionMode {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "paper" => Ok(Self::Paper),
            "reconciled" => Ok(Self::Reconciled),
            _ => Err("execution mode must be paper or reconciled".to_owned()),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Reconciled => "reconciled",
        }
    }
}

pub fn is_execution_control_event(event: &Event) -> bool {
    let kind = event.get("kind").unwrap_or("");
    matches!(
        kind,
        "order_intent"
            | "order_rendered"
            | "order_submitted"
            | "order_ack"
            | "order_update"
            | "order_rejected"
            | "order_canceled"
            | "order_cancelled"
            | "order_expired"
            | "order_terminal"
            | "fill"
            | "position_snapshot"
            | "portfolio_position"
            | "bridge_retry"
            | "bridge_error"
            | "lifecycle_audit"
    ) || kind.starts_with("execution_")
}

fn resets_projection(event: &Event) -> bool {
    let kind = event.get("kind").unwrap_or("");
    let status = event.get("status").unwrap_or("");
    matches!(
        kind,
        "order_rejected"
            | "order_canceled"
            | "order_cancelled"
            | "order_expired"
            | "order_terminal"
            | "bridge_error"
    ) || matches!(status, "rejected" | "canceled" | "cancelled" | "expired" | "failed")
}

#[derive(Debug, Clone)]
pub struct Intent {
    pub intent_seq: u64,
    pub recv_ns: u64,
    pub origin_seq: u64,
    pub strategy: String,
    pub ticker: String,
    pub group: String,
    pub thesis: String,
    pub side: Side,
    pub action: Action,
    pub qty: f64,
    pub reference: f64,
    pub reason: String,
}

impl Intent {
    pub fn event(&self) -> Event {
        let mut fields = BTreeMap::new();
        fields.insert("kind".to_owned(), "order_intent".to_owned());
        fields.insert("seq".to_owned(), self.intent_seq.to_string());
        fields.insert("intent_seq".to_owned(), self.intent_seq.to_string());
        fields.insert("recv_ns".to_owned(), self.recv_ns.to_string());
        fields.insert("origin_seq".to_owned(), self.origin_seq.to_string());
        fields.insert("strategy".to_owned(), self.strategy.clone());
        fields.insert("ticker".to_owned(), self.ticker.clone());
        fields.insert("transition_group".to_owned(), self.group.clone());
        fields.insert("thesis_id".to_owned(), self.thesis.clone());
        fields.insert("side".to_owned(), self.side.as_str().to_owned());
        fields.insert("action".to_owned(), self.action.as_str().to_owned());
        fields.insert("quantity".to_owned(), self.qty.to_string());
        fields.insert("reference_price".to_owned(), self.reference.to_string());
        fields.insert("reason".to_owned(), self.reason.clone());
        Event { fields }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Inventory {
    pub yes: f64,
    pub no: f64,
    pub yes_avg: f64,
    pub no_avg: f64,
    pub cash: f64,
    pub realized: f64,
    pub fees: f64,
}

fn apply_position(
    held: &mut f64,
    average: &mut f64,
    cash: &mut f64,
    realized: &mut f64,
    fees: &mut f64,
    requested_qty: f64,
    price: f64,
    buy: bool,
    explicit_fee: f64,
) -> f64 {
    let quantity = if buy {
        requested_qty.max(0.0)
    } else {
        requested_qty.max(0.0).min(*held)
    };
    let fee = explicit_fee.max(0.0);
    if buy {
        let new_held = *held + quantity;
        *average = if new_held > 0.0 {
            (*average * *held + price * quantity) / new_held
        } else {
            0.0
        };
        *held = new_held;
        *cash -= quantity * price + fee;
    } else {
        *realized += quantity * (price - *average) - fee;
        *held -= quantity;
        if *held <= 1e-12 {
            *held = 0.0;
            *average = 0.0;
        }
        *cash += quantity * price - fee;
    }
    *fees += fee;
    quantity
}

impl Inventory {
    pub fn signed_side(&self) -> i8 {
        if self.yes > self.no + 1e-9 {
            1
        } else if self.no > self.yes + 1e-9 {
            -1
        } else {
            0
        }
    }

    pub fn signed_qty(&self) -> f64 {
        self.yes - self.no
    }

    pub fn apply_fill(
        &mut self,
        side: Side,
        action: Action,
        requested_qty: f64,
        fill_price: f64,
        explicit_fee: f64,
    ) -> f64 {
        let price = clamp(fill_price, 0.0, 1.0);
        let buy = action == Action::Buy;
        match side {
            Side::Yes => apply_position(
                &mut self.yes,
                &mut self.yes_avg,
                &mut self.cash,
                &mut self.realized,
                &mut self.fees,
                requested_qty,
                price,
                buy,
                explicit_fee,
            ),
            Side::No => apply_position(
                &mut self.no,
                &mut self.no_avg,
                &mut self.cash,
                &mut self.realized,
                &mut self.fees,
                requested_qty,
                price,
                buy,
                explicit_fee,
            ),
        }
    }

    pub fn apply_paper(&mut self, intent: &Intent, book: &Book, fee_rate: f64, slippage: f64) {
        let raw_price = match (intent.side, intent.action) {
            (Side::Yes, Action::Buy) => book.yes_ask,
            (Side::Yes, Action::Sell) => book.yes_bid,
            (Side::No, Action::Buy) => book.no_ask,
            (Side::No, Action::Sell) => book.no_bid,
        };
        let buy = intent.action == Action::Buy;
        let price = clamp(raw_price + if buy { slippage } else { -slippage }, 0.0, 1.0);
        let requested = if buy {
            intent.qty.max(0.0)
        } else {
            match intent.side {
                Side::Yes => intent.qty.max(0.0).min(self.yes),
                Side::No => intent.qty.max(0.0).min(self.no),
            }
        };
        let fee = requested * price * fee_rate.max(0.0);
        self.apply_fill(intent.side, intent.action, requested, price, fee);
    }

    pub fn set_snapshot(&mut self, event: &Event) {
        self.yes = event.number("yes_qty", self.yes).max(0.0);
        self.no = event.number("no_qty", self.no).max(0.0);
        self.yes_avg = clamp(
            event.number("yes_avg", if self.yes > 0.0 { self.yes_avg } else { 0.0 }),
            0.0,
            1.0,
        );
        self.no_avg = clamp(
            event.number("no_avg", if self.no > 0.0 { self.no_avg } else { 0.0 }),
            0.0,
            1.0,
        );
        if self.yes <= 1e-12 {
            self.yes_avg = 0.0;
        }
        if self.no <= 1e-12 {
            self.no_avg = 0.0;
        }
        if event.has("cash") {
            self.cash = event.number("cash", self.cash);
        }
        if event.has("realized_pnl") {
            self.realized = event.number("realized_pnl", self.realized);
        }
        if event.has("fees_paid") {
            self.fees = event.number("fees_paid", self.fees);
        }
    }
}

const QUANTITY_EPSILON: f64 = 1e-8;

#[derive(Debug, Clone)]
struct PendingClose {
    active: bool,
    side: Side,
    desired_sign: i8,
    desired_quantity: f64,
    group: String,
    thesis: String,
    close_inflight: bool,
}

impl Default for PendingClose {
    fn default() -> Self {
        Self {
            active: false,
            side: Side::Yes,
            desired_sign: 0,
            desired_quantity: 0.0,
            group: String::new(),
            thesis: String::new(),
            close_inflight: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Controller {
    pub max_position: f64,
    pub minimum: f64,
    pub fee_rate: f64,
    pub slippage: f64,
    pub execution_mode: ExecutionMode,
    pub inventory: Inventory,
    projected_yes: f64,
    projected_no: f64,
    group_counter: u64,
    intent_counter: u64,
    thesis_counter: u64,
    thesis_sign: i8,
    reconciliation_epoch: u64,
    pending_close: PendingClose,
}

impl Default for Controller {
    fn default() -> Self {
        Self {
            max_position: 10.0,
            minimum: 0.0,
            fee_rate: 0.0,
            slippage: 0.001,
            execution_mode: ExecutionMode::Paper,
            inventory: Inventory::default(),
            projected_yes: 0.0,
            projected_no: 0.0,
            group_counter: 0,
            intent_counter: 0,
            thesis_counter: 0,
            thesis_sign: 0,
            reconciliation_epoch: 0,
            pending_close: PendingClose::default(),
        }
    }
}

impl Controller {
    pub fn projected_yes(&self) -> f64 {
        self.projected_yes
    }

    pub fn projected_no(&self) -> f64 {
        self.projected_no
    }

    pub fn reconciliation_epoch(&self) -> u64 {
        self.reconciliation_epoch
    }

    pub fn close_pending(&self) -> bool {
        self.pending_close.active
    }

    fn sync_projection(&mut self) {
        self.projected_yes = self.inventory.yes;
        self.projected_no = self.inventory.no;
    }

    fn side_inventory(&self, side: Side) -> f64 {
        match side {
            Side::Yes => self.inventory.yes,
            Side::No => self.inventory.no,
        }
    }

    fn projected(&self, side: Side) -> f64 {
        match side {
            Side::Yes => self.projected_yes,
            Side::No => self.projected_no,
        }
    }

    fn set_projected(&mut self, side: Side, quantity: f64) {
        match side {
            Side::Yes => self.projected_yes = quantity.max(0.0),
            Side::No => self.projected_no = quantity.max(0.0),
        }
    }

    fn bid(state: &SharedState, side: Side) -> f64 {
        match side {
            Side::Yes => state.book.yes_bid,
            Side::No => state.book.no_bid,
        }
    }

    fn ask(state: &SharedState, side: Side) -> f64 {
        match side {
            Side::Yes => state.book.yes_ask,
            Side::No => state.book.no_ask,
        }
    }

    fn project(&mut self, side: Side, action: Action, quantity: f64) {
        let current = self.projected(side);
        let next = if action == Action::Buy {
            current + quantity
        } else {
            (current - quantity).max(0.0)
        };
        self.set_projected(side, next);
    }

    fn push_intent(
        &mut self,
        output: &mut Vec<Intent>,
        group: &mut String,
        side: Side,
        action: Action,
        quantity: f64,
        reference: f64,
        reason: String,
        state: &SharedState,
        sequence: u64,
        strategy: &str,
        ticker: &str,
        thesis: &str,
    ) {
        if quantity <= QUANTITY_EPSILON || !quantity.is_finite() {
            return;
        }
        if group.is_empty() {
            self.group_counter += 1;
            *group = format!("transition-{}", self.group_counter);
        }
        self.intent_counter += 1;
        output.push(Intent {
            intent_seq: self.intent_counter,
            recv_ns: state.recv_ns,
            origin_seq: sequence,
            strategy: strategy.to_owned(),
            ticker: ticker.to_owned(),
            group: group.clone(),
            thesis: thesis.to_owned(),
            side,
            action,
            qty: quantity,
            reference,
            reason,
        });
        self.project(side, action, quantity);
    }

    pub fn apply_execution_event(&mut self, event: &Event) {
        let kind = event.get("kind").unwrap_or("");
        if matches!(kind, "position_snapshot" | "portfolio_position") {
            self.inventory.set_snapshot(event);
            self.sync_projection();
            if self.pending_close.active && self.pending_close.close_inflight {
                let side = self.pending_close.side;
                if self.side_inventory(side) <= QUANTITY_EPSILON {
                    self.pending_close.close_inflight = false;
                } else {
                    self.set_projected(side, 0.0);
                }
            }
            self.reconciliation_epoch += 1;
            return;
        }
        if kind == "fill" {
            if let (Some(side), Some(action)) = (
                event.get("side").and_then(Side::parse),
                event.get("action").and_then(Action::parse),
            ) {
                let quantity = event.number("fill_quantity", event.number("quantity", 0.0));
                let price = event.number("fill_price", event.number("price", 0.0));
                if quantity > 0.0 && price > 0.0 {
                    self.inventory.apply_fill(
                        side,
                        action,
                        quantity,
                        price,
                        event.number("fee", 0.0),
                    );
                }
            }
            if event.get("status") == Some("filled") || event.get("terminal") == Some("true") {
                self.sync_projection();
                if self.pending_close.active {
                    self.pending_close.close_inflight = false;
                }
                self.reconciliation_epoch += 1;
            }
            return;
        }
        if resets_projection(event) {
            self.sync_projection();
            if self.pending_close.active {
                self.pending_close.close_inflight = false;
            }
            self.reconciliation_epoch += 1;
        }
    }

    pub fn transition(
        &mut self,
        target: f64,
        _signal: &Signal,
        state: &SharedState,
        sequence: u64,
        strategy: &str,
        ticker: &str,
    ) -> Vec<Intent> {
        let mut target = clamp(target, -1.0, 1.0);
        if target.abs() > 1e-12 && target.abs() < self.minimum {
            target = f64::from(sign(target)) * self.minimum;
        }
        let desired_sign = sign(target);
        let desired_quantity = target.abs() * self.max_position;
        if desired_sign != self.thesis_sign {
            self.thesis_sign = desired_sign;
            self.thesis_counter += 1;
        }
        let thesis = format!(
            "thesis-{}-{}",
            self.thesis_counter,
            if desired_sign > 0 {
                "YES"
            } else if desired_sign < 0 {
                "NO"
            } else {
                "FLAT"
            }
        );
        if self.execution_mode == ExecutionMode::Paper {
            self.transition_paper(
                desired_sign,
                desired_quantity,
                state,
                sequence,
                strategy,
                ticker,
                &thesis,
            )
        } else {
            self.transition_reconciled(
                desired_sign,
                desired_quantity,
                state,
                sequence,
                strategy,
                ticker,
                &thesis,
            )
        }
    }

    fn transition_paper(
        &mut self,
        desired_sign: i8,
        desired_quantity: f64,
        state: &SharedState,
        sequence: u64,
        strategy: &str,
        ticker: &str,
        thesis: &str,
    ) -> Vec<Intent> {
        let mut output = Vec::new();
        let mut group = String::new();
        if desired_sign == 0 {
            self.push_intent(
                &mut output,
                &mut group,
                Side::Yes,
                Action::Sell,
                self.projected_yes,
                state.book.yes_bid,
                "economic_flat_close_YES".to_owned(),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
            self.push_intent(
                &mut output,
                &mut group,
                Side::No,
                Action::Sell,
                self.projected_no,
                state.book.no_bid,
                "economic_flat_close_NO".to_owned(),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
            return output;
        }

        let desired_side = if desired_sign > 0 { Side::Yes } else { Side::No };
        let opposite_side = if desired_sign > 0 { Side::No } else { Side::Yes };
        let opposite_qty = self.projected(opposite_side);
        self.push_intent(
            &mut output,
            &mut group,
            opposite_side,
            Action::Sell,
            opposite_qty,
            Self::bid(state, opposite_side),
            format!("paired_flip_close_{}", opposite_side.as_str()),
            state,
            sequence,
            strategy,
            ticker,
            thesis,
        );
        let current = self.projected(desired_side);
        if current + QUANTITY_EPSILON < desired_quantity {
            self.push_intent(
                &mut output,
                &mut group,
                desired_side,
                Action::Buy,
                desired_quantity - current,
                Self::ask(state, desired_side),
                format!("express_or_resize_{}", desired_side.as_str()),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        } else if current > desired_quantity + QUANTITY_EPSILON {
            self.push_intent(
                &mut output,
                &mut group,
                desired_side,
                Action::Sell,
                current - desired_quantity,
                Self::bid(state, desired_side),
                format!("resize_{}", desired_side.as_str()),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        }
        output
    }

    fn begin_pending_close(
        &mut self,
        side: Side,
        desired_sign: i8,
        desired_quantity: f64,
        thesis: &str,
    ) {
        self.group_counter += 1;
        self.pending_close = PendingClose {
            active: true,
            side,
            desired_sign,
            desired_quantity,
            group: format!("transition-{}", self.group_counter),
            thesis: thesis.to_owned(),
            close_inflight: false,
        };
    }

    fn service_pending_close(
        &mut self,
        desired_sign: i8,
        desired_quantity: f64,
        state: &SharedState,
        sequence: u64,
        strategy: &str,
        ticker: &str,
        thesis: &str,
    ) -> Vec<Intent> {
        self.pending_close.desired_sign = desired_sign;
        self.pending_close.desired_quantity = desired_quantity;
        self.pending_close.thesis = thesis.to_owned();
        let old_side = self.pending_close.side;
        let authoritative = self.side_inventory(old_side);
        let projected = self.projected(old_side);
        let mut output = Vec::new();

        if authoritative > QUANTITY_EPSILON {
            if !self.pending_close.close_inflight {
                let mut group = self.pending_close.group.clone();
                self.push_intent(
                    &mut output,
                    &mut group,
                    old_side,
                    Action::Sell,
                    authoritative,
                    Self::bid(state, old_side),
                    format!("confirmed_flip_close_{}", old_side.as_str()),
                    state,
                    sequence,
                    strategy,
                    ticker,
                    thesis,
                );
                self.pending_close.group = group;
                self.pending_close.close_inflight = !output.is_empty();
            }
            return output;
        }
        if projected > QUANTITY_EPSILON {
            return output;
        }

        let preserved_group = self.pending_close.group.clone();
        self.pending_close.active = false;
        self.pending_close.close_inflight = false;
        if desired_sign == 0 {
            return output;
        }
        let desired_side = if desired_sign > 0 { Side::Yes } else { Side::No };
        let opposite_side = if desired_sign > 0 { Side::No } else { Side::Yes };
        if self.side_inventory(opposite_side) > QUANTITY_EPSILON
            || self.projected(opposite_side) > QUANTITY_EPSILON
        {
            self.begin_pending_close(opposite_side, desired_sign, desired_quantity, thesis);
            self.pending_close.group = preserved_group;
            return self.service_pending_close(
                desired_sign,
                desired_quantity,
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        }

        let mut group = preserved_group;
        let current = self.projected(desired_side);
        if current + QUANTITY_EPSILON < desired_quantity {
            self.push_intent(
                &mut output,
                &mut group,
                desired_side,
                Action::Buy,
                desired_quantity - current,
                Self::ask(state, desired_side),
                format!("confirmed_flip_open_{}", desired_side.as_str()),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        } else if current > desired_quantity + QUANTITY_EPSILON {
            self.push_intent(
                &mut output,
                &mut group,
                desired_side,
                Action::Sell,
                current - desired_quantity,
                Self::bid(state, desired_side),
                format!("resize_{}", desired_side.as_str()),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        }
        output
    }

    fn transition_reconciled(
        &mut self,
        desired_sign: i8,
        desired_quantity: f64,
        state: &SharedState,
        sequence: u64,
        strategy: &str,
        ticker: &str,
        thesis: &str,
    ) -> Vec<Intent> {
        if self.pending_close.active {
            return self.service_pending_close(
                desired_sign,
                desired_quantity,
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        }
        let mut output = Vec::new();
        let mut group = String::new();
        if desired_sign == 0 {
            let yes_quantity = self.projected_yes.min(self.inventory.yes);
            let no_quantity = self.projected_no.min(self.inventory.no);
            self.push_intent(
                &mut output,
                &mut group,
                Side::Yes,
                Action::Sell,
                yes_quantity,
                state.book.yes_bid,
                "economic_flat_close_YES".to_owned(),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
            self.push_intent(
                &mut output,
                &mut group,
                Side::No,
                Action::Sell,
                no_quantity,
                state.book.no_bid,
                "economic_flat_close_NO".to_owned(),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
            return output;
        }

        let desired_side = if desired_sign > 0 { Side::Yes } else { Side::No };
        let opposite_side = if desired_sign > 0 { Side::No } else { Side::Yes };
        if self.side_inventory(opposite_side) > QUANTITY_EPSILON
            || self.projected(opposite_side) > QUANTITY_EPSILON
        {
            self.begin_pending_close(opposite_side, desired_sign, desired_quantity, thesis);
            return self.service_pending_close(
                desired_sign,
                desired_quantity,
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        }

        let current = self.projected(desired_side);
        if current + QUANTITY_EPSILON < desired_quantity {
            self.push_intent(
                &mut output,
                &mut group,
                desired_side,
                Action::Buy,
                desired_quantity - current,
                Self::ask(state, desired_side),
                format!("express_or_resize_{}", desired_side.as_str()),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        } else if current > desired_quantity + QUANTITY_EPSILON {
            self.push_intent(
                &mut output,
                &mut group,
                desired_side,
                Action::Sell,
                current - desired_quantity,
                Self::bid(state, desired_side),
                format!("resize_{}", desired_side.as_str()),
                state,
                sequence,
                strategy,
                ticker,
                thesis,
            );
        }
        output
    }

    pub fn apply_paper_intents(&mut self, intents: &[Intent], book: &Book) {
        for intent in intents {
            self.inventory
                .apply_paper(intent, book, self.fee_rate, self.slippage);
        }
        self.sync_projection();
    }
}

pub struct Engine<S: Strategy> {
    pub strategy: S,
    pub state: SharedState,
    pub controller: Controller,
    pub odds: OddsController,
    pub ticker: String,
    pub allow_noncausal_teacher_events: bool,
    last_evidence: Signal,
    last_signal: Signal,
    has_signal: bool,
}

impl<S: Strategy> Engine<S> {
    pub fn new(strategy: S, ticker: String) -> Self {
        Self {
            strategy,
            state: SharedState::default(),
            controller: Controller::default(),
            odds: OddsController::default(),
            ticker,
            allow_noncausal_teacher_events: false,
            last_evidence: Signal::default(),
            last_signal: Signal::default(),
            has_signal: false,
        }
    }

    pub fn on_event(&mut self, event: &Event) -> (Signal, Vec<Intent>) {
        self.state.update(event);
        let teacher_blocked = event.get("kind") == Some("teacher_target")
            && !self.allow_noncausal_teacher_events;
        if is_execution_control_event(event) {
            self.controller.apply_execution_event(event);
        } else if !teacher_blocked {
            self.last_evidence = self.strategy.update(event, &self.state);
            self.last_signal = self.odds.update(&self.last_evidence, &self.state);
            self.has_signal = true;
        }
        let signal = if self.has_signal {
            self.last_signal.clone()
        } else {
            Signal::default()
        };
        let intents = self.controller.transition(
            signal.target,
            &signal,
            &self.state,
            event.integer("seq", self.state.event_count),
            self.strategy.name(),
            &self.ticker,
        );
        if self.controller.execution_mode == ExecutionMode::Paper {
            self.controller.apply_paper_intents(&intents, &self.state.book);
        }
        (signal, intents)
    }
}

#[derive(Debug, Clone)]
pub struct OrderRecord {
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub ticker: String,
    pub transition_group: String,
    pub thesis_id: String,
    pub side: Side,
    pub action: Action,
    pub requested_quantity: f64,
    pub filled_quantity: f64,
    pub average_fill_price: f64,
    pub limit_price: f64,
    pub status: String,
    pub updated_ns: u64,
    pub last_source: String,
}

impl Default for OrderRecord {
    fn default() -> Self {
        Self {
            client_order_id: String::new(),
            exchange_order_id: String::new(),
            ticker: String::new(),
            transition_group: String::new(),
            thesis_id: String::new(),
            side: Side::Yes,
            action: Action::Buy,
            requested_quantity: 0.0,
            filled_quantity: 0.0,
            average_fill_price: 0.0,
            limit_price: 0.0,
            status: "unknown".to_owned(),
            updated_ns: 0,
            last_source: String::new(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OrderLedger {
    pub orders: BTreeMap<String, OrderRecord>,
    pub inventory: Inventory,
    seen_fill_ids: BTreeSet<String>,
    pub audit_sequence: u64,
    pub anomaly_count: u64,
    pub last_anomaly: String,
}

impl OrderLedger {
    pub fn apply(&mut self, event: &Event) -> Event {
        let kind = event.get("kind").unwrap_or("");
        let mut recognized = false;
        let mut anomaly = String::new();
        if matches!(kind, "position_snapshot" | "portfolio_position") {
            self.inventory.set_snapshot(event);
            recognized = true;
        } else if matches!(
            kind,
            "order_rendered"
                | "order_submitted"
                | "order_ack"
                | "order_update"
                | "order_rejected"
                | "order_canceled"
                | "order_cancelled"
                | "order_expired"
                | "order_terminal"
        ) {
            recognized = self.apply_order_witness(event, &mut anomaly);
        } else if kind == "fill" {
            recognized = self.apply_fill(event, &mut anomaly);
        } else if matches!(kind, "bridge_retry" | "bridge_error") {
            recognized = true;
            if kind == "bridge_error" {
                anomaly = event.string("error", "bridge_error");
            }
        }
        if !anomaly.is_empty() {
            self.anomaly_count += 1;
            self.last_anomaly = anomaly.clone();
        }
        self.audit_sequence += 1;
        let mut audit = Event::default();
        audit.insert("kind", "lifecycle_audit");
        audit.insert("seq", self.audit_sequence.to_string());
        audit.insert("recv_ns", event.string("recv_ns", "0"));
        audit.insert("input_kind", kind);
        audit.insert("recognized", if recognized { "true" } else { "false" });
        audit.insert("order_count", self.orders.len().to_string());
        audit.insert("anomaly_count", self.anomaly_count.to_string());
        audit.insert("yes_qty", self.inventory.yes.to_string());
        audit.insert("no_qty", self.inventory.no.to_string());
        audit.insert("cash", self.inventory.cash.to_string());
        audit.insert("realized_pnl", self.inventory.realized.to_string());
        if !anomaly.is_empty() {
            audit.insert("anomaly", anomaly);
        }
        if let Some(client_id) = event.get("client_order_id") {
            audit.insert("client_order_id", client_id);
        }
        audit
    }

    fn apply_order_witness(&mut self, event: &Event, anomaly: &mut String) -> bool {
        let Some(client_id) = event.get("client_order_id") else {
            *anomaly = "order witness missing client_order_id".to_owned();
            return false;
        };
        let order = self.orders.entry(client_id.to_owned()).or_default();
        order.client_order_id = client_id.to_owned();
        if let Some(side) = event.get("side").and_then(Side::parse) {
            order.side = side;
        }
        if let Some(action) = event.get("action").and_then(Action::parse) {
            order.action = action;
        }
        if let Some(value) = event.get("ticker") {
            order.ticker = value.to_owned();
        }
        if let Some(value) = event.get("exchange_order_id") {
            order.exchange_order_id = value.to_owned();
        }
        if let Some(value) = event.get("transition_group") {
            order.transition_group = value.to_owned();
        }
        if let Some(value) = event.get("thesis_id") {
            order.thesis_id = value.to_owned();
        }
        if event.has("quantity") {
            order.requested_quantity = event.number("quantity", 0.0).max(0.0);
        }
        if event.has("requested_quantity") {
            order.requested_quantity = event.number("requested_quantity", 0.0).max(0.0);
        }
        if event.has("reference_price") {
            order.limit_price = event.number("reference_price", order.limit_price);
        }
        if event.has("limit_price") {
            order.limit_price = event.number("limit_price", order.limit_price);
        }
        let status = event.get("status").map(str::to_owned).unwrap_or_else(|| {
            match event.get("kind").unwrap_or("") {
                "order_rendered" => "rendered",
                "order_submitted" => "submitted",
                "order_ack" => "acknowledged",
                "order_rejected" => "rejected",
                "order_canceled" | "order_cancelled" => "canceled",
                "order_expired" => "expired",
                _ => "unknown",
            }
            .to_owned()
        });
        order.status = status;
        order.updated_ns = event.integer("recv_ns", 0);
        order.last_source = event.string("source", event.get("mux_source").unwrap_or(kind_or_unknown(event)));
        true
    }

    fn apply_fill(&mut self, event: &Event, anomaly: &mut String) -> bool {
        if let Some(fill_id) = event.get("fill_id") {
            if !self.seen_fill_ids.insert(fill_id.to_owned()) {
                return true;
            }
        }
        let Some(client_id) = event.get("client_order_id") else {
            *anomaly = "fill missing client_order_id".to_owned();
            return false;
        };
        let order = self.orders.entry(client_id.to_owned()).or_default();
        order.client_order_id = client_id.to_owned();
        if let Some(side) = event.get("side").and_then(Side::parse) {
            order.side = side;
        }
        if let Some(action) = event.get("action").and_then(Action::parse) {
            order.action = action;
        }
        let mut delta = event.number("fill_quantity", event.number("quantity", 0.0));
        if event.has("cumulative_filled") {
            delta = (event.number("cumulative_filled", order.filled_quantity) - order.filled_quantity).max(0.0);
        }
        let price = event.number("fill_price", event.number("price", 0.0));
        if delta <= 0.0 || price <= 0.0 {
            *anomaly = "fill has invalid quantity or price".to_owned();
            return false;
        }
        let new_total = order.filled_quantity + delta;
        order.average_fill_price = if new_total > 0.0 {
            (order.average_fill_price * order.filled_quantity + price * delta) / new_total
        } else {
            0.0
        };
        order.filled_quantity = new_total;
        if order.requested_quantity > 0.0 && order.filled_quantity > order.requested_quantity + 1e-9 {
            *anomaly = "cumulative fill exceeds requested quantity".to_owned();
        }
        self.inventory.apply_fill(
            order.side,
            order.action,
            delta,
            price,
            event.number("fee", 0.0),
        );
        order.status = event.get("status").map(str::to_owned).unwrap_or_else(|| {
            if order.requested_quantity > 0.0 && order.filled_quantity + 1e-9 >= order.requested_quantity {
                "filled".to_owned()
            } else {
                "partially_filled".to_owned()
            }
        });
        order.updated_ns = event.integer("recv_ns", 0);
        order.last_source = event.string("source", event.get("mux_source").unwrap_or("fill"));
        if let Some(value) = event.get("exchange_order_id") {
            order.exchange_order_id = value.to_owned();
        }
        true
    }

    pub fn snapshot_tsv(&self) -> String {
        let mut output = String::from(
            "client_order_id\texchange_order_id\tticker\ttransition_group\tthesis_id\tside\t\
             action\trequested_quantity\tfilled_quantity\taverage_fill_price\tlimit_price\t\
             status\tupdated_ns\tlast_source\n",
        );
        for order in self.orders.values() {
            let _ = writeln!(
                output,
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                order.client_order_id,
                order.exchange_order_id,
                order.ticker,
                order.transition_group,
                order.thesis_id,
                order.side.as_str(),
                order.action.as_str(),
                order.requested_quantity,
                order.filled_quantity,
                order.average_fill_price,
                order.limit_price,
                order.status,
                order.updated_ns,
                order.last_source,
            );
        }
        output
    }
}

fn kind_or_unknown(event: &Event) -> &str {
    event.get("kind").unwrap_or("unknown")
}

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
    0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
    0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
    0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
    0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
    0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub fn sha256_hex(data: &[u8]) -> String {
    let mut state = [
        0x6a09e667u32,
        0xbb67ae85,
        0x3c6ef372,
        0xa54ff53a,
        0x510e527f,
        0x9b05688c,
        0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_length = (data.len() as u64) * 8;
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_length.to_be_bytes());

    for chunk in message.chunks_exact(64) {
        let mut words = [0u32; 64];
        for (index, bytes) in chunk.chunks_exact(4).enumerate() {
            words[index] = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }
        for index in 16..64 {
            let s0 = words[index - 15].rotate_right(7)
                ^ words[index - 15].rotate_right(18)
                ^ (words[index - 15] >> 3);
            let s1 = words[index - 2].rotate_right(17)
                ^ words[index - 2].rotate_right(19)
                ^ (words[index - 2] >> 10);
            words[index] = words[index - 16]
                .wrapping_add(s0)
                .wrapping_add(words[index - 7])
                .wrapping_add(s1);
        }

        let mut a = state[0];
        let mut b = state[1];
        let mut c = state[2];
        let mut d = state[3];
        let mut e = state[4];
        let mut f = state[5];
        let mut g = state[6];
        let mut h = state[7];
        for index in 0..64 {
            let sigma1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let choose = (e & f) ^ (!e & g);
            let temp1 = h
                .wrapping_add(sigma1)
                .wrapping_add(choose)
                .wrapping_add(SHA256_K[index])
                .wrapping_add(words[index]);
            let sigma0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let majority = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = sigma0.wrapping_add(majority);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        for (index, value) in [a, b, c, d, e, f, g, h].iter().enumerate() {
            state[index] = state[index].wrapping_add(*value);
        }
    }

    let mut output = String::with_capacity(64);
    for value in state {
        write!(&mut output, "{value:08x}").expect("writing to String cannot fail");
    }
    output
}

#[derive(Debug)]
pub struct Wal {
    file: File,
    count: u64,
    last_hash: String,
}

impl Wal {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let (count, last_hash) = verify_wal(path)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            file,
            count,
            last_hash,
        })
    }

    pub fn append(&mut self, payload: &str) -> io::Result<()> {
        let payload_hash = sha256_hex(payload.as_bytes());
        let chain_hash = sha256_hex(
            format!("{}\n{}\n{}", self.last_hash, payload_hash, payload).as_bytes(),
        );
        writeln!(
            self.file,
            "WAL1\tindex={}\tprev={}\tpayload_hash={}\tchain={}\tpayload={}",
            self.count,
            self.last_hash,
            payload_hash,
            chain_hash,
            percent_encode(payload.as_bytes())
        )?;
        self.file.flush()?;
        self.last_hash = chain_hash;
        self.count += 1;
        Ok(())
    }
}

pub fn verify_wal(path: &Path) -> io::Result<(u64, String)> {
    if !path.exists() {
        return Ok((0, "0".repeat(64)));
    }
    let file = File::open(path)?;
    let mut count = 0u64;
    let mut last_hash = "0".repeat(64);
    for line in BufReader::new(file).lines() {
        let line = line?;
        let mut parts = line.split('\t');
        if parts.next() != Some("WAL1") {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad WAL magic"));
        }
        let mut fields = BTreeMap::<String, String>::new();
        for part in parts {
            let (key, value) = part.split_once('=').ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "malformed WAL field")
            })?;
            fields.insert(key.to_owned(), value.to_owned());
        }
        let index = fields
            .get("index")
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing WAL index"))?
            .parse::<u64>()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad WAL index"))?;
        if index != count {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "WAL index gap"));
        }
        if fields.get("prev").map(String::as_str) != Some(last_hash.as_str()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL previous-hash mismatch",
            ));
        }
        let encoded_payload = fields.get("payload").ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "missing WAL payload")
        })?;
        let payload = String::from_utf8(
            percent_decode(encoded_payload)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
        )
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "WAL payload is not UTF-8"))?;
        let payload_hash = sha256_hex(payload.as_bytes());
        if fields.get("payload_hash").map(String::as_str) != Some(payload_hash.as_str()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL payload hash mismatch",
            ));
        }
        let chain_hash = sha256_hex(
            format!("{}\n{}\n{}", last_hash, payload_hash, payload).as_bytes(),
        );
        if fields.get("chain").map(String::as_str) != Some(chain_hash.as_str()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL chain hash mismatch",
            ));
        }
        last_hash = chain_hash;
        count += 1;
    }
    Ok((count, last_hash))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_round_trip_preserves_unicode_and_control_bytes() {
        let mut event = Event::default();
        event
            .fields
            .insert("raw".to_owned(), "x\t🚀%".to_owned());
        assert_eq!(Event::parse(&event.serialize()).unwrap(), event);
    }

    #[test]
    fn sha256_matches_known_vector() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn wal_reopens_without_truncating() {
        let path = std::env::temp_dir().join(format!(
            "oracle-rust-wal-{}-{}.wal",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append("one").unwrap();
        }
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append("two").unwrap();
        }
        assert_eq!(verify_wal(&path).unwrap().0, 2);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn paired_flip_closes_then_opens_under_one_group() {
        struct AlternatingStrategy {
            count: u8,
        }
        impl Strategy for AlternatingStrategy {
            fn name(&self) -> &'static str {
                "test"
            }
            fn update(&mut self, _event: &Event, _state: &SharedState) -> Signal {
                self.count += 1;
                Signal {
                    target: if self.count < 2 { 0.8 } else { -0.8 },
                    ..Signal::default()
                }
            }
        }

        let mut engine = Engine::new(AlternatingStrategy { count: 0 }, "KXSOL".to_owned());
        let mut event = Event::default();
        for (key, value) in [
            ("kind", "book"),
            ("yes_bid", "0.49"),
            ("yes_ask", "0.51"),
            ("no_bid", "0.49"),
            ("no_ask", "0.51"),
        ] {
            event.fields.insert(key.to_owned(), value.to_owned());
        }
        event.fields.insert("future_yes_bid".to_owned(), "0.86".to_owned());
        event.fields.insert("future_no_bid".to_owned(), "0.14".to_owned());
        event.fields.insert("recv_ns".to_owned(), "1".to_owned());
        let _ = engine.on_event(&event);
        event.fields.insert("future_yes_bid".to_owned(), "0.14".to_owned());
        event.fields.insert("future_no_bid".to_owned(), "0.86".to_owned());
        event.fields.insert("recv_ns".to_owned(), "2".to_owned());
        let (_, intents) = engine.on_event(&event);
        assert_eq!(intents.len(), 2);
        assert_eq!(intents[0].action, Action::Sell);
        assert_eq!(intents[1].action, Action::Buy);
        assert_eq!(intents[0].group, intents[1].group);
        assert_eq!(intents[0].thesis, intents[1].thesis);
    }

    #[test]
    fn reconciled_projection_is_corrected_without_perturbing_alpha_state() {
        #[derive(Default)]
        struct FieldStrategy {
            updates: u64,
            last_target: f64,
        }
        impl Strategy for FieldStrategy {
            fn name(&self) -> &'static str {
                "field-test"
            }
            fn update(&mut self, event: &Event, _state: &SharedState) -> Signal {
                self.updates += 1;
                self.last_target = event.number("strategy_target", self.last_target);
                Signal {
                    target: self.last_target,
                    confidence: 1.0,
                    score: self.last_target,
                    ..Signal::default()
                }
            }
        }

        let mut engine = Engine::new(FieldStrategy::default(), "KXSOL".to_owned());
        engine.controller.execution_mode = ExecutionMode::Reconciled;
        let mut market = Event::default();
        for (key, value) in [
            ("kind", "book"),
            ("seq", "1"),
            ("recv_ns", "1"),
            ("yes_bid", "0.49"),
            ("yes_ask", "0.51"),
            ("no_bid", "0.49"),
            ("no_ask", "0.51"),
            ("strategy_target", "0.8"),
            ("future_yes_bid", "0.86"),
            ("future_no_bid", "0.14"),
        ] {
            market.insert(key, value);
        }
        let (_, initial) = engine.on_event(&market);
        assert_eq!(engine.strategy.updates, 1);
        assert_eq!(initial.len(), 1);
        assert_eq!(engine.controller.inventory.yes, 0.0);
        assert!((engine.controller.projected_yes() - 8.0).abs() < 1e-12);

        market.insert("seq", "2");
        market.insert("recv_ns", "2");
        let (_, duplicate) = engine.on_event(&market);
        assert_eq!(engine.strategy.updates, 2);
        assert!(duplicate.is_empty());

        let mut rejected = Event::default();
        rejected.insert("kind", "order_rejected");
        rejected.insert("status", "rejected");
        rejected.insert("seq", "3");
        rejected.insert("recv_ns", "3");
        let (_, replacement) = engine.on_event(&rejected);
        assert_eq!(engine.strategy.updates, 2);
        assert_eq!(replacement.len(), 1);
        assert_eq!(engine.controller.reconciliation_epoch(), 1);

        let mut snapshot = Event::default();
        snapshot.insert("kind", "position_snapshot");
        snapshot.insert("seq", "4");
        snapshot.insert("recv_ns", "4");
        snapshot.insert("yes_qty", "8");
        snapshot.insert("no_qty", "0");
        snapshot.insert("yes_avg", "0.51");
        let (_, snapshot_intents) = engine.on_event(&snapshot);
        assert_eq!(engine.strategy.updates, 2);
        assert!(snapshot_intents.is_empty());
        assert!((engine.controller.inventory.yes - 8.0).abs() < 1e-12);
    }

    #[test]
    fn odds_first_controller_uses_fast_lead_catchup_cost_and_boundary_geometry() {
        let mut controller = OddsController::default();
        let mut state = SharedState::default();
        state.book = Book {
            yes_bid: 0.49,
            yes_ask: 0.51,
            no_bid: 0.49,
            no_ask: 0.51,
        };
        state.native_return = 0.0020;
        state.cex_return = 0.0025;
        state.benchmark_return = 0.0015;
        let evidence = Signal {
            target: 0.8,
            score: 2.0,
            reversal: 0.4,
            ..Signal::default()
        };
        let lead = controller.update(&evidence, &state);
        assert!(lead.target > 0.0);
        assert!(lead.yes_edge > lead.no_edge);
        let residual_before_catchup = lead.leader_residual;

        state.native_return = 0.0;
        state.cex_return = 0.0;
        state.benchmark_return = 0.0;
        state.kalshi_return = 0.75;
        state.book = Book {
            yes_bid: 0.67,
            yes_ask: 0.69,
            no_bid: 0.31,
            no_ask: 0.33,
        };
        let caught_up = controller.update(&evidence, &state);
        assert!(caught_up.leader_residual < residual_before_catchup);

        let mut expensive = state.clone();
        expensive.round_trip_cost = 0.80;
        let flat = OddsController::default().update(&evidence, &expensive);
        assert_eq!(flat.target, 0.0);
        assert!(flat.yes_edge < 0.0 && flat.no_edge < 0.0);

        let mut near = SharedState::default();
        near.settlement_threshold = 150.0;
        near.benchmark = 150.0;
        near.settlement_value = 150.0;
        near.seconds_remaining = 8.0;
        near.market_duration_seconds = 900.0;
        let near_result = OddsController::default().update(&evidence, &near);
        let mut far = near.clone();
        far.benchmark = 162.0;
        far.settlement_value = 162.0;
        let far_result = OddsController::default().update(&evidence, &far);
        assert!(near_result.boundary_sensitivity > far_result.boundary_sensitivity);
    }

    #[test]
    fn reconciled_flip_waits_for_authoritative_zero_before_opposite_buy() {
        #[derive(Default)]
        struct FieldStrategy;
        impl Strategy for FieldStrategy {
            fn name(&self) -> &'static str {
                "confirmed-flip-test"
            }
            fn update(&mut self, event: &Event, _state: &SharedState) -> Signal {
                let target = event.number("strategy_target", 0.0);
                Signal {
                    target,
                    score: 3.0 * target,
                    reversal: target,
                    confidence: 1.0,
                    ..Signal::default()
                }
            }
        }

        fn market(seq: u64, target: f64) -> Event {
            let yes = target > 0.0;
            let mut event = Event::default();
            for (key, value) in [
                ("kind", "book".to_owned()),
                ("lane", "kalshi".to_owned()),
                ("seq", seq.to_string()),
                ("recv_ns", seq.to_string()),
                ("yes_bid", "0.49".to_owned()),
                ("yes_ask", "0.51".to_owned()),
                ("no_bid", "0.49".to_owned()),
                ("no_ask", "0.51".to_owned()),
                ("future_yes_bid", if yes { "0.86" } else { "0.14" }.to_owned()),
                ("future_no_bid", if yes { "0.14" } else { "0.86" }.to_owned()),
                ("strategy_target", target.to_string()),
            ] {
                event.insert(key, value);
            }
            event
        }

        fn position(seq: u64, yes: f64, no: f64) -> Event {
            let mut event = Event::default();
            for (key, value) in [
                ("kind", "position_snapshot".to_owned()),
                ("seq", seq.to_string()),
                ("recv_ns", seq.to_string()),
                ("yes_qty", yes.to_string()),
                ("no_qty", no.to_string()),
            ] {
                event.insert(key, value);
            }
            event
        }

        let mut engine = Engine::new(FieldStrategy, "KXSOL".to_owned());
        engine.controller.execution_mode = ExecutionMode::Reconciled;
        let (_, first) = engine.on_event(&market(1, 0.8));
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].side, Side::Yes);
        assert_eq!(first[0].action, Action::Buy);
        let quantity = first[0].qty;
        let (_, witnessed) = engine.on_event(&position(2, quantity, 0.0));
        assert!(witnessed.is_empty());

        let (_, close) = engine.on_event(&market(3, -0.8));
        assert_eq!(close.len(), 1);
        assert_eq!(close[0].side, Side::Yes);
        assert_eq!(close[0].action, Action::Sell);
        let group = close[0].group.clone();
        assert!(engine.controller.close_pending());
        assert_eq!(engine.controller.projected_no(), 0.0);

        let (_, still_open) = engine.on_event(&position(4, quantity, 0.0));
        assert!(still_open.is_empty());
        let (_, open) = engine.on_event(&position(5, 0.0, 0.0));
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].side, Side::No);
        assert_eq!(open[0].action, Action::Buy);
        assert_eq!(open[0].group, group);
    }

    #[test]
    fn lifecycle_ledger_treats_rendered_orders_as_witnesses_and_deduplicates_fills() {
        let mut ledger = OrderLedger::default();
        let mut rendered = Event::default();
        for (key, value) in [
            ("kind", "order_rendered"),
            ("client_order_id", "client-1"),
            ("ticker", "KXSOL"),
            ("side", "YES"),
            ("action", "BUY"),
            ("quantity", "2"),
            ("reference_price", "0.42"),
            ("recv_ns", "1"),
        ] {
            rendered.insert(key, value);
        }
        let audit = ledger.apply(&rendered);
        assert_eq!(audit.get("recognized"), Some("true"));
        assert_eq!(ledger.orders.len(), 1);
        assert_eq!(ledger.orders["client-1"].status, "rendered");

        let mut fill = Event::default();
        for (key, value) in [
            ("kind", "fill"),
            ("client_order_id", "client-1"),
            ("fill_id", "fill-1"),
            ("side", "YES"),
            ("action", "BUY"),
            ("fill_quantity", "2"),
            ("fill_price", "0.41"),
            ("status", "filled"),
            ("recv_ns", "2"),
        ] {
            fill.insert(key, value);
        }
        ledger.apply(&fill);
        ledger.apply(&fill);
        assert!((ledger.inventory.yes - 2.0).abs() < 1e-12);
        assert_eq!(ledger.anomaly_count, 0);
        assert!(ledger.snapshot_tsv().contains("client-1"));
    }

}
