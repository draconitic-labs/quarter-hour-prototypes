#![forbid(unsafe_code)]

use oracle_core::{clamp, sign, Derivative, Ema, Event, Intensity, SharedState, Signal, Strategy};
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct EngineStrategy {
    native_buy: Intensity,
    native_sell: Intensity,
    cex_buy: Intensity,
    cex_sell: Intensity,
    kalshi_up: Intensity,
    kalshi_down: Intensity,
    liquidation_buy: Intensity,
    liquidation_sell: Intensity,
    imbalance_velocity: Derivative,
    price_velocity: Derivative,
    impact_fast: Ema,
    impact_slow: Ema,
    previous_sign: i8,
}

impl Default for EngineStrategy {
    fn default() -> Self {
        Self {
            native_buy: Intensity::new(2.8),
            native_sell: Intensity::new(2.8),
            cex_buy: Intensity::new(2.4),
            cex_sell: Intensity::new(2.4),
            kalshi_up: Intensity::new(2.0),
            kalshi_down: Intensity::new(2.0),
            liquidation_buy: Intensity::new(1.4),
            liquidation_sell: Intensity::new(1.4),
            imbalance_velocity: Derivative::default(),
            price_velocity: Derivative::default(),
            impact_fast: Ema::new(0.30),
            impact_slow: Ema::new(0.055),
            previous_sign: 0,
        }
    }
}

fn normalized_imbalance(buy: f64, sell: f64) -> f64 {
    (buy - sell) / (0.25 + buy + sell)
}

impl Strategy for EngineStrategy {
    fn name(&self) -> &'static str {
        "marked-flow-exhaustion"
    }

    fn update(&mut self, event: &Event, state: &SharedState) -> Signal {
        let kind = event.get("kind").unwrap_or("");
        let lane = event.get("lane").unwrap_or("");
        let side = event.get("side").unwrap_or("");
        let mark = event
            .number("mark", event.number("qty", 0.0))
            .max(0.0)
            .ln_1p();

        if matches!(kind, "trade" | "swap" | "flow") {
            match (lane, side) {
                ("native", "buy") => {
                    self.native_buy.update(state.recv_ns, mark);
                }
                ("native", "sell") => {
                    self.native_sell.update(state.recv_ns, mark);
                }
                (_, "buy") => {
                    self.cex_buy.update(state.recv_ns, mark);
                }
                (_, "sell") => {
                    self.cex_sell.update(state.recv_ns, mark);
                }
                _ => {}
            }
        }
        if kind == "liquidation" && side == "buy" {
            self.liquidation_buy.update(state.recv_ns, mark);
        }
        if kind == "liquidation" && side == "sell" {
            self.liquidation_sell.update(state.recv_ns, mark);
        }
        if state.kalshi_return > 0.0 {
            self.kalshi_up
                .update(state.recv_ns, state.kalshi_return.abs() * 10.0);
        } else if state.kalshi_return < 0.0 {
            self.kalshi_down
                .update(state.recv_ns, state.kalshi_return.abs() * 10.0);
        }

        let native_buy = self.native_buy.decay_to(state.recv_ns);
        let native_sell = self.native_sell.decay_to(state.recv_ns);
        let cex_buy = self.cex_buy.decay_to(state.recv_ns);
        let cex_sell = self.cex_sell.decay_to(state.recv_ns);
        let kalshi_up = self.kalshi_up.decay_to(state.recv_ns);
        let kalshi_down = self.kalshi_down.decay_to(state.recv_ns);
        let liquidation_buy = self.liquidation_buy.decay_to(state.recv_ns);
        let liquidation_sell = self.liquidation_sell.decay_to(state.recv_ns);

        let native_imbalance = normalized_imbalance(native_buy, native_sell);
        let cex_imbalance = normalized_imbalance(cex_buy, cex_sell);
        let kalshi_imbalance = normalized_imbalance(kalshi_up, kalshi_down);
        let liquidation_imbalance = normalized_imbalance(liquidation_buy, liquidation_sell);
        let imbalance = 0.38 * native_imbalance
            + 0.34 * cex_imbalance
            + 0.18 * kalshi_imbalance
            + 0.10 * liquidation_imbalance;
        let imbalance_acceleration = self
            .imbalance_velocity
            .update(imbalance, state.recv_ns);
        let price_velocity = self.price_velocity.update(
            0.55 * state.native_return
                + 0.35 * state.cex_return
                + 0.10 * state.kalshi_return,
            state.recv_ns,
        );
        let total_intensity = native_buy + native_sell + cex_buy + cex_sell;
        let impact = (state.native_return + state.cex_return).abs() / (1e-6 + total_intensity);
        let impact_efficiency = self.impact_fast.update(impact) - self.impact_slow.update(impact);

        let continuation = 2.5 * imbalance + 0.8 * imbalance_acceleration + 0.65 * price_velocity;
        let exhaustion = imbalance.abs()
            * clamp(-sign(imbalance) as f64 * imbalance_acceleration, 0.0, 4.0)
            + clamp(-impact_efficiency, 0.0, 4.0)
            + 0.35 * (kalshi_imbalance - native_imbalance).abs();
        let reversal = exhaustion * sign(-imbalance) as f64
            + 0.7 * (native_imbalance - kalshi_imbalance);
        let resumed = if self.previous_sign == 0 {
            0.0
        } else {
            self.previous_sign as f64 * continuation - exhaustion
        };
        let cascade_nonlinearity =
            imbalance * imbalance.abs() * (1.0 + 0.5 * imbalance_acceleration.abs());
        let score = continuation
            + 1.1 * cascade_nonlinearity
            + 0.55 * (native_imbalance - kalshi_imbalance)
            + 0.35 * liquidation_imbalance
            + 0.25
                * sign(state.tick_cross + state.bin_cross) as f64
                * imbalance.abs();
        let target = (0.72 * score + 0.55 * reversal + 0.24 * resumed).tanh();
        if target.abs() > 0.05 {
            self.previous_sign = sign(target);
        }

        Signal {
            target,
            confidence: clamp(
                0.18 + 0.32 * imbalance.abs() + 0.18 * score.abs()
                    + 0.10 * impact_efficiency.abs(),
                0.0,
                1.0,
            ),
            score,
            exhaustion,
            reversal,
            resumed,
            horizon: clamp(0.25 + 3.5 / (0.2 + total_intensity), 0.08, 12.0),
            diagnostics: BTreeMap::from([
                ("native_imbalance".to_owned(), native_imbalance),
                ("cex_imbalance".to_owned(), cex_imbalance),
                ("kalshi_imbalance".to_owned(), kalshi_imbalance),
                ("liquidation_imbalance".to_owned(), liquidation_imbalance),
                ("imbalance_acceleration".to_owned(), imbalance_acceleration),
                ("impact_efficiency".to_owned(), impact_efficiency),
                ("continuation_hazard".to_owned(), continuation),
                ("exhaustion_hazard".to_owned(), exhaustion),
            ]),
            ..Signal::default()
        }
    }
}
