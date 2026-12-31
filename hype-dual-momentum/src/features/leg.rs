use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde::{Deserialize, Serialize};

use crate::features::KinematicEstimate;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegState {
    RisingImpulse,
    MatureRise,
    RiseExhaustion,
    Pause,
    TurnDown,
    FallingImpulse,
    MatureFall,
    FallExhaustion,
    TurnUp,
    ResumedUp,
    ResumedDown,
    Unknown,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LegPosterior {
    pub state: Option<LegState>,
    pub rise: Decimal,
    pub fall: Decimal,
    pub turn_up: Decimal,
    pub turn_down: Decimal,
    pub exhaustion: Decimal,
    pub pause: Decimal,
    pub resumed_up: Decimal,
    pub resumed_down: Decimal,
    pub uncertainty: Decimal,
}

#[derive(Debug, Default)]
pub struct LegEstimator {
    previous_direction: i8,
    previous_velocity: Decimal,
}

impl LegEstimator {
    /// Offline / unused-by-harvest heuristic. The launched `hype-harvest`
    /// binary does not construct this type. Mixed 0.65 HYPE-USD/s + 0.35
    /// Kalshi-prob/s does **not** own live sign; harvest jets do.
    pub fn estimate(
        &mut self,
        underlying: &KinematicEstimate,
        kalshi: &KinematicEstimate,
        seconds_remaining: Option<Decimal>,
    ) -> LegPosterior {
        if !underlying.valid && !kalshi.valid {
            return LegPosterior {
                uncertainty: Decimal::ONE,
                state: Some(LegState::Unknown),
                ..LegPosterior::default()
            };
        }

        let uv = underlying.velocity_per_second.to_f64().unwrap_or_default();
        let kv = kalshi.velocity_per_second.to_f64().unwrap_or_default();
        let ua = underlying
            .acceleration_per_second_squared
            .to_f64()
            .unwrap_or_default();
        let combined_velocity = 0.65 * uv + 0.35 * kv;
        let velocity_scale = underlying.residual_scale.to_f64().unwrap_or(0.0).abs()
            + kalshi.residual_scale.to_f64().unwrap_or(0.0).abs()
            + 1e-6;
        let direction_strength = (combined_velocity.abs() / velocity_scale).tanh();
        let acceleration_strength = (ua.abs() / velocity_scale).tanh();
        let rise = if combined_velocity > 0.0 {
            direction_strength
        } else {
            0.0
        };
        let fall = if combined_velocity < 0.0 {
            direction_strength
        } else {
            0.0
        };
        let turn_up = if combined_velocity >= 0.0 && ua > 0.0 {
            acceleration_strength
        } else if combined_velocity < 0.0 && ua > 0.0 {
            0.75 * acceleration_strength
        } else {
            0.0
        };
        let turn_down = if combined_velocity <= 0.0 && ua < 0.0 {
            acceleration_strength
        } else if combined_velocity > 0.0 && ua < 0.0 {
            0.75 * acceleration_strength
        } else {
            0.0
        };
        let exhaustion = if combined_velocity.abs() < velocity_scale * 0.5 {
            (1.0 - direction_strength).clamp(0.0, 1.0)
        } else if combined_velocity.signum() != ua.signum() {
            acceleration_strength
        } else {
            0.0
        };
        let pause =
            (1.0 - direction_strength).clamp(0.0, 1.0) * (1.0 - acceleration_strength * 0.5);

        let current_direction = combined_velocity.signum() as i8;
        let previous_velocity = self.previous_velocity.to_f64().unwrap_or_default();
        let resumed_up = if self.previous_direction > 0
            && current_direction > 0
            && combined_velocity > previous_velocity.abs()
        {
            direction_strength
        } else {
            0.0
        };
        let resumed_down = if self.previous_direction < 0
            && current_direction < 0
            && combined_velocity.abs() > previous_velocity.abs()
        {
            direction_strength
        } else {
            0.0
        };
        if current_direction != 0 {
            self.previous_direction = current_direction;
        }
        self.previous_velocity = Decimal::from_f64(combined_velocity).unwrap_or_default();

        let runway_pressure = seconds_remaining
            .and_then(|seconds| seconds.to_f64())
            .map(|seconds| (1.0 - (seconds / 900.0).clamp(0.0, 1.0)) * 0.1)
            .unwrap_or_default();
        let uncertainty = ((underlying.residual_scale + kalshi.residual_scale)
            .abs()
            .to_f64()
            .unwrap_or_default()
            / (combined_velocity.abs() + velocity_scale))
            .clamp(0.0, 1.0);

        let state = select_state(
            rise,
            fall,
            turn_up,
            turn_down,
            exhaustion,
            pause,
            resumed_up,
            resumed_down,
        );
        LegPosterior {
            state: Some(state),
            rise: dec(rise),
            fall: dec(fall),
            turn_up: dec((turn_up + runway_pressure).clamp(0.0, 1.0)),
            turn_down: dec((turn_down + runway_pressure).clamp(0.0, 1.0)),
            exhaustion: dec(exhaustion),
            pause: dec(pause),
            resumed_up: dec(resumed_up),
            resumed_down: dec(resumed_down),
            uncertainty: dec(uncertainty),
        }
    }
}

fn select_state(
    rise: f64,
    fall: f64,
    turn_up: f64,
    turn_down: f64,
    exhaustion: f64,
    pause: f64,
    resumed_up: f64,
    resumed_down: f64,
) -> LegState {
    let candidates = [
        (resumed_up, LegState::ResumedUp),
        (resumed_down, LegState::ResumedDown),
        (turn_up, LegState::TurnUp),
        (turn_down, LegState::TurnDown),
        (pause, LegState::Pause),
        (exhaustion * rise, LegState::RiseExhaustion),
        (exhaustion * fall, LegState::FallExhaustion),
        (
            rise,
            if rise > 0.7 {
                LegState::RisingImpulse
            } else {
                LegState::MatureRise
            },
        ),
        (
            fall,
            if fall > 0.7 {
                LegState::FallingImpulse
            } else {
                LegState::MatureFall
            },
        ),
    ];
    candidates
        .into_iter()
        .max_by(|left, right| left.0.total_cmp(&right.0))
        .map(|(_, state)| state)
        .unwrap_or(LegState::Unknown)
}

fn dec(value: f64) -> Decimal {
    Decimal::from_f64(value).unwrap_or(Decimal::ZERO)
}
