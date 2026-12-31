use bot_domain::{MoneyMicros, PriceMicros, QuantityCenticontracts};
use serde_json::Value;
use thiserror::Error;

/// Current documented taker model used when a market does not publish a more
/// specific fee schedule. The exchange response remains authoritative; this
/// function is deliberately centralized so a schedule change has one owner.
pub const DEFAULT_TAKER_RATE_BPS: u128 = 700;
pub const DEFAULT_MAKER_RATE_BPS: u128 = 175;
pub const ONE_MULTIPLIER_MICROS: u128 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeeSchedule {
    pub taker_rate_bps: u128,
    pub multiplier_micros: u128,
}

impl Default for FeeSchedule {
    fn default() -> Self {
        Self {
            taker_rate_bps: DEFAULT_TAKER_RATE_BPS,
            multiplier_micros: ONE_MULTIPLIER_MICROS,
        }
    }
}

/// Venue fees split by the order's actual liquidity role. A zero-rate maker
/// schedule represents the exchange's ordinary `quadratic` event-contract
/// markets; `quadratic_with_maker_fees` installs the documented maker rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiquidityFeeSchedule {
    pub taker: FeeSchedule,
    pub maker: FeeSchedule,
}

impl Default for LiquidityFeeSchedule {
    fn default() -> Self {
        Self {
            taker: FeeSchedule::default(),
            maker: FeeSchedule {
                taker_rate_bps: 0,
                multiplier_micros: ONE_MULTIPLIER_MICROS,
            },
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FeeScheduleError {
    #[error("fee metadata is missing or malformed: {0}")]
    Metadata(String),
    #[error("unsupported fee type for event-contract strategy: {0}")]
    UnsupportedType(String),
}

pub fn fee_schedule_from_metadata(
    series_response: &Value,
    event_response: Option<&Value>,
) -> Result<FeeSchedule, FeeScheduleError> {
    Ok(liquidity_fee_schedule_from_metadata(series_response, event_response)?.taker)
}

pub fn liquidity_fee_schedule_from_metadata(
    series_response: &Value,
    event_response: Option<&Value>,
) -> Result<LiquidityFeeSchedule, FeeScheduleError> {
    let series = series_response.get("series").unwrap_or(series_response);
    let event = event_response.map(|value| value.get("event").unwrap_or(value));
    let fee_type = event
        .and_then(|value| value.get("fee_type_override"))
        .filter(|value| !value.is_null())
        .or_else(|| series.get("fee_type"))
        .and_then(Value::as_str)
        .ok_or_else(|| FeeScheduleError::Metadata("fee_type".to_owned()))?;
    if !matches!(fee_type, "quadratic" | "quadratic_with_maker_fees") {
        return Err(FeeScheduleError::UnsupportedType(fee_type.to_owned()));
    }
    let multiplier = event
        .and_then(|value| value.get("fee_multiplier_override"))
        .filter(|value| !value.is_null())
        .or_else(|| series.get("fee_multiplier"))
        .ok_or_else(|| FeeScheduleError::Metadata("fee_multiplier".to_owned()))?;
    let multiplier_text = multiplier
        .as_str()
        .map_or_else(|| multiplier.to_string(), ToOwned::to_owned);
    let multiplier_raw = MoneyMicros::from_decimal(&multiplier_text)
        .map_err(|_| FeeScheduleError::Metadata("fee_multiplier".to_owned()))?
        .raw();
    let multiplier_micros = u128::try_from(multiplier_raw)
        .map_err(|_| FeeScheduleError::Metadata("negative fee_multiplier".to_owned()))?;
    Ok(LiquidityFeeSchedule {
        taker: FeeSchedule {
            taker_rate_bps: DEFAULT_TAKER_RATE_BPS,
            multiplier_micros,
        },
        maker: FeeSchedule {
            taker_rate_bps: if fee_type == "quadratic_with_maker_fees" {
                DEFAULT_MAKER_RATE_BPS
            } else {
                0
            },
            multiplier_micros,
        },
    })
}

#[must_use]
pub fn estimate_taker_fee(
    price: PriceMicros,
    quantity: QuantityCenticontracts,
    schedule: FeeSchedule,
) -> MoneyMicros {
    let q = u128::try_from(quantity.raw().max(0)).unwrap_or(0);
    let p = u128::try_from(price.raw().clamp(0, 1_000_000)).unwrap_or(0);
    let complement = 1_000_000_u128.saturating_sub(p);
    let numerator = q
        .saturating_mul(p)
        .saturating_mul(complement)
        .saturating_mul(schedule.taker_rate_bps)
        .saturating_mul(schedule.multiplier_micros);
    let denominator = 100_u128
        .saturating_mul(1_000_000)
        .saturating_mul(10_000)
        .saturating_mul(ONE_MULTIPLIER_MICROS);
    let centicent_micros = 100_u128;
    let centicents = numerator.saturating_add(
        denominator
            .saturating_mul(centicent_micros)
            .saturating_sub(1),
    ) / denominator.saturating_mul(centicent_micros);
    let rounded_up = centicents.saturating_mul(centicent_micros);
    MoneyMicros::from_raw(i64::try_from(rounded_up).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::{
        FeeSchedule, estimate_taker_fee, fee_schedule_from_metadata,
        liquidity_fee_schedule_from_metadata,
    };
    use bot_domain::{PriceMicros, QuantityCenticontracts};
    use serde_json::json;

    #[test]
    fn fee_is_nonnegative_and_exactly_monotone_in_quantity() {
        let price = PriceMicros::from_decimal("0.50").unwrap();
        let one = estimate_taker_fee(
            price,
            QuantityCenticontracts::from_decimal("1.00").unwrap(),
            FeeSchedule::default(),
        );
        let two = estimate_taker_fee(
            price,
            QuantityCenticontracts::from_decimal("2.00").unwrap(),
            FeeSchedule::default(),
        );
        assert!(one.raw() >= 0);
        assert!(two.raw() >= one.raw());
    }

    #[test]
    fn current_official_formula_and_fractional_examples_are_exact_goldens() {
        // July 7, 2026 schedule: ceil-centicent(0.07 * C * P * (1-P)).
        let one_at_half = estimate_taker_fee(
            PriceMicros::from_decimal("0.50").unwrap(),
            QuantityCenticontracts::from_decimal("1.00").unwrap(),
            FeeSchedule::default(),
        );
        let hundred_at_half = estimate_taker_fee(
            PriceMicros::from_decimal("0.50").unwrap(),
            QuantityCenticontracts::from_decimal("100.00").unwrap(),
            FeeSchedule::default(),
        );
        let hundred_at_ten = estimate_taker_fee(
            PriceMicros::from_decimal("0.10").unwrap(),
            QuantityCenticontracts::from_decimal("100.00").unwrap(),
            FeeSchedule::default(),
        );
        assert_eq!(one_at_half.to_decimal(), "0.0175");
        assert_eq!(hundred_at_half.to_decimal(), "1.75");
        assert_eq!(hundred_at_ten.to_decimal(), "0.63");

        // The official fee-rounding guide's combined fractional/subpenny case.
        let fee = estimate_taker_fee(
            PriceMicros::from_decimal("0.3301").unwrap(),
            QuantityCenticontracts::from_decimal("0.03").unwrap(),
            FeeSchedule::default(),
        );
        assert_eq!(fee.to_decimal(), "0.0005");

        // The same current schedule applied to a 0.30-lot at $0.50.
        let fee = estimate_taker_fee(
            PriceMicros::from_decimal("0.50").unwrap(),
            QuantityCenticontracts::from_decimal("0.30").unwrap(),
            FeeSchedule::default(),
        );
        assert_eq!(fee.to_decimal(), "0.0053");
    }

    #[test]
    fn series_and_event_fee_multipliers_are_exact_and_fail_closed() {
        let series = json!({"series":{"fee_type":"quadratic","fee_multiplier":1}});
        let event =
            json!({"event":{"fee_type_override":"quadratic","fee_multiplier_override":0.5}});
        let schedule = fee_schedule_from_metadata(&series, Some(&event)).unwrap();
        assert_eq!(schedule.multiplier_micros, 500_000);
        let fee = estimate_taker_fee(
            PriceMicros::from_decimal("0.50").unwrap(),
            QuantityCenticontracts::from_decimal("1.00").unwrap(),
            schedule,
        );
        assert_eq!(fee.to_decimal(), "0.0088");

        let flat = json!({"series":{"fee_type":"flat","fee_multiplier":1}});
        assert!(fee_schedule_from_metadata(&flat, None).is_err());
    }

    #[test]
    fn selected_three_metadata_distinguishes_zero_fee_resting_orders_from_maker_fee_markets() {
        let ordinary = json!({
            "series": {"fee_type": "quadratic", "fee_multiplier": 1}
        });
        let with_maker = json!({
            "series": {"fee_type": "quadratic_with_maker_fees", "fee_multiplier": 1}
        });
        let quantity = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let price = PriceMicros::from_decimal("0.50").unwrap();

        let ordinary = liquidity_fee_schedule_from_metadata(&ordinary, None).unwrap();
        let with_maker = liquidity_fee_schedule_from_metadata(&with_maker, None).unwrap();

        assert_eq!(estimate_taker_fee(price, quantity, ordinary.maker).raw(), 0);
        assert_eq!(
            estimate_taker_fee(price, quantity, with_maker.maker).to_decimal(),
            "0.0044"
        );
        assert_eq!(
            estimate_taker_fee(price, quantity, with_maker.taker).to_decimal(),
            "0.0175"
        );
    }
}
