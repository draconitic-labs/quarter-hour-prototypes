use bot_domain::{MoneyMicros, PriceMicros, QuantityCenticontracts, QuantityRounding};
use kalshi_runtime::{FeeSchedule, estimate_taker_fee};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SizingResult {
    pub target_allocation: MoneyMicros,
    pub quantity: QuantityCenticontracts,
    pub estimated_notional: MoneyMicros,
    pub estimated_fee: MoneyMicros,
    pub estimated_debit: MoneyMicros,
    pub minimum_executable_debit: Option<MoneyMicros>,
    pub calibration_delta: MoneyMicros,
    pub allocation_overage: MoneyMicros,
    pub promoted_to_venue_minimum: bool,
    pub constrained_by_available_balance: bool,
    pub constrained_by_capacity: bool,
}

/// Size a selected outcome at its selected limit price.
///
/// `target_allocation` is a calibration point, not a debit ceiling. Quantity is
/// rounded to the venue increment according to `rounding`; a positive target
/// that would round to zero is promoted to one venue increment when capacity
/// and actual available balance permit it. Visible capacity, the configured
/// maximum, and available balance remain hard execution constraints.
#[must_use]
pub fn size_for_calibration(
    target_allocation: MoneyMicros,
    available_balance: MoneyMicros,
    price: PriceMicros,
    quantity_step: QuantityCenticontracts,
    max_quantity: QuantityCenticontracts,
    fees: FeeSchedule,
    rounding: QuantityRounding,
) -> SizingResult {
    let step = quantity_step.raw();
    let maximum = max_quantity.raw().max(0);
    let capacity_units = if step > 0 { maximum / step } else { 0 };
    let minimum_executable_debit = (price.raw() > 0 && capacity_units > 0)
        .then(|| debit(price, QuantityCenticontracts::from_raw(step), fees));
    if target_allocation.raw() <= 0
        || available_balance.raw() <= 0
        || price.raw() <= 0
        || price.raw() >= PriceMicros::ONE.raw()
        || step <= 0
        || capacity_units <= 0
    {
        return empty_result(target_allocation, minimum_executable_debit);
    }

    let numerator = i128::from(target_allocation.raw()).saturating_mul(100);
    let denominator = i128::from(price.raw()).saturating_mul(i128::from(step));
    let floor_units = numerator / denominator;
    let remainder = numerator % denominator;
    let rounded_units = match rounding {
        QuantityRounding::Down => floor_units,
        QuantityRounding::Nearest => {
            floor_units.saturating_add(i128::from(remainder.saturating_mul(2) >= denominator))
        }
        QuantityRounding::Up => floor_units.saturating_add(i128::from(remainder > 0)),
    };
    let promoted_to_venue_minimum = rounded_units == 0;
    let requested_units = if promoted_to_venue_minimum {
        1
    } else {
        i64::try_from(rounded_units).unwrap_or(i64::MAX)
    };
    let selected_units = requested_units.min(capacity_units);
    let constrained_by_capacity = selected_units < requested_units;

    let affordable_units =
        maximum_affordable_units(available_balance, price, step, capacity_units, fees);
    let executable_units = selected_units.min(affordable_units);
    let constrained_by_available_balance = executable_units < selected_units;
    let quantity = QuantityCenticontracts::from_raw(executable_units.saturating_mul(step));
    let estimated_notional = notional(price, quantity);
    let estimated_fee = estimate_taker_fee(price, quantity, fees);
    let estimated_debit = entry_debit(estimated_notional, estimated_fee);
    let calibration_delta = estimated_notional - target_allocation;
    let allocation_overage = MoneyMicros::from_raw(calibration_delta.raw().max(0));
    SizingResult {
        target_allocation,
        quantity,
        estimated_notional,
        estimated_fee,
        estimated_debit,
        minimum_executable_debit,
        calibration_delta,
        allocation_overage,
        promoted_to_venue_minimum: promoted_to_venue_minimum && !quantity.is_zero(),
        constrained_by_available_balance,
        constrained_by_capacity,
    }
}

/// Compatibility entry point for older non-desktop strategy callers. It now
/// has calibration semantics and nearest-increment rounding; it no longer
/// enforces the requested amount as a debit ceiling.
#[must_use]
pub fn size_for_spend(
    preferred_funds: MoneyMicros,
    available_balance: MoneyMicros,
    price: PriceMicros,
    quantity_step: QuantityCenticontracts,
    max_quantity: QuantityCenticontracts,
    fees: FeeSchedule,
) -> SizingResult {
    size_for_calibration(
        preferred_funds,
        available_balance,
        price,
        quantity_step,
        max_quantity,
        fees,
        QuantityRounding::Nearest,
    )
}

fn maximum_affordable_units(
    available_balance: MoneyMicros,
    price: PriceMicros,
    step: i64,
    capacity_units: i64,
    fees: FeeSchedule,
) -> i64 {
    let mut low = 0_i64;
    let mut high = capacity_units.saturating_add(1);
    while low + 1 < high {
        let mid_units = i64::midpoint(low, high);
        let quantity = mid_units.saturating_mul(step);
        if debit(price, QuantityCenticontracts::from_raw(quantity), fees).raw()
            <= available_balance.raw()
        {
            low = mid_units;
        } else {
            high = mid_units;
        }
    }
    low
}

fn empty_result(
    target_allocation: MoneyMicros,
    minimum_executable_debit: Option<MoneyMicros>,
) -> SizingResult {
    SizingResult {
        target_allocation,
        quantity: QuantityCenticontracts::ZERO,
        estimated_notional: MoneyMicros::ZERO,
        estimated_fee: MoneyMicros::ZERO,
        estimated_debit: MoneyMicros::ZERO,
        minimum_executable_debit,
        calibration_delta: MoneyMicros::ZERO - target_allocation,
        allocation_overage: MoneyMicros::ZERO,
        promoted_to_venue_minimum: false,
        constrained_by_available_balance: false,
        constrained_by_capacity: false,
    }
}

#[must_use]
pub fn debit(
    price: PriceMicros,
    quantity: QuantityCenticontracts,
    fees: FeeSchedule,
) -> MoneyMicros {
    let notional = notional(price, quantity);
    entry_debit(notional, estimate_taker_fee(price, quantity, fees))
}

#[must_use]
pub fn notional(price: PriceMicros, quantity: QuantityCenticontracts) -> MoneyMicros {
    let raw =
        i128::from(quantity.raw().max(0)).saturating_mul(i128::from(price.raw().max(0))) / 100;
    MoneyMicros::from_raw(i64::try_from(raw).unwrap_or(i64::MAX))
}

/// Exact balance debit for one entry after the venue's whole-cent balance
/// rounding. Keeping this beside sizing gives strategy valuation and the
/// execution owner one rounding contract without relabeling it as a fee.
#[must_use]
pub fn entry_debit(notional: MoneyMicros, fee: MoneyMicros) -> MoneyMicros {
    let before_balance_rounding = notional + fee;
    let cent_micros = 10_000_i64;
    MoneyMicros::from_raw(
        before_balance_rounding
            .raw()
            .saturating_add(cent_micros - 1)
            / cent_micros
            * cent_micros,
    )
}

/// Exact loss when positive sale proceeds are posted to a whole-cent balance.
/// The exchange may rebate accumulated rounding across partial fills of one
/// order; this single-fill value is the executable lifecycle's conservative
/// order-level cost until authoritative fills report such a rebate.
#[must_use]
pub fn exit_balance_rounding_cost(notional: MoneyMicros, fee: MoneyMicros) -> MoneyMicros {
    let before_balance_rounding = notional - fee;
    let cent_micros = 10_000_i64;
    MoneyMicros::from_raw(before_balance_rounding.raw().max(0) % cent_micros)
}

#[cfg(test)]
mod tests {
    use super::{entry_debit, exit_balance_rounding_cost, size_for_calibration};
    use bot_domain::{MoneyMicros, PriceMicros, QuantityCenticontracts, QuantityRounding};
    use kalshi_runtime::FeeSchedule;

    #[test]
    fn selected_three_ten_cent_calibration_promotes_to_one_whole_contract_when_affordable() {
        let result = size_for_calibration(
            MoneyMicros::from_decimal("0.10").unwrap(),
            MoneyMicros::from_decimal("10").unwrap(),
            PriceMicros::from_decimal("0.50").unwrap(),
            QuantityCenticontracts::from_decimal("1.00").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
            FeeSchedule::default(),
            QuantityRounding::Nearest,
        );
        assert_eq!(result.quantity.to_decimal(), "1");
        assert!(result.promoted_to_venue_minimum);
        assert!(result.estimated_notional.raw() > result.target_allocation.raw());
        assert!(result.allocation_overage.raw() > 0);
    }

    #[test]
    fn selected_three_selected_side_fractional_quantity_uses_configured_nearest_rounding() {
        let result = size_for_calibration(
            MoneyMicros::from_decimal("0.10").unwrap(),
            MoneyMicros::from_decimal("10").unwrap(),
            PriceMicros::from_decimal("0.80").unwrap(),
            QuantityCenticontracts::from_decimal("0.01").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
            FeeSchedule::default(),
            QuantityRounding::Nearest,
        );
        assert_eq!(result.quantity.to_decimal(), "0.13");
        assert_eq!(result.estimated_notional.to_decimal(), "0.104");
        assert_eq!(result.allocation_overage.to_decimal(), "0.004");
    }

    #[test]
    fn selected_three_actual_available_balance_still_limits_calibrated_quantity() {
        let result = size_for_calibration(
            MoneyMicros::from_decimal("100").unwrap(),
            MoneyMicros::from_decimal("0.10").unwrap(),
            PriceMicros::from_decimal("0.50").unwrap(),
            QuantityCenticontracts::from_decimal("0.01").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
            FeeSchedule::default(),
            QuantityRounding::Nearest,
        );
        assert!(result.estimated_debit.raw() <= 100_000);
        assert!(result.constrained_by_available_balance);
    }

    #[test]
    fn debit_includes_exchange_whole_cent_balance_rounding() {
        let result = super::debit(
            PriceMicros::from_decimal("0.3301").unwrap(),
            QuantityCenticontracts::from_decimal("0.03").unwrap(),
            FeeSchedule::default(),
        );
        assert_eq!(result.to_decimal(), "0.02");
    }

    #[test]
    fn entry_debit_rounds_notional_plus_fee_without_hiding_the_fee() {
        let notional = MoneyMicros::from_decimal("0.0051").unwrap();
        let fee = MoneyMicros::from_decimal("0.0002").unwrap();
        assert_eq!(entry_debit(notional, fee).to_decimal(), "0.01");
        assert_eq!(fee.to_decimal(), "0.0002");
    }

    #[test]
    fn selected_three_exit_rounding_reports_the_unposted_fractional_sale_proceeds() {
        let notional = MoneyMicros::from_decimal("0.1037").unwrap();
        let fee = MoneyMicros::from_decimal("0.0005").unwrap();

        assert_eq!(
            exit_balance_rounding_cost(notional, fee).to_decimal(),
            "0.0032"
        );
    }
}
