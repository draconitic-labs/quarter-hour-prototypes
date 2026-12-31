use bot_domain::{
    AllocationMode, AllocationSettings, MoneyMicros, PercentMicros, PriceMicros,
    QuantityCenticontracts, QuantityRounding,
};
use execution_owner::size_for_calibration;
use kalshi_runtime::FeeSchedule;
use serde_json::{Value, json};

#[derive(Clone, Copy)]
struct ReferenceCase {
    name: &'static str,
    outcome: &'static str,
    limit_price: &'static str,
    best_offer: &'static str,
    allocation_mode: AllocationMode,
    allocation_value: &'static str,
    available_funds: &'static str,
    fractional_enabled: bool,
    quantity_increment: &'static str,
    maximum_quantity: &'static str,
    rounding: QuantityRounding,
    fee_rate_bps: u128,
    fee_rate_text: &'static str,
    other_outcome_price: &'static str,
}

fn decimal_money(value: &str) -> MoneyMicros {
    MoneyMicros::from_decimal(value).expect("reference money")
}

fn render(case: ReferenceCase) -> Value {
    let available_funds = decimal_money(case.available_funds);
    let allocation = AllocationSettings {
        mode: case.allocation_mode,
        fixed_amount: if case.allocation_mode == AllocationMode::Fixed {
            decimal_money(case.allocation_value)
        } else {
            decimal_money("0.10")
        },
        percent: if case.allocation_mode == AllocationMode::Percent {
            PercentMicros::from_decimal(case.allocation_value).expect("reference percent")
        } else {
            PercentMicros::from_decimal("1").expect("reference percent")
        },
        rounding: case.rounding,
    };
    let target_allocation = allocation.effective_allocation(available_funds);
    let price = PriceMicros::from_decimal(case.limit_price).expect("reference price");
    let quantity_increment = QuantityCenticontracts::from_decimal(case.quantity_increment)
        .expect("reference quantity increment");
    let maximum_quantity = QuantityCenticontracts::from_decimal(case.maximum_quantity)
        .expect("reference maximum quantity");
    let result = size_for_calibration(
        target_allocation,
        available_funds,
        price,
        quantity_increment,
        maximum_quantity,
        FeeSchedule {
            taker_rate_bps: case.fee_rate_bps,
            multiplier_micros: 1_000_000,
        },
        case.rounding,
    );
    let pre_rounding_debit = result.estimated_notional + result.estimated_fee;
    let entry_balance_rounding_cost = result.estimated_debit - pre_rounding_debit;
    let mode = match case.allocation_mode {
        AllocationMode::Fixed => "fixed",
        AllocationMode::Percent => "percent",
    };
    let rounding = match case.rounding {
        QuantityRounding::Down => "down",
        QuantityRounding::Nearest => "nearest",
        QuantityRounding::Up => "up",
    };

    json!({
        "name": case.name,
        "input": {
            "outcome": case.outcome,
            "limit_price": case.limit_price,
            "best_offer": case.best_offer,
            "allocation_mode": mode,
            "allocation_value": case.allocation_value,
            "available_funds": case.available_funds,
            "fractional_trading_enabled": case.fractional_enabled,
            "quantity_increment": case.quantity_increment,
            "maximum_quantity": case.maximum_quantity,
            "rounding": rounding,
            "fee_rate": case.fee_rate_text,
            "fee_multiplier": "1",
            "other_outcome_price": case.other_outcome_price,
        },
        "rust": {
            "selected_sizing_price": price.to_decimal(),
            "target_allocation": result.target_allocation.to_decimal(),
            "executable_quantity": result.quantity.to_decimal(),
            "promoted_to_venue_minimum": result.promoted_to_venue_minimum,
            "quantity_increment": quantity_increment.to_decimal(),
            "notional": result.estimated_notional.to_decimal(),
            "calibration_delta": result.calibration_delta.to_decimal(),
            "allocation_overage": result.allocation_overage.to_decimal(),
            "fee": result.estimated_fee.to_decimal(),
            "pre_rounding_debit": pre_rounding_debit.to_decimal(),
            "entry_balance_rounding_cost": entry_balance_rounding_cost.to_decimal(),
            "total_debit": result.estimated_debit.to_decimal(),
            "minimum_executable_debit": result
                .minimum_executable_debit
                .map(MoneyMicros::to_decimal),
            "constrained_by_available_balance": result.constrained_by_available_balance,
            "constrained_by_capacity": result.constrained_by_capacity,
        }
    })
}

fn main() {
    let cases = [
        ReferenceCase {
            name: "YES fixed fractional resting maker nearest",
            outcome: "YES",
            limit_price: "0.20",
            best_offer: "0.21",
            allocation_mode: AllocationMode::Fixed,
            allocation_value: "0.10",
            available_funds: "10.00",
            fractional_enabled: true,
            quantity_increment: "0.01",
            maximum_quantity: "100.00",
            rounding: QuantityRounding::Nearest,
            fee_rate_bps: 0,
            fee_rate_text: "0",
            other_outcome_price: "0.80",
        },
        ReferenceCase {
            name: "NO fixed fractional crossing taker down",
            outcome: "NO",
            limit_price: "0.80",
            best_offer: "0.80",
            allocation_mode: AllocationMode::Fixed,
            allocation_value: "0.10",
            available_funds: "10.00",
            fractional_enabled: true,
            quantity_increment: "0.01",
            maximum_quantity: "100.00",
            rounding: QuantityRounding::Down,
            fee_rate_bps: 700,
            fee_rate_text: "0.07",
            other_outcome_price: "0.20",
        },
        ReferenceCase {
            name: "YES percent fractional crossing taker nearest",
            outcome: "YES",
            limit_price: "0.33",
            best_offer: "0.33",
            allocation_mode: AllocationMode::Percent,
            allocation_value: "2.5",
            available_funds: "12.34",
            fractional_enabled: true,
            quantity_increment: "0.01",
            maximum_quantity: "100.00",
            rounding: QuantityRounding::Nearest,
            fee_rate_bps: 700,
            fee_rate_text: "0.07",
            other_outcome_price: "0.67",
        },
        ReferenceCase {
            name: "NO whole-contract minimum promotion with overage",
            outcome: "NO",
            limit_price: "0.80",
            best_offer: "0.80",
            allocation_mode: AllocationMode::Fixed,
            allocation_value: "0.10",
            available_funds: "10.00",
            fractional_enabled: false,
            quantity_increment: "1.00",
            maximum_quantity: "100.00",
            rounding: QuantityRounding::Down,
            fee_rate_bps: 700,
            fee_rate_text: "0.07",
            other_outcome_price: "0.20",
        },
        ReferenceCase {
            name: "YES up-round constrained only by authoritative balance",
            outcome: "YES",
            limit_price: "0.80",
            best_offer: "0.80",
            allocation_mode: AllocationMode::Fixed,
            allocation_value: "0.10",
            available_funds: "0.10",
            fractional_enabled: true,
            quantity_increment: "0.01",
            maximum_quantity: "100.00",
            rounding: QuantityRounding::Up,
            fee_rate_bps: 700,
            fee_rate_text: "0.07",
            other_outcome_price: "0.20",
        },
        ReferenceCase {
            name: "NO resting maker constrained only by visible capacity",
            outcome: "NO",
            limit_price: "0.20",
            best_offer: "0.21",
            allocation_mode: AllocationMode::Fixed,
            allocation_value: "0.50",
            available_funds: "10.00",
            fractional_enabled: true,
            quantity_increment: "0.01",
            maximum_quantity: "0.30",
            rounding: QuantityRounding::Nearest,
            fee_rate_bps: 0,
            fee_rate_text: "0",
            other_outcome_price: "0.80",
        },
    ];
    let rendered = cases.into_iter().map(render).collect::<Vec<_>>();
    println!(
        "{}",
        serde_json::to_string_pretty(&rendered).expect("serialize reference cases")
    );
}
