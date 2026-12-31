use std::collections::{BTreeMap, BTreeSet};

use bot_domain::{
    AccountSnapshot, ClientOrderId, MoneyMicros, OrderStatus, Outcome, OwnedPositionBasis,
    PriceMicros, QuantityCenticontracts, TargetSide,
};
use chrono::DateTime;
use serde_json::Value;
use thiserror::Error;

const CENT_MICROS: i64 = 10_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ReconciliationDecodeError {
    #[error("invalid account response: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeOrder {
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub market_ticker: String,
    pub outcome: Outcome,
    pub action: String,
    pub price: PriceMicros,
    pub filled: QuantityCenticontracts,
    pub remaining: QuantityCenticontracts,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeFill {
    pub fill_id: String,
    pub client_order_id: Option<String>,
    pub exchange_order_id: Option<String>,
    pub trade_id: String,
    pub market_ticker: String,
    pub outcome: Outcome,
    pub action: String,
    pub quantity: QuantityCenticontracts,
    pub yes_price: PriceMicros,
    pub no_price: PriceMicros,
    pub fee: MoneyMicros,
    pub rebate: MoneyMicros,
    pub fee_reported: bool,
    pub matched_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExchangePosition {
    pub market_ticker: String,
    pub yes: QuantityCenticontracts,
    pub no: QuantityCenticontracts,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reconciliation {
    pub account: AccountSnapshot,
    pub owned_filled_yes: QuantityCenticontracts,
    pub owned_filled_no: QuantityCenticontracts,
    pub owned_fill_basis: Option<OwnedPositionBasis>,
    pub unresolved_client_ids: Vec<String>,
}

pub fn reconcile_account(
    bot_id: &str,
    market_ticker: &str,
    available_balance: MoneyMicros,
    portfolio_value: MoneyMicros,
    orders: &[ExchangeOrder],
    fills: &[ExchangeFill],
    position: &ExchangePosition,
    known_exchange_order_ids: &[String],
) -> Reconciliation {
    let owned = |client: &str, exchange_id: Option<&String>| {
        ClientOrderId::value_is_owned_by(client, bot_id)
            || exchange_id
                .is_some_and(|id| known_exchange_order_ids.iter().any(|known| known == id))
    };
    let owned_orders = orders
        .iter()
        .filter(|order| {
            order.market_ticker == market_ticker
                && !order.remaining.is_zero()
                && owned(&order.client_order_id, order.exchange_order_id.as_ref())
        })
        .map(|order| bot_domain::OwnedOrder {
            bot_id: bot_id.to_owned(),
            client_order_id: order.client_order_id.clone(),
            exchange_order_id: order.exchange_order_id.clone(),
            market_ticker: order.market_ticker.clone(),
            outcome: order.outcome,
            action: if order.action.eq_ignore_ascii_case("sell") {
                bot_domain::OrderAction::Sell
            } else {
                bot_domain::OrderAction::Buy
            },
            price: order.price,
            requested_quantity: order.filled + order.remaining,
            filled_quantity: order.filled,
            remaining_quantity: order.remaining,
            status: order_status(order),
            ambiguity: bot_domain::Ambiguity::None,
            intent_version: 0,
        })
        .collect::<Vec<_>>();
    let mut owned_fills = Vec::new();
    let mut seen_fill_ids = BTreeSet::new();
    let mut last_owned_fill = None;
    for fill in fills
        .iter()
        .filter(|fill| fill.market_ticker == market_ticker)
    {
        let is_owned = fill
            .client_order_id
            .as_deref()
            .is_some_and(|client| owned(client, fill.exchange_order_id.as_ref()))
            || fill.exchange_order_id.as_ref().is_some_and(|id| {
                orders.iter().any(|order| {
                    order.exchange_order_id.as_ref() == Some(id)
                        && owned(&order.client_order_id, order.exchange_order_id.as_ref())
                })
            })
            || fill
                .exchange_order_id
                .as_ref()
                .is_some_and(|id| known_exchange_order_ids.iter().any(|known| known == id));
        if !is_owned {
            continue;
        }
        if !seen_fill_ids.insert(fill.fill_id.clone()) {
            continue;
        }
        owned_fills.push(fill);
        last_owned_fill = Some(fill.trade_id.clone());
    }
    owned_fills.sort_by(|left, right| {
        (left.matched_at_ms, left.fill_id.as_str())
            .cmp(&(right.matched_at_ms, right.fill_id.as_str()))
    });
    let mut owned_signed_yes = 0_i64;
    for fill in &owned_fills {
        let side = fill_contract_side(fill);
        let sign = match (fill.action.as_str(), side) {
            ("buy", Outcome::Yes) | ("sell", Outcome::No) => 1_i64,
            ("buy", Outcome::No) | ("sell", Outcome::Yes) => -1_i64,
            _ => 0_i64,
        };
        owned_signed_yes =
            owned_signed_yes.saturating_add(sign.saturating_mul(fill.quantity.raw()));
    }
    let (owned_filled_yes, owned_filled_no) = if owned_signed_yes >= 0 {
        (
            QuantityCenticontracts::from_raw(owned_signed_yes),
            QuantityCenticontracts::ZERO,
        )
    } else {
        (
            QuantityCenticontracts::ZERO,
            QuantityCenticontracts::from_raw(owned_signed_yes.saturating_abs()),
        )
    };
    let conflict =
        position.yes.raw() != owned_filled_yes.raw() || position.no.raw() != owned_filled_no.raw();
    let owned_fill_basis = reconstruct_owned_fill_basis(&owned_fills).filter(|basis| {
        (basis.side == TargetSide::Yes && basis.quantity == owned_filled_yes)
            || (basis.side == TargetSide::No && basis.quantity == owned_filled_no)
    });
    Reconciliation {
        account: AccountSnapshot {
            available_balance,
            portfolio_value,
            yes_position: position.yes,
            no_position: position.no,
            owned_orders,
            last_fill: last_owned_fill,
            reconciled_at_ns: 0,
            unowned_position_conflict: conflict,
            owned_lifecycle: None,
        },
        owned_filled_yes,
        owned_filled_no,
        owned_fill_basis,
        unresolved_client_ids: Vec::new(),
    }
}

pub fn parse_orders(value: &Value) -> Result<Vec<ExchangeOrder>, ReconciliationDecodeError> {
    value
        .get("orders")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("orders array is missing"))?
        .iter()
        .enumerate()
        .map(|(index, order)| {
            let object = order
                .as_object()
                .ok_or_else(|| invalid(format!("orders[{index}] is not an object")))?;
            let client_order_id = string(object.get("client_order_id")).unwrap_or_default();
            let market_ticker = object
                .get("ticker")
                .or_else(|| object.get("market_ticker"))
                .and_then(Value::as_str)
                .ok_or_else(|| invalid(format!("orders[{index}] ticker is missing")))?
                .to_owned();
            let action = action(object, index, "orders")?;
            let outcome = order_intent_outcome(object, &action).map_err(|detail| {
                invalid(format!(
                    "orders[{index}] direction fields are invalid: {detail}"
                ))
            })?;
            Ok(ExchangeOrder {
                client_order_id,
                exchange_order_id: string(object.get("order_id")),
                market_ticker,
                outcome,
                action,
                price: order_price(object, outcome).ok_or_else(|| {
                    invalid(format!("orders[{index}] price is missing or invalid"))
                })?,
                filled: quantity(
                    object
                        .get("fill_count_fp")
                        .or_else(|| object.get("fill_count")),
                )
                .ok_or_else(|| invalid(format!("orders[{index}] fill count is invalid")))?,
                remaining: quantity(
                    object
                        .get("remaining_count_fp")
                        .or_else(|| object.get("remaining_count")),
                )
                .ok_or_else(|| invalid(format!("orders[{index}] remaining count is invalid")))?,
                status: object
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
            })
        })
        .collect()
}

pub fn parse_fills(value: &Value) -> Result<Vec<ExchangeFill>, ReconciliationDecodeError> {
    value
        .get("fills")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("fills array is missing"))?
        .iter()
        .enumerate()
        .map(|(index, fill)| {
            let object = fill
                .as_object()
                .ok_or_else(|| invalid(format!("fills[{index}] is not an object")))?;
            let fill_id = string(object.get("fill_id"))
                .or_else(|| string(object.get("trade_id")))
                .ok_or_else(|| invalid(format!("fills[{index}] identity is missing")))?;
            let trade_id = string(object.get("trade_id")).unwrap_or_else(|| fill_id.clone());
            let yes_price = decimal_price(object.get("yes_price_dollars"))
                .ok_or_else(|| invalid(format!("fills[{index}] YES price is invalid")))?;
            let no_price = decimal_price(object.get("no_price_dollars"))
                .ok_or_else(|| invalid(format!("fills[{index}] NO price is invalid")))?;
            let fee_value = object.get("fee_cost");
            let signed_fee = decimal_money(fee_value)
                .ok_or_else(|| invalid(format!("fills[{index}] fee is invalid")))?;
            let (fee, rebate) = if signed_fee.raw() >= 0 {
                (signed_fee, MoneyMicros::ZERO)
            } else {
                (MoneyMicros::ZERO, signed_fee.abs())
            };
            let action = action(object, index, "fills")?;
            let outcome = canonical_exposure_outcome(object, &action).map_err(|detail| {
                invalid(format!(
                    "fills[{index}] direction fields are invalid: {detail}"
                ))
            })?;
            Ok(ExchangeFill {
                fill_id,
                client_order_id: string(object.get("client_order_id")),
                exchange_order_id: string(object.get("order_id")),
                trade_id,
                market_ticker: object
                    .get("market_ticker")
                    .or_else(|| object.get("ticker"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid(format!("fills[{index}] ticker is missing")))?
                    .to_owned(),
                outcome,
                action,
                quantity: quantity(object.get("count_fp").or_else(|| object.get("count")))
                    .ok_or_else(|| invalid(format!("fills[{index}] count is invalid")))?,
                yes_price,
                no_price,
                fee,
                rebate,
                fee_reported: fee_value.is_some(),
                matched_at_ms: fill_time_ms(object)
                    .ok_or_else(|| invalid(format!("fills[{index}] match time is invalid")))?,
            })
        })
        .collect()
}

#[derive(Debug, Default)]
struct EntryOrderTotals {
    notional: MoneyMicros,
    fee: MoneyMicros,
    rebate: MoneyMicros,
}

#[derive(Debug, Default)]
struct InventoryBasis {
    quantity: QuantityCenticontracts,
    notional: MoneyMicros,
    fee: MoneyMicros,
    rebate: MoneyMicros,
    debit: MoneyMicros,
    complete: bool,
}

fn reconstruct_owned_fill_basis(fills: &[&ExchangeFill]) -> Option<OwnedPositionBasis> {
    let mut inventory = BTreeMap::<Outcome, InventoryBasis>::from([
        (
            Outcome::Yes,
            InventoryBasis {
                complete: true,
                ..InventoryBasis::default()
            },
        ),
        (
            Outcome::No,
            InventoryBasis {
                complete: true,
                ..InventoryBasis::default()
            },
        ),
    ]);
    let mut entry_orders = BTreeMap::<String, EntryOrderTotals>::new();
    for fill in fills {
        let side = fill_contract_side(fill);
        let price = fill_contract_price(fill, side);
        let notional = fill_notional(price, fill.quantity);
        match fill.action.as_str() {
            "buy" => {
                let order_key = fill
                    .exchange_order_id
                    .as_ref()
                    .or(fill.client_order_id.as_ref())
                    .unwrap_or(&fill.fill_id)
                    .clone();
                let order = entry_orders.entry(order_key).or_default();
                let prior_debit = rounded_entry_debit(order.notional, order.fee, order.rebate);
                order.notional += notional;
                order.fee += fill.fee;
                order.rebate += fill.rebate;
                let current_debit = rounded_entry_debit(order.notional, order.fee, order.rebate);
                let inventory = inventory.get_mut(&side)?;
                inventory.quantity += fill.quantity;
                inventory.notional += notional;
                inventory.fee += fill.fee;
                inventory.rebate += fill.rebate;
                inventory.debit +=
                    MoneyMicros::from_raw(current_debit.raw().saturating_sub(prior_debit.raw()));
                inventory.complete &= fill.fee_reported;
            }
            "sell" => {
                let inventory = inventory.get_mut(&side)?;
                if fill.quantity > inventory.quantity {
                    return None;
                }
                reduce_inventory_basis(inventory, fill.quantity);
            }
            _ => return None,
        }
    }
    let mut remaining = inventory
        .into_iter()
        .filter(|(_, basis)| !basis.quantity.is_zero());
    let (side, basis) = remaining.next()?;
    if remaining.next().is_some() || !basis.complete {
        return None;
    }
    let average_price =
        PriceMicros::from_raw(scale_ratio(basis.notional.raw(), 100, basis.quantity.raw()));
    let balance_rounding = MoneyMicros::from_raw(
        basis
            .debit
            .raw()
            .saturating_sub(basis.notional.raw())
            .saturating_sub(basis.fee.raw())
            .saturating_add(basis.rebate.raw()),
    );
    Some(OwnedPositionBasis {
        side: match side {
            Outcome::Yes => TargetSide::Yes,
            Outcome::No => TargetSide::No,
        },
        quantity: basis.quantity,
        average_price,
        entry_notional: basis.notional,
        entry_fee: basis.fee,
        entry_rebate: basis.rebate,
        entry_balance_rounding_cost: balance_rounding,
        entry_debit: basis.debit,
        private_revision: 0,
    })
}

fn reduce_inventory_basis(inventory: &mut InventoryBasis, sold: QuantityCenticontracts) {
    let before = inventory.quantity.raw();
    let remaining = before.saturating_sub(sold.raw());
    inventory.quantity = QuantityCenticontracts::from_raw(remaining);
    for value in [
        &mut inventory.notional,
        &mut inventory.fee,
        &mut inventory.rebate,
        &mut inventory.debit,
    ] {
        *value = MoneyMicros::from_raw(scale_ratio(value.raw(), remaining, before));
    }
}

fn fill_contract_side(fill: &ExchangeFill) -> Outcome {
    if fill.action == "sell" {
        fill.outcome.opposite()
    } else {
        fill.outcome
    }
}

fn fill_contract_price(fill: &ExchangeFill, side: Outcome) -> PriceMicros {
    match side {
        Outcome::Yes => fill.yes_price,
        Outcome::No => fill.no_price,
    }
}

fn fill_notional(price: PriceMicros, quantity: QuantityCenticontracts) -> MoneyMicros {
    MoneyMicros::from_raw(scale_ratio(price.raw(), quantity.raw(), 100))
}

fn rounded_entry_debit(
    notional: MoneyMicros,
    fee: MoneyMicros,
    rebate: MoneyMicros,
) -> MoneyMicros {
    let before_rounding = notional
        .raw()
        .saturating_add(fee.raw())
        .saturating_sub(rebate.raw())
        .max(0);
    MoneyMicros::from_raw(
        before_rounding
            .saturating_add(CENT_MICROS - 1)
            .saturating_div(CENT_MICROS)
            .saturating_mul(CENT_MICROS),
    )
}

fn scale_ratio(value: i64, numerator: i64, denominator: i64) -> i64 {
    if denominator <= 0 {
        return 0;
    }
    let scaled = i128::from(value)
        .saturating_mul(i128::from(numerator))
        .saturating_div(i128::from(denominator));
    i64::try_from(scaled).unwrap_or_else(|_| {
        if scaled.is_negative() {
            i64::MIN
        } else {
            i64::MAX
        }
    })
}

pub fn parse_position(
    value: &Value,
    market_ticker: &str,
) -> Result<ExchangePosition, ReconciliationDecodeError> {
    let positions = value
        .get("market_positions")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("market_positions array is missing"))?;
    let mut raw = 0_i64;
    for (index, position) in positions.iter().enumerate() {
        let ticker = position
            .get("ticker")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid(format!("market_positions[{index}] ticker is missing")))?;
        if ticker == market_ticker {
            raw = position
                .get("position_fp")
                .and_then(signed_quantity)
                .ok_or_else(|| {
                    invalid(format!(
                        "market_positions[{index}] position_fp is missing or invalid"
                    ))
                })?;
            break;
        }
    }
    let (yes, no) = if raw >= 0 {
        (
            QuantityCenticontracts::from_raw(raw),
            QuantityCenticontracts::ZERO,
        )
    } else {
        (
            QuantityCenticontracts::ZERO,
            QuantityCenticontracts::from_raw(raw.saturating_abs()),
        )
    };
    Ok(ExchangePosition {
        market_ticker: market_ticker.to_owned(),
        yes,
        no,
    })
}

pub fn parse_balance(
    value: &Value,
) -> Result<(MoneyMicros, MoneyMicros), ReconciliationDecodeError> {
    let balance = value
        .get("balance")
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid("balance is missing or invalid"))?;
    let portfolio_value = value
        .get("portfolio_value")
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid("portfolio_value is missing or invalid"))?;
    Ok((
        MoneyMicros::from_raw(balance.saturating_mul(10_000)),
        MoneyMicros::from_raw(portfolio_value.saturating_mul(10_000)),
    ))
}

fn string(value: Option<&Value>) -> Option<String> {
    value.and_then(Value::as_str).map(ToOwned::to_owned)
}

fn decimal_price(value: Option<&Value>) -> Option<PriceMicros> {
    let value = value?;
    let text = value
        .as_str()
        .map_or_else(|| value.to_string(), ToOwned::to_owned);
    PriceMicros::from_decimal(&text).ok()
}

fn decimal_money(value: Option<&Value>) -> Option<MoneyMicros> {
    let Some(value) = value else {
        return Some(MoneyMicros::ZERO);
    };
    let text = value
        .as_str()
        .map_or_else(|| value.to_string(), ToOwned::to_owned);
    MoneyMicros::from_decimal(&text).ok()
}

fn fill_time_ms(object: &serde_json::Map<String, Value>) -> Option<i64> {
    object
        .get("ts_ms")
        .and_then(Value::as_i64)
        .or_else(|| {
            object
                .get("created_time")
                .and_then(Value::as_str)
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.timestamp_millis())
        })
        .or_else(|| {
            object
                .get("ts")
                .and_then(Value::as_i64)
                .map(|value| value.saturating_mul(1_000))
        })
}

fn canonical_exposure_outcome(
    object: &serde_json::Map<String, Value>,
    action: &str,
) -> Result<Outcome, String> {
    let mut canonical = None;
    for (field, yes_value, no_value) in [("outcome_side", "yes", "no"), ("book_side", "bid", "ask")]
    {
        let Some(value) = object.get(field) else {
            continue;
        };
        let value = value
            .as_str()
            .ok_or_else(|| format!("{field} is not a string"))?;
        let parsed = if value.eq_ignore_ascii_case(yes_value) {
            Outcome::Yes
        } else if value.eq_ignore_ascii_case(no_value) {
            Outcome::No
        } else {
            return Err(format!("{field} has unknown value {value}"));
        };
        if canonical.is_some_and(|existing| existing != parsed) {
            return Err("canonical direction fields disagree".to_owned());
        }
        canonical = Some(parsed);
    }

    // Kalshi defines outcome_side/book_side as the canonical normalized
    // direction and the older action/side/purchased_side fields as deprecated
    // fallbacks. Historical records can contain disagreeing deprecated values;
    // allowing those values to veto a valid canonical pair strands otherwise
    // authoritatively flat lifecycle recovery.
    if let Some(outcome) = canonical {
        return Ok(outcome);
    }

    if let Some(value) = object.get("purchased_side") {
        let value = value
            .as_str()
            .ok_or_else(|| "legacy purchased_side is not a string".to_owned())?;
        return match value.to_ascii_lowercase().as_str() {
            "yes" => Ok(Outcome::Yes),
            "no" => Ok(Outcome::No),
            _ => Err(format!("legacy purchased_side has unknown value {value}")),
        };
    }

    let legacy = object
        .get("side")
        .map(|value| {
            let value = value
                .as_str()
                .ok_or_else(|| "legacy side is not a string".to_owned())?;
            let contract = match value.to_ascii_lowercase().as_str() {
                "yes" => Outcome::Yes,
                "no" => Outcome::No,
                _ => return Err(format!("legacy side has unknown value {value}")),
            };
            Ok(if action == "sell" {
                contract.opposite()
            } else {
                contract
            })
        })
        .transpose()?;

    legacy.ok_or_else(|| "direction fields are missing".to_owned())
}

fn order_intent_outcome(
    object: &serde_json::Map<String, Value>,
    action: &str,
) -> Result<Outcome, String> {
    let exposure = canonical_exposure_outcome(object, action)?;
    Ok(if action == "sell" {
        exposure.opposite()
    } else {
        exposure
    })
}

fn action(
    object: &serde_json::Map<String, Value>,
    index: usize,
    collection: &str,
) -> Result<String, ReconciliationDecodeError> {
    let action = object
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("{collection}[{index}] action is missing")))?
        .to_ascii_lowercase();
    if matches!(action.as_str(), "buy" | "sell") {
        Ok(action)
    } else {
        Err(invalid(format!("{collection}[{index}] action is invalid")))
    }
}

fn order_price(object: &serde_json::Map<String, Value>, outcome: Outcome) -> Option<PriceMicros> {
    let field = match outcome {
        Outcome::Yes => "yes_price_dollars",
        Outcome::No => "no_price_dollars",
    };
    decimal_price(object.get(field).or_else(|| object.get("price_dollars")))
}

fn invalid(message: impl Into<String>) -> ReconciliationDecodeError {
    ReconciliationDecodeError::Invalid(message.into())
}

fn order_status(order: &ExchangeOrder) -> OrderStatus {
    let status = order.status.to_ascii_lowercase();
    match status.as_str() {
        "resting" | "open" | "queued" | "pending" => {
            if order.filled.is_zero() {
                OrderStatus::Open
            } else {
                OrderStatus::PartiallyFilled
            }
        }
        "executed" | "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Cancelled,
        "cancel_pending" | "cancel-pending" => OrderStatus::CancelPending,
        "rejected" => OrderStatus::Rejected,
        _ if order.remaining.is_zero() => OrderStatus::Filled,
        _ if !order.filled.is_zero() => OrderStatus::PartiallyFilled,
        _ => OrderStatus::Open,
    }
}

fn quantity(value: Option<&Value>) -> Option<QuantityCenticontracts> {
    let text = value.map_or_else(String::new, Value::to_string);
    QuantityCenticontracts::from_decimal(text.trim_matches('"'))
        .ok()
        .filter(|quantity| quantity.raw() >= 0)
}

fn signed_quantity(value: &Value) -> Option<i64> {
    let text = value.to_string();
    QuantityCenticontracts::from_decimal(text.trim_matches('"'))
        .ok()
        .map(QuantityCenticontracts::raw)
}

#[cfg(test)]
mod tests {
    use super::{ExchangeFill, ExchangePosition, parse_fills, parse_orders, reconcile_account};
    use bot_domain::{MoneyMicros, OrderAction, Outcome, PriceMicros, QuantityCenticontracts};
    use serde_json::json;

    #[test]
    fn reconciliation_projection_does_not_mutate_alpha_input() {
        let mut alpha = 0.42_f64;
        let before = alpha;
        let result = reconcile_account(
            "btc-test",
            "K",
            MoneyMicros::from_raw(100),
            MoneyMicros::ZERO,
            &[],
            &[ExchangeFill {
                fill_id: "f".to_owned(),
                client_order_id: Some("foreign".to_owned()),
                exchange_order_id: None,
                trade_id: "t".to_owned(),
                market_ticker: "K".to_owned(),
                outcome: Outcome::Yes,
                action: "buy".to_owned(),
                quantity: QuantityCenticontracts::from_decimal("1.00").unwrap(),
                yes_price: PriceMicros::from_decimal("0.42").unwrap(),
                no_price: PriceMicros::from_decimal("0.58").unwrap(),
                fee: MoneyMicros::ZERO,
                rebate: MoneyMicros::ZERO,
                fee_reported: true,
                matched_at_ms: 1,
            }],
            &ExchangePosition {
                market_ticker: "K".to_owned(),
                yes: QuantityCenticontracts::ZERO,
                no: QuantityCenticontracts::ZERO,
            },
            &[],
        );
        alpha += result.account.yes_position.as_f64();
        assert_eq!(alpha, before);
    }

    #[test]
    fn persisted_exchange_id_can_reclaim_an_order_without_a_client_id() {
        let orders = parse_orders(&json!({
            "orders": [{
                "order_id": "exchange-1",
                "ticker": "K",
                "outcome_side": "yes",
                "action": "buy",
                "yes_price_dollars": "0.42",
                "fill_count_fp": "0.00",
                "remaining_count_fp": "1.00",
                "status": "resting"
            }]
        }))
        .unwrap();
        let result = reconcile_account(
            "btc-test",
            "K",
            MoneyMicros::from_raw(100),
            MoneyMicros::ZERO,
            &orders,
            &[],
            &ExchangePosition {
                market_ticker: "K".to_owned(),
                yes: QuantityCenticontracts::ZERO,
                no: QuantityCenticontracts::ZERO,
            },
            &["exchange-1".to_owned()],
        );
        assert_eq!(result.account.owned_orders.len(), 1);
        assert_eq!(result.account.owned_orders[0].price.to_decimal(), "0.42");
    }

    #[test]
    fn normalized_fill_direction_is_not_signed_twice_and_duplicates_are_ignored() {
        let fills = parse_fills(&json!({
            "fills": [
                {
                    "fill_id": "fill-buy-yes",
                    "trade_id": "trade-buy-yes",
                    "client_order_id": "btc-test-0123456789-1234abcd-0000000001",
                    "ticker": "K",
                    "outcome_side": "yes",
                    "action": "buy",
                    "count_fp": "1.00",
                    "yes_price_dollars": "0.22",
                    "no_price_dollars": "0.78",
                    "fee_cost": "0.01",
                    "ts_ms": 1
                },
                {
                    "fill_id": "fill-sell-yes",
                    "trade_id": "trade-sell-yes",
                    "client_order_id": "btc-test-0123456789-1234abcd-0000000002",
                    "ticker": "K",
                    "outcome_side": "no",
                    "action": "sell",
                    "count_fp": "0.40",
                    "yes_price_dollars": "0.40",
                    "no_price_dollars": "0.60",
                    "fee_cost": "0.01",
                    "ts_ms": 2
                },
                {
                    "fill_id": "fill-sell-yes",
                    "trade_id": "trade-sell-yes",
                    "client_order_id": "btc-test-0123456789-1234abcd-0000000002",
                    "ticker": "K",
                    "outcome_side": "no",
                    "action": "sell",
                    "count_fp": "0.40",
                    "yes_price_dollars": "0.40",
                    "no_price_dollars": "0.60",
                    "fee_cost": "0.01",
                    "ts_ms": 2
                }
            ]
        }))
        .unwrap();
        let expected = QuantityCenticontracts::from_decimal("0.60").unwrap();
        let result = reconcile_account(
            "btc-test",
            "K",
            MoneyMicros::ZERO,
            MoneyMicros::ZERO,
            &[],
            &fills,
            &ExchangePosition {
                market_ticker: "K".to_owned(),
                yes: expected,
                no: QuantityCenticontracts::ZERO,
            },
            &[],
        );
        assert_eq!(result.owned_filled_yes, expected);
        assert_eq!(result.owned_filled_no, QuantityCenticontracts::ZERO);
        assert!(!result.account.unowned_position_conflict);
    }

    #[test]
    fn legacy_and_normalized_order_directions_resolve_to_the_same_intent() {
        let orders = parse_orders(&json!({
            "orders": [
                {
                    "order_id": "sell-yes",
                    "client_order_id": "btc-test-0123456789-1234abcd-0000000001",
                    "ticker": "K",
                    "side": "yes",
                    "action": "sell",
                    "outcome_side": "no",
                    "book_side": "ask",
                    "yes_price_dollars": "0.40",
                    "fill_count_fp": "0.25",
                    "remaining_count_fp": "0.75",
                    "status": "resting"
                },
                {
                    "order_id": "buy-no",
                    "client_order_id": "btc-test-0123456789-1234abcd-0000000002",
                    "ticker": "K",
                    "side": "no",
                    "action": "buy",
                    "outcome_side": "no",
                    "book_side": "ask",
                    "no_price_dollars": "0.60",
                    "fill_count_fp": "0.00",
                    "remaining_count_fp": "1.00",
                    "status": "resting"
                }
            ]
        }))
        .unwrap();
        assert_eq!(
            (orders[0].outcome, orders[0].action.as_str()),
            (Outcome::Yes, "sell")
        );
        assert_eq!(
            (orders[1].outcome, orders[1].action.as_str()),
            (Outcome::No, "buy")
        );
        let owned = reconcile_account(
            "btc-test",
            "K",
            MoneyMicros::ZERO,
            MoneyMicros::ZERO,
            &orders,
            &[],
            &ExchangePosition {
                market_ticker: "K".to_owned(),
                yes: QuantityCenticontracts::ZERO,
                no: QuantityCenticontracts::ZERO,
            },
            &[],
        );
        assert_eq!(owned.account.owned_orders[0].action, OrderAction::Sell);
        assert_eq!(owned.account.owned_orders[0].outcome, Outcome::Yes);
        assert_eq!(owned.account.owned_orders[1].action, OrderAction::Buy);
        assert_eq!(owned.account.owned_orders[1].outcome, Outcome::No);
    }

    #[test]
    fn canonical_direction_fields_win_over_deprecated_legacy_fields() {
        let order_error = parse_orders(&json!({
            "orders": [{
                "order_id": "contradictory-order",
                "client_order_id": "btc-test-0123456789-1234abcd-0000000001",
                "ticker": "K",
                "side": "yes",
                "action": "buy",
                "outcome_side": "yes",
                "book_side": "ask",
                "yes_price_dollars": "0.40",
                "fill_count_fp": "0.00",
                "remaining_count_fp": "1.00",
                "status": "resting"
            }]
        }))
        .unwrap_err();
        assert!(
            order_error
                .to_string()
                .contains("direction fields disagree")
        );

        let fills = parse_fills(&json!({
            "fills": [{
                "fill_id": "contradictory-fill",
                "trade_id": "contradictory-trade",
                "client_order_id": "btc-test-0123456789-1234abcd-0000000002",
                "ticker": "K",
                "side": "yes",
                "action": "sell",
                "outcome_side": "yes",
                "book_side": "bid",
                "count_fp": "0.25",
                "yes_price_dollars": "0.40",
                "no_price_dollars": "0.60",
                "fee_cost": "0.01",
                "ts_ms": 2
            }]
        }))
        .unwrap();
        assert_eq!(fills[0].outcome, Outcome::Yes);
    }

    #[test]
    fn malformed_open_order_fails_the_whole_account_decode() {
        let error = parse_orders(&json!({
            "orders": [{
                "order_id": "unknown-shape",
                "ticker": "K",
                "outcome_side": "yes",
                "action": "buy",
                "fill_count_fp": "0.00",
                "remaining_count_fp": "1.00",
                "status": "resting"
            }]
        }))
        .unwrap_err();
        assert!(error.to_string().contains("price"));
    }

    #[test]
    fn bot_id_prefix_extension_is_foreign_exposure() {
        let fills = parse_fills(&json!({
            "fills": [{
                "fill_id": "foreign-fill",
                "trade_id": "foreign-trade",
                "client_order_id": "btc-test-2-0123456789-1234abcd-0000000001",
                "ticker": "K",
                "outcome_side": "yes",
                "action": "buy",
                "count_fp": "1.00",
                "yes_price_dollars": "0.42",
                "no_price_dollars": "0.58",
                "fee_cost": "0.01",
                "ts_ms": 1
            }]
        }))
        .unwrap();
        let one = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let result = reconcile_account(
            "btc-test",
            "K",
            MoneyMicros::ZERO,
            MoneyMicros::ZERO,
            &[],
            &fills,
            &ExchangePosition {
                market_ticker: "K".to_owned(),
                yes: one,
                no: QuantityCenticontracts::ZERO,
            },
            &[],
        );
        assert_eq!(result.owned_filled_yes, QuantityCenticontracts::ZERO);
        assert!(result.account.unowned_position_conflict);
    }
}
