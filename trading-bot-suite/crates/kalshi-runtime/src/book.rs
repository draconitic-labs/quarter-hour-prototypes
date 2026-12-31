use bot_domain::{ExecutableBook, Outcome, PriceMicros, QuantityCenticontracts, TradeAggressor};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KalshiBookSnapshot {
    pub ticker: String,
    pub sequence: u64,
    pub yes: Vec<(PriceMicros, QuantityCenticontracts)>,
    pub no: Vec<(PriceMicros, QuantityCenticontracts)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KalshiDelta {
    pub ticker: String,
    pub sequence: u64,
    pub outcome: Outcome,
    pub price: PriceMicros,
    pub quantity_delta: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KalshiTradePrint {
    pub ticker: String,
    pub sequence: Option<u64>,
    pub trade_id: String,
    pub outcome: Outcome,
    pub aggressor: TradeAggressor,
    pub price: PriceMicros,
    pub quantity: QuantityCenticontracts,
    pub source_time_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookApply {
    Applied,
    Duplicate,
    NeedsSnapshot { expected: u64, received: u64 },
}

#[derive(Debug, Error)]
pub enum BookError {
    #[error("book payload is not an object")]
    Object,
    #[error("book field is malformed: {0}")]
    Field(String),
    #[error("book value is not exact: {0}")]
    Exact(String),
    #[error("book mutation is invalid: {0}")]
    Mutation(String),
}

#[derive(Debug, Default, Clone)]
pub struct BookReconciler {
    pub ticker: Option<String>,
    pub book: ExecutableBook,
    pub next_sequence: Option<u64>,
    pub valid: bool,
}

impl BookReconciler {
    pub fn apply_snapshot(&mut self, snapshot: KalshiBookSnapshot) -> Result<BookApply, BookError> {
        let mut next = ExecutableBook::default();
        for (price, quantity) in snapshot.yes {
            next.set_bid(Outcome::Yes, price, quantity)
                .map_err(|error| BookError::Mutation(error.to_string()))?;
        }
        for (price, quantity) in snapshot.no {
            next.set_bid(Outcome::No, price, quantity)
                .map_err(|error| BookError::Mutation(error.to_string()))?;
        }
        self.ticker = Some(snapshot.ticker);
        self.book = next;
        self.next_sequence =
            (snapshot.sequence != 0).then_some(snapshot.sequence.saturating_add(1));
        self.valid = true;
        Ok(BookApply::Applied)
    }

    pub fn apply_delta(&mut self, delta: &KalshiDelta) -> Result<BookApply, BookError> {
        if self.ticker.as_deref() != Some(delta.ticker.as_str()) {
            self.valid = false;
            return Ok(BookApply::NeedsSnapshot {
                expected: self.next_sequence.unwrap_or(0),
                received: delta.sequence,
            });
        }
        let Some(expected) = self.next_sequence else {
            self.valid = false;
            return Ok(BookApply::NeedsSnapshot {
                expected: 0,
                received: delta.sequence,
            });
        };
        if delta.sequence < expected {
            return Ok(BookApply::Duplicate);
        }
        if delta.sequence > expected {
            self.valid = false;
            return Ok(BookApply::NeedsSnapshot {
                expected,
                received: delta.sequence,
            });
        }
        self.book
            .apply_bid_delta(delta.outcome, delta.price, delta.quantity_delta)
            .map_err(|error| BookError::Mutation(error.to_string()))?;
        self.next_sequence = Some(delta.sequence.saturating_add(1));
        self.valid = true;
        Ok(BookApply::Applied)
    }

    pub fn restore_after_gap(&mut self) {
        self.book = ExecutableBook::default();
        self.next_sequence = None;
        self.valid = false;
    }
}

pub fn parse_snapshot(value: &Value) -> Result<KalshiBookSnapshot, BookError> {
    parse_snapshot_with_fallback(value, None)
}

pub fn parse_snapshot_for_ticker(
    value: &Value,
    ticker: &str,
) -> Result<KalshiBookSnapshot, BookError> {
    parse_snapshot_with_fallback(value, Some(ticker))
}

fn parse_snapshot_with_fallback(
    value: &Value,
    fallback_ticker: Option<&str>,
) -> Result<KalshiBookSnapshot, BookError> {
    let object = value.as_object().ok_or(BookError::Object)?;
    let ticker = object
        .get("market_ticker")
        .or_else(|| object.get("ticker"))
        .and_then(Value::as_str)
        .or(fallback_ticker)
        .map(ToOwned::to_owned)
        .ok_or_else(|| BookError::Field("market_ticker".to_owned()))?;
    let sequence = match object.get("seq").or_else(|| object.get("sequence")) {
        Some(value) => integer_field(Some(value), "seq")?,
        None if fallback_ticker.is_some() => 0,
        None => return Err(BookError::Field("seq".to_owned())),
    };
    let payload = object.get("orderbook_fp").unwrap_or(value);
    let yes_value = payload
        .get("yes_dollars")
        .or_else(|| payload.get("yes_dollars_fp"));
    let no_value = payload
        .get("no_dollars")
        .or_else(|| payload.get("no_dollars_fp"));
    if yes_value.is_none() || no_value.is_none() {
        return Err(BookError::Field(
            "yes_dollars/no_dollars orderbook levels".to_owned(),
        ));
    }
    let yes = parse_levels(yes_value, "yes_dollars")?;
    let mut no = parse_levels(no_value, "no_dollars")?;
    if object
        .get("_use_yes_price")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        for (price, _) in &mut no {
            *price = price
                .complement()
                .ok_or_else(|| BookError::Exact("NO price is outside [0, 1]".to_owned()))?;
        }
    }
    Ok(KalshiBookSnapshot {
        ticker,
        sequence,
        yes,
        no,
    })
}

pub fn parse_delta(value: &Value) -> Result<KalshiDelta, BookError> {
    let object = value.as_object().ok_or(BookError::Object)?;
    let ticker = string_field(
        object.get("market_ticker").or_else(|| object.get("ticker")),
        "market_ticker",
    )?;
    let sequence = integer_field(object.get("seq").or_else(|| object.get("sequence")), "seq")?;
    let outcome = match string_field(object.get("side").or_else(|| object.get("outcome")), "side")?
        .as_str()
    {
        "yes" => Outcome::Yes,
        "no" => Outcome::No,
        other => return Err(BookError::Field(format!("unknown side {other}"))),
    };
    let mut price = decimal_field(
        object.get("price_dollars").or_else(|| object.get("price")),
        "price_dollars",
    )?;
    if outcome == Outcome::No
        && object
            .get("_use_yes_price")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    {
        price = price
            .complement()
            .ok_or_else(|| BookError::Exact("NO price is outside [0, 1]".to_owned()))?;
    }
    let delta = signed_decimal_field(
        object.get("delta_fp").or_else(|| object.get("delta")),
        "delta_fp",
    )?;
    Ok(KalshiDelta {
        ticker,
        sequence,
        outcome,
        price,
        quantity_delta: delta,
    })
}

/// Parse the public trade channel without deriving aggressor flow from a price
/// change. Kalshi reports the taker's outcome coordinate and whether that
/// outcome's bid or ask was taken; both are required to sign the print.
pub fn parse_trade(value: &Value) -> Result<KalshiTradePrint, BookError> {
    let object = value.as_object().ok_or(BookError::Object)?;
    let ticker = string_field(
        object.get("market_ticker").or_else(|| object.get("ticker")),
        "market_ticker",
    )?;
    let trade_id = string_field(object.get("trade_id"), "trade_id")?;
    let outcome = match string_field(
        object
            .get("taker_outcome_side")
            .or_else(|| object.get("taker_side")),
        "taker_outcome_side",
    )?
    .as_str()
    {
        "yes" => Outcome::Yes,
        "no" => Outcome::No,
        other => return Err(BookError::Field(format!("unknown taker outcome {other}"))),
    };
    let aggressor = match string_field(object.get("taker_book_side"), "taker_book_side")?.as_str() {
        "ask" => TradeAggressor::Buy,
        "bid" => TradeAggressor::Sell,
        other => return Err(BookError::Field(format!("unknown taker book side {other}"))),
    };
    let price_field = match outcome {
        Outcome::Yes => object.get("yes_price_dollars"),
        Outcome::No => object.get("no_price_dollars"),
    };
    let price = decimal_field(price_field, "outcome_price_dollars")?;
    let quantity = quantity_field(
        object.get("count_fp").or_else(|| object.get("count")),
        "count_fp",
    )?;
    if quantity.is_zero() {
        return Err(BookError::Exact("trade quantity is zero".to_owned()));
    }
    let sequence = object
        .get("seq")
        .or_else(|| object.get("sequence"))
        .map(|value| integer_field(Some(value), "seq"))
        .transpose()?;
    let source_time_ms = object.get("ts_ms").and_then(|value| match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.parse::<i64>().ok(),
        _ => None,
    });
    Ok(KalshiTradePrint {
        ticker,
        sequence,
        trade_id,
        outcome,
        aggressor,
        price,
        quantity,
        source_time_ms,
    })
}

fn parse_levels(
    value: Option<&Value>,
    field: &str,
) -> Result<Vec<(PriceMicros, QuantityCenticontracts)>, BookError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let array = value
        .as_array()
        .ok_or_else(|| BookError::Field(field.to_owned()))?;
    let mut levels = Vec::with_capacity(array.len());
    for level in array {
        let tuple = level
            .as_array()
            .ok_or_else(|| BookError::Field(field.to_owned()))?;
        if tuple.len() < 2 {
            return Err(BookError::Field(field.to_owned()));
        }
        let price = decimal_field(tuple.first(), "price")?;
        let quantity = QuantityCenticontracts::from_decimal(number_text(tuple.get(1)).as_str())
            .map_err(|error| BookError::Exact(error.to_string()))?;
        levels.push((price, quantity));
    }
    Ok(levels)
}

fn number_text(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(value)) => value.clone(),
        Some(value) => value.to_string(),
        None => String::new(),
    }
}

fn string_field(value: Option<&Value>, field: &str) -> Result<String, BookError> {
    value
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| BookError::Field(field.to_owned()))
}

fn integer_field(value: Option<&Value>, field: &str) -> Result<u64, BookError> {
    value
        .and_then(Value::as_u64)
        .ok_or_else(|| BookError::Field(field.to_owned()))
}

fn decimal_field(value: Option<&Value>, field: &str) -> Result<PriceMicros, BookError> {
    PriceMicros::from_decimal(number_text(value).as_str())
        .map_err(|error| BookError::Field(format!("{field}: {error}")))
}

fn quantity_field(value: Option<&Value>, field: &str) -> Result<QuantityCenticontracts, BookError> {
    QuantityCenticontracts::from_decimal(number_text(value).as_str())
        .map_err(|error| BookError::Exact(format!("{field}: {error}")))
}

fn signed_decimal_field(value: Option<&Value>, field: &str) -> Result<i64, BookError> {
    let text = number_text(value);
    QuantityCenticontracts::from_decimal(&text)
        .map(QuantityCenticontracts::raw)
        .map_err(|error| BookError::Exact(format!("{field}: {error}")))
}

#[cfg(test)]
mod tests {
    use super::{
        BookApply, BookReconciler, KalshiBookSnapshot, KalshiDelta, parse_snapshot_for_ticker,
    };
    use bot_domain::{Outcome, PriceMicros, QuantityCenticontracts};
    use serde_json::json;

    fn p(value: &str) -> PriceMicros {
        PriceMicros::from_decimal(value).unwrap()
    }
    fn q(value: &str) -> QuantityCenticontracts {
        QuantityCenticontracts::from_decimal(value).unwrap()
    }

    #[test]
    fn rest_orderbook_fixture_uses_requested_ticker_without_fake_sequence() {
        let snapshot = parse_snapshot_for_ticker(
            &json!({
                "orderbook_fp": {
                    "yes_dollars": [["0.40", "23.00"]],
                    "no_dollars": [["0.60", "12.00"]]
                }
            }),
            "KXBTC15M-X",
        )
        .unwrap();
        assert_eq!(snapshot.ticker, "KXBTC15M-X");
        assert_eq!(snapshot.sequence, 0);
        let mut book = BookReconciler::default();
        book.apply_snapshot(snapshot).unwrap();
        assert!(book.valid);
        assert!(book.next_sequence.is_none());
    }

    #[test]
    fn gap_discards_book_until_a_snapshot_is_applied() {
        let mut book = BookReconciler::default();
        book.apply_snapshot(KalshiBookSnapshot {
            ticker: "KXBTC15M-X".to_owned(),
            sequence: 10,
            yes: vec![(p("0.40"), q("1.00"))],
            no: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            book.apply_delta(&KalshiDelta {
                ticker: "KXBTC15M-X".to_owned(),
                sequence: 12,
                outcome: Outcome::Yes,
                price: p("0.40"),
                quantity_delta: 10
            })
            .unwrap(),
            BookApply::NeedsSnapshot {
                expected: 11,
                received: 12
            }
        );
        assert!(!book.valid);
    }

    #[test]
    fn zero_quantity_delta_removes_level_and_duplicate_is_ignored() {
        let mut book = BookReconciler::default();
        book.apply_snapshot(KalshiBookSnapshot {
            ticker: "K".to_owned(),
            sequence: 1,
            yes: vec![(p("0.40"), q("1.00"))],
            no: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            book.apply_delta(&KalshiDelta {
                ticker: "K".to_owned(),
                sequence: 2,
                outcome: Outcome::Yes,
                price: p("0.40"),
                quantity_delta: -100
            })
            .unwrap(),
            BookApply::Applied
        );
        assert!(book.book.best_bid().is_none());
        assert_eq!(
            book.apply_delta(&KalshiDelta {
                ticker: "K".to_owned(),
                sequence: 2,
                outcome: Outcome::Yes,
                price: p("0.40"),
                quantity_delta: 100
            })
            .unwrap(),
            BookApply::Duplicate
        );
    }

    #[test]
    fn signed_delta_parsing_is_exact_and_rejects_binary_float_rounding() {
        let delta = super::parse_delta(&serde_json::json!({
            "ticker": "K",
            "seq": 1,
            "side": "yes",
            "price_dollars": "0.40",
            "delta_fp": "-0.01"
        }))
        .unwrap();
        assert_eq!(delta.quantity_delta, -1);
        assert!(
            super::parse_delta(&serde_json::json!({
                "ticker": "K",
                "seq": 1,
                "side": "yes",
                "price_dollars": "0.40",
                "delta_fp": "0.001"
            }))
            .is_err()
        );
    }

    #[test]
    fn websocket_snapshot_and_delta_use_envelope_sequence_and_yes_coordinates() {
        let snapshot = parse_snapshot_for_ticker(
            &json!({
                "market_ticker": "K",
                "seq": 10,
                "_use_yes_price": true,
                "yes_dollars_fp": [["0.40", "2.00"]],
                "no_dollars_fp": [["0.60", "3.00"]]
            }),
            "K",
        )
        .unwrap();
        assert_eq!(snapshot.sequence, 10);
        // Unified 0.60 YES-coordinate becomes a 0.40 NO wire bid so the
        // executable-book normalizer complements it exactly once.
        assert_eq!(snapshot.no[0].0, p("0.40"));
        let mut book = BookReconciler::default();
        book.apply_snapshot(snapshot).unwrap();
        assert_eq!(book.book.best_ask().unwrap().price, p("0.60"));

        let delta = super::parse_delta(&json!({
            "market_ticker": "K",
            "seq": 11,
            "_use_yes_price": true,
            "side": "no",
            "price_dollars": "0.60",
            "delta_fp": "1.00"
        }))
        .unwrap();
        assert_eq!(delta.price, p("0.40"));
        assert_eq!(book.apply_delta(&delta).unwrap(), BookApply::Applied);
        assert_eq!(book.book.best_ask().unwrap().quantity, q("4.00"));
    }

    #[test]
    fn unsequenced_rest_seed_cannot_accept_a_websocket_delta() {
        let mut book = BookReconciler::default();
        let snapshot = parse_snapshot_for_ticker(
            &json!({"orderbook_fp":{"yes_dollars":[],"no_dollars":[]}}),
            "K",
        )
        .unwrap();
        book.apply_snapshot(snapshot).unwrap();
        assert!(matches!(
            book.apply_delta(&KalshiDelta {
                ticker: "K".to_owned(),
                sequence: 99,
                outcome: Outcome::Yes,
                price: p("0.40"),
                quantity_delta: 100,
            })
            .unwrap(),
            BookApply::NeedsSnapshot { .. }
        ));
    }
}
