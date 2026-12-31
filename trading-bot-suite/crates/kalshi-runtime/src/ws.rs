use futures_util::SinkExt;
use serde_json::{Value, json};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

use crate::rest::{KalshiRestClient, RestError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KalshiSubscription {
    pub ticker: String,
    pub private: bool,
    pub reference_index: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum KalshiEvent {
    OrderbookSnapshot(Value),
    OrderbookDelta(Value),
    Fill(Value),
    UserOrder(Value),
    Position(Value),
    OfficialReference(Value),
    Trade(Value),
    Heartbeat,
    Subscribed(Value),
    ProtocolError(Value),
    Other(Value),
}

#[derive(Debug, Error)]
pub enum WsError {
    #[error("WebSocket frame is not JSON")]
    Json(#[from] serde_json::Error),
    #[error("WebSocket message has no type")]
    MissingType,
    #[error("WebSocket transport failed: {0}")]
    Transport(String),
    #[error("Kalshi authentication or endpoint setup failed: {0}")]
    Rest(#[from] RestError),
}

pub async fn connect_authenticated(
    client: &KalshiRestClient,
    subscription: &KalshiSubscription,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, WsError> {
    let request = client.websocket_request()?;
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|error| WsError::Transport(error.to_string()))?;
    for message in subscription_messages(subscription) {
        socket
            .send(Message::Text(message.to_string().into()))
            .await
            .map_err(|error| WsError::Transport(error.to_string()))?;
    }
    Ok(socket)
}

pub fn subscription_messages(subscription: &KalshiSubscription) -> Vec<Value> {
    // Keep channel groups separate. Besides making protocol errors attributable,
    // this prevents a public-channel acknowledgement from being mistaken for a
    // healthy private stream.
    let mut messages = vec![
        json!({"id": 1, "cmd": "subscribe", "params": {"channels": ["orderbook_delta"], "market_tickers": [subscription.ticker], "use_yes_price": true}}),
        json!({"id": 2, "cmd": "subscribe", "params": {"channels": ["ticker", "trade"], "market_tickers": [subscription.ticker]}}),
    ];
    if subscription.private {
        messages.push(json!({"id": 3, "cmd": "subscribe", "params": {"channels": ["user_orders", "fill", "market_positions"], "market_tickers": [subscription.ticker]}}));
    }
    if let Some(index) = &subscription.reference_index {
        messages.push(json!({"id": 4, "cmd": "subscribe", "params": {"channels": ["cfbenchmarks_value"], "index_ids": [index]}}));
    }
    messages
}

#[must_use]
pub fn orderbook_snapshot_request(id: u64, sid: u64, ticker: &str) -> Value {
    json!({
        "id": id,
        "cmd": "update_subscription",
        "params": {
            "sids": [sid],
            "market_tickers": [ticker],
            "action": "get_snapshot"
        }
    })
}

pub fn decode_event(payload: &[u8]) -> Result<KalshiEvent, WsError> {
    let value: Value = serde_json::from_slice(payload)?;
    let Some(kind) = value.get("type").and_then(Value::as_str) else {
        return Err(WsError::MissingType);
    };
    let message = value.get("msg").cloned().unwrap_or(Value::Null);
    Ok(match kind {
        "orderbook_snapshot" => KalshiEvent::OrderbookSnapshot(orderbook_message(&value, message)),
        "orderbook_delta" => KalshiEvent::OrderbookDelta(orderbook_message(&value, message)),
        "fill" => KalshiEvent::Fill(message),
        "user_order" => KalshiEvent::UserOrder(message),
        "market_position" => KalshiEvent::Position(message),
        "cfbenchmarks_value" => KalshiEvent::OfficialReference(message),
        "trade" => KalshiEvent::Trade(event_message(&value, message)),
        "heartbeat" => KalshiEvent::Heartbeat,
        "subscribed" => KalshiEvent::Subscribed(value),
        "error" => KalshiEvent::ProtocolError(value),
        _ => KalshiEvent::Other(value),
    })
}

fn orderbook_message(envelope: &Value, message: Value) -> Value {
    let mut message = event_message(envelope, message);
    if let Some(object) = message.as_object_mut() {
        // This process always requests the unified YES-coordinate orderbook.
        // The book parser converts NO levels back to their wire coordinate once
        // before handing them to the normalized executable-book type.
        object.insert("_use_yes_price".to_owned(), Value::Bool(true));
    }
    message
}

fn event_message(envelope: &Value, mut message: Value) -> Value {
    if let Some(object) = message.as_object_mut() {
        for field in ["seq", "sid"] {
            if let Some(value) = envelope.get(field) {
                object
                    .entry(field.to_owned())
                    .or_insert_with(|| value.clone());
            }
        }
    }
    message
}

#[cfg(test)]
mod tests {
    use super::{
        KalshiEvent, KalshiSubscription, decode_event, orderbook_snapshot_request,
        subscription_messages,
    };

    #[test]
    fn subscription_requests_yes_price_and_private_channels() {
        let messages = subscription_messages(&KalshiSubscription {
            ticker: "KXBTC15M-X".to_owned(),
            private: true,
            reference_index: Some("BRTI".to_owned()),
        });
        assert_eq!(messages.len(), 4);
        assert_eq!(messages[0]["params"]["use_yes_price"], true);
        assert!(
            messages[2]["params"]["channels"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value == "fill")
        );
        assert_eq!(messages[3]["params"]["index_ids"][0], "BRTI");
        assert!(messages[3]["params"].get("index_tickers").is_none());
    }

    #[test]
    fn orderbook_events_preserve_envelope_sequence_and_unified_price_mode() {
        let event = decode_event(
            br#"{"type":"orderbook_delta","sid":2,"seq":9,"msg":{"market_ticker":"K","side":"no","price_dollars":"0.70","delta_fp":"1.00"}}"#,
        )
        .unwrap();
        let KalshiEvent::OrderbookDelta(value) = event else {
            panic!("expected orderbook delta");
        };
        assert_eq!(value["seq"], 9);
        assert_eq!(value["sid"], 2);
        assert_eq!(value["_use_yes_price"], true);
    }

    #[test]
    fn heartbeat_is_not_parsed_as_a_trade() {
        assert!(matches!(
            decode_event(br#"{"type":"heartbeat","msg":{}}"#).unwrap(),
            KalshiEvent::Heartbeat
        ));
    }

    #[test]
    fn resnapshot_uses_the_documented_sid_array_and_market_tickers() {
        let request = orderbook_snapshot_request(11, 456, "KXBTC15M-X");
        assert_eq!(request["cmd"], "update_subscription");
        assert_eq!(request["params"]["sids"], serde_json::json!([456]));
        assert!(request["params"].get("sid").is_none());
        assert_eq!(
            request["params"]["market_tickers"],
            serde_json::json!(["KXBTC15M-X"])
        );
        assert_eq!(request["params"]["action"], "get_snapshot");
    }
}
