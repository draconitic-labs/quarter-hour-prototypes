use std::collections::BTreeSet;
use std::sync::Arc;

use bot_domain::{Environment, MoneyMicros, Outcome, PriceMicros, QuantityCenticontracts};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use thiserror::Error;
use url::Url;

use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

use crate::auth::{CredentialError, CredentialMaterial};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvironmentEndpoints {
    pub rest_base: Url,
    pub websocket_base: Url,
}

impl EnvironmentEndpoints {
    pub fn for_environment(environment: Environment) -> Result<Self, RestError> {
        let (rest, websocket) = match environment {
            Environment::Production => (
                "https://external-api.kalshi.com/trade-api/v2",
                "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
            ),
            Environment::Demo => (
                "https://external-api.demo.kalshi.co/trade-api/v2",
                "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
            ),
        };
        Ok(Self {
            rest_base: Url::parse(rest).map_err(|error| RestError::Url(error.to_string()))?,
            websocket_base: Url::parse(websocket)
                .map_err(|error| RestError::Url(error.to_string()))?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpClass {
    Success,
    DefinitiveRejection,
    Conflict,
    NotFound,
    RateLimited,
    Retryable,
    Ambiguous,
}

#[derive(Debug, Error)]
pub enum RestError {
    #[error("invalid endpoint URL: {0}")]
    Url(String),
    #[error("authenticated credential error")]
    Credentials(#[from] CredentialError),
    #[error("HTTP request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("exchange returned HTTP {status} ({class:?}): {code}")]
    Exchange {
        status: u16,
        class: HttpClass,
        code: String,
    },
    #[error("exchange JSON was invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("exchange pagination was invalid: {0}")]
    Pagination(String),
}

#[derive(Debug, Clone)]
pub struct RestRequest {
    pub method: Method,
    pub path: String,
    pub body: Option<Value>,
    pub mutation: bool,
}

pub struct KalshiRestClient {
    client: Client,
    pub endpoints: EnvironmentEndpoints,
    credentials: Option<Arc<CredentialMaterial>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderTimeInForce {
    GoodTillCanceled,
    ImmediateOrCancel,
}

impl OrderTimeInForce {
    #[must_use]
    pub const fn as_api_value(self) -> &'static str {
        match self {
            Self::GoodTillCanceled => "good_till_canceled",
            Self::ImmediateOrCancel => "immediate_or_cancel",
        }
    }
}

impl std::fmt::Debug for KalshiRestClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KalshiRestClient")
            .field("endpoints", &self.endpoints)
            .field("authenticated", &self.credentials.is_some())
            .finish_non_exhaustive()
    }
}

impl KalshiRestClient {
    pub fn new(
        endpoints: EnvironmentEndpoints,
        credentials: Option<CredentialMaterial>,
    ) -> Result<Self, RestError> {
        Ok(Self {
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .user_agent("suite-kalshi-crypto-bot/0.1")
                .build()?,
            endpoints,
            credentials: credentials.map(Arc::new),
        })
    }

    pub async fn request(&self, request: RestRequest) -> Result<Value, RestError> {
        let url = endpoint_url(&self.endpoints.rest_base, &request.path);
        let mut builder = self.client.request(request.method.clone(), url);
        if let Some(body) = request.body {
            builder = builder.json(&body);
        }
        if let Some(credentials) = &self.credentials {
            let path = format!(
                "/trade-api/v2{}",
                request.path.split('?').next().unwrap_or(&request.path)
            );
            let headers = credentials.sign_now(&request.method, &path)?;
            builder = builder
                .header("KALSHI-ACCESS-KEY", headers.key_id)
                .header("KALSHI-ACCESS-TIMESTAMP", headers.timestamp)
                .header("KALSHI-ACCESS-SIGNATURE", headers.signature);
        }
        let response = builder.send().await?;
        let status = response.status();
        let body = response.text().await?;
        let value = if body.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&body)?
        };
        if !status.is_success() {
            let code = exchange_error_code(&value);
            return Err(RestError::Exchange {
                status: status.as_u16(),
                class: classify_status(status, request.mutation),
                code,
            });
        }
        Ok(value)
    }

    pub async fn discover_markets(&self, series: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: format!("/markets?series_ticker={series}&status=open&limit=1000"),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn discover_settled_markets(&self, series: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: format!("/markets?series_ticker={series}&status=settled&limit=100"),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn get_orderbook(&self, ticker: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: format!("/markets/{ticker}/orderbook"),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn get_market(&self, ticker: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: format!("/markets/{ticker}"),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn get_series(&self, series_ticker: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: format!("/series/{series_ticker}"),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn get_event(&self, event_ticker: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: format!("/events/{event_ticker}"),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn get_balance(&self) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::GET,
            path: "/portfolio/balance".to_owned(),
            body: None,
            mutation: false,
        })
        .await
    }

    pub async fn get_orders(&self, ticker: Option<&str>) -> Result<Value, RestError> {
        self.get_all_pages("/portfolio/orders", "orders", &[], ticker)
            .await
    }

    pub async fn get_fills(&self, ticker: Option<&str>) -> Result<Value, RestError> {
        self.get_all_pages("/portfolio/fills", "fills", &[], ticker)
            .await
    }

    pub async fn get_positions(&self, ticker: Option<&str>) -> Result<Value, RestError> {
        self.get_all_pages(
            "/portfolio/positions",
            "market_positions",
            &["event_positions"],
            ticker,
        )
        .await
    }

    async fn get_all_pages(
        &self,
        endpoint: &str,
        primary_collection: &str,
        extra_collections: &[&str],
        ticker: Option<&str>,
    ) -> Result<Value, RestError> {
        let mut collections = serde_json::Map::new();
        collections.insert(primary_collection.to_owned(), Value::Array(Vec::new()));
        for collection in extra_collections {
            collections.insert((*collection).to_owned(), Value::Array(Vec::new()));
        }
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();
        loop {
            let query = {
                let mut serializer = url::form_urlencoded::Serializer::new(String::new());
                serializer.append_pair("limit", "1000");
                if let Some(ticker) = ticker {
                    serializer.append_pair("ticker", ticker);
                }
                if let Some(cursor) = cursor.as_deref() {
                    serializer.append_pair("cursor", cursor);
                }
                serializer.finish()
            };
            let value = self
                .request(RestRequest {
                    method: Method::GET,
                    path: format!("{endpoint}?{query}"),
                    body: None,
                    mutation: false,
                })
                .await?;
            for collection in
                std::iter::once(primary_collection).chain(extra_collections.iter().copied())
            {
                let page = value
                    .get(collection)
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        RestError::Pagination(format!(
                            "{endpoint} response omitted array {collection}"
                        ))
                    })?;
                let retained = collections
                    .get_mut(collection)
                    .and_then(Value::as_array_mut)
                    .ok_or_else(|| {
                        RestError::Pagination(format!(
                            "internal pagination collection {collection} is not an array"
                        ))
                    })?;
                retained.extend(page.iter().cloned());
            }
            let next = value.get("cursor").and_then(Value::as_str).ok_or_else(|| {
                RestError::Pagination(format!("{endpoint} response omitted string cursor"))
            })?;
            if next.is_empty() {
                break;
            }
            if !seen_cursors.insert(next.to_owned()) {
                return Err(RestError::Pagination(format!(
                    "{endpoint} repeated cursor {next}"
                )));
            }
            cursor = Some(next.to_owned());
        }
        collections.insert("cursor".to_owned(), Value::String(String::new()));
        Ok(Value::Object(collections))
    }

    pub async fn create_order(
        &self,
        ticker: &str,
        client_order_id: &str,
        outcome: Outcome,
        action: &str,
        price: PriceMicros,
        quantity: QuantityCenticontracts,
        time_in_force: OrderTimeInForce,
        reduce_only: bool,
    ) -> Result<Value, RestError> {
        let body = create_order_body(
            ticker,
            client_order_id,
            outcome,
            action,
            price,
            quantity,
            time_in_force,
            reduce_only,
        )?;
        self.request(RestRequest {
            method: Method::POST,
            path: "/portfolio/events/orders".to_owned(),
            body: Some(body),
            mutation: true,
        })
        .await
    }
    pub async fn cancel_order(&self, exchange_order_id: &str) -> Result<Value, RestError> {
        self.request(RestRequest {
            method: Method::DELETE,
            path: format!("/portfolio/events/orders/{exchange_order_id}"),
            body: None,
            mutation: true,
        })
        .await
    }
    pub fn websocket_request(
        &self,
    ) -> Result<tokio_tungstenite::tungstenite::http::Request<()>, RestError> {
        let Some(credentials) = &self.credentials else {
            return Err(RestError::Credentials(CredentialError::Metadata));
        };
        let headers = credentials.sign_now(&Method::GET, self.endpoints.websocket_base.path())?;
        let mut request = self
            .endpoints
            .websocket_base
            .as_str()
            .into_client_request()
            .map_err(|error| RestError::Url(error.to_string()))?;
        for (name, value) in [
            ("KALSHI-ACCESS-KEY", headers.key_id),
            ("KALSHI-ACCESS-TIMESTAMP", headers.timestamp),
            ("KALSHI-ACCESS-SIGNATURE", headers.signature),
        ] {
            request.headers_mut().insert(
                name,
                HeaderValue::from_str(&value).map_err(|error| RestError::Url(error.to_string()))?,
            );
        }
        Ok(request)
    }
}

fn create_order_body(
    ticker: &str,
    client_order_id: &str,
    outcome: Outcome,
    action: &str,
    price: PriceMicros,
    quantity: QuantityCenticontracts,
    time_in_force: OrderTimeInForce,
    reduce_only: bool,
) -> Result<Value, RestError> {
    let (side, yes_price) = match (outcome, action) {
        (Outcome::Yes, "buy") => ("bid", price),
        (Outcome::Yes, "sell") => ("ask", price),
        (Outcome::No, "buy") => (
            "ask",
            price
                .complement()
                .ok_or_else(|| RestError::Url("NO price is outside the [0, 1] range".to_owned()))?,
        ),
        (Outcome::No, "sell") => (
            "bid",
            price
                .complement()
                .ok_or_else(|| RestError::Url("NO price is outside the [0, 1] range".to_owned()))?,
        ),
        (_, other) => return Err(RestError::Url(format!("unsupported order action {other}"))),
    };
    let price_raw = yes_price.raw();
    if price_raw < 0 || price_raw % 100 != 0 {
        return Err(RestError::Url(
            "V2 event-order price is not representable at four decimal places".to_owned(),
        ));
    }
    let quantity_raw = quantity.raw();
    if quantity_raw <= 0 {
        return Err(RestError::Url(
            "V2 event-order quantity must be positive".to_owned(),
        ));
    }
    let price_fixed = format!(
        "{}.{:04}",
        price_raw / 1_000_000,
        (price_raw % 1_000_000) / 100
    );
    let quantity_fixed = format!("{}.{:02}", quantity_raw / 100, quantity_raw % 100);
    Ok(json!({
        "ticker": ticker,
        "client_order_id": client_order_id,
        "side": side,
        "count": quantity_fixed,
        "price": price_fixed,
        "time_in_force": time_in_force.as_api_value(),
        "self_trade_prevention_type": "taker_at_cross",
        "cancel_order_on_pause": true,
        "reduce_only": reduce_only
    }))
}

fn endpoint_url(base: &Url, request_path: &str) -> Url {
    let (path, query) = request_path
        .split_once('?')
        .map_or((request_path, None), |(path, query)| (path, Some(query)));
    let mut url = base.clone();
    let joined_path = format!(
        "{}/{}",
        base.path().trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    url.set_path(&joined_path);
    url.set_query(query);
    url
}

fn exchange_error_code(value: &Value) -> String {
    let Some(error) = value.get("error") else {
        return "unknown".to_owned();
    };
    error
        .as_str()
        .or_else(|| error.get("code").and_then(Value::as_str))
        .or_else(|| error.get("message").and_then(Value::as_str))
        .unwrap_or("unknown")
        .to_owned()
}

#[must_use]
pub fn classify_status(status: StatusCode, mutation: bool) -> HttpClass {
    match status {
        status if status.is_success() => HttpClass::Success,
        StatusCode::BAD_REQUEST
        | StatusCode::UNAUTHORIZED
        | StatusCode::FORBIDDEN
        | StatusCode::UNPROCESSABLE_ENTITY => HttpClass::DefinitiveRejection,
        StatusCode::CONFLICT => HttpClass::Conflict,
        StatusCode::NOT_FOUND => HttpClass::NotFound,
        StatusCode::TOO_MANY_REQUESTS => HttpClass::RateLimited,
        status if status.is_server_error() => {
            if mutation {
                HttpClass::Ambiguous
            } else {
                HttpClass::Retryable
            }
        }
        _ => HttpClass::Retryable,
    }
}

fn _money_from_balance(value: &Value) -> Option<MoneyMicros> {
    value
        .get("balance")
        .and_then(Value::as_i64)
        .map(|cents| MoneyMicros::from_raw(cents.saturating_mul(10_000)))
}

#[cfg(test)]
mod tests {
    use super::{
        EnvironmentEndpoints, KalshiRestClient, OrderTimeInForce, RestError, create_order_body,
        endpoint_url,
    };
    use bot_domain::{Environment, Outcome, PriceMicros, QuantityCenticontracts};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use url::Url;

    #[test]
    fn v2_create_body_uses_schema_fixed_point_strings_for_all_outcome_actions() {
        for (outcome, action, expected_side, expected_price) in [
            (Outcome::Yes, "buy", "bid", "0.4000"),
            (Outcome::Yes, "sell", "ask", "0.4000"),
            (Outcome::No, "buy", "ask", "0.6000"),
            (Outcome::No, "sell", "bid", "0.6000"),
        ] {
            let body = create_order_body(
                "KXBTC15M-X",
                "bot-1",
                outcome,
                action,
                PriceMicros::from_decimal("0.40").unwrap(),
                QuantityCenticontracts::from_decimal("23.00").unwrap(),
                OrderTimeInForce::GoodTillCanceled,
                false,
            )
            .unwrap();
            assert_eq!(body["side"], expected_side);
            assert_eq!(body["price"], expected_price);
            assert_eq!(body["count"], "23.00");
            assert_eq!(body["reduce_only"], false);
        }
    }

    #[test]
    fn v2_create_body_serializes_typed_immediate_or_cancel_without_expiration() {
        let body = create_order_body(
            "KXBTC15M-X",
            "btc-ioc-1",
            Outcome::Yes,
            "buy",
            PriceMicros::from_decimal("0.17").unwrap(),
            QuantityCenticontracts::from_decimal("0.59").unwrap(),
            OrderTimeInForce::ImmediateOrCancel,
            false,
        )
        .unwrap();

        assert_eq!(body["time_in_force"], "immediate_or_cancel");
        assert!(body.get("expiration_time").is_none());
    }

    #[test]
    fn endpoint_join_keeps_trade_api_v2_prefix() {
        let base = Url::parse("https://external-api.kalshi.com/trade-api/v2").unwrap();
        assert_eq!(
            endpoint_url(&base, "/portfolio/balance").as_str(),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/balance"
        );
        assert_eq!(
            EnvironmentEndpoints::for_environment(Environment::Production)
                .unwrap()
                .websocket_base
                .as_str(),
            "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
        );
    }

    #[test]
    fn account_reads_follow_every_cursor_and_encode_the_next_cursor() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (request_tx, request_rx) = mpsc::channel();
        let server = std::thread::spawn(move || {
            for body in [
                r#"{"orders":[{"order_id":"first"}],"cursor":"next / +"}"#,
                r#"{"orders":[{"order_id":"second"}],"cursor":""}"#,
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0_u8; 8192];
                let length = stream.read(&mut request).unwrap();
                request_tx
                    .send(String::from_utf8_lossy(&request[..length]).into_owned())
                    .unwrap();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });
        let client = KalshiRestClient::new(
            EnvironmentEndpoints {
                rest_base: Url::parse(&format!("http://{address}/trade-api/v2")).unwrap(),
                websocket_base: Url::parse("ws://127.0.0.1/ws").unwrap(),
            },
            None,
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let value = runtime.block_on(client.get_orders(Some("K X"))).unwrap();
        server.join().unwrap();
        let requests: Vec<_> = request_rx.try_iter().collect();
        assert_eq!(value["orders"].as_array().unwrap().len(), 2);
        assert!(
            requests[0].starts_with("GET /trade-api/v2/portfolio/orders?limit=1000&ticker=K+X ")
        );
        assert!(requests[1].contains("cursor=next+%2F+%2B"));
        assert_eq!(value["cursor"], "");
    }

    #[test]
    fn account_read_without_cursor_is_not_claimed_as_complete() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 8192];
            let _ = stream.read(&mut request).unwrap();
            let body = r#"{"orders":[]}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let client = KalshiRestClient::new(
            EnvironmentEndpoints {
                rest_base: Url::parse(&format!("http://{address}/trade-api/v2")).unwrap(),
                websocket_base: Url::parse("ws://127.0.0.1/ws").unwrap(),
            },
            None,
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let error = runtime
            .block_on(client.get_orders(Some("KXBTC15M-TEST")))
            .unwrap_err();
        server.join().unwrap();
        assert!(matches!(error, RestError::Pagination(detail) if detail.contains("cursor")));
    }
}
