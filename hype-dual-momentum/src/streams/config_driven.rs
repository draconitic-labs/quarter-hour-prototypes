use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{
        client::IntoClientRequest,
        http::{HeaderName as WsHeaderName, HeaderValue as WsHeaderValue},
        Message,
    },
};
use tracing::{debug, info, warn};

use crate::{
    clock::CausalClock,
    config::{SourceConfig, TransportConfig},
    event_bus::LanePublisher,
    ingest::runtime::{IdentityBinding, SourceOwnedIngress},
    streams::supervisor::{publish_or_recover, SourceAdapter},
};

/// Generic transport with a source-owned strict parser and continuity state.
/// Provider JSON is parsed before publication and never reaches the central
/// event loop.
pub struct ConfigDrivenAdapter {
    config: Arc<SourceConfig>,
    clock: CausalClock,
    http: reqwest::Client,
    ingress: SourceOwnedIngress,
}

impl ConfigDrivenAdapter {
    pub fn new(
        config: Arc<SourceConfig>,
        clock: CausalClock,
        identity: IdentityBinding,
    ) -> Result<Self> {
        let headers = environment_headers(&config)?;
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .context("failed to construct HTTP client")?;
        Ok(Self {
            ingress: SourceOwnedIngress::new(config.clone(), identity)?,
            config,
            clock,
            http,
        })
    }

    fn parse_and_publish(&mut self, payload: Value, publisher: &LanePublisher) -> Result<()> {
        let events = self.ingress.parse(payload, self.clock.stamp())?;
        let recovery_required = events.iter().any(|event| {
            matches!(
                &event.kind,
                crate::domain::NormalizedEventKind::CausalIngress(envelope)
                    if matches!(
                        envelope.continuity.state,
                        crate::causal_event::ContinuityState::Gap
                            | crate::causal_event::ContinuityState::InvalidUntilSnapshot
                    )
            )
        });
        for event in events {
            publish_or_recover(publisher, event)?;
        }
        if recovery_required {
            anyhow::bail!("source continuity invalid; lane recovery is required");
        }
        Ok(())
    }

    /// Offline fixture entry point for the same source-owned parsing path used
    /// by WebSocket and polling transports. This performs no network I/O.
    pub fn ingest_frame(&mut self, payload: Value, publisher: &LanePublisher) -> Result<()> {
        self.parse_and_publish(payload, publisher)
    }

    async fn run_websocket(
        &mut self,
        url: &str,
        subscribe_messages: &[Value],
        heartbeat_interval_ms: Option<u64>,
        publisher: &LanePublisher,
    ) -> Result<()> {
        let mut request = url
            .into_client_request()
            .with_context(|| format!("invalid WebSocket request for {}", self.config.id))?;
        for binding in &self.config.headers_from_environment {
            let value = std::env::var(&binding.environment_variable).with_context(|| {
                format!(
                    "environment variable {} required by source {} is missing",
                    binding.environment_variable, self.config.id
                )
            })?;
            request.headers_mut().insert(
                WsHeaderName::from_bytes(binding.header.as_bytes())?,
                WsHeaderValue::from_str(&value)?,
            );
        }
        let (stream, response) = connect_async(request)
            .await
            .with_context(|| format!("failed to connect WebSocket for {}", self.config.id))?;
        info!(source = %self.config.id, status = %response.status(), "WebSocket connected");
        let (mut write, mut read) = stream.split();
        for message in subscribe_messages {
            write
                .send(Message::Text(message.to_string().into()))
                .await?;
        }

        let mut heartbeat = heartbeat_interval_ms
            .map(|milliseconds| tokio::time::interval(Duration::from_millis(milliseconds.max(1))));

        loop {
            tokio::select! {
                incoming = read.next() => {
                    let Some(incoming) = incoming else {
                        anyhow::bail!("WebSocket closed by remote peer")
                    };
                    match incoming? {
                        Message::Text(text) => {
                            let payload = serde_json::from_str(&text)
                                .context("strict provider frame is not valid JSON")?;
                            self.parse_and_publish(payload, publisher)?;
                        }
                        Message::Binary(bytes) => {
                            let payload = serde_json::from_slice(&bytes)
                                .context("strict provider binary frame is not valid JSON")?;
                            self.parse_and_publish(payload, publisher)?;
                        }
                        Message::Ping(payload) => write.send(Message::Pong(payload)).await?,
                        Message::Pong(_) => {}
                        Message::Close(frame) => anyhow::bail!("WebSocket close frame: {frame:?}"),
                        Message::Frame(_) => {}
                    }
                }
                _ = async {
                    if let Some(interval) = &mut heartbeat {
                        interval.tick().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    write.send(Message::Ping(Vec::new().into())).await?;
                }
            }
        }
    }

    async fn run_rest_poll(
        &mut self,
        url: &str,
        interval_ms: u64,
        publisher: &LanePublisher,
    ) -> Result<()> {
        let mut interval = tokio::time::interval(Duration::from_millis(interval_ms.max(1)));
        loop {
            interval.tick().await;
            let response = self.http.get(url).send().await?.error_for_status()?;
            let payload = response.json::<Value>().await?;
            self.parse_and_publish(payload, publisher)?;
        }
    }

    async fn run_json_rpc_poll(
        &mut self,
        url: &str,
        method: &str,
        params: &Value,
        interval_ms: u64,
        publisher: &LanePublisher,
    ) -> Result<()> {
        let mut interval = tokio::time::interval(Duration::from_millis(interval_ms.max(1)));
        let mut id = 1u64;
        loop {
            interval.tick().await;
            let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
            id = id.wrapping_add(1);
            let response = self
                .http
                .post(url)
                .json(&request)
                .send()
                .await?
                .error_for_status()?;
            let payload = response.json::<Value>().await?;
            self.parse_and_publish(payload, publisher)?;
        }
    }
}

#[async_trait]
impl SourceAdapter for ConfigDrivenAdapter {
    async fn run_once(&mut self, publisher: &LanePublisher) -> Result<()> {
        match self.config.transport.clone() {
            TransportConfig::WebSocket {
                url,
                subscribe_messages,
                heartbeat_interval_ms,
            } => {
                self.run_websocket(&url, &subscribe_messages, heartbeat_interval_ms, publisher)
                    .await
            }
            TransportConfig::RestPoll { url, interval_ms } => {
                self.run_rest_poll(&url, interval_ms, publisher).await
            }
            TransportConfig::JsonRpcPoll {
                url,
                method,
                params,
                interval_ms,
            } => {
                self.run_json_rpc_poll(&url, &method, &params, interval_ms, publisher)
                    .await
            }
            TransportConfig::DisabledPlaceholder { reason } => {
                warn!(source = %self.config.id, %reason, "source is a disabled placeholder");
                std::future::pending::<()>().await;
                Ok(())
            }
        }
    }

    async fn recover(&mut self, _publisher: &LanePublisher) -> Result<()> {
        self.ingress.recover();
        debug!(source = %self.config.id, "adapter recovery reset connection identity");
        Ok(())
    }
}

fn environment_headers(config: &SourceConfig) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    for binding in &config.headers_from_environment {
        let value = std::env::var(&binding.environment_variable).with_context(|| {
            format!(
                "environment variable {} required by source {} is missing",
                binding.environment_variable, config.id
            )
        })?;
        headers.insert(
            HeaderName::from_bytes(binding.header.as_bytes())?,
            HeaderValue::from_str(&value)?,
        );
    }
    Ok(headers)
}
