use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceManifest {
    pub source_id: String,
    pub legal_entity: String,
    pub official_product: String,
    pub instrument: String,
    pub endpoint_template: String,
    pub transport: String,
    pub auth_class: String,
    pub units: String,
    pub price_precision: String,
    pub quantity_precision: String,
    pub access_license_state: String,
    pub rate_limits: String,
    pub sequence_or_checksum: String,
    pub recovery: String,
    pub timestamp_fields: Vec<String>,
    pub timestamp_precision: String,
    pub parser_version: String,
    pub operational_status: String,
}

impl SourceManifest {
    pub fn validate(&self) -> Result<(), ManifestError> {
        let required = [
            ("source_id", self.source_id.as_str()),
            ("legal_entity", self.legal_entity.as_str()),
            ("official_product", self.official_product.as_str()),
            ("instrument", self.instrument.as_str()),
            ("endpoint_template", self.endpoint_template.as_str()),
            ("transport", self.transport.as_str()),
            ("auth_class", self.auth_class.as_str()),
            ("units", self.units.as_str()),
            ("price_precision", self.price_precision.as_str()),
            ("quantity_precision", self.quantity_precision.as_str()),
            ("access_license_state", self.access_license_state.as_str()),
            ("rate_limits", self.rate_limits.as_str()),
            ("sequence_or_checksum", self.sequence_or_checksum.as_str()),
            ("recovery", self.recovery.as_str()),
            ("timestamp_precision", self.timestamp_precision.as_str()),
            ("parser_version", self.parser_version.as_str()),
            ("operational_status", self.operational_status.as_str()),
        ];
        if let Some((field, _)) = required
            .into_iter()
            .find(|(_, value)| value.trim().is_empty())
        {
            return Err(ManifestError::Missing(field));
        }
        if self.timestamp_fields.is_empty()
            || self
                .timestamp_fields
                .iter()
                .any(|field| field.trim().is_empty())
        {
            return Err(ManifestError::Missing("timestamp_fields"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ManifestError {
    #[error("source manifest field is missing: {0}")]
    Missing(&'static str),
}

pub fn required_phase2_manifests() -> Vec<SourceManifest> {
    vec![
        manifest(
            "kalshi_public",
            "KalshiEX LLC",
            "prediction market data",
            "KXHYPE15M",
            "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
            "api_key_handshake",
            "fixed-point dollars and contracts",
            "sequence; snapshot then deltas",
            "request fresh exact-ticker snapshot",
            &["ts_ms", "time"],
        ),
        manifest(
            "kalshi_private",
            "KalshiEX LLC",
            "account and order stream",
            "KXHYPE15M account",
            "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
            "api_key_handshake_private",
            "fixed-point dollars and contracts",
            "order/fill identity plus receipt order",
            "REST reconcile before new risk",
            &["created_ts_ms", "ts_ms"],
        ),
        manifest(
            "kalshi_cfbenchmarks",
            "KalshiEX LLC / CF Benchmarks",
            "CF Benchmarks value relay",
            "HYPEUSD_RTI",
            "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
            "api_key_handshake",
            "HYPE USD",
            "transport seq plus embedded upstream timestamp",
            "mark gap; suppress duplicate upstream; resume by sequence",
            &["received_at", "data.time"],
        ),
        manifest(
            "hyperliquid_spot",
            "Hyperliquid",
            "native spot l2Book/trades",
            "metadata-bound HYPE spot",
            "wss://api.hyperliquid.xyz/ws",
            "public",
            "HYPE and USDC",
            "snapshot time; reconnect generation",
            "metadata remap then fresh snapshot",
            &["time"],
        ),
        manifest(
            "hyperliquid_perpetual",
            "Hyperliquid",
            "perpetual l2Book/trades/asset context",
            "HYPE perpetual",
            "wss://api.hyperliquid.xyz/ws",
            "public",
            "HYPE and USDC",
            "snapshot time; reconnect generation",
            "fresh book and asset context",
            &["time"],
        ),
        manifest(
            "bitstamp_constituent",
            "Bitstamp",
            "order book",
            "HYPE/USD",
            "wss://ws.bitstamp.net",
            "public",
            "HYPE and USD",
            "microtimestamp/update identity",
            "resubscribe and snapshot",
            &["microtimestamp", "timestamp"],
        ),
        manifest(
            "coinbase_constituent",
            "Coinbase Exchange",
            "level2",
            "HYPE-USD",
            "wss://ws-feed.exchange.coinbase.com",
            "public",
            "HYPE and USD",
            "guaranteed level2 snapshot/update stream",
            "resubscribe for snapshot",
            &["time"],
        ),
        manifest(
            "kraken_constituent",
            "Kraken",
            "book",
            "HYPE/USD",
            "wss://ws.kraken.com/v2",
            "public",
            "HYPE and USD",
            "checksum/update sequence",
            "invalidate and resubscribe snapshot",
            &["timestamp"],
        ),
    ]
}

fn manifest(
    source_id: &str,
    legal_entity: &str,
    product: &str,
    instrument: &str,
    endpoint: &str,
    auth: &str,
    units: &str,
    continuity: &str,
    recovery: &str,
    timestamps: &[&str],
) -> SourceManifest {
    SourceManifest {
        source_id: source_id.into(),
        legal_entity: legal_entity.into(),
        official_product: product.into(),
        instrument: instrument.into(),
        endpoint_template: endpoint.into(),
        transport: "websocket".into(),
        auth_class: auth.into(),
        units: units.into(),
        price_precision: "provider fixed-point string; manifest-bound".into(),
        quantity_precision: "provider fixed-point string; manifest-bound".into(),
        access_license_state: "operator must verify current access and license at preflight".into(),
        rate_limits: "runtime-discovered/configured; never hardcoded as strategy state".into(),
        sequence_or_checksum: continuity.into(),
        recovery: recovery.into(),
        timestamp_fields: timestamps.iter().map(|value| (*value).into()).collect(),
        timestamp_precision: "field-specific milliseconds/microseconds/RFC3339".into(),
        parser_version: "phase2-v1".into(),
        operational_status: "offline-schema-validated; live binding requires later preflight"
            .into(),
    }
}
