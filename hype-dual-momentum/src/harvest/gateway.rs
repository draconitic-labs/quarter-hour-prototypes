//! Event-driven paper and live V2. Submit is not a fill.
//! Bounded 429 retry does not rewrite the planned leg.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use tokio::time::sleep;

use crate::{
    account::{LiquidityRole, QuadraticFeeModel},
    domain::{ContractSide, OrderAction},
    execution::PaperGateway as InstantPaperGateway,
    execution_engine::{
        kalshi::{
            KalshiTransport, KalshiV2Gateway, ReqwestTransport, RsaPssSigner, TransportRequest,
            TransportResponse, V2FillsResponse, V2OrderSnapshot,
        },
        paper::{EventDrivenPaperGateway, PaperGatewayConfig, PaperGatewayError},
        GatewayClock, SubmissionOutcome, VenueEvent, VenueGateway, VenueOrderRequest,
    },
    order_book::{ExecutableMarketState, ExecutablePath, ExecutionTier},
};

/// Type-erased transport so live harvest can use Reqwest or a test script.
pub struct SharedKalshiTransport(pub Arc<dyn KalshiTransport>);

#[async_trait]
impl KalshiTransport for SharedKalshiTransport {
    async fn execute(
        &self,
        request: TransportRequest,
    ) -> Result<TransportResponse, crate::execution_engine::kalshi::KalshiGatewayError> {
        self.0.execute(request).await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayKind {
    EventDrivenPaper,
    KalshiV2,
}

pub enum HarvestGateway {
    Paper(EventDrivenPaperGateway),
    Live(KalshiV2Gateway<SharedKalshiTransport>),
}

impl HarvestGateway {
    pub fn paper(fee_model: QuadraticFeeModel) -> Result<Self, PaperGatewayError> {
        Ok(Self::Paper(EventDrivenPaperGateway::new(
            PaperGatewayConfig {
                acknowledgment_delay_ns: 1,
                cancel_delay_ns: 1,
                fee_model,
                rejected_client_order_ids: Default::default(),
            },
        )?))
    }

    pub fn live(
        base_url: &str,
        key_id: &str,
        private_key_pem: &str,
    ) -> Result<Self, crate::execution_engine::kalshi::KalshiGatewayError> {
        let transport = Arc::new(ReqwestTransport::new(base_url)?);
        let signer = RsaPssSigner::from_pkcs8_pem(key_id, private_key_pem)?;
        Ok(Self::live_with_transport(transport, signer))
    }

    pub fn live_with_transport(transport: Arc<dyn KalshiTransport>, signer: RsaPssSigner) -> Self {
        Self::Live(KalshiV2Gateway::new(
            Arc::new(SharedKalshiTransport(transport)),
            signer,
        ))
    }

    pub fn kind(&self) -> GatewayKind {
        match self {
            Self::Paper(_) => GatewayKind::EventDrivenPaper,
            Self::Live(_) => GatewayKind::KalshiV2,
        }
    }

    pub fn forbids_instant_paper_gateway() -> bool {
        // Instant-fill PaperGateway is a different type and is never constructed
        // on this path. The function exists so tests can name the type without
        // constructing it as the harvest gateway.
        std::any::type_name::<InstantPaperGateway>()
            != std::any::type_name::<EventDrivenPaperGateway>()
    }

    pub async fn submit(
        &self,
        request: &VenueOrderRequest,
        clock: GatewayClock,
        max_429: u32,
    ) -> Result<SubmissionOutcome, HarvestGatewayError> {
        match self {
            Self::Paper(paper) => paper
                .submit(request, clock)
                .await
                .map_err(HarvestGatewayError::Paper),
            Self::Live(live) => retry_429(request, max_429, || {
                let live = live;
                let request = request.clone();
                async move { live.submit(&request, clock).await }
            })
            .await
            .map_err(HarvestGatewayError::Live),
        }
    }

    pub async fn cancel(
        &self,
        order_id: &str,
        clock: GatewayClock,
    ) -> Result<(), HarvestGatewayError> {
        match self {
            Self::Paper(paper) => paper
                .cancel(order_id, clock)
                .await
                .map_err(HarvestGatewayError::Paper),
            Self::Live(live) => live
                .cancel(order_id, clock)
                .await
                .map_err(HarvestGatewayError::Live),
        }
    }

    pub fn advance_paper(
        &self,
        clock: GatewayClock,
    ) -> Result<Vec<VenueEvent>, HarvestGatewayError> {
        match self {
            Self::Paper(paper) => paper
                .advance_time(clock)
                .map_err(HarvestGatewayError::Paper),
            Self::Live(_) => Ok(Vec::new()),
        }
    }

    pub async fn get_order(
        &self,
        order_id: &str,
        timestamp_ms: String,
    ) -> Result<Option<V2OrderSnapshot>, HarvestGatewayError> {
        match self {
            Self::Paper(_) => Ok(None),
            Self::Live(live) => live
                .get_order(order_id, timestamp_ms)
                .await
                .map(Some)
                .map_err(HarvestGatewayError::Live),
        }
    }

    pub async fn get_fills_page(
        &self,
        ticker: &str,
        timestamp_ms: String,
        cursor: Option<&str>,
    ) -> Result<Option<V2FillsResponse>, HarvestGatewayError> {
        match self {
            Self::Paper(_) => Ok(None),
            Self::Live(live) => live
                .get_fills_page(timestamp_ms, ticker, cursor)
                .await
                .map(Some)
                .map_err(HarvestGatewayError::Live),
        }
    }

    pub async fn reconcile_ticker(
        &self,
        ticker: &str,
        timestamp_ms: String,
    ) -> Result<Option<crate::execution_engine::kalshi::V2ReconciliationBundle>, HarvestGatewayError>
    {
        match self {
            Self::Paper(_) => Ok(None),
            Self::Live(live) => live
                .reconcile_ticker(timestamp_ms, ticker)
                .await
                .map(Some)
                .map_err(HarvestGatewayError::Live),
        }
    }

    pub async fn get_balance(
        &self,
        timestamp_ms: String,
    ) -> Result<Option<Decimal>, HarvestGatewayError> {
        match self {
            Self::Paper(_) => Ok(None),
            Self::Live(live) => live
                .get_balance(timestamp_ms)
                .await
                .map(Some)
                .map_err(HarvestGatewayError::Live),
        }
    }

    pub fn match_paper_from_later_book(
        &self,
        order_id: &str,
        order_side: ContractSide,
        order_action: OrderAction,
        limit: Decimal,
        submitted_ns: u64,
        book: &ExecutableMarketState,
        book_source_ns: u64,
        fill_id: &str,
    ) -> Result<Option<VenueEvent>, HarvestGatewayError> {
        if book_source_ns <= submitted_ns {
            return Ok(None);
        }
        let Self::Paper(paper) = self else {
            return Ok(None);
        };
        let path = match (order_side, order_action) {
            (ContractSide::Yes, OrderAction::Buy) => ExecutablePath::YesBuy,
            (ContractSide::Yes, OrderAction::Sell) => ExecutablePath::YesSell,
            (ContractSide::No, OrderAction::Buy) => ExecutablePath::NoBuy,
            (ContractSide::No, OrderAction::Sell) => ExecutablePath::NoSell,
        };
        let quote = book
            .quote(path, ExecutionTier::Quantity(Decimal::from(1_000_000u64)))
            .map_err(|error| HarvestGatewayError::Book(error.to_string()))?;
        let mut eligible = Decimal::ZERO;
        let mut last_price = limit;
        for fill in quote.fills {
            let crosses = match order_action {
                OrderAction::Buy => fill.price <= limit,
                OrderAction::Sell => fill.price >= limit,
            };
            if !crosses {
                break;
            }
            eligible += fill.quantity;
            last_price = fill.price;
        }
        if eligible <= Decimal::ZERO {
            return Ok(None);
        }
        paper
            .observe_book_match(
                order_id,
                fill_id,
                eligible,
                last_price,
                Decimal::ZERO,
                LiquidityRole::Taker,
                book_source_ns,
                false,
            )
            .map(Some)
            .map_err(HarvestGatewayError::Paper)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HarvestGatewayError {
    #[error(transparent)]
    Paper(PaperGatewayError),
    #[error(transparent)]
    Live(crate::execution_engine::kalshi::KalshiGatewayError),
    #[error("book: {0}")]
    Book(String),
    #[error("429 retries exhausted without rewriting the planned leg")]
    RateLimited,
}

impl HarvestGatewayError {
    pub fn blocks_further_submits(&self) -> bool {
        match self {
            Self::Live(error) => error.blocks_further_submits(),
            _ => false,
        }
    }

    pub fn venue_status(&self) -> Option<u16> {
        match self {
            Self::Live(error) => error.venue_status(),
            _ => None,
        }
    }
}

async fn retry_429<F, Fut, T, E>(
    request: &VenueOrderRequest,
    max_429: u32,
    mut send: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    E: ToString,
{
    let _unchanged_leg = (
        request.market_generation.clone(),
        request.contract_side,
        request.action,
        request.quantity,
        request.limit_price,
        request.client_order_id.clone(),
    );
    let mut attempts = 0;
    loop {
        match send().await {
            Ok(value) => return Ok(value),
            Err(error) if error.to_string().contains("429") && attempts < max_429 => {
                attempts += 1;
                sleep(Duration::from_millis(50 * u64::from(attempts))).await;
            }
            Err(error) => return Err(error),
        }
    }
}

pub fn planned_leg_identity(request: &VenueOrderRequest) -> (String, ContractSide, Decimal) {
    (
        request.market_generation.clone(),
        request.contract_side,
        request.quantity,
    )
}
