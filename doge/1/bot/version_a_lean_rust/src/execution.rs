use crate::{
    kalshi::KalshiClient,
    types::{OrderRequest, OrderResult, Position, Side, Target},
};
use uuid::Uuid;

#[derive(Default)]
pub struct MockTransport {
    pub requests: Vec<OrderRequest>,
    pub cancel_calls: usize,
}

pub struct LiveTransport {
    client: KalshiClient,
    open_exposure_order_ids: Vec<String>,
}

impl LiveTransport {
    fn new(client: KalshiClient) -> Self {
        Self { client, open_exposure_order_ids: Vec::new() }
    }
}

pub enum Transport {
    Mock(MockTransport),
    Live(LiveTransport),
}

impl Transport {
    pub fn live(client: KalshiClient) -> Self { Self::Live(LiveTransport::new(client)) }

    async fn submit(&mut self, request: &OrderRequest) -> OrderResult {
        match self {
            Self::Mock(mock) => {
                mock.requests.push(request.clone());
                OrderResult {
                    accepted: true,
                    definitive: true,
                    filled_quantity: request.quantity,
                    remaining_quantity: 0.0,
                    average_price: request.price,
                    exchange_order_id: format!("mock-{}", mock.requests.len()),
                    ..OrderResult::default()
                }
            }
            Self::Live(live) => {
                let result = live.client.submit_order(request).await.unwrap_or_else(|error| {
                    OrderResult { error: error.to_string(), ..OrderResult::default() }
                });
                if result.accepted
                    && !result.definitive
                    && !request.reduce_only
                    && !result.exchange_order_id.is_empty()
                {
                    live.open_exposure_order_ids.push(result.exchange_order_id.clone());
                }
                result
            }
        }
    }

    async fn cancel_exposure_increasing(&mut self) -> Result<(), String> {
        match self {
            Self::Mock(mock) => {
                mock.cancel_calls += 1;
                Ok(())
            }
            Self::Live(live) => {
                let mut failures = Vec::new();
                for order_id in &live.open_exposure_order_ids {
                    if let Err(error) = live.client.cancel(order_id).await {
                        failures.push(format!("{order_id}: {error}"));
                    }
                }
                if failures.is_empty() {
                    live.open_exposure_order_ids.clear();
                    Ok(())
                } else {
                    Err(failures.join("; "))
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Flat,
    LongYes,
    LongNo,
    ReducingYes,
    ReducingNo,
    Ambiguous,
}

pub struct ExecutionOwner {
    transport: Transport,
    market_ticker: String,
    pub position: Position,
    pub phase: Phase,
}

impl ExecutionOwner {
    pub fn new(transport: Transport, market_ticker: String) -> Self {
        Self {
            transport,
            market_ticker,
            position: Position::default(),
            phase: Phase::Flat,
        }
    }

    fn request(
        &self,
        side: Side,
        quantity: f64,
        price: f64,
        reduce_only: bool,
        target: &Target,
    ) -> OrderRequest {
        OrderRequest {
            market_ticker: self.market_ticker.clone(),
            order_side: side,
            quantity,
            price,
            time_in_force: target.time_in_force,
            reduce_only,
            client_order_id: Uuid::new_v4().to_string(),
        }
    }

    fn apply_acquire(&mut self, side: Side, result: &OrderResult) {
        if result.filled_quantity <= 0.0 { return; }
        let old_quantity = self.position.quantity;
        self.position.average_entry_price =
            (self.position.average_entry_price * old_quantity
                + result.average_price * result.filled_quantity)
                / (old_quantity + result.filled_quantity);
        self.position.quantity += result.filled_quantity;
        self.position.side = side;
        self.phase = if side == Side::Yes { Phase::LongYes } else { Phase::LongNo };
    }

    fn apply_reduce(&mut self, result: &OrderResult) {
        self.position.quantity = (self.position.quantity - result.filled_quantity).max(0.0);
        if self.position.quantity <= 1e-9 {
            self.position = Position {
                realized_net_dollars: self.position.realized_net_dollars,
                ..Position::default()
            };
            self.phase = Phase::Flat;
        }
    }

    async fn acquire(
        &mut self,
        side: Side,
        quantity: f64,
        price: f64,
        target: &Target,
    ) -> OrderResult {
        let request = self.request(side, quantity, price, false, target);
        let result = self.transport.submit(&request).await;
        if result.accepted { self.apply_acquire(side, &result); }
        if !result.definitive { self.phase = Phase::Ambiguous; }
        result
    }

    async fn reduce(&mut self, quantity: f64, price: f64, target: &Target) -> OrderResult {
        if self.position.side == Side::Flat {
            return OrderResult { accepted: true, definitive: true, ..OrderResult::default() };
        }
        let held = self.position.side;
        self.phase = if held == Side::Yes { Phase::ReducingYes } else { Phase::ReducingNo };
        let request = self.request(held.complement(), quantity, price, true, target);
        let result = self.transport.submit(&request).await;
        if result.accepted { self.apply_reduce(&result); }
        if !result.definitive || result.remaining_quantity > 1e-9 {
            self.phase = Phase::Ambiguous;
        }
        result
    }

    pub async fn apply_target<F>(&mut self, target: &Target, refresh: F) -> OrderResult
    where
        F: FnOnce(&Position) -> Target,
    {
        if self.phase == Phase::Ambiguous {
            return OrderResult {
                error: "position is ambiguous; reconcile before acquiring".into(),
                ..OrderResult::default()
            };
        }
        if self.position.side == Side::Flat {
            return if target.side == Side::Flat || target.quantity <= 0.0 {
                OrderResult { accepted: true, definitive: true, ..OrderResult::default() }
            } else {
                self.acquire(target.side, target.quantity, target.limit_price, target).await
            };
        }
        if target.side == self.position.side {
            if target.quantity > self.position.quantity + 1e-9 {
                return self
                    .acquire(
                        target.side,
                        target.quantity - self.position.quantity,
                        target.limit_price,
                        target,
                    )
                    .await;
            }
            if target.quantity + 1e-9 < self.position.quantity {
                let reduction_quantity = self.position.quantity - target.quantity;
                return self
                    .reduce(reduction_quantity, target.reduce_limit_price, target)
                    .await;
            }
            return OrderResult { accepted: true, definitive: true, ..OrderResult::default() };
        }

        if let Err(error) = self.transport.cancel_exposure_increasing().await {
            return OrderResult { error, ..OrderResult::default() };
        }

        let reduction_quantity = self.position.quantity;
        let reduction = self
            .reduce(reduction_quantity, target.reduce_limit_price, target)
            .await;
        if self.phase != Phase::Flat || self.position.side != Side::Flat {
            return reduction;
        }

        let newest = refresh(&self.position);
        if newest.side == Side::Flat || newest.quantity <= 0.0 { return reduction; }
        self.acquire(newest.side, newest.quantity, newest.limit_price, &newest).await
    }

    pub fn reconcile(&mut self, position: Position) {
        self.position = position;
        self.phase = match position.side {
            Side::Yes => Phase::LongYes,
            Side::No => Phase::LongNo,
            Side::Flat => Phase::Flat,
        };
    }

    pub fn mock_requests(&self) -> Option<&[OrderRequest]> {
        match &self.transport {
            Transport::Mock(mock) => Some(&mock.requests),
            _ => None,
        }
    }

    pub fn mock_cancel_calls(&self) -> Option<usize> {
        match &self.transport {
            Transport::Mock(mock) => Some(mock.cancel_calls),
            _ => None,
        }
    }
}
