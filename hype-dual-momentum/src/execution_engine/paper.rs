use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

use async_trait::async_trait;
use rust_decimal::Decimal;
use thiserror::Error;

use crate::{
    account::{FeeAccumulatorBook, LiquidityRole, QuadraticFeeModel},
    domain::OrderAction,
};

use super::{
    GatewayClock, ReconciliationRequest, SubmissionOutcome, VenueAmendRequest, VenueEvent,
    VenueGateway, VenueOrderRequest,
};

#[derive(Debug, Clone)]
pub struct PaperGatewayConfig {
    pub acknowledgment_delay_ns: u64,
    pub cancel_delay_ns: u64,
    pub fee_model: QuadraticFeeModel,
    pub rejected_client_order_ids: BTreeSet<String>,
}

#[derive(Debug, Clone)]
struct PaperOrder {
    request: VenueOrderRequest,
    order_id: String,
    submitted_ns: u64,
    acknowledged: bool,
    remaining: Decimal,
    cancel_due_ns: Option<u64>,
    canceled: bool,
}

#[derive(Debug, Default)]
struct PaperState {
    next_order_sequence: u64,
    orders: BTreeMap<String, PaperOrder>,
    fee_book: FeeAccumulatorBook,
    pending_events: Vec<VenueEvent>,
    reconciliation_requests: Vec<ReconciliationRequest>,
}

#[derive(Debug)]
pub struct EventDrivenPaperGateway {
    config: PaperGatewayConfig,
    state: Mutex<PaperState>,
}

impl EventDrivenPaperGateway {
    pub fn new(config: PaperGatewayConfig) -> Result<Self, PaperGatewayError> {
        if config.acknowledgment_delay_ns == 0 || config.cancel_delay_ns == 0 {
            return Err(PaperGatewayError::InvalidConfig);
        }
        config
            .fee_model
            .validate()
            .map_err(|_| PaperGatewayError::InvalidConfig)?;
        Ok(Self {
            config,
            state: Mutex::new(PaperState::default()),
        })
    }

    pub fn advance_time(&self, clock: GatewayClock) -> Result<Vec<VenueEvent>, PaperGatewayError> {
        let now_ns = clock.monotonic_ns;
        let mut state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        let mut events = std::mem::take(&mut state.pending_events);
        for order in state.orders.values_mut() {
            if !order.acknowledged
                && !order.canceled
                && now_ns
                    >= order
                        .submitted_ns
                        .saturating_add(self.config.acknowledgment_delay_ns)
            {
                order.acknowledged = true;
                events.push(VenueEvent::Acknowledged {
                    order_id: order.order_id.clone(),
                    observed_monotonic_ns: now_ns,
                });
            }
            if !order.canceled && order.cancel_due_ns.is_some_and(|due| now_ns >= due) {
                order.canceled = true;
                events.push(VenueEvent::CancelAcknowledged {
                    order_id: order.order_id.clone(),
                    observed_monotonic_ns: now_ns,
                });
            }
            if !order.canceled
                && order
                    .request
                    .expiration_unix_seconds
                    .is_some_and(|expiry| clock.unix_time_ms / 1_000 >= expiry)
            {
                order.canceled = true;
                events.push(VenueEvent::Expired {
                    order_id: order.order_id.clone(),
                    observed_monotonic_ns: now_ns,
                });
            }
        }
        Ok(events)
    }

    pub fn observe_resting(
        &self,
        order_id: &str,
        now_ns: u64,
    ) -> Result<VenueEvent, PaperGatewayError> {
        let state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        let order = state
            .orders
            .get(order_id)
            .ok_or(PaperGatewayError::UnknownOrder)?;
        if !order.acknowledged || order.canceled {
            return Err(PaperGatewayError::NotEligible);
        }
        Ok(VenueEvent::Resting {
            order_id: order_id.to_owned(),
            observed_monotonic_ns: now_ns,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn observe_book_match(
        &self,
        order_id: &str,
        fill_id: impl Into<String>,
        eligible_quantity: Decimal,
        event_price: Decimal,
        slippage: Decimal,
        liquidity: LiquidityRole,
        now_ns: u64,
        allow_late_after_cancel: bool,
    ) -> Result<VenueEvent, PaperGatewayError> {
        let mut state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        let (action, price, quantity) = {
            let order = state
                .orders
                .get_mut(order_id)
                .ok_or(PaperGatewayError::UnknownOrder)?;
            if !order.acknowledged || (order.canceled && !allow_late_after_cancel) {
                return Err(PaperGatewayError::NotEligible);
            }
            if eligible_quantity <= Decimal::ZERO || slippage < Decimal::ZERO {
                return Err(PaperGatewayError::InvalidMatch);
            }
            let quantity = eligible_quantity.min(order.remaining);
            if quantity <= Decimal::ZERO {
                return Err(PaperGatewayError::InvalidMatch);
            }
            let price = match order.request.action {
                OrderAction::Buy => event_price + slippage,
                OrderAction::Sell => event_price - slippage,
            };
            if !(Decimal::ZERO..=Decimal::ONE).contains(&price) {
                return Err(PaperGatewayError::InvalidMatch);
            }
            order.remaining -= quantity;
            (order.request.action, price, quantity)
        };
        let exact_fee = state
            .fee_book
            .apply_fill(
                &self.config.fee_model,
                order_id,
                action,
                price,
                quantity,
                liquidity,
            )?
            .net_fee;
        Ok(VenueEvent::Fill {
            fill_id: fill_id.into(),
            order_id: order_id.to_owned(),
            price,
            quantity,
            liquidity,
            exact_fee,
            observed_monotonic_ns: now_ns,
        })
    }

    pub fn observe_nonfill(
        &self,
        order_id: &str,
        reason: impl Into<String>,
        now_ns: u64,
    ) -> Result<VenueEvent, PaperGatewayError> {
        let state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        if !state.orders.contains_key(order_id) {
            return Err(PaperGatewayError::UnknownOrder);
        }
        Ok(VenueEvent::NonFill {
            order_id: order_id.to_owned(),
            reason: reason.into(),
            observed_monotonic_ns: now_ns,
        })
    }

    pub fn submitted_order_count(&self) -> usize {
        self.state.lock().map_or(0, |state| state.orders.len())
    }

    pub fn reconciliation_request_count(&self) -> usize {
        self.state
            .lock()
            .map_or(0, |state| state.reconciliation_requests.len())
    }
}

#[async_trait]
impl VenueGateway for EventDrivenPaperGateway {
    type Error = PaperGatewayError;

    async fn submit(
        &self,
        request: &VenueOrderRequest,
        clock: GatewayClock,
    ) -> Result<SubmissionOutcome, Self::Error> {
        if request.quantity <= Decimal::ZERO
            || !(Decimal::ZERO..=Decimal::ONE).contains(&request.limit_price)
        {
            return Err(PaperGatewayError::InvalidOrder);
        }
        if self
            .config
            .rejected_client_order_ids
            .contains(&request.client_order_id)
        {
            return Ok(SubmissionOutcome::Rejected {
                client_order_id: request.client_order_id.clone(),
                reason_code: "fixture_rejection".into(),
                reason: "configured paper rejection".into(),
            });
        }
        let mut state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        if let Some(existing) = state
            .orders
            .values()
            .find(|order| order.request.client_order_id == request.client_order_id)
        {
            return Ok(SubmissionOutcome::accepted(
                existing.order_id.clone(),
                request.client_order_id.clone(),
                existing.submitted_ns,
            ));
        }
        state.next_order_sequence = state.next_order_sequence.saturating_add(1);
        let order_id = format!("paper-order-{}", state.next_order_sequence);
        state.orders.insert(
            order_id.clone(),
            PaperOrder {
                request: request.clone(),
                order_id: order_id.clone(),
                submitted_ns: clock.monotonic_ns,
                acknowledged: false,
                remaining: request.quantity,
                cancel_due_ns: None,
                canceled: false,
            },
        );
        state.fee_book.register_order(order_id.clone());
        // Submission intentionally emits no acknowledgment or fill event.
        Ok(SubmissionOutcome::accepted(
            order_id,
            request.client_order_id.clone(),
            clock.monotonic_ns,
        ))
    }

    async fn cancel(&self, order_id: &str, clock: GatewayClock) -> Result<(), Self::Error> {
        let mut state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        let order = state
            .orders
            .get_mut(order_id)
            .ok_or(PaperGatewayError::UnknownOrder)?;
        order.cancel_due_ns = Some(
            clock
                .monotonic_ns
                .saturating_add(self.config.cancel_delay_ns),
        );
        Ok(())
    }

    async fn amend(
        &self,
        request: &VenueAmendRequest,
        clock: GatewayClock,
    ) -> Result<SubmissionOutcome, Self::Error> {
        if request.order_id.trim().is_empty()
            || request.market_ticker.trim().is_empty()
            || request.original_client_order_id.trim().is_empty()
            || request.updated_client_order_id.trim().is_empty()
            || request.updated_total_quantity <= Decimal::ZERO
            || !(Decimal::ZERO..=Decimal::ONE).contains(&request.updated_price)
        {
            return Err(PaperGatewayError::InvalidOrder);
        }
        let mut state = self.state.lock().map_err(|_| PaperGatewayError::Poisoned)?;
        let original = state
            .orders
            .get_mut(&request.order_id)
            .ok_or(PaperGatewayError::UnknownOrder)?;
        if original.canceled {
            return Err(PaperGatewayError::NotEligible);
        }
        let already_filled = original.request.quantity - original.remaining;
        if request.updated_total_quantity < already_filled {
            return Err(PaperGatewayError::InvalidOrder);
        }
        original.canceled = true;
        let mut replacement_request = original.request.clone();
        let replacement_remaining = request.updated_total_quantity - already_filled;
        state.next_order_sequence = state.next_order_sequence.saturating_add(1);
        let replacement_order_id = format!("paper-order-{}", state.next_order_sequence);
        replacement_request.client_order_id = request.updated_client_order_id.clone();
        replacement_request.quantity = request.updated_total_quantity;
        replacement_request.limit_price = request.updated_price;
        state.orders.insert(
            replacement_order_id.clone(),
            PaperOrder {
                request: replacement_request,
                order_id: replacement_order_id.clone(),
                submitted_ns: clock.monotonic_ns,
                acknowledged: false,
                remaining: replacement_remaining,
                cancel_due_ns: None,
                canceled: false,
            },
        );
        state
            .fee_book
            .replace_order(&request.order_id, replacement_order_id.clone(), true);
        state.pending_events.push(VenueEvent::Replaced {
            original_order_id: request.order_id.clone(),
            replacement_order_id: replacement_order_id.clone(),
            observed_monotonic_ns: clock.monotonic_ns,
        });
        Ok(SubmissionOutcome::accepted(
            replacement_order_id,
            request.updated_client_order_id.clone(),
            clock.monotonic_ns,
        ))
    }

    async fn request_reconciliation(
        &self,
        request: &ReconciliationRequest,
        _clock: GatewayClock,
    ) -> Result<(), Self::Error> {
        self.state
            .lock()
            .map_err(|_| PaperGatewayError::Poisoned)?
            .reconciliation_requests
            .push(request.clone());
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum PaperGatewayError {
    #[error("paper gateway configuration is invalid")]
    InvalidConfig,
    #[error("paper order is invalid")]
    InvalidOrder,
    #[error("paper order is unknown")]
    UnknownOrder,
    #[error("paper order is not event-eligible")]
    NotEligible,
    #[error("paper match event is invalid")]
    InvalidMatch,
    #[error("paper gateway state mutex is poisoned")]
    Poisoned,
    #[error(transparent)]
    Fee(#[from] crate::account::FeeError),
}
