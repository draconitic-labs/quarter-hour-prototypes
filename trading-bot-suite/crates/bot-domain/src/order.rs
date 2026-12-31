use serde::{Deserialize, Serialize};

use crate::fixed::{MoneyMicros, PriceMicros, QuantityCenticontracts};
use crate::market::Outcome;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetSide {
    Flat,
    Yes,
    No,
}

impl TargetSide {
    #[must_use]
    pub const fn outcome(self) -> Option<Outcome> {
        match self {
            Self::Flat => None,
            Self::Yes => Some(Outcome::Yes),
            Self::No => Some(Outcome::No),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OrderAction {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Pending,
    Open,
    PartiallyFilled,
    Filled,
    CancelPending,
    Cancelled,
    Rejected,
    Ambiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ambiguity {
    None,
    CreateUnknown,
    CancelUnknown,
    AmendUnknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleKind {
    CatchUp,
    Settle,
    SwingLeg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleExitBasis {
    FutureExecutableBid,
    SettlementValue,
    StructuralTransition,
}

/// Venue lifetime for a new exposure-increasing entry. This is part of the
/// strategy's selected economic identity: a live-ask acquisition must not be
/// silently converted into a resting bid after the book moves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryTimeInForce {
    #[default]
    GoodTillCanceled,
    ImmediateOrCancel,
}

/// Venue lifetime for an exposure-reducing order selected by the live
/// controller. `None` on a target means the owner should use its ordinary
/// cleanup behavior; it never implies a strategy deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitTimeInForce {
    GoodTillCanceled,
    ImmediateOrCancel,
}

/// Causal evidence domain that created a structural entry. This survives the
/// fill/restart boundary so a temporary disagreement in one domain cannot be
/// mistaken for proof that a different-domain thesis failed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StructuralEntryBasis {
    #[default]
    Unspecified,
    KalshiLocal,
    ExternalLead,
    KalshiAndExternal,
}

/// Causal identity of a structural contract-price leg. Legacy lifecycle
/// candidates have no such identity; the selected three always do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuralLifecycleIdentity {
    pub contract_generation: u64,
    pub leg_id: u64,
    pub transition_id: u64,
    #[serde(default)]
    pub entry_basis: StructuralEntryBasis,
    /// Process-monotonic receive-time cut that created the entry intent. It is
    /// carried through private fill confirmation within the emitting process
    /// so intervening structure is not discarded while ownership catches up.
    /// After process restart, consumers must preserve the durable leg identity
    /// but re-anchor timestamp comparisons to current-process reconciliation.
    #[serde(default)]
    pub entry_causal_cut_ns: u64,
}

/// Authoritative remaining entry basis reconstructed from owned private fills.
/// `entry_rebate` is separate from fees so a negative reported fee cannot be
/// silently treated as malformed or as strategy alpha.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedPositionBasis {
    pub side: TargetSide,
    pub quantity: QuantityCenticontracts,
    pub average_price: PriceMicros,
    pub entry_notional: MoneyMicros,
    pub entry_fee: MoneyMicros,
    pub entry_rebate: MoneyMicros,
    pub entry_balance_rounding_cost: MoneyMicros,
    pub entry_debit: MoneyMicros,
    pub private_revision: u64,
}

/// The complete economic identity selected by a strategy. Prices are
/// quantity-weighted executable averages; `entry_limit_price` is the actual
/// wire limit handed to the owner. Legacy forecast lifecycles may populate
/// uncertainty and a future-exit surface. A `SwingLeg` populates neither:
/// its structural transition is selected first and the compatibility fields
/// below carry only concrete minimum-positive-exit arithmetic on an entry.
/// A later structural Hold leaves the future-value fields zero because Hold is
/// validated from durable ownership and structural identity, not by inventing
/// another expected return.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleCandidate {
    pub candidate_id: String,
    #[serde(default)]
    pub structural_identity: Option<StructuralLifecycleIdentity>,
    pub kind: LifecycleKind,
    pub exit_basis: LifecycleExitBasis,
    pub side: TargetSide,
    pub quantity: QuantityCenticontracts,
    #[serde(default)]
    pub entry_time_in_force: EntryTimeInForce,
    pub entry_limit_price: PriceMicros,
    pub entry_average_price: PriceMicros,
    /// Legacy: forecast top price anchoring a future exit surface. `SwingLeg`:
    /// the minimum legal positive-net resale price for the concrete entry.
    /// It is not an owned-position target or exit instruction.
    pub predicted_exit_top_price: PriceMicros,
    pub predicted_exit_average_price: PriceMicros,
    pub entry_notional: MoneyMicros,
    pub predicted_exit_notional: MoneyMicros,
    pub deadline_ms: i64,
    pub entry_fee: MoneyMicros,
    /// Whole-cent balance debit rounding beyond `entry_notional + entry_fee`.
    /// It is an execution cost, not a venue fee or model reserve.
    pub entry_balance_rounding_cost: MoneyMicros,
    pub exit_fee: MoneyMicros,
    /// Fractional sale proceeds not posted to the whole-cent balance for the
    /// modeled exit fill, before any authoritative same-order rebate.
    pub exit_balance_rounding_cost: MoneyMicros,
    pub uncertainty_cost: MoneyMicros,
    pub economic_margin_cost: MoneyMicros,
    pub expected_net: MoneyMicros,
}

impl LifecycleCandidate {
    #[must_use]
    pub fn computed_expected_net(&self) -> MoneyMicros {
        MoneyMicros::from_raw(
            self.predicted_exit_notional
                .raw()
                .saturating_sub(self.entry_notional.raw())
                .saturating_sub(self.entry_fee.raw())
                .saturating_sub(self.entry_balance_rounding_cost.raw())
                .saturating_sub(self.exit_fee.raw())
                .saturating_sub(self.exit_balance_rounding_cost.raw())
                .saturating_sub(self.uncertainty_cost.raw())
                .saturating_sub(self.economic_margin_cost.raw()),
        )
    }

    #[must_use]
    pub fn is_internally_consistent(&self) -> bool {
        self.side != TargetSide::Flat
            && !self.quantity.is_zero()
            && self.expected_net == self.computed_expected_net()
    }
}

/// Lifecycle metadata retained by the single execution owner across partial
/// fills and process restart. It remains distinct from current exposure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedLifecycle {
    pub candidate_id: String,
    #[serde(default)]
    pub structural_identity: Option<StructuralLifecycleIdentity>,
    pub kind: LifecycleKind,
    pub exit_basis: LifecycleExitBasis,
    pub side: TargetSide,
    pub quantity: QuantityCenticontracts,
    #[serde(default)]
    pub entry_time_in_force: EntryTimeInForce,
    /// Exact whole-cent debit modeled when the exposure-increasing order was
    /// selected. This is retained so an owned position can distinguish a real
    /// executable profit from a higher displayed price after restart.
    #[serde(default)]
    pub entry_debit: MoneyMicros,
    #[serde(default)]
    pub entry_average_price: PriceMicros,
    #[serde(default)]
    pub entry_notional: MoneyMicros,
    #[serde(default)]
    pub entry_fee: MoneyMicros,
    #[serde(default)]
    pub entry_rebate: MoneyMicros,
    #[serde(default)]
    pub entry_balance_rounding_cost: MoneyMicros,
    #[serde(default)]
    pub private_revision: u64,
    /// Highest executable bid observed while this exact lifecycle was owned.
    /// It may advance monotonically, but it can never rewrite the entry-owned
    /// side, quantity, target, or economic basis.
    #[serde(default)]
    pub peak_executable_bid: PriceMicros,
    /// Highest exact quantity-walked, fee- and cent-rounding-adjusted sale
    /// proceeds observed while this lifecycle was authoritatively owned.
    #[serde(default)]
    pub peak_liquidation_proceeds: MoneyMicros,
    /// First exact gross ladder-walk notional observed for this owned
    /// quantity. It is structural path provenance, not an exit target.
    #[serde(default)]
    pub origin_liquidation_notional: MoneyMicros,
    /// Highest exact gross ladder-walk notional observed for this owned
    /// quantity. Keeping it distinct from net proceeds makes restart recovery
    /// independent of fee-schedule inversion.
    #[serde(default)]
    pub peak_liquidation_notional: MoneyMicros,
    #[serde(default)]
    pub owned_leg_has_progressed: bool,
    /// Legacy forecast-window provenance. `SwingLeg` stores zero because no
    /// measurement-window endpoint or elapsed duration controls its lifecycle.
    pub deadline_ms: i64,
    pub predicted_exit_average_price: PriceMicros,
}

impl From<&LifecycleCandidate> for OwnedLifecycle {
    fn from(candidate: &LifecycleCandidate) -> Self {
        Self {
            candidate_id: candidate.candidate_id.clone(),
            structural_identity: candidate.structural_identity,
            kind: candidate.kind,
            exit_basis: candidate.exit_basis,
            side: candidate.side,
            quantity: candidate.quantity,
            entry_time_in_force: candidate.entry_time_in_force,
            entry_debit: candidate.entry_notional
                + candidate.entry_fee
                + candidate.entry_balance_rounding_cost,
            entry_average_price: candidate.entry_average_price,
            entry_notional: candidate.entry_notional,
            entry_fee: candidate.entry_fee,
            entry_rebate: MoneyMicros::ZERO,
            entry_balance_rounding_cost: candidate.entry_balance_rounding_cost,
            private_revision: 0,
            peak_executable_bid: PriceMicros::ZERO,
            peak_liquidation_proceeds: MoneyMicros::ZERO,
            origin_liquidation_notional: MoneyMicros::ZERO,
            peak_liquidation_notional: MoneyMicros::ZERO,
            owned_leg_has_progressed: false,
            deadline_ms: candidate.deadline_ms,
            predicted_exit_average_price: candidate.predicted_exit_average_price,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetDecision {
    pub version: u64,
    pub side: TargetSide,
    pub requested_funds: MoneyMicros,
    pub requested_quantity: Option<QuantityCenticontracts>,
    pub preferred_price: Option<PriceMicros>,
    #[serde(default)]
    pub exit_time_in_force: Option<ExitTimeInForce>,
    #[serde(default)]
    pub observed_liquidation_limit: Option<PriceMicros>,
    #[serde(default)]
    pub observed_liquidation_proceeds: Option<MoneyMicros>,
    #[serde(default)]
    pub observed_liquidation_notional: Option<MoneyMicros>,
    pub strength: f64,
    pub gross_edge: f64,
    pub expected_net: MoneyMicros,
    pub lifecycle: Option<LifecycleCandidate>,
    pub horizon_ms: u64,
    pub reason: String,
    pub stale_after_ms: u64,
}

impl TargetDecision {
    #[must_use]
    pub fn flat(version: u64, funds: MoneyMicros, reason: impl Into<String>) -> Self {
        Self {
            version,
            side: TargetSide::Flat,
            requested_funds: funds,
            requested_quantity: None,
            preferred_price: None,
            exit_time_in_force: None,
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: 0.0,
            gross_edge: 0.0,
            expected_net: MoneyMicros::ZERO,
            lifecycle: None,
            horizon_ms: 0,
            reason: reason.into(),
            stale_after_ms: 1_000,
        }
    }

    /// Reduce the exact owned position with a persistent sell limit while
    /// retaining Flat as the strategy target. This is distinct from an
    /// ordinary Flat decision, which authorizes immediate cleanup at the
    /// current liquidation book.
    #[must_use]
    pub fn flat_at_owned_limit(
        version: u64,
        funds: MoneyMicros,
        quantity: QuantityCenticontracts,
        price: PriceMicros,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            version,
            side: TargetSide::Flat,
            requested_funds: funds,
            requested_quantity: Some(quantity),
            preferred_price: Some(price),
            exit_time_in_force: Some(ExitTimeInForce::GoodTillCanceled),
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: 0.0,
            gross_edge: 0.0,
            expected_net: MoneyMicros::ZERO,
            lifecycle: None,
            horizon_ms: 0,
            reason: reason.into(),
            stale_after_ms: 1_000,
        }
    }

    /// Reduce an exact, authoritative owned quantity immediately against the
    /// supplied quantity-walked book limit. The quantity may be the displayed
    /// executable prefix of a larger position; IOC prevents an unfilled
    /// remainder from becoming a stale exit.
    #[must_use]
    pub fn flat_urgent_at_owned_limit(
        version: u64,
        funds: MoneyMicros,
        quantity: QuantityCenticontracts,
        price: PriceMicros,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            version,
            side: TargetSide::Flat,
            requested_funds: funds,
            requested_quantity: Some(quantity),
            preferred_price: Some(price),
            exit_time_in_force: Some(ExitTimeInForce::ImmediateOrCancel),
            observed_liquidation_limit: Some(price),
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: 0.0,
            gross_edge: 0.0,
            expected_net: MoneyMicros::ZERO,
            lifecycle: None,
            horizon_ms: 0,
            reason: reason.into(),
            stale_after_ms: 1_000,
        }
    }

    #[must_use]
    pub fn is_owned_limit_exit(&self) -> bool {
        self.side == TargetSide::Flat
            && self
                .requested_quantity
                .is_some_and(|quantity| !quantity.is_zero())
            && self.preferred_price.is_some()
            && self.exit_time_in_force.is_some()
            && self.expected_net == MoneyMicros::ZERO
            && self.lifecycle.is_none()
    }

    #[must_use]
    pub fn is_economically_positive(&self) -> bool {
        self.side != TargetSide::Flat
            && self.expected_net.raw() > 0
            && self.lifecycle.as_ref().is_some_and(|candidate| {
                candidate.side == self.side
                    && candidate.expected_net == self.expected_net
                    && candidate.is_internally_consistent()
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientOrderId {
    pub value: String,
}

impl ClientOrderId {
    #[must_use]
    pub fn new(bot_id: &str, process_nonce: &str, market_hash: u64, sequence: u64) -> Self {
        let prefix: String = bot_id
            .chars()
            .filter(|character| character.is_ascii_alphanumeric() || *character == '-')
            .take(22)
            .collect();
        Self {
            value: format!("{prefix}-{process_nonce}-{market_hash:08x}-{sequence:010}"),
        }
    }

    #[must_use]
    pub fn is_owned_by(&self, bot_id: &str) -> bool {
        Self::value_is_owned_by(&self.value, bot_id)
    }

    #[must_use]
    pub fn value_is_owned_by(value: &str, bot_id: &str) -> bool {
        let expected_prefix: String = bot_id
            .chars()
            .filter(|character| character.is_ascii_alphanumeric() || *character == '-')
            .take(22)
            .collect();
        let Some((before_sequence, sequence)) = value.rsplit_once('-') else {
            return false;
        };
        let Some((before_market, market_hash)) = before_sequence.rsplit_once('-') else {
            return false;
        };
        let Some((prefix, process_nonce)) = before_market.rsplit_once('-') else {
            return false;
        };
        prefix == expected_prefix
            && sequence.len() >= 10
            && sequence.bytes().all(|byte| byte.is_ascii_digit())
            && (8..=16).contains(&market_hash.len())
            && market_hash.bytes().all(|byte| byte.is_ascii_hexdigit())
            && process_nonce.len() == 10
            && process_nonce.bytes().all(|byte| byte.is_ascii_hexdigit())
    }
}

#[cfg(test)]
mod client_order_id_tests {
    use super::ClientOrderId;

    #[test]
    fn ownership_matches_the_exact_encoded_bot_prefix() {
        let own = ClientOrderId::new("btc-test", "0123456789", 0x1234_abcd, 1);
        let extension = ClientOrderId::new("btc-test-2", "0123456789", 0x1234_abcd, 1);
        assert!(own.is_owned_by("btc-test"));
        assert!(!extension.is_owned_by("btc-test"));
        assert!(!ClientOrderId::value_is_owned_by(
            "btc-test-arbitrary",
            "btc-test"
        ));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedOrder {
    pub bot_id: String,
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub market_ticker: String,
    pub outcome: Outcome,
    pub action: OrderAction,
    pub price: PriceMicros,
    pub requested_quantity: QuantityCenticontracts,
    pub filled_quantity: QuantityCenticontracts,
    pub remaining_quantity: QuantityCenticontracts,
    pub status: OrderStatus,
    pub ambiguity: Ambiguity,
    pub intent_version: u64,
}

impl OwnedOrder {
    #[must_use]
    pub fn effective_open_quantity(&self) -> QuantityCenticontracts {
        self.remaining_quantity
    }

    #[must_use]
    pub fn is_exposure_increasing(&self) -> bool {
        self.action == OrderAction::Buy
            && !matches!(
                self.status,
                OrderStatus::Cancelled | OrderStatus::Rejected | OrderStatus::Filled
            )
    }
}
