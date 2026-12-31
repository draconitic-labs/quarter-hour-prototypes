use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    contract_registry::PriceGrid,
    domain::{
        BookDelta, BookSide, BookSnapshot, ContractSide, KalshiBookState, LiquidityIntent,
        OrderAction, OrderStatus, OwnOrderUpdate, PriceLevel,
    },
};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PriceBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    pub sequence: Option<u64>,
    pub checksum: Option<String>,
}

impl PriceBook {
    pub fn apply_snapshot(&mut self, snapshot: &BookSnapshot, sequence: Option<u64>) {
        self.bids.clear();
        self.asks.clear();
        for level in &snapshot.bids {
            if level.quantity > Decimal::ZERO {
                self.bids.insert(level.price, level.quantity);
            }
        }
        for level in &snapshot.asks {
            if level.quantity > Decimal::ZERO {
                self.asks.insert(level.price, level.quantity);
            }
        }
        self.sequence = sequence;
        self.checksum = snapshot.checksum.clone();
    }

    pub fn apply_delta(&mut self, delta: &BookDelta, sequence: Option<u64>) {
        let levels = match delta.side {
            BookSide::Bid => &mut self.bids,
            BookSide::Ask => &mut self.asks,
        };
        if delta.new_quantity <= Decimal::ZERO {
            levels.remove(&delta.price);
        } else {
            levels.insert(delta.price, delta.new_quantity);
        }
        self.sequence = sequence.or(self.sequence);
        if delta.checksum.is_some() {
            self.checksum = delta.checksum.clone();
        }
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids
            .iter()
            .next_back()
            .map(|(price, quantity)| PriceLevel {
                price: *price,
                quantity: *quantity,
            })
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks.iter().next().map(|(price, quantity)| PriceLevel {
            price: *price,
            quantity: *quantity,
        })
    }

    pub fn midpoint(&self) -> Option<Decimal> {
        Some((self.best_bid()?.price + self.best_ask()?.price) / Decimal::from(2u32))
    }

    pub fn quantity_at(&self, side: BookSide, price: Decimal) -> Option<Decimal> {
        match side {
            BookSide::Bid => self.bids.get(&price).copied(),
            BookSide::Ask => self.asks.get(&price).copied(),
        }
    }

    pub fn spread(&self) -> Option<Decimal> {
        Some(self.best_ask()?.price - self.best_bid()?.price)
    }

    pub fn executable_average(&self, side: BookSide, quantity: Decimal) -> Option<Decimal> {
        if quantity <= Decimal::ZERO {
            return None;
        }
        let mut remaining = quantity;
        let mut notional = Decimal::ZERO;
        match side {
            BookSide::Ask => {
                for (price, available) in &self.asks {
                    let take = remaining.min(*available);
                    notional += take * *price;
                    remaining -= take;
                    if remaining <= Decimal::ZERO {
                        break;
                    }
                }
            }
            BookSide::Bid => {
                for (price, available) in self.bids.iter().rev() {
                    let take = remaining.min(*available);
                    notional += take * *price;
                    remaining -= take;
                    if remaining <= Decimal::ZERO {
                        break;
                    }
                }
            }
        }
        if remaining > Decimal::ZERO {
            None
        } else {
            Some(notional / quantity)
        }
    }

    pub fn visible_depth(&self, side: BookSide) -> Decimal {
        match side {
            BookSide::Bid => self.bids.values().copied().sum(),
            BookSide::Ask => self.asks.values().copied().sum(),
        }
    }

    pub fn levels(&self, side: BookSide) -> Vec<PriceLevel> {
        match side {
            BookSide::Bid => self
                .bids
                .iter()
                .rev()
                .map(|(price, quantity)| PriceLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect(),
            BookSide::Ask => self
                .asks
                .iter()
                .map(|(price, quantity)| PriceLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutablePath {
    YesBuy,
    YesSell,
    NoBuy,
    NoSell,
}

impl ExecutablePath {
    pub fn contract_side(self) -> ContractSide {
        match self {
            Self::YesBuy | Self::YesSell => ContractSide::Yes,
            Self::NoBuy | Self::NoSell => ContractSide::No,
        }
    }

    pub fn action(self) -> OrderAction {
        match self {
            Self::YesBuy | Self::NoBuy => OrderAction::Buy,
            Self::YesSell | Self::NoSell => OrderAction::Sell,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionTier {
    Quantity(Decimal),
    Debit(Decimal),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CumulativeLevel {
    pub price: Decimal,
    pub available_quantity: Decimal,
    pub cumulative_quantity: Decimal,
    pub cumulative_cash: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutableCurve {
    pub path: ExecutablePath,
    pub levels: Vec<CumulativeLevel>,
    pub total_depth: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteFill {
    pub price: Decimal,
    pub quantity: Decimal,
    pub cash: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutableQuote {
    pub path: ExecutablePath,
    pub tier: ExecutionTier,
    pub requested_quantity: Option<Decimal>,
    pub filled_quantity: Decimal,
    pub average_price: Option<Decimal>,
    pub worst_price: Option<Decimal>,
    pub gross_debit: Decimal,
    pub gross_proceeds: Decimal,
    pub available_depth: Decimal,
    pub sufficient: bool,
    pub unused_debit: Decimal,
    pub fills: Vec<QuoteFill>,
}

impl ExecutableCurve {
    fn from_levels(
        path: ExecutablePath,
        levels: Vec<PriceLevel>,
        grid: &PriceGrid,
        quantity_increment: Decimal,
    ) -> Result<Self, ExecutableBookError> {
        let mut cumulative_quantity = Decimal::ZERO;
        let mut cumulative_cash = Decimal::ZERO;
        let mut built = Vec::with_capacity(levels.len());
        for level in levels {
            validate_price(grid, level.price)?;
            validate_quantity(quantity_increment, level.quantity)?;
            cumulative_quantity += level.quantity;
            cumulative_cash += level.price * level.quantity;
            built.push(CumulativeLevel {
                price: level.price,
                available_quantity: level.quantity,
                cumulative_quantity,
                cumulative_cash,
            });
        }
        Ok(Self {
            path,
            levels: built,
            total_depth: cumulative_quantity,
        })
    }

    pub fn quote(
        &self,
        tier: ExecutionTier,
        quantity_increment: Decimal,
    ) -> Result<ExecutableQuote, ExecutableBookError> {
        match tier {
            ExecutionTier::Quantity(quantity) => {
                validate_quantity(quantity_increment, quantity)?;
                Ok(self.quote_quantity(tier, quantity))
            }
            ExecutionTier::Debit(debit) => {
                if self.path.action() != OrderAction::Buy {
                    return Err(ExecutableBookError::DebitTierRequiresBuyPath);
                }
                if debit <= Decimal::ZERO {
                    return Err(ExecutableBookError::InvalidDebit(debit));
                }
                Ok(self.quote_debit(tier, debit, quantity_increment))
            }
        }
    }

    fn quote_quantity(&self, tier: ExecutionTier, requested: Decimal) -> ExecutableQuote {
        let mut remaining = requested;
        let mut fills = Vec::new();
        for level in &self.levels {
            if remaining.is_zero() {
                break;
            }
            let quantity = remaining.min(level.available_quantity);
            fills.push(QuoteFill {
                price: level.price,
                quantity,
                cash: level.price * quantity,
            });
            remaining -= quantity;
        }
        self.finish_quote(
            tier,
            Some(requested),
            Decimal::ZERO,
            fills,
            remaining.is_zero(),
        )
    }

    fn quote_debit(
        &self,
        tier: ExecutionTier,
        debit: Decimal,
        quantity_increment: Decimal,
    ) -> ExecutableQuote {
        let mut remaining_cash = debit;
        let mut fills = Vec::new();
        for level in &self.levels {
            if remaining_cash <= Decimal::ZERO {
                break;
            }
            let affordable = round_quantity_down(
                (remaining_cash / level.price).min(level.available_quantity),
                quantity_increment,
            );
            if affordable <= Decimal::ZERO {
                break;
            }
            let cash = affordable * level.price;
            fills.push(QuoteFill {
                price: level.price,
                quantity: affordable,
                cash,
            });
            remaining_cash -= cash;
            if affordable < level.available_quantity {
                break;
            }
        }
        let filled_quantity = fills.iter().map(|fill| fill.quantity).sum::<Decimal>();
        let exhausted = self.total_depth == filled_quantity;
        let smallest_next_fill = self
            .levels
            .last()
            .map(|level| level.price * quantity_increment);
        let sufficient = filled_quantity > Decimal::ZERO
            && (!exhausted
                || smallest_next_fill
                    .map(|minimum| remaining_cash < minimum)
                    .unwrap_or(false));
        self.finish_quote(
            tier,
            None,
            remaining_cash.max(Decimal::ZERO),
            fills,
            sufficient,
        )
    }

    fn finish_quote(
        &self,
        tier: ExecutionTier,
        requested_quantity: Option<Decimal>,
        unused_debit: Decimal,
        fills: Vec<QuoteFill>,
        sufficient: bool,
    ) -> ExecutableQuote {
        let filled_quantity = fills.iter().map(|fill| fill.quantity).sum::<Decimal>();
        let cash = fills.iter().map(|fill| fill.cash).sum::<Decimal>();
        let average_price = (filled_quantity > Decimal::ZERO).then(|| cash / filled_quantity);
        let worst_price = fills.last().map(|fill| fill.price);
        let (gross_debit, gross_proceeds) = match self.path.action() {
            OrderAction::Buy => (cash, Decimal::ZERO),
            OrderAction::Sell => (Decimal::ZERO, cash),
        };
        ExecutableQuote {
            path: self.path,
            tier,
            requested_quantity,
            filled_quantity,
            average_price,
            worst_price,
            gross_debit,
            gross_proceeds,
            available_depth: self.total_depth,
            sufficient,
            unused_debit,
            fills,
        }
    }

    pub fn best_price(&self) -> Option<Decimal> {
        self.levels.first().map(|level| level.price)
    }

    pub fn full_depth_impact(&self) -> Option<Decimal> {
        Some((self.levels.last()?.price - self.levels.first()?.price).abs())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SideLiquidity {
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub spread: Option<Decimal>,
    pub bid_depth: Decimal,
    pub ask_depth: Decimal,
    pub buy_full_depth_impact: Option<Decimal>,
    pub sell_full_depth_impact: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueKnowledge {
    Unknown {
        reason: String,
    },
    Estimated {
        quantity_ahead: Decimal,
        source_event_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnOrderLiquidity {
    pub order_id: String,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub price: Decimal,
    pub remaining_quantity: Decimal,
    pub queue: QueueKnowledge,
    pub source_event_id: String,
    pub observed_monotonic_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutableMicrostructure {
    pub source_event_id: String,
    pub observed_monotonic_ns: u64,
    pub yes: SideLiquidity,
    pub no: SideLiquidity,
    pub depleted_by_path: BTreeMap<ExecutablePath, Decimal>,
    pub replenished_by_path: BTreeMap<ExecutablePath, Decimal>,
    pub own_orders: BTreeMap<String, OwnOrderLiquidity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutableMarketState {
    pub market_ticker: String,
    pub quantity_increment: Decimal,
    pub curves: BTreeMap<ExecutablePath, ExecutableCurve>,
    pub microstructure: ExecutableMicrostructure,
}

impl ExecutableMarketState {
    pub fn from_binary_book(
        book: &KalshiBookState,
        grid: &PriceGrid,
        quantity_increment: Decimal,
        source_event_id: impl Into<String>,
        observed_monotonic_ns: u64,
    ) -> Result<Self, ExecutableBookError> {
        if !book.synchronized {
            return Err(ExecutableBookError::Unsynchronized);
        }
        validate_quantity_increment(quantity_increment)?;
        let yes_bids = canonical_levels(&book.yes_bids, true, grid, quantity_increment)?;
        let no_bids = canonical_levels(&book.no_bids, true, grid, quantity_increment)?;
        let yes_asks = complement_levels(&no_bids, grid, quantity_increment)?;
        let no_asks = complement_levels(&yes_bids, grid, quantity_increment)?;
        validate_optional_asks(&book.yes_asks, &yes_asks, grid, quantity_increment)?;
        validate_optional_asks(&book.no_asks, &no_asks, grid, quantity_increment)?;

        let mut curves = BTreeMap::new();
        curves.insert(
            ExecutablePath::YesBuy,
            ExecutableCurve::from_levels(
                ExecutablePath::YesBuy,
                yes_asks,
                grid,
                quantity_increment,
            )?,
        );
        curves.insert(
            ExecutablePath::YesSell,
            ExecutableCurve::from_levels(
                ExecutablePath::YesSell,
                yes_bids,
                grid,
                quantity_increment,
            )?,
        );
        curves.insert(
            ExecutablePath::NoBuy,
            ExecutableCurve::from_levels(ExecutablePath::NoBuy, no_asks, grid, quantity_increment)?,
        );
        curves.insert(
            ExecutablePath::NoSell,
            ExecutableCurve::from_levels(
                ExecutablePath::NoSell,
                no_bids,
                grid,
                quantity_increment,
            )?,
        );
        let source_event_id = source_event_id.into();
        let yes = side_liquidity(&curves, ContractSide::Yes);
        let no = side_liquidity(&curves, ContractSide::No);
        Ok(Self {
            market_ticker: book.market_ticker.clone(),
            quantity_increment,
            curves,
            microstructure: ExecutableMicrostructure {
                source_event_id,
                observed_monotonic_ns,
                yes,
                no,
                depleted_by_path: BTreeMap::new(),
                replenished_by_path: BTreeMap::new(),
                own_orders: BTreeMap::new(),
            },
        })
    }

    pub fn update(
        &mut self,
        book: &KalshiBookState,
        grid: &PriceGrid,
        source_event_id: impl Into<String>,
        observed_monotonic_ns: u64,
    ) -> Result<(), ExecutableBookError> {
        let own_orders = self.microstructure.own_orders.clone();
        let previous_curves = self.curves.clone();
        let mut next = Self::from_binary_book(
            book,
            grid,
            self.quantity_increment,
            source_event_id,
            observed_monotonic_ns,
        )?;
        next.microstructure.own_orders = own_orders;
        for (path, curve) in &next.curves {
            let prior = previous_curves.get(path);
            let (depleted, replenished) = level_quantity_changes(prior, curve);
            if depleted > Decimal::ZERO {
                next.microstructure.depleted_by_path.insert(*path, depleted);
            }
            if replenished > Decimal::ZERO {
                next.microstructure
                    .replenished_by_path
                    .insert(*path, replenished);
            }
        }
        *self = next;
        Ok(())
    }

    pub fn curve(&self, path: ExecutablePath) -> &ExecutableCurve {
        self.curves
            .get(&path)
            .expect("all four executable paths are constructed together")
    }

    pub fn quote(
        &self,
        path: ExecutablePath,
        tier: ExecutionTier,
    ) -> Result<ExecutableQuote, ExecutableBookError> {
        self.curve(path).quote(tier, self.quantity_increment)
    }

    pub fn quote_age_ns(&self, now_monotonic_ns: u64) -> u64 {
        now_monotonic_ns.saturating_sub(self.microstructure.observed_monotonic_ns)
    }

    pub fn observe_own_order(
        &mut self,
        order: &OwnOrderUpdate,
        source_event_id: impl Into<String>,
        observed_monotonic_ns: u64,
    ) {
        if matches!(
            order.status,
            OrderStatus::CancelAcknowledged
                | OrderStatus::Replaced
                | OrderStatus::Filled
                | OrderStatus::Rejected
        ) || order.remaining_quantity <= Decimal::ZERO
        {
            self.microstructure.own_orders.remove(&order.order_id);
            return;
        }
        self.microstructure.own_orders.insert(
            order.order_id.clone(),
            OwnOrderLiquidity {
                order_id: order.order_id.clone(),
                contract_side: order.contract_side,
                action: order.action,
                price: order.price_dollars,
                remaining_quantity: order.remaining_quantity,
                queue: QueueKnowledge::Unknown {
                    reason: "public depth does not prove price-time queue position".into(),
                },
                source_event_id: source_event_id.into(),
                observed_monotonic_ns,
            },
        );
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum ExecutableBookError {
    #[error("executable book is not synchronized")]
    Unsynchronized,
    #[error("price {0} is outside the market price grid")]
    PriceOutsideGrid(Decimal),
    #[error("price {0} is not aligned to a valid market level")]
    PriceOffGrid(Decimal),
    #[error("quantity increment {0} is invalid")]
    InvalidQuantityIncrement(Decimal),
    #[error("quantity {0} must be positive and aligned to the market increment")]
    InvalidQuantity(Decimal),
    #[error("debit {0} must be positive")]
    InvalidDebit(Decimal),
    #[error("a debit tier is meaningful only for a buy path")]
    DebitTierRequiresBuyPath,
    #[error("explicit ask levels conflict with bid-derived complementary levels")]
    InconsistentComplement,
    #[error("no valid price exists in the requested rounding direction")]
    NoPriceInRoundingDirection,
}

pub fn validate_price(grid: &PriceGrid, price: Decimal) -> Result<(), ExecutableBookError> {
    if price < grid.minimum || price > grid.maximum {
        return Err(ExecutableBookError::PriceOutsideGrid(price));
    }
    let valid = if grid.levels.is_empty() {
        grid.increment > Decimal::ZERO
            && ((price - grid.minimum) / grid.increment).fract().is_zero()
    } else {
        grid.levels.contains(&price)
    };
    if valid {
        Ok(())
    } else {
        Err(ExecutableBookError::PriceOffGrid(price))
    }
}

pub fn validate_quantity(increment: Decimal, quantity: Decimal) -> Result<(), ExecutableBookError> {
    validate_quantity_increment(increment)?;
    if quantity <= Decimal::ZERO || (quantity / increment).fract() != Decimal::ZERO {
        Err(ExecutableBookError::InvalidQuantity(quantity))
    } else {
        Ok(())
    }
}

pub fn round_quantity_down(value: Decimal, increment: Decimal) -> Decimal {
    if increment <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    (value / increment).floor() * increment
}

pub fn round_order_price(
    grid: &PriceGrid,
    value: Decimal,
    action: OrderAction,
    liquidity: LiquidityIntent,
) -> Result<Decimal, ExecutableBookError> {
    if validate_price(grid, value).is_ok() {
        return Ok(value);
    }
    let round_up = matches!(
        (action, liquidity),
        (
            OrderAction::Buy,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap
        ) | (
            OrderAction::Sell,
            LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit
        )
    );
    let levels: Vec<Decimal> = if grid.levels.is_empty() {
        let mut levels = Vec::new();
        let mut price = grid.minimum;
        while price <= grid.maximum {
            levels.push(price);
            price += grid.increment;
        }
        levels
    } else {
        let mut levels = grid.levels.clone();
        levels.sort();
        levels.dedup();
        levels
    };
    if round_up {
        levels
            .into_iter()
            .find(|price| *price >= value)
            .ok_or(ExecutableBookError::NoPriceInRoundingDirection)
    } else {
        levels
            .into_iter()
            .rev()
            .find(|price| *price <= value)
            .ok_or(ExecutableBookError::NoPriceInRoundingDirection)
    }
}

fn validate_quantity_increment(increment: Decimal) -> Result<(), ExecutableBookError> {
    if increment > Decimal::ZERO {
        Ok(())
    } else {
        Err(ExecutableBookError::InvalidQuantityIncrement(increment))
    }
}

fn canonical_levels(
    levels: &[PriceLevel],
    descending: bool,
    grid: &PriceGrid,
    quantity_increment: Decimal,
) -> Result<Vec<PriceLevel>, ExecutableBookError> {
    let mut grouped = BTreeMap::<Decimal, Decimal>::new();
    for level in levels {
        validate_price(grid, level.price)?;
        validate_quantity(quantity_increment, level.quantity)?;
        *grouped.entry(level.price).or_default() += level.quantity;
    }
    let mut result: Vec<_> = grouped
        .into_iter()
        .map(|(price, quantity)| PriceLevel { price, quantity })
        .collect();
    if descending {
        result.reverse();
    }
    Ok(result)
}

fn complement_levels(
    bids: &[PriceLevel],
    grid: &PriceGrid,
    quantity_increment: Decimal,
) -> Result<Vec<PriceLevel>, ExecutableBookError> {
    let levels: Vec<_> = bids
        .iter()
        .map(|level| PriceLevel {
            price: Decimal::ONE - level.price,
            quantity: level.quantity,
        })
        .collect();
    canonical_levels(&levels, false, grid, quantity_increment)
}

fn validate_optional_asks(
    observed: &[PriceLevel],
    derived: &[PriceLevel],
    grid: &PriceGrid,
    quantity_increment: Decimal,
) -> Result<(), ExecutableBookError> {
    if observed.is_empty() {
        return Ok(());
    }
    let observed = canonical_levels(observed, false, grid, quantity_increment)?;
    if observed.len() != derived.len()
        || observed
            .iter()
            .zip(derived)
            .any(|(left, right)| left.price != right.price || left.quantity != right.quantity)
    {
        Err(ExecutableBookError::InconsistentComplement)
    } else {
        Ok(())
    }
}

fn side_liquidity(
    curves: &BTreeMap<ExecutablePath, ExecutableCurve>,
    side: ContractSide,
) -> SideLiquidity {
    let (buy, sell) = match side {
        ContractSide::Yes => (ExecutablePath::YesBuy, ExecutablePath::YesSell),
        ContractSide::No => (ExecutablePath::NoBuy, ExecutablePath::NoSell),
    };
    let buy = curves.get(&buy).expect("buy curve exists");
    let sell = curves.get(&sell).expect("sell curve exists");
    let best_bid = sell.best_price();
    let best_ask = buy.best_price();
    SideLiquidity {
        best_bid,
        best_ask,
        spread: best_bid.zip(best_ask).map(|(bid, ask)| ask - bid),
        bid_depth: sell.total_depth,
        ask_depth: buy.total_depth,
        buy_full_depth_impact: buy.full_depth_impact(),
        sell_full_depth_impact: sell.full_depth_impact(),
    }
}

fn level_quantity_changes(
    previous: Option<&ExecutableCurve>,
    current: &ExecutableCurve,
) -> (Decimal, Decimal) {
    let previous: BTreeMap<_, _> = previous
        .into_iter()
        .flat_map(|curve| &curve.levels)
        .map(|level| (level.price, level.available_quantity))
        .collect();
    let current: BTreeMap<_, _> = current
        .levels
        .iter()
        .map(|level| (level.price, level.available_quantity))
        .collect();
    let mut depleted = Decimal::ZERO;
    let mut replenished = Decimal::ZERO;
    let prices: BTreeSet<_> = previous.keys().chain(current.keys()).copied().collect();
    for price in prices {
        let before = previous.get(&price).copied().unwrap_or(Decimal::ZERO);
        let after = current.get(&price).copied().unwrap_or(Decimal::ZERO);
        if after < before {
            depleted += before - after;
        } else if after > before {
            replenished += after - before;
        }
    }
    (depleted, replenished)
}
