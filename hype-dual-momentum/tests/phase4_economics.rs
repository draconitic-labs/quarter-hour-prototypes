#[path = "common/phase1.rs"]
mod common;

use chrono::Utc;
use kalshi_hype_dual_momentum_bot::{
    account::{
        ExactLedger, FeeAccumulatorBook, LedgerFill, LiquidityRole, QuadraticFeeModel,
    },
    contract_registry::{PriceConvention, PriceGrid},
    domain::{
        ContinuityState, ContractSide, EventMetadata, EventPriority, KalshiBookState,
        LiquidityIntent, NormalizedEvent, NormalizedEventKind, OrderAction, OrderStatus,
        OwnOrderUpdate, PriceLevel, SourceRole,
    },
    order_book::{
        round_order_price, validate_price, validate_quantity, ExecutableBookError,
        ExecutableMarketState, ExecutablePath, ExecutionTier, QueueKnowledge,
    },
    state::BotState,
};
use rust_decimal::Decimal;
use uuid::Uuid;

fn d(value: &str) -> Decimal {
    common::decimal(value)
}

fn fee_model() -> QuadraticFeeModel {
    QuadraticFeeModel {
        fee_type: "quadratic_contract_fee".into(),
        maker_coefficient: d("0.0175"),
        taker_coefficient: d("0.07"),
        multiplier: Decimal::ONE,
        centicent_increment: d("0.0001"),
        balance_increment: d("0.01"),
        rebate_increment: d("0.01"),
        source_hash: "authoritative-fee-fixture".into(),
    }
}

fn no_fee_model() -> QuadraticFeeModel {
    QuadraticFeeModel {
        maker_coefficient: Decimal::ZERO,
        taker_coefficient: Decimal::ZERO,
        ..fee_model()
    }
}

fn grid() -> PriceGrid {
    common::contract(0).price_grid
}

fn level(price: &str, quantity: &str) -> PriceLevel {
    PriceLevel {
        price: d(price),
        quantity: d(quantity),
    }
}

fn asymmetric_book() -> KalshiBookState {
    KalshiBookState {
        market_ticker: "KXHYPE15M-M0".into(),
        yes_bids: vec![level("0.60", "2"), level("0.58", "3")],
        yes_asks: vec![level("0.65", "1"), level("0.70", "4")],
        no_bids: vec![level("0.35", "1"), level("0.30", "4")],
        no_asks: vec![level("0.40", "2"), level("0.42", "3")],
        synchronized: true,
        sequence: Some(7),
    }
}

fn market_state(book: &KalshiBookState, event_id: &str, monotonic_ns: u64) -> ExecutableMarketState {
    ExecutableMarketState::from_binary_book(
        book,
        &grid(),
        Decimal::ONE,
        event_id,
        monotonic_ns,
    )
    .expect("valid executable fixture")
}

#[test]
fn four_quantity_specific_curves_match_hand_calculated_multilevel_economics() {
    let market = market_state(&asymmetric_book(), "book-7", 100);
    let cases = [
        (ExecutablePath::YesBuy, "3", "2.05", "0.70"),
        (ExecutablePath::YesSell, "4", "2.36", "0.58"),
        (ExecutablePath::NoBuy, "4", "1.64", "0.42"),
        (ExecutablePath::NoSell, "3", "0.95", "0.30"),
    ];
    for (path, quantity, cash, worst) in cases {
        let quote = market
            .quote(path, ExecutionTier::Quantity(d(quantity)))
            .unwrap();
        assert!(quote.sufficient);
        assert_eq!(quote.filled_quantity, d(quantity));
        assert_eq!(quote.worst_price, Some(d(worst)));
        assert_eq!(quote.gross_debit + quote.gross_proceeds, d(cash));
        assert_eq!(
            quote.average_price,
            Some(d(cash) / d(quantity)),
            "average must be cash divided by the exact walked quantity"
        );
    }

    let debit = market
        .quote(ExecutablePath::YesBuy, ExecutionTier::Debit(d("1.35")))
        .unwrap();
    assert!(debit.sufficient);
    assert_eq!(debit.filled_quantity, d("2"));
    assert_eq!(debit.gross_debit, d("1.35"));
    assert_eq!(debit.unused_debit, Decimal::ZERO);
}

#[test]
fn complements_are_derived_level_by_level_and_depth_insufficiency_is_visible() {
    let market = market_state(&asymmetric_book(), "book-asymmetric", 100);
    let yes_buy = market.curve(ExecutablePath::YesBuy);
    assert_eq!(yes_buy.levels[0].price, Decimal::ONE - d("0.35"));
    assert_eq!(yes_buy.levels[0].available_quantity, d("1"));
    assert_eq!(yes_buy.levels[1].price, Decimal::ONE - d("0.30"));
    assert_eq!(yes_buy.total_depth, d("5"));

    let no_buy = market.curve(ExecutablePath::NoBuy);
    assert_eq!(no_buy.levels[0].price, Decimal::ONE - d("0.60"));
    assert_eq!(no_buy.levels[0].available_quantity, d("2"));
    assert_eq!(no_buy.total_depth, d("5"));

    let insufficient = market
        .quote(ExecutablePath::YesBuy, ExecutionTier::Quantity(d("6")))
        .unwrap();
    assert!(!insufficient.sufficient);
    assert_eq!(insufficient.filled_quantity, d("5"));
    assert_eq!(insufficient.available_depth, d("5"));

    let mut inconsistent = asymmetric_book();
    inconsistent.yes_asks[0].quantity = d("2");
    assert_eq!(
        ExecutableMarketState::from_binary_book(&inconsistent, &grid(), Decimal::ONE, "bad", 1)
            .unwrap_err(),
        ExecutableBookError::InconsistentComplement
    );
}

#[test]
fn fixed_point_validation_and_side_aware_rounding_cover_grid_boundaries() {
    let tapered = PriceGrid {
        minimum: d("0.01"),
        maximum: d("0.99"),
        increment: d("0.01"),
        levels: vec![d("0.01"), d("0.02"), d("0.03"), d("0.10"), d("0.99")],
        convention: PriceConvention::Dollars,
    };
    for price in &tapered.levels {
        assert!(validate_price(&tapered, *price).is_ok());
    }
    assert_eq!(
        validate_price(&tapered, d("0.025")).unwrap_err(),
        ExecutableBookError::PriceOffGrid(d("0.025"))
    );
    assert!(validate_price(&tapered, Decimal::ZERO).is_err());
    assert!(validate_price(&tapered, Decimal::ONE).is_err());
    assert!(validate_quantity(d("0.01"), d("1.23")).is_ok());
    assert!(validate_quantity(d("0.01"), d("1.235")).is_err());
    assert!(validate_quantity(d("0.01"), Decimal::ZERO).is_err());
    assert!(validate_quantity(Decimal::ZERO, Decimal::ONE).is_err());

    let uniform = grid();
    for level in &uniform.levels {
        assert!(validate_price(&uniform, *level).is_ok());
    }
    for hundredths in 1..99 {
        let off_grid = Decimal::new(hundredths * 10 + 5, 3);
        assert!(validate_price(&uniform, off_grid).is_err());
    }

    let value = d("0.025");
    assert_eq!(
        round_order_price(
            &tapered,
            value,
            OrderAction::Buy,
            LiquidityIntent::TakerCap
        )
        .unwrap(),
        d("0.03")
    );
    assert_eq!(
        round_order_price(
            &tapered,
            value,
            OrderAction::Buy,
            LiquidityIntent::PostOnly
        )
        .unwrap(),
        d("0.02")
    );
    assert_eq!(
        round_order_price(
            &tapered,
            value,
            OrderAction::Sell,
            LiquidityIntent::TakerCap
        )
        .unwrap(),
        d("0.02")
    );
    assert_eq!(
        round_order_price(
            &tapered,
            value,
            OrderAction::Sell,
            LiquidityIntent::PostOnly
        )
        .unwrap(),
        d("0.03")
    );
}

#[test]
fn fee_type_multiplier_and_maker_taker_formulas_are_exact_fixed_point() {
    let model = fee_model();
    assert_eq!(
        model
            .raw_trade_fee(d("0.50"), d("0.30"), LiquidityRole::Taker)
            .unwrap(),
        d("0.00525")
    );
    assert_eq!(
        model
            .raw_trade_fee(d("0.50"), d("0.30"), LiquidityRole::Maker)
            .unwrap(),
        d("0.0013125")
    );
    let mut half = model.clone();
    half.multiplier = d("0.5");
    assert_eq!(
        half.raw_trade_fee(d("0.50"), d("0.30"), LiquidityRole::Taker)
            .unwrap(),
        d("0.002625")
    );

    let mut fees = FeeAccumulatorBook::default();
    let taker = fees
        .apply_fill(
            &model,
            "taker",
            OrderAction::Buy,
            d("0.50"),
            d("0.30"),
            LiquidityRole::Taker,
        )
        .unwrap();
    let maker = fees
        .apply_fill(
            &model,
            "maker",
            OrderAction::Buy,
            d("0.50"),
            d("0.30"),
            LiquidityRole::Maker,
        )
        .unwrap();
    assert_eq!(taker.trade_fee, d("0.0053"));
    assert_eq!(maker.trade_fee, d("0.0014"));
}

#[test]
fn authoritative_rounding_examples_accumulate_rebate_and_preserve_fee_groups() {
    let model = fee_model();
    let mut fees = FeeAccumulatorBook::default();
    let first = fees
        .apply_fill_with_raw_trade_fee(
            &model,
            "subpenny",
            OrderAction::Buy,
            d("0.055"),
            Decimal::ONE,
            LiquidityRole::Taker,
            d("0.0085"),
        )
        .unwrap();
    assert_eq!(first.trade_fee, d("0.0085"));
    assert_eq!(first.rounding_fee, d("0.0065"));
    assert_eq!(first.rebate, Decimal::ZERO);
    assert_eq!(first.net_fee, d("0.0150"));
    assert_eq!(first.balance_change, d("-0.07"));

    let second = fees
        .apply_fill_with_raw_trade_fee(
            &model,
            "subpenny",
            OrderAction::Buy,
            d("0.055"),
            Decimal::ONE,
            LiquidityRole::Maker,
            d("0.0085"),
        )
        .unwrap();
    assert_eq!(second.rebate, d("0.01"));
    assert_eq!(second.net_fee, d("0.0050"));
    assert_eq!(second.accumulator_after, d("0.0030"));
    assert_eq!(second.balance_change, d("-0.07"));
    assert_eq!(second.net_cash_change, d("-0.06"));
    assert_eq!(second.fee_group_id, first.fee_group_id);

    let mut ledger = ExactLedger::new("fee-ledger");
    ledger
        .apply_fill(LedgerFill {
            fill_id: "subpenny-fill-1".into(),
            order_id: "subpenny".into(),
            contract_side: ContractSide::Yes,
            action: OrderAction::Buy,
            price: d("0.055"),
            quantity: Decimal::ONE,
            fees: first.clone(),
        })
        .unwrap();
    ledger
        .apply_fill(LedgerFill {
            fill_id: "subpenny-fill-2".into(),
            order_id: "subpenny".into(),
            contract_side: ContractSide::Yes,
            action: OrderAction::Buy,
            price: d("0.055"),
            quantity: Decimal::ONE,
            fees: second.clone(),
        })
        .unwrap();
    assert_eq!(ledger.realized_cash, d("-0.13"));
    assert_eq!(ledger.purchase_debits, d("0.11"));
    assert_eq!(ledger.trade_fees, d("0.0170"));
    assert_eq!(ledger.rounding_fees, d("0.0130"));
    assert_eq!(ledger.rebates, d("0.01"));

    fees.replace_order("subpenny", "amended", true);
    let amended = fees
        .apply_fill_with_raw_trade_fee(
            &model,
            "amended",
            OrderAction::Buy,
            d("0.055"),
            Decimal::ONE,
            LiquidityRole::Maker,
            d("0.0085"),
        )
        .unwrap();
    assert_eq!(amended.fee_group_id, "subpenny");
    assert_eq!(amended.accumulator_after, d("0.0095"));

    fees.replace_order("amended", "cancel-replace", false);
    let replaced = fees
        .apply_fill_with_raw_trade_fee(
            &model,
            "cancel-replace",
            OrderAction::Buy,
            d("0.055"),
            Decimal::ONE,
            LiquidityRole::Taker,
            d("0.0085"),
        )
        .unwrap();
    assert_eq!(replaced.fee_group_id, "cancel-replace");
    assert_eq!(replaced.accumulator_after, d("0.0065"));

    let mut fractional = FeeAccumulatorBook::default();
    let expected = [
        (d("0.009597"), Decimal::ZERO, d("0.010097")),
        (d("0.009194"), d("0.01"), d("0.000097")),
        (d("0.008791"), d("0.01"), d("0.000097")),
    ];
    for (accumulator, rebate, net_fee) in expected {
        let fill = fractional
            .apply_fill_with_raw_trade_fee(
                &model,
                "fractional-subpenny",
                OrderAction::Buy,
                d("0.3301"),
                d("0.03"),
                LiquidityRole::Taker,
                d("0.0005"),
            )
            .unwrap();
        assert_eq!(fill.rounding_fee, d("0.009597"));
        assert_eq!(fill.accumulator_after, accumulator);
        assert_eq!(fill.rebate, rebate);
        assert_eq!(fill.net_fee, net_fee);
        assert_eq!(fill.balance_change, d("-0.02"));
        assert_eq!(fill.net_cash_change, d("-0.02") + rebate);
    }
}

fn metadata(source: &str, monotonic_ns: u64) -> EventMetadata {
    EventMetadata {
        event_id: Uuid::new_v4(),
        source_id: source.into(),
        connection_id: "fixture".into(),
        priority: EventPriority::Critical,
        roles: vec![SourceRole::KalshiMarket],
        source_time: None,
        exchange_time: None,
        receive_time: Utc::now(),
        receive_unix_ns: monotonic_ns,
        monotonic_ns,
        sequence: Some(monotonic_ns),
        continuity: ContinuityState::Continuous,
        queue_age_ms: 0,
        parents: Vec::new(),
        schema_version: 1,
    }
}

fn event(source: &str, monotonic_ns: u64, kind: NormalizedEventKind) -> NormalizedEvent {
    NormalizedEvent {
        metadata: metadata(source, monotonic_ns),
        kind,
    }
}

#[test]
fn causal_book_and_own_order_events_update_microstructure_with_provenance() {
    let mut state = BotState::new();
    state.apply(&event(
        "contract",
        1,
        NormalizedEventKind::ContractGeneration(common::contract(0)),
    ));
    state.apply(&event(
        "book",
        100,
        NormalizedEventKind::KalshiBook(asymmetric_book()),
    ));
    let paths = state
        .kalshi_executable
        .executable_paths
        .as_ref()
        .expect("curves built by the reducer");
    assert_eq!(paths.quote_age_ns(150), 50);
    assert_eq!(paths.microstructure.yes.spread, Some(d("0.05")));
    assert_eq!(paths.microstructure.no.spread, Some(d("0.05")));
    assert_eq!(paths.microstructure.yes.bid_depth, d("5"));
    assert_eq!(paths.microstructure.yes.ask_depth, d("5"));
    assert_eq!(paths.microstructure.yes.buy_full_depth_impact, Some(d("0.05")));
    assert_eq!(paths.microstructure.yes.sell_full_depth_impact, Some(d("0.02")));
    assert!(!paths.microstructure.source_event_id.is_empty());

    state.apply(&event(
        "account",
        120,
        NormalizedEventKind::OwnOrder(OwnOrderUpdate {
            order_id: "own-1".into(),
            client_order_id: "client-1".into(),
            market_ticker: "KXHYPE15M-M0".into(),
            contract_side: ContractSide::Yes,
            action: OrderAction::Buy,
            price_dollars: d("0.59"),
            original_quantity: Decimal::ONE,
            filled_quantity: Decimal::ZERO,
            remaining_quantity: Decimal::ONE,
            status: OrderStatus::Resting,
        }),
    ));
    let own = &state
        .kalshi_executable
        .executable_paths
        .as_ref()
        .unwrap()
        .microstructure
        .own_orders["own-1"];
    assert_eq!(own.observed_monotonic_ns, 120);
    assert!(matches!(own.queue, QueueKnowledge::Unknown { .. }));

    let mut changed = asymmetric_book();
    changed.yes_bids[0].quantity = d("1");
    changed.no_asks[0].quantity = d("1");
    changed.no_bids[0].quantity = d("2");
    changed.yes_asks[0].quantity = d("2");
    state.apply(&event(
        "book",
        200,
        NormalizedEventKind::KalshiBook(changed),
    ));
    let paths = state.kalshi_executable.executable_paths.as_ref().unwrap();
    assert_eq!(
        paths.microstructure.depleted_by_path[&ExecutablePath::YesSell],
        Decimal::ONE
    );
    assert_eq!(
        paths.microstructure.replenished_by_path[&ExecutablePath::YesBuy],
        Decimal::ONE
    );
    assert!(paths.microstructure.own_orders.contains_key("own-1"));
}

fn zero_fee(
    fees: &mut FeeAccumulatorBook,
    order_id: &str,
    action: OrderAction,
    price: Decimal,
    quantity: Decimal,
) -> kalshi_hype_dual_momentum_bot::account::FeeBreakdown {
    fees
        .apply_fill(
            &no_fee_model(),
            order_id,
            action,
            price,
            quantity,
            LiquidityRole::Taker,
        )
        .unwrap()
}

fn ledger_fill(
    fees: &mut FeeAccumulatorBook,
    fill_id: &str,
    order_id: &str,
    side: ContractSide,
    action: OrderAction,
    price: &str,
    quantity: &str,
) -> LedgerFill {
    let price = d(price);
    let quantity = d(quantity);
    LedgerFill {
        fill_id: fill_id.into(),
        order_id: order_id.into(),
        contract_side: side,
        action,
        price,
        quantity,
        fees: zero_fee(fees, order_id, action, price, quantity),
    }
}

#[test]
fn exact_ledger_reconciles_buys_partial_sells_flips_adjustments_and_settlement() {
    let mut fee_book = FeeAccumulatorBook::default();
    let mut ledger = ExactLedger::new("KXHYPE15M-M0");
    ledger
        .apply_fill(ledger_fill(
            &mut fee_book,
            "fill-buy-yes",
            "buy-yes",
            ContractSide::Yes,
            OrderAction::Buy,
            "0.30",
            "2",
        ))
        .unwrap();
    ledger
        .apply_fill(ledger_fill(
            &mut fee_book,
            "fill-sell-yes",
            "sell-yes",
            ContractSide::Yes,
            OrderAction::Sell,
            "0.60",
            "1",
        ))
        .unwrap();
    ledger
        .apply_fill(ledger_fill(
            &mut fee_book,
            "fill-buy-no",
            "buy-no",
            ContractSide::No,
            OrderAction::Buy,
            "0.40",
            "1",
        ))
        .unwrap();
    ledger.apply_adjustment(d("0.02"));

    assert_eq!(ledger.purchase_debits, d("1.00"));
    assert_eq!(ledger.sale_proceeds, d("0.60"));
    assert_eq!(ledger.realized_cash, d("-0.38"));
    assert_eq!(ledger.realized_trading_pnl, d("0.30"));
    assert_eq!(ledger.gross_yes, Decimal::ONE);
    assert_eq!(ledger.gross_no, Decimal::ONE);
    assert_eq!(ledger.net_directional, Decimal::ZERO);
    assert_eq!(ledger.payout_vector().if_yes, Decimal::ONE);
    assert_eq!(ledger.payout_vector().if_no, Decimal::ONE);
    assert_eq!(ledger.settlement_scenarios().cash_if_yes, d("0.62"));
    assert_eq!(ledger.settlement_scenarios().cash_if_no, d("0.62"));

    let payout = ledger.apply_settlement(ContractSide::Yes);
    assert_eq!(payout, Decimal::ONE);
    assert_eq!(ledger.realized_cash, d("0.62"));
    assert_eq!(ledger.gross_yes, Decimal::ZERO);
    assert_eq!(ledger.gross_no, Decimal::ZERO);
}

#[test]
fn ledger_fill_identity_is_idempotent_and_sells_cannot_exceed_gross_inventory() {
    let mut fees = FeeAccumulatorBook::default();
    let mut ledger = ExactLedger::new("M");
    let buy = ledger_fill(
        &mut fees,
        "buy-fill",
        "buy-order",
        ContractSide::Yes,
        OrderAction::Buy,
        "0.30",
        "1",
    );
    ledger.apply_fill(buy.clone()).unwrap();
    ledger.apply_fill(buy).unwrap();
    assert_eq!(ledger.gross_yes, Decimal::ONE);
    assert_eq!(ledger.fills_by_id.len(), 1);

    let excessive_sell = ledger_fill(
        &mut fees,
        "sell-fill",
        "sell-order",
        ContractSide::Yes,
        OrderAction::Sell,
        "0.60",
        "2",
    );
    assert!(ledger.apply_fill(excessive_sell).is_err());
    assert_eq!(ledger.gross_yes, Decimal::ONE);
}

#[test]
fn equal_net_different_gross_portfolios_retain_distinct_payout_and_liquidation_state() {
    let mut fees = FeeAccumulatorBook::default();
    let flat = ExactLedger::new("M");
    let mut paired = ExactLedger::new("M");
    paired
        .apply_fill(ledger_fill(
            &mut fees,
            "yes",
            "yes-order",
            ContractSide::Yes,
            OrderAction::Buy,
            "0.30",
            "2",
        ))
        .unwrap();
    paired
        .apply_fill(ledger_fill(
            &mut fees,
            "no",
            "no-order",
            ContractSide::No,
            OrderAction::Buy,
            "0.40",
            "2",
        ))
        .unwrap();
    assert_eq!(flat.net_directional, paired.net_directional);
    assert_ne!(flat.gross_yes, paired.gross_yes);
    assert_ne!(flat.gross_no, paired.gross_no);
    assert_ne!(flat.payout_vector(), paired.payout_vector());

    let market = market_state(&asymmetric_book(), "mark", 1);
    let mark = paired
        .executable_liquidation_mark(&market, &no_fee_model(), LiquidityRole::Taker)
        .unwrap();
    assert!(mark.sufficient_depth);
    assert_eq!(mark.yes_proceeds, d("1.20"));
    assert_eq!(mark.no_proceeds, d("0.65"));
    assert_eq!(mark.total_proceeds, d("1.85"));
    assert_eq!(mark.fees, Decimal::ZERO);
}

fn entry_book(side: ContractSide) -> KalshiBookState {
    let (yes_bids, no_bids) = match side {
        ContractSide::Yes => (
            vec![level("0.68", "2"), level("0.67", "2")],
            vec![level("0.69", "2"), level("0.68", "2")],
        ),
        ContractSide::No => (
            vec![level("0.69", "2"), level("0.68", "2")],
            vec![level("0.68", "2"), level("0.67", "2")],
        ),
    };
    let yes_asks = no_bids
        .iter()
        .map(|bid| level(&(Decimal::ONE - bid.price).to_string(), &bid.quantity.to_string()))
        .collect();
    let no_asks = yes_bids
        .iter()
        .map(|bid| level(&(Decimal::ONE - bid.price).to_string(), &bid.quantity.to_string()))
        .collect();
    KalshiBookState {
        market_ticker: "M".into(),
        yes_bids,
        yes_asks,
        no_bids,
        no_asks,
        synchronized: true,
        sequence: Some(1),
    }
}

fn exit_book(side: ContractSide) -> KalshiBookState {
    let (yes_bids, no_bids) = match side {
        ContractSide::Yes => (
            vec![level("0.60", "2"), level("0.59", "2")],
            vec![level("0.40", "2"), level("0.39", "2")],
        ),
        ContractSide::No => (
            vec![level("0.40", "2"), level("0.39", "2")],
            vec![level("0.60", "2"), level("0.59", "2")],
        ),
    };
    let yes_asks = no_bids
        .iter()
        .map(|bid| level(&(Decimal::ONE - bid.price).to_string(), &bid.quantity.to_string()))
        .collect();
    let no_asks = yes_bids
        .iter()
        .map(|bid| level(&(Decimal::ONE - bid.price).to_string(), &bid.quantity.to_string()))
        .collect();
    KalshiBookState {
        market_ticker: "M".into(),
        yes_bids,
        yes_asks,
        no_bids,
        no_asks,
        synchronized: true,
        sequence: Some(2),
    }
}

#[test]
fn yes_and_no_example_economics_are_symmetric_and_never_use_midpoint_fills() {
    for side in [ContractSide::Yes, ContractSide::No] {
        let entry = market_state(&entry_book(side), "entry", 1);
        let exit = market_state(&exit_book(side), "exit", 2);
        let (buy_path, sell_path) = match side {
            ContractSide::Yes => (ExecutablePath::YesBuy, ExecutablePath::YesSell),
            ContractSide::No => (ExecutablePath::NoBuy, ExecutablePath::NoSell),
        };
        let buy = entry
            .quote(buy_path, ExecutionTier::Quantity(d("3")))
            .unwrap();
        let sell = exit
            .quote(sell_path, ExecutionTier::Quantity(d("3")))
            .unwrap();
        assert!(buy.sufficient && sell.sufficient);
        assert_eq!(buy.gross_debit, d("0.94"));
        assert_eq!(buy.worst_price, Some(d("0.32")));
        assert_eq!(sell.gross_proceeds, d("1.79"));
        assert_eq!(sell.worst_price, Some(d("0.59")));
        assert_eq!(sell.gross_proceeds - buy.gross_debit, d("0.85"));
        assert_eq!(buy.average_price, Some(d("0.94") / d("3")));
        assert_eq!(sell.average_price, Some(d("1.79") / d("3")));

        let mut fees = FeeAccumulatorBook::default();
        let entry_cash = buy
            .fills
            .iter()
            .map(|fill| {
                fees.apply_fill(
                    &fee_model(),
                    "example-entry",
                    OrderAction::Buy,
                    fill.price,
                    fill.quantity,
                    LiquidityRole::Taker,
                )
                .unwrap()
                .net_cash_change
            })
            .sum::<Decimal>();
        let exit_cash = sell
            .fills
            .iter()
            .map(|fill| {
                fees.apply_fill(
                    &fee_model(),
                    "example-exit",
                    OrderAction::Sell,
                    fill.price,
                    fill.quantity,
                    LiquidityRole::Taker,
                )
                .unwrap()
                .net_cash_change
            })
            .sum::<Decimal>();
        assert_eq!(entry_cash, d("-0.99"));
        assert_eq!(exit_cash, d("1.73"));
        assert_eq!(entry_cash + exit_cash, d("0.74"));
        assert_eq!(d("0.85") - (entry_cash + exit_cash), d("0.11"));
    }
}
