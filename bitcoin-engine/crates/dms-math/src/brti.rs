//! The published real-time-index calculation functional, applied to the public
//! constituent mesh.
//!
//! Blueprint v5 sections 1.2 and 1.4 (methodology v16.8 sections 4.1.1-4.1.3, 5,
//! and 6.1): contingency screens, the dynamic order-size cap, capped consolidation,
//! residual-price uncrossing, price-volume curves, crossing-form utilised depth,
//! and normalised exponential weighting.
//!
//! Two honesty rules from blueprint section 1.3 are enforced by the surrounding
//! [`crate::mesh`] module rather than here: this functional is evaluated under a
//! *hypothesised* spacing value, and its output is never labelled the official
//! index. What lives here is only the deterministic arithmetic.

use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::finite;

/// Upper bound on grid points evaluated while searching for utilised depth.
const MAX_GRID_POINTS: usize = 4_096;

/// One aggregated price level.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: f64,
    pub size: f64,
}

/// One constituent venue's reconstructed book on the local receive clock.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueBook {
    pub venue: String,
    /// Age of the book relative to the calculation instant.
    pub age_ns: i64,
    /// Original local receipt clock for this venue's last real update.
    #[serde(default)]
    pub received_at_ns: Option<i64>,
    /// Upstream/effective clock when the venue publishes one.
    #[serde(default)]
    pub source_time_ns: Option<i64>,
    /// Bids in descending price order.
    pub bids: Vec<BookLevel>,
    /// Asks in ascending price order.
    pub asks: Vec<BookLevel>,
}

impl VenueBook {
    pub fn top_of_book_mid(&self) -> Option<f64> {
        match (self.bids.first(), self.asks.first()) {
            (Some(bid), Some(ask)) => Some(f64::midpoint(bid.price, ask.price)),
            _ => None,
        }
    }

    /// Remove erroneous entries per methodology section 5: non-finite or
    /// non-positive prices and sizes are dropped individually, so one malformed
    /// level does not discard an otherwise usable venue book.
    #[must_use]
    pub fn sanitized(&self) -> Self {
        let keep =
            |level: &&BookLevel| level.price.is_finite() && level.price > 0.0 && level.size > 0.0;
        Self {
            venue: self.venue.clone(),
            age_ns: self.age_ns,
            received_at_ns: self.received_at_ns,
            source_time_ns: self.source_time_ns,
            bids: self.bids.iter().filter(keep).copied().collect(),
            asks: self.asks.iter().filter(keep).copied().collect(),
        }
    }

    /// Parseable, two-sided, internally uncrossed, and free of non-positive entries.
    pub fn is_well_formed(&self) -> bool {
        let entries_valid = self
            .bids
            .iter()
            .chain(self.asks.iter())
            .all(|level| level.price.is_finite() && level.price > 0.0 && level.size > 0.0);
        let ordered = self.bids.windows(2).all(|w| w[0].price >= w[1].price)
            && self.asks.windows(2).all(|w| w[0].price <= w[1].price);
        let two_sided = !self.bids.is_empty() && !self.asks.is_empty();
        let uncrossed = match (self.bids.first(), self.asks.first()) {
            (Some(bid), Some(ask)) => bid.price < ask.price,
            _ => false,
        };
        entries_valid && ordered && two_sided && uncrossed
    }
}

/// Methodology parameters. These are published benchmark constants, not operator
/// limits, but they still drift, so they are configuration carrying a version tag.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MethodologyParameters {
    pub methodology_version: String,
    pub retrieval_lag_ns: i64,
    pub erroneous_deviation: f64,
    pub reinstatement_deviation: f64,
    pub deviation_from_mid: f64,
    pub cap_levels: usize,
    pub cap_price_window: f64,
    pub cap_trim_fraction: f64,
    pub cap_sigma_multiplier: f64,
    pub decay_depth_fraction: f64,
}

impl MethodologyParameters {
    /// The parameters published for BRTI in methodology guide v16.8.
    ///
    /// `VERIFY AT BUILD`: the source-verification manifest must confirm this
    /// version and these values before the mesh lane may be trusted for fidelity.
    pub fn brti_v16_8() -> Self {
        Self {
            methodology_version: "v16.8".to_owned(),
            retrieval_lag_ns: 10_000_000_000,
            erroneous_deviation: 0.05,
            reinstatement_deviation: 0.025,
            deviation_from_mid: 0.005,
            cap_levels: 50,
            cap_price_window: 0.05,
            cap_trim_fraction: 0.01,
            cap_sigma_multiplier: 5.0,
            decay_depth_fraction: 0.3,
        }
    }

    pub fn validate(&self) -> Result<(), MathError> {
        if self.cap_levels == 0 {
            return Err(MathError::invalid("cap level count must be positive"));
        }
        if self.decay_depth_fraction <= 0.0 {
            return Err(MathError::invalid("decay depth fraction must be positive"));
        }
        if self.deviation_from_mid <= 0.0 {
            return Err(MathError::invalid("deviation-from-mid must be positive"));
        }
        Ok(())
    }
}

/// Why a constituent was removed from the active set for this calculation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScreenExclusion {
    pub venue: String,
    pub code: String,
    pub measured: f64,
    pub threshold: f64,
}

/// The active-set outcome of the contingency screens.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScreenReport {
    pub included: Vec<String>,
    pub excluded: Vec<ScreenExclusion>,
}

/// Persistent deviation-screen state across calculations.
///
/// Methodology section 5.3: a venue excluded for potentially erroneous data is
/// reinstated only when its deviation falls below the reinstatement threshold,
/// which is tighter than the exclusion threshold. Without this memory a venue
/// oscillating around the exclusion boundary would flap in and out of the
/// active set on every calculation.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ScreenMemory {
    deviation_excluded: std::collections::BTreeSet<String>,
}

impl ScreenMemory {
    pub fn is_deviation_excluded(&self, venue: &str) -> bool {
        self.deviation_excluded.contains(venue)
    }
}

/// Apply the delayed-data, erroneous-book, and deviation-from-median screens
/// with exclusion/reinstatement hysteresis.
///
/// Returns the indices of the surviving books plus a reason for every exclusion,
/// because an exclusion is a methodology event the strategy wants to see, not a
/// silent filter. Books are sanitized (erroneous entries removed) before the
/// well-formedness check, so one bad level does not discard a usable venue.
pub fn apply_screens(
    books: &[VenueBook],
    parameters: &MethodologyParameters,
    memory: &mut ScreenMemory,
) -> (Vec<VenueBook>, ScreenReport) {
    let mut candidates: Vec<VenueBook> = Vec::new();
    let mut report = ScreenReport {
        included: Vec::new(),
        excluded: Vec::new(),
    };

    for book in books {
        if book.age_ns > parameters.retrieval_lag_ns {
            report.excluded.push(ScreenExclusion {
                venue: book.venue.clone(),
                code: "MESH_RETRIEVAL_LAG".to_owned(),
                measured: book.age_ns as f64,
                threshold: parameters.retrieval_lag_ns as f64,
            });
            continue;
        }
        let sanitized = book.sanitized();
        if sanitized.is_well_formed() {
            candidates.push(sanitized);
        } else {
            report.excluded.push(ScreenExclusion {
                venue: book.venue.clone(),
                code: "MESH_ERRONEOUS_BOOK".to_owned(),
                measured: 0.0,
                threshold: 0.0,
            });
        }
    }

    let mut mids: Vec<f64> = candidates
        .iter()
        .filter_map(VenueBook::top_of_book_mid)
        .collect();
    if mids.is_empty() {
        return (Vec::new(), report);
    }
    mids.sort_by(|a, b| a.partial_cmp(b).expect("screened mids are finite"));
    let median = if mids.len().is_multiple_of(2) {
        f64::midpoint(mids[mids.len() / 2 - 1], mids[mids.len() / 2])
    } else {
        mids[mids.len() / 2]
    };

    let mut included = Vec::new();
    for book in candidates {
        let Some(mid) = book.top_of_book_mid() else {
            continue;
        };
        let deviation = (mid - median).abs() / median;
        let was_excluded = memory.is_deviation_excluded(&book.venue);
        // Hysteresis: exclusion at the wide threshold, reinstatement only below
        // the tight one.
        let excluded_now = if was_excluded {
            deviation >= parameters.reinstatement_deviation
        } else {
            deviation > parameters.erroneous_deviation
        };
        if excluded_now {
            memory.deviation_excluded.insert(book.venue.clone());
            report.excluded.push(ScreenExclusion {
                venue: book.venue.clone(),
                code: "MESH_POTENTIALLY_ERRONEOUS".to_owned(),
                measured: deviation,
                threshold: if was_excluded {
                    parameters.reinstatement_deviation
                } else {
                    parameters.erroneous_deviation
                },
            });
        } else {
            memory.deviation_excluded.remove(&book.venue);
            report.included.push(book.venue.clone());
            included.push(book);
        }
    }
    (included, report)
}

/// The consolidated, capped, uncrossed book used by the index functional.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConsolidatedBook {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub cap: f64,
}

/// Dynamic order-size cap from the uncapped consolidated book (section 4.1.3).
///
/// Trimmed mean plus five winsorised sample standard deviations, over the pooled
/// sizes of at most `cap_levels` levels inside the price window on each side.
pub fn dynamic_cap(
    bids: &[BookLevel],
    asks: &[BookLevel],
    parameters: &MethodologyParameters,
) -> Result<f64, MathError> {
    let (Some(best_bid), Some(best_ask)) = (bids.first(), asks.first()) else {
        return Err(MathError::invalid(
            "dynamic cap needs a two-sided consolidated book",
        ));
    };
    let ask_limit = best_ask.price * (1.0 + parameters.cap_price_window);
    let bid_limit = best_bid.price * (1.0 - parameters.cap_price_window);

    let mut pool: Vec<f64> = asks
        .iter()
        .take(parameters.cap_levels)
        .filter(|level| level.price <= ask_limit)
        .map(|level| level.size)
        .chain(
            bids.iter()
                .take(parameters.cap_levels)
                .filter(|level| level.price >= bid_limit)
                .map(|level| level.size),
        )
        .collect();
    if pool.is_empty() {
        return Err(MathError::invalid("dynamic cap pool is empty"));
    }
    pool.sort_by(|a, b| a.partial_cmp(b).expect("sizes are finite"));

    let n = pool.len();
    let trim = (parameters.cap_trim_fraction * n as f64).floor() as usize;
    // With fewer than 1/trim_fraction samples the trim count is zero, which is the
    // small-sample branch the methodology's floor produces and the tests pin.
    let retained = &pool[trim..n - trim];
    let trimmed_mean = retained.iter().sum::<f64>() / retained.len() as f64;

    let low = retained[0];
    let high = retained[retained.len() - 1];
    let winsorised: Vec<f64> = pool.iter().map(|&s| s.clamp(low, high)).collect();
    let mean = winsorised.iter().sum::<f64>() / n as f64;
    let variance = if n > 1 {
        winsorised.iter().map(|s| (s - mean).powi(2)).sum::<f64>() / (n - 1) as f64
    } else {
        0.0
    };
    finite(
        "dynamic cap",
        trimmed_mean + parameters.cap_sigma_multiplier * variance.sqrt(),
    )
}

fn merge_levels(levels: &mut Vec<BookLevel>, price: f64, size: f64) {
    if let Some(existing) = levels.iter_mut().find(|l| (l.price - price).abs() == 0.0) {
        existing.size += size;
    } else {
        levels.push(BookLevel { price, size });
    }
}

/// Capped consolidation: `q(p) = sum_e min(q_e(p), C)`.
pub fn consolidate(
    books: &[&VenueBook],
    parameters: &MethodologyParameters,
) -> Result<ConsolidatedBook, MathError> {
    parameters.validate()?;
    if books.is_empty() {
        return Err(MathError::OutsideEnvelope(
            "no constituent survived the screens".to_owned(),
        ));
    }
    let mut raw_bids: Vec<BookLevel> = Vec::new();
    let mut raw_asks: Vec<BookLevel> = Vec::new();
    for book in books {
        for level in &book.bids {
            merge_levels(&mut raw_bids, level.price, level.size);
        }
        for level in &book.asks {
            merge_levels(&mut raw_asks, level.price, level.size);
        }
    }
    sort_sides(&mut raw_bids, &mut raw_asks);
    let cap = dynamic_cap(&raw_bids, &raw_asks, parameters)?;

    let mut bids: Vec<BookLevel> = Vec::new();
    let mut asks: Vec<BookLevel> = Vec::new();
    for book in books {
        for level in &book.bids {
            merge_levels(&mut bids, level.price, level.size.min(cap));
        }
        for level in &book.asks {
            merge_levels(&mut asks, level.price, level.size.min(cap));
        }
    }
    sort_sides(&mut bids, &mut asks);
    let mut consolidated = ConsolidatedBook { bids, asks, cap };
    uncross(&mut consolidated);
    Ok(consolidated)
}

fn sort_sides(bids: &mut [BookLevel], asks: &mut [BookLevel]) {
    bids.sort_by(|a, b| b.price.partial_cmp(&a.price).expect("prices are finite"));
    asks.sort_by(|a, b| a.price.partial_cmp(&b.price).expect("prices are finite"));
}

/// Residual-price uncrossing (section 4.1.2).
///
/// A partially consumed level keeps its original price and its residual size; a
/// fully consumed level is deleted. That rule is normative and is what the test
/// pins.
pub fn uncross(book: &mut ConsolidatedBook) {
    loop {
        let (Some(bid), Some(ask)) = (book.bids.first().copied(), book.asks.first().copied())
        else {
            return;
        };
        if bid.price < ask.price {
            return;
        }
        let traded = bid.size.min(ask.size);
        book.bids[0].size -= traded;
        book.asks[0].size -= traded;
        if book.bids[0].size <= 0.0 {
            book.bids.remove(0);
        }
        if book.asks[0].size <= 0.0 {
            book.asks.remove(0);
        }
    }
}

/// Marginal price at which cumulative displayed volume reaches `volume`.
fn marginal_price(levels: &[BookLevel], volume: f64) -> Option<f64> {
    let mut cumulative = 0.0f64;
    for level in levels {
        cumulative += level.size;
        if cumulative >= volume {
            return Some(level.price);
        }
    }
    None
}

/// Result of one index evaluation under a hypothesised spacing value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexEvaluation {
    pub value: f64,
    pub utilised_depth: f64,
    pub spacing: f64,
    pub grid_points: usize,
    pub cap: f64,
    pub decay: f64,
}

/// Crossing-form utilised depth `v_T` (section 4.1.3).
///
/// The explicit edge cases are: no crossing before book exhaustion, the first grid
/// point already outside tolerance, a missing next grid point, and one-sided
/// exhaustion after uncrossing.
pub fn utilised_depth(
    book: &ConsolidatedBook,
    spacing: f64,
    parameters: &MethodologyParameters,
) -> Result<f64, MathError> {
    if spacing <= 0.0 || !spacing.is_finite() {
        return Err(MathError::invalid("spacing must be positive and finite"));
    }
    let mut last_inside: Option<f64> = None;
    for step in 1..=MAX_GRID_POINTS {
        let volume = step as f64 * spacing;
        let (Some(bid), Some(ask)) = (
            marginal_price(&book.bids, volume),
            marginal_price(&book.asks, volume),
        ) else {
            break;
        };
        let mid = f64::midpoint(bid, ask);
        if mid <= 0.0 {
            break;
        }
        let deviation = ask / mid - 1.0;
        if deviation <= parameters.deviation_from_mid {
            last_inside = Some(volume);
        } else {
            break;
        }
    }
    Ok(last_inside.unwrap_or(spacing).max(spacing))
}

/// Evaluate the index functional under one spacing hypothesis.
pub fn evaluate(
    book: &ConsolidatedBook,
    spacing: f64,
    parameters: &MethodologyParameters,
) -> Result<IndexEvaluation, MathError> {
    parameters.validate()?;
    let depth = utilised_depth(book, spacing, parameters)?;
    let decay = 1.0 / (parameters.decay_depth_fraction * depth);
    let points = (depth / spacing).floor().max(1.0) as usize;

    let mut numerator = 0.0f64;
    let mut normalisation = 0.0f64;
    for step in 1..=points {
        let volume = step as f64 * spacing;
        let (Some(bid), Some(ask)) = (
            marginal_price(&book.bids, volume),
            marginal_price(&book.asks, volume),
        ) else {
            break;
        };
        // The factor lambda cancels between numerator and denominator. It is kept
        // because the official notation keeps it and a mismatch between the two
        // paths would otherwise be invisible.
        let weight = decay * (-decay * volume).exp();
        numerator += f64::midpoint(bid, ask) * weight;
        normalisation += weight;
    }
    if normalisation <= 0.0 {
        return Err(MathError::OutsideEnvelope(
            "index grid produced no usable weight".to_owned(),
        ));
    }
    Ok(IndexEvaluation {
        value: finite("index value", numerator / normalisation)?,
        utilised_depth: depth,
        spacing,
        grid_points: points,
        cap: book.cap,
        decay,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level(price: f64, size: f64) -> BookLevel {
        BookLevel { price, size }
    }

    fn venue(name: &str, base: f64) -> VenueBook {
        VenueBook {
            venue: name.to_owned(),
            age_ns: 0,
            received_at_ns: None,
            source_time_ns: None,
            bids: vec![
                level(base - 1.0, 4.0),
                level(base - 2.0, 6.0),
                level(base - 3.0, 8.0),
            ],
            asks: vec![
                level(base + 1.0, 4.0),
                level(base + 2.0, 6.0),
                level(base + 3.0, 8.0),
            ],
        }
    }

    #[test]
    fn small_samples_take_the_zero_trim_branch_with_a_sample_denominator() {
        let parameters = MethodologyParameters::brti_v16_8();
        let bids = vec![level(99.0, 2.0), level(98.0, 4.0)];
        let asks = vec![level(101.0, 6.0), level(102.0, 8.0)];
        // Four pooled sizes: floor(0.01 * 4) = 0, so nothing is trimmed and the
        // winsorised set equals the pool.
        let sizes = [2.0_f64, 4.0, 6.0, 8.0];
        let mean = sizes.iter().sum::<f64>() / 4.0;
        let variance = sizes.iter().map(|s| (s - mean).powi(2)).sum::<f64>() / 3.0;
        let expected = mean + 5.0 * variance.sqrt();
        let cap = dynamic_cap(&bids, &asks, &parameters).expect("cap");
        assert!((cap - expected).abs() < 1e-12, "{cap} vs {expected}");
    }

    /// Fifty levels per side at a uniform size, with one outlier on the top bid.
    fn deep_sides(outlier: f64) -> (Vec<BookLevel>, Vec<BookLevel>) {
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        for i in 0..50 {
            bids.push(level(99.99 - f64::from(i) * 0.01, 10.0));
            asks.push(level(100.01 + f64::from(i) * 0.01, 10.0));
        }
        bids[0].size = outlier;
        (bids, asks)
    }

    #[test]
    fn trimming_and_winsorisation_reject_a_single_outsized_level() {
        let parameters = MethodologyParameters::brti_v16_8();
        let (bids, asks) = deep_sides(5_000.0);
        // n = 100 so floor(0.01 n) = 1: the outlier is trimmed out of the mean and
        // winsorised down to the retained maximum, leaving a zero-dispersion pool.
        let cap = dynamic_cap(&bids, &asks, &parameters).expect("cap");
        assert!((cap - 10.0).abs() < 1e-12, "cap {cap}");

        // Without the outlier the answer is unchanged, which is the point of the
        // robust statistic.
        let (clean_bids, clean_asks) = deep_sides(10.0);
        let clean = dynamic_cap(&clean_bids, &clean_asks, &parameters).expect("cap");
        assert!((clean - 10.0).abs() < 1e-12);
    }

    #[test]
    fn uncrossing_preserves_the_residual_price_and_size() {
        let mut book = ConsolidatedBook {
            bids: vec![level(101.0, 3.0), level(100.0, 5.0)],
            asks: vec![level(100.5, 1.0), level(101.5, 4.0)],
            cap: f64::INFINITY,
        };
        uncross(&mut book);
        // The 100.5 ask is fully consumed and deleted; the 101 bid keeps its price
        // and retains the residual size.
        assert_eq!(book.asks.len(), 2 - 1);
        assert!((book.asks[0].price - 101.5).abs() < 1e-12);
        assert!((book.bids[0].price - 101.0).abs() < 1e-12);
        assert!((book.bids[0].size - 2.0).abs() < 1e-12);
    }

    #[test]
    fn uncrossing_terminates_when_one_side_is_exhausted() {
        let mut book = ConsolidatedBook {
            bids: vec![level(105.0, 10.0)],
            asks: vec![level(100.0, 3.0), level(101.0, 3.0)],
            cap: f64::INFINITY,
        };
        uncross(&mut book);
        assert!(book.asks.is_empty());
        assert!((book.bids[0].size - 4.0).abs() < 1e-12);
    }

    #[test]
    fn screens_exclude_stale_malformed_and_deviating_books() {
        let parameters = MethodologyParameters::brti_v16_8();
        let mut stale = venue("stale", 100.0);
        stale.age_ns = parameters.retrieval_lag_ns + 1;
        let mut crossed = venue("crossed", 100.0);
        crossed.bids[0].price = 200.0;
        let books = vec![
            venue("a", 100.0),
            venue("b", 100.1),
            venue("c", 99.9),
            stale,
            crossed,
            venue("outlier", 130.0),
        ];
        let mut memory = ScreenMemory::default();
        let (included, report) = apply_screens(&books, &parameters, &mut memory);
        assert_eq!(included.len(), 3);
        assert_eq!(report.included, vec!["a", "b", "c"]);
        let codes: Vec<&str> = report.excluded.iter().map(|e| e.code.as_str()).collect();
        assert!(codes.contains(&"MESH_RETRIEVAL_LAG"));
        assert!(codes.contains(&"MESH_ERRONEOUS_BOOK"));
        assert!(codes.contains(&"MESH_POTENTIALLY_ERRONEOUS"));
        assert!(memory.is_deviation_excluded("outlier"));
    }

    #[test]
    fn one_malformed_level_does_not_discard_the_venue() {
        let parameters = MethodologyParameters::brti_v16_8();
        let mut damaged = venue("damaged", 100.0);
        // One zero-size bid level: methodology section 5 removes the entry, not
        // the venue.
        damaged.bids[1].size = 0.0;
        let books = vec![venue("a", 100.0), damaged];
        let mut memory = ScreenMemory::default();
        let (included, report) = apply_screens(&books, &parameters, &mut memory);
        assert_eq!(included.len(), 2);
        assert!(report.excluded.is_empty());
        let sanitized = included
            .iter()
            .find(|book| book.venue == "damaged")
            .expect("sanitized venue survives");
        assert_eq!(sanitized.bids.len(), 2);
    }

    #[test]
    fn deviation_screen_reinstates_only_below_the_hysteresis_threshold() {
        let parameters = MethodologyParameters::brti_v16_8();
        let mut memory = ScreenMemory::default();

        // Round one: the outlier sits 6% from the median and is excluded (5%).
        let books = vec![venue("a", 100.0), venue("b", 100.0), venue("wild", 106.0)];
        let (_, report) = apply_screens(&books, &parameters, &mut memory);
        assert!(report.included.iter().all(|venue| venue != "wild"));
        assert!(memory.is_deviation_excluded("wild"));

        // Round two: 4% deviation is inside the exclusion threshold but above the
        // 2.5% reinstatement threshold, so the venue stays out. A memoryless
        // screen would flap it straight back in.
        let books = vec![venue("a", 100.0), venue("b", 100.0), venue("wild", 104.0)];
        let (_, report) = apply_screens(&books, &parameters, &mut memory);
        assert!(report.included.iter().all(|venue| venue != "wild"));
        assert!(memory.is_deviation_excluded("wild"));

        // Round three: 2% deviation is below reinstatement, so the venue returns.
        let books = vec![venue("a", 100.0), venue("b", 100.0), venue("wild", 102.0)];
        let (_, report) = apply_screens(&books, &parameters, &mut memory);
        assert!(report.included.iter().any(|venue| venue == "wild"));
        assert!(!memory.is_deviation_excluded("wild"));
    }

    #[test]
    fn the_index_lies_between_the_consolidated_touch_prices() {
        let parameters = MethodologyParameters::brti_v16_8();
        let books = [venue("a", 100.0), venue("b", 100.0), venue("c", 100.0)];
        let refs: Vec<&VenueBook> = books.iter().collect();
        let consolidated = consolidate(&refs, &parameters).expect("consolidate");
        let outcome = evaluate(&consolidated, 1.0, &parameters).expect("index");
        assert!(outcome.value > 99.0 && outcome.value < 101.0);
        assert!(outcome.utilised_depth >= outcome.spacing);
        assert!(outcome.grid_points >= 1);
    }

    #[test]
    fn the_decay_factor_cancels_between_numerator_and_denominator() {
        let parameters = MethodologyParameters::brti_v16_8();
        let books = [venue("a", 100.0), venue("b", 100.2)];
        let refs: Vec<&VenueBook> = books.iter().collect();
        let consolidated = consolidate(&refs, &parameters).expect("consolidate");
        let outcome = evaluate(&consolidated, 1.0, &parameters).expect("index");

        // Recompute with the lambda prefactor removed. The published value must be
        // identical, which is exactly the property that protects the two paths from
        // drifting apart.
        let mut numerator = 0.0f64;
        let mut normalisation = 0.0f64;
        for step in 1..=outcome.grid_points {
            let volume = step as f64 * outcome.spacing;
            let bid = marginal_price(&consolidated.bids, volume).expect("bid");
            let ask = marginal_price(&consolidated.asks, volume).expect("ask");
            let weight = (-outcome.decay * volume).exp();
            numerator += f64::midpoint(bid, ask) * weight;
            normalisation += weight;
        }
        assert!((outcome.value - numerator / normalisation).abs() < 1e-12);
    }

    #[test]
    fn utilised_depth_falls_back_to_one_spacing_when_the_touch_is_already_wide() {
        let parameters = MethodologyParameters::brti_v16_8();
        let book = ConsolidatedBook {
            bids: vec![level(90.0, 100.0)],
            asks: vec![level(110.0, 100.0)],
            cap: f64::INFINITY,
        };
        let depth = utilised_depth(&book, 2.0, &parameters).expect("depth");
        assert!((depth - 2.0).abs() < 1e-12);
    }

    #[test]
    fn utilised_depth_stops_at_book_exhaustion() {
        let parameters = MethodologyParameters::brti_v16_8();
        let book = ConsolidatedBook {
            bids: vec![level(99.9, 5.0)],
            asks: vec![level(100.1, 5.0)],
            cap: f64::INFINITY,
        };
        let depth = utilised_depth(&book, 1.0, &parameters).expect("depth");
        assert!((depth - 5.0).abs() < 1e-12);
    }

    #[test]
    fn consolidation_without_a_surviving_constituent_is_a_lane_failure() {
        let parameters = MethodologyParameters::brti_v16_8();
        let error = consolidate(&[], &parameters).expect_err("empty mesh");
        assert!(matches!(error, MathError::OutsideEnvelope(_)));
    }

    #[test]
    fn the_cap_limits_a_single_venue_contribution() {
        let parameters = MethodologyParameters::brti_v16_8();
        let (bids, asks) = deep_sides(10.0);
        let ordinary = VenueBook {
            venue: "ordinary".to_owned(),
            age_ns: 0,
            received_at_ns: None,
            source_time_ns: None,
            bids: bids.clone(),
            asks: asks.clone(),
        };
        let mut whale_bids = bids;
        whale_bids[0].size = 5_000.0;
        let whale = VenueBook {
            venue: "whale".to_owned(),
            age_ns: 0,
            received_at_ns: None,
            source_time_ns: None,
            bids: whale_bids,
            asks,
        };
        let consolidated = consolidate(&[&ordinary, &whale], &parameters).expect("consolidate");
        // Uncapped the top bid would be 5010; the cap is 20 (two venues at ten),
        // so the whale contributes 20 and the ordinary venue its full 10.
        assert!(
            (consolidated.cap - 20.0).abs() < 1e-12,
            "{}",
            consolidated.cap
        );
        let top = consolidated
            .bids
            .iter()
            .find(|l| (l.price - 99.99).abs() < 1e-12)
            .expect("top bid");
        assert!((top.size - 30.0).abs() < 1e-12, "{}", top.size);
    }
}
