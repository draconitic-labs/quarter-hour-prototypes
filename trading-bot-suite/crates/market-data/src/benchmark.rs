use std::collections::{BTreeMap, BTreeSet};

use bot_domain::Asset;
use thiserror::Error;

use crate::admission::{CausalClocks, PayloadDigest};
use crate::contracts::{BenchmarkRole, QuoteUnit, contract_by_id};

const DECIMAL_SCALE: f64 = 100_000_000.0;
const MAX_VENUES: usize = 8;
const MAX_LANES_PER_VENUE: usize = 2;
const MAX_LEVELS_PER_SIDE: usize = 256;
const MAX_CONSOLIDATED_LEVELS: usize = 512;
const MAX_KNOTS: usize = 256;
const ZERO_QUANTITY: f64 = 1e-18;
type DepthMap = BTreeMap<i64, f64>;
type TwoSidedDepth = (DepthMap, DepthMap);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnderlyingLevel {
    pub price_atoms: i64,
    pub quantity_atoms: i64,
}

impl UnderlyingLevel {
    pub fn from_f64(price: f64, quantity: f64) -> Result<Self, ReconstructionError> {
        if !price.is_finite() || !quantity.is_finite() || price <= 0.0 || quantity <= 0.0 {
            return Err(ReconstructionError::InvalidBook);
        }
        let price_atoms = scaled_i64(price)?;
        let quantity_atoms = scaled_i64(quantity)?;
        if price_atoms <= 0 || quantity_atoms <= 0 {
            return Err(ReconstructionError::InvalidBook);
        }
        Ok(Self {
            price_atoms,
            quantity_atoms,
        })
    }

    #[must_use]
    pub fn price(self) -> f64 {
        self.price_atoms as f64 / DECIMAL_SCALE
    }

    #[must_use]
    pub fn quantity(self) -> f64 {
        self.quantity_atoms as f64 / DECIMAL_SCALE
    }
}

fn scaled_i64(value: f64) -> Result<i64, ReconstructionError> {
    let scaled = (value * DECIMAL_SCALE).round();
    if !scaled.is_finite() || scaled <= 0.0 || scaled > i64::MAX as f64 {
        return Err(ReconstructionError::InvalidBook);
    }
    Ok(scaled as i64)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedBook {
    pub bids: Vec<UnderlyingLevel>,
    pub asks: Vec<UnderlyingLevel>,
}

impl BoundedBook {
    pub fn new(
        mut bids: Vec<UnderlyingLevel>,
        mut asks: Vec<UnderlyingLevel>,
    ) -> Result<Self, ReconstructionError> {
        if bids.is_empty()
            || asks.is_empty()
            || bids.len() > MAX_LEVELS_PER_SIDE
            || asks.len() > MAX_LEVELS_PER_SIDE
        {
            return Err(ReconstructionError::InvalidBook);
        }
        bids.sort_by_key(|level| std::cmp::Reverse(level.price_atoms));
        asks.sort_by_key(|level| level.price_atoms);
        if bids
            .iter()
            .any(|level| level.price_atoms <= 0 || level.quantity_atoms <= 0)
            || asks
                .iter()
                .any(|level| level.price_atoms <= 0 || level.quantity_atoms <= 0)
            || bids[0].price_atoms >= asks[0].price_atoms
        {
            return Err(ReconstructionError::InvalidBook);
        }
        Ok(Self { bids, asks })
    }

    #[must_use]
    pub fn midpoint(&self) -> f64 {
        f64::midpoint(self.bids[0].price(), self.asks[0].price())
    }
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookEnvelope {
    pub contract_id: &'static str,
    pub connection_generation: u64,
    pub sequence: u64,
    pub clocks: CausalClocks,
    pub payload_digest: PayloadDigest,
    pub book: BoundedBook,
    pub snapshot: bool,
    pub gap: bool,
    pub parse_valid: bool,
    pub checksum_valid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookAdmission {
    Accepted,
    Duplicate,
    IgnoredStale,
}

#[derive(Debug, Clone, PartialEq)]
struct VenueVersion {
    generation: u64,
    sequence: u64,
    clocks: CausalClocks,
    digest: PayloadDigest,
    book: BoundedBook,
}

#[derive(Debug, Default)]
struct VenueOwner {
    active_generation: Option<u64>,
    last_sequence: Option<u64>,
    valid: bool,
    latest: Option<VenueVersion>,
    lanes: BTreeSet<&'static str>,
    replay: BTreeMap<(u64, u64), VenueVersion>,
}

impl VenueOwner {
    fn admit(
        &mut self,
        lane: &'static str,
        envelope: BookEnvelope,
    ) -> Result<BookAdmission, ReconstructionError> {
        envelope
            .clocks
            .validate()
            .map_err(ReconstructionError::Admission)?;
        if !envelope.parse_valid || !envelope.checksum_valid {
            return Err(ReconstructionError::InvalidEnvelope);
        }
        if envelope.connection_generation == 0 || envelope.sequence == 0 {
            return Err(ReconstructionError::InvalidGeneration);
        }
        if envelope.gap {
            if self.active_generation == Some(envelope.connection_generation) {
                self.valid = false;
                self.latest = None;
            }
            return Err(ReconstructionError::SequenceGap);
        }

        let generation = envelope.connection_generation;
        match self.active_generation {
            None => {
                if !envelope.snapshot {
                    return Err(ReconstructionError::SnapshotRequired);
                }
                self.start_generation(generation);
            }
            Some(active) if generation < active => return Ok(BookAdmission::IgnoredStale),
            Some(active) if generation > active => {
                if generation != active.saturating_add(1) {
                    return Err(ReconstructionError::InvalidGeneration);
                }
                if !envelope.snapshot {
                    return Err(ReconstructionError::SnapshotRequired);
                }
                self.start_generation(generation);
            }
            Some(_) if !self.valid => return Err(ReconstructionError::InvalidGeneration),
            Some(_) => {}
        }
        self.lanes.insert(lane);
        if self.lanes.len() > MAX_LANES_PER_VENUE {
            self.lanes.remove(lane);
            return Err(ReconstructionError::TooManyLanes);
        }

        let key = (generation, envelope.sequence);
        if let Some(existing) = self.replay.get(&key) {
            if existing.digest == envelope.payload_digest && existing.book == envelope.book {
                return Ok(BookAdmission::Duplicate);
            }
            self.valid = false;
            self.latest = None;
            return Err(ReconstructionError::ConflictingVersion);
        }
        if let Some(last) = self.last_sequence {
            if envelope.sequence < last {
                return Ok(BookAdmission::IgnoredStale);
            }
            if envelope.sequence != last.saturating_add(1) {
                self.valid = false;
                self.latest = None;
                return Err(ReconstructionError::SequenceGap);
            }
        }
        let version = VenueVersion {
            generation,
            sequence: envelope.sequence,
            clocks: envelope.clocks,
            digest: envelope.payload_digest,
            book: envelope.book,
        };
        self.last_sequence = Some(version.sequence);
        self.latest = Some(version.clone());
        self.replay.insert(key, version);
        while self.replay.len() > 1_024 {
            if let Some(key) = self.replay.keys().next().copied() {
                self.replay.remove(&key);
            }
        }
        Ok(BookAdmission::Accepted)
    }

    fn start_generation(&mut self, generation: u64) {
        self.active_generation = Some(generation);
        self.last_sequence = None;
        self.valid = true;
        self.latest = None;
        self.lanes.clear();
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MethodologyProfile {
    pub asset: Asset,
    pub document_version: &'static str,
    pub mid_deviation: f64,
    pub ped_threshold: f64,
    pub effective_period_ms: u64,
    pub retrieval_lag_ms: u64,
    pub target_levels: usize,
    pub quantity_increment: f64,
}

impl MethodologyProfile {
    #[must_use]
    pub const fn for_asset(asset: Asset) -> Self {
        match asset {
            Asset::Btc => Self {
                asset,
                document_version: "CME CF RTI v16.8 / constituents v13.6",
                mid_deviation: 0.005,
                ped_threshold: 0.05,
                effective_period_ms: 200,
                retrieval_lag_ms: 10_000,
                target_levels: 100,
                quantity_increment: 0.00000001,
            },
            Asset::Doge => Self {
                asset,
                document_version: "CF Spot Rate v15.5",
                mid_deviation: 0.01,
                ped_threshold: 0.10,
                effective_period_ms: 200,
                retrieval_lag_ms: 10_000,
                target_levels: 100,
                quantity_increment: 0.00000001,
            },
            Asset::Sol => Self {
                asset,
                document_version: "CME CF RTI v16.8 / constituents v13.6",
                mid_deviation: 0.01,
                ped_threshold: 0.05,
                effective_period_ms: 200,
                retrieval_lag_ms: 10_000,
                target_levels: 100,
                quantity_increment: 0.00000001,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ConsolidatedLevel {
    pub price: f64,
    pub quantity: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReconstructionResult {
    pub methodology_name: &'static str,
    pub profile: MethodologyProfile,
    pub contributors: Vec<String>,
    pub excluded_ped: Vec<String>,
    pub dynamic_cap: f64,
    pub spacing: f64,
    pub utilized_depth: f64,
    pub reference: f64,
    pub bids: Vec<ConsolidatedLevel>,
    pub asks: Vec<ConsolidatedLevel>,
}

#[derive(Debug)]
pub struct MethodologyFaithfulPublicReconstruction {
    profile: MethodologyProfile,
    venues: BTreeMap<String, VenueOwner>,
    ped_excluded: BTreeSet<String>,
}

impl MethodologyFaithfulPublicReconstruction {
    #[must_use]
    pub fn new(asset: Asset) -> Self {
        Self {
            profile: MethodologyProfile::for_asset(asset),
            venues: BTreeMap::new(),
            ped_excluded: BTreeSet::new(),
        }
    }

    #[must_use]
    pub const fn profile(&self) -> MethodologyProfile {
        self.profile
    }

    pub fn admit(&mut self, envelope: BookEnvelope) -> Result<BookAdmission, ReconstructionError> {
        let contract = contract_by_id(envelope.contract_id)
            .ok_or(ReconstructionError::UnknownContract(envelope.contract_id))?;
        if contract.asset != self.profile.asset
            || contract.benchmark_role != BenchmarkRole::Constituent
            || !matches!(contract.quote_unit, QuoteUnit::Usd | QuoteUnit::Usdc)
        {
            return Err(ReconstructionError::NotAConstituent(envelope.contract_id));
        }
        if !self.venues.contains_key(contract.logical_publisher) && self.venues.len() >= MAX_VENUES
        {
            return Err(ReconstructionError::TooManyVenues);
        }
        self.venues
            .entry(contract.logical_publisher.to_owned())
            .or_default()
            .admit(contract.id, envelope)
    }

    pub fn calculate(&mut self, now_ns: u64) -> Result<ReconstructionResult, ReconstructionError> {
        let lag_ns = self.profile.retrieval_lag_ms.saturating_mul(1_000_000);
        let mut screened = Vec::new();
        for (venue, owner) in &self.venues {
            let Some(version) = owner.latest.as_ref().filter(|_| owner.valid) else {
                continue;
            };
            if now_ns < version.clocks.local_admission_ns
                || now_ns.saturating_sub(version.clocks.local_retrieval_ns) > lag_ns
            {
                continue;
            }
            screened.push((venue.clone(), version.clone(), version.book.midpoint()));
        }
        if screened.is_empty() {
            return Err(ReconstructionError::NoEligibleVenue);
        }
        let mut mids: Vec<_> = screened.iter().map(|(_, _, mid)| *mid).collect();
        mids.sort_by(f64::total_cmp);
        let cross_median = median(&mids).ok_or(ReconstructionError::NoEligibleVenue)?;
        let mut included = Vec::new();
        for (venue, version, mid) in screened {
            let deviation = (mid / cross_median - 1.0).abs();
            if self.ped_excluded.contains(&venue) {
                if deviation < self.profile.ped_threshold / 2.0 {
                    self.ped_excluded.remove(&venue);
                }
            } else if deviation >= self.profile.ped_threshold {
                self.ped_excluded.insert(venue.clone());
            }
            if !self.ped_excluded.contains(&venue) {
                included.push((venue, version));
            }
        }
        if included.is_empty() {
            return Err(ReconstructionError::NoEligibleVenue);
        }

        let (uncapped_bids, uncapped_asks) = aggregate_uncapped(&included)?;
        let dynamic_cap = dynamic_cap(&uncapped_bids, &uncapped_asks)?;
        let (mut bids, mut asks) = aggregate_capped(&included, dynamic_cap)?;
        uncross(&mut bids, &mut asks)?;
        if bids.is_empty() || asks.is_empty() {
            return Err(ReconstructionError::NoTwoSidedDepth);
        }
        let spacing = dynamic_spacing(&bids, &asks, self.profile)?;
        let (utilized_depth, reference) = reference_curve(&bids, &asks, spacing, self.profile)?;
        let contributors = included.into_iter().map(|(venue, _)| venue).collect();
        Ok(ReconstructionResult {
            methodology_name: "MethodologyFaithfulPublicReconstruction",
            profile: self.profile,
            contributors,
            excluded_ped: self.ped_excluded.iter().cloned().collect(),
            dynamic_cap,
            spacing,
            utilized_depth,
            reference,
            bids: levels_descending(&bids),
            asks: levels_ascending(&asks),
        })
    }
}

fn aggregate_uncapped(
    included: &[(String, VenueVersion)],
) -> Result<TwoSidedDepth, ReconstructionError> {
    let mut bids = BTreeMap::new();
    let mut asks = BTreeMap::new();
    for (_, version) in included {
        for level in &version.book.bids {
            add_quantity(&mut bids, level.price_atoms, level.quantity())?;
        }
        for level in &version.book.asks {
            add_quantity(&mut asks, level.price_atoms, level.quantity())?;
        }
    }
    bounded_consolidated(&bids, &asks)?;
    Ok((bids, asks))
}

fn aggregate_capped(
    included: &[(String, VenueVersion)],
    cap: f64,
) -> Result<TwoSidedDepth, ReconstructionError> {
    let mut bids = BTreeMap::new();
    let mut asks = BTreeMap::new();
    for (_, version) in included {
        for level in &version.book.bids {
            add_quantity(&mut bids, level.price_atoms, level.quantity().min(cap))?;
        }
        for level in &version.book.asks {
            add_quantity(&mut asks, level.price_atoms, level.quantity().min(cap))?;
        }
    }
    bounded_consolidated(&bids, &asks)?;
    Ok((bids, asks))
}

fn add_quantity(
    levels: &mut BTreeMap<i64, f64>,
    price: i64,
    quantity: f64,
) -> Result<(), ReconstructionError> {
    let next = levels.get(&price).copied().unwrap_or(0.0) + quantity;
    if !next.is_finite() || next <= 0.0 {
        return Err(ReconstructionError::NumericOverflow);
    }
    levels.insert(price, next);
    Ok(())
}

fn bounded_consolidated(
    bids: &BTreeMap<i64, f64>,
    asks: &BTreeMap<i64, f64>,
) -> Result<(), ReconstructionError> {
    if bids.len() > MAX_CONSOLIDATED_LEVELS || asks.len() > MAX_CONSOLIDATED_LEVELS {
        return Err(ReconstructionError::TooManyConsolidatedLevels);
    }
    Ok(())
}

fn dynamic_cap(
    bids: &BTreeMap<i64, f64>,
    asks: &BTreeMap<i64, f64>,
) -> Result<f64, ReconstructionError> {
    let best_ask = *asks
        .keys()
        .next()
        .ok_or(ReconstructionError::NoTwoSidedDepth)? as f64;
    let best_bid = *bids
        .keys()
        .next_back()
        .ok_or(ReconstructionError::NoTwoSidedDepth)? as f64;
    let ask_within = asks
        .keys()
        .take_while(|price| **price as f64 <= 1.05 * best_ask)
        .count();
    let bid_within = bids
        .keys()
        .rev()
        .take_while(|price| **price as f64 >= 0.95 * best_bid)
        .count();
    let ask_count = ask_within.max(asks.len().min(50));
    let bid_count = bid_within.max(bids.len().min(50));
    let mut sample: Vec<_> = asks.values().take(ask_count).copied().collect();
    sample.extend(bids.values().rev().take(bid_count).copied());
    trimmed_cap(&sample)
}

fn trimmed_cap(values: &[f64]) -> Result<f64, ReconstructionError> {
    if values.is_empty() {
        return Err(ReconstructionError::NoTwoSidedDepth);
    }
    if values.len() == 1 {
        return Ok(values[0]);
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let count = sorted.len();
    let trim = count / 100;
    let retained = &sorted[trim..count - trim];
    let trimmed_mean = retained.iter().sum::<f64>() / retained.len() as f64;
    let lower = sorted[trim];
    let upper = sorted[count - trim - 1];
    let winsorized: Vec<_> = sorted
        .iter()
        .enumerate()
        .map(|(index, value)| {
            if index <= trim {
                lower
            } else if index >= count - trim {
                upper
            } else {
                *value
            }
        })
        .collect();
    let mean = winsorized.iter().sum::<f64>() / count as f64;
    let variance = winsorized
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (count - 1) as f64;
    let cap = trimmed_mean + 5.0 * variance.sqrt();
    if !cap.is_finite() || cap <= 0.0 {
        return Err(ReconstructionError::NumericOverflow);
    }
    Ok(cap)
}

fn uncross(
    bids: &mut BTreeMap<i64, f64>,
    asks: &mut BTreeMap<i64, f64>,
) -> Result<(), ReconstructionError> {
    while let (Some((best_bid, bid_quantity)), Some((best_ask, ask_quantity))) = (
        bids.iter()
            .next_back()
            .map(|(price, quantity)| (*price, *quantity)),
        asks.iter()
            .next()
            .map(|(price, quantity)| (*price, *quantity)),
    ) {
        if best_bid < best_ask {
            break;
        }
        let remove = bid_quantity.min(ask_quantity);
        subtract_level(bids, best_bid, remove);
        subtract_level(asks, best_ask, remove);
    }
    if bids
        .values()
        .any(|value| !value.is_finite() || *value < 0.0)
        || asks
            .values()
            .any(|value| !value.is_finite() || *value < 0.0)
    {
        return Err(ReconstructionError::NumericOverflow);
    }
    Ok(())
}

fn subtract_level(levels: &mut BTreeMap<i64, f64>, price: i64, quantity: f64) {
    if let Some(value) = levels.get_mut(&price) {
        *value -= quantity;
        if *value <= ZERO_QUANTITY {
            levels.remove(&price);
        }
    }
}

fn dynamic_spacing(
    bids: &BTreeMap<i64, f64>,
    asks: &BTreeMap<i64, f64>,
    profile: MethodologyProfile,
) -> Result<f64, ReconstructionError> {
    let total_bid = bids.values().sum::<f64>();
    let total_ask = asks.values().sum::<f64>();
    let smaller = if total_bid <= total_ask { bids } else { asks };
    let s_level = total_bid.min(total_ask) / profile.target_levels as f64;
    let mut sizes: Vec<_> = smaller.values().copied().collect();
    sizes.sort_by(f64::total_cmp);
    let s_kde = kde_mode(&sizes)?;
    let spacing = s_level.min(s_kde).max(profile.quantity_increment);
    if !spacing.is_finite() || spacing <= 0.0 {
        return Err(ReconstructionError::NumericOverflow);
    }
    Ok(spacing)
}

fn kde_mode(sorted_sizes: &[f64]) -> Result<f64, ReconstructionError> {
    if sorted_sizes.is_empty() {
        return Err(ReconstructionError::NoTwoSidedDepth);
    }
    if sorted_sizes.len() < 4 {
        return Ok(sorted_sizes[0]);
    }
    let count = sorted_sizes.len();
    let trim = count / 100;
    let lower = sorted_sizes[trim];
    let upper = sorted_sizes[count - trim - 1];
    let winsorized: Vec<_> = sorted_sizes
        .iter()
        .enumerate()
        .map(|(index, value)| {
            if index <= trim {
                lower
            } else if index >= count - trim {
                upper
            } else {
                *value
            }
        })
        .collect();
    let mean = winsorized.iter().sum::<f64>() / count as f64;
    let variance = winsorized
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (count - 1) as f64;
    let sigma = variance.sqrt();
    let bandwidth = 1.06 * sigma * (count as f64).powf(-0.2);
    if bandwidth <= f64::EPSILON {
        return Ok(mean);
    }
    let upper_bound = winsorized[count - 1] + 4.0 * bandwidth;
    let step = upper_bound / 4_096.0;
    let midpoints: Vec<_> = (0..4_096)
        .map(|index| (f64::from(index) + 0.5) * step)
        .collect();
    let densities: Vec<_> = midpoints
        .iter()
        .map(|point| kde_density(*point, &winsorized, bandwidth))
        .collect();
    let mut intervals = Vec::new();
    let mut previous_peak = false;
    for index in 0_usize..4_096 {
        let left = index
            .checked_sub(1)
            .and_then(|left| densities.get(left))
            .copied()
            .unwrap_or(f64::NEG_INFINITY);
        let right = densities
            .get(index + 1)
            .copied()
            .unwrap_or(f64::NEG_INFINITY);
        let peak = densities[index] >= left && densities[index] >= right;
        if peak && !previous_peak {
            intervals.push((index as f64 * step, (index + 1) as f64 * step));
        }
        previous_peak = peak;
    }
    let mut candidates = vec![0.0, upper_bound];
    if intervals.is_empty() {
        let index = densities
            .iter()
            .enumerate()
            .max_by(|left, right| left.1.total_cmp(right.1))
            .map_or(0, |(index, _)| index);
        candidates.push(midpoints[index]);
    } else {
        for (left, right) in intervals {
            candidates.push(golden_maximum(left, right, &winsorized, bandwidth));
        }
    }
    candidates.sort_by(f64::total_cmp);
    let mut best = candidates[0];
    let mut best_density = kde_density(best, &winsorized, bandwidth);
    for candidate in candidates.into_iter().skip(1) {
        let density = kde_density(candidate, &winsorized, bandwidth);
        if density > best_density + 1e-15 {
            best = candidate;
            best_density = density;
        }
    }
    Ok(best)
}

fn kde_density(point: f64, values: &[f64], bandwidth: f64) -> f64 {
    const NORMALIZER: f64 = 0.3989422804014327;
    values
        .iter()
        .map(|value| {
            let standardized = (point - value) / bandwidth;
            NORMALIZER * (-0.5 * standardized * standardized).exp()
        })
        .sum::<f64>()
        / (values.len() as f64 * bandwidth)
}

fn golden_maximum(mut left: f64, mut right: f64, values: &[f64], bandwidth: f64) -> f64 {
    const RATIO: f64 = 0.6180339887498949;
    let mut inner_left = right - RATIO * (right - left);
    let mut inner_right = left + RATIO * (right - left);
    let mut left_density = kde_density(inner_left, values, bandwidth);
    let mut right_density = kde_density(inner_right, values, bandwidth);
    for _ in 0..64 {
        if left_density >= right_density {
            right = inner_right;
            inner_right = inner_left;
            right_density = left_density;
            inner_left = right - RATIO * (right - left);
            left_density = kde_density(inner_left, values, bandwidth);
        } else {
            left = inner_left;
            inner_left = inner_right;
            left_density = right_density;
            inner_right = left + RATIO * (right - left);
            right_density = kde_density(inner_right, values, bandwidth);
        }
    }
    f64::midpoint(left, right)
}

fn reference_curve(
    bids: &BTreeMap<i64, f64>,
    asks: &BTreeMap<i64, f64>,
    spacing: f64,
    profile: MethodologyProfile,
) -> Result<(f64, f64), ReconstructionError> {
    let ask_levels: Vec<_> = asks.iter().map(|(price, size)| (*price, *size)).collect();
    let bid_levels: Vec<_> = bids
        .iter()
        .rev()
        .map(|(price, size)| (*price, *size))
        .collect();
    let mut knots = Vec::new();
    for index in 1..=MAX_KNOTS {
        let quantity = index as f64 * spacing;
        let Some(ask) = marginal_price(&ask_levels, quantity) else {
            break;
        };
        let Some(bid) = marginal_price(&bid_levels, quantity) else {
            break;
        };
        let midpoint = f64::midpoint(ask as f64, bid as f64) / DECIMAL_SCALE;
        if midpoint <= 0.0 {
            return Err(ReconstructionError::NumericOverflow);
        }
        let spread = (ask as f64 / DECIMAL_SCALE) / midpoint - 1.0;
        knots.push((quantity, midpoint, spread));
    }
    if knots.is_empty() {
        return Err(ReconstructionError::NoTwoSidedDepth);
    }
    let acceptable = knots
        .iter()
        .filter(|(_, _, spread)| *spread <= profile.mid_deviation)
        .map(|(quantity, _, _)| *quantity)
        .fold(0.0, f64::max);
    let utilized_depth = spacing.max(acceptable);
    let lambda = 1.0 / (0.3 * utilized_depth);
    let retained: Vec<_> = knots
        .into_iter()
        .filter(|(quantity, _, _)| *quantity <= utilized_depth + 1e-12)
        .collect();
    let denominator = retained
        .iter()
        .map(|(quantity, _, _)| lambda * (-lambda * quantity).exp())
        .sum::<f64>();
    if denominator <= 0.0 || !denominator.is_finite() {
        return Err(ReconstructionError::NumericOverflow);
    }
    let reference = retained
        .iter()
        .map(|(quantity, midpoint, _)| lambda * (-lambda * quantity).exp() / denominator * midpoint)
        .sum::<f64>();
    if !reference.is_finite() || reference <= 0.0 {
        return Err(ReconstructionError::NumericOverflow);
    }
    Ok((utilized_depth, reference))
}

fn marginal_price(levels: &[(i64, f64)], quantity: f64) -> Option<i64> {
    let mut cumulative = 0.0;
    for (price, size) in levels {
        cumulative += size;
        if cumulative + ZERO_QUANTITY >= quantity {
            return Some(*price);
        }
    }
    None
}

fn levels_ascending(levels: &BTreeMap<i64, f64>) -> Vec<ConsolidatedLevel> {
    levels
        .iter()
        .map(|(price, quantity)| ConsolidatedLevel {
            price: *price as f64 / DECIMAL_SCALE,
            quantity: *quantity,
        })
        .collect()
}

fn levels_descending(levels: &BTreeMap<i64, f64>) -> Vec<ConsolidatedLevel> {
    levels
        .iter()
        .rev()
        .map(|(price, quantity)| ConsolidatedLevel {
            price: *price as f64 / DECIMAL_SCALE,
            quantity: *quantity,
        })
        .collect()
}

fn median(sorted: &[f64]) -> Option<f64> {
    let middle = sorted.len() / 2;
    match sorted.len() {
        0 => None,
        length if length % 2 == 0 => Some(f64::midpoint(sorted[middle - 1], sorted[middle])),
        _ => Some(sorted[middle]),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BasisObservation {
    pub source_id: String,
    pub clocks: CausalClocks,
    pub bid_usd_per_unit: f64,
    pub ask_usd_per_unit: f64,
    pub confidence_usd: f64,
    pub depth_units: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BasisRate {
    pub rate: f64,
    pub lower: f64,
    pub upper: f64,
    pub contributors: usize,
}

impl BasisRate {
    #[must_use]
    pub fn convert_to_usd(self, quoted_price: f64) -> Option<(f64, f64, f64)> {
        (quoted_price.is_finite() && quoted_price > 0.0).then_some((
            quoted_price * self.rate,
            quoted_price * self.lower,
            quoted_price * self.upper,
        ))
    }
}

pub fn reconstruct_basis(
    now_ns: u64,
    hard_age_ms: u64,
    observations: &[BasisObservation],
) -> Result<BasisRate, ReconstructionError> {
    let hard_age_ns_limit = hard_age_ms.saturating_mul(1_000_000);
    let mut valid = Vec::new();
    for observation in observations {
        observation
            .clocks
            .validate()
            .map_err(ReconstructionError::Admission)?;
        if now_ns < observation.clocks.local_admission_ns
            || now_ns.saturating_sub(observation.clocks.local_retrieval_ns) > hard_age_ns_limit
            || !observation.bid_usd_per_unit.is_finite()
            || !observation.ask_usd_per_unit.is_finite()
            || !observation.confidence_usd.is_finite()
            || !observation.depth_units.is_finite()
            || observation.bid_usd_per_unit <= 0.0
            || observation.ask_usd_per_unit < observation.bid_usd_per_unit
            || observation.confidence_usd < 0.0
            || observation.depth_units < 0.0
        {
            continue;
        }
        let midpoint = f64::midpoint(observation.bid_usd_per_unit, observation.ask_usd_per_unit);
        let lower = (observation.bid_usd_per_unit - observation.confidence_usd).max(0.0);
        let upper = observation.ask_usd_per_unit + observation.confidence_usd;
        let half_spread = (observation.ask_usd_per_unit - observation.bid_usd_per_unit) / 2.0;
        let base_weight = observation.depth_units.max(1e-12).sqrt()
            / (observation.confidence_usd + half_spread + 1e-12);
        valid.push((midpoint, lower, upper, base_weight.min(1_000_000.0)));
    }
    if valid.is_empty() {
        return Err(ReconstructionError::MissingBasis);
    }
    let mut points: Vec<_> = valid.iter().map(|(point, _, _, _)| *point).collect();
    points.sort_by(f64::total_cmp);
    let mut location = median(&points).ok_or(ReconstructionError::MissingBasis)?;
    for _ in 0..8 {
        let mut residuals: Vec<_> = points
            .iter()
            .map(|point| (point - location).abs())
            .collect();
        residuals.sort_by(f64::total_cmp);
        let scale = median(&residuals).unwrap_or(0.0).max(1e-12);
        let mut weighted_sum = 0.0;
        let mut weight_sum = 0.0;
        for (point, _, _, base_weight) in &valid {
            let residual = (point - location).abs();
            let huber = if residual <= 3.0 * scale {
                1.0
            } else {
                3.0 * scale / residual
            };
            let weight = base_weight * huber;
            weighted_sum += weight * point;
            weight_sum += weight;
        }
        if weight_sum <= 0.0 {
            return Err(ReconstructionError::NumericOverflow);
        }
        location = weighted_sum / weight_sum;
    }
    let lower = valid
        .iter()
        .map(|(_, lower, _, _)| *lower)
        .fold(f64::INFINITY, f64::min);
    let upper = valid
        .iter()
        .map(|(_, _, upper, _)| *upper)
        .fold(f64::NEG_INFINITY, f64::max);
    if !location.is_finite() || location <= 0.0 || lower <= 0.0 || upper < lower {
        return Err(ReconstructionError::NumericOverflow);
    }
    Ok(BasisRate {
        rate: location,
        lower,
        upper,
        contributors: valid.len(),
    })
}

#[derive(Debug, Error)]
pub enum ReconstructionError {
    #[error("unknown source contract: {0}")]
    UnknownContract(&'static str),
    #[error("source is not a constituent for this asset: {0}")]
    NotAConstituent(&'static str),
    #[error("source admission failed: {0}")]
    Admission(#[from] crate::admission::AdmissionError),
    #[error("book or book level is invalid")]
    InvalidBook,
    #[error("envelope is unparseable or checksum-invalid")]
    InvalidEnvelope,
    #[error("snapshot is required for initial or reconnect state")]
    SnapshotRequired,
    #[error("connection generation is zero, skipped, or already invalid")]
    InvalidGeneration,
    #[error("sequence gap invalidated the venue generation")]
    SequenceGap,
    #[error("one logical venue version has contradictory bytes")]
    ConflictingVersion,
    #[error("more than two delivery lanes target one logical venue")]
    TooManyLanes,
    #[error("more than eight logical venues were supplied")]
    TooManyVenues,
    #[error("more than 512 consolidated levels were produced on one side")]
    TooManyConsolidatedLevels,
    #[error("no venue survives structural, age, membership, and PED screens")]
    NoEligibleVenue,
    #[error("two-sided depth is unavailable")]
    NoTwoSidedDepth,
    #[error("numeric overflow or nonfinite reconstruction")]
    NumericOverflow,
    #[error("required stablecoin basis is unavailable")]
    MissingBasis,
}
