use std::collections::VecDeque;

use sha2::{Digest, Sha256};

use super::{CausalCut, CoreError, FrozenRls, OwnerHeader, finite, logit, sigmoid};

const FEATURE_COUNT: usize = 6;
const MAX_PENDING_PER_HORIZON: usize = 1_024;
const MAX_TOTAL_PENDING: usize = 2_048;
const MAX_MATURITIES_PER_CUT: usize = 8;
const HORIZONS_SECONDS: [f64; 2] = [0.20, 1.00];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Yes,
    No,
}

impl Side {
    const ALL: [Self; 2] = [Self::Yes, Self::No];

    const fn index(self) -> usize {
        match self {
            Self::Yes => 0,
            Self::No => 1,
        }
    }

    const fn sign(self) -> f64 {
        match self {
            Self::Yes => 1.0,
            Self::No => -1.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutableSide {
    pub bid: f64,
    pub ask: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LeanPrimitives {
    pub cut: CausalCut,
    pub benchmark_reference: f64,
    pub published_target: f64,
    pub response_probability_yes: f64,
    pub derivative_lead: f64,
    pub book_pressure: f64,
    pub signed_flow: f64,
    pub constituent_agreement: f64,
    pub yes: ExecutableSide,
    pub no: ExecutableSide,
    pub book_version: u64,
    pub book_admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
struct FrozenForecast {
    id: String,
    generation: u64,
    side: Side,
    model: usize,
    maturity_ns: u64,
    book_version: u64,
    origin_bid: f64,
    features: [f64; FEATURE_COUNT],
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LeanForecast {
    pub side: Side,
    pub horizon_seconds: f64,
    pub change_log_odds: f64,
    pub probability: f64,
    pub uncertainty_per_contract: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LeanOutput {
    pub header: OwnerHeader,
    pub features_yes: [f64; FEATURE_COUNT],
    pub features_no: [f64; FEATURE_COUNT],
    pub forecasts: [[LeanForecast; 2]; 2],
    pub pending_count: usize,
    pub matured_count: usize,
}

#[derive(Debug, Clone)]
pub struct DogeLeanCore {
    header: OwnerHeader,
    heads: [[FrozenRls<FEATURE_COUNT>; 2]; 2],
    pending: VecDeque<FrozenForecast>,
    consumed: VecDeque<String>,
    last_book_version: u64,
    book_digest: Option<[u8; 32]>,
}

impl DogeLeanCore {
    pub fn new() -> Result<Self, CoreError> {
        Ok(Self {
            header: OwnerHeader::default(),
            heads: [
                [FrozenRls::new(0.995, 80.0)?, FrozenRls::new(0.998, 80.0)?],
                [FrozenRls::new(0.995, 80.0)?, FrozenRls::new(0.998, 80.0)?],
            ],
            pending: VecDeque::new(),
            consumed: VecDeque::new(),
            last_book_version: 0,
            book_digest: None,
        })
    }

    pub fn advance(&mut self, primitives: &LeanPrimitives) -> Result<LeanOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        primitives.cut.admits(primitives.book_admission_ns)?;
        validate_primitives(primitives)?;
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation()?;
            self.header.reset(primitives.cut);
            return Err(CoreError::MissingMandatoryTruth);
        }
        let mut staged = self.clone();
        let output = staged.advance_valid(primitives)?;
        *self = staged;
        Ok(output)
    }

    fn advance_valid(&mut self, primitives: &LeanPrimitives) -> Result<LeanOutput, CoreError> {
        let new_book = self.bind_book(primitives)?;
        let features_yes = lean_features(primitives, Side::Yes);
        let features_no = lean_features(primitives, Side::No);
        let matured_count = self.mature(primitives)?;
        let mut forecasts = [[LeanForecast {
            side: Side::Yes,
            horizon_seconds: 0.0,
            change_log_odds: 0.0,
            probability: 0.5,
            uncertainty_per_contract: 0.25,
        }; 2]; 2];
        for side in Side::ALL {
            let features = if side == Side::Yes {
                features_yes
            } else {
                features_no
            };
            let current = side_book(primitives, side);
            for (model, horizon) in HORIZONS_SECONDS.into_iter().enumerate() {
                let head = &self.heads[side.index()][model];
                let predicted = head.predict(&features)?;
                let change = if head.sample_count == 0 {
                    fallback_change(model, &features)
                } else {
                    predicted
                }
                .clamp(-4.0, 4.0);
                let probability = sigmoid(logit(current.bid) + change);
                let uncertainty = (probability
                    * (1.0 - probability)
                    * head.predictive_variance(&features)?.sqrt()
                    + (head.missing_maturity_mass as f64 * 0.001).min(0.05))
                .clamp(0.001, 0.25);
                forecasts[side.index()][model] = LeanForecast {
                    side,
                    horizon_seconds: horizon,
                    change_log_odds: change,
                    probability,
                    uncertainty_per_contract: uncertainty,
                };
            }
        }
        if new_book {
            self.emit_records(
                primitives,
                [features_yes, features_no],
                primitives.cut.cut_ns,
            )?;
        }
        self.header.commit(primitives.cut, true);
        Ok(LeanOutput {
            header: self.header,
            features_yes,
            features_no,
            forecasts,
            pending_count: self.pending.len(),
            matured_count,
        })
    }

    fn bind_book(&mut self, primitives: &LeanPrimitives) -> Result<bool, CoreError> {
        let digest = lean_book_digest(primitives);
        if primitives.book_version < self.last_book_version {
            return Err(CoreError::InvalidGeneration);
        }
        if primitives.book_version == self.last_book_version && self.last_book_version != 0 {
            return if self.book_digest == Some(digest) {
                Ok(false)
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self
            .header
            .last_cut_ns
            .is_some_and(|prior| primitives.book_admission_ns <= prior)
        {
            return Err(CoreError::InvalidCut);
        }
        self.last_book_version = primitives.book_version;
        self.book_digest = Some(digest);
        Ok(true)
    }

    fn mature(&mut self, primitives: &LeanPrimitives) -> Result<usize, CoreError> {
        let mut due: Vec<_> = self
            .pending
            .iter()
            .enumerate()
            .filter(|(_, record)| record.maturity_ns <= primitives.cut.cut_ns)
            .map(|(index, _)| index)
            .collect();
        if due.len() > MAX_MATURITIES_PER_CUT {
            return Err(CoreError::CapacityExceeded);
        }
        due.sort_unstable_by(|left, right| right.cmp(left));
        let mut records = Vec::with_capacity(due.len());
        for index in due {
            records.push(
                self.pending
                    .remove(index)
                    .ok_or(CoreError::ConflictingReplay)?,
            );
        }
        records.sort_by(|left, right| {
            left.maturity_ns
                .cmp(&right.maturity_ns)
                .then_with(|| left.id.cmp(&right.id))
        });
        for record in &records {
            if record.generation != primitives.cut.generation {
                return Err(CoreError::InvalidGeneration);
            }
            if self.consumed.contains(&record.id) {
                return Err(CoreError::ConflictingReplay);
            }
            let current = side_book(primitives, record.side);
            if primitives.book_version <= record.book_version {
                self.heads[record.side.index()][record.model].mark_missing()?;
            } else {
                let observed = (logit(current.bid) - logit(record.origin_bid)).clamp(-4.0, 4.0);
                self.heads[record.side.index()][record.model].update(record.features, observed)?;
            }
            self.consumed.push_back(record.id.clone());
            while self.consumed.len() > 4_096 {
                self.consumed.pop_front();
            }
        }
        Ok(records.len())
    }

    fn emit_records(
        &mut self,
        primitives: &LeanPrimitives,
        features: [[f64; FEATURE_COUNT]; 2],
        birth_ns: u64,
    ) -> Result<(), CoreError> {
        for side in Side::ALL {
            for (model, horizon) in HORIZONS_SECONDS.into_iter().enumerate() {
                let per_horizon = self
                    .pending
                    .iter()
                    .filter(|record| record.model == model)
                    .count();
                if per_horizon >= MAX_PENDING_PER_HORIZON || self.pending.len() >= MAX_TOTAL_PENDING
                {
                    return Err(CoreError::CapacityExceeded);
                }
                let current = side_book(primitives, side);
                self.pending.push_back(FrozenForecast {
                    id: format!(
                        "DOGELEAN:{}:{}:{side:?}:{model}:{}",
                        primitives.cut.generation, birth_ns, primitives.book_version
                    ),
                    generation: primitives.cut.generation,
                    side,
                    model,
                    maturity_ns: birth_ns.saturating_add((horizon * 1e9) as u64),
                    book_version: primitives.book_version,
                    origin_bid: current.bid,
                    features: features[side.index()],
                });
            }
        }
        Ok(())
    }

    fn reset_generation(&mut self) -> Result<(), CoreError> {
        self.heads = [
            [FrozenRls::new(0.995, 80.0)?, FrozenRls::new(0.998, 80.0)?],
            [FrozenRls::new(0.995, 80.0)?, FrozenRls::new(0.998, 80.0)?],
        ];
        self.pending.clear();
        self.consumed.clear();
        self.last_book_version = 0;
        self.book_digest = None;
        Ok(())
    }
}

fn lean_book_digest(primitives: &LeanPrimitives) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(primitives.cut.generation.to_be_bytes());
    hasher.update(primitives.book_version.to_be_bytes());
    hasher.update(primitives.book_admission_ns.to_be_bytes());
    for value in [
        primitives.yes.bid,
        primitives.yes.ask,
        primitives.no.bid,
        primitives.no.ask,
    ] {
        hasher.update(value.to_bits().to_be_bytes());
    }
    hasher.finalize().into()
}

#[must_use]
pub fn lean_features(primitives: &LeanPrimitives, side: Side) -> [f64; FEATURE_COUNT] {
    let sign = side.sign();
    let book = side_book(primitives, side);
    let response_probability = if side == Side::Yes {
        primitives.response_probability_yes
    } else {
        1.0 - primitives.response_probability_yes
    };
    [
        1.0,
        (logit(response_probability) - logit(f64::midpoint(book.ask, book.bid))).clamp(-4.0, 4.0),
        (sign * primitives.derivative_lead * 1_000.0).clamp(-5.0, 5.0),
        (sign * primitives.book_pressure).clamp(-1.0, 1.0),
        (sign * primitives.signed_flow * 1e-5).clamp(-2.0, 2.0),
        primitives.constituent_agreement.clamp(0.0, 1.0),
    ]
}

#[must_use]
pub fn fallback_change(model: usize, features: &[f64; FEATURE_COUNT]) -> f64 {
    let response = if model == 0 { 0.32 } else { 0.70 };
    response * features[1] + 0.004 * features[2] + 0.003 * features[3]
}

#[must_use]
pub fn quantity_adjusted_bid(
    probability: f64,
    spread: f64,
    quantity: f64,
    grid_index: usize,
    grid_len: usize,
) -> f64 {
    let depth_cost = (0.001 * quantity).min(0.05);
    let _depth_band = if grid_index.saturating_mul(3) < grid_len {
        0
    } else if grid_index.saturating_mul(3) < grid_len.saturating_mul(2) {
        1
    } else {
        2
    };
    (probability - 0.35 * spread.max(0.001) - depth_cost).clamp(0.001, 0.999)
}

fn side_book(primitives: &LeanPrimitives, side: Side) -> ExecutableSide {
    match side {
        Side::Yes => primitives.yes,
        Side::No => primitives.no,
    }
}

fn validate_primitives(primitives: &LeanPrimitives) -> Result<(), CoreError> {
    finite(&[
        primitives.benchmark_reference,
        primitives.published_target,
        primitives.response_probability_yes,
        primitives.derivative_lead,
        primitives.book_pressure,
        primitives.signed_flow,
        primitives.constituent_agreement,
        primitives.yes.bid,
        primitives.yes.ask,
        primitives.no.bid,
        primitives.no.ask,
    ])?;
    if primitives.book_version == 0
        || primitives.benchmark_reference <= 0.0
        || primitives.published_target <= 0.0
        || !(0.0 < primitives.response_probability_yes && primitives.response_probability_yes < 1.0)
        || !(0.0 < primitives.yes.bid && primitives.yes.bid < primitives.yes.ask)
        || primitives.yes.ask >= 1.0
        || !(0.0 < primitives.no.bid && primitives.no.bid < primitives.no.ask)
        || primitives.no.ask >= 1.0
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(())
}
