use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};

use super::{CausalCut, CoreError, OwnerHeader, ResponseKernelBank, finite, seconds};

pub const FLOW_TIME_CONSTANTS: [f64; 4] = [0.05, 0.20, 1.0, 5.0];
pub const MAX_RESPONSE_MATURITIES: usize = 512;
const MAX_SOURCES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Family {
    Constituent,
    Leader,
    Derivative,
    Oracle,
    Prediction,
    Native,
    SlowContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ModuleId {
    Source(Family),
    Family(Family),
    Benchmark,
    Contract,
    Book,
    Probability,
    ResponseFast,
    ResponseSlow,
    Candidate,
    Decision,
    Execution,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourcePrimitive {
    pub source_id: String,
    pub family: Family,
    pub generation: u64,
    pub version: u64,
    pub admission_ns: u64,
    pub value: f64,
    pub reliability: f64,
    pub flow_marks: [f64; 4],
    pub payload_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq)]
pub struct BookPrimitive {
    pub generation: u64,
    pub version: u64,
    pub admission_ns: u64,
    pub yes_mid: f64,
    pub executable_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq)]
pub struct OfficialReplacement {
    pub slot: u8,
    pub version: u64,
    pub admission_ns: u64,
    pub value: f64,
    pub official: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IncrementalPrimitives {
    pub cut: CausalCut,
    pub sources: Vec<SourcePrimitive>,
    pub book: BookPrimitive,
    pub official_replacements: Vec<OfficialReplacement>,
}

#[derive(Debug, Clone, PartialEq)]
struct SourceState {
    family: Family,
    version: u64,
    value: f64,
    reliability: f64,
    flow: [f64; 4],
    digest: [u8; 32],
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct VersionedModule {
    pub version: u64,
    pub admission_ns: u64,
    pub parents: Vec<(ModuleId, u64)>,
    pub value_digest: [u8; 32],
    pub valid: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IncrementalOutput {
    pub header: OwnerHeader,
    pub family_values: BTreeMap<Family, f64>,
    pub benchmark: f64,
    pub probability_yes: f64,
    pub response: [f64; 2],
    pub dirty_modules: BTreeSet<ModuleId>,
    pub versions: BTreeMap<ModuleId, u64>,
}

#[derive(Debug, Clone, Default)]
pub struct IncrementalCore {
    header: OwnerHeader,
    sources: BTreeMap<String, SourceState>,
    modules: BTreeMap<ModuleId, VersionedModule>,
    official_slots: BTreeMap<u8, (u64, f64, bool)>,
    response_fast: ResponseKernelBank,
    response_slow: ResponseKernelBank,
    last_benchmark: Option<f64>,
    last_probability: Option<f64>,
    last_book_mid: Option<f64>,
    book_version: u64,
    book_digest: Option<[u8; 32]>,
}

impl IncrementalCore {
    pub fn advance(
        &mut self,
        primitives: IncrementalPrimitives,
    ) -> Result<IncrementalOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        if primitives.book.generation != primitives.cut.generation {
            return Err(CoreError::InvalidGeneration);
        }
        primitives.cut.admits(primitives.book.admission_ns)?;
        finite(&[primitives.book.yes_mid])?;
        if primitives.book.version == 0
            || primitives.book.executable_digest == [0; 32]
            || !(0.0 < primitives.book.yes_mid && primitives.book.yes_mid < 1.0)
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation();
            self.header.reset(primitives.cut);
            return Ok(self.output(BTreeSet::new()));
        }
        let mut staged = self.clone();
        let output = staged.advance_valid(primitives)?;
        *self = staged;
        Ok(output)
    }

    fn advance_valid(
        &mut self,
        primitives: IncrementalPrimitives,
    ) -> Result<IncrementalOutput, CoreError> {
        let mut dirty = BTreeSet::new();
        let prior_cut = self.header.last_cut_ns;
        let mut sources = primitives.sources;
        sources.sort_by(|left, right| left.source_id.cmp(&right.source_id));
        for source in sources {
            Self::validate_source(&source, primitives.cut)?;
            let changed = self.apply_source(source.clone(), prior_cut)?;
            if changed {
                dirty.insert(ModuleId::Source(source.family));
                dirty.insert(ModuleId::Family(source.family));
            }
        }

        let book_digest = hash_book(&primitives.book);
        if primitives.book.version < self.book_version {
            return Err(CoreError::InvalidGeneration);
        }
        if primitives.book.version == self.book_version && self.book_version != 0 {
            if self.book_digest != Some(book_digest) {
                return Err(CoreError::ConflictingReplay);
            }
        } else {
            if prior_cut.is_some_and(|cut| primitives.book.admission_ns <= cut) {
                return Err(CoreError::InvalidCut);
            }
            self.book_version = primitives.book.version;
            self.book_digest = Some(book_digest);
        }
        if self.commit_module(
            ModuleId::Book,
            primitives.book.admission_ns,
            Vec::new(),
            book_digest,
            true,
        ) {
            dirty.insert(ModuleId::Book);
            dirty.insert(ModuleId::Candidate);
        }
        self.last_book_mid = Some(primitives.book.yes_mid);

        for replacement in primitives.official_replacements {
            if replacement.slot >= 60 || replacement.version == 0 {
                return Err(CoreError::InvalidNumericDomain);
            }
            primitives.cut.admits(replacement.admission_ns)?;
            finite(&[replacement.value])?;
            if replacement.value <= 0.0 {
                return Err(CoreError::InvalidNumericDomain);
            }
            let exact_replay = self.official_slots.get(&replacement.slot).is_some_and(
                |(version, value, official)| {
                    *version == replacement.version
                        && value.to_bits() == replacement.value.to_bits()
                        && *official == replacement.official
                },
            );
            if prior_cut.is_some_and(|cut| replacement.admission_ns <= cut) && !exact_replay {
                return Err(CoreError::InvalidCut);
            }
            match self.official_slots.get(&replacement.slot).copied() {
                Some((version, _value, _official)) if replacement.version < version => {}
                Some((version, value, official)) if replacement.version == version => {
                    if value != replacement.value || official != replacement.official {
                        return Err(CoreError::ConflictingReplay);
                    }
                }
                Some((_version, _value, true)) if !replacement.official => {
                    return Err(CoreError::ConflictingReplay);
                }
                _ => {
                    self.official_slots.insert(
                        replacement.slot,
                        (replacement.version, replacement.value, replacement.official),
                    );
                    dirty.insert(ModuleId::Contract);
                    dirty.insert(ModuleId::Probability);
                }
            }
        }

        let family_values = self.recompute_families(&mut dirty, primitives.cut.cut_ns);
        let benchmark = robust_center(family_values.values().copied().collect());
        let benchmark_digest = hash_values(&[benchmark]);
        let family_parents = family_values
            .keys()
            .map(|family| {
                let module = ModuleId::Family(*family);
                (module, self.module_version(module))
            })
            .collect();
        if self.commit_module(
            ModuleId::Benchmark,
            primitives.cut.cut_ns,
            family_parents,
            benchmark_digest,
            !family_values.is_empty(),
        ) {
            dirty.insert(ModuleId::Benchmark);
            dirty.insert(ModuleId::Probability);
            dirty.insert(ModuleId::ResponseFast);
            dirty.insert(ModuleId::ResponseSlow);
        }

        let official_mean = if self.official_slots.is_empty() {
            benchmark
        } else {
            self.official_slots.values().map(|row| row.1).sum::<f64>()
                / self.official_slots.len() as f64
        };
        let scale = benchmark.abs().max(official_mean.abs()).max(1e-9);
        let probability =
            (0.5 + 0.25 * ((benchmark - official_mean) / scale).tanh()).clamp(0.0001, 0.9999);
        let probability_digest = hash_values(&[probability, official_mean]);
        if self.commit_module(
            ModuleId::Probability,
            primitives.cut.cut_ns,
            vec![
                (
                    ModuleId::Benchmark,
                    self.module_version(ModuleId::Benchmark),
                ),
                (ModuleId::Contract, self.module_version(ModuleId::Contract)),
            ],
            probability_digest,
            true,
        ) {
            dirty.insert(ModuleId::Probability);
            dirty.insert(ModuleId::ResponseFast);
            dirty.insert(ModuleId::ResponseSlow);
        }

        let innovation = self
            .last_probability
            .map_or(0.0, |prior| probability - prior);
        let fast_bank = self
            .response_fast
            .advance(primitives.cut.cut_ns, innovation)?;
        let slow_bank = self
            .response_slow
            .advance(primitives.cut.cut_ns, innovation)?;
        let response = [
            projected_response(fast_bank, 0.250),
            projected_response(slow_bank, 1.500),
        ];
        for (module, value) in [
            (ModuleId::ResponseFast, response[0]),
            (ModuleId::ResponseSlow, response[1]),
        ] {
            if self.commit_module(
                module,
                primitives.cut.cut_ns,
                vec![(
                    ModuleId::Probability,
                    self.module_version(ModuleId::Probability),
                )],
                hash_values(&[value]),
                true,
            ) {
                dirty.insert(module);
                dirty.insert(ModuleId::Candidate);
            }
        }
        if dirty.contains(&ModuleId::Candidate) {
            let digest = hash_values(&[
                primitives.book.yes_mid,
                probability,
                response[0],
                response[1],
            ]);
            self.commit_module(
                ModuleId::Candidate,
                primitives.cut.cut_ns,
                vec![
                    (ModuleId::Book, self.module_version(ModuleId::Book)),
                    (
                        ModuleId::ResponseFast,
                        self.module_version(ModuleId::ResponseFast),
                    ),
                    (
                        ModuleId::ResponseSlow,
                        self.module_version(ModuleId::ResponseSlow),
                    ),
                ],
                digest,
                true,
            );
            dirty.insert(ModuleId::Decision);
        }
        if dirty.contains(&ModuleId::Decision) {
            let digest = hash_values(&[
                probability + response[0],
                probability + response[1],
                primitives.book.yes_mid,
            ]);
            self.commit_module(
                ModuleId::Decision,
                primitives.cut.cut_ns,
                vec![(
                    ModuleId::Candidate,
                    self.module_version(ModuleId::Candidate),
                )],
                digest,
                true,
            );
            dirty.insert(ModuleId::Execution);
        }
        if dirty.contains(&ModuleId::Execution) {
            let digest = self
                .modules
                .get(&ModuleId::Decision)
                .map_or([0; 32], |module| module.value_digest);
            self.commit_module(
                ModuleId::Execution,
                primitives.cut.cut_ns,
                vec![(ModuleId::Decision, self.module_version(ModuleId::Decision))],
                digest,
                true,
            );
        }
        self.last_benchmark = Some(benchmark);
        self.last_probability = Some(probability);
        self.header.commit(primitives.cut, true);
        Ok(self.output(dirty))
    }

    fn validate_source(source: &SourcePrimitive, cut: CausalCut) -> Result<(), CoreError> {
        if source.source_id.is_empty()
            || source.generation != cut.generation
            || source.version == 0
            || source.payload_digest == [0; 32]
        {
            return Err(CoreError::InvalidGeneration);
        }
        cut.admits(source.admission_ns)?;
        finite(&[source.value, source.reliability])?;
        finite(&source.flow_marks)?;
        if source.reliability < 0.0 || source.reliability > 1.0 {
            return Err(CoreError::InvalidNumericDomain);
        }
        Ok(())
    }

    fn apply_source(
        &mut self,
        source: SourcePrimitive,
        prior_cut: Option<u64>,
    ) -> Result<bool, CoreError> {
        if let Some(existing) = self.sources.get(&source.source_id) {
            if existing.family != source.family {
                return Err(CoreError::ConflictingReplay);
            }
            if source.version < existing.version {
                return Ok(false);
            }
            if source.version == existing.version {
                return if source.payload_digest == existing.digest {
                    Ok(false)
                } else {
                    Err(CoreError::ConflictingReplay)
                };
            }
        }
        if prior_cut.is_some_and(|cut| source.admission_ns <= cut) {
            return Err(CoreError::InvalidCut);
        }
        if !self.sources.contains_key(&source.source_id) && self.sources.len() >= MAX_SOURCES {
            return Err(CoreError::CapacityExceeded);
        }
        let elapsed = prior_cut.map_or(0.0, |prior| {
            seconds(source.admission_ns.saturating_sub(prior))
        });
        let prior_flow = self
            .sources
            .get(&source.source_id)
            .map_or([0.0; 4], |state| state.flow);
        let flow = std::array::from_fn(|index| {
            update_flow(
                prior_flow[index],
                elapsed,
                source.flow_marks[index],
                FLOW_TIME_CONSTANTS[index],
            )
        });
        let state = SourceState {
            family: source.family,
            version: source.version,
            value: source.value,
            reliability: source.reliability,
            flow,
            digest: source.payload_digest,
        };
        let changed = self.sources.get(&source.source_id) != Some(&state);
        self.sources.insert(source.source_id, state);
        if changed {
            self.commit_module(
                ModuleId::Source(source.family),
                source.admission_ns,
                Vec::new(),
                source.payload_digest,
                true,
            );
        }
        Ok(changed)
    }

    fn recompute_families(
        &mut self,
        dirty: &mut BTreeSet<ModuleId>,
        cut_ns: u64,
    ) -> BTreeMap<Family, f64> {
        let families = [
            Family::Constituent,
            Family::Leader,
            Family::Derivative,
            Family::Oracle,
            Family::Prediction,
            Family::Native,
            Family::SlowContext,
        ];
        let mut values = BTreeMap::new();
        for family in families {
            let family_rows: Vec<_> = self
                .sources
                .iter()
                .filter(|(_, state)| state.family == family && state.reliability > 0.0)
                .collect();
            if family_rows.is_empty() {
                continue;
            }
            let total = family_rows
                .iter()
                .map(|(_, state)| state.reliability)
                .sum::<f64>();
            let value = family_rows
                .iter()
                .map(|(_, state)| state.value * state.reliability)
                .sum::<f64>()
                / total.max(1e-12);
            values.insert(family, value);
            if dirty.contains(&ModuleId::Family(family)) {
                let parents = vec![(
                    ModuleId::Source(family),
                    self.module_version(ModuleId::Source(family)),
                )];
                self.commit_module(
                    ModuleId::Family(family),
                    cut_ns,
                    parents,
                    hash_values(&[value]),
                    true,
                );
            }
        }
        values
    }

    fn commit_module(
        &mut self,
        id: ModuleId,
        admission_ns: u64,
        mut parents: Vec<(ModuleId, u64)>,
        value_digest: [u8; 32],
        valid: bool,
    ) -> bool {
        parents.sort();
        let entry = self.modules.entry(id).or_default();
        if entry.value_digest == value_digest && entry.valid == valid {
            return false;
        }
        entry.version = entry.version.saturating_add(1);
        entry.admission_ns = admission_ns;
        entry.parents = parents;
        entry.value_digest = value_digest;
        entry.valid = valid;
        true
    }

    fn module_version(&self, id: ModuleId) -> u64 {
        self.modules.get(&id).map_or(0, |module| module.version)
    }

    fn output(&self, dirty_modules: BTreeSet<ModuleId>) -> IncrementalOutput {
        let mut family_values = BTreeMap::new();
        for family in [
            Family::Constituent,
            Family::Leader,
            Family::Derivative,
            Family::Oracle,
            Family::Prediction,
            Family::Native,
            Family::SlowContext,
        ] {
            let values: Vec<f64> = self
                .sources
                .iter()
                .filter(|(_, state)| state.family == family)
                .map(|(_, state)| state.value)
                .collect();
            if !values.is_empty() {
                family_values.insert(family, robust_center(values));
            }
        }
        IncrementalOutput {
            header: self.header,
            family_values,
            benchmark: self.last_benchmark.unwrap_or_default(),
            probability_yes: self.last_probability.unwrap_or(0.5),
            response: [
                projected_response(self.response_fast.values, 0.250),
                projected_response(self.response_slow.values, 1.500),
            ],
            dirty_modules,
            versions: self
                .modules
                .iter()
                .map(|(id, module)| (*id, module.version))
                .collect(),
        }
    }

    fn reset_generation(&mut self) {
        self.sources.clear();
        self.modules.clear();
        self.official_slots.clear();
        self.response_fast.reset();
        self.response_slow.reset();
        self.last_benchmark = None;
        self.last_probability = None;
        self.last_book_mid = None;
        self.book_version = 0;
        self.book_digest = None;
    }
}

#[must_use]
pub fn update_flow(previous: f64, elapsed_seconds: f64, mark: f64, tau: f64) -> f64 {
    (-elapsed_seconds / tau).exp().mul_add(previous, mark)
}

fn projected_response(basis: [f64; 4], horizon: f64) -> f64 {
    basis
        .iter()
        .zip(super::RESPONSE_DECAYS)
        .map(|(state, decay)| 0.25 * (1.0 - (-decay * horizon).exp()) * state)
        .sum()
}

fn robust_center(mut values: Vec<f64>) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        f64::midpoint(values[middle - 1], values[middle])
    } else {
        values[middle]
    }
}

fn hash_values(values: &[f64]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for value in values {
        hasher.update(value.to_bits().to_be_bytes());
    }
    hasher.finalize().into()
}

fn hash_book(book: &BookPrimitive) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(book.generation.to_be_bytes());
    hasher.update(book.version.to_be_bytes());
    hasher.update(book.admission_ns.to_be_bytes());
    hasher.update(book.yes_mid.to_bits().to_be_bytes());
    hasher.update(book.executable_digest);
    hasher.finalize().into()
}
