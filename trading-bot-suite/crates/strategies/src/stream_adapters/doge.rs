use market_data::{BenchmarkRole, ConsistentEngineCut, SourceKind};
#[cfg(any())]
use sha2::{Digest, Sha256};

use super::{
    AdapterRuntimeState, ContractAggregate, StreamAdapterError, aggregate_by_id, core_cut,
    stable_unit, weighted_sum,
};
#[cfg(any())]
use crate::production::doge_extremum::{
    AggressivePrimitives, CPP_RESPONSE_SOURCE_SHA256, CppResponseReply, DogeAggressiveCore,
    frozen_fallback,
};
use crate::production::doge_lean::{DogeLeanCore, ExecutableSide, LeanPrimitives};

// Qualification/archive boundary: `aggressive` below preserves the frozen
// mathematical and historical C/C++-reply surface for non-live evidence only.
// ProductionDesktopRuntime deliberately does not instantiate this adapter for
// `doge-aggressive-extremum`; the funded order path is the Rust executable-leg
// controller. Consequently the Rust-constructed `CppResponseReply` below has
// no production decision or order authority.

pub(super) fn lean(
    core: &mut DogeLeanCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let constituent_rows = inputs
        .iter()
        .filter(|row| row.contract.benchmark_role == BenchmarkRole::Constituent)
        .collect::<Vec<_>>();
    let official = required(inputs, "DG06")?;
    let benchmark_reference = if constituent_rows.is_empty() {
        normalized_doge_price(official)
    } else {
        constituent_rows
            .iter()
            .map(|row| normalized_doge_price(row))
            .sum::<f64>()
            / constituent_rows.len() as f64
    };
    let public_book = required(inputs, "DG14")?;
    let book_revision = adapter_state.bind(
        "doge.lean.book",
        public_book.semantic_digest,
        public_book.latest().admission_ns,
    )?;
    let all_signal = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * row.signal.tanh()
    });
    let derivative_lead = 0.0001
        * weighted_sum(inputs, |row| {
            if matches!(
                row.contract.kind,
                SourceKind::Derivative | SourceKind::Basis
            ) {
                stable_unit(row.contract.id) * row.signal.tanh()
            } else {
                0.0
            }
        });
    let book_pressure = (0.03
        * weighted_sum(inputs, |row| stable_unit(row.contract.id) * row.pressure))
    .clamp(-1.0, 1.0);
    let signed_flow = 1_000.0
        * weighted_sum(inputs, |row| {
            stable_unit(row.contract.id) * row.flow / (1.0 + row.flow.abs())
        });
    let mean = benchmark_reference;
    let dispersion = if constituent_rows.is_empty() {
        0.0
    } else {
        (constituent_rows
            .iter()
            .map(|row| (normalized_doge_price(row) - mean).powi(2))
            .sum::<f64>()
            / constituent_rows.len() as f64)
            .sqrt()
    };
    let constituent_agreement =
        (1.0 / (1.0 + 50.0 * dispersion) + 0.001 * all_signal.tanh()).clamp(0.01, 1.0);
    let response_probability_yes = (0.55 + 0.015 * all_signal).clamp(0.05, 0.95);
    let mid = source_probability(public_book);
    let primitives = LeanPrimitives {
        cut: core_cut(cut),
        benchmark_reference,
        published_target: normalized_doge_price(official),
        response_probability_yes,
        derivative_lead,
        book_pressure,
        signed_flow,
        constituent_agreement,
        yes: ExecutableSide {
            bid: (mid - 0.01).clamp(0.001, 0.998),
            ask: (mid + 0.01).clamp(0.002, 0.999),
        },
        no: ExecutableSide {
            bid: (1.0 - mid - 0.01).clamp(0.001, 0.998),
            ask: (1.0 - mid + 0.01).clamp(0.002, 0.999),
        },
        book_version: book_revision.version,
        book_admission_ns: book_revision.admission_ns,
    };
    let output = core.advance(&primitives)?;
    let mut terminal = Vec::with_capacity(32);
    terminal.extend(output.features_yes);
    terminal.extend(output.features_no);
    for row in output.forecasts.into_iter().flatten() {
        terminal.extend([
            row.change_log_odds,
            row.probability,
            row.uncertainty_per_contract,
        ]);
    }
    Ok(terminal)
}

#[cfg(any())]
pub(super) fn aggressive(
    core: &mut DogeAggressiveCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let official = required(inputs, "DG06")?;
    let public_book = required(inputs, "DG14")?;
    let all_signal = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * row.signal.tanh()
    });
    let derivative_lead = 0.0001
        * weighted_sum(inputs, |row| {
            if matches!(
                row.contract.kind,
                SourceKind::Derivative | SourceKind::Basis
            ) {
                stable_unit(row.contract.id) * row.signal.tanh()
            } else {
                0.0
            }
        });
    let book_pressure = (0.03
        * weighted_sum(inputs, |row| stable_unit(row.contract.id) * row.pressure))
    .clamp(-1.0, 1.0);
    let signed_flow = 1_000.0
        * weighted_sum(inputs, |row| {
            stable_unit(row.contract.id) * row.flow / (1.0 + row.flow.abs())
        });
    let constituent_rows = inputs
        .iter()
        .filter(|row| row.contract.benchmark_role == BenchmarkRole::Constituent)
        .collect::<Vec<_>>();
    let mean = if constituent_rows.is_empty() {
        normalized_doge_price(official)
    } else {
        constituent_rows
            .iter()
            .map(|row| normalized_doge_price(row))
            .sum::<f64>()
            / constituent_rows.len() as f64
    };
    let dispersion = if constituent_rows.is_empty() {
        0.0
    } else {
        (constituent_rows
            .iter()
            .map(|row| (normalized_doge_price(row) - mean).powi(2))
            .sum::<f64>()
            / constituent_rows.len() as f64)
            .sqrt()
    };
    let constituent_agreement =
        (1.0 / (1.0 + 50.0 * dispersion) + 0.001 * all_signal.tanh()).clamp(0.01, 1.0);
    let market_probability_yes = source_probability(public_book);
    let yes_bid = (market_probability_yes - 0.01).clamp(0.001, 0.998);
    let yes_ask = (market_probability_yes + 0.01).clamp(0.002, 0.999);
    let book_revision = adapter_state.bind(
        "doge.aggressive.book",
        aggressive_book_binding_digest(
            public_book.semantic_digest,
            market_probability_yes,
            yes_bid,
            yes_ask,
        ),
        public_book.latest().admission_ns,
    )?;
    let fair_probability_yes = (0.56 + 0.015 * all_signal).clamp(0.05, 0.95);
    let native_turn = weighted_sum(inputs, |row| {
        if row.contract.kind == SourceKind::NativeState {
            row.signal
        } else {
            0.0
        }
    });
    let primitives = AggressivePrimitives {
        cut: core_cut(cut),
        fair_probability_yes,
        market_probability_yes,
        boundary_sensitivity: (100_000.0
            * (1.0 + 0.05 * official.signal.tanh() + 0.001 * all_signal.tanh()))
        .max(1.0),
        derivative_lead,
        book_pressure,
        signed_flow,
        constituent_agreement,
        yes_bid,
        yes_ask,
        book_version: book_revision.version,
        book_admission_ns: book_revision.admission_ns,
        measured_send_latency_seconds: (0.001
            + 0.0001
                * weighted_sum(inputs, |row| {
                    stable_unit(row.contract.id)
                        * (row.latency_seconds.abs() + row.uncertainty / (1.0 + row.uncertainty))
                }))
        .max(0.0),
        payout_dollars: 1.0,
        turn_proposal: native_turn.tanh(),
        resumed: (0.5 + 0.1 * all_signal.tanh()).clamp(0.0, 1.0),
    };
    let request = core.request(&primitives)?;
    let change_log_odds = std::array::from_fn(|model| {
        let prediction = request.model_predictions[model];
        if prediction.abs() >= 1e-9 {
            prediction.clamp(-4.0, 4.0)
        } else {
            frozen_fallback(model, &request.features).clamp(-4.0, 4.0)
        }
    });
    let output = core.commit_reply(
        &primitives,
        &request,
        &CppResponseReply {
            generation: request.generation,
            cut_ns: request.cut_ns,
            source_sha256: CPP_RESPONSE_SOURCE_SHA256,
            change_log_odds,
        },
    )?;
    let selected = adapter_state.selected_three_forecast(
        Engine::DogeAggressiveExtremum,
        cut.cut_ns,
        inputs,
        output.probability_velocity,
        output.exhaustion,
    )?;
    let mut terminal = Vec::with_capacity(32);
    terminal.extend(output.features);
    terminal.extend([
        output.probability_velocity,
        output.probability_acceleration,
        output.cusum_positive,
        output.cusum_negative,
        output.exhaustion,
        output.failed_extreme,
    ]);
    for row in output.forecasts {
        terminal.extend([
            row.change_log_odds,
            row.probability_yes,
            row.probability_no,
            row.uncertainty_per_contract,
            row.arrival_cost,
        ]);
    }
    selected.append_to(&mut terminal);
    Ok(terminal)
}

#[cfg(any())]
fn aggressive_book_binding_digest(
    parent_digest: [u8; 32],
    market_probability_yes: f64,
    yes_bid: f64,
    yes_ask: f64,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"doge.aggressive.derived-book-v1");
    digest.update(parent_digest);
    for value in [market_probability_yes, yes_bid, yes_ask] {
        digest.update(value.to_bits().to_be_bytes());
    }
    digest.finalize().into()
}

fn required<'a>(
    inputs: &'a [ContractAggregate],
    id: &'static str,
) -> Result<&'a ContractAggregate, StreamAdapterError> {
    aggregate_by_id(inputs, id).ok_or(StreamAdapterError::MissingParent(id))
}

fn source_probability(row: &ContractAggregate) -> f64 {
    if (0.0001..0.9999).contains(&row.probability) && row.probability != 0.5 {
        row.probability.clamp(0.01, 0.99)
    } else {
        (0.5 + 0.05 * row.signal.tanh()).clamp(0.01, 0.99)
    }
}

fn normalized_doge_price(row: &ContractAggregate) -> f64 {
    let price = if row.price > 0.0 { row.price } else { 0.20 };
    if price > 1.0 {
        0.20 * (0.01 * row.signal.tanh()).exp()
    } else {
        price.max(1e-6)
    }
}

#[cfg(any())]
mod selected_three_repair_tests {
    use super::*;
    use crate::stream_adapters::AdapterRevision;

    fn primitives(
        cut_ns: u64,
        book: AdapterRevision,
        market_probability_yes: f64,
    ) -> AggressivePrimitives {
        AggressivePrimitives {
            cut: crate::production::CausalCut {
                generation: 1,
                cut_ns,
                mandatory_truth_valid: true,
                implementation_active: true,
            },
            fair_probability_yes: 0.62,
            market_probability_yes,
            boundary_sensitivity: 100_000.0,
            derivative_lead: 0.001,
            book_pressure: 0.1,
            signed_flow: 10.0,
            constituent_agreement: 0.9,
            yes_bid: market_probability_yes - 0.01,
            yes_ask: market_probability_yes + 0.01,
            book_version: book.version,
            book_admission_ns: book.admission_ns,
            measured_send_latency_seconds: 0.001,
            payout_dollars: 1.0,
            turn_proposal: 0.0,
            resumed: 0.5,
        }
    }

    fn reply(request: &crate::production::doge_extremum::CppResponseRequest) -> CppResponseReply {
        let change_log_odds = std::array::from_fn(|model| {
            let prediction = request.model_predictions[model];
            if prediction.abs() >= 1e-9 {
                prediction.clamp(-4.0, 4.0)
            } else {
                frozen_fallback(model, &request.features).clamp(-4.0, 4.0)
            }
        });
        CppResponseReply {
            generation: request.generation,
            cut_ns: request.cut_ns,
            source_sha256: CPP_RESPONSE_SOURCE_SHA256,
            change_log_odds,
        }
    }

    #[test]
    fn selected_three_doge_derived_book_bytes_always_advance_the_bound_revision() {
        let parent_digest = [7_u8; 32];
        let mut adapter_state = AdapterRuntimeState::default();
        adapter_state.begin_generation(1);
        let first_probability = 0.80;
        let first = adapter_state
            .bind(
                "doge.aggressive.book",
                aggressive_book_binding_digest(
                    parent_digest,
                    first_probability,
                    first_probability - 0.01,
                    first_probability + 0.01,
                ),
                10,
            )
            .expect("first derived book binds");
        let second_probability = 0.79;
        let second = adapter_state
            .bind(
                "doge.aggressive.book",
                aggressive_book_binding_digest(
                    parent_digest,
                    second_probability,
                    second_probability - 0.01,
                    second_probability + 0.01,
                ),
                20,
            )
            .expect("changed derived bytes bind a new revision");
        assert_eq!(second.version, first.version + 1);

        let mut core = DogeAggressiveCore::new().expect("DOGE owner constructs");
        let first_primitives = primitives(11, first, first_probability);
        let first_request = core.request(&first_primitives).expect("first request");
        core.commit_reply(&first_primitives, &first_request, &reply(&first_request))
            .expect("first response commits");

        let second_primitives = primitives(21, second, second_probability);
        let second_request = core
            .request(&second_primitives)
            .expect("changed book request must not conflict");
        core.commit_reply(&second_primitives, &second_request, &reply(&second_request))
            .expect("changed derived book bytes commit under their new revision");
    }
}
