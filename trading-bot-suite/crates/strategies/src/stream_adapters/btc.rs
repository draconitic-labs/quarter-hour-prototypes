use std::collections::{BTreeMap, BTreeSet};

use market_data::{BenchmarkRole, CanonicalObservation, ConsistentEngineCut, SourceKind};
use sha2::{Digest, Sha256};

use super::{
    AdapterRuntimeState, AdmittedFrame, ContractAggregate, StreamAdapterError, aggregate_by_id,
    aggregate_semantic_digest, core_cut, latest_admission_ns, semantic_features, stable_unit,
    weighted_sum,
};
use crate::production::LATENCY_SCALES_SECONDS;
use crate::production::btc_dual_clock::{
    DriverJet, DualClockCore, DualClockPrimitives, KalshiObservation, SourceObservation,
};
use crate::production::btc_execution::{
    AccountSnapshotPrimitive, ActionKind, BtcExecutionCore, ExecutionBookPrimitive,
    ExecutionPrimitives, FillMoment, LifecycleIdentity, PriceBand, Side, UpstreamCandidate,
    UpstreamTargetPrimitive,
};
use crate::production::btc_family_fusion::{
    BasisKind, Family as FusionFamily, FamilyFusionCore, FusionPrimitives, SourceEvent,
};
use crate::production::btc_incremental::{
    BookPrimitive, Family as IncrementalFamily, IncrementalCore, IncrementalPrimitives,
    OfficialReplacement, SourcePrimitive,
};
#[cfg(any())]
use crate::production::btc_latency::{
    EndpointObservation, Innovation, LatencyBankCore, LatencyBankPrimitives, LatencyScalePrimitives,
};
use crate::production::btc_odds::{
    BtcOddsCore, ClosingSampleEvent, ContractGeometry, EqualityRule, OddsBook, OddsPrimitives,
    ReferenceEvent, RoundRule, SlotKind,
};
use crate::production::btc_reference::{
    BtcReferenceCore, DislocationPrimitives, ReferenceObservation,
};

#[cfg(any())]
pub(super) fn latency(
    core: &mut LatencyBankCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let slope = 2.0
        + 0.02
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id) * row.signal.tanh()
            });
    let acceleration = 3.0
        + 0.01
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id).powi(2) * row.signal.tanh()
            });
    let jerk = 4.0
        + 0.005
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id).powi(3) * row.signal.tanh()
            });
    let total_flow = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * (row.flow / (1.0 + row.flow.abs()))
    });
    let total_pressure = weighted_sum(inputs, |row| stable_unit(row.contract.id) * row.pressure);
    let total_uncertainty = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * row.uncertainty / (1.0 + row.uncertainty)
    });
    let derived = adapter_state.bind(
        "btc.latency.derived-bank",
        timed_semantic_digest("btc.latency.derived-bank", cut.cut_ns, inputs),
        latest_admission_ns(inputs),
    )?;
    let innovation_revisions = (0..LATENCY_SCALES_SECONDS.len())
        .map(|scale_index| {
            inputs
                .iter()
                .map(|row| {
                    let source = adapter_state.bind(
                        format!("btc.latency.source.{}.{scale_index}", row.contract.id),
                        row.semantic_digest,
                        cut.cut_ns,
                    )?;
                    let reference = adapter_state.bind(
                        format!("btc.latency.reference.{}.{scale_index}", row.contract.id),
                        row.semantic_digest,
                        cut.cut_ns.saturating_sub(scale_index as u64),
                    )?;
                    Ok((source, reference))
                })
                .collect::<Result<Vec<_>, StreamAdapterError>>()
        })
        .collect::<Result<Vec<_>, StreamAdapterError>>()?;
    let scales = std::array::from_fn(|scale_index| {
        let scale_seconds = LATENCY_SCALES_SECONDS[scale_index];
        let endpoints = [0.0_f64, 0.15, 0.35, 0.60, 0.85]
            .into_iter()
            .enumerate()
            .map(|(index, fraction)| {
                let offset_ns = (scale_seconds * fraction * 1e9).round() as u64;
                let event_ns = cut.cut_ns.saturating_sub(offset_ns);
                let time = -(offset_ns as f64) / 1e9;
                EndpointObservation {
                    generation: cut.contract_generation,
                    event_id: format!("adapter-latency-{scale_index}-{}-{index}", derived.version),
                    sequence: derived
                        .version
                        .saturating_sub(1)
                        .saturating_mul(5)
                        .saturating_add(index as u64 + 1),
                    event_ns,
                    admission_ns: derived.admission_ns,
                    value: 100.0 + slope * time + acceleration * time.powi(2) + jerk * time.powi(3),
                }
            })
            .collect();
        let source_innovations = inputs
            .iter()
            .enumerate()
            .map(|(row_index, row)| Innovation {
                generation: cut.contract_generation,
                event_id: format!(
                    "{}-source-{scale_index}-{}",
                    row.contract.id, innovation_revisions[scale_index][row_index].0.version
                ),
                admission_ns: innovation_revisions[scale_index][row_index].0.admission_ns,
                value: 0.1 + 0.01 * row.signal.tanh().abs(),
            })
            .collect();
        let reference_innovations = inputs
            .iter()
            .enumerate()
            .map(|(row_index, row)| Innovation {
                generation: cut.contract_generation,
                event_id: format!(
                    "{}-reference-{scale_index}-{}",
                    row.contract.id, innovation_revisions[scale_index][row_index].1.version
                ),
                admission_ns: innovation_revisions[scale_index][row_index].1.admission_ns,
                value: 0.1 + 0.01 * row.signal.tanh().abs(),
            })
            .collect();
        LatencyScalePrimitives {
            scale_seconds,
            endpoints,
            source_innovations,
            reference_innovations,
            endpoint_age_seconds: 0.000_001 * total_uncertainty,
            flow_mark: total_flow,
            flow_age_seconds: 0.0,
            flow_half_life_seconds: Some(5.0),
            opposite_touch_replenishment: 1.0 + total_pressure.abs(),
            signed_executed_flow: total_flow,
            response_completion: (0.5 + 0.02 * total_pressure.tanh()).clamp(0.05, 0.95),
            sigma_clock: 0.000_001 * total_uncertainty,
        }
    });
    let book = required(inputs, "B12")?;
    let official = required(inputs, "B08")?;
    let book_revision = adapter_state.bind(
        "btc.latency.book",
        book.semantic_digest,
        book.latest().admission_ns,
    )?;
    let probability_revision = adapter_state.bind(
        "btc.latency.probability",
        aggregate_semantic_digest("btc.latency.probability", inputs),
        latest_admission_ns(inputs),
    )?;
    let fair_probability = (0.5
        + 0.04
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id) * row.signal.tanh()
            }))
    .clamp(0.05, 0.95);
    let output = core.advance(&LatencyBankPrimitives {
        cut: core_cut(cut),
        scales,
        efficient_yes_log_odds: crate::production::logit(fair_probability),
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: book.quantity.clamp(0.01, 100.0),
        book_version: book_revision.version,
        probability_version: probability_revision.version,
        source_version: derived.version,
        reference_version: derived.version,
        book_admission_ns: book_revision.admission_ns,
        probability_admission_ns: probability_revision
            .admission_ns
            .max(official.latest().admission_ns),
    })?;
    let core_signal =
        output.scales.iter().map(|row| row.driver).sum::<f64>() / output.scales.len() as f64;
    let core_exhaustion = output
        .scales
        .iter()
        .map(|row| row.turn.exhaustion)
        .sum::<f64>()
        / output.scales.len() as f64;
    let selected = adapter_state.selected_three_forecast(
        Engine::BtcLatencyRescue,
        cut.cut_ns,
        inputs,
        core_signal,
        core_exhaustion,
    )?;
    let mut terminal = Vec::with_capacity(output.forecasts.len() * 4 + output.scales.len() * 2);
    for row in output.forecasts {
        terminal.extend([
            row.delta_log_odds,
            row.bid_yes,
            row.bid_no,
            row.uncertainty_per_contract,
        ]);
    }
    for row in output.scales {
        terminal.extend([row.driver, row.lead_lag_seconds]);
    }
    selected.append_to(&mut terminal);
    Ok(terminal)
}

pub(super) fn incremental(
    core: &mut IncrementalCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let sources = inputs
        .iter()
        .map(|row| {
            let revision = adapter_state.bind(
                format!("btc.incremental.source.{}", row.contract.id),
                row.semantic_digest,
                cut.cut_ns,
            )?;
            Ok(SourcePrimitive {
                source_id: row.contract.id.to_owned(),
                family: incremental_family(row),
                generation: cut.contract_generation,
                version: revision.version,
                admission_ns: revision.admission_ns,
                value: 100.0 * (0.01 * stable_unit(row.contract.id) * row.signal.tanh()).exp(),
                reliability: row.latest().reliability.clamp(0.0001, 1.0),
                flow_marks: std::array::from_fn(|index| {
                    (index as f64 + 1.0) * 0.01 * row.flow / (1.0 + row.flow.abs())
                }),
                payload_digest: row.semantic_digest,
            })
        })
        .collect::<Result<Vec<_>, StreamAdapterError>>()?;
    let book_source = required(inputs, "B12")?;
    let book_revision = adapter_state.bind(
        "btc.incremental.book",
        book_source.semantic_digest,
        book_source.latest().admission_ns,
    )?;
    let official_replacements = inputs
        .iter()
        .filter(|row| row.contract.kind == SourceKind::Reference)
        .enumerate()
        .map(|(index, row)| OfficialReplacement {
            slot: reference_slot(row).unwrap_or(index as u8 % 60),
            version: row.latest().sequence,
            admission_ns: row.latest().admission_ns,
            value: row.price.max(1e-6),
            official: row.contract.benchmark_role == BenchmarkRole::OfficialTruth,
        })
        .collect();
    let output = core.advance(IncrementalPrimitives {
        cut: core_cut(cut),
        sources,
        book: BookPrimitive {
            generation: cut.contract_generation,
            version: book_revision.version,
            admission_ns: book_revision.admission_ns,
            yes_mid: source_probability(book_source),
            executable_digest: book_source.semantic_digest,
        },
        official_replacements,
    })?;
    let mut terminal = vec![
        output.benchmark,
        output.probability_yes,
        output.response[0],
        output.response[1],
    ];
    for value in output.family_values.values() {
        terminal.push(*value);
    }
    for version in output.versions.values() {
        terminal.push(*version as f64);
    }
    Ok(terminal)
}

pub(super) fn dual_clock(
    core: &mut DualClockCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let observations = inputs
        .iter()
        .flat_map(|row| {
            row.frames.iter().map(|admitted| {
                let features = semantic_features(&admitted.frame.observation);
                SourceObservation {
                    source_id: row.contract.id.to_owned(),
                    message_type: format!("{:?}", row.contract.kind),
                    connection_generation: admitted.connection_generation,
                    event_id: admitted.frame.observation_id.clone(),
                    sequence: admitted.sequence,
                    contract_generation: cut.contract_generation,
                    source_event_seconds: admitted.frame.event_ns as f64 / 1e9,
                    source_publication_seconds: admitted
                        .frame
                        .publication_ns
                        .map(|value| value as f64 / 1e9),
                    local_receive_ns: admitted.admission_ns.saturating_sub(1_000),
                    local_admission_ns: admitted.admission_ns,
                    fair_probability: (0.5
                        + 0.08 * stable_unit(row.contract.id) * features.signal.tanh())
                    .clamp(0.05, 0.95),
                    reliability: admitted.reliability.clamp(0.0001, 1.0),
                    optional_half_life_seconds: row.optional_half_life_seconds(),
                    payload_digest: admitted.payload_digest,
                }
            })
        })
        .collect::<Vec<_>>();
    let aggregate_signal = inputs
        .iter()
        .map(|row| {
            let features = semantic_features(&row.latest().frame.observation);
            stable_unit(row.contract.id) * features.signal.tanh()
        })
        .sum::<f64>();
    let aggregate_pressure = inputs
        .iter()
        .map(|row| {
            let features = semantic_features(&row.latest().frame.observation);
            stable_unit(row.contract.id) * features.pressure
        })
        .sum::<f64>();
    let aggregate_flow = inputs
        .iter()
        .map(|row| {
            let features = semantic_features(&row.latest().frame.observation);
            features.flow / (1.0 + features.flow.abs())
        })
        .sum::<f64>();
    let driver_revision = adapter_state.bind(
        "btc.dual-clock.driver-bank",
        latest_input_digest("btc.dual-clock.driver-bank", inputs),
        latest_admission_ns(inputs),
    )?;
    let driver_jets = std::array::from_fn(|index| DriverJet {
        scale_seconds: LATENCY_SCALES_SECONDS[index],
        generation: cut.contract_generation,
        parent_version: driver_revision.version,
        parent_admission_ns: driver_revision.admission_ns,
        dx: 0.001 * aggregate_signal,
        ddx: 0.0001 * aggregate_pressure,
        dddx: 0.00001 * aggregate_flow,
        continuation_probability: (0.65 + 0.02 * aggregate_signal.tanh()).clamp(0.05, 0.95),
        turn_probability: (0.25 - 0.01 * aggregate_signal.tanh()).clamp(0.01, 0.90),
    });
    let kalshi = required(inputs, "B12")?;
    let kalshi_revision = adapter_state.bind(
        "btc.dual-clock.kalshi",
        kalshi.semantic_digest,
        kalshi.latest().admission_ns,
    )?;
    let decision_to_send_seconds = inputs
        .iter()
        .flat_map(|row| {
            row.frames.iter().map(|admitted| {
                let features = semantic_features(&admitted.frame.observation);
                (
                    format!(
                        "{}-decision-send-{}-{}-{}",
                        row.contract.id,
                        admitted.connection_generation,
                        admitted.sequence,
                        admitted.frame.observation_id
                    ),
                    (0.000_1
                        + features.latency_seconds.abs()
                        + 0.000_01 * stable_unit(row.contract.id) * features.signal.abs())
                    .min(1.0),
                )
            })
        })
        .collect();
    let send_to_ack_seconds = inputs
        .iter()
        .flat_map(|row| {
            row.frames.iter().map(|admitted| {
                let features = semantic_features(&admitted.frame.observation);
                (
                    format!(
                        "{}-send-ack-{}-{}-{}",
                        row.contract.id,
                        admitted.connection_generation,
                        admitted.sequence,
                        admitted.frame.observation_id
                    ),
                    (0.000_2
                        + 0.5 * features.latency_seconds.abs()
                        + 0.000_02 * stable_unit(row.contract.id) * features.signal.abs())
                    .min(1.0),
                )
            })
        })
        .collect();
    let output = core.advance(&DualClockPrimitives {
        cut: core_cut(cut),
        observations,
        driver_jets,
        kalshi: KalshiObservation {
            generation: cut.contract_generation,
            version: kalshi_revision.version,
            admission_ns: kalshi_revision.admission_ns,
            yes_mid: source_probability(kalshi),
        },
        decision_to_send_seconds,
        send_to_ack_seconds,
    })?;
    Ok(vec![
        output.fair_log_odds,
        output.kalshi_log_odds,
        output.residual,
        output.eta_mean,
        output.eta_variance,
        output.fast.delta_log_odds,
        output.fast.probability_yes,
        output.fast.uncertainty_per_contract,
        output.fast.arrival_cost_per_contract,
        output.fast.fill_cost_per_contract,
        output.slow.delta_log_odds,
        output.slow.probability_yes,
        output.slow.uncertainty_per_contract,
        output.slow.arrival_cost_per_contract,
        output.slow.fill_cost_per_contract,
    ])
}

pub(super) fn execution(
    core: &mut BtcExecutionCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let book_source = required(inputs, "B12")?;
    let contract_source = required(inputs, "B36")?;
    let book_revision = adapter_state.bind(
        "btc.execution.book",
        aggregate_semantic_digest("btc.execution.book", inputs),
        latest_admission_ns(inputs),
    )?;
    let private_admission = cut.private.reconciled_at_ns.unwrap_or(1).min(cut.cut_ns);
    let public_admission = inputs
        .iter()
        .map(|row| row.latest().admission_ns)
        .max()
        .unwrap_or(cut.cut_ns)
        .max(private_admission.saturating_add(1))
        .min(cut.cut_ns);
    let yes_mid = source_probability(book_source);
    let ask_micros = ((yes_mid + 0.01).clamp(0.01, 0.99) * 1_000_000.0).round() as i64;
    let bid_micros = ((yes_mid - 0.01).clamp(0.01, 0.99) * 1_000_000.0).round() as i64;
    let no_ask_micros = ((1.0 - yes_mid + 0.01).clamp(0.01, 0.99) * 1_000_000.0).round() as i64;
    let no_bid_micros = ((1.0 - yes_mid - 0.01).clamp(0.01, 0.99) * 1_000_000.0).round() as i64;
    let arrival_cost = 100_i64
        + inputs
            .iter()
            .map(|row| {
                ((1.1 + row.signal.tanh()) * stable_unit(row.contract.id) * 10_000.0).round() as i64
            })
            .sum::<i64>();
    let timeout_ns = (1_000_000.0
        * (1.0
            + weighted_sum(inputs, |row| {
                stable_unit(row.contract.id) * row.latency_seconds.abs()
            })))
    .round() as u64;
    let bands = |prefix: &str, price_micros: i64| {
        vec![PriceBand {
            band_id: format!("{prefix}-{}", book_revision.version),
            price_micros,
            quantity_centis: 100,
        }]
    };
    let moments = |price_micros: i64| {
        vec![FillMoment {
            filled_centis: 100,
            probability_millionths: 1_000_000,
            conditional_price_micros: price_micros,
            conditional_fee_micros: 0,
        }]
    };
    let book = ExecutionBookPrimitive {
        version: book_revision.version,
        event_id: format!("book-{}", book_revision.version),
        market_ticker: "BTC-ROW9".to_owned(),
        rule_digest: contract_source.semantic_digest,
        operator_limit_digest: [0x5a; 32],
        admission_ns: book_revision.admission_ns,
        yes_asks: bands("yes-ask", ask_micros),
        yes_bids: bands("yes-bid", bid_micros),
        no_asks: bands("no-ask", no_ask_micros),
        no_bids: bands("no-bid", no_bid_micros),
        fok_fill_moments: moments(ask_micros),
        ioc_fill_moments: moments(ask_micros),
        unseen_slippage_per_contract_micros: arrival_cost / 4,
        arrival_cost_per_contract_micros: arrival_cost,
        cancel_remainder_per_contract_micros: arrival_cost / 8,
        send_to_ack_q90_ns: timeout_ns,
        tif_timeout_ns: timeout_ns,
    };
    let account_id = cut
        .private
        .account_id
        .clone()
        .unwrap_or_else(|| "row9-account".to_owned());
    let snapshot = AccountSnapshotPrimitive {
        snapshot_id: format!("snapshot-{}", cut.private.snapshot_version.unwrap_or(1)),
        account_id: account_id.clone(),
        subaccount_id: "default".to_owned(),
        generation: cut.private.snapshot_version.unwrap_or(1),
        admission_ns: private_admission,
        complete: true,
        exposure_centis: 0,
        cumulative_cash_micros: 0,
        cumulative_fees_micros: 0,
        lifecycle: None,
        open_orders: Vec::new(),
    };
    let forecast_probability = (0.60
        + 0.02
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id) * row.signal.tanh()
            }))
    .clamp(0.51, 0.90);
    let target = UpstreamTargetPrimitive {
        target_id: format!("target-{}", cut.target_generation),
        forecast_revision: cut.target_generation.max(1),
        book_version: book.version,
        slot_revision: 1_000_000_u64
            .saturating_mul(cut.target_generation.max(1))
            .saturating_add(book.version),
        forecast_event_id: format!("forecast-{}", cut.target_generation),
        book_event_id: book.event_id.clone(),
        market_ticker: book.market_ticker.clone(),
        rule_digest: book.rule_digest,
        operator_limit_digest: book.operator_limit_digest,
        admission_ns: public_admission,
        candidate: UpstreamCandidate {
            candidate_id: format!("candidate-{}", cut.target_generation),
            lifecycle: LifecycleIdentity {
                engine_id: "btc-execution-owner".to_owned(),
                generation: cut.contract_generation,
                lifecycle_id: format!("BTC-ROW9:YES:{}", cut.target_generation),
                side: Side::Yes,
                birth_ns: cut.cut_ns,
                horizon_ns: 10_000_000_000,
                expiry_ns: cut.cut_ns.saturating_add(10_000_000_000),
                geometry_digest: contract_source.semantic_digest,
            },
            desired_exposure_centis: 100,
            probability: forecast_probability,
            uncertainty_per_contract_micros: (weighted_sum(inputs, |row| row.uncertainty) * 1_000.0)
                .round() as i64,
            economic_margin_per_contract_micros: 0,
        },
    };
    let output = core.advance(&ExecutionPrimitives {
        cut: core_cut(cut),
        account_id,
        subaccount_id: "default".to_owned(),
        target: Some(target),
        book,
        snapshot: Some(snapshot),
        private_events: Vec::new(),
        measured_reconciliation_cost_micros: arrival_cost / 16,
        measured_reconciliation_q90_ns: timeout_ns,
        mandatory_private_valid: true,
        private_overflow: false,
    })?;
    Ok(vec![
        output.actual_exposure_centis as f64,
        output.effective_exposure_centis as f64,
        output.target_exposure_centis as f64,
        output.exposure_error_centis as f64,
        action_kind_value(output.selected.kind),
        output.selected.quantity_centis as f64,
        output.selected.price_micros as f64,
        output.selected.exposure_term,
        output.selected.cost_term,
        output.selected.time_term,
        output.selected.ambiguity_term,
        output.selected.objective,
    ])
}

pub(super) fn family_fusion(
    core: &mut FamilyFusionCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let grouped_ids = [
        &["B05", "B06", "B07"][..],
        &["B19", "B20"][..],
        &["B21", "B22"][..],
        &["B29", "B30"][..],
    ];
    let grouped_set = grouped_ids
        .iter()
        .flat_map(|group| group.iter().copied())
        .collect::<BTreeSet<_>>();
    let mut events = inputs
        .iter()
        .filter(|row| !grouped_set.contains(row.contract.id))
        .map(|row| {
            let members = [row];
            fusion_event(cut, &members, row.contract.id, adapter_state)
        })
        .collect::<Result<Vec<_>, _>>()?;
    for ids in grouped_ids {
        let members = ids
            .iter()
            .filter_map(|id| aggregate_by_id(inputs, id))
            .collect::<Vec<_>>();
        if !members.is_empty() {
            events.push(fusion_event(cut, &members, ids[0], adapter_state)?);
        }
    }
    let geometry = required(inputs, "B08")?;
    let kalshi = required(inputs, "B12")?;
    let output = core.advance(FusionPrimitives {
        cut: core_cut(cut),
        source_events: events,
        geometry_probability_yes: (0.55 + 0.02 * geometry.signal.tanh()).clamp(0.05, 0.95),
        geometry_admission_ns: geometry.latest().admission_ns,
        kalshi_mid_yes: source_probability(kalshi),
        kalshi_admission_ns: kalshi.latest().admission_ns,
    })?;
    let mut terminal = vec![
        output.baseline_weight,
        output.latent_correction,
        output.family_variance,
        output.disagreement,
        output.fair_log_odds,
        output.fast.delta_log_odds,
        output.fast.probability_yes,
        output.fast.uncertainty_per_contract,
        output.slow.delta_log_odds,
        output.slow.probability_yes,
        output.slow.uncertainty_per_contract,
    ];
    for family in output.families {
        terminal.extend([
            family.innovation,
            family.reliability,
            family.disagreement,
            family.weight,
        ]);
    }
    Ok(terminal)
}

pub(super) fn odds(
    core: &mut BtcOddsCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let composite = causal_public_composite(inputs);
    let composite_revision = adapter_state.bind(
        "btc.odds.causal-public-composite",
        composite.payload_digest,
        cut.cut_ns,
    )?;
    let reference_events = vec![ReferenceEvent {
        source_id: "causal-public-composite".to_owned(),
        connection_generation: cut.contract_generation,
        sequence: composite_revision.version,
        event_id: format!("causal-public-composite-{}", composite_revision.version),
        payload_id: composite.payload_id.clone(),
        source_event_ns: composite_revision.admission_ns.saturating_sub(3_000),
        publication_ns: None,
        receive_ns: composite_revision.admission_ns.saturating_sub(2_000),
        retrieval_ns: composite_revision.admission_ns.saturating_sub(1_000),
        admission_ns: composite_revision.admission_ns,
        price: composite.price,
        official_anchor: false,
        snapshot: composite_revision.version == 1,
        gap: false,
    }];
    let geometry = geometry(inputs, adapter_state, "btc.odds.geometry")?;
    let closing_events = closing_events(inputs, &geometry);
    let output = core.advance(&OddsPrimitives {
        cut: core_cut(cut),
        reference_events,
        closing_events,
        geometry,
        book: odds_book(inputs, adapter_state, "btc.odds.book")?,
        mandatory_private_valid: true,
        private_overflow: false,
    })?;
    let mut terminal = vec![
        output.reference.x,
        output.reference.covariance,
        output.reference.drift,
        output.reference.diffusion,
        output.reference.jump_probability,
        output.reference.jump_minus,
        output.reference.jump_plus,
        output.settlement.probability_yes,
        output.settlement.uncertainty,
        output.settlement.compression_error,
    ];
    terminal.extend(output.response);
    for row in output.catchup {
        terminal.extend([
            row.delta_log_odds,
            row.probability_yes,
            row.bid_yes,
            row.bid_no,
            row.uncertainty_per_contract,
        ]);
    }
    Ok(terminal)
}

pub(super) fn reference(
    core: &mut BtcReferenceCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let mut observations = Vec::new();
    for row in inputs {
        let revision = adapter_state.bind(
            format!("btc.reference.semantic-observation.{}", row.contract.id),
            row.semantic_digest,
            row.latest().admission_ns,
        )?;
        let uncertainty = row.uncertainty.max(0.0);
        observations.push(ReferenceObservation {
            source_id: row.contract.id.to_owned(),
            family_id: format!("{:?}", reference_family(row)),
            connection_generation: cut.contract_generation,
            sequence: revision.version,
            event_id: format!("{}-semantic-{}", row.contract.id, revision.version),
            payload_id: hex(&row.semantic_digest),
            event_ns: revision.admission_ns.saturating_sub(2_000),
            receive_ns: revision.admission_ns.saturating_sub(1_000),
            admission_ns: revision.admission_ns,
            price: pseudo_reference_price_aggregate(row),
            observation_variance: 1e-4 + 1e-3 * uncertainty / (1.0 + uncertainty),
            official_anchor: row.contract.benchmark_role == BenchmarkRole::OfficialTruth,
            reported_variance: 1e-6 + 1e-4 * uncertainty / (1.0 + uncertainty),
            reconstruction_variance: 1e-6 + 1e-4 * row.signal.abs() / (1.0 + row.signal.abs()),
            snapshot: revision.version == 1,
            gap: false,
        });
    }
    let composite = causal_public_composite(inputs);
    let composite_revision = adapter_state.bind(
        "btc.reference.causal-public-composite",
        composite.payload_digest,
        cut.cut_ns,
    )?;
    observations.push(ReferenceObservation {
        source_id: "causal-public-composite".to_owned(),
        family_id: "causal_composite".to_owned(),
        connection_generation: cut.contract_generation,
        sequence: composite_revision.version,
        event_id: format!("causal-public-composite-{}", composite_revision.version),
        payload_id: composite.payload_id,
        event_ns: composite_revision.admission_ns.saturating_sub(1_000),
        receive_ns: composite_revision.admission_ns.saturating_sub(1_000),
        admission_ns: composite_revision.admission_ns,
        price: composite.price,
        observation_variance: composite.variance,
        official_anchor: false,
        reported_variance: composite.variance,
        reconstruction_variance: composite.variance,
        snapshot: composite_revision.version == 1,
        gap: false,
    });
    let geometry = geometry(inputs, adapter_state, "btc.reference.geometry")?;
    let closing_events = closing_events(inputs, &geometry);
    let output = core.advance(&DislocationPrimitives {
        cut: core_cut(cut),
        observations,
        closing_events,
        geometry,
        book: odds_book(inputs, adapter_state, "btc.reference.book")?,
        mandatory_reference_valid: true,
        mandatory_private_valid: true,
    })?;
    let mut terminal = vec![
        output.mixture_x,
        output.drift,
        output.diffusion,
        output.jump_amplitude,
        output.settlement.probability_yes,
        output.settlement.uncertainty,
        output.settlement.compression_error,
    ];
    terminal.extend(output.probabilities);
    terminal.extend(output.response);
    for regime in output.regimes {
        terminal.extend([regime.mean, regime.covariance]);
    }
    for family in output.families {
        terminal.extend([
            family.basis,
            family.basis_variance,
            family.innovation_variance,
            family.observation_variance,
            family.last_log_price,
        ]);
    }
    for row in output.catchup {
        terminal.extend([
            row.delta_reference,
            row.delta_log_odds,
            row.probability_yes,
            row.bid_yes,
            row.bid_no,
            row.uncertainty_per_contract,
        ]);
    }
    Ok(terminal)
}

fn required<'a>(
    inputs: &'a [ContractAggregate],
    id: &'static str,
) -> Result<&'a ContractAggregate, StreamAdapterError> {
    aggregate_by_id(inputs, id).ok_or(StreamAdapterError::MissingParent(id))
}

fn latest_input_digest(identity: &str, inputs: &[ContractAggregate]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(identity.as_bytes());
    for row in inputs {
        let latest = row.latest();
        digest.update(row.contract.id.as_bytes());
        digest.update(latest.connection_generation.to_be_bytes());
        digest.update(latest.sequence.to_be_bytes());
        digest.update(latest.admission_ns.to_be_bytes());
        digest.update(latest.payload_digest);
    }
    digest.finalize().into()
}

fn source_probability(row: &ContractAggregate) -> f64 {
    if (0.0001..0.9999).contains(&row.probability) && row.probability != 0.5 {
        row.probability.clamp(0.01, 0.99)
    } else {
        (0.5 + 0.05 * row.signal.tanh()).clamp(0.01, 0.99)
    }
}

fn reference_slot(row: &ContractAggregate) -> Option<u8> {
    row.frames.iter().rev().find_map(|admitted| {
        if let CanonicalObservation::Reference(reference) = &admitted.frame.observation {
            reference.sample_slot
        } else {
            None
        }
    })
}

fn incremental_family(row: &ContractAggregate) -> IncrementalFamily {
    match row.contract.kind {
        SourceKind::Derivative => IncrementalFamily::Derivative,
        SourceKind::Oracle | SourceKind::Reference => IncrementalFamily::Oracle,
        SourceKind::Prediction | SourceKind::Discovery => IncrementalFamily::Prediction,
        SourceKind::Trade => IncrementalFamily::Leader,
        SourceKind::Basis | SourceKind::NativeState | SourceKind::Rpc | SourceKind::Route => {
            IncrementalFamily::Native
        }
        SourceKind::ExecutionOutcome | SourceKind::PrivateAccount => IncrementalFamily::SlowContext,
        SourceKind::Book if row.contract.benchmark_role == BenchmarkRole::Constituent => {
            IncrementalFamily::Constituent
        }
        SourceKind::Book if row.contract.literal.starts_with("slow-context") => {
            IncrementalFamily::SlowContext
        }
        SourceKind::Book => IncrementalFamily::Leader,
    }
}

fn fusion_family(row: &ContractAggregate) -> FusionFamily {
    match incremental_family(row) {
        IncrementalFamily::Constituent => FusionFamily::Constituent,
        IncrementalFamily::Leader => FusionFamily::Leader,
        IncrementalFamily::Derivative => FusionFamily::Derivative,
        IncrementalFamily::Oracle => FusionFamily::Oracle,
        IncrementalFamily::Prediction => FusionFamily::Prediction,
        IncrementalFamily::Native => FusionFamily::Native,
        IncrementalFamily::SlowContext => FusionFamily::SlowContext,
    }
}

fn fusion_event(
    cut: &ConsistentEngineCut,
    rows: &[&ContractAggregate],
    identity: &str,
    adapter_state: &mut AdapterRuntimeState,
) -> Result<SourceEvent, StreamAdapterError> {
    let first = rows[0];
    let signal = rows
        .iter()
        .map(|row| stable_unit(row.contract.id) * row.signal.tanh())
        .sum::<f64>()
        / rows.len() as f64;
    // Availability decay is applied by the frozen owner from the event age
    // and optional half-life.  Binding that decay as base reliability would
    // both double-count age and mutate immutable source metadata.
    let reliability = 1.0_f64;
    let mut digest = Sha256::new();
    for row in rows {
        let latest = row.latest();
        digest.update(row.contract.id.as_bytes());
        digest.update(latest.connection_generation.to_be_bytes());
        digest.update(latest.sequence.to_be_bytes());
        digest.update(latest.payload_digest);
    }
    let payload_digest = digest.finalize().into();
    let revision = adapter_state.bind(
        format!("btc.family-fusion.logical-{identity}"),
        payload_digest,
        cut.cut_ns,
    )?;
    Ok(SourceEvent {
        source_id: format!("logical-{identity}"),
        event_id: format!("logical-{identity}-{}", revision.version),
        logical_event_id: format!("logical-event-{identity}-{}", revision.version),
        family: fusion_family(first),
        logical_publisher: first.contract.logical_publisher.to_owned(),
        relay_cluster: if rows.len() > 1 {
            format!("logical-cluster-{identity}")
        } else {
            String::new()
        },
        generation: cut.contract_generation,
        sequence: revision.version,
        admission_ns: revision.admission_ns,
        innovation: 0.02 * signal,
        base_reliability: reliability.clamp(0.0001, 1.0),
        optional_half_life_seconds: first.optional_half_life_seconds(),
        basis_kind: match first.contract.kind {
            SourceKind::Basis => BasisKind::UsdUsdt,
            SourceKind::Derivative => BasisKind::Derivative,
            SourceKind::Oracle | SourceKind::Reference => BasisKind::Oracle,
            _ => BasisKind::None,
        },
        payload_digest,
    })
}

fn pseudo_reference_price(row: &ContractAggregate) -> f64 {
    pseudo_reference_price_frame(row, row.latest())
}

fn pseudo_reference_price_aggregate(row: &ContractAggregate) -> f64 {
    100.0 * (0.01 * stable_unit(row.contract.id) * row.signal.tanh()).exp()
}

fn pseudo_reference_price_frame(row: &ContractAggregate, admitted: &AdmittedFrame) -> f64 {
    let features = semantic_features(&admitted.frame.observation);
    100.0 * (0.01 * stable_unit(row.contract.id) * features.signal.tanh()).exp()
}

struct CausalComposite {
    price: f64,
    variance: f64,
    payload_id: String,
    payload_digest: [u8; 32],
}

fn causal_public_composite(inputs: &[ContractAggregate]) -> CausalComposite {
    let official_log = inputs
        .iter()
        .find(|row| row.contract.benchmark_role == BenchmarkRole::OfficialTruth)
        .map_or(100.0_f64.ln(), |row| pseudo_reference_price(row).ln());
    let mut groups = BTreeMap::<&str, (f64, f64, f64)>::new();
    let mut payload = Sha256::new();
    for row in inputs {
        let reliability = row.latest().reliability.clamp(0.0001, 1.0);
        let entry = groups
            .entry(row.contract.logical_publisher)
            .or_insert((0.0, 0.0, 0.0));
        entry.0 += reliability * pseudo_reference_price_aggregate(row).ln();
        entry.1 += reliability;
        entry.2 += reliability;
        payload.update(row.contract.id.as_bytes());
        payload.update(row.latest().connection_generation.to_be_bytes());
        payload.update(row.latest().sequence.to_be_bytes());
        payload.update(row.latest().admission_ns.to_be_bytes());
        payload.update(row.semantic_digest);
        payload.update(reliability.to_bits().to_be_bytes());
    }
    let mut weighted_log = 0.0;
    let mut confidence = 0.0;
    for (log_sum, sample_weight, evidence) in groups.values() {
        let group_confidence = evidence / (1.0 + evidence);
        weighted_log += group_confidence * (log_sum / sample_weight);
        confidence += group_confidence;
    }
    let fused_log = if confidence > 0.0 {
        let evidence_weight = confidence / (1.0 + confidence);
        evidence_weight.mul_add(weighted_log / confidence - official_log, official_log)
    } else {
        official_log
    };
    let payload_digest: [u8; 32] = payload.finalize().into();
    CausalComposite {
        price: fused_log.exp(),
        variance: 1e-4 + 1e-3 / (1.0 + confidence),
        payload_id: hex(&payload_digest),
        payload_digest,
    }
}

fn closing_events(
    inputs: &[ContractAggregate],
    geometry: &ContractGeometry,
) -> Vec<ClosingSampleEvent> {
    inputs
        .iter()
        .filter(|row| row.contract.kind == SourceKind::Reference)
        .filter_map(|row| {
            let slot = usize::from(reference_slot(row)?);
            let scheduled_ns = geometry.closing_schedule_ns[slot];
            (scheduled_ns <= row.latest().frame.event_ns).then(|| ClosingSampleEvent {
                event_id: format!("closing-{}-{}", row.contract.id, row.latest().sequence),
                slot,
                scheduled_ns,
                kind: if row.contract.benchmark_role == BenchmarkRole::OfficialTruth {
                    SlotKind::Official
                } else {
                    SlotKind::Provisional
                },
                value_units: (pseudo_reference_price(row) * 100.0).round() as i64,
                version: row.latest().sequence,
                admission_ns: row.latest().admission_ns,
            })
        })
        .collect()
}

fn geometry(
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
    identity: &'static str,
) -> Result<ContractGeometry, StreamAdapterError> {
    let source = required(inputs, "B36")?;
    let descriptor = source
        .frames
        .iter()
        .rev()
        .find_map(|frame| match &frame.frame.observation {
            CanonicalObservation::Discovery(discovery) => Some(&discovery.descriptor),
            _ => None,
        })
        .ok_or(StreamAdapterError::InvalidAggregate("B36"))?;
    let mut digest = Sha256::new();
    digest.update(descriptor.generation.to_be_bytes());
    digest.update(descriptor.instrument.as_bytes());
    digest.update(descriptor.underlying.as_bytes());
    digest.update(descriptor.rule_digest);
    digest.update(descriptor.strike.to_bits().to_be_bytes());
    digest.update(descriptor.payout_dollars.to_bits().to_be_bytes());
    digest.update(descriptor.price_tick.to_bits().to_be_bytes());
    digest.update(descriptor.quantity_increment.to_bits().to_be_bytes());
    digest.update(descriptor.opens_ns.to_be_bytes());
    digest.update(descriptor.closes_ns.to_be_bytes());
    digest.update(descriptor.settlement_ns.to_be_bytes());
    digest.update([u8::from(descriptor.active)]);
    let revision = adapter_state.bind(
        identity,
        digest.finalize().into(),
        source.latest().admission_ns,
    )?;
    let decimals = 2_u8;
    let scale = 10_i64.pow(u32::from(decimals));
    let strike = (descriptor.strike * scale as f64).round() as i64;
    Ok(ContractGeometry {
        version: revision.version,
        rule_digest: descriptor.rule_digest,
        opening_official_units: [strike; 60],
        published_strike_units: strike,
        decimals,
        round_rule: RoundRule::HalfUp,
        equality_rule: EqualityRule::YesOnEqual,
        closing_schedule_ns: std::array::from_fn(|index| {
            descriptor
                .closes_ns
                .saturating_sub((59 - index) as u64 * 1_000_000_000)
        }),
        settlement_ns: descriptor.settlement_ns,
        admission_ns: revision.admission_ns,
    })
}

fn odds_book(
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
    identity: &'static str,
) -> Result<OddsBook, StreamAdapterError> {
    let source = required(inputs, "B12")?;
    let revision = adapter_state.bind(
        identity,
        source.semantic_digest,
        source.latest().admission_ns,
    )?;
    let mid = source_probability(source);
    Ok(OddsBook {
        version: revision.version,
        yes_bid: (mid - 0.01).clamp(0.001, 0.998),
        yes_ask: (mid + 0.01).clamp(0.002, 0.999),
        no_bid: (1.0 - mid - 0.01).clamp(0.001, 0.998),
        no_ask: (1.0 - mid + 0.01).clamp(0.002, 0.999),
        quantity: source.quantity.clamp(0.01, 100.0),
        admission_ns: revision.admission_ns,
    })
}

fn reference_family(row: &ContractAggregate) -> &'static str {
    match row.contract.kind {
        SourceKind::Reference => "official",
        SourceKind::Oracle => "oracle",
        SourceKind::Derivative => "derivative",
        SourceKind::Prediction | SourceKind::Discovery => "prediction",
        SourceKind::Trade => "trade",
        SourceKind::Basis => "basis",
        SourceKind::Book if row.contract.benchmark_role == BenchmarkRole::Constituent => {
            "constituent"
        }
        SourceKind::Book => "leader",
        _ => "auxiliary",
    }
}

fn action_kind_value(kind: ActionKind) -> f64 {
    match kind {
        ActionKind::Wait => 0.0,
        ActionKind::Cancel => 1.0,
        ActionKind::Submit => 2.0,
        ActionKind::Reconcile => 3.0,
        ActionKind::NoAction => 4.0,
    }
}

fn hex(bytes: &[u8]) -> String {
    const TABLE: &[u8; 16] = b"0123456789abcdef";
    let mut value = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        value.push(TABLE[usize::from(byte >> 4)] as char);
        value.push(TABLE[usize::from(byte & 0x0f)] as char);
    }
    value
}
