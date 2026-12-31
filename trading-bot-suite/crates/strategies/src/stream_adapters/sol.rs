use market_data::{ConsistentEngineCut, SourceKind};
use sha2::{Digest, Sha256};

use super::{
    AdapterRuntimeState, ContractAggregate, StreamAdapterError, aggregate_by_id, core_cut,
    latest_admission_ns, stable_unit, timed_semantic_digest, weighted_sum,
};
#[cfg(any())]
use crate::production::sol_flow::{
    EventType, FlowContext, FlowPrimitives, MarkedEvent, SolFlowCore,
};
use crate::production::sol_graph::{
    EdgePrimitive, GraphFace, GraphNode, GraphPrimitives, SheafRestriction, SolGraphCore,
    edge_log_cost,
};
use crate::production::sol_imitation::{
    CHANNEL_COUNT, ChannelSample, OraclePrimitives, OracleSide, SheafCell,
    SleeveSeed as OracleSleeveSeed, SolImitationCore,
};
use crate::production::sol_slot::{
    BranchSeed, BranchState, Commitment, HazardOutcome, HybridEvent, HybridEventKind,
    HybridPrimitives, MeasurementKind, NativeIntent, ScalarMeasurement, SolSlotCore,
};
use crate::production::sol_transfer::{
    EndpointSample, SCALES_SECONDS, ScalePrimitives, SleeveSeed as TransferSleeveSeed, SleeveSide,
    SolTransferCore, TransferPrimitives,
};

pub(super) fn transfer(
    core: &mut SolTransferCore,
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
    let flow = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * row.flow / (1.0 + row.flow.abs())
    });
    let pressure = (0.05 * weighted_sum(inputs, |row| stable_unit(row.contract.id) * row.pressure))
        .clamp(-1.0, 1.0);
    let cut_ns = cut.cut_ns;
    let endpoint_revision = adapter_state.bind(
        "sol.transfer.endpoint-bank",
        timed_semantic_digest("sol.transfer.endpoint-bank", cut.cut_ns, inputs),
        latest_admission_ns(inputs),
    )?;
    let scales = std::array::from_fn(|index| ScalePrimitives {
        scale_seconds: SCALES_SECONDS[index],
        underlying: transfer_samples(
            "underlying",
            index,
            SCALES_SECONDS[index],
            cut_ns,
            100.0,
            slope,
            acceleration,
            jerk,
            cut.contract_generation,
            endpoint_revision.version,
            endpoint_revision.admission_ns,
        ),
        kalshi: transfer_samples(
            "kalshi",
            index,
            SCALES_SECONDS[index],
            cut_ns,
            50.0,
            0.5 * slope,
            0.6 * acceleration,
            0.7 * jerk,
            cut.contract_generation,
            endpoint_revision.version,
            endpoint_revision.admission_ns,
        ),
        signed_flow: flow,
        book_pressure: pressure,
        absorption: (0.55
            + 0.03
                * weighted_sum(inputs, |row| {
                    stable_unit(row.contract.id) * row.uncertainty / (1.0 + row.uncertainty)
                }))
        .clamp(0.05, 0.95),
        response_completion: (0.55 + 0.03 * pressure).clamp(0.05, 0.95),
    });
    let benchmark = required(inputs, "SL20")?;
    let book = required(inputs, "SL21")?;
    let yes_birth_ns = sleeve_birth_ns(cut.cut_ns, 200_000_000);
    let no_birth_ns = sleeve_birth_ns(cut.cut_ns, 1_000_000_000);
    let output = core.advance(&TransferPrimitives {
        cut: core_cut(cut),
        scales,
        sleeves: vec![
            TransferSleeveSeed {
                sleeve_id: format!("transfer-yes-{yes_birth_ns}"),
                side: SleeveSide::Yes,
                primary_scale: 1,
                horizon: 0,
                birth_ns: yes_birth_ns,
            },
            TransferSleeveSeed {
                sleeve_id: format!("transfer-no-{no_birth_ns}"),
                side: SleeveSide::No,
                primary_scale: 2,
                horizon: 1,
                birth_ns: no_birth_ns,
            },
        ],
        efficient_yes_log_odds: crate::production::logit(
            (0.55
                + 0.02
                    * weighted_sum(inputs, |row| {
                        stable_unit(row.contract.id) * row.signal.tanh()
                    }))
            .clamp(0.05, 0.95),
        ),
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: book.quantity.clamp(0.01, 100.0),
        benchmark_probability_yes: source_probability(benchmark),
        mandatory_benchmark_admission_ns: benchmark.latest().admission_ns,
        book_admission_ns: book.latest().admission_ns,
    })?;
    let mut terminal = vec![output.settlement_probability_yes];
    for row in output.scales {
        terminal.extend([
            row.underlying.level,
            row.underlying.velocity,
            row.underlying.acceleration,
            row.underlying.jerk,
            row.underlying.curvature,
            row.kalshi.level,
            row.kalshi.velocity,
            row.kalshi.acceleration,
            row.kalshi.jerk,
            row.kalshi.curvature,
            row.phase_difference,
            row.coherence,
            row.group_delay_seconds,
            row.continuation,
            row.exhaustion,
            row.false_bottom,
            row.resumed,
        ]);
    }
    for row in output.forecasts {
        terminal.extend([
            row.predicted_turn_seconds,
            row.predicted_amplitude,
            row.delta_log_odds,
            row.future_executable_bid,
            row.uncertainty_per_contract,
            row.turn_margin_debit,
        ]);
    }
    Ok(terminal)
}

pub(super) fn hybrid(
    core: &mut SolSlotCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    _adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let aggregate_signal = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * row.signal.tanh()
    });
    let mut mean = [0.0; 12];
    for (index, value) in mean.iter_mut().enumerate() {
        *value = 0.01
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id).powi((index % 3 + 1) as i32) * row.signal.tanh()
            });
    }
    mean[3] = crate::production::logit((0.55 + 0.01 * aggregate_signal).clamp(0.05, 0.95));
    let events = inputs
        .iter()
        .filter(|row| matches!(row.contract.id, "SL01" | "SL02" | "SL03" | "SL04" | "SL05"))
        .map(|row| hybrid_event(cut, row))
        .collect();
    let measurements = inputs
        .iter()
        .map(|row| {
            let kind = measurement_kind(row.contract.id);
            ScalarMeasurement {
                measurement_id: format!(
                    "measurement-{}-{}",
                    row.contract.id,
                    row.latest().sequence
                ),
                generation: cut.contract_generation,
                kind,
                value: measurement_value(kind, row),
                reported_variance: 1e-4 + 1e-4 * row.uncertainty / (1.0 + row.uncertainty),
                clock_variance: 1e-6 * row.latency_seconds.abs(),
                sheaf_variance: 1e-6 * row.signal.abs(),
                basis_variance: if row.contract.kind == SourceKind::Basis {
                    1e-4 * row.uncertainty.max(1e-6)
                } else {
                    0.0
                },
                admission_ns: row.latest().admission_ns,
                branch_id: None,
            }
        })
        .collect();
    let native_signal = |id: &str| aggregate_by_id(inputs, id).map_or(0.0, |row| row.signal.tanh());
    let public_book = required(inputs, "SL21")?;
    let output = core.advance(&HybridPrimitives {
        cut: core_cut(cut),
        branch_seeds: if core.needs_branch_seed() {
            vec![BranchSeed {
                branch_id: "canonical".to_owned(),
                probability: 1.0,
                mean,
                covariance_diagonal: [1e-3; 12],
                commitment: Commitment::Processed,
                conflict: false,
                leader_id: "row9-leader".to_owned(),
            }]
        } else {
            Vec::new()
        },
        events,
        measurements,
        native: NativeIntent {
            standardized_priority_fee: (0.2 + 0.05 * native_signal("SL05")).max(0.0),
            account_conflict: native_signal("SL05") > 0.95,
            leader_reliability: (0.75 + 0.05 * native_signal("SL04")).clamp(0.05, 1.0),
            congestion: (0.20
                + 0.03
                    * (native_signal("SL01")
                        + native_signal("SL02")
                        + native_signal("SL03")
                        + native_signal("SL05")))
            .max(0.0),
            observed_outcome: HazardOutcome::Survive,
        },
        dependency_versions: inputs
            .iter()
            .map(|row| (row.contract.id.to_owned(), row.latest().sequence))
            .collect(),
        efficient_yes_log_odds: crate::production::logit(
            (0.55 + 0.01 * aggregate_signal).clamp(0.05, 0.95),
        ),
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: public_book.quantity.clamp(0.01, 100.0),
        mandatory_branch_truth_valid: true,
        book_admission_ns: public_book.latest().admission_ns,
    })?;
    let mut terminal = vec![
        output.discarded_probability_mass,
        if output.resampled { 1.0 } else { 0.0 },
    ];
    let mut weighted_mean = [0.0; 12];
    let mut weighted_phase = 0.0;
    let mut conflict_mass = 0.0;
    let mut commitment_mass = [0.0; 5];
    let mut concentration = 0.0;
    for branch in &output.branches {
        concentration += branch.probability.powi(2);
        weighted_phase += branch.probability * branch.slot_phase;
        conflict_mass += branch.probability * f64::from(branch.conflict);
        commitment_mass[commitment_index(branch.commitment)] += branch.probability;
        for (aggregate, value) in weighted_mean.iter_mut().zip(branch.mean) {
            *aggregate += branch.probability * value;
        }
    }
    terminal.extend([
        output.branches.len() as f64,
        concentration,
        weighted_phase,
        conflict_mass,
    ]);
    terminal.extend(weighted_mean);
    terminal.extend(commitment_mass);
    for word in hybrid_branch_digest(&output.branches) {
        terminal.push(f64::from(word));
    }
    for (_, rates) in output.hazard_rates {
        terminal.extend([rates.inclusion, rates.fail, rates.drop, rates.dead]);
    }
    for row in output.forecasts {
        terminal.extend([
            row.probability_yes,
            row.probability_no,
            row.bid_yes,
            row.bid_no,
            row.uncertainty_per_contract,
        ]);
    }
    Ok(terminal)
}

fn commitment_index(commitment: Commitment) -> usize {
    match commitment {
        Commitment::SlotStart => 0,
        Commitment::Processed => 1,
        Commitment::Confirmed => 2,
        Commitment::Rooted => 3,
        Commitment::Dead => 4,
    }
}

fn hybrid_branch_digest(branches: &[BranchState]) -> [u32; 8] {
    let mut digest = Sha256::new();
    digest.update((branches.len() as u64).to_be_bytes());
    for branch in branches {
        digest.update((branch.branch_id.len() as u64).to_be_bytes());
        digest.update(branch.branch_id.as_bytes());
        digest.update(branch.probability.to_bits().to_be_bytes());
        for value in branch.mean {
            digest.update(value.to_bits().to_be_bytes());
        }
        for row in branch.covariance {
            for value in row {
                digest.update(value.to_bits().to_be_bytes());
            }
        }
        digest.update([commitment_index(branch.commitment) as u8]);
        digest.update([u8::from(branch.conflict)]);
        digest.update((branch.leader_id.len() as u64).to_be_bytes());
        digest.update(branch.leader_id.as_bytes());
        digest.update(branch.slot_phase.to_bits().to_be_bytes());
    }
    let digest: [u8; 32] = digest.finalize().into();
    std::array::from_fn(|index| {
        u32::from_be_bytes(
            digest[index * 4..index * 4 + 4]
                .try_into()
                .expect("SHA-256 word is exactly four bytes"),
        )
    })
}

pub(super) fn graph(
    core: &mut SolGraphCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    _adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let route_effect = 0.005
        * ["SL06", "SL07", "SL08"]
            .into_iter()
            .filter_map(|id| aggregate_by_id(inputs, id))
            .map(|row| stable_unit(row.contract.id) * row.signal.tanh())
            .sum::<f64>();
    let all_effect = 0.0002
        * weighted_sum(inputs, |row| {
            stable_unit(row.contract.id) * row.signal.tanh()
        });
    let edge = |id: &str, from: usize, to: usize, base_cost: f64, account_mask: u64| {
        let cost =
            (base_cost + all_effect + if id == "E1" { route_effect } else { 0.0 }).max(0.001);
        EdgePrimitive {
            id: id.to_owned(),
            from,
            to,
            exchange_rate: (-cost).exp(),
            reference_rate: 1.0,
            fee_fraction: 0.0,
            latency_seconds: inputs
                .iter()
                .map(|row| row.latency_seconds.abs())
                .sum::<f64>()
                * 1e-5,
            failure_probability: (0.0001 * inputs.iter().map(|row| row.uncertainty).sum::<f64>())
                .clamp(0.0, 0.05),
            age_seconds: 0.0,
            quoted_input_quantity: 1.0,
            exchange_rate_slope: 0.0001 * all_effect,
            quantity_out: 10.0,
            account_mask,
            admission_ns: cut.cut_ns.saturating_sub(1),
        }
    };
    let nodes = vec![
        GraphNode { id: "A".to_owned() },
        GraphNode { id: "B".to_owned() },
        GraphNode { id: "S".to_owned() },
        GraphNode { id: "T".to_owned() },
    ];
    let edges = vec![
        edge("E1", 2, 0, 0.4, 1),
        edge("E2", 0, 3, 0.6, 2),
        edge("E3", 2, 1, 0.3, 4),
        edge("E4", 1, 3, 1.0, 8),
    ];
    let sheaf_restrictions = inputs
        .iter()
        .map(|row| SheafRestriction {
            id: format!("sheaf-{}", row.contract.id),
            source_value: 0.10 + 0.02 * stable_unit(row.contract.id) * row.signal.tanh(),
            target_value: 0.02 * stable_unit(row.contract.id),
            scale: 1.0,
            source_unit: "usd_per_sol".to_owned(),
            target_unit: "usd_per_sol".to_owned(),
            source_basis: "canonical-usd".to_owned(),
            target_basis: "canonical-usd".to_owned(),
            source_time_basis: "admission".to_owned(),
            target_time_basis: "admission".to_owned(),
            admission_ns: row.latest().admission_ns,
        })
        .collect();
    let (source_measure, target_measure) = balanced_graph_measures(&edges, nodes.len())?;
    let native_buy = 2.0
        + weighted_sum(inputs, |row| {
            stable_unit(row.contract.id) * row.flow.max(0.0) / (1.0 + row.flow.abs())
        });
    let native_sell = 1.0
        + weighted_sum(inputs, |row| {
            stable_unit(row.contract.id) * (-row.flow).max(0.0) / (1.0 + row.flow.abs())
        });
    let output = core.advance(&GraphPrimitives {
        cut: core_cut(cut),
        nodes,
        edges,
        faces: vec![GraphFace {
            id: "route-cycle".to_owned(),
            oriented_edges: vec![
                ("E1".to_owned(), 1),
                ("E2".to_owned(), 1),
                ("E4".to_owned(), -1),
                ("E3".to_owned(), -1),
            ],
        }],
        sheaf_restrictions,
        source_node: 2,
        target_node: 3,
        source_measure,
        target_measure,
        native_buy_intent: native_buy.max(0.0),
        native_sell_intent: native_sell.max(0.0),
        quantity: 1.0,
    })?;
    let route_signature = output
        .route
        .best
        .edge_ids
        .iter()
        .flat_map(|id| id.bytes())
        .fold(0_u64, |state, byte| {
            state.wrapping_mul(131) + u64::from(byte)
        }) as f64;
    let mut terminal = vec![
        output.route.best.cost,
        output.route.margin,
        route_signature,
        output.uot.objective,
        output.uot.residual,
        output.uot.transported_mass,
        output.force,
    ];
    terminal.extend(output.instruments);
    for row in output.forecasts {
        let quantity_specific_candidate =
            row.delta_log_odds - 0.01 * output.route.best.cost - row.uncertainty_per_contract;
        terminal.extend([
            row.delta_log_odds,
            row.uncertainty_per_contract,
            quantity_specific_candidate,
        ]);
    }
    Ok(terminal)
}

fn balanced_graph_measures(
    edges: &[EdgePrimitive],
    dimension: usize,
) -> Result<(Vec<f64>, Vec<f64>), StreamAdapterError> {
    let mut costs = vec![vec![32.0_f64; dimension]; dimension];
    for (index, row) in costs.iter_mut().enumerate() {
        row[index] = 0.0;
    }
    for edge in edges {
        costs[edge.from][edge.to] = costs[edge.from][edge.to].min(edge_log_cost(edge)?);
    }
    for pivot in 0..dimension {
        for row in 0..dimension {
            for column in 0..dimension {
                costs[row][column] =
                    costs[row][column].min(costs[row][pivot] + costs[pivot][column]);
            }
        }
    }
    let kernel = costs
        .iter()
        .map(|row| {
            row.iter()
                .map(|cost| (-cost.clamp(-32.0, 32.0) / 0.05).exp())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let source = kernel.iter().map(|row| row.iter().sum()).collect();
    let target = (0..dimension)
        .map(|column| kernel.iter().map(|row| row[column]).sum())
        .collect();
    Ok((source, target))
}

#[cfg(any())]
pub(super) fn flow(
    core: &mut SolFlowCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let events = inputs
        .iter()
        .map(|row| {
            let revision = adapter_state.bind(
                format!("sol.flow.semantic-event.{}", row.contract.id),
                row.semantic_digest,
                row.latest().admission_ns,
            )?;
            let direction = if row.signal >= 0.0 { 1.0 } else { -1.0 };
            Ok(MarkedEvent {
                source_id: row.contract.id.to_owned(),
                connection_generation: cut.contract_generation,
                event_id: format!("flow-{}-{}", row.contract.id, revision.version),
                event_type: flow_event_type(row),
                parent_id: format!("parent-{}-{}", row.contract.id, revision.version),
                logical_publisher: row.contract.logical_publisher.to_owned(),
                payload_digest: row.semantic_digest,
                generation: cut.contract_generation,
                sequence: revision.version,
                event_ns: revision.admission_ns.saturating_sub(1_000),
                admission_ns: revision.admission_ns,
                quantity_native: 1.0 + 0.10 * row.quantity / (1.0 + row.quantity),
                standardized_notional: 0.4
                    + 0.08 * stable_unit(row.contract.id) * row.signal.tanh(),
                standardized_priority: 0.2 + 0.05 * stable_unit(row.contract.id) * row.pressure,
                proxy: false,
                signed_executable_quantity: direction
                    * (1.0
                        + stable_unit(row.contract.id) * row.flow.abs() / (1.0 + row.flow.abs())),
                delta_k: direction * (0.5 + 0.1 * row.signal.tanh().abs()),
                preimpact_depleted_depth: 10.0 + row.quantity / (1.0 + row.quantity),
                restored_depleted_depth: [2.0, 4.0, 6.0, 8.0]
                    .map(|value| value + 0.05 * stable_unit(row.contract.id) * row.signal.tanh()),
                add_depth: 6.0 + 0.1 * row.pressure.max(0.0),
                cancel_depth: 2.0 + 0.1 * (-row.pressure).max(0.0),
                preimpact_depth: 10.0,
                burst_rms: 3.0 + 0.1 * row.flow.abs() / (1.0 + row.flow.abs()),
                continuation_rms: 0.1 + 0.01 * row.signal.abs() / (1.0 + row.signal.abs()),
            })
        })
        .collect::<Result<Vec<_>, StreamAdapterError>>()?;
    let pressure = (0.05 * weighted_sum(inputs, |row| stable_unit(row.contract.id) * row.pressure))
        .clamp(-1.0, 1.0);
    let conflict = (0.1
        + 0.02
            * ["SL01", "SL02", "SL03", "SL04", "SL05"]
                .into_iter()
                .filter_map(|id| aggregate_by_id(inputs, id))
                .map(|row| row.uncertainty / (1.0 + row.uncertainty))
                .sum::<f64>())
    .clamp(0.0, 1.0);
    let congestion = (0.2
        + 0.02
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id) * row.latency_seconds.abs()
            }))
    .max(0.0);
    let output = core.advance(FlowPrimitives {
        cut: core_cut(cut),
        generation_birth_ns: 0,
        events,
        context: FlowContext {
            book_pressure: pressure,
            conflict,
            congestion,
            admission_ns: cut.cut_ns.saturating_sub(1),
        },
    })?;
    let selected = adapter_state.selected_three_forecast(
        Engine::SolFlowExhaustion,
        cut.cut_ns,
        inputs,
        output.force,
        output.failed_extreme,
    )?;
    let mut terminal = vec![
        output.excitation,
        output.inhibition,
        output.branching_radius,
        output.branching_scale,
        output.response_rate,
        output.flow_rate,
        output.impact_efficiency,
        output.resilience,
        output.replenishment,
        output.failed_extreme,
        output.hazards.turn_rate,
        output.hazards.pause_rate,
        output.hazards.resume_rate,
        output.hazards.survival,
        output.hazards.turn_probability,
        output.hazards.pause_probability,
        output.hazards.resume_probability,
        output.force,
    ];
    terminal.extend(output.intensities);
    terminal.extend(output.resilience_by_kernel);
    terminal.extend(output.standardized_predictors);
    for row in output.forecasts {
        terminal.push(row.delta_log_odds);
    }
    selected.append_to(&mut terminal);
    Ok(terminal)
}

pub(super) fn imitation(
    core: &mut SolImitationCore,
    cut: &ConsistentEngineCut,
    inputs: &[ContractAggregate],
    adapter_state: &mut AdapterRuntimeState,
) -> Result<Vec<f64>, StreamAdapterError> {
    let mut channel_values = [0.0; CHANNEL_COUNT];
    let mut channel_members = [0_u32; CHANNEL_COUNT];
    let mut channel_inputs: [Vec<&ContractAggregate>; CHANNEL_COUNT] =
        std::array::from_fn(|_| Vec::new());
    for row in inputs {
        let channel = imitation_channel(row.contract.id);
        channel_values[channel] += stable_unit(row.contract.id) * row.signal.tanh();
        channel_members[channel] += 1;
        channel_inputs[channel].push(row);
    }
    let channels = (0..CHANNEL_COUNT)
        .map(|channel| {
            let contribution = if channel_members[channel] == 0 {
                0.0
            } else {
                channel_values[channel] / f64::from(channel_members[channel])
            };
            let mut digest = Sha256::new();
            digest.update(b"sol.imitation.channel");
            digest.update(channel.to_be_bytes());
            for row in &channel_inputs[channel] {
                digest.update(row.contract.id.as_bytes());
                digest.update(row.semantic_digest);
            }
            digest.update(contribution.to_bits().to_be_bytes());
            let revision = adapter_state.bind(
                format!("sol.imitation.channel-{channel}"),
                digest.finalize().into(),
                cut.cut_ns,
            )?;
            Ok(ChannelSample {
                generation: cut.contract_generation,
                channel,
                event_id: format!("oracle-channel-{channel}-{}", revision.version),
                sequence: revision.version,
                event_ns: revision.admission_ns.min(cut.cut_ns),
                admission_ns: revision.admission_ns,
                value: typed_channel_fixture(channel, contribution),
            })
        })
        .collect::<Result<Vec<_>, StreamAdapterError>>()?;
    let sheaf_cells = inputs
        .iter()
        .map(|row| SheafCell {
            cell_id: format!("oracle-sheaf-{}", row.contract.id),
            source_value: 0.10 + 0.02 * stable_unit(row.contract.id) * row.signal.tanh(),
            target_value: 0.02 * stable_unit(row.contract.id),
            restriction_scale: 1.0,
            source_unit: "usd_per_sol".to_owned(),
            target_unit: "usd_per_sol".to_owned(),
            source_basis: "canonical-usd".to_owned(),
            target_basis: "canonical-usd".to_owned(),
            source_time_basis: "admission".to_owned(),
            target_time_basis: "admission".to_owned(),
            admission_ns: row.latest().admission_ns,
        })
        .collect();
    let graph_uot_z = weighted_sum(inputs, |row| {
        if matches!(row.contract.id, "SL06" | "SL07" | "SL08") {
            stable_unit(row.contract.id) * row.signal.tanh()
        } else {
            0.0
        }
    });
    let pending_demand_z = weighted_sum(inputs, |row| {
        stable_unit(row.contract.id) * row.flow / (1.0 + row.flow.abs())
    });
    let route_envelope =
        0.004 + 0.001 * aggregate_by_id(inputs, "SL08").map_or(0.0, |row| row.signal.tanh().abs());
    let conflict = aggregate_by_id(inputs, "SL05")
        .map_or(0.0, |row| 0.05 + 0.05 * row.signal.tanh().abs())
        .clamp(0.0, 1.0);
    let public_book = required(inputs, "SL21")?;
    let fair = (0.55
        + 0.01
            * weighted_sum(inputs, |row| {
                stable_unit(row.contract.id) * row.signal.tanh()
            }))
    .clamp(0.05, 0.95);
    let fast_birth_ns = sleeve_birth_ns(cut.cut_ns, 200_000_000);
    let middle_birth_ns = sleeve_birth_ns(cut.cut_ns, 1_000_000_000);
    let output = core.advance(&OraclePrimitives {
        cut: core_cut(cut),
        channels,
        sheaf_cells,
        sleeves: vec![
            OracleSleeveSeed {
                sleeve_id: format!("oracle-fast-yes-{fast_birth_ns}"),
                side: OracleSide::Yes,
                horizon: 0,
                scale: 0,
                birth_ns: fast_birth_ns,
            },
            OracleSleeveSeed {
                sleeve_id: format!("oracle-middle-no-{middle_birth_ns}"),
                side: OracleSide::No,
                horizon: 1,
                scale: 2,
                birth_ns: middle_birth_ns,
            },
        ],
        graph_uot_z,
        pending_demand_z,
        route_envelope: Some(route_envelope),
        account_conflict_probability: conflict,
        efficient_yes_log_odds: crate::production::logit(fair),
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: public_book.quantity.clamp(0.01, 100.0),
        book_admission_ns: public_book.latest().admission_ns,
    })?;
    let mut terminal = vec![
        output.raw_score,
        output.target_proposal,
        output.sheaf_rms,
        output.mean_coherence,
    ];
    terminal.extend(output.features);
    terminal.extend(output.contributions);
    terminal.extend(output.signature_words);
    terminal.extend(output.signature_areas);
    for row in output.forecasts {
        terminal.extend([
            row.probability_yes,
            row.probability_no,
            row.bid_yes,
            row.bid_no,
            row.uncertainty_per_contract,
            row.turn_probability,
        ]);
    }
    for row in output.sleeves {
        terminal.extend([
            row.expiry_ns as f64,
            row.forecast.probability_yes,
            row.forecast.bid_yes,
            row.forecast.bid_no,
            row.forecast.uncertainty_per_contract,
            row.forecast.turn_probability,
        ]);
    }
    Ok(terminal)
}

#[allow(clippy::too_many_arguments)]
fn transfer_samples(
    prefix: &str,
    scale_index: usize,
    scale_seconds: f64,
    cut_ns: u64,
    base: f64,
    slope: f64,
    acceleration: f64,
    jerk: f64,
    generation: u64,
    revision: u64,
    admission_ns: u64,
) -> Vec<EndpointSample> {
    [0.0_f64, 0.15, 0.35, 0.60, 0.85]
        .into_iter()
        .enumerate()
        .map(|(index, fraction)| {
            let offset_ns = (scale_seconds * fraction * 1e9).round() as u64;
            let event_ns = cut_ns.saturating_sub(offset_ns);
            let time = -(offset_ns as f64) / 1e9;
            EndpointSample {
                generation,
                event_id: format!("{prefix}-{scale_index}-{revision}-{index}"),
                sequence: revision
                    .saturating_sub(1)
                    .saturating_mul(5)
                    .saturating_add(index as u64 + 1),
                event_ns,
                admission_ns,
                value: base + slope * time + acceleration * time.powi(2) + jerk * time.powi(3),
            }
        })
        .collect()
}

const fn sleeve_birth_ns(cut_ns: u64, horizon_ns: u64) -> u64 {
    cut_ns / horizon_ns * horizon_ns
}

fn hybrid_event(cut: &ConsistentEngineCut, row: &ContractAggregate) -> HybridEvent {
    let (kind, fork_probability) = match row.contract.id {
        "SL01" => (HybridEventKind::SlotStart, None),
        "SL02" => (HybridEventKind::PoolTickCross, None),
        "SL03" => (
            HybridEventKind::Processed,
            Some((0.10 + 0.03 * row.signal.tanh()).clamp(0.01, 0.45)),
        ),
        "SL04" => (HybridEventKind::OraclePublish, None),
        "SL05" => (HybridEventKind::ConflictEnter, None),
        _ => unreachable!("hybrid event selection is closed"),
    };
    HybridEvent {
        event_id: format!("hybrid-{}-{}", row.contract.id, row.latest().sequence),
        generation: cut.contract_generation,
        kind,
        event_ns: row.latest().frame.event_ns.min(row.latest().admission_ns),
        admission_ns: row.latest().admission_ns,
        branch_id: None,
        value: if kind == HybridEventKind::OraclePublish {
            0.01 * row.signal.tanh()
        } else {
            row.signal
        },
        fork_probability,
    }
}

fn measurement_kind(id: &str) -> MeasurementKind {
    let number = id
        .strip_prefix("SL")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_default();
    match number % 12 {
        0 => MeasurementKind::NativePrice,
        1 => MeasurementKind::CexPrice,
        2 => MeasurementKind::CfPrice,
        3 => MeasurementKind::KalshiLogOdds,
        4 => MeasurementKind::NativeVelocity,
        5 => MeasurementKind::CexVelocity,
        6 => MeasurementKind::CfVelocity,
        7 => MeasurementKind::KalshiVelocity,
        8 => MeasurementKind::NativeCexBasis,
        9 => MeasurementKind::CexCfBasis,
        10 => MeasurementKind::FastResponse,
        _ => MeasurementKind::SlowResponse,
    }
}

fn measurement_value(kind: MeasurementKind, row: &ContractAggregate) -> f64 {
    match kind {
        MeasurementKind::NativePrice | MeasurementKind::CexPrice | MeasurementKind::CfPrice => {
            0.01 * row.signal.tanh()
        }
        MeasurementKind::KalshiLogOdds => crate::production::logit(source_probability(row)),
        MeasurementKind::NativeVelocity
        | MeasurementKind::CexVelocity
        | MeasurementKind::CfVelocity
        | MeasurementKind::KalshiVelocity => 0.01 * row.signal.tanh(),
        MeasurementKind::NativeCexBasis | MeasurementKind::CexCfBasis => 0.001 * row.signal.tanh(),
        MeasurementKind::FastResponse | MeasurementKind::SlowResponse => 0.02 * row.signal.tanh(),
    }
}

#[cfg(any())]
fn flow_event_type(row: &ContractAggregate) -> EventType {
    match row.contract.id {
        "SL01" => EventType::Inclusion,
        "SL02" => EventType::OwnAction,
        "SL03" => EventType::Root,
        "SL04" => EventType::BundleBid,
        "SL05" => EventType::NativeBuyIntent,
        "SL06" => EventType::PoolBuySwap,
        "SL07" => EventType::PoolLiquidityAdd,
        "SL08" => EventType::RouteExpand,
        "SL09" => EventType::OracleUp,
        "SL10" => EventType::OracleDown,
        "SL11" | "SL13" | "SL15" | "SL17" | "SL23" => EventType::CexBuyTrade,
        "SL12" | "SL14" | "SL16" => EventType::CexSellTrade,
        "SL18" => EventType::PerpBasisUp,
        "SL19" => EventType::PerpBasisDown,
        "SL20" => EventType::CfUp,
        "SL21" => EventType::KalshiYesTrade,
        "SL24" => EventType::CexBidAdd,
        "SL25" => EventType::OwnAction,
        _ => EventType::NativeSellIntent,
    }
}

fn imitation_channel(id: &str) -> usize {
    match id {
        "SL01" => 2,
        "SL02" => 0,
        "SL03" => 3,
        "SL04" => 12,
        "SL05" => 13,
        "SL06" => 1,
        "SL07" => 6,
        "SL08" => 15,
        "SL09" => 8,
        "SL10" => 9,
        "SL11" | "SL12" | "SL13" | "SL14" | "SL15" | "SL16" | "SL17" => 5,
        "SL18" => 7,
        "SL19" => 14,
        "SL20" => 4,
        "SL21" => 10,
        "SL23" => 6,
        "SL24" => 11,
        "SL25" => 12,
        _ => 1,
    }
}

fn typed_channel_fixture(channel: usize, contribution: f64) -> f64 {
    match channel {
        0 | 1 | 4 | 5 | 6 | 7 | 8 | 9 => 100.0 * (0.01 * contribution).exp(),
        3 | 10 => (0.55 + 0.02 * contribution).clamp(0.01, 0.99),
        2 => (0.20 + 0.02 * contribution).clamp(0.01, 0.99),
        _ => 0.10 + 0.02 * contribution,
    }
}

fn source_probability(row: &ContractAggregate) -> f64 {
    if (0.0001..0.9999).contains(&row.probability) && row.probability != 0.5 {
        row.probability.clamp(0.01, 0.99)
    } else {
        (0.5 + 0.05 * row.signal.tanh()).clamp(0.01, 0.99)
    }
}

fn required<'a>(
    inputs: &'a [ContractAggregate],
    id: &'static str,
) -> Result<&'a ContractAggregate, StreamAdapterError> {
    aggregate_by_id(inputs, id).ok_or(StreamAdapterError::MissingParent(id))
}
