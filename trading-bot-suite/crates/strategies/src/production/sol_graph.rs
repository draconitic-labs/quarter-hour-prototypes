use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque},
};

use super::{CausalCut, CoreError, OwnerHeader, ResponseKernelBank, finite, seconds};

const MAX_NODES: usize = 128;
const MAX_EDGES: usize = 512;
const MAX_FACES: usize = 256;
const MAX_SHEAF_RESTRICTIONS: usize = 512;
const MAX_PATH_LENGTH: usize = 16;
const MAX_ROUTE_STATES: usize = 16_384;
const SINKHORN_ITERATIONS: usize = 32;
const HEAT_DEGREE: usize = 8;
const HEAT_QUADRATURE: usize = 64;
const SPECTRAL_ITERATIONS: usize = 64;
const QR_RANK_TOLERANCE: f64 = 1e-10;

type RouteCandidates = BTreeMap<(usize, u64), Vec<(f64, Vec<String>)>>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct GraphNode {
    pub id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgePrimitive {
    pub id: String,
    pub from: usize,
    pub to: usize,
    pub exchange_rate: f64,
    pub reference_rate: f64,
    pub fee_fraction: f64,
    pub latency_seconds: f64,
    pub failure_probability: f64,
    pub age_seconds: f64,
    pub quoted_input_quantity: f64,
    pub exchange_rate_slope: f64,
    pub quantity_out: f64,
    pub account_mask: u64,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphFace {
    pub id: String,
    pub oriented_edges: Vec<(String, i8)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SheafRestriction {
    pub id: String,
    pub source_value: f64,
    pub target_value: f64,
    pub scale: f64,
    pub source_unit: String,
    pub target_unit: String,
    pub source_basis: String,
    pub target_basis: String,
    pub source_time_basis: String,
    pub target_time_basis: String,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GraphPrimitives {
    pub cut: CausalCut,
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<EdgePrimitive>,
    pub faces: Vec<GraphFace>,
    pub sheaf_restrictions: Vec<SheafRestriction>,
    pub source_node: usize,
    pub target_node: usize,
    pub source_measure: Vec<f64>,
    pub target_measure: Vec<f64>,
    pub native_buy_intent: f64,
    pub native_sell_intent: f64,
    pub quantity: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Route {
    pub edge_ids: Vec<String>,
    pub cost: f64,
    pub account_mask: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RouteEnvelope {
    pub best: Route,
    pub second: Option<Route>,
    pub margin: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SinkhornResult {
    pub plan: Vec<Vec<f64>>,
    pub objective: f64,
    pub residual: f64,
    pub transported_mass: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GraphForecast {
    pub horizon_seconds: f64,
    pub delta_log_odds: f64,
    pub uncertainty_per_contract: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GraphOutput {
    pub header: OwnerHeader,
    pub route: RouteEnvelope,
    pub uot: SinkhornResult,
    pub force: f64,
    pub instruments: [f64; 13],
    pub forecasts: [GraphForecast; 3],
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Standardizer {
    mean: f64,
    rms2: f64,
    ready: bool,
}

impl Default for Standardizer {
    fn default() -> Self {
        Self {
            mean: 0.0,
            rms2: 1e-12,
            ready: false,
        }
    }
}

impl Standardizer {
    fn update(&mut self, value: f64, elapsed: f64) -> f64 {
        if !self.ready {
            self.mean = value;
            self.rms2 = value.powi(2).max(1e-12);
            self.ready = true;
            return 0.0;
        }
        let alpha = 1.0 - (-std::f64::consts::LN_2 * elapsed / 5.0).exp();
        let residual = value - self.mean;
        let standardized = (residual / self.rms2.sqrt().max(1e-6)).clamp(-8.0, 8.0);
        let next_mean = alpha.mul_add(residual, self.mean);
        self.rms2 = ((1.0 - alpha) * self.rms2 + alpha * residual * (value - next_mean)).max(1e-12);
        self.mean = next_mean;
        standardized
    }
}

#[derive(Debug, Clone, Default)]
pub struct SolGraphCore {
    header: OwnerHeader,
    standardizers: [Standardizer; 13],
    response: ResponseKernelBank,
    prior_best: Option<f64>,
    prior_margin: Option<f64>,
    prior_uot: Option<f64>,
    pending_buy: f64,
    pending_sell: f64,
    pending_ready: bool,
}

impl SolGraphCore {
    pub fn advance(&mut self, primitives: &GraphPrimitives) -> Result<GraphOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        validate_graph(primitives)?;
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation();
            self.header.reset(primitives.cut);
            return Err(CoreError::MissingMandatoryTruth);
        }
        let mut staged = self.clone();
        let output = staged.advance_valid(primitives)?;
        *self = staged;
        Ok(output)
    }

    fn advance_valid(&mut self, primitives: &GraphPrimitives) -> Result<GraphOutput, CoreError> {
        let route = top_two_routes(
            &primitives.nodes,
            &primitives.edges,
            primitives.source_node,
            primitives.target_node,
            primitives.quantity,
        )?;
        let feasible_edges: Vec<_> = primitives
            .edges
            .iter()
            .filter(|edge| edge.quantity_out >= primitives.quantity)
            .cloned()
            .collect();
        let costs =
            all_pairs_shortest_costs(&primitives.nodes, &feasible_edges, primitives.quantity)?;
        let uot = generalized_sinkhorn(
            &costs,
            &primitives.source_measure,
            &primitives.target_measure,
        )?;
        if uot.residual > 1e-8 {
            return Err(CoreError::InvalidNumericDomain);
        }
        let feasible_ids: BTreeSet<_> = feasible_edges.iter().map(|edge| &edge.id).collect();
        let feasible_faces: Vec<_> = primitives
            .faces
            .iter()
            .filter(|face| {
                face.oriented_edges
                    .iter()
                    .all(|(edge_id, _)| feasible_ids.contains(edge_id))
            })
            .cloned()
            .collect();
        let hodge = hodge_decomposition(
            &primitives.nodes,
            &feasible_edges,
            &feasible_faces,
            primitives.quantity,
        )?;
        let gradient = route_component(&route.best, &feasible_edges, &hodge.gradient)?;
        let curl = route_component(&route.best, &feasible_edges, &hodge.curl)?;
        let harmonic = route_component(&route.best, &feasible_edges, &hodge.harmonic)?;
        let jacobian = route_jacobian(
            &primitives.nodes,
            &primitives.edges,
            primitives.source_node,
            primitives.target_node,
            primitives.quantity,
        )?;
        let sheaf_residual = sheaf_residual(&primitives.sheaf_restrictions, primitives.cut)?;
        let demand: Vec<f64> = primitives
            .target_measure
            .iter()
            .zip(&primitives.source_measure)
            .map(|(target, source)| target - source)
            .collect();
        let graph =
            NormalizedGraph::new(primitives.nodes.len(), &feasible_edges, primitives.quantity)?;
        let mut heat = [0.0; 3];
        for (index, scale) in [0.25, 1.0, 4.0].into_iter().enumerate() {
            let evolved = graph.chebyshev_heat(&demand, scale);
            heat[index] = route_node_projection(&route.best, &feasible_edges, &evolved)?;
        }
        let spectral_gap = graph.spectral_gap();
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        let pending_demand = self.update_pending_demand(
            primitives.native_buy_intent,
            primitives.native_sell_intent,
            elapsed,
        );
        let best_delta = self.prior_best.map_or(0.0, |prior| route.best.cost - prior);
        let raw = [
            best_delta,
            self.prior_margin.map_or(0.0, |prior| route.margin - prior),
            gradient,
            curl,
            harmonic,
            self.prior_uot.map_or(0.0, |prior| uot.objective - prior),
            sheaf_residual,
            heat[0],
            heat[1],
            heat[2],
            spectral_gap,
            jacobian,
            pending_demand,
        ];
        finite(&raw)?;
        let standardized = std::array::from_fn(|index| {
            self.standardizers[index].update(raw[index], elapsed.max(1e-9))
        });
        let coefficients = [
            -0.25, -0.15, 0.12, 0.18, 0.10, -0.14, -0.16, 0.10, 0.04, -0.06, 0.05, 0.12, 0.15,
        ];
        let force = standardized
            .iter()
            .zip(coefficients)
            .map(|(value, coefficient)| value * coefficient)
            .sum::<f64>();
        self.response.advance(primitives.cut.cut_ns, force)?;
        let forecasts = [0.20, 1.0, 5.0].map(|horizon| {
            let direct = match horizon {
                value if value < 0.5 => 0.20,
                value if value < 2.0 => 0.12,
                _ => 0.08,
            };
            let pending = self
                .response
                .values
                .iter()
                .zip(super::RESPONSE_DECAYS)
                .map(|(state, decay)| 0.25 * (1.0 - (-decay * horizon).exp()) * state)
                .sum::<f64>();
            GraphForecast {
                horizon_seconds: horizon,
                delta_log_odds: direct * force + pending,
                uncertainty_per_contract: (0.001
                    + 0.02 * uot.residual
                    + 0.01 * sheaf_residual.abs())
                .clamp(0.001, 0.25),
            }
        });
        self.prior_best = Some(route.best.cost);
        self.prior_margin = Some(route.margin);
        self.prior_uot = Some(uot.objective);
        self.header.commit(primitives.cut, true);
        Ok(GraphOutput {
            header: self.header,
            route,
            uot,
            force,
            instruments: standardized,
            forecasts,
        })
    }

    fn reset_generation(&mut self) {
        self.standardizers = [Standardizer::default(); 13];
        self.response.reset();
        self.prior_best = None;
        self.prior_margin = None;
        self.prior_uot = None;
        self.pending_buy = 0.0;
        self.pending_sell = 0.0;
        self.pending_ready = false;
    }

    fn update_pending_demand(&mut self, buy_intent: f64, sell_intent: f64, elapsed: f64) -> f64 {
        if self.pending_ready {
            let alpha = 1.0 - (-std::f64::consts::LN_2 * elapsed / 1.0).exp();
            self.pending_buy = alpha.mul_add(buy_intent, (1.0 - alpha) * self.pending_buy);
            self.pending_sell = alpha.mul_add(sell_intent, (1.0 - alpha) * self.pending_sell);
        } else {
            self.pending_buy = buy_intent;
            self.pending_sell = sell_intent;
            self.pending_ready = true;
        }
        (self.pending_buy - self.pending_sell) / (self.pending_buy + self.pending_sell).max(1.0)
    }
}

pub fn edge_log_cost(edge: &EdgePrimitive) -> Result<f64, CoreError> {
    edge_log_cost_at_quantity(edge, edge.quoted_input_quantity)
}

fn edge_log_cost_at_quantity(edge: &EdgePrimitive, quantity: f64) -> Result<f64, CoreError> {
    finite(&[
        edge.exchange_rate,
        edge.reference_rate,
        edge.fee_fraction,
        edge.latency_seconds,
        edge.failure_probability,
        edge.age_seconds,
        edge.quoted_input_quantity,
        edge.exchange_rate_slope,
        edge.quantity_out,
        quantity,
    ])?;
    if edge.exchange_rate <= 0.0
        || edge.reference_rate <= 0.0
        || !(0.0..1.0).contains(&edge.fee_fraction)
        || edge.latency_seconds < 0.0
        || !(0.0..1.0).contains(&edge.failure_probability)
        || edge.age_seconds < 0.0
        || edge.quoted_input_quantity <= 0.0
        || edge.quantity_out <= 0.0
        || quantity <= 0.0
        || quantity > edge.quantity_out
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    let rate = edge
        .exchange_rate_slope
        .mul_add(quantity - edge.quoted_input_quantity, edge.exchange_rate);
    if !rate.is_finite() || rate <= 0.0 {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(
        -(rate / edge.reference_rate).ln() + edge.fee_fraction + 0.10 * edge.latency_seconds
            - (1.0 - edge.failure_probability).ln()
            + 0.05 * edge.age_seconds,
    )
}

#[derive(Debug, Clone)]
struct RouteState {
    cost: f64,
    path: Vec<String>,
    node: usize,
    account_mask: u64,
    node_path: Vec<usize>,
}

impl PartialEq for RouteState {
    fn eq(&self, other: &Self) -> bool {
        self.cost.to_bits() == other.cost.to_bits()
            && self.path == other.path
            && self.node == other.node
            && self.account_mask == other.account_mask
            && self.node_path == other.node_path
    }
}

impl Eq for RouteState {}

impl PartialOrd for RouteState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RouteState {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .cost
            .total_cmp(&self.cost)
            .then_with(|| other.path.cmp(&self.path))
            .then_with(|| other.node.cmp(&self.node))
            .then_with(|| other.account_mask.cmp(&self.account_mask))
            .then_with(|| other.node_path.cmp(&self.node_path))
    }
}

pub fn top_two_routes(
    nodes: &[GraphNode],
    edges: &[EdgePrimitive],
    source: usize,
    target: usize,
    quantity: f64,
) -> Result<RouteEnvelope, CoreError> {
    finite(&[quantity])?;
    if source >= nodes.len() || target >= nodes.len() || source == target || quantity <= 0.0 {
        return Err(CoreError::InvalidNumericDomain);
    }
    let mut adjacency = vec![Vec::new(); nodes.len()];
    for edge in edges {
        if edge.from < nodes.len() {
            adjacency[edge.from].push(edge);
        }
    }
    for outgoing in &mut adjacency {
        outgoing.sort_by(|left, right| left.id.cmp(&right.id));
    }

    let mut heap = BinaryHeap::from([RouteState {
        cost: 0.0,
        path: Vec::new(),
        node: source,
        account_mask: 0,
        node_path: vec![source],
    }]);
    let mut state_rows = RouteCandidates::new();
    let mut completed = Vec::with_capacity(2);
    let mut operations = 0_usize;
    while let Some(state) = heap.pop() {
        operations = operations.saturating_add(1);
        if operations > MAX_ROUTE_STATES {
            return Err(CoreError::CapacityExceeded);
        }
        if state.node == target && !state.path.is_empty() {
            completed.push(Route {
                edge_ids: state.path,
                cost: state.cost,
                account_mask: state.account_mask,
            });
            if completed.len() == 2 {
                break;
            }
            continue;
        }
        if state.path.len() >= MAX_PATH_LENGTH {
            continue;
        }
        for edge in &adjacency[state.node] {
            operations = operations.saturating_add(1);
            if operations > MAX_ROUTE_STATES {
                return Err(CoreError::CapacityExceeded);
            }
            if edge.quantity_out < quantity
                || state.node_path.contains(&edge.to)
                || state.account_mask & edge.account_mask != 0
            {
                continue;
            }
            let local_cost = edge_log_cost_at_quantity(edge, quantity)?;
            let new_cost = state.cost + local_cost;
            if !new_cost.is_finite() {
                return Err(CoreError::InvalidNumericDomain);
            }
            let mut new_path = state.path.clone();
            new_path.push(edge.id.clone());
            let new_mask = state.account_mask | edge.account_mask;
            let key = (edge.to, new_mask);
            let prior = state_rows.entry(key).or_default();
            if prior.iter().any(|(cost, path)| {
                cost.total_cmp(&new_cost) == Ordering::Equal && path == &new_path
            }) {
                continue;
            }
            prior.push((new_cost, new_path.clone()));
            prior.sort_by(|left, right| {
                left.0
                    .total_cmp(&right.0)
                    .then_with(|| left.1.cmp(&right.1))
            });
            if prior.len() > 2 {
                prior.pop();
            }
            if !prior.iter().any(|(cost, path)| {
                cost.total_cmp(&new_cost) == Ordering::Equal && path == &new_path
            }) {
                continue;
            }
            let mut node_path = state.node_path.clone();
            node_path.push(edge.to);
            heap.push(RouteState {
                cost: new_cost,
                path: new_path,
                node: edge.to,
                account_mask: new_mask,
                node_path,
            });
        }
    }
    if completed.len() != 2 {
        return Err(CoreError::MissingMandatoryTruth);
    }
    completed.sort_by(|left, right| {
        left.cost
            .total_cmp(&right.cost)
            .then_with(|| left.edge_ids.cmp(&right.edge_ids))
    });
    let best = completed.remove(0);
    let second = completed.remove(0);
    let margin = second.cost - best.cost;
    finite(&[margin])?;
    Ok(RouteEnvelope {
        best,
        second: Some(second),
        margin,
    })
}

pub fn generalized_kl(left: &[f64], right: &[f64]) -> Result<f64, CoreError> {
    if left.len() != right.len() {
        return Err(CoreError::InvalidNumericDomain);
    }
    let mut total = 0.0;
    for (x, y) in left.iter().zip(right) {
        finite(&[*x, *y])?;
        if *x < 0.0 || *y < 0.0 || (*x > 0.0 && *y == 0.0) {
            return Err(CoreError::InvalidNumericDomain);
        }
        total += if *x == 0.0 {
            *y
        } else {
            x * (x / y).ln() - x + y
        };
    }
    Ok(total)
}

pub fn generalized_sinkhorn(
    costs: &[Vec<f64>],
    source: &[f64],
    target: &[f64],
) -> Result<SinkhornResult, CoreError> {
    let dimension = source.len();
    if dimension == 0
        || target.len() != dimension
        || costs.len() != dimension
        || costs.iter().any(|row| row.len() != dimension)
        || costs.iter().flatten().any(|value| !value.is_finite())
        || source
            .iter()
            .chain(target)
            .any(|value| !value.is_finite() || *value < 0.0)
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    let kernel: Vec<Vec<f64>> = costs
        .iter()
        .map(|row| {
            row.iter()
                .map(|cost| (-cost.clamp(-32.0, 32.0) / 0.05).exp())
                .collect()
        })
        .collect();
    let mut u = vec![1.0; dimension];
    let mut v = vec![1.0; dimension];
    let mut residual: f64 = 0.0;
    for _ in 0..SINKHORN_ITERATIONS {
        residual = 0.0;
        let old_u = u.clone();
        let old_v = v.clone();
        for row in 0..dimension {
            let denominator = (0..dimension)
                .map(|column| kernel[row][column] * v[column])
                .sum::<f64>();
            u[row] = ratio_power(source[row], denominator)?;
        }
        for column in 0..dimension {
            let denominator = (0..dimension)
                .map(|row| kernel[row][column] * u[row])
                .sum::<f64>();
            v[column] = ratio_power(target[column], denominator)?;
        }
        for index in 0..dimension {
            residual =
                residual.max((u[index].max(1e-300).ln() - old_u[index].max(1e-300).ln()).abs());
            residual =
                residual.max((v[index].max(1e-300).ln() - old_v[index].max(1e-300).ln()).abs());
        }
    }
    let plan: Vec<Vec<f64>> = (0..dimension)
        .map(|row| {
            (0..dimension)
                .map(|column| u[row] * kernel[row][column] * v[column])
                .collect()
        })
        .collect();
    let row_marginals: Vec<f64> = plan.iter().map(|row| row.iter().sum()).collect();
    let column_marginals: Vec<f64> = (0..dimension)
        .map(|column| plan.iter().map(|row| row[column]).sum())
        .collect();
    let transport = (0..dimension)
        .flat_map(|row| (0..dimension).map(move |column| (row, column)))
        .map(|(row, column)| {
            let mass = plan[row][column];
            let entropy = if mass == 0.0 {
                0.0
            } else {
                mass * (mass.ln() - 1.0)
            };
            costs[row][column] * mass + 0.05 * entropy
        })
        .sum::<f64>();
    let objective = transport
        + generalized_kl(&row_marginals, source)?
        + generalized_kl(&column_marginals, target)?;
    if !objective.is_finite() || !residual.is_finite() {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(SinkhornResult {
        transported_mass: row_marginals.iter().sum(),
        plan,
        objective,
        residual,
    })
}

fn ratio_power(numerator: f64, denominator: f64) -> Result<f64, CoreError> {
    if numerator == 0.0 && denominator == 0.0 {
        Ok(0.0)
    } else if denominator <= 0.0 {
        Err(CoreError::InvalidNumericDomain)
    } else {
        let value = (numerator / denominator).max(0.0).powf(1.0 / 1.05);
        if value.is_finite() {
            Ok(value)
        } else {
            Err(CoreError::InvalidNumericDomain)
        }
    }
}

fn all_pairs_shortest_costs(
    nodes: &[GraphNode],
    edges: &[EdgePrimitive],
    quantity: f64,
) -> Result<Vec<Vec<f64>>, CoreError> {
    let dimension = nodes.len();
    let mut costs: Vec<Vec<f64>> = vec![vec![32.0_f64; dimension]; dimension];
    for (index, row) in costs.iter_mut().enumerate() {
        row[index] = 0.0;
    }
    for edge in edges {
        costs[edge.from][edge.to] =
            costs[edge.from][edge.to].min(edge_log_cost_at_quantity(edge, quantity)?);
    }
    for pivot in 0..dimension {
        for row in 0..dimension {
            for column in 0..dimension {
                costs[row][column] =
                    costs[row][column].min(costs[row][pivot] + costs[pivot][column]);
            }
        }
    }
    Ok(costs)
}

fn pivoted_qr_solve(matrix: &[Vec<f64>], values: &[f64]) -> Result<Vec<f64>, CoreError> {
    if matrix.is_empty() || matrix.len() != values.len() || matrix[0].is_empty() {
        return Err(CoreError::RankDeficient);
    }
    let width = matrix[0].len();
    if matrix.iter().any(|row| row.len() != width) {
        return Err(CoreError::RankDeficient);
    }
    finite(values)?;
    for row in matrix {
        finite(row)?;
    }

    let mut columns: Vec<Vec<f64>> = (0..width)
        .map(|column| matrix.iter().map(|row| row[column]).collect())
        .collect();
    let mut permutation: Vec<usize> = (0..width).collect();
    let mut q_columns: Vec<Vec<f64>> = Vec::with_capacity(width);
    let mut r = vec![vec![0.0; width]; width];
    let mut diagonal_scale: f64 = 0.0;
    for pivot in 0..width {
        let mut selected = pivot;
        let mut largest: f64 = -1.0;
        for candidate in pivot..width {
            let norm = columns[candidate]
                .iter()
                .map(|value| value * value)
                .sum::<f64>();
            let tolerance = 1e-15 * largest.max(1.0);
            if norm > largest + tolerance
                || ((norm - largest).abs() <= tolerance
                    && permutation[candidate] < permutation[selected])
            {
                largest = norm;
                selected = candidate;
            }
        }
        if selected != pivot {
            columns.swap(pivot, selected);
            permutation.swap(pivot, selected);
            for row in r.iter_mut().take(pivot) {
                row.swap(pivot, selected);
            }
        }
        let norm = columns[pivot]
            .iter()
            .map(|value| value * value)
            .sum::<f64>()
            .sqrt();
        diagonal_scale = diagonal_scale.max(norm);
        if norm <= QR_RANK_TOLERANCE * diagonal_scale.max(1.0) {
            return Err(CoreError::RankDeficient);
        }
        r[pivot][pivot] = norm;
        let q: Vec<f64> = columns[pivot].iter().map(|value| value / norm).collect();
        for column in (pivot + 1)..width {
            let projection = q
                .iter()
                .zip(&columns[column])
                .map(|(left, right)| left * right)
                .sum::<f64>();
            r[pivot][column] = projection;
            for (value, basis) in columns[column].iter_mut().zip(&q) {
                *value -= projection * basis;
            }
        }
        q_columns.push(q);
    }

    let projected: Vec<f64> = q_columns
        .iter()
        .map(|column| column.iter().zip(values).map(|(q, value)| q * value).sum())
        .collect();
    let mut pivoted = vec![0.0; width];
    for row in (0..width).rev() {
        let upper = ((row + 1)..width)
            .map(|column| r[row][column] * pivoted[column])
            .sum::<f64>();
        pivoted[row] = (projected[row] - upper) / r[row][row];
    }
    let mut solution = vec![0.0; width];
    for (pivot, original) in permutation.into_iter().enumerate() {
        solution[original] = pivoted[pivot];
    }
    finite(&solution)?;
    Ok(solution)
}

#[derive(Debug)]
struct HodgeCochains {
    gradient: Vec<f64>,
    curl: Vec<f64>,
    harmonic: Vec<f64>,
}

fn hodge_decomposition(
    nodes: &[GraphNode],
    edges: &[EdgePrimitive],
    faces: &[GraphFace],
    quantity: f64,
) -> Result<HodgeCochains, CoreError> {
    if nodes.len() < 2 || edges.is_empty() {
        return Err(CoreError::RankDeficient);
    }
    let mut edge_order: Vec<_> = edges.iter().collect();
    edge_order.sort_by(|left, right| left.id.cmp(&right.id));
    let edge_index: BTreeMap<_, _> = edge_order
        .iter()
        .enumerate()
        .map(|(index, edge)| (edge.id.as_str(), index))
        .collect();
    let node_width = nodes.len() - 1;
    let mut incidence = Vec::with_capacity(edges.len());
    let mut values = Vec::with_capacity(edges.len());
    for edge in &edge_order {
        let mut row = vec![0.0; node_width];
        for (node, coordinate) in row.iter_mut().enumerate() {
            *coordinate = if edge.from == node { -1.0 } else { 0.0 }
                + if edge.to == node { 1.0 } else { 0.0 };
        }
        incidence.push(row);
        values.push(edge_log_cost_at_quantity(edge, quantity)?);
    }
    let potential = pivoted_qr_solve(&incidence, &values)?;
    let gradient: Vec<f64> = incidence
        .iter()
        .map(|row| row.iter().zip(&potential).map(|(a, b)| a * b).sum())
        .collect();
    let first_residual: Vec<f64> = values
        .iter()
        .zip(&gradient)
        .map(|(value, projected)| value - projected)
        .collect();

    let curl = if faces.is_empty() {
        vec![0.0; edges.len()]
    } else {
        let mut face_order: Vec<_> = faces.iter().collect();
        face_order.sort_by(|left, right| left.id.cmp(&right.id));
        let mut face_matrix = vec![vec![0.0; face_order.len()]; edge_order.len()];
        for (column, face) in face_order.iter().enumerate() {
            for (edge_id, orientation) in &face.oriented_edges {
                let row = *edge_index
                    .get(edge_id.as_str())
                    .ok_or(CoreError::InvalidNumericDomain)?;
                face_matrix[row][column] = f64::from(*orientation);
            }
        }
        let coefficients = pivoted_qr_solve(&face_matrix, &first_residual)?;
        face_matrix
            .iter()
            .map(|row| {
                row.iter()
                    .zip(&coefficients)
                    .map(|(value, coefficient)| value * coefficient)
                    .sum()
            })
            .collect()
    };
    let harmonic: Vec<f64> = values
        .iter()
        .zip(&gradient)
        .zip(&curl)
        .map(|((value, gradient), curl)| value - gradient - curl)
        .collect();
    finite(&gradient)?;
    finite(&curl)?;
    finite(&harmonic)?;
    Ok(HodgeCochains {
        gradient,
        curl,
        harmonic,
    })
}

fn route_component(
    route: &Route,
    edges: &[EdgePrimitive],
    cochain: &[f64],
) -> Result<f64, CoreError> {
    if route.edge_ids.is_empty() {
        return Ok(0.0);
    }
    if edges.len() != cochain.len() {
        return Err(CoreError::InvalidNumericDomain);
    }
    let mut edge_order: Vec<_> = edges.iter().collect();
    edge_order.sort_by(|left, right| left.id.cmp(&right.id));
    let index: BTreeMap<_, _> = edge_order
        .iter()
        .enumerate()
        .map(|(position, edge)| (edge.id.as_str(), position))
        .collect();
    let mut total = 0.0;
    for edge_id in &route.edge_ids {
        total += cochain[*index
            .get(edge_id.as_str())
            .ok_or(CoreError::InvalidNumericDomain)?];
    }
    let value = total / route.edge_ids.len() as f64;
    finite(&[value])?;
    Ok(value)
}

fn route_jacobian(
    nodes: &[GraphNode],
    edges: &[EdgePrimitive],
    source: usize,
    target: usize,
    quantity: f64,
) -> Result<f64, CoreError> {
    let epsilon = (1e-4 * quantity.abs()).max(1e-8);
    let low_quantity = (quantity - epsilon).max(1e-12);
    let high_quantity = quantity + epsilon;
    let low = top_two_routes(nodes, edges, source, target, low_quantity)?;
    let high = top_two_routes(nodes, edges, source, target, high_quantity)?;
    let value = (high.best.cost - low.best.cost) / (high_quantity - low_quantity);
    finite(&[value])?;
    Ok(value)
}

fn sheaf_residual(restrictions: &[SheafRestriction], cut: CausalCut) -> Result<f64, CoreError> {
    if restrictions.is_empty() {
        return Ok(0.0);
    }
    let mut sum = 0.0;
    for restriction in restrictions {
        cut.admits(restriction.admission_ns)?;
        let residual = restriction
            .scale
            .mul_add(restriction.source_value, -restriction.target_value)
            / restriction.target_value.abs().max(1.0);
        sum += residual * residual;
    }
    let value = (sum / restrictions.len() as f64).sqrt();
    finite(&[value])?;
    Ok(value)
}

#[derive(Debug)]
struct NormalizedGraph {
    laplacian: Vec<Vec<f64>>,
    stationary: Vec<f64>,
    connected: bool,
}

impl NormalizedGraph {
    fn new(node_count: usize, edges: &[EdgePrimitive], quantity: f64) -> Result<Self, CoreError> {
        if node_count < 2 {
            return Err(CoreError::InvalidNumericDomain);
        }
        let mut adjacency = vec![vec![0.0; node_count]; node_count];
        for edge in edges {
            let cost = edge_log_cost_at_quantity(edge, quantity)?;
            let weight = (-cost.clamp(-8.0, 8.0)).exp();
            adjacency[edge.from][edge.to] += weight;
            adjacency[edge.to][edge.from] += weight;
        }
        let degree: Vec<f64> = adjacency.iter().map(|row| row.iter().sum()).collect();
        let mut laplacian = vec![vec![0.0; node_count]; node_count];
        for row in 0..node_count {
            if degree[row] > 0.0 {
                laplacian[row][row] = 1.0;
            }
            for column in 0..node_count {
                if row != column && degree[row] > 0.0 && degree[column] > 0.0 {
                    laplacian[row][column] =
                        -adjacency[row][column] / (degree[row] * degree[column]).sqrt();
                }
            }
        }
        let stationary_norm = degree.iter().sum::<f64>().sqrt();
        let stationary = if stationary_norm > 0.0 {
            degree
                .iter()
                .map(|value| value.sqrt() / stationary_norm)
                .collect()
        } else {
            vec![0.0; node_count]
        };
        let connected = graph_is_connected(&adjacency);
        Ok(Self {
            laplacian,
            stationary,
            connected,
        })
    }

    fn chebyshev_heat(&self, measure: &[f64], scale: f64) -> Vec<f64> {
        debug_assert_eq!(self.laplacian.len(), measure.len());
        let coefficients: Vec<f64> = (0..=HEAT_DEGREE)
            .map(|degree| {
                let mut coefficient = (2.0 / HEAT_QUADRATURE as f64)
                    * (0..HEAT_QUADRATURE)
                        .map(|sample| {
                            let theta = std::f64::consts::PI * (sample as f64 + 0.5)
                                / HEAT_QUADRATURE as f64;
                            (-scale * (1.0 + theta.cos())).exp() * (degree as f64 * theta).cos()
                        })
                        .sum::<f64>();
                if degree == 0 {
                    coefficient *= 0.5;
                }
                coefficient
            })
            .collect();
        let mut output: Vec<f64> = measure
            .iter()
            .map(|value| coefficients[0] * value)
            .collect();
        let mut prior = measure.to_vec();
        let mut current = self.shifted_matvec(&prior);
        for (value, basis) in output.iter_mut().zip(&current) {
            *value += coefficients[1] * basis;
        }
        for coefficient in coefficients.iter().take(HEAT_DEGREE + 1).skip(2) {
            let applied = self.shifted_matvec(&current);
            let following: Vec<f64> = applied
                .iter()
                .zip(&prior)
                .map(|(value, old)| 2.0 * value - old)
                .collect();
            for (value, basis) in output.iter_mut().zip(&following) {
                *value += coefficient * basis;
            }
            prior = current;
            current = following;
        }
        output
    }

    fn shifted_matvec(&self, vector: &[f64]) -> Vec<f64> {
        let mut result = matrix_vector(&self.laplacian, vector);
        for (value, coordinate) in result.iter_mut().zip(vector) {
            *value -= coordinate;
        }
        result
    }

    fn spectral_gap(&self) -> f64 {
        if !self.connected {
            return 0.0;
        }
        let mut best = 2.0_f64;
        for seed in 0..4_u64 {
            let mut vector: Vec<f64> = (0..self.laplacian.len())
                .map(|index| deterministic_coordinate(index as u64, seed))
                .collect();
            orthogonalize(&mut vector, &self.stationary);
            if normalize(&mut vector) == 0.0 {
                continue;
            }
            for _ in 0..SPECTRAL_ITERATIONS {
                let applied = matrix_vector(&self.laplacian, &vector);
                let mut next: Vec<f64> = vector
                    .iter()
                    .zip(applied)
                    .map(|(value, laplacian)| value - laplacian / 3.0)
                    .collect();
                orthogonalize(&mut next, &self.stationary);
                if normalize(&mut next) == 0.0 {
                    break;
                }
                vector = next;
            }
            let applied = matrix_vector(&self.laplacian, &vector);
            let rayleigh = vector
                .iter()
                .zip(applied)
                .map(|(left, right)| left * right)
                .sum::<f64>();
            if rayleigh.is_finite() {
                best = best.min(rayleigh);
            }
        }
        best.clamp(0.0, 2.0)
    }
}

fn graph_is_connected(adjacency: &[Vec<f64>]) -> bool {
    if adjacency.is_empty() {
        return false;
    }
    let mut seen = vec![false; adjacency.len()];
    let mut queue = VecDeque::from([0_usize]);
    seen[0] = true;
    while let Some(node) = queue.pop_front() {
        for (neighbor, weight) in adjacency[node].iter().enumerate() {
            if *weight > 0.0 && !seen[neighbor] {
                seen[neighbor] = true;
                queue.push_back(neighbor);
            }
        }
    }
    seen.into_iter().all(|value| value)
}

fn matrix_vector(matrix: &[Vec<f64>], vector: &[f64]) -> Vec<f64> {
    matrix
        .iter()
        .map(|row| {
            row.iter()
                .zip(vector)
                .map(|(left, right)| left * right)
                .sum()
        })
        .collect()
}

fn deterministic_coordinate(index: u64, seed: u64) -> f64 {
    let mut value = index
        .wrapping_add(1)
        .wrapping_add(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^= value >> 31;
    (value as f64 / u64::MAX as f64).mul_add(2.0, -1.0)
}

fn orthogonalize(vector: &mut [f64], basis: &[f64]) {
    let projection = vector
        .iter()
        .zip(basis)
        .map(|(left, right)| left * right)
        .sum::<f64>();
    for (value, coordinate) in vector.iter_mut().zip(basis) {
        *value -= projection * coordinate;
    }
}

fn normalize(vector: &mut [f64]) -> f64 {
    let norm = vector.iter().map(|value| value * value).sum::<f64>().sqrt();
    if norm > 1e-15 {
        for value in vector {
            *value /= norm;
        }
        norm
    } else {
        0.0
    }
}

fn route_node_projection(
    route: &Route,
    edges: &[EdgePrimitive],
    values: &[f64],
) -> Result<f64, CoreError> {
    if route.edge_ids.is_empty() {
        return Ok(0.0);
    }
    let edge_by_id: BTreeMap<_, _> = edges.iter().map(|edge| (edge.id.as_str(), edge)).collect();
    let first = edge_by_id
        .get(route.edge_ids[0].as_str())
        .ok_or(CoreError::InvalidNumericDomain)?;
    let mut node_path = vec![first.from];
    let mut current = first.from;
    for edge_id in &route.edge_ids {
        let edge = edge_by_id
            .get(edge_id.as_str())
            .ok_or(CoreError::InvalidNumericDomain)?;
        if edge.from != current || edge.to >= values.len() {
            return Err(CoreError::InvalidNumericDomain);
        }
        node_path.push(edge.to);
        current = edge.to;
    }
    let denominator = (node_path.len() - 1) as f64;
    let projection = node_path
        .iter()
        .enumerate()
        .map(|(index, node)| {
            let sign = -1.0 + 2.0 * index as f64 / denominator;
            sign * values[*node]
        })
        .sum::<f64>()
        / node_path.len() as f64;
    finite(&[projection])?;
    Ok(projection)
}

fn validate_graph(primitives: &GraphPrimitives) -> Result<(), CoreError> {
    if primitives.nodes.is_empty()
        || primitives.nodes.len() > MAX_NODES
        || primitives.edges.is_empty()
        || primitives.edges.len() > MAX_EDGES
        || primitives.faces.len() > MAX_FACES
        || primitives.sheaf_restrictions.len() > MAX_SHEAF_RESTRICTIONS
        || primitives.source_measure.len() != primitives.nodes.len()
        || primitives.target_measure.len() != primitives.nodes.len()
    {
        return Err(CoreError::CapacityExceeded);
    }
    finite(&[
        primitives.native_buy_intent,
        primitives.native_sell_intent,
        primitives.quantity,
    ])?;
    finite(&primitives.source_measure)?;
    finite(&primitives.target_measure)?;
    if primitives.source_node >= primitives.nodes.len()
        || primitives.target_node >= primitives.nodes.len()
        || primitives.source_node == primitives.target_node
        || primitives.quantity <= 0.0
        || primitives.native_buy_intent < 0.0
        || primitives.native_sell_intent < 0.0
        || primitives
            .source_measure
            .iter()
            .chain(&primitives.target_measure)
            .any(|value| *value < 0.0)
    {
        return Err(CoreError::InvalidNumericDomain);
    }

    let mut node_ids = BTreeSet::new();
    let mut prior_node_id: Option<&str> = None;
    for node in &primitives.nodes {
        if node.id.is_empty()
            || !node_ids.insert(node.id.as_str())
            || prior_node_id.is_some_and(|prior| prior >= node.id.as_str())
        {
            return Err(CoreError::ConflictingReplay);
        }
        prior_node_id = Some(&node.id);
    }

    let mut edge_ids = BTreeSet::new();
    for edge in &primitives.edges {
        primitives.cut.admits(edge.admission_ns)?;
        if edge.id.is_empty()
            || !edge_ids.insert(edge.id.as_str())
            || edge.from >= primitives.nodes.len()
            || edge.to >= primitives.nodes.len()
            || edge.from == edge.to
        {
            return Err(CoreError::ConflictingReplay);
        }
        edge_log_cost(edge)?;
        if edge.quantity_out >= primitives.quantity {
            edge_log_cost_at_quantity(edge, primitives.quantity)?;
        }
    }

    let mut face_ids = BTreeSet::new();
    for face in &primitives.faces {
        if face.id.is_empty()
            || !face_ids.insert(face.id.as_str())
            || face.oriented_edges.is_empty()
        {
            return Err(CoreError::ConflictingReplay);
        }
        let mut face_edges = BTreeSet::new();
        for (edge_id, orientation) in &face.oriented_edges {
            if !edge_ids.contains(edge_id.as_str())
                || !face_edges.insert(edge_id.as_str())
                || !matches!(orientation, -1 | 1)
            {
                return Err(CoreError::InvalidNumericDomain);
            }
        }
    }

    let mut restriction_ids = BTreeSet::new();
    for restriction in &primitives.sheaf_restrictions {
        primitives.cut.admits(restriction.admission_ns)?;
        finite(&[
            restriction.source_value,
            restriction.target_value,
            restriction.scale,
        ])?;
        if restriction.id.is_empty()
            || !restriction_ids.insert(restriction.id.as_str())
            || restriction.scale <= 0.0
            || restriction.source_unit.is_empty()
            || restriction.target_unit.is_empty()
            || restriction.source_basis.is_empty()
            || restriction.target_basis.is_empty()
            || restriction.source_time_basis.is_empty()
            || restriction.source_time_basis != restriction.target_time_basis
        {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    Ok(())
}
