use bot_domain::{SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct FamilyAggregate {
    pub family: SourceFamily,
    pub innovation: f64,
    pub freshness_weight: f64,
    pub disagreement: f64,
    pub contributors: usize,
}

#[derive(Debug, Default)]
pub struct FamilyAccumulator {
    previous: BTreeMap<String, f64>,
    versions: BTreeMap<String, u64>,
}

impl FamilyAccumulator {
    pub fn aggregate(
        &mut self,
        snapshots: impl IntoIterator<Item = SourceSnapshot>,
        now_ns: u64,
        max_age_ms: u64,
    ) -> Vec<FamilyAggregate> {
        let mut values: BTreeMap<SourceFamily, Vec<(f64, f64, f64, bool)>> = BTreeMap::new();
        for snapshot in snapshots {
            if snapshot.status != SourceStatus::Ready || snapshot.age_ms(now_ns) > max_age_ms {
                continue;
            }
            let Some(level) = level(&snapshot.value) else {
                continue;
            };
            let changed = self.versions.get(&snapshot.source_id).copied() != Some(snapshot.version);
            let old = self
                .previous
                .get(&snapshot.source_id)
                .copied()
                .unwrap_or(level);
            let innovation = if changed {
                (level / old.max(1e-12)).ln()
            } else {
                0.0
            };
            if changed {
                self.previous.insert(snapshot.source_id.clone(), level);
                self.versions
                    .insert(snapshot.source_id.clone(), snapshot.version);
            }
            let age = snapshot.age_ms(now_ns) as f64;
            let freshness = (1.0 - age / max_age_ms.max(1) as f64).clamp(0.0, 1.0);
            values
                .entry(snapshot.family)
                .or_default()
                .push((innovation, freshness, level, changed));
        }
        values
            .into_iter()
            .map(|(family, inputs)| {
                let mut changed: Vec<_> = inputs
                    .iter()
                    .filter_map(|(innovation, _, _, changed)| changed.then_some(*innovation))
                    .collect();
                changed.sort_by(f64::total_cmp);
                let innovation = median(&changed).unwrap_or(0.0);
                let mut levels: Vec<_> = inputs.iter().map(|(_, _, level, _)| *level).collect();
                levels.sort_by(f64::total_cmp);
                let median_level = median(&levels).unwrap_or(0.0).max(1e-12);
                let disagreement = inputs
                    .iter()
                    .map(|(_, _, level, _)| (level.max(1e-12) / median_level).ln().abs())
                    .sum::<f64>()
                    / inputs.len() as f64;
                let freshness_weight = inputs.iter().map(|(_, weight, _, _)| *weight).sum::<f64>()
                    / inputs.len() as f64;
                FamilyAggregate {
                    family,
                    innovation,
                    freshness_weight,
                    disagreement,
                    contributors: inputs.len(),
                }
            })
            .collect()
    }
}

fn median(sorted: &[f64]) -> Option<f64> {
    let middle = sorted.len() / 2;
    match sorted.len() {
        0 => None,
        length if length % 2 == 0 => Some(f64::midpoint(sorted[middle - 1], sorted[middle])),
        _ => Some(sorted[middle]),
    }
}

fn level(value: &SourceValue) -> Option<f64> {
    match value {
        SourceValue::Spot { price, .. } => Some(*price),
        SourceValue::Reference { value, .. } => Some(*value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::FamilyAccumulator;
    use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
    fn spot(id: &str, price: f64, version: u64) -> SourceSnapshot {
        SourceSnapshot {
            source_id: id.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: 1_000_000,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price,
                bid: None,
                ask: None,
                signed_flow: 0.0,
            },
        }
    }
    #[test]
    fn same_family_updates_use_a_median_not_vote_multiplication() {
        let mut accumulator = FamilyAccumulator::default();
        accumulator.aggregate(
            [
                spot("a", 100.0, 1),
                spot("b", 100.0, 1),
                spot("c", 110.0, 1),
            ],
            1_000_000,
            1_000,
        );
        let result = accumulator
            .aggregate(
                [
                    spot("a", 101.0, 2),
                    spot("b", 101.0, 2),
                    spot("c", 200.0, 2),
                ],
                1_000_000,
                1_000,
            )
            .pop()
            .unwrap();
        assert_eq!(result.contributors, 3);
        assert!(result.disagreement > 0.0);
        assert!(result.innovation.abs() < 0.02);
    }

    #[test]
    fn unchanged_versions_do_not_replay_family_innovation() {
        let mut accumulator = FamilyAccumulator::default();
        let snapshots = [spot("a", 100.0, 1), spot("b", 101.0, 1)];
        accumulator.aggregate(snapshots.clone(), 1_000_000, 1_000);
        let repeated = accumulator.aggregate(snapshots, 1_000_000, 1_000);
        assert!(repeated.iter().all(|family| family.innovation == 0.0));
        assert!(repeated.iter().any(|family| family.disagreement > 0.0));
    }
}
