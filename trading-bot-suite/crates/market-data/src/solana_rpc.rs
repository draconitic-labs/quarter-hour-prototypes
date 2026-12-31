use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Projection {
    processed: u64,
    confirmed: u64,
    finalized: u64,
}

#[derive(Debug, Default)]
pub struct ProjectionTracker {
    last: Option<Projection>,
    fork_epoch: u64,
}

pub fn decode(payload: &str, received_at_ns: u64, version: u64) -> Option<SourceSnapshot> {
    let projection = parse_projection(payload)?;
    Some(snapshot(
        projection,
        commitment(projection),
        0,
        SourceStatus::Ready,
        received_at_ns,
        version,
    ))
}

impl ProjectionTracker {
    pub fn observe(
        &mut self,
        payload: &str,
        received_at_ns: u64,
        version: u64,
    ) -> Option<SourceSnapshot> {
        let Some(projection) = parse_projection(payload) else {
            return self.last.map(|last| {
                snapshot(
                    last,
                    commitment(last),
                    self.fork_epoch,
                    SourceStatus::Stale,
                    received_at_ns,
                    version,
                )
            });
        };
        if let Some(last) = self.last {
            if projection.finalized < last.finalized {
                return Some(snapshot(
                    last,
                    commitment(last),
                    self.fork_epoch,
                    SourceStatus::Stale,
                    received_at_ns,
                    version,
                ));
            }
            if projection.processed < last.processed || projection.confirmed < last.confirmed {
                self.fork_epoch = self.fork_epoch.saturating_add(1);
            }
        }
        self.last = Some(projection);
        Some(snapshot(
            projection,
            commitment(projection),
            self.fork_epoch,
            SourceStatus::Ready,
            received_at_ns,
            version,
        ))
    }
}

fn parse_projection(payload: &str) -> Option<Projection> {
    let value: Value = serde_json::from_str(payload).ok()?;
    if let Some(projection) = value.get("projection") {
        let processed = projection.get("processed").and_then(Value::as_u64)?;
        let confirmed = projection.get("confirmed").and_then(Value::as_u64)?;
        let finalized = projection.get("finalized").and_then(Value::as_u64)?;
        if finalized > confirmed || confirmed > processed {
            return None;
        }
        return Some(Projection {
            processed,
            confirmed,
            finalized,
        });
    }
    let result = value.get("result")?;
    let processed = result
        .as_u64()
        .or_else(|| result.get("slot").and_then(Value::as_u64))
        .or_else(|| {
            result
                .get("context")
                .and_then(|context| context.get("slot"))
                .and_then(Value::as_u64)
        })?;
    let finalized = result
        .get("root")
        .and_then(Value::as_u64)
        .unwrap_or(processed);
    (finalized <= processed).then_some(Projection {
        processed,
        confirmed: processed,
        finalized,
    })
}

fn commitment(projection: Projection) -> f64 {
    (projection
        .confirmed
        .saturating_sub(projection.finalized)
        .saturating_add(1) as f64
        / projection
            .processed
            .saturating_sub(projection.finalized)
            .saturating_add(1) as f64)
        .clamp(0.0, 1.0)
}

fn snapshot(
    projection: Projection,
    commitment: f64,
    fork_epoch: u64,
    status: SourceStatus,
    received_at_ns: u64,
    version: u64,
) -> SourceSnapshot {
    SourceSnapshot {
        source_id: "solana-mainnet-rpc".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::SolanaRpc,
        source_time_ms: None,
        received_at_ns,
        version,
        status,
        value: SourceValue::Rpc {
            processed_slot: projection.processed,
            confirmed_slot: projection.confirmed,
            finalized_slot: projection.finalized,
            commitment,
            fork_epoch,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{ProjectionTracker, decode};
    use bot_domain::{SourceStatus, SourceValue};

    #[test]
    fn projection_keeps_processed_confirmed_and_finalized_distinct() {
        let snapshot = decode(
            r#"{"projection":{"processed":110,"confirmed":108,"finalized":100}}"#,
            5,
            2,
        )
        .unwrap();
        let SourceValue::Rpc {
            processed_slot,
            confirmed_slot,
            finalized_slot,
            commitment,
            fork_epoch,
        } = snapshot.value
        else {
            panic!("expected RPC")
        };
        assert_eq!(
            (processed_slot, confirmed_slot, finalized_slot),
            (110, 108, 100)
        );
        assert!((commitment - 9.0 / 11.0).abs() < 1e-12);
        assert_eq!(fork_epoch, 0);
    }

    #[test]
    fn rejects_inverted_commitment_order() {
        assert!(
            decode(
                r#"{"projection":{"processed":100,"confirmed":101,"finalized":99}}"#,
                5,
                2
            )
            .is_none()
        );
    }

    #[test]
    fn fork_rollbacks_increment_epoch_without_conflating_commitments() {
        let mut tracker = ProjectionTracker::default();
        tracker
            .observe(
                r#"{"projection":{"processed":110,"confirmed":108,"finalized":100}}"#,
                1,
                1,
            )
            .unwrap();
        let rollback = tracker
            .observe(
                r#"{"projection":{"processed":109,"confirmed":107,"finalized":100}}"#,
                2,
                2,
            )
            .unwrap();
        let SourceValue::Rpc {
            processed_slot,
            confirmed_slot,
            finalized_slot,
            fork_epoch,
            ..
        } = rollback.value
        else {
            panic!("expected RPC")
        };
        assert_eq!(
            (processed_slot, confirmed_slot, finalized_slot),
            (109, 107, 100)
        );
        assert_eq!(fork_epoch, 1);
    }

    #[test]
    fn finalized_root_regression_is_stale_until_the_provider_catches_up() {
        let mut tracker = ProjectionTracker::default();
        tracker
            .observe(
                r#"{"projection":{"processed":110,"confirmed":108,"finalized":100}}"#,
                1,
                1,
            )
            .unwrap();
        let reset = tracker
            .observe(
                r#"{"projection":{"processed":109,"confirmed":107,"finalized":99}}"#,
                2,
                2,
            )
            .unwrap();
        assert_eq!(reset.status, SourceStatus::Stale);
        let recovered = tracker
            .observe(
                r#"{"projection":{"processed":111,"confirmed":109,"finalized":100}}"#,
                3,
                3,
            )
            .unwrap();
        assert_eq!(recovered.status, SourceStatus::Ready);
    }
}
