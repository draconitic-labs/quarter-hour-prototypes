use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Exponential backoff for selected-market reconnects. Never used as a substitute
/// for snapshot recovery after a sequence gap.
pub async fn wait_backoff(attempt: u32, cancellation: &CancellationToken) -> bool {
    let millis = 250u64.saturating_mul(2u64.saturating_pow(attempt.min(6)));
    let delay = Duration::from_millis(millis.min(15_000));
    tokio::select! {
        _ = cancellation.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}
