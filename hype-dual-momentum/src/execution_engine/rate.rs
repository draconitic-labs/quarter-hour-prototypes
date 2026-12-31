use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenBucket {
    pub capacity: Decimal,
    pub refill_per_second: Decimal,
    pub available: Decimal,
    pub last_refill_monotonic_ns: u64,
}

impl TokenBucket {
    pub fn new(
        capacity: Decimal,
        refill_per_second: Decimal,
        available: Decimal,
        now_ns: u64,
    ) -> Result<Self, RateError> {
        if capacity <= Decimal::ZERO
            || refill_per_second < Decimal::ZERO
            || available < Decimal::ZERO
            || available > capacity
        {
            return Err(RateError::InvalidBucket);
        }
        Ok(Self {
            capacity,
            refill_per_second,
            available,
            last_refill_monotonic_ns: now_ns,
        })
    }

    pub fn consume(&mut self, cost: Decimal, now_ns: u64) -> Result<(), RateError> {
        if cost <= Decimal::ZERO {
            return Err(RateError::InvalidCost(cost));
        }
        self.refill(now_ns)?;
        if self.available < cost {
            return Err(RateError::Insufficient {
                required: cost,
                available: self.available,
            });
        }
        self.available -= cost;
        Ok(())
    }

    fn refill(&mut self, now_ns: u64) -> Result<(), RateError> {
        if now_ns < self.last_refill_monotonic_ns {
            return Err(RateError::TimeReversal);
        }
        let elapsed =
            Decimal::from(now_ns - self.last_refill_monotonic_ns) / Decimal::from(1_000_000_000u64);
        self.available = (self.available + elapsed * self.refill_per_second).min(self.capacity);
        self.last_refill_monotonic_ns = now_ns;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateBudget {
    pub read: TokenBucket,
    pub write: TokenBucket,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RateError {
    #[error("invalid token bucket")]
    InvalidBucket,
    #[error("endpoint cost {0} must be positive")]
    InvalidCost(Decimal),
    #[error("rate budget requires {required} tokens but only {available} are available")]
    Insufficient {
        required: Decimal,
        available: Decimal,
    },
    #[error("rate clock moved backward")]
    TimeReversal,
}
