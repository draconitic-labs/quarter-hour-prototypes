use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneClass {
    OrderedMarket,
    ProtectedAccount,
    Replaceable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedValue<T> {
    pub version: u64,
    pub skipped_versions: u64,
    pub value: T,
}

#[derive(Debug)]
pub enum Lane<T> {
    Ordered {
        class: LaneClass,
        capacity: usize,
        values: VecDeque<T>,
    },
    Replaceable {
        next_version: u64,
        value: Option<VersionedValue<T>>,
    },
}

impl<T> Lane<T> {
    pub fn ordered(class: LaneClass, capacity: usize) -> Self {
        assert!(class != LaneClass::Replaceable);
        Self::Ordered {
            class,
            capacity,
            values: VecDeque::new(),
        }
    }

    pub fn replaceable() -> Self {
        Self::Replaceable {
            next_version: 1,
            value: None,
        }
    }

    pub fn publish(&mut self, value: T) -> Result<(), LaneError> {
        match self {
            Self::Ordered {
                capacity, values, ..
            } => {
                if values.len() >= *capacity {
                    return Err(LaneError::CapacityExceeded);
                }
                values.push_back(value);
            }
            Self::Replaceable {
                next_version,
                value: slot,
            } => {
                let skipped_versions = slot.as_ref().map_or(0, |prior| prior.skipped_versions + 1);
                *slot = Some(VersionedValue {
                    version: *next_version,
                    skipped_versions,
                    value,
                });
                *next_version = next_version.saturating_add(1);
            }
        }
        Ok(())
    }

    pub fn pop(&mut self) -> Option<VersionedValue<T>> {
        match self {
            Self::Ordered { values, .. } => values.pop_front().map(|value| VersionedValue {
                version: 0,
                skipped_versions: 0,
                value,
            }),
            Self::Replaceable { value, .. } => value.take(),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Ordered { values, .. } => values.len(),
            Self::Replaceable { value, .. } => usize::from(value.is_some()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LaneError {
    #[error("ordered lane capacity exceeded; recovery required")]
    CapacityExceeded,
}

pub struct SegregatedIngress<T> {
    pub account: Lane<T>,
    pub market: Lane<T>,
}

impl<T> SegregatedIngress<T> {
    pub fn new(account_capacity: usize, market_capacity: usize) -> Self {
        Self {
            account: Lane::ordered(LaneClass::ProtectedAccount, account_capacity),
            market: Lane::ordered(LaneClass::OrderedMarket, market_capacity),
        }
    }
}
