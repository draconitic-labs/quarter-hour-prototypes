use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

/// Fixed-capacity, insertion-ordered storage. Once full, `push` reuses the
/// allocation and evicts exactly the oldest item in O(1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CircularHistory<T> {
    capacity: usize,
    values: VecDeque<T>,
}

impl<T> CircularHistory<T> {
    pub fn with_capacity(capacity: usize) -> Self {
        assert!(capacity > 0, "circular history capacity must be positive");
        Self {
            capacity,
            values: VecDeque::with_capacity(capacity),
        }
    }

    pub fn push(&mut self, value: T) {
        if self.values.len() == self.capacity {
            self.values.pop_front();
        }
        self.values.push_back(value);
    }

    pub fn clear(&mut self) {
        self.values.clear();
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn allocated_capacity(&self) -> usize {
        self.values.capacity()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &T> + ExactSizeIterator {
        self.values.iter()
    }

    pub fn back(&self) -> Option<&T> {
        self.values.back()
    }
}

impl<T> Default for CircularHistory<T> {
    fn default() -> Self {
        Self::with_capacity(20_000)
    }
}
