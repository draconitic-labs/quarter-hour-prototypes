//! Fifteen-minute generation scopes detector, owner, orders, and account.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationScope {
    pub ticker: String,
    pub generation: String,
    pub predecessor: Option<String>,
}

impl GenerationScope {
    pub fn new(ticker: impl Into<String>) -> Self {
        let ticker = ticker.into();
        Self {
            generation: ticker.clone(),
            ticker,
            predecessor: None,
        }
    }

    pub fn retarget(&mut self, next_ticker: impl Into<String>) -> bool {
        let next = next_ticker.into();
        if next == self.ticker {
            return false;
        }
        self.predecessor = Some(self.ticker.clone());
        self.ticker = next.clone();
        self.generation = next;
        true
    }

    pub fn is_active(&self, ticker: &str) -> bool {
        self.ticker == ticker
    }
}
