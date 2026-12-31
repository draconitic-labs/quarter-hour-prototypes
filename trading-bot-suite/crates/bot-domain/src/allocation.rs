use serde::{Deserialize, Serialize};

use crate::fixed::{MoneyMicros, PercentMicros};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AllocationMode {
    #[default]
    Fixed,
    Percent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum QuantityRounding {
    Down,
    #[default]
    Nearest,
    Up,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllocationSettings {
    pub mode: AllocationMode,
    pub fixed_amount: MoneyMicros,
    pub percent: PercentMicros,
    pub rounding: QuantityRounding,
}

impl AllocationSettings {
    #[must_use]
    pub fn effective_allocation(self, available_balance: MoneyMicros) -> MoneyMicros {
        match self.mode {
            AllocationMode::Fixed => self.fixed_amount,
            AllocationMode::Percent => {
                let raw = i128::from(available_balance.raw().max(0))
                    .saturating_mul(i128::from(self.percent.raw().max(0)))
                    / 100_000_000_i128;
                MoneyMicros::from_raw(i64::try_from(raw).unwrap_or(i64::MAX))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AllocationMode, AllocationSettings, QuantityRounding};
    use crate::{MoneyMicros, PercentMicros};

    #[test]
    fn selected_three_percent_allocation_uses_exact_integer_math() {
        let settings = AllocationSettings {
            mode: AllocationMode::Percent,
            fixed_amount: MoneyMicros::from_decimal("0.10").unwrap(),
            percent: PercentMicros::from_decimal("2.5").unwrap(),
            rounding: QuantityRounding::Nearest,
        };
        assert_eq!(
            settings
                .effective_allocation(MoneyMicros::from_decimal("12.34").unwrap())
                .to_decimal(),
            "0.3085"
        );
    }
}
