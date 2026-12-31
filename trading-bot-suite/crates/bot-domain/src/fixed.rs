use std::fmt;
use std::ops::{Add, AddAssign, Sub, SubAssign};

use serde::{Deserialize, Serialize};
use thiserror::Error;

const PRICE_SCALE: i64 = 1_000_000;
const MONEY_SCALE: i64 = 1_000_000;
const PERCENT_SCALE: i64 = 1_000_000;
const QUANTITY_SCALE: i64 = 100;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DecimalError {
    #[error("decimal is empty")]
    Empty,
    #[error("decimal has an invalid sign or digit: {0}")]
    InvalidCharacter(char),
    #[error("decimal has too many fractional digits: {actual}, maximum {maximum}")]
    TooManyFractionalDigits { actual: usize, maximum: usize },
    #[error("decimal overflowed the exact integer representation")]
    Overflow,
    #[error("decimal has more than one decimal point")]
    MultiplePoints,
}

fn parse_scaled(input: &str, scale: i64, decimals: usize) -> Result<i64, DecimalError> {
    let value = input.trim();
    if value.is_empty() {
        return Err(DecimalError::Empty);
    }
    let bytes = value.as_bytes();
    let mut index = 0;
    let negative = match bytes.first() {
        Some(b'-') => {
            index = 1;
            true
        }
        Some(b'+') => {
            index = 1;
            false
        }
        _ => false,
    };
    if index == bytes.len() {
        return Err(DecimalError::Empty);
    }
    let mut whole: i128 = 0;
    let mut fraction: i128 = 0;
    let mut fraction_digits = 0;
    let mut seen_point = false;
    let mut saw_digit = false;
    for byte in &bytes[index..] {
        match byte {
            b'0'..=b'9' if !seen_point => {
                saw_digit = true;
                whole = whole
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(i128::from(byte - b'0')))
                    .ok_or(DecimalError::Overflow)?;
            }
            b'0'..=b'9' => {
                saw_digit = true;
                fraction_digits += 1;
                if fraction_digits > decimals {
                    return Err(DecimalError::TooManyFractionalDigits {
                        actual: fraction_digits,
                        maximum: decimals,
                    });
                }
                fraction = fraction
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(i128::from(byte - b'0')))
                    .ok_or(DecimalError::Overflow)?;
            }
            b'.' if !seen_point => seen_point = true,
            b'.' => return Err(DecimalError::MultiplePoints),
            other => return Err(DecimalError::InvalidCharacter(char::from(*other))),
        }
    }
    if !saw_digit {
        return Err(DecimalError::Empty);
    }
    let missing = decimals.saturating_sub(fraction_digits);
    let factor = 10_i128.pow(u32::try_from(missing).map_err(|_| DecimalError::Overflow)?);
    let scaled = whole
        .checked_mul(i128::from(scale))
        .and_then(|value| value.checked_add(fraction.checked_mul(factor)?))
        .ok_or(DecimalError::Overflow)?;
    let signed = if negative { -scaled } else { scaled };
    i64::try_from(signed).map_err(|_| DecimalError::Overflow)
}

fn format_scaled(raw: i64, scale: i64, decimals: usize) -> String {
    let negative = raw < 0;
    let magnitude = i128::from(raw).abs();
    let scale_i128 = i128::from(scale);
    let whole = magnitude / scale_i128;
    let fraction = magnitude % scale_i128;
    let mut output = format!("{whole}.{fraction:0decimals$}");
    while output.ends_with('0') {
        output.pop();
    }
    if output.ends_with('.') {
        output.pop();
    }
    if negative {
        output.insert(0, '-');
    }
    output
}

macro_rules! fixed_type {
    ($name:ident, $scale:expr, $decimals:expr) => {
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        pub struct $name(i64);

        impl $name {
            pub const ZERO: Self = Self(0);

            #[must_use]
            pub const fn from_raw(raw: i64) -> Self {
                Self(raw)
            }

            #[must_use]
            pub const fn raw(self) -> i64 {
                self.0
            }

            pub fn from_decimal(input: &str) -> Result<Self, DecimalError> {
                parse_scaled(input, $scale, $decimals).map(Self)
            }

            #[must_use]
            pub fn to_decimal(self) -> String {
                format_scaled(self.0, $scale, $decimals)
            }

            #[must_use]
            pub fn is_zero(self) -> bool {
                self.0 == 0
            }

            #[must_use]
            pub fn abs(self) -> Self {
                Self(self.0.abs())
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::ZERO
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.to_decimal())
            }
        }

        impl Add for $name {
            type Output = Self;

            fn add(self, rhs: Self) -> Self::Output {
                Self(self.0.saturating_add(rhs.0))
            }
        }

        impl AddAssign for $name {
            fn add_assign(&mut self, rhs: Self) {
                self.0 = self.0.saturating_add(rhs.0);
            }
        }

        impl Sub for $name {
            type Output = Self;

            fn sub(self, rhs: Self) -> Self::Output {
                Self(self.0.saturating_sub(rhs.0))
            }
        }

        impl SubAssign for $name {
            fn sub_assign(&mut self, rhs: Self) {
                self.0 = self.0.saturating_sub(rhs.0);
            }
        }
    };
}

fixed_type!(PriceMicros, PRICE_SCALE, 6);
fixed_type!(MoneyMicros, MONEY_SCALE, 6);
fixed_type!(PercentMicros, PERCENT_SCALE, 6);
fixed_type!(QuantityCenticontracts, QUANTITY_SCALE, 2);

impl PriceMicros {
    pub const ONE: Self = Self(PRICE_SCALE);

    #[must_use]
    pub fn complement(self) -> Option<Self> {
        (0..=Self::ONE.raw())
            .contains(&self.raw())
            .then(|| Self::from_raw(Self::ONE.raw() - self.raw()))
    }

    #[must_use]
    pub fn as_f64(self) -> f64 {
        self.raw() as f64 / PRICE_SCALE as f64
    }
}

impl MoneyMicros {
    #[must_use]
    pub fn as_f64(self) -> f64 {
        self.raw() as f64 / MONEY_SCALE as f64
    }
}

impl PercentMicros {
    #[must_use]
    pub fn as_f64(self) -> f64 {
        self.raw() as f64 / PERCENT_SCALE as f64
    }
}

impl QuantityCenticontracts {
    #[must_use]
    pub fn as_f64(self) -> f64 {
        self.raw() as f64 / QUANTITY_SCALE as f64
    }
}

#[cfg(test)]
mod tests {
    use super::{DecimalError, MoneyMicros, PriceMicros, QuantityCenticontracts};

    #[test]
    fn exact_boundary_values_round_trip_without_float_math() {
        assert_eq!(PriceMicros::from_decimal("0.5000").unwrap().raw(), 500_000);
        assert_eq!(
            MoneyMicros::from_decimal("12.345678").unwrap().to_decimal(),
            "12.345678"
        );
        assert_eq!(
            QuantityCenticontracts::from_decimal("0.10").unwrap().raw(),
            10
        );
        assert_eq!(
            QuantityCenticontracts::from_decimal("4")
                .unwrap()
                .to_decimal(),
            "4"
        );
    }

    #[test]
    fn invalid_precision_is_rejected() {
        assert_eq!(
            QuantityCenticontracts::from_decimal("0.001"),
            Err(DecimalError::TooManyFractionalDigits {
                actual: 3,
                maximum: 2
            })
        );
        assert!(PriceMicros::from_decimal("0.1.2").is_err());
        assert!(MoneyMicros::from_decimal("-").is_err());
    }

    #[test]
    fn complement_is_exact_and_bounded() {
        assert_eq!(
            PriceMicros::from_decimal("0.1250")
                .unwrap()
                .complement()
                .unwrap()
                .to_decimal(),
            "0.875"
        );
        assert!(
            PriceMicros::from_decimal("1.000001")
                .unwrap()
                .complement()
                .is_none()
        );
    }
}
