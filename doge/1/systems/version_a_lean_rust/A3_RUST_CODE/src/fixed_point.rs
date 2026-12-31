use anyhow::{anyhow, Result};
use std::{fmt, str::FromStr};

pub const SCALE: i64 = 100_000_000;

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Fixed8(pub i64);

impl Fixed8 {
    pub fn from_f64(value: f64) -> Self {
        if !value.is_finite() { return Self(0); }
        let scaled = (value * SCALE as f64).round();
        Self(scaled.clamp(i64::MIN as f64, i64::MAX as f64) as i64)
    }

    pub fn as_f64(self) -> f64 { self.0 as f64 / SCALE as f64 }

    pub fn format(self, decimals: usize) -> String {
        let decimals = decimals.min(8);
        let negative = self.0 < 0;
        let magnitude = self.0.unsigned_abs();
        let whole = magnitude / SCALE as u64;
        if decimals == 0 { return format!("{}{whole}", if negative { "-" } else { "" }); }
        let divisor = 10_u64.pow((8 - decimals) as u32);
        let fraction = (magnitude % SCALE as u64) / divisor;
        format!("{}{whole}.{fraction:0decimals$}", if negative { "-" } else { "" })
    }
}

impl FromStr for Fixed8 {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        let text = text.trim();
        if text.is_empty() { return Err(anyhow!("empty fixed-point value")); }
        let negative = text.starts_with('-');
        let unsigned = text.strip_prefix('-').or_else(|| text.strip_prefix('+')).unwrap_or(text);
        let mut parts = unsigned.split('.');
        let whole: i128 = parts.next().unwrap_or("0").parse()?;
        let fraction_text = parts.next().unwrap_or("");
        if parts.next().is_some() { return Err(anyhow!("multiple decimal points")); }
        if !fraction_text.bytes().all(|value| value.is_ascii_digit()) {
            return Err(anyhow!("invalid fractional digits"));
        }
        let retained = &fraction_text[..fraction_text.len().min(8)];
        let mut fraction: i128 = if retained.is_empty() { 0 } else { retained.parse()? };
        for _ in retained.len()..8 { fraction *= 10; }
        if fraction_text.as_bytes().get(8).is_some_and(|value| *value >= b'5') { fraction += 1; }
        let mut scaled = whole.checked_mul(SCALE as i128).and_then(|value| value.checked_add(fraction))
            .ok_or_else(|| anyhow!("fixed-point overflow"))?;
        if negative { scaled = -scaled; }
        Ok(Self(i64::try_from(scaled).map_err(|_| anyhow!("fixed-point overflow"))?))
    }
}

impl fmt::Debug for Fixed8 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.format(8))
    }
}
