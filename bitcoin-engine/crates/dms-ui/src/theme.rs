//! Presentation theme. Accent is operator-facing chrome only, never a strategy band.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_ACCENT: &str = "#8FDBFF";
pub const DEFAULT_DANGER: &str = "#F25A66";
pub const DEFAULT_SUCCESS: &str = "#3FCF8E";

/// Minimum accent-on-black contrast the presentation guarantees.
pub const ACCENT_CONTRAST_FLOOR: f64 = 4.5;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ThemeError {
    #[error("color must be #RRGGBB: {0}")]
    Format(String),
    #[error("invalid hex channel in {0}")]
    Channel(String),
    #[error("{0}")]
    Contrast(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HexColor {
    pub hex: String,
    pub r: u8,
    pub g: u8,
    pub b: u8,
}

impl HexColor {
    pub fn parse(hex: &str) -> Result<Self, ThemeError> {
        if !(hex.starts_with('#') && hex.len() == 7) {
            return Err(ThemeError::Format(hex.to_owned()));
        }
        let r =
            u8::from_str_radix(&hex[1..3], 16).map_err(|_| ThemeError::Channel(hex.to_owned()))?;
        let g =
            u8::from_str_radix(&hex[3..5], 16).map_err(|_| ThemeError::Channel(hex.to_owned()))?;
        let b =
            u8::from_str_radix(&hex[5..7], 16).map_err(|_| ThemeError::Channel(hex.to_owned()))?;
        Ok(Self {
            hex: hex.to_owned(),
            r,
            g,
            b,
        })
    }

    pub fn relative_luminance(&self) -> f64 {
        fn linearize(c: u8) -> f64 {
            let s = f64::from(c) / 255.0;
            if s <= 0.04045 {
                s / 12.92
            } else {
                ((s + 0.055) / 1.055).powf(2.4)
            }
        }
        0.2126 * linearize(self.r) + 0.7152 * linearize(self.g) + 0.0722 * linearize(self.b)
    }

    pub fn contrast_ratio(&self, other: &Self) -> f64 {
        let l1 = self.relative_luminance();
        let l2 = other.relative_luminance();
        let (lighter, darker) = if l1 > l2 { (l1, l2) } else { (l2, l1) };
        (lighter + 0.05) / (darker + 0.05)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Theme {
    pub accent: HexColor,
    pub bg: HexColor,
    pub surface: HexColor,
    pub text: HexColor,
    pub text_secondary: HexColor,
    pub danger: HexColor,
    pub success: HexColor,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThemeCss {
    pub accent: String,
    pub bg: String,
    pub surface: String,
    pub text: String,
    pub text_secondary: String,
    pub danger: String,
    pub success: String,
    pub default_accent: String,
}

impl Theme {
    /// Instrument theme on true black: an operator-configurable chrome accent
    /// (ice blue by default) with red/green reserved for semantic
    /// denial/entitlement and negative/positive deltas.
    pub fn default_instrument() -> Self {
        Self {
            accent: HexColor::parse(DEFAULT_ACCENT).expect("default accent"),
            bg: HexColor::parse("#000000").expect("bg"),
            surface: HexColor::parse("#0B0C0E").expect("surface"),
            text: HexColor::parse("#FFFFFF").expect("text"),
            text_secondary: HexColor::parse("#8A929B").expect("secondary"),
            danger: HexColor::parse(DEFAULT_DANGER).expect("danger"),
            success: HexColor::parse(DEFAULT_SUCCESS).expect("success"),
        }
    }

    /// Accept any operator-chosen hue: an accent already meeting the contrast
    /// floor is used exactly; a darker pick keeps its hue and is blended toward
    /// white only as far as needed to stay legible on true black. Returns the
    /// applied theme and whether an adjustment was required.
    pub fn from_accent_adaptive(accent_hex: &str) -> Result<(Self, bool), ThemeError> {
        let chosen = HexColor::parse(accent_hex)?;
        let black = HexColor::parse("#000000")?;
        if chosen.contrast_ratio(&black) >= ACCENT_CONTRAST_FLOOR {
            return Ok((Self::from_accent(accent_hex)?, false));
        }
        // Deterministic lighten: blend toward white in 2% steps; terminates at
        // white (contrast 21:1), so the loop bound is generous.
        let blend = |channel: u8, step: u32| -> u8 {
            let value = u32::from(channel);
            let mixed = value + (255 - value) * step * 2 / 100;
            u8::try_from(mixed.min(255)).expect("blend stays within u8")
        };
        for step in 1..=50u32 {
            let candidate = HexColor {
                hex: String::new(),
                r: blend(chosen.r, step),
                g: blend(chosen.g, step),
                b: blend(chosen.b, step),
            };
            if candidate.contrast_ratio(&black) >= ACCENT_CONTRAST_FLOOR {
                let hex = format!("#{:02X}{:02X}{:02X}", candidate.r, candidate.g, candidate.b);
                return Ok((Self::from_accent(&hex)?, true));
            }
        }
        Ok((Self::from_accent("#FFFFFF")?, true))
    }

    pub fn from_accent(accent_hex: &str) -> Result<Self, ThemeError> {
        let accent = HexColor::parse(accent_hex)?;
        let bg = HexColor::parse("#000000")?;
        let contrast = accent.contrast_ratio(&bg);
        if contrast < 4.5 {
            return Err(ThemeError::Contrast(format!(
                "accent {accent_hex} contrast {contrast:.2} against black is below 4.5:1"
            )));
        }
        Ok(Self {
            accent,
            bg,
            surface: HexColor::parse("#0B0C0E")?,
            text: HexColor::parse("#FFFFFF")?,
            text_secondary: HexColor::parse("#8A929B")?,
            danger: HexColor::parse(DEFAULT_DANGER)?,
            success: HexColor::parse(DEFAULT_SUCCESS)?,
        })
    }

    pub fn validate(&self) -> Result<(), ThemeError> {
        let text_contrast = self.text.contrast_ratio(&self.bg);
        if text_contrast < 7.0 {
            return Err(ThemeError::Contrast(format!(
                "text contrast {text_contrast:.2} below 7:1 floor"
            )));
        }
        let accent_contrast = self.accent.contrast_ratio(&self.bg);
        if accent_contrast < 4.5 {
            return Err(ThemeError::Contrast(format!(
                "accent contrast {accent_contrast:.2} below 4.5:1 floor"
            )));
        }
        Ok(())
    }

    pub fn to_css(&self) -> ThemeCss {
        ThemeCss {
            accent: self.accent.hex.clone(),
            bg: self.bg.hex.clone(),
            surface: self.surface.hex.clone(),
            text: self.text.hex.clone(),
            text_secondary: self.text_secondary.hex.clone(),
            danger: self.danger.hex.clone(),
            success: self.success.hex.clone(),
            default_accent: DEFAULT_ACCENT.to_owned(),
        }
    }
}
