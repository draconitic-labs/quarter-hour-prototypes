//! Causal endpoint jets: one-sided exponentially-weighted linear fits at
//! a fixed span, yielding endpoint velocity with its own standard error.
//! No sample after the anchor ever participates (structural causality).

/// A causal velocity estimator at one span. Maintains exponentially
/// decayed sufficient statistics of a weighted linear regression of value
/// on time, so a fit is O(1) per sample and a pure function of the
/// retained prefix.
#[derive(Clone, Debug)]
pub struct SpanJet {
    half_life_s: f64,
    last_t_s: Option<f64>,
    // Decayed sufficient statistics about the CURRENT endpoint, using
    // age a = t_now - t_i as the regressor (a >= 0, weight 2^(-a/hl)).
    // We update them incrementally under time shift + decay.
    sw: f64,   // Σ w
    swa: f64,  // Σ w·a
    swa2: f64, // Σ w·a²
    swx: f64,  // Σ w·x
    swax: f64, // Σ w·a·x
    swx2: f64, // Σ w·x²
}

impl SpanJet {
    pub fn new(half_life_s: f64) -> Self {
        Self {
            half_life_s: half_life_s.max(1e-3),
            last_t_s: None,
            sw: 0.0,
            swa: 0.0,
            swa2: 0.0,
            swx: 0.0,
            swax: 0.0,
            swx2: 0.0,
        }
    }

    /// Push a sample at time `t_s` (seconds, non-decreasing) with value
    /// `x`. Shifts every retained age by dt and decays every weight by
    /// 2^(-dt/half_life) before adding the new point at age 0.
    pub fn push(&mut self, t_s: f64, x: f64) {
        if !x.is_finite() {
            return;
        }
        let dt = match self.last_t_s {
            Some(prev) => (t_s - prev).max(0.0),
            None => 0.0,
        };
        self.last_t_s = Some(t_s);
        if dt > 0.0 {
            let d = (-(dt / self.half_life_s) * std::f64::consts::LN_2).exp();
            // Age shift a -> a + dt under decay d:
            // Σw' = d·Σw
            // Σwa' = d·(Σwa + dt·Σw)
            // Σwa²' = d·(Σwa² + 2dt·Σwa + dt²·Σw)
            // Σwx' = d·Σwx ; Σwax' = d·(Σwax + dt·Σwx) ; Σwx²' = d·Σwx²
            let (sw, swa, swa2, swx, swax, swx2) =
                (self.sw, self.swa, self.swa2, self.swx, self.swax, self.swx2);
            self.sw = d * sw;
            self.swa = d * (swa + dt * sw);
            self.swa2 = d * (swa2 + 2.0 * dt * swa + dt * dt * sw);
            self.swx = d * swx;
            self.swax = d * (swax + dt * swx);
            self.swx2 = d * swx2;
        }
        // New point at age 0, weight 1.
        self.sw += 1.0;
        self.swx += x;
        self.swx2 += x * x;
    }

    /// Effective sample size (Kish). Below ~3 the fit is not entitled to
    /// speak; callers treat it as silent, never as a fault.
    pub fn ess(&self) -> f64 {
        // With unit insert weights, Σw² is not tracked exactly; the Kish
        // ESS for exponential weights with our decay is well approximated
        // by Σw · (1+d)/(2) ≈ Σw for slow decay. We use Σw directly: it
        // is exact at insertion cadence ≈ constant and errs conservative.
        self.sw
    }

    /// Endpoint value/velocity fit: x(a) ≈ x0 - v·a (age runs backward),
    /// so the slope on age is -v. Returns (velocity_per_s, se_velocity).
    pub fn velocity(&self) -> Option<(f64, f64)> {
        if self.sw < 3.0 {
            return None;
        }
        let n = self.sw;
        let mean_a = self.swa / n;
        let mean_x = self.swx / n;
        let var_a = (self.swa2 / n - mean_a * mean_a).max(1e-12);
        let cov_ax = self.swax / n - mean_a * mean_x;
        let slope_on_age = cov_ax / var_a; // = -velocity
        let v = -slope_on_age;
        // Residual variance of the weighted fit.
        let var_x = (self.swx2 / n - mean_x * mean_x).max(0.0);
        let explained = slope_on_age * slope_on_age * var_a;
        let resid = (var_x - explained).max(1e-12);
        // SE of slope in weighted least squares ≈ sqrt(resid/(ESS·var_a)),
        // with a small-sample d.o.f. correction.
        let dof = (n - 2.0).max(1.0);
        let se = (resid * n / dof / (n * var_a)).sqrt();
        Some((v, se.max(1e-12)))
    }

    /// Margin = velocity over its own standard error (scale-free).
    pub fn margin(&self) -> Option<f64> {
        self.velocity().map(|(v, se)| v / se)
    }
}

/// Exponentially-weighted volatility yardstick per √second, from absolute
/// increments (bipower-flavored: robust to a single wild print).
#[derive(Clone, Debug)]
pub struct VolYardstick {
    half_life_s: f64,
    last: Option<(f64, f64)>, // (t_s, x)
    prev_abs_rate: f64,
    ew_abs: f64, // EW mean of sqrt(|r_i|·|r_{i-1}|), Gaussian-corrected
    warm: f64,
}

impl VolYardstick {
    pub fn new(half_life_s: f64) -> Self {
        Self {
            half_life_s: half_life_s.max(1e-3),
            last: None,
            prev_abs_rate: f64::NAN,
            ew_abs: 0.0,
            warm: 0.0,
        }
    }

    pub fn push(&mut self, t_s: f64, x: f64) {
        if !x.is_finite() {
            return;
        }
        if let Some((pt, px)) = self.last {
            let dt = (t_s - pt).max(1e-4);
            let rate = (x - px).abs() / dt.sqrt();
            if self.prev_abs_rate.is_finite() {
                let bi = (rate * self.prev_abs_rate).sqrt() * std::f64::consts::FRAC_PI_2.sqrt();
                let d = (-(dt / self.half_life_s) * std::f64::consts::LN_2).exp();
                self.ew_abs = d * self.ew_abs + (1.0 - d) * bi;
                self.warm = d * self.warm + (1.0 - d);
            }
            self.prev_abs_rate = rate;
        }
        self.last = Some((t_s, x));
    }

    /// σ per √second, or None while cold.
    pub fn sigma(&self) -> Option<f64> {
        if self.warm > 0.2 && self.ew_abs > 0.0 {
            Some(self.ew_abs / self.warm.max(1e-9))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jet_recovers_linear_slope() {
        let mut j = SpanJet::new(5.0);
        for i in 0..200 {
            let t = i as f64 * 0.1;
            j.push(t, 3.0 + 2.5 * t);
        }
        let (v, se) = j.velocity().unwrap();
        assert!((v - 2.5).abs() < 0.05, "v={v} se={se}");
        assert!(se < 0.1);
    }

    #[test]
    fn jet_is_causal_and_deterministic() {
        let mk = || {
            let mut j = SpanJet::new(2.0);
            for i in 0..100 {
                let t = i as f64 * 0.05;
                j.push(t, (t * 1.3).sin());
            }
            j.velocity().unwrap()
        };
        let a = mk();
        let b = mk();
        assert_eq!(a.0.to_bits(), b.0.to_bits());
        assert_eq!(a.1.to_bits(), b.1.to_bits());
    }

    #[test]
    fn vol_yardstick_tracks_scale() {
        let mut y = VolYardstick::new(10.0);
        // Deterministic pseudo-noise of known scale via a fixed pattern.
        let pat = [0.8_f64, -1.1, 0.4, -0.6, 1.0, -0.9, 0.5, -0.3];
        let mut x = 0.0;
        for i in 0..400 {
            let t = i as f64 * 0.25;
            x += pat[i % pat.len()] * 0.5 * 0.25_f64.sqrt();
            y.push(t, x);
        }
        let s = y.sigma().unwrap();
        assert!(s > 0.15 && s < 1.2, "sigma={s}");
    }
}
