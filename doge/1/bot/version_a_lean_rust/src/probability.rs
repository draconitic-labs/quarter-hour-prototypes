use crate::{settlement::{final_window_probability, normal_cdf, SettlementGeometry}, types::{ContractMetadata, FairState, ReferenceState}};
pub struct ProbabilityModel;
impl ProbabilityModel {
    pub fn evaluate(reference:&ReferenceState,settlement:&SettlementGeometry,metadata:&ContractMetadata,now_ms:i64)->FairState{
        if reference.level<=0.0||settlement.opening_rounded()<=0.0||metadata.close_unix_ms<=0{return FairState::default();}
        let remaining=((metadata.close_unix_ms-now_ms)as f64/1000.0).max(0.0);
        let (probability,sensitivity)=if remaining<=60.0||settlement.locked_count()>0{
            let count=60-settlement.locked_count();let mean=reference.level*(reference.drift_per_second*(count as f64/2.0).max(1.0)+0.25*reference.derivative_lead+0.00002*reference.book_pressure).exp();let variance=(reference.level*reference.volatility_per_sqrt_second.max(1e-7)).powi(2);let p=final_window_probability(settlement,mean,variance);let sensitivity=settlement.required_remaining_average().map(|required|1.0/((variance/count.max(1)as f64).sqrt().max((mean-required).abs()+1e-9))).unwrap_or(0.0);(p,sensitivity)
        }else{let horizon=(remaining-30.0).max(1.0);let expected_log=reference.level.ln()+reference.drift_per_second*horizon+0.35*reference.derivative_lead+0.00008*reference.book_pressure+0.0000003*reference.signed_flow;let sigma=(reference.volatility_per_sqrt_second*(horizon+20.0).sqrt()).max(1e-7);let z=(expected_log-settlement.opening_rounded().ln())/sigma;(normal_cdf(z),(-0.5*z*z).exp()/(std::f64::consts::TAU.sqrt()*sigma))};
        let p=probability.clamp(1e-6,1.0-1e-6);FairState{yes_probability:p,yes_log_odds:(p/(1.0-p)).ln(),forecast_standard_deviation:(0.02+4.0*reference.dispersion).clamp(0.01,0.20),boundary_sensitivity:sensitivity,defined:true}
    }
}
