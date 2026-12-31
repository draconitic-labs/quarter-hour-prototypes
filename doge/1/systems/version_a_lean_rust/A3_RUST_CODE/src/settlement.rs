#[derive(Debug, Clone, Copy, Default)]
pub struct Sample { pub value: f64, pub present: bool, pub official: bool, pub source_unix_ms: i64 }
#[derive(Debug, Clone)]
pub struct SettlementGeometry {
    decimals: u32, equality_resolves_yes: bool, opening_samples: Option<[f64;60]>, opening_override: Option<f64>, closing: [Sample;60]
}
impl SettlementGeometry {
    pub fn new(decimals:u32,equality_resolves_yes:bool)->Self{Self{decimals,equality_resolves_yes,opening_samples:None,opening_override:None,closing:[Sample::default();60]}}
    pub fn set_opening_samples(&mut self,samples:[f64;60]){self.opening_samples=Some(samples);self.opening_override=None;}
    pub fn set_opening_target(&mut self,target:f64){self.opening_override=Some(target);}
    pub fn clear_closing(&mut self){self.closing=[Sample::default();60];}
    pub fn put_closing(&mut self,index:usize,value:f64,official:bool,source_unix_ms:i64)->bool{if index>=60||!value.is_finite()||value<=0.0{return false;}let existing=self.closing[index];if existing.present&&existing.official&&!official{return false;}self.closing[index]=Sample{value,present:true,official,source_unix_ms};true}
    fn round(&self,value:f64)->f64{let scale=10_f64.powi(self.decimals as i32);(value*scale).round()/scale}
    pub fn opening_raw(&self)->f64{self.opening_samples.map(|s|s.iter().sum::<f64>()/60.0).or(self.opening_override).unwrap_or(0.0)}
    pub fn opening_rounded(&self)->f64{self.opening_override.unwrap_or_else(||self.round(self.opening_raw()))}
    pub fn closing_raw(&self)->Option<f64>{(self.closing.iter().all(|s|s.present)).then(||self.closing.iter().map(|s|s.value).sum::<f64>()/60.0)}
    pub fn closing_rounded(&self)->Option<f64>{self.closing_raw().map(|v|self.round(v))}
    pub fn locked_count(&self)->usize{self.closing.iter().filter(|s|s.present&&s.official).count()}
    pub fn present_count(&self)->usize{self.closing.iter().filter(|s|s.present).count()}
    pub fn locked_sum(&self)->f64{self.closing.iter().filter(|s|s.present&&s.official).map(|s|s.value).sum()}
    pub fn boundary_raw(&self)->f64{let unit=10_f64.powi(-(self.decimals as i32));if self.equality_resolves_yes{self.opening_rounded()-0.5*unit}else{self.opening_rounded()+0.5*unit}}
    pub fn required_remaining_average(&self)->Option<f64>{let locked=self.locked_count();(locked<60).then(||(60.0*self.boundary_raw()-self.locked_sum())/(60-locked)as f64)}
    pub fn resolves_yes(&self)->Option<bool>{let close=self.closing_rounded()?;Some(if self.equality_resolves_yes{close>=self.opening_rounded()}else{close>self.opening_rounded()})}
}
pub fn normal_cdf(x:f64)->f64{0.5*(1.0+erf(x/std::f64::consts::SQRT_2))}
fn erf(x:f64)->f64{let sign=if x<0.0{-1.0}else{1.0};let x=x.abs();let t=1.0/(1.0+0.3275911*x);let y=1.0-(((((1.061405429*t-1.453152027)*t)+1.421413741)*t-0.284496736)*t+0.254829592)*t*(-x*x).exp();sign*y}
pub fn final_window_probability(g:&SettlementGeometry,mean:f64,variance:f64)->f64{let locked=g.locked_count();if locked>=60{return if g.resolves_yes().unwrap_or(false){1.0}else{0.0};}let remaining=(60-locked)as f64;let threshold=60.0*g.boundary_raw()-g.locked_sum();normal_cdf((remaining*mean-threshold)/(variance.max(1e-18)*remaining).sqrt()).clamp(0.0,1.0)}
