use crate::types::Side;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
pub struct Book {
    bids: BTreeMap<i64, i64>,
    asks: BTreeMap<i64, i64>,
    pub sequence: u64,
    pub arrival_ns: u64,
}

const SCALE: f64 = 100_000_000.0;
fn fixed(value: f64) -> i64 { (value * SCALE).round() as i64 }
fn decimal(value: i64) -> f64 { value as f64 / SCALE }

impl Book {
    pub fn clear(&mut self) { self.bids.clear(); self.asks.clear(); self.sequence = 0; }
    pub fn update(&mut self, is_bid: bool, price: f64, quantity: f64, sequence: u64, arrival_ns: u64) {
        if !price.is_finite() || !quantity.is_finite() || price <= 0.0 || quantity < 0.0 { return; }
        let side = if is_bid { &mut self.bids } else { &mut self.asks };
        let key = fixed(price); let value = fixed(quantity);
        if value == 0 { side.remove(&key); } else { side.insert(key, value); }
        self.sequence = self.sequence.max(sequence); self.arrival_ns = arrival_ns;
    }
    pub fn set_bbo(&mut self, bid: f64, bid_quantity: f64, ask: f64, ask_quantity: f64,
                   sequence: u64, arrival_ns: u64) {
        self.clear(); self.update(true, bid, bid_quantity, sequence, arrival_ns);
        self.update(false, ask, ask_quantity, sequence, arrival_ns);
    }
    pub fn best_bid(&self) -> Option<(f64, f64)> { self.bids.iter().next_back().map(|(p,q)|(decimal(*p),decimal(*q))) }
    pub fn best_ask(&self) -> Option<(f64, f64)> { self.asks.iter().next().map(|(p,q)|(decimal(*p),decimal(*q))) }
    pub fn mid(&self) -> Option<f64> { Some((self.best_bid()?.0 + self.best_ask()?.0) / 2.0) }
    pub fn microprice(&self) -> Option<f64> {
        let (bid,bid_q)=self.best_bid()?;let(ask,ask_q)=self.best_ask()?;let total=bid_q+ask_q;
        Some(if total>0.0 {(ask*bid_q+bid*ask_q)/total} else {(bid+ask)/2.0})
    }
    pub fn imbalance(&self, levels: usize) -> f64 {
        let bid: f64 = self.bids.iter().rev().take(levels).map(|(_,q)|decimal(*q)).sum();
        let ask: f64 = self.asks.iter().take(levels).map(|(_,q)|decimal(*q)).sum();
        if bid+ask>0.0 {(bid-ask)/(bid+ask)} else {0.0}
    }
    pub fn executable(&self, buying: bool, quantity: f64) -> Option<(f64,f64)> {
        let mut remaining=quantity;let mut filled=0.0;let mut notional=0.0;
        if buying { for (p,q) in &self.asks { let take=decimal(*q).min(remaining);notional+=decimal(*p)*take;filled+=take;remaining-=take;if remaining<=1e-9{break;} } }
        else { for (p,q) in self.bids.iter().rev() { let take=decimal(*q).min(remaining);notional+=decimal(*p)*take;filled+=take;remaining-=take;if remaining<=1e-9{break;} } }
        (filled>0.0).then_some((notional/filled,filled))
    }
    pub fn quantity_at(&self,is_bid:bool,price:f64)->f64{let side=if is_bid{&self.bids}else{&self.asks};side.get(&fixed(price)).copied().map(decimal).unwrap_or(0.0)}
}

#[derive(Debug, Clone, Default)]
pub struct KalshiBook { pub yes: Book, pub ticker: String, pub sequence: u64, pub arrival_ns: u64 }
impl KalshiBook {
    pub fn yes_bid(&self)->f64{self.yes.best_bid().map(|v|v.0).unwrap_or(0.0)}
    pub fn yes_ask(&self)->f64{self.yes.best_ask().map(|v|v.0).unwrap_or(1.0)}
    pub fn no_bid(&self)->f64{(1.0-self.yes_ask()).max(0.0)}
    pub fn no_ask(&self)->f64{(1.0-self.yes_bid()).min(1.0)}
    pub fn executable_buy(&self,side:Side,quantity:f64)->Option<(f64,f64)>{match side{Side::Yes=>self.yes.executable(true,quantity),Side::No=>self.yes.executable(false,quantity).map(|(p,q)|(1.0-p,q)),Side::Flat=>None}}
    pub fn executable_reduce(&self,held:Side,quantity:f64)->Option<(f64,f64)>{self.executable_buy(held.complement(),quantity)}
}
