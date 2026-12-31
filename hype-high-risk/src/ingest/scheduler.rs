#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionCause {
    MaterialEvent,
    Heartbeat,
}

#[derive(Debug, Clone)]
pub struct DecisionScheduler {
    coalesce_ns: u64,
    heartbeat_ns: u64,
    pending_since: Option<u64>,
    last_decision: u64,
}

impl DecisionScheduler {
    pub fn new(coalesce_ns: u64, heartbeat_ns: u64) -> Self {
        Self {
            coalesce_ns,
            heartbeat_ns,
            pending_since: None,
            last_decision: 0,
        }
    }
    pub fn material_event(&mut self, now_ns: u64) {
        self.pending_since.get_or_insert(now_ns);
    }
    pub fn due(&self, now_ns: u64) -> Option<DecisionCause> {
        if self
            .pending_since
            .is_some_and(|time| now_ns.saturating_sub(time) >= self.coalesce_ns)
        {
            Some(DecisionCause::MaterialEvent)
        } else if now_ns.saturating_sub(self.last_decision) >= self.heartbeat_ns {
            Some(DecisionCause::Heartbeat)
        } else {
            None
        }
    }
    pub fn decided(&mut self, now_ns: u64) {
        self.last_decision = now_ns;
        self.pending_since = None;
    }
}
