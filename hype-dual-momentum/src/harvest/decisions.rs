use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DecisionKind {
    Enter,
    Hold,
    Exit,
    Flat,
    Refuse,
}

impl DecisionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Enter => "enter",
            Self::Hold => "hold",
            Self::Exit => "exit",
            Self::Flat => "flat",
            Self::Refuse => "refuse",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionTrace {
    pub kind: DecisionKind,
    pub reason: String,
    pub generation: String,
    pub source_ns: u64,
}

impl DecisionTrace {
    pub fn display(&self) -> String {
        format!("{}: {}", self.kind.as_str(), self.reason)
    }
}

#[derive(Debug, Clone, Default)]
pub struct DecisionLog {
    last: Option<DecisionTrace>,
    traces: Vec<DecisionTrace>,
}

impl DecisionLog {
    pub fn record(&mut self, trace: DecisionTrace) {
        tracing::info!(
            generation = %trace.generation,
            kind = trace.kind.as_str(),
            reason = %trace.reason,
            "harvest decision"
        );
        self.last = Some(trace.clone());
        self.traces.push(trace);
        if self.traces.len() > 256 {
            let excess = self.traces.len() - 256;
            self.traces.drain(0..excess);
        }
    }

    pub fn last(&self) -> Option<&DecisionTrace> {
        self.last.as_ref()
    }

    pub fn traces(&self) -> &[DecisionTrace] {
        &self.traces
    }
}
