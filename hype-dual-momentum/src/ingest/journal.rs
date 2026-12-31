use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalClass {
    Raw,
    DerivedReplaceable,
    ExecutionProtected,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteInterval {
    pub start_monotonic_ns: u64,
    pub end_monotonic_ns: Option<u64>,
    pub reason: String,
}

pub struct NonBlockingJournal<T> {
    raw_capacity: usize,
    execution_capacity: usize,
    pub raw: VecDeque<T>,
    pub execution: VecDeque<T>,
    pub derived_latest: Option<T>,
    pub incomplete_intervals: Vec<IncompleteInterval>,
}

impl<T> NonBlockingJournal<T> {
    pub fn new(raw_capacity: usize, execution_capacity: usize) -> Self {
        Self {
            raw_capacity,
            execution_capacity,
            raw: VecDeque::new(),
            execution: VecDeque::new(),
            derived_latest: None,
            incomplete_intervals: Vec::new(),
        }
    }
    pub fn handoff(
        &mut self,
        class: JournalClass,
        item: T,
        now_ns: u64,
    ) -> Result<(), JournalError> {
        match class {
            JournalClass::Raw if self.raw.len() < self.raw_capacity => self.raw.push_back(item),
            JournalClass::Raw => {
                self.open_incomplete(now_ns, "raw journal capacity exceeded");
                return Err(JournalError::RawIncomplete);
            }
            JournalClass::ExecutionProtected if self.execution.len() < self.execution_capacity => {
                self.execution.push_back(item)
            }
            JournalClass::ExecutionProtected => {
                return Err(JournalError::ExecutionCapacityExceeded)
            }
            JournalClass::DerivedReplaceable => self.derived_latest = Some(item),
        }
        Ok(())
    }
    fn open_incomplete(&mut self, now_ns: u64, reason: &str) {
        if self
            .incomplete_intervals
            .last()
            .is_none_or(|interval| interval.end_monotonic_ns.is_some())
        {
            self.incomplete_intervals.push(IncompleteInterval {
                start_monotonic_ns: now_ns,
                end_monotonic_ns: None,
                reason: reason.into(),
            });
        }
    }
    pub fn recover_raw(&mut self, now_ns: u64) {
        if let Some(interval) = self
            .incomplete_intervals
            .last_mut()
            .filter(|interval| interval.end_monotonic_ns.is_none())
        {
            interval.end_monotonic_ns = Some(now_ns);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum JournalError {
    #[error("raw journal is incomplete for this interval")]
    RawIncomplete,
    #[error("protected execution journal capacity exceeded")]
    ExecutionCapacityExceeded,
}
