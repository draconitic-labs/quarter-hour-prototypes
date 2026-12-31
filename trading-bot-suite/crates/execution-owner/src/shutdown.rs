use bot_domain::RuntimeState;

#[must_use]
pub fn shutdown_state(flat: bool) -> RuntimeState {
    if flat {
        RuntimeState::ReadyOff
    } else {
        RuntimeState::StoppedWithPosition
    }
}
