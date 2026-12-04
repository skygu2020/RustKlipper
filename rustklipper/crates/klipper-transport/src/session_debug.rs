//! Debug formatting for the reliable serial session.
//!
//! Keep the representation intentionally observational: transport internals,
//! queued command payloads, and response waiters are implementation details.

impl std::fmt::Debug for crate::ReliableSerialSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReliableSerialSession")
            .field("startup_stage", &self.startup_stage())
            .field("next_poll_deadline", &self.next_poll_deadline())
            .finish_non_exhaustive()
    }
}
