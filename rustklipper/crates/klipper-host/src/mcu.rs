use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use klipper_transport::{ReliableSerialSession, ScheduledCommand, SerialSettings, SessionEvent, BACKGROUND_PRIORITY_CLOCK};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum McuRegistryError {
    #[error("MCU name cannot be empty")]
    EmptyName,
    #[error("MCU '{name}' is already registered")]
    DuplicateName { name: String },
    #[error("failed to open MCU '{name}': {message}")]
    OpenFailed { name: String, message: String },
    #[error("opening MCU '{name}' was cancelled by registry cleanup")]
    OpenCancelled { name: String },
    #[error("MCU '{name}' session is already disconnected")]
    DisconnectedSession { name: String },
    #[error("MCU '{name}' is not registered")]
    SessionNotFound { name: String },
    #[error("failed to start MCU '{name}' identify: {message}")]
    SessionOperation { name: String, message: String },
    #[error("MCU '{name}' has no installed identify dictionary")]
    DictionaryNotInstalled { name: String },
    #[error("MCU '{name}' clock has not completed calibration")]
    ClockNotCalibrated { name: String },
    #[error("invalid Klipper print-time value: {value}")]
    InvalidPrintTime { value: String },
    #[error("MCU '{name}' identify dictionary does not define constant '{constant}'")]
    MissingIdentifyConstant { name: String, constant: String },
    #[error("MCU '{name}' identify constant '{constant}' is not a valid integer: '{value}'")]
    InvalidIdentifyConstant { name: String, constant: String, value: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct McuSessionEvent {
    pub mcu: String,
    pub event: SessionEvent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McuAnalogInSample {
    /// The sample's MCU clock, kept as a 32-bit value until the owning
    /// session's clock synchronizer extends it across timer wraparound.
    pub clock: u32,
    /// Little-endian raw ADC accumulator reported by the MCU.
    pub raw_value: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McuAnalogInReport {
    pub mcu: String,
    pub oid: u8,
    /// Firmware's next_begin_time for the final sample in this batch.
    pub next_clock: u32,
    pub samples: Vec<McuAnalogInSample>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum McuAnalogInDecodeError {
    #[error("analog_in_state report clock interval must be nonzero")]
    ZeroReportClock,
    #[error("analog_in_state is missing or has an invalid '{0}' field")]
    InvalidField(&'static str),
    #[error("analog_in_state values buffer is empty")]
    EmptyValues,
    #[error("analog_in_state values buffer has an incomplete 16-bit sample")]
    OddValueByteCount,
    #[error("ADC accumulated full-scale value must be nonzero")]
    ZeroAdcScale,
}

impl McuAnalogInReport {
    /// Convert raw accumulated ADC readings to Klipper's normalized 0.0..1.0
    /// domain. The scale is sample_count * MCU ADC_MAX from identify constants;
    /// it is deliberately supplied by the caller because ADC_MAX is MCU-specific.
    pub fn normalized_samples(
        &self,
        max_accumulated_value: u16,
    ) -> Result<Vec<(u32, f64)>, McuAnalogInDecodeError> {
        if max_accumulated_value == 0 {
            return Err(McuAnalogInDecodeError::ZeroAdcScale);
        }
        let scale = f64::from(max_accumulated_value);
        Ok(self.samples.iter().map(|sample| {
            (sample.clock, f64::from(sample.raw_value) / scale)
        }).collect())
    }
}

fn analog_in_u32(params: &BTreeMap<String, Value>, field: &'static str) -> Result<u32, McuAnalogInDecodeError> {
    params.get(field)
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .or_else(|| params.get(field).and_then(Value::as_i64)
            .and_then(|value| u32::try_from(value).ok()))
        .ok_or(McuAnalogInDecodeError::InvalidField(field))
}

impl McuSessionEvent {
    /// Decode one unsolicited Klipper analog_in_state message using the
    /// report interval configured for this ADC OID. Non-ADC events return None.
    pub fn analog_in_report(
        &self,
        report_clock: u32,
    ) -> Result<Option<McuAnalogInReport>, McuAnalogInDecodeError> {
        let SessionEvent::DecodedMessage { name, params, .. } = &self.event else {
            return Ok(None);
        };
        if name != "analog_in_state" {
            return Ok(None);
        }
        if report_clock == 0 {
            return Err(McuAnalogInDecodeError::ZeroReportClock);
        }
        let oid = params.get("oid")
            .and_then(Value::as_u64)
            .and_then(|value| u8::try_from(value).ok())
            .or_else(|| params.get("oid").and_then(Value::as_i64)
                .and_then(|value| u8::try_from(value).ok()))
            .ok_or(McuAnalogInDecodeError::InvalidField("oid"))?;
        let next_clock = analog_in_u32(params, "next_clock")?;
        let values = params.get("values")
            .and_then(Value::as_array)
            .ok_or(McuAnalogInDecodeError::InvalidField("values"))?;
        if values.is_empty() {
            return Err(McuAnalogInDecodeError::EmptyValues);
        }
        if values.len() % 2 != 0 {
            return Err(McuAnalogInDecodeError::OddValueByteCount);
        }
        let bytes = values.iter().map(|value| {
            value.as_u64().and_then(|byte| u8::try_from(byte).ok())
                .or_else(|| value.as_i64().and_then(|byte| u8::try_from(byte).ok()))
                .ok_or(McuAnalogInDecodeError::InvalidField("values"))
        }).collect::<Result<Vec<_>, _>>()?;
        let sample_count = bytes.len() / 2;
        let samples = bytes.chunks_exact(2).enumerate().map(|(index, pair)| {
            // The wire's dynamic-field length is one byte, so this count is
            // bounded to at most 127 complete 16-bit samples.
            let samples_after = (sample_count - index) as u32;
            McuAnalogInSample {
                clock: next_clock.wrapping_sub(samples_after.wrapping_mul(report_clock)),
                raw_value: u16::from_le_bytes([pair[0], pair[1]]),
            }
        }).collect();
        Ok(Some(McuAnalogInReport {
            mcu: self.mcu.clone(),
            oid,
            next_clock,
            samples,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McuPollError {
    pub mcu: String,
    pub message: String,
    pub disconnected: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct McuPollBatch {
    pub events: Vec<McuSessionEvent>,
    pub errors: Vec<McuPollError>,
}

/// Owns the serial sessions for all MCUs attached to this printer.
///
/// Session handles are independently locked so one MCU's serial read does not
/// hold the registry lock or block access to another MCU's session.
#[derive(Default)]
struct McuRegistryState {
    sessions: HashMap<String, Arc<Mutex<ReliableSerialSession>>>,
    opening: HashSet<String>,
    generation: u64,
}

#[derive(Default)]
pub struct McuRegistry {
    // Opening a serial device can block in the OS. Keep that work outside the
    // registry lock, while reserving the name and generation transactionally.
    state: Mutex<McuRegistryState>,
}

fn poll_generation_is_current(snapshot: u64, current: u64) -> bool {
    snapshot == current
}

fn poll_error_is_reportable(terminal_handle_detached: bool, handle_is_current: bool) -> bool {
    terminal_handle_detached || handle_is_current
}

fn session_handle_is_current<T>(
    current: Option<&Arc<Mutex<T>>>,
    snapshot: Option<&Arc<Mutex<T>>>,
) -> bool {
    matches!((current, snapshot), (Some(current), Some(snapshot)) if Arc::ptr_eq(current, snapshot))
}

fn disconnect_session_handle(session: &Arc<Mutex<ReliableSerialSession>>) {
    match session.lock() {
        Ok(mut guard) => guard.mark_disconnected(),
        Err(poisoned) => poisoned.into_inner().mark_disconnected(),
    }
}

fn remove_session_if_same<T>(
    sessions: &mut HashMap<String, Arc<Mutex<T>>>,
    name: &str,
    session: &Arc<Mutex<T>>,
) -> bool {
    if sessions.get(name).is_some_and(|current| Arc::ptr_eq(current, session)) {
        sessions.remove(name);
        true
    } else {
        false
    }
}

impl McuRegistry {
    // Registry critical sections contain only internal bookkeeping; recover
    // the state after poisoning so one panic cannot permanently disable MCU
    // management. Individual session locks still have terminal-state handling.
    fn lock_state(&self) -> MutexGuard<'_, McuRegistryState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn open_serial(
        &self,
        name: impl Into<String>,
        settings: &SerialSettings,
    ) -> Result<(), McuRegistryError> {
        let name = normalize_mcu_name(name.into())?;
        let generation = {
            let mut state = self.lock_state();
            if state.sessions.contains_key(&name) || !state.opening.insert(name.clone()) {
                return Err(McuRegistryError::DuplicateName { name });
            }
            state.generation
        };

        let opened = ReliableSerialSession::open(settings);
        let mut state = self.lock_state();
        // A clear/disconnect may have happened while the OS was opening the
        // device. Never publish a session into a newer printer lifecycle.
        if !poll_generation_is_current(generation, state.generation) {
            // The operation belongs to a printer lifecycle that no longer
            // exists. Its OS-level result is stale too: drop a successfully
            // opened transport and report cancellation consistently.
            drop(opened);
            return Err(McuRegistryError::OpenCancelled { name });
        }
        state.opening.remove(&name);
        let session = opened.map_err(|error| McuRegistryError::OpenFailed {
            name: name.clone(),
            message: error.to_string(),
        })?;
        state.sessions.insert(name, Arc::new(Mutex::new(session)));
        Ok(())
    }

    pub fn register_session(
        &self,
        name: impl Into<String>,
        session: ReliableSerialSession,
    ) -> Result<(), McuRegistryError> {
        let name = normalize_mcu_name(name.into())?;
        if session.is_disconnected() {
            return Err(McuRegistryError::DisconnectedSession { name });
        }
        let mut state = self.lock_state();
        if state.sessions.contains_key(&name) || state.opening.contains(&name) {
            return Err(McuRegistryError::DuplicateName { name });
        }
        state.sessions.insert(name, Arc::new(Mutex::new(session)));
        Ok(())
    }

    pub fn session_handle(
        &self,
        name: &str,
    ) -> Option<Arc<Mutex<ReliableSerialSession>>> {
        let name = lookup_mcu_name(name)?;
        self.lock_state()
            .sessions
            .get(name)
            .cloned()
    }

    /// Check whether a previously captured session handle still identifies
    /// the session currently registered under this MCU name.
    ///
    /// Callers may retain the returned handle across asynchronous startup
    /// work and use this method before publishing its result. A reconnect
    /// under the same name is a different session even if its protocol state
    /// and MCU name are identical.
    pub fn is_session_handle_current(
        &self,
        name: &str,
        handle: &Arc<Mutex<ReliableSerialSession>>,
    ) -> bool {
        let Some(name) = lookup_mcu_name(name) else {
            return false;
        };
        let state = self.lock_state();
        session_handle_is_current(state.sessions.get(name), Some(handle))
    }

    /// Access a session only when the supplied handle is still registered
    /// under the requested name. The callback always receives that exact
    /// handle, never a replacement session registered during a reconnect.
    pub fn with_session_handle<R>(
        &self,
        name: &str,
        handle: &Arc<Mutex<ReliableSerialSession>>,
        callback: impl FnOnce(&mut ReliableSerialSession) -> R,
    ) -> Option<R> {
        let name = lookup_mcu_name(name)?;
        if !self.is_session_handle_current(name, handle) {
            return None;
        }
        match handle.lock() {
            Ok(mut guard) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    callback(&mut guard)
                })) {
                    Ok(result) => Some(result),
                    Err(payload) => {
                        guard.mark_disconnected();
                        drop(guard);
                        let mut state = self.lock_state();
                        remove_session_if_same(&mut state.sessions, name, handle);
                        std::panic::resume_unwind(payload)
                    }
                }
            }
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                guard.mark_disconnected();
                drop(guard);
                let mut state = self.lock_state();
                remove_session_if_same(&mut state.sessions, name, handle);
                None
            }
        }
    }

    pub fn with_session<R>(
        &self,
        name: &str,
        callback: impl FnOnce(&mut ReliableSerialSession) -> R,
    ) -> Option<R> {
        let name = lookup_mcu_name(name)?;
        let session = self.session_handle(name)?;
        match session.lock() {
            Ok(mut guard) => {
                // Catch callback panics while the guard is still available so
                // the session can be invalidated and detached immediately.
                // Resuming the panic preserves the caller's existing behavior.
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    callback(&mut guard)
                })) {
                    Ok(result) => Some(result),
                    Err(payload) => {
                        guard.mark_disconnected();
                        drop(guard);
                        let mut state = self.lock_state();
                        remove_session_if_same(&mut state.sessions, name, &session);
                        std::panic::resume_unwind(payload)
                    }
                }
            }
            Err(poisoned) => {
                // A prior panic may have left the session's protocol state
                // partially mutated. Treat it as terminal and remove this
                // exact handle from the registry before returning.
                let mut guard = poisoned.into_inner();
                guard.mark_disconnected();
                drop(guard);
                let mut state = self.lock_state();
                remove_session_if_same(&mut state.sessions, name, &session);
                None
            }
        }
    }

    pub fn remove_session(
        &self,
        name: &str,
    ) -> Option<Arc<Mutex<ReliableSerialSession>>> {
        let name = lookup_mcu_name(name)?;
        // Detach under the registry lock, then invalidate outside it. This
        // lock order avoids deadlocking against a poll that owns a session
        // lock and needs the registry lock for panic cleanup.
        let session = {
            let mut state = self.lock_state();
            // Removing one MCU must not invalidate unrelated sessions or
            // cancel serial opens reserved by other MCU names. poll_all()
            // filters this exact handle out before publishing its batch.
            state.sessions.remove(name)?
        };
        disconnect_session_handle(&session);
        Some(session)
    }

    pub fn clear(&self) -> Vec<String> {
        let (names, sessions) = {
            let mut state = self.lock_state();
            let mut names: Vec<_> = state.sessions.keys().cloned().collect();
            names.sort();
            let sessions = state.sessions.drain().map(|(_, session)| session).collect::<Vec<_>>();
            state.opening.clear();
            state.generation = state.generation.wrapping_add(1);
            (names, sessions)
        };

        // Invalidate detached sessions even if another caller retained a
        // session_handle() clone. Never hold the registry lock while waiting
        // for an individual session lock.
        for session in &sessions {
            disconnect_session_handle(session);
        }
        names
    }

    pub fn session_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .lock_state()
            .sessions
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    pub fn is_disconnected(&self, name: &str) -> Option<bool> {
        self.with_session(name, |session| session.is_disconnected())
    }

    /// Convert a 32-bit MCU timer value to Klipper print-time seconds using
    /// the clock regression owned by that exact MCU session.
    ///
    /// This must only be used after the startup clock calibration has
    /// completed. The conversion extends timer wraparound before converting
    /// to seconds; treating the raw u32 clock as host seconds is incorrect.
    pub fn clock32_to_print_time(
        &self,
        name: &str,
        clock: u32,
    ) -> Result<f64, McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        let result = self.with_session(&name, |session| {
            if !session.is_clock_calibrated() {
                return Err(McuRegistryError::ClockNotCalibrated {
                    name: name.clone(),
                });
            }
            let sync = session.clock_sync().ok_or_else(|| {
                McuRegistryError::ClockNotCalibrated {
                    name: name.clone(),
                }
            })?;
            Ok(sync.clock_to_print_time(sync.clock32_to_clock64(clock)))
        });
        match result {
            Some(result) => result,
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Estimate this MCU's current Klipper print time from the session's
    /// monotonic clock and calibrated clock regression.
    pub fn estimated_print_time(&self, name: &str) -> Result<f64, McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        let result = self.with_session(&name, |session| {
            if !session.is_clock_calibrated() {
                return Err(McuRegistryError::ClockNotCalibrated {
                    name: name.clone(),
                });
            }
            let sync = session.clock_sync().ok_or_else(|| {
                McuRegistryError::ClockNotCalibrated {
                    name: name.clone(),
                }
            })?;
            let estimate = sync.estimate();
            let clock = estimate.clock_at(session.monotonic_time());
            Ok(sync.clock_to_print_time(clock))
        });
        match result {
            Some(result) => result,
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Convert a nonnegative Klipper print-time timestamp to the low 32 bits
    /// used by MCU command encodings. The scheduler performs its own
    /// wrap-aware future-clock validation when the command is enqueued.
    pub fn print_time_to_clock32(
        &self,
        name: &str,
        print_time: f64,
    ) -> Result<u32, McuRegistryError> {
        if !print_time.is_finite() || print_time < 0.0 {
            return Err(McuRegistryError::InvalidPrintTime {
                value: print_time.to_string(),
            });
        }
        let name = normalize_mcu_name(name.to_owned())?;
        let result = self.with_session(&name, |session| {
            if !session.is_clock_calibrated() {
                return Err(McuRegistryError::ClockNotCalibrated {
                    name: name.clone(),
                });
            }
            let sync = session.clock_sync().ok_or_else(|| {
                McuRegistryError::ClockNotCalibrated {
                    name: name.clone(),
                }
            })?;
            Ok(sync.print_time_to_clock(print_time) as u32)
        });
        match result {
            Some(result) => result,
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Read an integer constant from this MCU's installed identify dictionary.
    ///
    /// Constants are firmware-specific; the lookup is always performed against
    /// the dictionary owned by the named live session, never another MCU's data.
    pub fn identify_constant_i64(
        &self,
        name: &str,
        constant: &str,
    ) -> Result<i64, McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        let constant = constant.trim();
        if constant.is_empty() {
            return Err(McuRegistryError::MissingIdentifyConstant {
                name,
                constant: constant.to_owned(),
            });
        }
        let result = self.with_session(&name, |session| {
            let dictionary = session.identify_dictionary()
                .ok_or_else(|| McuRegistryError::DictionaryNotInstalled { name: name.clone() })?;
            let value = dictionary.constant(constant).ok_or_else(|| {
                McuRegistryError::MissingIdentifyConstant {
                    name: name.clone(),
                    constant: constant.to_owned(),
                }
            })?;
            value.parse::<i64>().map_err(|_| {
                McuRegistryError::InvalidIdentifyConstant {
                    name: name.clone(),
                    constant: constant.to_owned(),
                    value: value.to_owned(),
                }
            })
        });
        match result {
            Some(result) => result,
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Read an unsigned 16-bit firmware constant, rejecting negative or
    /// out-of-range values instead of silently truncating them.
    pub fn identify_constant_u16(
        &self,
        name: &str,
        constant: &str,
    ) -> Result<u16, McuRegistryError> {
        let value = self.identify_constant_i64(name, constant)?;
        u16::try_from(value).map_err(|_| McuRegistryError::InvalidIdentifyConstant {
            name: normalize_mcu_name(name.to_owned()).unwrap_or_else(|_| name.trim().to_owned()),
            constant: constant.trim().to_owned(),
            value: value.to_string(),
        })
    }

    /// Start the bootstrap identify exchange for one registered MCU.
    /// The caller chooses a scheduler queue shared by all identify chunks.
    pub fn start_identify(
        &self,
        name: &str,
        queue_id: u64,
        chunk_size: u8,
    ) -> Result<(), McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        let result = self.with_session(&name, |session| {
            session.request_identify_chunk(queue_id, 0, chunk_size)
        });
        match result {
            Some(Ok(())) => Ok(()),
            Some(Err(error)) => Err(McuRegistryError::SessionOperation {
                name,
                message: error.to_string(),
            }),
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Queue the initial uptime query after Identify has installed the dictionary.
    /// The caller owns the returned waiter and may wait without holding a session lock.
    pub fn start_clock_calibration(
        &self,
        name: &str,
        queue_id: u64,
    ) -> Result<klipper_transport::ResponseWaiter, McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        match self.with_session(&name, |session| session.start_clock_calibration(queue_id)) {
            Some(Ok(waiter)) => Ok(waiter),
            Some(Err(error)) => Err(McuRegistryError::SessionOperation {
                name,
                message: error.to_string(),
            }),
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Consume the uptime response and queue the first startup get_clock sample.
    pub fn begin_clock_calibration(
        &self,
        name: &str,
        queue_id: u64,
        uptime: klipper_transport::Response,
    ) -> Result<klipper_transport::ResponseWaiter, McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        match self.with_session(&name, |session| session.begin_clock_calibration(queue_id, uptime)) {
            Some(Ok(waiter)) => Ok(waiter),
            Some(Err(error)) => Err(McuRegistryError::SessionOperation {
                name,
                message: error.to_string(),
            }),
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Select the dedicated scheduler queue for periodic MCU clock sampling.
    /// This must be configured before startup clock calibration begins.
    pub fn set_periodic_clock_queue_id(
        &self,
        name: &str,
        queue_id: u64,
    ) -> Result<(), McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        match self.with_session(&name, |session| session.set_periodic_clock_queue_id(queue_id)) {
            Some(Ok(())) => Ok(()),
            Some(Err(error)) => Err(McuRegistryError::SessionOperation {
                name,
                message: error.to_string(),
            }),
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Consume one startup get_clock response and queue the next sample.
    /// Returns None after the eighth sample completes calibration.
    pub fn handle_clock_calibration_response(
        &self,
        name: &str,
        queue_id: u64,
        response: klipper_transport::Response,
    ) -> Result<Option<klipper_transport::ResponseWaiter>, McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        match self.with_session(&name, |session| {
            session.handle_clock_calibration_response(queue_id, response)
        }) {
            Some(Ok(waiter)) => Ok(waiter),
            Some(Err(error)) => Err(McuRegistryError::SessionOperation {
                name,
                message: error.to_string(),
            }),
            None => Err(McuRegistryError::SessionNotFound { name }),
        }
    }

    /// Return the current startup phase for one registered MCU.
    ///
    /// A missing or concurrently detached MCU returns None. Session locking
    /// and poisoned-session cleanup follow the same rules as other registry
    /// inspection methods.
    pub fn startup_stage(&self, name: &str) -> Option<klipper_transport::McuStartupStage> {
        self.with_session(name, |session| session.startup_stage())
    }

    /// Snapshot startup phases for all currently registered MCUs in name order.
    ///
    /// Each phase is read under its own session lock, so a slow or detached
    /// MCU cannot hold the registry lock or block inspection of other sessions.
    pub fn startup_stages(&self) -> Vec<(String, klipper_transport::McuStartupStage)> {
        let mut names = self.session_names();
        names.sort();
        names.into_iter().filter_map(|name| {
            self.startup_stage(&name).map(|stage| (name, stage))
        }).collect()
    }

    /// Queue a dictionary-encoded MCU command on the selected serial scheduler.
    /// The command is encoded against this session's own identify dictionary.
    fn queue_dictionary_command(
        &self, name: &str, queue_id: u64, command_name: &str,
        params: BTreeMap<String, Value>, clock32: Option<u32>,
    ) -> Result<(), McuRegistryError> {
        let name = normalize_mcu_name(name.to_owned())?;
        let result = self.with_session(&name, |session| {
            let min_clock = match clock32 {
                None => 0,
                Some(clock) => {
                    if !session.is_clock_calibrated() {
                        return Err(McuRegistryError::ClockNotCalibrated {
                            name: name.clone(),
                        });
                    }
                    session.clock_sync()
                        .ok_or_else(|| McuRegistryError::ClockNotCalibrated {
                            name: name.clone(),
                        })?
                        .clock32_to_clock64(clock)
                }
            };
            let dictionary = session.identify_dictionary().ok_or_else(||
                McuRegistryError::DictionaryNotInstalled { name: name.clone() }
            )?;
            let bytes = dictionary.encode_command(command_name, &params)
                .map_err(|error| McuRegistryError::SessionOperation { name: name.clone(), message: error.to_string() })?;
            session.enqueue(queue_id, ScheduledCommand::new(bytes, min_clock, BACKGROUND_PRIORITY_CLOCK))
                .map_err(|error| McuRegistryError::SessionOperation { name: name.clone(), message: error.to_string() })
        });
        match result { Some(result) => result, None => Err(McuRegistryError::SessionNotFound { name }) }
    }

    /// Set a configured digital output immediately (MCU command update_digital_out).
    pub fn set_digital_out(&self, name: &str, queue_id: u64, oid: u8, value: bool) -> Result<(), McuRegistryError> {
        let mut params = BTreeMap::new();
        params.insert("oid".into(), Value::from(oid));
        params.insert("value".into(), Value::from(u8::from(value)));
        self.queue_dictionary_command(name, queue_id, "update_digital_out", params, None)
    }

    /// Schedule one software-PWM pulse at an extended MCU clock.
    pub fn queue_software_pwm_out(&self, name: &str, queue_id: u64, oid: u8, clock: u32, on_ticks: u32) -> Result<(), McuRegistryError> {
        let mut params = BTreeMap::new();
        params.insert("oid".into(), Value::from(oid));
        params.insert("clock".into(), Value::from(clock));
        params.insert("on_ticks".into(), Value::from(on_ticks));
        self.queue_dictionary_command(name, queue_id, "queue_digital_out", params, Some(clock))
    }

    /// Schedule one hardware-PWM value at an extended MCU clock.
    /// The queue command's value field is 16-bit, unlike config_pwm_out's initial value.
    pub fn queue_hardware_pwm_out(&self, name: &str, queue_id: u64, oid: u8, clock: u32, value: u16) -> Result<(), McuRegistryError> {
        let mut params = BTreeMap::new();
        params.insert("oid".into(), Value::from(oid));
        params.insert("clock".into(), Value::from(clock));
        params.insert("value".into(), Value::from(value));
        self.queue_dictionary_command(name, queue_id, "queue_pwm_out", params, Some(clock))
    }

    /// Poll every registered MCU once, preserving each session's event order.
    /// A failed MCU is reported independently; other sessions are still polled.
    pub fn poll_all(&self) -> McuPollBatch {
        // Take the generation and session snapshot under the same lock. If
        // clear() runs while any serial session is being polled, the complete
        // batch belongs to an obsolete printer lifecycle and must be dropped.
        let (generation, mut sessions): (u64, Vec<_>) = {
            let state = self.lock_state();
            (
                state.generation,
                state.sessions
                    .iter()
                    .map(|(name, session)| (name.clone(), session.clone()))
                    .collect(),
            )
        };
        sessions.sort_by(|left, right| left.0.cmp(&right.0));
        let snapshot_handles: HashMap<_, _> = sessions
            .iter()
            .map(|(name, session)| (name.clone(), session.clone()))
            .collect();

        let mut batch = McuPollBatch::default();
        let mut terminal_sessions = Vec::new();
        for (name, session) in sessions {
            let session_handle = session.clone();
            let mut session = match session.lock() {
                Ok(guard) => guard,
                Err(poisoned) => {
                    // Do not let one panicked session take down polling for
                    // every other MCU. Its state is no longer trustworthy.
                    let mut guard = poisoned.into_inner();
                    guard.mark_disconnected();
                    drop(guard);
                    terminal_sessions.push((name.clone(), session_handle));
                    batch.errors.push(McuPollError {
                        mcu: name,
                        message: "MCU session lock poisoned after a panic".to_owned(),
                        disconnected: true,
                    });
                    continue;
                }
            };
            let poll_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                session.poll()
            }));
            match poll_result {
                Ok(Ok(events)) => batch.events.extend(events.into_iter().map(|event| {
                    McuSessionEvent {
                        mcu: name.clone(),
                        event,
                    }
                })),
                Ok(Err(error)) => {
                    let disconnected = session.is_disconnected();
                    batch.errors.push(McuPollError {
                        mcu: name.clone(),
                        message: error.to_string(),
                        disconnected,
                    });
                    if disconnected {
                        terminal_sessions.push((name, session_handle));
                    }
                },
                Err(_) => {
                    // A panic during protocol processing may leave scheduler
                    // and response-router state inconsistent. Isolate it to
                    // this MCU and require a fresh serial session.
                    session.mark_disconnected();
                    drop(session);
                    terminal_sessions.push((name.clone(), session_handle));
                    batch.errors.push(McuPollError {
                        mcu: name,
                        message: "MCU session poll panicked".to_owned(),
                        disconnected: true,
                    });
                }
            }
        }

        // A clear/disconnect invalidates the whole printer lifecycle. A
        // single-session removal, however, only filters that handle: events
        // and errors from unrelated MCUs remain valid for this poll cycle.
        let mut state = self.lock_state();
        if !poll_generation_is_current(generation, state.generation) {
            return McuPollBatch::default();
        }
        batch.events.retain(|event| {
            session_handle_is_current(
                state.sessions.get(&event.mcu),
                snapshot_handles.get(&event.mcu),
            )
        });

        // A terminally disconnected session cannot be polled or reopened
        // under the same name while it remains registered. Detach only the
        // exact failed handle, preserving its final error for the caller.
        let mut terminal_names = HashSet::new();
        for (name, session) in terminal_sessions {
            if remove_session_if_same(&mut state.sessions, &name, &session) {
                terminal_names.insert(name);
            }
        }
        batch.errors.retain(|error| {
            poll_error_is_reportable(
                terminal_names.contains(&error.mcu),
                session_handle_is_current(
                    state.sessions.get(&error.mcu),
                    snapshot_handles.get(&error.mcu),
                ),
            )
        });
        batch
    }

}

fn lookup_mcu_name(name: &str) -> Option<&str> {
    let name = name.trim();
    (!name.is_empty()).then_some(name)
}

fn normalize_mcu_name(name: String) -> Result<String, McuRegistryError> {
    let name = name.trim();
    if name.is_empty() {
        Err(McuRegistryError::EmptyName)
    } else {
        Ok(name.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn print_time_conversion_rejects_non_finite_and_negative_values() {
        let registry = McuRegistry::new();
        assert!(matches!(
            registry.print_time_to_clock32("mcu", f64::NAN),
            Err(McuRegistryError::InvalidPrintTime { .. })
        ));
        assert!(matches!(
            registry.print_time_to_clock32("mcu", -0.1),
            Err(McuRegistryError::InvalidPrintTime { .. })
        ));
    }

    #[test]
    fn clock_conversion_requires_a_registered_calibrated_mcu() {
        let registry = McuRegistry::new();
        assert!(matches!(
            registry.clock32_to_print_time("mcu", 123),
            Err(McuRegistryError::SessionNotFound { .. })
        ));
    }

    #[test]
    fn analog_in_event_decodes_little_endian_samples_and_backdates_each_sample() {
        let event = McuSessionEvent {
            mcu: " mcu ".to_owned(),
            event: SessionEvent::DecodedMessage {
                name: "analog_in_state".to_owned(),
                params: BTreeMap::from([
                    ("oid".to_owned(), Value::from(7)),
                    ("next_clock".to_owned(), Value::from(1_000_u32)),
                    ("values".to_owned(), serde_json::json!([0x34, 0x12, 0xcd, 0xab])),
                ]),
                receive_time: 2.0,
            },
        };
        let report = event.analog_in_report(100).unwrap().unwrap();
        assert_eq!(report.mcu, " mcu ");
        assert_eq!(report.oid, 7);
        assert_eq!(report.next_clock, 1_000);
        assert_eq!(report.samples, vec![
            McuAnalogInSample { clock: 800, raw_value: 0x1234 },
            McuAnalogInSample { clock: 900, raw_value: 0xabcd },
        ]);
    }

    #[test]
    fn analog_in_report_normalizes_raw_accumulators_using_mcu_full_scale() {
        let report = McuAnalogInReport {
            mcu: "mcu".to_owned(),
            oid: 2,
            next_clock: 200,
            samples: vec![
                McuAnalogInSample { clock: 100, raw_value: 2_048 },
                McuAnalogInSample { clock: 150, raw_value: 4_096 },
            ],
        };
        let normalized = report.normalized_samples(4_096).unwrap();
        assert_eq!(normalized[0], (100, 0.5));
        assert_eq!(normalized[1], (150, 1.0));
        assert_eq!(
            report.normalized_samples(0),
            Err(McuAnalogInDecodeError::ZeroAdcScale),
        );
    }

    #[test]
    fn analog_in_event_clock_arithmetic_wraps_like_the_firmware_clock() {
        let event = McuSessionEvent {
            mcu: "mcu".to_owned(),
            event: SessionEvent::DecodedMessage {
                name: "analog_in_state".to_owned(),
                params: BTreeMap::from([
                    ("oid".to_owned(), Value::from(1)),
                    ("next_clock".to_owned(), Value::from(25_u32)),
                    ("values".to_owned(), serde_json::json!([1, 0, 2, 0])),
                ]),
                receive_time: 1.0,
            },
        };
        let report = event.analog_in_report(20).unwrap().unwrap();
        assert_eq!(report.samples[0].clock, u32::MAX - 14);
        assert_eq!(report.samples[1].clock, 5);
    }

    #[test]
    fn analog_in_event_rejects_malformed_dynamic_value_buffers() {
        let make_event = |values: Value| McuSessionEvent {
            mcu: "mcu".to_owned(),
            event: SessionEvent::DecodedMessage {
                name: "analog_in_state".to_owned(),
                params: BTreeMap::from([
                    ("oid".to_owned(), Value::from(1)),
                    ("next_clock".to_owned(), Value::from(10_u32)),
                    ("values".to_owned(), values),
                ]),
                receive_time: 1.0,
            },
        };
        assert_eq!(make_event(serde_json::json!([])).analog_in_report(1), Err(McuAnalogInDecodeError::EmptyValues));
        assert_eq!(make_event(serde_json::json!([1])).analog_in_report(1), Err(McuAnalogInDecodeError::OddValueByteCount));
        assert_eq!(make_event(serde_json::json!([1, 256])).analog_in_report(1), Err(McuAnalogInDecodeError::InvalidField("values")));
        assert_eq!(make_event(serde_json::json!([1, 0])).analog_in_report(0), Err(McuAnalogInDecodeError::ZeroReportClock));
    }

    #[test]
    fn analog_in_event_ignores_unrelated_session_messages() {
        let event = McuSessionEvent {
            mcu: "mcu".to_owned(),
            event: SessionEvent::DecodedMessage {
                name: "clock".to_owned(),
                params: BTreeMap::new(),
                receive_time: 1.0,
            },
        };
        assert_eq!(event.analog_in_report(100).unwrap(), None);
    }

    #[test]
    fn poisoned_session_cleanup_does_not_remove_a_replacement_handle() {
        let old = Arc::new(Mutex::new(1_u8));
        let replacement = Arc::new(Mutex::new(2_u8));
        let mut sessions = HashMap::from([("mcu".to_owned(), replacement.clone())]);

        assert!(!remove_session_if_same(&mut sessions, "mcu", &old));
        assert!(Arc::ptr_eq(sessions.get("mcu").unwrap(), &replacement));
        assert!(remove_session_if_same(&mut sessions, "mcu", &replacement));
        assert!(!sessions.contains_key("mcu"));
    }

    #[test]
    fn registry_operations_recover_poisoned_bookkeeping_lock() {
        let registry = Arc::new(McuRegistry::new());
        let poisoned_registry = registry.clone();
        let panic_result = std::thread::spawn(move || {
            let _guard = poisoned_registry.state.lock().unwrap();
            panic!("poison MCU registry mutex");
        }).join();
        assert!(panic_result.is_err());

        assert!(registry.session_names().is_empty());
        assert!(registry.session_handle("mcu").is_none());
        assert_eq!(registry.clear(), Vec::<String>::new());
        assert_eq!(registry.poll_all(), McuPollBatch::default());
    }

    #[test]
    fn start_identify_reports_missing_mcu_session() {
        let registry = McuRegistry::new();
        assert_eq!(
            registry.start_identify(" mcu ", 0, 64),
            Err(McuRegistryError::SessionNotFound { name: "mcu".to_owned() })
        );
    }

    #[test]
    fn clock_bootstrap_reports_missing_mcu_session() {
        let registry = McuRegistry::new();
        assert!(matches!(
            registry.start_clock_calibration("mcu", 1),
            Err(McuRegistryError::SessionNotFound { name }) if name == "mcu"
        ));
        let uptime = klipper_transport::Response {
            name: "uptime".to_owned(),
            oid: None,
            params: Default::default(),
            sent_time: 0.0,
            receive_time: 0.0,
        };
        assert!(matches!(
            registry.begin_clock_calibration("mcu", 1, uptime),
            Err(McuRegistryError::SessionNotFound { name }) if name == "mcu"
        ));
    }

    #[test]
    fn clock_calibration_progression_reports_missing_mcu_session() {
        let registry = McuRegistry::new();
        assert!(matches!(
            registry.set_periodic_clock_queue_id(" mcu ", 9),
            Err(McuRegistryError::SessionNotFound { name }) if name == "mcu"
        ));
        let response = klipper_transport::Response {
            name: "clock".to_owned(),
            oid: None,
            params: Default::default(),
            sent_time: 1.0,
            receive_time: 2.0,
        };
        assert!(matches!(
            registry.handle_clock_calibration_response("mcu", 9, response),
            Err(McuRegistryError::SessionNotFound { name }) if name == "mcu"
        ));
    }

    #[test]
    fn startup_stage_queries_are_empty_without_registered_sessions() {
        let registry = McuRegistry::new();
        assert_eq!(registry.startup_stage("mcu"), None);
        assert!(registry.startup_stages().is_empty());
    }

    #[test]
    fn registry_starts_empty_and_polls_without_errors() {
        let registry = McuRegistry::new();
        assert!(registry.session_names().is_empty());
        assert!(registry.session_handle("mcu").is_none());
        assert!(registry.remove_session("mcu").is_none());
        assert!(registry.is_disconnected("mcu").is_none());
        assert_eq!(registry.poll_all(), McuPollBatch::default());
    }

    #[test]
    fn clear_returns_sorted_session_names_and_empties_registry() {
        let registry = McuRegistry::new();
        assert!(registry.clear().is_empty());
        assert!(registry.session_names().is_empty());
    }

    #[test]
    fn poll_batch_generation_check_rejects_a_cleared_registry() {
        assert!(poll_generation_is_current(7, 7));
        assert!(!poll_generation_is_current(7, 8));
    }

    #[test]
    fn terminal_mcu_errors_survive_detach_but_stale_errors_do_not() {
        assert!(poll_error_is_reportable(true, false));
        assert!(poll_error_is_reportable(false, true));
        assert!(!poll_error_is_reportable(false, false));
    }

    #[test]
    fn removing_one_session_does_not_match_a_replacement_handle() {
        let old = Arc::new(Mutex::new(1_u8));
        let replacement = Arc::new(Mutex::new(2_u8));
        assert!(session_handle_is_current(Some(&old), Some(&old)));
        assert!(!session_handle_is_current(Some(&replacement), Some(&old)));
        assert!(!session_handle_is_current(None, Some(&old)));
        assert!(!session_handle_is_current(Some(&old), None));
    }

    #[test]
    fn clear_invalidates_an_in_progress_open_reservation() {
        let registry = McuRegistry::new();
        let generation = {
            let mut state = registry.state.lock().unwrap();
            state.opening.insert("mcu".to_owned());
            state.generation
        };

        registry.clear();

        let state = registry.state.lock().unwrap();
        assert!(!state.opening.contains("mcu"));
        assert_ne!(state.generation, generation);
    }

    #[test]
    fn mcu_names_are_trimmed_before_registry_lookup_and_storage() {
        assert_eq!(normalize_mcu_name("  mcu  ".to_owned()).unwrap(), "mcu");
        assert_eq!(normalize_mcu_name(" \t ".to_owned()), Err(McuRegistryError::EmptyName));
    }

    #[test]
    fn registry_lookup_names_use_the_same_normalization_as_registration() {
        assert_eq!(lookup_mcu_name("  mcu  "), Some("mcu"));
        assert_eq!(lookup_mcu_name("mcu"), Some("mcu"));
        assert_eq!(lookup_mcu_name(" \t "), None);

        let registry = McuRegistry::new();
        assert!(registry.session_handle("  mcu  ").is_none());
        assert!(registry.with_session("  mcu  ", |_| ()).is_none());
        assert!(registry.remove_session("  mcu  ").is_none());
        assert!(registry.session_handle(" \t ").is_none());
        assert!(registry.remove_session(" \t ").is_none());
    }

    #[test]
    fn serial_open_uses_normalized_name_in_errors_and_reservations() {
        let registry = McuRegistry::new();
        let settings = SerialSettings::new("", 0);
        assert!(matches!(
            registry.open_serial("  mcu  ", &settings),
            Err(McuRegistryError::OpenFailed { name, .. }) if name == "mcu"
        ));
        assert!(registry.session_names().is_empty());
        assert!(registry.lock_state().opening.is_empty());
    }

    #[test]
    fn serial_open_rejects_empty_name_before_opening_port() {
        let registry = McuRegistry::new();
        let settings = SerialSettings::new("", 250_000);
        assert_eq!(
            registry.open_serial("  ", &settings),
            Err(McuRegistryError::EmptyName)
        );
        assert!(registry.session_names().is_empty());
    }

    #[test]
    fn serial_open_reports_invalid_baud_rate_without_hardware() {
        let registry = McuRegistry::new();
        let settings = SerialSettings::new("", 0);
        assert!(matches!(
            registry.open_serial("mcu", &settings),
            Err(McuRegistryError::OpenFailed { name, .. }) if name == "mcu"
        ));
        assert!(registry.session_names().is_empty());
        assert!(registry.state.lock().unwrap().opening.is_empty());
    }
}
