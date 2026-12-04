//! Host-side G-code command registration and dispatch.
//!
//! This is the command-routing layer corresponding to the core of
//! `GCodeDispatch` in Klipper's `klippy/gcode.py`. It deliberately does not
//! implement printer objects, reactor integration, or macro evaluation.

use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use crate::{is_traditional_command, parse_line, GCodeCommand, GCodeError};

/// Responses emitted by a command handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchEvent {
    /// Send a protocol line without adding a prefix.
    Raw(String),
    /// Send informational output using Klipper's `// ` convention.
    Info(String),
    /// Report a command error using Klipper's `!! ` convention.
    Error(String),
    /// Explicitly acknowledge a command. This suppresses automatic ACK.
    Ack(Option<String>),
}

type Handler = Arc<dyn Fn(&GCodeCommand) -> Result<Vec<DispatchEvent>, GCodeError> + Send + Sync>;

#[derive(Clone)]
struct Registration {
    handler: Handler,
}

#[derive(Clone)]
struct MuxRegistration {
    key: String,
    values: HashMap<Option<String>, Handler>,
    value_order: Vec<Option<String>>,
}

/// Result of processing one input line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchOutcome {
    pub command: String,
    pub events: Vec<DispatchEvent>,
    pub handler_found: bool,
    pub acknowledged: bool,
}

/// Routes parsed G-code to registered host-side command handlers.
///
/// Commands are registered in the ready table. A command marked
/// `available_before_ready` is also copied into the base table, which remains
/// active while the printer is not ready or has shut down.
#[derive(Clone, Default)]
pub struct GCodeDispatcher {
    ready_handlers: HashMap<String, Registration>,
    base_handlers: HashMap<String, Registration>,
    mux_commands: HashMap<String, MuxRegistration>,
    /// Help descriptions persist independently of handler registration, as in
    /// Klipper's gcode_help registry.
    gcode_help: HashMap<String, String>,
    ready: bool,
    state_message: String,
    /// Whether commands are being consumed from Klipper's debuginput mode.
    /// In this mode an unconfigured fan command is silently ignored.
    file_input: bool,
    software_version: Option<String>,
}

const fn builtin_command_help() -> [(&'static str, &'static str); 4] {
    [
        ("FIRMWARE_RESTART", "Restart firmware, host, and reload config"),
        ("HELP", "Report the list of available extended G-Code commands"),
        ("RESTART", "Reload config file and restart host software"),
        ("STATUS", "Report the printer status"),
    ]
}

impl GCodeDispatcher {
    pub fn new() -> Self {
        Self {
            state_message: "Printer is not ready".to_owned(),
            ..Self::default()
        }
    }

    pub fn is_ready(&self) -> bool {
        self.ready
    }

    /// Configure Klipper's debuginput behavior for default command handling.
    pub fn set_file_input(&mut self, enabled: bool) {
        self.file_input = enabled;
    }

    /// Set the version reported by the built-in M115 command.
    pub fn set_software_version(&mut self, version: Option<String>) {
        self.software_version = version;
    }

    /// Clear all registered handlers and return to the initial dispatcher state.
    pub fn reset(&mut self) {
        *self = Self::new();
    }

    pub fn set_ready(&mut self) {
        self.ready = true;
    }

    pub fn set_shutdown(&mut self, message: impl Into<String>) {
        self.ready = false;
        self.state_message = message.into();
    }

    pub fn set_disconnected(&mut self) {
        self.ready = false;
        self.state_message = "Printer is disconnected".to_owned();
    }

    pub fn set_not_ready(&mut self, message: impl Into<String>) {
        self.ready = false;
        self.state_message = message.into();
    }

    /// Register or replace a command handler.
    ///
    /// Traditional commands include names such as `G1` and `M105`.
    /// Extended command names must be uppercase alphanumeric/underscore names
    /// and may not begin with a digit or have a digit as their second byte.
    pub fn register_command<F>(
        &mut self,
        command: &str,
        available_before_ready: bool,
        help: Option<&str>,
        handler: F,
    ) -> Result<(), GCodeError>
    where
        F: Fn(&GCodeCommand) -> Result<Vec<DispatchEvent>, GCodeError>
            + Send
            + Sync
            + 'static,
    {
        let name = command.trim();
        if !valid_command_name(name) {
            return Err(GCodeError::MalformedCommand {
                line: format!("invalid command registration name '{name}'"),
            });
        }
        if matches!(name, "M110" | "M112" | "M115" | "RESTART" | "FIRMWARE_RESTART" | "ECHO" | "STATUS" | "HELP") || self.ready_handlers.contains_key(name) {
            return Err(GCodeError::MalformedCommand {
                line: format!("gcode command {name} already registered"),
            });
        }

        let registration = Registration {
            handler: Arc::new(handler),
        };
        if let Some(description) = help {
            self.gcode_help.insert(name.to_owned(), description.to_owned());
        }
        self.ready_handlers.insert(name.to_owned(), registration.clone());
        if available_before_ready {
            self.base_handlers.insert(name.to_owned(), registration);
        }
        Ok(())
    }

    /// Register one value handler for a Klipper-style mux command.
    ///
    /// Multiple registrations for the same command must use the same key and
    /// distinct values. A `None` value registers the optional/default branch.
    pub fn register_mux_command<F>(
        &mut self,
        command: &str,
        key: &str,
        value: Option<&str>,
        help: Option<&str>,
        handler: F,
    ) -> Result<(), GCodeError>
    where
        F: Fn(&GCodeCommand) -> Result<Vec<DispatchEvent>, GCodeError>
            + Send
            + Sync
            + 'static,
    {
        let name = command.trim();
        if let Some(existing) = self.mux_commands.get(name) {
            if existing.key != key {
                return Err(GCodeError::MalformedCommand {
                    line: format!(
                        "mux command {name} may have only one key ({}), not {key}",
                        existing.key
                    ),
                });
            }
        } else {
            self.register_command(name, false, help, |_| Ok(Vec::new()))?;
            self.mux_commands.insert(
                name.to_owned(),
                MuxRegistration {
                    key: key.to_owned(),
                    values: HashMap::new(),
                    value_order: Vec::new(),
                },
            );
        }

        let value = value.map(str::to_owned);
        let mux = self.mux_commands.get_mut(name).expect("mux inserted above");
        if mux.values.contains_key(&value) {
            return Err(GCodeError::MalformedCommand {
                line: format!("mux command {name} {key} {value:?} already registered"),
            });
        }

        // unregister_command() removes the active command handler but keeps
        // mux metadata and value handlers, matching Klipper's persistent mux
        // registry. Re-registering another mux value must reactivate the
        // command's dispatch entry as well as extending that metadata.
        self.ready_handlers
            .entry(name.to_owned())
            .or_insert_with(|| Registration {
                handler: Arc::new(|_| Ok(Vec::new())),
            });
        mux.value_order.push(value.clone());
        mux.values.insert(value, Arc::new(handler));
        Ok(())
    }

    /// Remove a command from both readiness tables.
    pub fn unregister_command(&mut self, command: &str) -> bool {
        let name = command.trim();
        let removed = self.ready_handlers.remove(name).is_some();
        self.base_handlers.remove(name);
        // Klipper leaves gcode_help and mux_commands intact when a handler is
        // unregistered. A later registration can reuse those descriptions and
        // mux value registrations.
        removed
    }

    /// Remove a command and all persistent registration metadata.
    ///
    /// Unlike unregister_command(), this also removes mux values and help
    /// metadata. Component unload/rollback uses this when the owning component
    /// is being discarded and may later be loaded again from configuration.
    pub fn remove_command(&mut self, command: &str) -> bool {
        let name = command.trim();
        let mut removed = self.ready_handlers.remove(name).is_some();
        removed |= self.base_handlers.remove(name).is_some();
        removed |= self.gcode_help.remove(name).is_some();
        removed |= self.mux_commands.remove(name).is_some();
        removed
    }

    /// Return help for every registered command, independent of readiness.
    ///
    /// This mirrors Klipper's get_command_help(), which exposes the persistent
    /// gcode_help registry rather than the currently active handler table.
    pub fn command_help(&self) -> HashMap<String, String> {
        let mut help = self.gcode_help.clone();
        help.extend(builtin_command_help().into_iter().map(|(name, description)| {
            (name.to_owned(), description.to_owned())
        }));
        help
    }

    /// Return help only for commands active in the current printer state.
    ///
    /// Klipper's HELP command walks gcode_handlers, unlike the API
    /// get_command_help() endpoint which returns all registered descriptions.
    pub fn active_command_help(&self) -> HashMap<String, String> {
        let active = self.active_handlers();
        self.command_help()
            .into_iter()
            .filter(|(name, _)| {
                active.contains_key(name)
                    || builtin_command_help().iter().any(|(builtin, _)| *builtin == name.as_str())
            })
            .collect()
    }

    pub fn registered_commands(&self) -> Vec<String> {
        let mut commands: Vec<_> = self.active_handlers().keys().cloned().collect();
        // These built-in commands remain visible regardless of printer readiness.
        commands.extend(["M110".to_owned(), "M112".to_owned(), "M115".to_owned(), "RESTART".to_owned(), "FIRMWARE_RESTART".to_owned(), "ECHO".to_owned(), "STATUS".to_owned(), "HELP".to_owned()]);
        commands.sort();
        commands
    }

    /// Return Klipper's current `gcode` status-object command map.
    ///
    /// The map follows the active handler table (base handlers before Ready,
    /// all registered handlers after Ready). Help text is attached only when
    /// the command has a registered description; inactive commands remain in
    /// the persistent `gcode_help` registry but are not exposed here.
    pub fn status_commands(&self) -> HashMap<String, HashMap<String, String>> {
        let mut commands: HashMap<String, HashMap<String, String>> = self
            .active_handlers()
            .keys()
            .map(|name| (name.clone(), HashMap::new()))
            .collect();

        for (name, description) in self.gcode_help.iter() {
            if let Some(fields) = commands.get_mut(name) {
                fields.insert("help".to_owned(), description.clone());
            }
        }
        // The built-in handlers are represented by dedicated dispatch paths
        // rather than entries in ready_handlers/base_handlers.
        for name in ["M110", "M112", "M115", "RESTART", "FIRMWARE_RESTART", "ECHO", "STATUS", "HELP"] {
            commands.entry(name.to_owned()).or_default();
        }
        for (name, description) in builtin_command_help() {
            commands.entry(name.to_owned()).or_default()
                .insert("help".to_owned(), description.to_owned());
        }
        commands
    }

    /// Parse and dispatch one line. Blank/comment-only lines are ignored.
    pub fn process_line(&self, input: &str, need_ack: bool) -> Option<DispatchOutcome> {
        let parsed = parse_line(input)?;
        Some(self.dispatch(parsed, need_ack))
    }

    /// Execute a multi-line script in order without per-line ACKs, matching
    /// Klipper's `run_script` / `run_script_from_command` behavior.
    pub fn process_script(&self, script: &str) -> Vec<DispatchOutcome> {
        let mut outcomes = Vec::new();
        for line in script.split('\n') {
            let Some(outcome) = self.process_line(line, false) else {
                continue;
            };
            let failed = outcome.events.iter()
                .any(|event| matches!(event, DispatchEvent::Error(_)));
            outcomes.push(outcome);
            if failed {
                // Klipper script execution stops at the first command error;
                // later lines must not run after a failed command.
                break;
            }
        }
        outcomes
    }

    pub fn dispatch(
        &self,
        parsed: crate::ParsedLine,
        need_ack: bool,
    ) -> DispatchOutcome {
        let command_name = parsed.command.clone();
        let mut dispatch_parsed = parsed;
        // Klipper's default handler recognizes these commands even when
        // their free-form message/path makes the parser include text in cmd.
        if self.ready {
            if let Some((real_command, _)) = dispatch_parsed.command.split_once(' ') {
                if matches!(real_command, "M117" | "M118" | "M23")
                    && self.active_handlers().contains_key(real_command)
                {
                    dispatch_parsed.command = real_command.to_owned();
                }
            }
        }
        // Klipper parses shell-style KEY=value arguments only inside the
        // wrapper for a registered extended command. Unknown commands go
        // directly to cmd_default with the legacy parameter map untouched.
        let registered = self.active_handlers().contains_key(&dispatch_parsed.command);
        let command_result = if registered && !is_traditional_command(&dispatch_parsed.command) {
            GCodeCommand::new_for_dispatch(dispatch_parsed)
        } else {
            Ok(GCodeCommand::new(dispatch_parsed))
        };
        let command = match command_result {
            Ok(command) => command,
            Err(error) => {
                let mut events = vec![DispatchEvent::Error(error.to_string())];
                let acknowledged = need_ack;
                if need_ack {
                    events.push(DispatchEvent::Ack(None));
                }
                return DispatchOutcome {
                    command: command_name,
                    events,
                    handler_found: false,
                    acknowledged,
                };
            }
        };

        let registration = self.active_handlers().get(command.command()).cloned();
        let mut handler_found = registration.is_some();
        let mut events = Vec::new();

        match (registration, self.mux_commands.get(command.command())) {
            (Some(_), Some(mux)) => {
                let result = catch_unwind(AssertUnwindSafe(|| dispatch_mux(mux, &command)))
                    .unwrap_or_else(|_| Err(GCodeError::HandlerPanicked {
                        command: command.command().to_owned(),
                    }));
                match result {
                    Ok(mut responses) => events.append(&mut responses),
                    Err(error) => events.push(DispatchEvent::Error(error.to_string())),
                }
            }
            (Some(registration), None) => {
                let result = catch_unwind(AssertUnwindSafe(|| (registration.handler)(&command)))
                    .unwrap_or_else(|_| Err(GCodeError::HandlerPanicked {
                        command: command.command().to_owned(),
                    }));
                match result {
                    Ok(mut responses) => events.append(&mut responses),
                    Err(error) => events.push(DispatchEvent::Error(error.to_string())),
                }
            },
            (None, _) => match command.command() {
                // Klipper intentionally handles these two requests before the
                // printer is ready; M105 includes its ACK payload.
                "M105" => {
                    if need_ack {
                        events.push(DispatchEvent::Ack(Some("T:0".to_owned())));
                    }
                    handler_found = true;
                }
                "M21" | "M110" | "M112" | "RESTART" | "FIRMWARE_RESTART" => handler_found = true,
                "M115" => {
                    let version = self.software_version.as_deref().unwrap_or("None");
                    let message = format!("FIRMWARE_NAME:Klipper FIRMWARE_VERSION:{version}");
                    if need_ack {
                        events.push(DispatchEvent::Ack(Some(message)));
                    } else {
                        events.push(DispatchEvent::Info(message));
                    }
                    handler_found = true;
                }
                "ECHO" => {
                    events.push(DispatchEvent::Info(command.commandline().to_owned()));
                    handler_found = true;
                }
                "STATUS" => {
                    if self.ready {
                        events.push(DispatchEvent::Info("Klipper state: Ready".to_owned()));
                    } else {
                        events.push(DispatchEvent::Error(format!(
                            "{}\nKlipper state: Not ready", self.state_message
                        )));
                    }
                    handler_found = true;
                }
                "HELP" => {
                    let mut lines = Vec::new();
                    if !self.ready {
                        lines.push("Printer is not ready - not all commands available.".to_owned());
                    }
                    lines.push("Available extended commands:".to_owned());
                    let mut help = self.active_command_help().into_iter().collect::<Vec<_>>();
                    help.sort_by(|left, right| left.0.cmp(&right.0));
                    for (name, description) in help {
                        lines.push(format!("{name:<10}: {description}"));
                    }
                    events.push(DispatchEvent::Info(lines.join("\n")));
                    handler_found = true;
                }
                _ if !self.ready => {
                    events.push(DispatchEvent::Error(self.state_message.clone()));
                }
                // Klipper silently accepts heater-off and fan-off requests
                // even when no corresponding device is configured.
                "M104" | "M140" => match parse_float_parameter(&command, "S", 0.0) {
                    Ok(value) if value == 0.0 => {}
                    Ok(_) => events.push(DispatchEvent::Info(format!(
                        "Unknown command:\"{}\"", command.command()
                    ))),
                    Err(error) => events.push(DispatchEvent::Error(error.to_string())),
                },
                "M107" => {}
                "M106" => match parse_float_parameter(&command, "S", 1.0) {
                    // Klipper evaluates get_float() before checking file-input
                    // mode, so malformed S values remain errors in that mode.
                    Ok(value) if value == 0.0 || self.file_input => {}
                    Ok(_) => events.push(DispatchEvent::Info(format!(
                        "Unknown command:\"{}\"", command.command()
                    ))),
                    Err(error) => events.push(DispatchEvent::Error(error.to_string())),
                },
                "" => {}
                _ => events.push(DispatchEvent::Info(format!(
                    "Unknown command:\"{}\"", command.command()
                ))),
            },
        }

        if !need_ack {
            events.retain(|event| !matches!(event, DispatchEvent::Ack(_)));
        }
        let explicit_ack = events.iter().any(|event| matches!(event, DispatchEvent::Ack(_)));
        if need_ack && !explicit_ack {
            events.push(DispatchEvent::Ack(None));
        }
        DispatchOutcome {
            command: command_name,
            events,
            handler_found,
            acknowledged: need_ack || explicit_ack,
        }
    }

    fn active_handlers(&self) -> &HashMap<String, Registration> {
        if self.ready {
            &self.ready_handlers
        } else {
            &self.base_handlers
        }
    }
}


fn parse_float_parameter(
    command: &GCodeCommand,
    name: &str,
    default: f64,
) -> Result<f64, GCodeError> {
    match command.get(name) {
        Some(value) => value.parse::<f64>().map_err(|_| GCodeError::InvalidParameter {
            line: command.commandline().to_owned(),
            parameter: name.to_owned(),
            value: value.to_owned(),
        }),
        None => Ok(default),
    }
}

fn dispatch_mux(
    mux: &MuxRegistration,
    command: &GCodeCommand,
) -> Result<Vec<DispatchEvent>, GCodeError> {
    let value = match command.get(&mux.key) {
        Some(value) => Some(value.to_owned()),
        None if mux.values.contains_key(&None) => None,
        None => {
            return Err(GCodeError::MissingParameter {
                line: command.commandline().to_owned(),
                parameter: mux.key.clone(),
            });
        }
    };
    if let Some(handler) = mux.values.get(&value) {
        return handler(command);
    }

    let value_text = value.as_deref().unwrap_or("");
    // Klipper's mux values are stored in a Python dict, whose iteration
    // order follows registration order. Preserve that order both for the
    // options list and for the last matching substring suggestion.
    let registered_values: Vec<_> = mux
        .value_order
        .iter()
        .filter_map(|value| value.as_deref())
        .collect();

    let mut hint = String::new();
    let mut suggestion = None;
    for candidate in &registered_values {
        if !value_text.is_empty() && candidate.contains(value_text) {
            suggestion = Some(*candidate);
        }
    }
    if let Some(suggestion) = suggestion {
        hint = format!(". Did you mean '{suggestion}'?");
    } else if !registered_values.is_empty() {
        let options: Vec<_> = registered_values
            .iter()
            .map(|option| format!("'{option}'"))
            .collect();
        hint = format!(". Options: {}", options.join(", "));
    }
    Err(GCodeError::InvalidMuxValue {
        key: mux.key.clone(),
        value: value_text.to_owned(),
        hint,
    })
}

fn valid_command_name(name: &str) -> bool {
    if name.is_empty() || name != name.to_ascii_uppercase() {
        return false;
    }
    if is_traditional_command(name) {
        return true;
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_alphabetic() || bytes.get(1).is_some_and(u8::is_ascii_digit) {
        return false;
    }
    bytes.iter().all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_handler_errors_are_returned_as_dispatch_events() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("M999", true, None, |_| {
                Err(GCodeError::MalformedCommand {
                    line: "invalid command arguments".to_owned(),
                })
            })
            .unwrap();
        let outcome = dispatcher.process_line("M999", true).unwrap();
        assert!(outcome.handler_found);
        assert!(matches!(outcome.events.first(), Some(DispatchEvent::Error(_))));
        assert!(outcome.acknowledged);
    }

    #[test]
    fn command_handler_panics_are_reported_as_dispatch_errors() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("M999", true, None, |_| -> Result<Vec<DispatchEvent>, GCodeError> {
                panic!("handler panic");
            })
            .unwrap();
        let outcome = dispatcher.process_line("M999", true).unwrap();
        assert!(outcome.handler_found);
        assert!(matches!(outcome.events.first(), Some(DispatchEvent::Error(_))));
        assert!(outcome.acknowledged);
    }

    #[test]
    fn mux_handler_panics_are_reported_as_dispatch_errors() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_mux_command("SET_HEATER", "HEATER", Some("hotend"), None, |_| {
                panic!("mux handler panic");
            })
            .unwrap();
        dispatcher.set_ready();
        let outcome = dispatcher
            .process_line("SET_HEATER HEATER=hotend", true)
            .unwrap();
        assert!(outcome.handler_found);
        assert!(matches!(outcome.events.first(), Some(DispatchEvent::Error(_))));
    }

    #[test]
    fn mux_registration_after_unregister_reactivates_existing_values() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_mux_command("SET_HEATER", "HEATER", Some("hotend"), None, |_| {
                Ok(vec![DispatchEvent::Info("hotend".to_owned())])
            })
            .unwrap();
        dispatcher.set_ready();

        assert!(dispatcher.unregister_command("SET_HEATER"));
        assert!(!dispatcher
            .process_line("SET_HEATER HEATER=hotend", true)
            .unwrap()
            .handler_found);

        dispatcher
            .register_mux_command("SET_HEATER", "HEATER", Some("bed"), None, |_| {
                Ok(vec![DispatchEvent::Info("bed".to_owned())])
            })
            .unwrap();

        let hotend = dispatcher
            .process_line("SET_HEATER HEATER=hotend", true)
            .unwrap();
        assert!(hotend.handler_found);
        assert!(hotend.events.contains(&DispatchEvent::Info("hotend".to_owned())));

        let bed = dispatcher
            .process_line("SET_HEATER HEATER=bed", true)
            .unwrap();
        assert!(bed.handler_found);
        assert!(bed.events.contains(&DispatchEvent::Info("bed".to_owned())));
    }

    #[test]
    fn duplicate_mux_registration_after_unregister_does_not_reactivate_command() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_mux_command("SET_HEATER", "HEATER", Some("hotend"), None, |_| {
                Ok(Vec::new())
            })
            .unwrap();
        dispatcher.set_ready();
        assert!(dispatcher.unregister_command("SET_HEATER"));

        assert!(dispatcher
            .register_mux_command("SET_HEATER", "HEATER", Some("hotend"), None, |_| {
                Ok(Vec::new())
            })
            .is_err());
        assert!(!dispatcher
            .process_line("SET_HEATER HEATER=hotend", true)
            .unwrap()
            .handler_found);
    }

    #[test]
    fn remove_command_clears_mux_metadata_and_allows_clean_reregistration() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(vec![DispatchEvent::Info("old".to_owned())])
            })
            .unwrap();
        dispatcher.set_ready();
        assert!(dispatcher.remove_command("SET_MODE"));
        assert!(!dispatcher.process_line("SET_MODE MODE=quiet", true).unwrap().handler_found);

        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(vec![DispatchEvent::Info("new".to_owned())])
            })
            .unwrap();
        let outcome = dispatcher.process_line("SET_MODE MODE=quiet", true).unwrap();
        assert!(outcome.handler_found);
        assert!(outcome.events.contains(&DispatchEvent::Info("new".to_owned())));
        assert!(!outcome.events.contains(&DispatchEvent::Info("old".to_owned())));
    }

    #[test]
    fn dispatcher_snapshot_keeps_handlers_alive_after_live_unregister() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("M999", true, None, |_| Ok(Vec::new()))
            .unwrap();
        let snapshot = dispatcher.clone();
        assert!(dispatcher.unregister_command("M999"));

        assert!(snapshot.process_line("M999", true).unwrap().handler_found);
        assert!(!dispatcher.process_line("M999", true).unwrap().handler_found);
    }

    #[test]
    fn in_flight_dispatcher_snapshot_survives_reset() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("M999", true, None, |_| Ok(Vec::new()))
            .unwrap();
        let snapshot = dispatcher.clone();
        dispatcher.reset();

        assert!(snapshot.process_line("M999", true).unwrap().handler_found);
        assert!(!dispatcher.process_line("M999", true).unwrap().handler_found);
    }

    #[test]
    fn reset_clears_handlers_muxes_and_ready_state() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("M999", true, None, |_| Ok(Vec::new()))
            .unwrap();
        dispatcher
            .register_mux_command("SET_HEATER", "HEATER", Some("hotend"), None, |_| {
                Ok(Vec::new())
            })
            .unwrap();
        dispatcher.set_ready();
        dispatcher.reset();

        assert!(!dispatcher.is_ready());
        // Reset removes user registrations, but Klipper built-ins remain visible.
        assert_eq!(dispatcher.registered_commands(), vec!["ECHO".to_owned(), "FIRMWARE_RESTART".to_owned(), "HELP".to_owned(), "M110".to_owned(), "M112".to_owned(), "M115".to_owned(), "RESTART".to_owned(), "STATUS".to_owned()]);
        assert_eq!(dispatcher.command_help().len(), 4);
        let unknown = dispatcher.process_line("M999", true).unwrap();
        assert!(!unknown.handler_found);
        assert!(unknown
            .events
            .contains(&DispatchEvent::Error("Printer is not ready".to_owned())));
        assert!(dispatcher.process_line("M105", true).unwrap().handler_found);
    }

    #[test]
    fn m110_is_a_silent_base_command_before_and_after_ready() {
        let mut dispatcher = GCodeDispatcher::new();

        for line in ["M110", "M110 N123"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert!(outcome.handler_found, "{line} should be recognized before ready");
            assert_eq!(outcome.events, vec![DispatchEvent::Ack(None)]);
        }

        dispatcher.set_ready();
        for line in ["M110", "M110 N123"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert!(outcome.handler_found, "{line} should remain recognized when ready");
            assert_eq!(outcome.events, vec![DispatchEvent::Ack(None)]);
        }
    }

    #[test]
    fn m110_is_listed_as_a_builtin_and_cannot_be_re_registered() {
        let mut dispatcher = GCodeDispatcher::new();
        assert!(dispatcher.registered_commands().contains(&"M110".to_owned()));
        assert!(dispatcher
            .register_command("M110", true, None, |_| Ok(Vec::new()))
            .is_err());

        dispatcher.set_ready();
        assert!(dispatcher.registered_commands().contains(&"M110".to_owned()));
    }

    #[test]
    fn m112_is_a_listed_builtin_and_is_recognized_before_and_after_ready() {
        let mut dispatcher = GCodeDispatcher::new();
        assert!(dispatcher.registered_commands().contains(&"M112".to_owned()));
        assert!(dispatcher
            .register_command("M112", true, None, |_| Ok(Vec::new()))
            .is_err());

        for ready in [false, true] {
            if ready {
                dispatcher.set_ready();
            }
            let outcome = dispatcher.process_line("M112", true).unwrap();
            assert!(outcome.handler_found);
            assert_eq!(outcome.events, vec![DispatchEvent::Ack(None)]);
        }
    }

    #[test]
    fn m115_reports_configured_version_with_ack_or_info() {
        let mut dispatcher = GCodeDispatcher::new();
        let default = dispatcher.process_line("M115", true).unwrap();
        assert!(default.handler_found);
        assert_eq!(default.events, vec![DispatchEvent::Ack(Some("FIRMWARE_NAME:Klipper FIRMWARE_VERSION:None".to_owned()))]);

        dispatcher.set_software_version(Some("v0.12.0-123-gabcdef".to_owned()));
        let acknowledged = dispatcher.process_line("M115", true).unwrap();
        assert_eq!(acknowledged.events, vec![DispatchEvent::Ack(Some("FIRMWARE_NAME:Klipper FIRMWARE_VERSION:v0.12.0-123-gabcdef".to_owned()))]);
        let informational = dispatcher.process_line("M115", false).unwrap();
        assert_eq!(informational.events, vec![DispatchEvent::Info("FIRMWARE_NAME:Klipper FIRMWARE_VERSION:v0.12.0-123-gabcdef".to_owned())]);
    }

    #[test]
    fn restart_commands_are_builtin_and_available_before_ready() {
        let dispatcher = GCodeDispatcher::new();
        for line in ["RESTART", "FIRMWARE_RESTART"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert!(outcome.handler_found, "{line}");
            assert_eq!(outcome.events, vec![DispatchEvent::Ack(None)]);
        }

        let commands = dispatcher.registered_commands();
        assert!(commands.contains(&"RESTART".to_owned()));
        assert!(commands.contains(&"FIRMWARE_RESTART".to_owned()));
    }

    #[test]
    fn restart_commands_cannot_be_registered_by_components() {
        let mut dispatcher = GCodeDispatcher::new();
        for name in ["RESTART", "FIRMWARE_RESTART"] {
            assert!(dispatcher.register_command(name, true, None, |_| Ok(Vec::new())).is_err());
        }
    }

    #[test]
    fn only_base_commands_are_available_before_ready() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("BASE_TEST", true, Some("Base command test"), |_| {
                Ok(vec![DispatchEvent::Info("Klipper".to_owned())])
            })
            .unwrap();
        dispatcher
            .register_command("G1", false, None, |_| Ok(Vec::new()))
            .unwrap();

        assert!(dispatcher.process_line("BASE_TEST", true).unwrap().handler_found);
        let blocked = dispatcher.process_line("G1 X1", true).unwrap();
        assert!(!blocked.handler_found);
        assert!(matches!(blocked.events.first(), Some(DispatchEvent::Error(_))));

        dispatcher.set_ready();
        assert!(dispatcher.process_line("G1 X1", true).unwrap().handler_found);
    }

    #[test]
    fn extended_commands_receive_shell_parsed_parameters() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_command("RESPOND", false, None, |command| {
                assert_eq!(command.get("MSG"), Some("hello world"));
                Ok(vec![DispatchEvent::Info("received".to_owned())])
            })
            .unwrap();

        let result = dispatcher
            .process_line("RESPOND MSG=\"hello world\"", true)
            .unwrap();
        assert!(result.handler_found);
        assert_eq!(result.events.last(), Some(&DispatchEvent::Ack(None)));
    }

    #[test]
    fn unknown_extended_commands_do_not_parse_shell_parameters() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();

        let malformed = dispatcher
            .process_line("UNKNOWN_COMMAND VALUE=\"unterminated", true)
            .unwrap();
        assert!(!malformed.handler_found);
        assert!(matches!(
            malformed.events.first(),
            Some(DispatchEvent::Info(message)) if message.contains("Unknown command")
        ));

        let not_ready = GCodeDispatcher::new();
        let blocked = not_ready
            .process_line("UNKNOWN_COMMAND VALUE=\"unterminated", true)
            .unwrap();
        assert!(!blocked.handler_found);
        assert_eq!(
            blocked.events.first(),
            Some(&DispatchEvent::Error("Printer is not ready".to_owned()))
        );
    }

    #[test]
    fn registered_extended_commands_still_reject_malformed_shell_parameters() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_command("RESPOND", false, None, |_| Ok(Vec::new()))
            .unwrap();

        let malformed = dispatcher
            .process_line("RESPOND MSG=\"unterminated", true)
            .unwrap();
        assert!(matches!(
            malformed.events.first(),
            Some(DispatchEvent::Error(message)) if message.contains("Malformed command")
        ));
    }

    #[test]
    fn handler_can_ack_with_a_payload_without_duplicate_ack() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_command("TEST_ACK", false, None, |_| {
                Ok(vec![DispatchEvent::Ack(Some("FIRMWARE_NAME:Klipper".to_owned()))])
            })
            .unwrap();

        let result = dispatcher.process_line("TEST_ACK", true).unwrap();
        assert_eq!(
            result.events,
            vec![DispatchEvent::Ack(Some("FIRMWARE_NAME:Klipper".to_owned()))]
        );
    }


    #[test]
    fn free_form_m117_m118_and_m23_commands_dispatch_to_registered_handlers() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();

        for name in ["M117", "M118", "M23"] {
            dispatcher
                .register_command(name, false, None, move |command| {
                    assert_eq!(command.command(), name);
                    let raw = command.raw_parameters();
                    assert!(!raw.is_empty());
                    Ok(vec![DispatchEvent::Info(raw.to_owned())])
                })
                .unwrap();
        }

        for (line, expected) in [
            ("M117 Hello World!", "Hello World!"),
            ("M118 X:10 Y:20", "X:10 Y:20"),
            ("M23 /gcodes/test file.gcode", "/gcodes/test file.gcode"),
        ] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert!(outcome.handler_found, "{line}");
            assert_eq!(
                outcome.events,
                vec![
                    DispatchEvent::Info(expected.to_owned()),
                    DispatchEvent::Ack(None),
                ],
                "{line}"
            );
        }
    }

    #[test]
    fn free_form_special_commands_without_registered_handlers_remain_unknown() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();

        let outcome = dispatcher.process_line("M117 Hello", true).unwrap();
        assert!(!outcome.handler_found);
        assert!(matches!(
            outcome.events.first(),
            Some(DispatchEvent::Info(message)) if message.contains("Unknown command")
        ));
    }

    #[test]
    fn unconfigured_heater_and_fan_off_commands_are_silently_accepted() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();

        for line in ["M104", "M104 S0", "M140 S0", "M107", "M106 S0"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert!(
                outcome.events == vec![DispatchEvent::Ack(None)],
                "{line} should be silently accepted, got {:?}",
                outcome.events
            );
        }
    }

    #[test]
    fn heater_and_fan_commands_follow_legacy_letter_tokenization() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();

        // The legacy G-code parser treats consecutive letters as parameter
        // names. Thus "SNaN" and "Sinf" do not produce an S value: they
        // become SNAN/SINF parameters and the default S value is zero/one.
        // This is the same behavior as Klipper's args_r split.
        for line in ["M104 SNaN", "M140 Sinf"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert_eq!(
                outcome.events,
                vec![DispatchEvent::Ack(None)],
                "{line} should retain legacy parameter tokenization"
            );
        }

        let outcome = dispatcher.process_line("M106 SNaN", true).unwrap();
        assert!(
            matches!(outcome.events.first(), Some(DispatchEvent::Info(message))
                if message.contains("Unknown command")),
            "M106 defaults S to 1.0 when no S parameter is parsed, got {:?}",
            outcome.events
        );
    }

    #[test]
    fn file_input_silently_ignores_unconfigured_fan_commands() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher.set_file_input(true);

        for line in ["M106", "M106 S1", "M106 S255"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert_eq!(
                outcome.events,
                vec![DispatchEvent::Ack(None)],
                "{line} should be silently accepted in file-input mode"
            );
        }

        let malformed = dispatcher.process_line("M106 S=bad", true).unwrap();
        assert!(
            matches!(malformed.events.first(), Some(DispatchEvent::Error(_))),
            "file-input mode must still parse and reject an invalid fan speed"
        );

        dispatcher.set_file_input(false);
        let outcome = dispatcher.process_line("M106 S1", true).unwrap();
        assert!(matches!(
            outcome.events.first(),
            Some(DispatchEvent::Info(message)) if message.contains("Unknown command")
        ));
    }

    #[test]
    fn unconfigured_heater_and_fan_on_commands_remain_unknown() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();

        for line in ["M104 S200", "M140 S60", "M106", "M106 S1"] {
            let outcome = dispatcher.process_line(line, true).unwrap();
            assert!(
                matches!(outcome.events.first(), Some(DispatchEvent::Info(message))
                    if message.contains("Unknown command")),
                "{line} should remain unknown, got {:?}",
                outcome.events
            );
        }
    }

    #[test]
    fn pre_ready_temperature_query_only_acks_when_ack_is_requested() {
        let dispatcher = GCodeDispatcher::new();
        let interactive = dispatcher.process_line("M105", true).unwrap();
        assert_eq!(
            interactive.events,
            vec![DispatchEvent::Ack(Some("T:0".to_owned()))]
        );

        let script = dispatcher.process_line("M105", false).unwrap();
        assert!(script.events.is_empty());
        assert!(!script.acknowledged);
    }

    #[test]
    fn rejects_invalid_and_duplicate_registration_names() {
        let mut dispatcher = GCodeDispatcher::new();
        assert!(dispatcher
            .register_command("bad_name", false, None, |_| Ok(Vec::new()))
            .is_err());
        dispatcher
            .register_command("TEST_DUPLICATE", true, None, |_| Ok(Vec::new()))
            .unwrap();
        assert!(dispatcher
            .register_command("TEST_DUPLICATE", false, None, |_| Ok(Vec::new()))
            .is_err());
    }

    #[test]
    fn script_dispatch_does_not_emit_automatic_ack() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_command("G1", false, None, |_| {
                Ok(vec![DispatchEvent::Info("move queued".to_owned())])
            })
            .unwrap();

        let result = dispatcher.process_line("G1 X10", false).unwrap();
        assert_eq!(result.events, vec![DispatchEvent::Info("move queued".to_owned())]);
        assert!(!result.acknowledged);
    }


    #[test]
    fn script_processes_each_nonempty_line_in_order_without_ack() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_command("G1", false, None, |command| {
                Ok(vec![DispatchEvent::Info(command.commandline().to_owned())])
            })
            .unwrap();
        dispatcher
            .register_command("M400", false, None, |command| {
                Ok(vec![DispatchEvent::Info(command.commandline().to_owned())])
            })
            .unwrap();

        let results = dispatcher.process_script("G1 X1\n\nM400 ; wait\n");
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].command, "G1");
        assert_eq!(results[1].command, "M400");
        assert!(results.iter().all(|result| !result.acknowledged));
    }


    #[test]
    fn script_stops_after_the_first_command_error() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));

        dispatcher.register_command("FAIL", false, None, |_| {
            Err(GCodeError::MalformedCommand {
                line: "FAIL".to_owned(),
            })
        }).unwrap();

        let observed = calls.clone();
        dispatcher.register_command("AFTER", false, None, move |_| {
            observed.lock().unwrap().push("AFTER".to_owned());
            Ok(Vec::new())
        }).unwrap();

        let outcomes = dispatcher.process_script("FAIL\nAFTER");
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].command, "FAIL");
        assert!(matches!(outcomes[0].events.first(), Some(DispatchEvent::Error(_))));
        assert!(calls.lock().unwrap().is_empty());
    }

    #[test]
    fn panicking_command_handler_becomes_error_event_and_dispatcher_recovers() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_command("PANIC_NOW", false, None, |_| {
                panic!("handler panic");
            })
            .unwrap();
        dispatcher
            .register_command("AFTER_PANIC", false, None, |_| {
                Ok(vec![DispatchEvent::Info("still alive".to_owned())])
            })
            .unwrap();

        let panicked = dispatcher.process_line("PANIC_NOW", true).unwrap();
        assert!(matches!(
            panicked.events.as_slice(),
            [DispatchEvent::Error(message), DispatchEvent::Ack(None)]
                if message.contains("panicked")
        ));
        assert!(panicked.handler_found);
        assert!(panicked.acknowledged);

        let recovered = dispatcher.process_line("AFTER_PANIC", true).unwrap();
        assert_eq!(
            recovered.events,
            vec![
                DispatchEvent::Info("still alive".to_owned()),
                DispatchEvent::Ack(None),
            ]
        );
    }

    #[test]
    fn panicking_mux_handler_becomes_error_event() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("panic"), None, |_| {
                panic!("mux handler panic");
            })
            .unwrap();

        let result = dispatcher
            .process_line("SET_MODE MODE=panic", true)
            .unwrap();
        assert!(matches!(
            result.events.as_slice(),
            [DispatchEvent::Error(message), DispatchEvent::Ack(None)]
                if message.contains("panicked")
        ));
    }

    #[test]
    fn mux_dispatch_selects_registered_value_handlers() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(vec![DispatchEvent::Info("quiet mode".to_owned())])
            })
            .unwrap();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("fast"), None, |_| {
                Ok(vec![DispatchEvent::Info("fast mode".to_owned())])
            })
            .unwrap();

        let result = dispatcher
            .process_line("SET_MODE MODE=fast", true)
            .unwrap();
        assert_eq!(result.events[0], DispatchEvent::Info("fast mode".to_owned()));
        assert!(result.handler_found);
    }

    #[test]
    fn mux_dispatch_supports_default_and_reports_invalid_values() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", None, None, |_| {
                Ok(vec![DispatchEvent::Info("default mode".to_owned())])
            })
            .unwrap();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(vec![DispatchEvent::Info("quiet mode".to_owned())])
            })
            .unwrap();

        let default = dispatcher.process_line("SET_MODE", true).unwrap();
        assert_eq!(default.events[0], DispatchEvent::Info("default mode".to_owned()));

        let invalid = dispatcher
            .process_line("SET_MODE MODE=qui", true)
            .unwrap();
        assert!(matches!(invalid.events.first(), Some(DispatchEvent::Error(message)) if message.contains("Did you mean 'quiet'?")));
    }


    #[test]
    fn mux_invalid_value_diagnostics_follow_registration_order() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        for value in ["zeta", "fast", "faster", "alpha"] {
            dispatcher
                .register_mux_command("SET_MODE", "MODE", Some(value), None, |_| {
                    Ok(Vec::new())
                })
                .unwrap();
        }

        // Klipper keeps the last matching suggestion in registration order.
        let suggestion = dispatcher
            .process_line("SET_MODE MODE=fas", true)
            .unwrap();
        assert!(matches!(
            suggestion.events.first(),
            Some(DispatchEvent::Error(message))
                if message.contains("Did you mean 'faster'?")
        ));

        let options = dispatcher
            .process_line("SET_MODE MODE=unknown", true)
            .unwrap();
        assert!(matches!(
            options.events.first(),
            Some(DispatchEvent::Error(message))
                if message.contains("Options: 'zeta', 'fast', 'faster', 'alpha'")
        ));
    }

    #[test]
    fn mux_without_default_requires_its_key_parameter() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.set_ready();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(Vec::new())
            })
            .unwrap();

        let result = dispatcher.process_line("SET_MODE", true).unwrap();
        assert!(matches!(
            result.events.first(),
            Some(DispatchEvent::Error(message)) if message.contains("missing MODE")
        ));
    }

    #[test]
    fn mux_command_rejects_mixed_keys_and_duplicate_values() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(Vec::new())
            })
            .unwrap();
        assert!(dispatcher
            .register_mux_command("SET_MODE", "PROFILE", Some("fast"), None, |_| {
                Ok(Vec::new())
            })
            .is_err());
        assert!(dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| {
                Ok(Vec::new())
            })
            .is_err());
    }

    #[test]
    fn status_commands_follow_active_handlers_and_registered_help() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("BASE_TEST", true, Some("Base command"), |_| Ok(Vec::new()))
            .unwrap();
        dispatcher
            .register_command("READY_TEST", false, Some("Ready command"), |_| Ok(Vec::new()))
            .unwrap();
        dispatcher
            .register_command("NO_HELP", true, None, |_| Ok(Vec::new()))
            .unwrap();

        let before_ready = dispatcher.status_commands();
        assert_eq!(before_ready.get("BASE_TEST").and_then(|fields| fields.get("help")).map(String::as_str), Some("Base command"));
        assert_eq!(before_ready.get("NO_HELP"), Some(&HashMap::new()));
        assert!(!before_ready.contains_key("READY_TEST"));
        assert_eq!(
            before_ready.get("HELP").and_then(|fields| fields.get("help")).map(String::as_str),
            Some("Report the list of available extended G-Code commands")
        );
        for name in ["M110", "M112", "M115", "ECHO"] {
            assert_eq!(before_ready.get(name), Some(&HashMap::new()));
        }

        dispatcher.set_ready();
        let ready = dispatcher.status_commands();
        assert!(ready.contains_key("BASE_TEST"));
        assert!(ready.contains_key("READY_TEST"));
        assert!(ready.contains_key("NO_HELP"));

        dispatcher.set_shutdown("shutdown");
        let shutdown = dispatcher.status_commands();
        assert!(shutdown.contains_key("BASE_TEST"));
        assert!(!shutdown.contains_key("READY_TEST"));
    }

    #[test]
    fn unregistered_commands_keep_help_but_leave_status_map() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("TEMP_COMMAND", true, Some("Temporary command"), |_| Ok(Vec::new()))
            .unwrap();
        assert!(dispatcher.status_commands().contains_key("TEMP_COMMAND"));

        assert!(dispatcher.unregister_command("TEMP_COMMAND"));
        assert_eq!(
            dispatcher.command_help().get("TEMP_COMMAND").map(String::as_str),
            Some("Temporary command")
        );
        assert!(!dispatcher.status_commands().contains_key("TEMP_COMMAND"));
    }

    #[test]
    fn unregister_removes_handlers_but_preserves_registered_help() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_command("TEST_REMOVE", true, Some("Persistent help"), |_| Ok(Vec::new()))
            .unwrap();

        assert!(dispatcher.unregister_command("TEST_REMOVE"));
        assert!(!dispatcher.process_line("TEST_REMOVE", true).unwrap().handler_found);
        assert_eq!(dispatcher.command_help().get("TEST_REMOVE").map(String::as_str), Some("Persistent help"));

        // Klipper keeps the old help when a command is re-registered without
        // a new description.
        dispatcher
            .register_command("TEST_REMOVE", true, None, |_| Ok(Vec::new()))
            .unwrap();
        assert_eq!(dispatcher.command_help().get("TEST_REMOVE").map(String::as_str), Some("Persistent help"));
    }

    #[test]
    fn unregister_preserves_mux_registry_without_restoring_its_handler() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), Some("Select mode"), |_| {
                Ok(vec![DispatchEvent::Info("quiet".to_owned())])
            })
            .unwrap();

        assert!(dispatcher.unregister_command("SET_MODE"));
        assert!(!dispatcher.process_line("SET_MODE MODE=quiet", true).unwrap().handler_found);

        // Klipper sees the existing mux registry and adds the new value
        // without re-registering the removed command handler.
        dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("fast"), None, |_| {
                Ok(vec![DispatchEvent::Info("fast".to_owned())])
            })
            .unwrap();
        assert!(dispatcher
            .register_mux_command("SET_MODE", "MODE", Some("quiet"), None, |_| Ok(Vec::new()))
            .is_err());
        assert!(!dispatcher.process_line("SET_MODE MODE=fast", true).unwrap().handler_found);
        assert_eq!(dispatcher.command_help().get("SET_MODE").map(String::as_str), Some("Select mode"));
    }

    #[test]
    fn echo_status_and_help_match_klipper_builtin_commands() {
        let mut dispatcher = GCodeDispatcher::new();
        dispatcher.register_command("TEST_STATUS", false, Some("Test status command"), |_| {
            Ok(Vec::new())
        }).unwrap();

        let echo = dispatcher.process_line("ECHO hello Klipper", true).unwrap();
        assert_eq!(echo.events, vec![
            DispatchEvent::Info("ECHO hello Klipper".to_owned()),
            DispatchEvent::Ack(None),
        ]);

        let status = dispatcher.process_line("STATUS", true).unwrap();
        assert_eq!(status.events, vec![
            DispatchEvent::Error("Printer is not ready\nKlipper state: Not ready".to_owned()),
            DispatchEvent::Ack(None),
        ]);

        let help = dispatcher.process_line("HELP", true).unwrap();
        assert_eq!(help.events, vec![
            DispatchEvent::Info(
                "Printer is not ready - not all commands available.\nAvailable extended commands:\nFIRMWARE_RESTART: Restart firmware, host, and reload config\nHELP      : Report the list of available extended G-Code commands\nRESTART   : Reload config file and restart host software\nSTATUS    : Report the printer status".to_owned()
            ),
            DispatchEvent::Ack(None),
        ]);

        dispatcher.set_ready();
        let ready = dispatcher.process_line("STATUS", true).unwrap();
        assert_eq!(ready.events, vec![
            DispatchEvent::Info("Klipper state: Ready".to_owned()),
            DispatchEvent::Ack(None),
        ]);
        let ready_help = dispatcher.process_line("HELP", false).unwrap();
        assert_eq!(ready_help.events, vec![
            DispatchEvent::Info("Available extended commands:\nFIRMWARE_RESTART: Restart firmware, host, and reload config\nHELP      : Report the list of available extended G-Code commands\nRESTART   : Reload config file and restart host software\nSTATUS    : Report the printer status\nTEST_STATUS: Test status command".to_owned())
        ]);
    }

    #[test]
    fn echo_status_and_help_are_reserved_builtin_names() {
        let mut dispatcher = GCodeDispatcher::new();
        for name in ["ECHO", "STATUS", "HELP"] {
            assert!(dispatcher.register_command(name, true, None, |_| Ok(Vec::new())).is_err());
            assert!(dispatcher.registered_commands().contains(&name.to_owned()));
        }
    }

}
