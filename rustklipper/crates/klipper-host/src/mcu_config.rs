//! Host-side assembly of component-provided MCU configuration commands.
//!
//! Components allocate OIDs and append the exact Klipper command lines they
//! require. The builder preserves declaration order; pin aliases/reservations
//! are resolved before command encoding and config CRC calculation.
use std::collections::BTreeMap;

use klipper_protocol::IdentifyDictionary;
use klipper_transport::{ConfigError, McuConfigPlan, OidAllocator, PinResolver, PinResolverError};

/// Validation failures while registering a concrete MCU pin object.
#[derive(Debug, thiserror::Error)]
pub enum McuObjectConfigError {
    #[error(transparent)]
    Oid(#[from] ConfigError),
    #[error("digital output with a nonzero max_duration must start and shut down at the same value")]
    UnsafeDigitalOutDuration,
    #[error("PWM cycle_ticks must be in 1..={max}; got {actual}")]
    InvalidPwmCycle { actual: u32, max: u32 },
    #[error("PWM max_duration exceeds the MCU scheduling limit: {actual} > {max}")]
    InvalidMaxDuration { actual: u32, max: u32 },
    #[error("software PWM on_ticks {actual} exceeds cycle_ticks {cycle}")]
    InvalidPwmOnTicks { actual: u32, cycle: u32 },
    #[error("ADC sample_count must be nonzero")]
    InvalidAdcSampleCount,
    #[error("ADC sample_ticks and rest_ticks must both be nonzero")]
    InvalidAdcTiming,
    #[error("ADC bytes_per_report must be an even value in 2..=48; got {actual}")]
    InvalidAdcReportSize { actual: u8 },
    #[error("ADC minimum sample value {min} exceeds maximum {max}")]
    InvalidAdcRange { min: u16, max: u16 },
}

/// Klipper's MCU command scheduler uses signed 31-bit future clock deltas.
pub const MAX_MCU_SCHEDULE_TICKS: u32 = (1 << 31) - 1;

/// Sampling metadata retained alongside an ADC OID for runtime report decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McuAnalogInConfig {
    pub oid: u8,
    /// MCU clock ticks between consecutive samples in one report.
    pub sample_ticks: u32,
    pub sample_count: u8,
}

/// Runtime metadata for a configured PWM output. The queue identifier is
/// session-owned and is intentionally supplied separately by the MCU runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McuPwmOutConfig {
    pub oid: u8,
    pub kind: McuPwmOutKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McuPwmOutKind {
    Hardware { cycle_ticks: u32 },
    Software { cycle_ticks: u32 },
}

/// Collects one MCU's host-side configuration declarations.
///
/// This type does not infer firmware commands from generic printer config.
/// Each component must contribute the commands corresponding to its own
/// registered hardware objects.
#[derive(Debug, Clone)]
pub struct HostMcuConfigBuilder {
    oids: OidAllocator,
    pins: PinResolver,
    config_lines: Vec<String>,
    restart_lines: Vec<String>,
    init_lines: Vec<String>,
    analog_inputs: BTreeMap<String, McuAnalogInConfig>,
    pwm_outputs: BTreeMap<String, McuPwmOutConfig>,
}

impl Default for HostMcuConfigBuilder {
    fn default() -> Self {
        Self::new(true)
    }
}

impl HostMcuConfigBuilder {
    /// Create a builder. Alias validation should normally remain enabled.
    pub fn new(validate_pin_aliases: bool) -> Self {
        Self {
            oids: OidAllocator::new(),
            pins: PinResolver::new(validate_pin_aliases),
            config_lines: Vec::new(),
            restart_lines: Vec::new(),
            init_lines: Vec::new(),
            analog_inputs: BTreeMap::new(),
            pwm_outputs: BTreeMap::new(),
        }
    }

    /// Allocate a stable one-byte firmware OID for a named host object.
    pub fn allocate_oid(&mut self, name: impl Into<String>) -> Result<u8, ConfigError> {
        self.oids.allocate_named(name)
    }

    pub fn oid(&self, name: &str) -> Option<u8> {
        self.oids.get(name)
    }

    /// Return the ADC sampling metadata associated with a named OID.
    pub fn analog_in_config(&self, name: &str) -> Option<McuAnalogInConfig> {
        self.analog_inputs.get(name).copied()
    }

    /// Return the PWM mode and cycle metadata for a named output object.
    pub fn pwm_out_config(&self, name: &str) -> Option<McuPwmOutConfig> {
        self.pwm_outputs.get(name).copied()
    }

    /// Release a named OID owned by a component being unloaded.
    pub fn release_oid(&mut self, name: &str) -> bool {
        self.oids.release_named(name)
    }

    pub fn oid_count(&self) -> u8 {
        self.oids.count()
    }

    /// Remove declarations introduced after a component-registration snapshot.
    ///
    /// Existing OID numbers are never renumbered. Command removal uses a
    /// multiset difference so duplicate command text contributed by another
    /// component remains present.
    pub fn rollback_contributions_since(&mut self, baseline: &Self) {
        self.oids.release_allocations_since(&baseline.oids);
        self.pins.rollback_declarations_since(&baseline.pins);

        fn remove_added(current: &mut Vec<String>, baseline: &[String]) {
            let mut retained = vec![false; baseline.len()];
            current.retain(|line| {
                if let Some(index) = baseline.iter().enumerate()
                    .find_map(|(index, original)| {
                        (!retained[index] && original == line).then_some(index)
                    })
                {
                    retained[index] = true;
                    true
                } else {
                    false
                }
            });
        }

        remove_added(&mut self.config_lines, &baseline.config_lines);
        remove_added(&mut self.restart_lines, &baseline.restart_lines);
        remove_added(&mut self.init_lines, &baseline.init_lines);
        self.analog_inputs.retain(|name, _| baseline.analog_inputs.contains_key(name));
        self.pwm_outputs.retain(|name, _| baseline.pwm_outputs.contains_key(name));
    }

    /// Remove only the declarations added between `baseline` and `after`.
    /// This differs from rollback: later components may have contributed to
    /// the same shared builder after this component was loaded.
    pub fn remove_contributions_between(
        &mut self,
        baseline: &Self,
        after: &Self,
    ) {
        for name in after.oids.names().keys() {
            if !baseline.oids.names().contains_key(name) {
                self.oids.release_named(name);
            }
        }
        self.pins.remove_declarations_between(&baseline.pins, &after.pins);

        fn remove_delta(current: &mut Vec<String>, baseline: &[String], after: &[String]) {
            let mut baseline_used = vec![false; baseline.len()];
            let mut delta = Vec::new();
            for line in after {
                if let Some(index) = baseline.iter().enumerate().find_map(|(index, original)| {
                    (!baseline_used[index] && original == line).then_some(index)
                }) {
                    baseline_used[index] = true;
                } else {
                    delta.push(line.clone());
                }
            }
            for line in delta {
                if let Some(index) = current.iter().position(|candidate| candidate == &line) {
                    current.remove(index);
                }
            }
        }

        remove_delta(&mut self.config_lines, &baseline.config_lines, &after.config_lines);
        remove_delta(&mut self.restart_lines, &baseline.restart_lines, &after.restart_lines);
        remove_delta(&mut self.init_lines, &baseline.init_lines, &after.init_lines);
        self.analog_inputs.retain(|name, _| {
            baseline.analog_inputs.contains_key(name) || !after.analog_inputs.contains_key(name)
        });
        self.pwm_outputs.retain(|name, _| {
            baseline.pwm_outputs.contains_key(name) || !after.pwm_outputs.contains_key(name)
        });
    }

    pub fn is_empty(&self) -> bool {
        self.oids.count() == 0
            && self.pins.aliases().is_empty()
            && self.pins.reserved().is_empty()
            && self.config_lines.is_empty()
            && self.restart_lines.is_empty()
            && self.init_lines.is_empty()
            && self.analog_inputs.is_empty()
            && self.pwm_outputs.is_empty()
    }

    pub fn alias_pin(
        &mut self,
        alias: impl Into<String>,
        physical_pin: impl Into<String>,
    ) -> Result<(), PinResolverError> {
        self.pins.alias_pin(alias, physical_pin)
    }

    pub fn reserve_pin(
        &mut self,
        pin: impl Into<String>,
        owner: impl Into<String>,
    ) -> Result<(), PinResolverError> {
        self.pins.reserve_pin(pin, owner)
    }

    /// Register a firmware-backed digital output using Klipper's
    /// config_digital_out/update_digital_out command lifecycle.
    /// A nonzero max_duration is only safe when startup and shutdown values match.
    pub fn add_digital_out(
        &mut self,
        name: impl Into<String>,
        pin: impl Into<String>,
        start_value: bool,
        shutdown_value: bool,
        max_duration_ticks: u32,
    ) -> Result<u8, McuObjectConfigError> {
        if max_duration_ticks > MAX_MCU_SCHEDULE_TICKS {
            return Err(McuObjectConfigError::InvalidMaxDuration { actual: max_duration_ticks, max: MAX_MCU_SCHEDULE_TICKS });
        }
        if max_duration_ticks != 0 && start_value != shutdown_value {
            return Err(McuObjectConfigError::UnsafeDigitalOutDuration);
        }
        let oid = self.allocate_oid(name).map_err(McuObjectConfigError::Oid)?;
        let pin = pin.into();
        self.add_config_command(format!(
            "config_digital_out oid={oid} pin={pin} value={} default_value={} max_duration={max_duration_ticks}",
            u8::from(start_value), u8::from(shutdown_value),
        ));
        self.add_restart_command(format!("update_digital_out oid={oid} value={}", u8::from(start_value)));
        Ok(oid)
    }

    /// Register a periodically sampled MCU ADC input. Thresholds are raw
    /// accumulated ADC values (the firmware compares the sum of each sample
    /// batch), and bytes_per_report is the firmware's packed report buffer size.
    pub fn add_analog_in(
        &mut self,
        name: impl Into<String>,
        pin: impl Into<String>,
        initial_clock: u32,
        sample_ticks: u32,
        sample_count: u8,
        rest_ticks: u32,
        bytes_per_report: u8,
        min_value: u16,
        max_value: u16,
        range_check_count: u8,
    ) -> Result<u8, McuObjectConfigError> {
        if sample_count == 0 {
            return Err(McuObjectConfigError::InvalidAdcSampleCount);
        }
        if sample_ticks == 0 || rest_ticks == 0 {
            return Err(McuObjectConfigError::InvalidAdcTiming);
        }
        if !(2..=48).contains(&bytes_per_report) || bytes_per_report % 2 != 0 {
            return Err(McuObjectConfigError::InvalidAdcReportSize { actual: bytes_per_report });
        }
        if min_value > max_value {
            return Err(McuObjectConfigError::InvalidAdcRange { min: min_value, max: max_value });
        }
        let name = name.into();
        let oid = self.allocate_oid(name.clone()).map_err(McuObjectConfigError::Oid)?;
        self.analog_inputs.insert(name, McuAnalogInConfig {
            oid,
            sample_ticks,
            sample_count,
        });
        let pin = pin.into();
        self.add_config_command(format!("config_analog_in oid={oid} pin={pin}"));
        self.add_init_command(format!(
            "query_analog_in oid={oid} clock={initial_clock} sample_ticks={sample_ticks} sample_count={sample_count} rest_ticks={rest_ticks} bytes_per_report={bytes_per_report} min_value={min_value} max_value={max_value} range_check_count={range_check_count}"
        ));
        Ok(oid)
    }

    /// Register software PWM using the firmware's digital-output timer.
    /// The initial queued pulse is sent as an init command, while the pin
    /// configuration and PWM cycle are included in the config CRC.
    pub fn add_software_pwm_out(
        &mut self,
        name: impl Into<String>,
        pin: impl Into<String>,
        cycle_ticks: u32,
        start_on_ticks: u32,
        shutdown_value: bool,
        max_duration_ticks: u32,
        initial_clock: u32,
    ) -> Result<u8, McuObjectConfigError> {
        if cycle_ticks == 0 || cycle_ticks > MAX_MCU_SCHEDULE_TICKS {
            return Err(McuObjectConfigError::InvalidPwmCycle { actual: cycle_ticks, max: MAX_MCU_SCHEDULE_TICKS });
        }
        if start_on_ticks > cycle_ticks {
            return Err(McuObjectConfigError::InvalidPwmOnTicks { actual: start_on_ticks, cycle: cycle_ticks });
        }
        if max_duration_ticks > MAX_MCU_SCHEDULE_TICKS {
            return Err(McuObjectConfigError::InvalidMaxDuration { actual: max_duration_ticks, max: MAX_MCU_SCHEDULE_TICKS });
        }
        let start_value = start_on_ticks >= cycle_ticks;
        if max_duration_ticks != 0 && start_value != shutdown_value {
            return Err(McuObjectConfigError::UnsafeDigitalOutDuration);
        }
        let name = name.into();
        let oid = self.allocate_oid(name.clone()).map_err(McuObjectConfigError::Oid)?;
        self.pwm_outputs.insert(name, McuPwmOutConfig {
            oid,
            kind: McuPwmOutKind::Software { cycle_ticks },
        });
        let pin = pin.into();
        self.add_config_command(format!(
            "config_digital_out oid={oid} pin={pin} value={} default_value={} max_duration={max_duration_ticks}",
            u8::from(start_value), u8::from(shutdown_value),
        ));
        self.add_config_command(format!("set_digital_out_pwm_cycle oid={oid} cycle_ticks={cycle_ticks}"));
        self.add_init_command(format!("queue_digital_out oid={oid} clock={initial_clock} on_ticks={start_on_ticks}"));
        Ok(oid)
    }

    /// Register a hardware PWM output. Values are expressed in the MCU's
    /// PWM_MAX domain; restart_clock seeds the scheduled output queue.
    pub fn add_hardware_pwm_out(
        &mut self,
        name: impl Into<String>,
        pin: impl Into<String>,
        cycle_ticks: u32,
        start_value: u8,
        shutdown_value: u8,
        max_duration_ticks: u32,
        restart_clock: u32,
    ) -> Result<u8, McuObjectConfigError> {
        if cycle_ticks == 0 || cycle_ticks > MAX_MCU_SCHEDULE_TICKS {
            return Err(McuObjectConfigError::InvalidPwmCycle { actual: cycle_ticks, max: MAX_MCU_SCHEDULE_TICKS });
        }
        if max_duration_ticks > MAX_MCU_SCHEDULE_TICKS {
            return Err(McuObjectConfigError::InvalidMaxDuration { actual: max_duration_ticks, max: MAX_MCU_SCHEDULE_TICKS });
        }
        if max_duration_ticks != 0 && start_value != shutdown_value {
            return Err(McuObjectConfigError::UnsafeDigitalOutDuration);
        }
        let name = name.into();
        let oid = self.allocate_oid(name.clone()).map_err(McuObjectConfigError::Oid)?;
        self.pwm_outputs.insert(name, McuPwmOutConfig {
            oid,
            kind: McuPwmOutKind::Hardware { cycle_ticks },
        });
        let pin = pin.into();
        self.add_config_command(format!(
            "config_pwm_out oid={oid} pin={pin} cycle_ticks={cycle_ticks} value={start_value} default_value={shutdown_value} max_duration={max_duration_ticks}"
        ));
        self.add_restart_command(format!("queue_pwm_out oid={oid} clock={restart_clock} value={start_value}"));
        Ok(oid)
    }

    /// Append a command included in the config CRC and full-config sequence.
    pub fn add_config_command(&mut self, command: impl Into<String>) {
        self.config_lines.push(command.into());
    }

    /// Append a command sent when the MCU already has the matching config.
    pub fn add_restart_command(&mut self, command: impl Into<String>) {
        self.restart_lines.push(command.into());
    }

    /// Append a command sent after either full config or restart handling.
    pub fn add_init_command(&mut self, command: impl Into<String>) {
        self.init_lines.push(command.into());
    }

    pub fn config_commands(&self) -> &[String] {
        &self.config_lines
    }

    pub fn restart_commands(&self) -> &[String] {
        &self.restart_lines
    }

    pub fn init_commands(&self) -> &[String] {
        &self.init_lines
    }

    /// Resolve pins, encode the declared commands with the MCU identify
    /// dictionary, and calculate the exact Klipper config CRC.
    pub fn build(
        &self,
        dictionary: &IdentifyDictionary,
    ) -> Result<McuConfigPlan, ConfigError> {
        McuConfigPlan::from_unresolved_command_lines(
            dictionary,
            self.oids.count(),
            &self.config_lines,
            &self.restart_lines,
            &self.init_lines,
            &mut self.pins.clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dictionary() -> IdentifyDictionary {
        IdentifyDictionary::from_json(br#"{
            "enumerations": {"pin": {"PA0": 1, "PA1": 2}},
            "commands": {
                "allocate_oids count=%c": 1,
                "finalize_config crc=%u": 2,
                "config_pin oid=%c pin=%u value=%u": 3,
                "restart_pin oid=%c value=%u": 4,
                "init_pin oid=%c value=%u": 5,
                "config_digital_out oid=%c pin=%u value=%c default_value=%c max_duration=%u": 6,
                "update_digital_out oid=%c value=%c": 7,
                "config_pwm_out oid=%c pin=%u cycle_ticks=%u value=%c default_value=%c max_duration=%u": 8,
                "queue_pwm_out oid=%c clock=%u value=%hu": 9,
                "set_digital_out_pwm_cycle oid=%c cycle_ticks=%u": 10,
                "queue_digital_out oid=%c clock=%u on_ticks=%u": 11,
                "config_analog_in oid=%c pin=%u": 12,
                "query_analog_in oid=%c clock=%u sample_ticks=%u sample_count=%c rest_ticks=%u bytes_per_report=%c min_value=%hu max_value=%hu range_check_count=%c": 13
            },
            "responses": {}
        }"#).unwrap()
    }

    #[test]
    fn builder_rolls_back_only_contributions_added_after_snapshot() {
        let mut builder = HostMcuConfigBuilder::new(true);
        builder.allocate_oid("heater").unwrap();
        builder.add_config_command("config_heater oid=0");
        builder.alias_pin("HEATER", "PA0").unwrap();
        let baseline = builder.clone();

        builder.allocate_oid("fan").unwrap();
        builder.add_config_command("config_fan oid=1");
        builder.add_config_command("config_fan oid=1");
        builder.add_restart_command("restart_fan oid=1");
        builder.reserve_pin("PA1", "fan").unwrap();
        builder.alias_pin("FAN", "PA1").unwrap();

        builder.rollback_contributions_since(&baseline);

        assert_eq!(builder.oid("heater"), Some(0));
        assert_eq!(builder.oid("fan"), None);
        assert_eq!(builder.config_commands(), &["config_heater oid=0".to_owned()]);
        assert!(builder.restart_commands().is_empty());
        assert_eq!(builder.pins.aliases(), baseline.pins.aliases());
        assert_eq!(builder.pins.reserved(), baseline.pins.reserved());
    }

    #[test]
    fn removing_earlier_component_delta_preserves_later_shared_builder_contributions() {
        let baseline = HostMcuConfigBuilder::default();
        let mut after_heater = baseline.clone();
        assert_eq!(after_heater.allocate_oid("heater").unwrap(), 0);
        after_heater.add_config_command("config_heater oid=0");
        after_heater.add_restart_command("restart_heater oid=0");

        let mut current = after_heater.clone();
        assert_eq!(current.allocate_oid("fan").unwrap(), 1);
        current.add_config_command("config_fan oid=1");
        current.add_init_command("init_fan oid=1");

        current.remove_contributions_between(&baseline, &after_heater);

        assert_eq!(current.oid("heater"), None);
        assert_eq!(current.oid("fan"), Some(1));
        assert_eq!(current.oid_count(), 2);
        assert_eq!(current.config_commands(), &["config_fan oid=1".to_owned()]);
        assert!(current.restart_commands().is_empty());
        assert_eq!(current.init_commands(), &["init_fan oid=1".to_owned()]);
    }

    #[test]
    fn builder_can_release_and_reallocate_component_oid() {
        let mut builder = HostMcuConfigBuilder::new(true);
        assert_eq!(builder.allocate_oid("heater").unwrap(), 0);
        assert_eq!(builder.allocate_oid("fan").unwrap(), 1);
        assert!(builder.release_oid("heater"));
        assert_eq!(builder.allocate_oid("heater").unwrap(), 0);
        assert_eq!(builder.oid("fan"), Some(1));
        assert_eq!(builder.oid_count(), 2);
    }

    #[test]
    fn digital_output_emits_klipper_config_and_restart_commands() {
        let mut builder = HostMcuConfigBuilder::new(true);
        let oid = builder.add_digital_out("heater_fan", "PA1", false, false, 250_000).unwrap();
        assert_eq!(oid, 0);
        assert_eq!(builder.oid("heater_fan"), Some(0));
        assert_eq!(builder.config_commands(), &["config_digital_out oid=0 pin=PA1 value=0 default_value=0 max_duration=250000".to_owned()]);
        assert_eq!(builder.restart_commands(), &["update_digital_out oid=0 value=0".to_owned()]);
        assert!(builder.init_commands().is_empty());
        builder.build(&dictionary()).unwrap();
    }

    #[test]
    fn hardware_pwm_emits_config_and_restart_queue_seed() {
        let mut builder = HostMcuConfigBuilder::new(true);
        let oid = builder.add_hardware_pwm_out("part_cooling_fan", "PA0", 10_000, 128, 0, 0, 42_000).unwrap();
        assert_eq!(oid, 0);
        assert_eq!(builder.config_commands(), &["config_pwm_out oid=0 pin=PA0 cycle_ticks=10000 value=128 default_value=0 max_duration=0".to_owned()]);
        assert_eq!(builder.restart_commands(), &["queue_pwm_out oid=0 clock=42000 value=128".to_owned()]);
        builder.build(&dictionary()).unwrap();
    }

    #[test]
    fn software_pwm_emits_config_and_init_queue_command() {
        let mut builder = HostMcuConfigBuilder::new(true);
        let oid = builder.add_software_pwm_out("status_led", "PA1", 20_000, 5_000, false, 0, 80_000).unwrap();
        assert_eq!(oid, 0);
        assert_eq!(builder.config_commands(), &[
            "config_digital_out oid=0 pin=PA1 value=0 default_value=0 max_duration=0".to_owned(),
            "set_digital_out_pwm_cycle oid=0 cycle_ticks=20000".to_owned(),
        ]);
        assert!(builder.restart_commands().is_empty());
        assert_eq!(builder.init_commands(), &["queue_digital_out oid=0 clock=80000 on_ticks=5000".to_owned()]);
        builder.build(&dictionary()).unwrap();
    }

    #[test]
    fn pwm_runtime_metadata_tracks_hardware_and_software_output_modes() {
        let mut builder = HostMcuConfigBuilder::default();
        let hardware_oid = builder.add_hardware_pwm_out(
            "hotend_pwm", "PA0", 400, 0, 0, 0, 0,
        ).unwrap();
        let software_oid = builder.add_software_pwm_out(
            "bed_pwm", "PA1", 800, 0, false, 0, 0,
        ).unwrap();

        assert_eq!(
            builder.pwm_out_config("hotend_pwm"),
            Some(McuPwmOutConfig {
                oid: hardware_oid,
                kind: McuPwmOutKind::Hardware { cycle_ticks: 400 },
            }),
        );
        assert_eq!(
            builder.pwm_out_config("bed_pwm"),
            Some(McuPwmOutConfig {
                oid: software_oid,
                kind: McuPwmOutKind::Software { cycle_ticks: 800 },
            }),
        );
        assert_eq!(builder.pwm_out_config("unknown"), None);
    }

    #[test]
    fn software_pwm_rejects_invalid_pulse_and_unsafe_watchdog_values_transactionally() {
        let mut builder = HostMcuConfigBuilder::new(true);
        assert!(matches!(builder.add_software_pwm_out("bad_pulse", "PA0", 100, 101, false, 0, 0), Err(McuObjectConfigError::InvalidPwmOnTicks { .. })));
        assert!(matches!(builder.add_software_pwm_out("unsafe", "PA0", 100, 25, true, 1, 0), Err(McuObjectConfigError::UnsafeDigitalOutDuration)));
        assert_eq!(builder.oid_count(), 0);
        assert!(builder.config_commands().is_empty());
        assert!(builder.init_commands().is_empty());
    }

    #[test]
    fn analog_input_emits_config_and_periodic_query_init() {
        let mut builder = HostMcuConfigBuilder::new(true);
        let oid = builder.add_analog_in("temperature_sensor", "PA0", 12_000, 100, 8, 10_000, 48, 0, 4_080, 5).unwrap();
        assert_eq!(oid, 0);
        assert_eq!(builder.config_commands(), &["config_analog_in oid=0 pin=PA0".to_owned()]);
        assert!(builder.restart_commands().is_empty());
        assert_eq!(builder.init_commands(), &[
            "query_analog_in oid=0 clock=12000 sample_ticks=100 sample_count=8 rest_ticks=10000 bytes_per_report=48 min_value=0 max_value=4080 range_check_count=5".to_owned()
        ]);
        builder.build(&dictionary()).unwrap();
    }

    #[test]
    fn analog_input_sampling_metadata_tracks_oid_and_is_removed_with_component_delta() {
        let baseline = HostMcuConfigBuilder::default();
        let mut after = baseline.clone();
        let oid = after.add_analog_in(
            "temperature_sensor", "PA0", 12_000, 100, 8, 10_000, 48, 0, 4_080, 5,
        ).unwrap();
        assert_eq!(after.analog_in_config("temperature_sensor"), Some(McuAnalogInConfig {
            oid, sample_ticks: 100, sample_count: 8,
        }));
        let mut current = after.clone();
        current.add_digital_out("fan", "PA1", false, false, 0).unwrap();
        current.remove_contributions_between(&baseline, &after);
        assert_eq!(current.analog_in_config("temperature_sensor"), None);
        assert_eq!(current.oid("temperature_sensor"), None);
        assert_eq!(current.oid("fan"), Some(1));
    }

    #[test]
    fn pwm_runtime_metadata_is_removed_with_component_contributions() {
        let baseline = HostMcuConfigBuilder::default();
        let mut after = baseline.clone();
        after.add_hardware_pwm_out("heater", "PA0", 400, 0, 0, 0, 0).unwrap();
        let mut current = after.clone();
        current.add_software_pwm_out("fan", "PA1", 800, 0, false, 0, 0).unwrap();

        current.remove_contributions_between(&baseline, &after);
        assert_eq!(current.pwm_out_config("heater"), None);
        assert_eq!(
            current.pwm_out_config("fan"),
            Some(McuPwmOutConfig {
                oid: 1,
                kind: McuPwmOutKind::Software { cycle_ticks: 800 },
            }),
        );
    }

    #[test]
    fn analog_input_rejects_invalid_batch_parameters_without_allocating_oid() {
        let mut builder = HostMcuConfigBuilder::new(true);
        assert!(matches!(builder.add_analog_in("zero_samples", "PA0", 0, 1, 0, 1, 2, 0, 10, 1), Err(McuObjectConfigError::InvalidAdcSampleCount)));
        assert!(matches!(builder.add_analog_in("zero_timing", "PA0", 0, 0, 1, 1, 2, 0, 10, 1), Err(McuObjectConfigError::InvalidAdcTiming)));
        assert!(matches!(builder.add_analog_in("bad_report", "PA0", 0, 1, 1, 1, 49, 0, 10, 1), Err(McuObjectConfigError::InvalidAdcReportSize { .. })));
        assert!(matches!(builder.add_analog_in("bad_range", "PA0", 0, 1, 1, 1, 2, 11, 10, 1), Err(McuObjectConfigError::InvalidAdcRange { .. })));
        assert_eq!(builder.oid_count(), 0);
        assert!(builder.config_commands().is_empty());
        assert!(builder.init_commands().is_empty());
    }

    #[test]
    fn invalid_pin_output_parameters_do_not_consume_oids_or_append_commands() {
        let mut builder = HostMcuConfigBuilder::new(true);
        assert!(matches!(builder.add_digital_out("unsafe", "PA0", true, false, 1), Err(McuObjectConfigError::UnsafeDigitalOutDuration)));
        assert!(matches!(builder.add_hardware_pwm_out("bad_pwm", "PA0", 0, 0, 0, 0, 0), Err(McuObjectConfigError::InvalidPwmCycle { actual: 0, .. })));
        assert_eq!(builder.oid_count(), 0);
        assert!(builder.config_commands().is_empty());
        assert!(builder.restart_commands().is_empty());
    }

    #[test]
    fn builder_allocates_oids_and_preserves_component_command_order() {
        let mut builder = HostMcuConfigBuilder::default();
        let first = builder.allocate_oid("heater").unwrap();
        let second = builder.allocate_oid("fan").unwrap();
        assert_eq!((first, second), (0, 1));
        assert_eq!(builder.oid("heater"), Some(0));
        assert_eq!(builder.oid_count(), 2);

        builder.add_config_command(format!(
            "config_pin oid={first} pin=LED value=1"
        ));
        builder.add_config_command(format!(
            "config_pin oid={second} pin=PA0 value=0"
        ));
        builder.add_restart_command(format!("restart_pin oid={first} value=0"));
        builder.add_init_command(format!("init_pin oid={second} value=1"));

        // The builder's own resolver is configured through its public API.
        let mut builder = builder;
        builder.alias_pin("LED", "PA1").unwrap();
        let plan = builder.build(&dictionary()).unwrap();
        let expected = McuConfigPlan::from_command_lines(
            &dictionary(),
            2,
            &[
                "config_pin oid=0 pin=PA1 value=1".to_owned(),
                "config_pin oid=1 pin=PA0 value=0".to_owned(),
            ],
            &["restart_pin oid=0 value=0".to_owned()],
            &["init_pin oid=1 value=1".to_owned()],
        ).unwrap();
        assert_eq!(plan.crc(), expected.crc());
    }

    #[test]
    fn duplicate_oid_names_are_rejected_without_consuming_another_oid() {
        let mut builder = HostMcuConfigBuilder::default();
        assert_eq!(builder.allocate_oid("stepper").unwrap(), 0);
        assert!(matches!(
            builder.allocate_oid("stepper"),
            Err(ConfigError::DuplicateOidName(name)) if name == "stepper"
        ));
        assert_eq!(builder.allocate_oid("endstop").unwrap(), 1);
        assert_eq!(builder.oid_count(), 2);
    }

    #[test]
    fn reserved_pin_conflicts_are_reported_before_plan_creation() {
        let mut builder = HostMcuConfigBuilder::default();
        builder.reserve_pin("PA1", "serial").unwrap();
        builder.add_config_command("config_pin oid=0 pin=PA1 value=1");
        assert!(matches!(
            builder.build(&dictionary()),
            Err(ConfigError::Pin(PinResolverError::ReservedPin { .. }))
        ));
    }
}
