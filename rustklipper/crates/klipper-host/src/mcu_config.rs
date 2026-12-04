//! Host-side assembly of component-provided MCU configuration commands.
//!
//! Components allocate OIDs and append the exact Klipper command lines they
//! require. The builder preserves declaration order; pin aliases/reservations
//! are resolved before command encoding and config CRC calculation.
use klipper_protocol::IdentifyDictionary;
use klipper_transport::{ConfigError, McuConfigPlan, OidAllocator, PinResolver, PinResolverError};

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
        }
    }

    /// Allocate a stable one-byte firmware OID for a named host object.
    pub fn allocate_oid(&mut self, name: impl Into<String>) -> Result<u8, ConfigError> {
        self.oids.allocate_named(name)
    }

    pub fn oid(&self, name: &str) -> Option<u8> {
        self.oids.get(name)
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
    }

    pub fn is_empty(&self) -> bool {
        self.oids.count() == 0
            && self.pins.aliases().is_empty()
            && self.pins.reserved().is_empty()
            && self.config_lines.is_empty()
            && self.restart_lines.is_empty()
            && self.init_lines.is_empty()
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
                "init_pin oid=%c value=%u": 5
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
