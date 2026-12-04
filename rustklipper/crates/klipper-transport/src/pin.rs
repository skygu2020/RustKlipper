//! MCU pin aliases and command-line pin resolution, matching Klipper pins.py.
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PinResolverError {
    #[error("pin {pin} is reserved for {owner}; cannot reserve it for {requested}")]
    ReservationConflict { pin: String, owner: String, requested: String },
    #[error("alias {alias} already maps to {existing}; cannot remap to {requested}")]
    AliasConflict { alias: String, existing: String, requested: String },
    #[error("invalid pin alias target: {0}")]
    InvalidAliasTarget(String),
    #[error("pin {pin} is an alias for {active}")]
    AliasUsedAlongsideTarget { pin: String, active: String },
    #[error("pin {pin} is reserved for {owner}")]
    ReservedPin { pin: String, owner: String },
    #[error("pin {pin} is already active as {active}; cannot reserve it")]
    PinAlreadyActive { pin: String, active: String },
}

/// Resolves board pin aliases and validates alias use in MCU config commands.
#[derive(Debug, Clone)]
pub struct PinResolver {
    validate_aliases: bool,
    reserved: BTreeMap<String, String>,
    aliases: BTreeMap<String, String>,
    active_pins: BTreeMap<String, String>,
}

impl Default for PinResolver {
    fn default() -> Self { Self::new(true) }
}

impl PinResolver {
    pub fn new(validate_aliases: bool) -> Self {
        Self {
            validate_aliases,
            reserved: BTreeMap::new(),
            aliases: BTreeMap::new(),
            active_pins: BTreeMap::new(),
        }
    }

    pub fn reserve_pin(
        &mut self,
        pin: impl Into<String>,
        reserve_name: impl Into<String>,
    ) -> Result<(), PinResolverError> {
        let requested_pin = pin.into();
        let pin = self
            .aliases
            .get(&requested_pin)
            .cloned()
            .unwrap_or(requested_pin);
        let reserve_name = reserve_name.into();
        // Reservations must use the same physical-pin key as command
        // resolution; otherwise reserving an alias would not protect its target.
        // Klipper does not permit reserving a pin after a config command has
        // already activated it. Check before mutating the reservation map.
        if let Some(active) = self.active_pins.get(&pin) {
            return Err(PinResolverError::PinAlreadyActive {
                pin,
                active: active.clone(),
            });
        }
        if let Some(existing) = self.reserved.get(&pin) {
            if existing != &reserve_name {
                return Err(PinResolverError::ReservationConflict {
                    pin, owner: existing.clone(), requested: reserve_name,
                });
            }
        }
        self.reserved.insert(pin, reserve_name);
        Ok(())
    }

    pub fn alias_pin(
        &mut self,
        alias: impl Into<String>,
        pin: impl Into<String>,
    ) -> Result<(), PinResolverError> {
        let alias = alias.into();
        let mut pin = pin.into();
        if alias.is_empty()
            || alias.chars().any(char::is_whitespace)
            || alias.chars().any(|c| matches!(c, '^' | '~' | '!' | ':'))
        {
            return Err(PinResolverError::InvalidAliasTarget(alias));
        }
        if pin.is_empty()
            || pin.chars().any(|c| matches!(c, '^' | '~' | '!' | ':'))
            || pin.chars().any(char::is_whitespace)
        {
            return Err(PinResolverError::InvalidAliasTarget(pin));
        }
        // Resolve the requested target before checking whether this alias
        // already exists. Equivalent registrations through another alias
        // must remain idempotent after alias chains have been flattened.
        if let Some(target) = self.aliases.get(&pin) {
            pin = target.clone();
        }
        if let Some(existing) = self.aliases.get(&alias) {
            if existing != &pin {
                return Err(PinResolverError::AliasConflict {
                    alias, existing: existing.clone(), requested: pin,
                });
            }
        }
        // An alias registered after its name was already activated would
        // silently change the identity of that active pin. Require aliases
        // to be established before config commands use the name.
        if let Some(active) = self.active_pins.get(&alias) {
            return Err(PinResolverError::PinAlreadyActive {
                pin: alias, active: active.clone(),
            });
        }
        // Reservations made before an alias declaration must follow the
        // alias to its physical target. Check for owner conflicts first so
        // a rejected declaration leaves both maps untouched.
        let pending_reservation = self.reserved.get(&alias).cloned();
        if let Some(owner) = pending_reservation.as_ref() {
            if let Some(existing) = self.reserved.get(&pin) {
                if existing != owner {
                    return Err(PinResolverError::ReservationConflict {
                        pin, owner: existing.clone(), requested: owner.clone(),
                    });
                }
            }
        }
        // A target that resolves back to this alias would create a cycle.
        // Reject it before changing either the alias map or its flattened peers.
        if alias == pin {
            return Err(PinResolverError::InvalidAliasTarget(pin));
        }
        self.aliases.insert(alias.clone(), pin.clone());
        for target in self.aliases.values_mut() {
            if target.as_str() == alias.as_str() { *target = pin.clone(); }
        }
        if let Some(owner) = pending_reservation {
            self.reserved.remove(&alias);
            self.reserved.entry(pin).or_insert(owner);
        }
        Ok(())
    }

    /// Rewrite pin fields preceded by a space or underscore, as Klipper's
    /// re_pin expression does (for example "pin=PA0" in a config command).
    pub fn update_command(&mut self, command: &str) -> Result<String, PinResolverError> {
        let bytes = command.as_bytes();
        let mut output = String::with_capacity(command.len());
        // A command may contain more than one pin field. Keep activation
        // changes local until every field has passed validation.
        let mut candidate_active_pins = self.active_pins.clone();
        let mut cursor = 0usize;
        let mut pos = 0usize;

        while pos + 5 <= bytes.len() {
            let has_prefix = bytes[pos] == b' ' || bytes[pos] == b'_';
            if has_prefix && bytes.get(pos + 1..pos + 5) == Some(&b"pin="[..]) {
                let name_start = pos + 5;
                let end = bytes[name_start..].iter()
                    .position(|b| *b == b' ')
                    .map_or(bytes.len(), |offset| name_start + offset);
                let name = &command[name_start..end];
                let pin_id = self.aliases.get(name).cloned().unwrap_or_else(|| name.to_owned());

                // Validate reservations before recording this pin as active.
                // A rejected command must not poison subsequent attempts with
                // an alias-vs-physical-pin conflict.
                if let Some(owner) = self.reserved.get(&pin_id) {
                    return Err(PinResolverError::ReservedPin {
                        pin: name.to_owned(), owner: owner.clone(),
                    });
                }

                if self.validate_aliases {
                    if let Some(active) = candidate_active_pins.get(&pin_id) {
                        if name != active {
                            return Err(PinResolverError::AliasUsedAlongsideTarget {
                                pin: name.to_owned(), active: active.clone(),
                            });
                        }
                    }
                }
                candidate_active_pins.entry(pin_id.clone()).or_insert_with(|| name.to_owned());

                output.push_str(&command[cursor..name_start]);
                output.push_str(&pin_id);
                cursor = end;
                pos = end;
            } else {
                pos += 1;
            }
        }
        output.push_str(&command[cursor..]);
        self.active_pins = candidate_active_pins;
        Ok(output)
    }

    /// Restore declarations that existed in `baseline` and discard declarations
    /// added or changed since it. This is used to roll back one serialized
    /// component-registration transaction without replacing the whole resolver.
    pub fn rollback_declarations_since(&mut self, baseline: &Self) {
        // Restore changed baseline aliases only while they still exist.
        // A missing baseline entry may have been deliberately removed by the
        // component that originally declared it; do not resurrect it.
        self.aliases.retain(|name, _| baseline.aliases.contains_key(name));
        for (name, target) in &baseline.aliases {
            if let Some(current) = self.aliases.get_mut(name) {
                *current = target.clone();
            }
        }

        // Alias registration can move a pre-existing reservation from its
        // symbolic name to a physical target. Restore that move only when the
        // reservation is still present under a newly introduced key; if it
        // has already been removed, preserve that removal.
        let moved_reservations: Vec<(String, String)> = baseline.reserved
            .iter()
            .filter_map(|(pin, owner)| {
                (!self.reserved.contains_key(pin)
                    && self.reserved.iter().any(|(current_pin, current_owner)| {
                        !baseline.reserved.contains_key(current_pin) && current_owner == owner
                    }))
                    .then(|| (pin.clone(), owner.clone()))
            })
            .collect();
        self.reserved.retain(|pin, _| baseline.reserved.contains_key(pin));
        for (pin, owner) in moved_reservations {
            self.reserved.insert(pin, owner);
        }
        for (pin, owner) in &baseline.reserved {
            if let Some(current) = self.reserved.get_mut(pin) {
                *current = owner.clone();
            }
        }
    }

    /// Remove declarations introduced between two serialized builder snapshots.
    /// Existing declarations that predate the contribution are left untouched.
    pub fn remove_declarations_between(&mut self, baseline: &Self, after: &Self) {
        // An alias added by a later component may have moved a reservation
        // that belonged to the baseline from its symbolic key to a physical
        // pin. Restore those moves before removing this component's additions.
        let mut restored_reservations = std::collections::BTreeSet::new();
        for (pin, owner) in &baseline.reserved {
            if self.reserved.contains_key(pin) {
                continue;
            }
            if let Some((moved_pin, _)) = after.reserved.iter().find(|(candidate, value)| {
                !baseline.reserved.contains_key(*candidate)
                    && *value == owner
                    && self.reserved.get(*candidate) == Some(*value)
            }) {
                let moved_pin = moved_pin.clone();
                self.reserved.remove(&moved_pin);
                self.reserved.insert(pin.clone(), owner.clone());
                restored_reservations.insert(moved_pin);
            }
        }

        // A later alias can move a reservation introduced by this component.
        // Resolve both the original and the current key, and remove it only
        // when the reservation owner still matches the removed contribution.
        for (pin, owner) in &after.reserved {
            if baseline.reserved.contains_key(pin) || restored_reservations.contains(pin) {
                continue;
            }
            let physical_pin = self.aliases.get(pin)
                .or_else(|| after.aliases.get(pin))
                .map(String::as_str)
                .unwrap_or(pin);
            if self.reserved.get(physical_pin) == Some(owner) {
                self.reserved.remove(physical_pin);
            } else if self.reserved.get(pin) == Some(owner) {
                self.reserved.remove(pin);
            }
        }

        let added_aliases: Vec<String> = after.aliases.keys()
            .filter(|name| !baseline.aliases.contains_key(*name))
            .cloned()
            .collect();
        for alias in added_aliases {
            self.aliases.remove(&alias);
        }
    }

    pub fn aliases(&self) -> &BTreeMap<String, String> { &self.aliases }
    pub fn reserved(&self) -> &BTreeMap<String, String> { &self.reserved }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollback_declarations_restores_baseline_without_removing_unrelated_baseline_entries() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.reserve_pin("PA2", "serial").unwrap();
        let baseline = resolver.clone();

        resolver.alias_pin("STATUS", "PA1").unwrap();
        resolver.reserve_pin("PA3", "spi").unwrap();
        resolver.rollback_declarations_since(&baseline);

        assert_eq!(resolver.aliases(), baseline.aliases());
        assert_eq!(resolver.reserved(), baseline.reserved());
    }

    #[test]
    fn rollback_declarations_restores_alias_and_reservation_values_changed_by_aliasing() {
        let mut resolver = PinResolver::new(true);
        resolver.reserve_pin("LED", "status_led").unwrap();
        let baseline = resolver.clone();

        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.rollback_declarations_since(&baseline);

        assert_eq!(resolver.aliases(), baseline.aliases());
        assert_eq!(resolver.reserved(), baseline.reserved());
    }

    #[test]
    fn rollback_does_not_resurrect_baseline_declarations_removed_by_another_owner() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.reserve_pin("PA2", "serial").unwrap();
        let baseline = resolver.clone();

        // Simulate the original owner being unloaded before this later
        // transaction is rolled back.
        resolver.aliases.remove("LED");
        resolver.reserved.remove("PA2");
        resolver.alias_pin("FAN", "PA3").unwrap();
        resolver.reserve_pin("PA4", "fan").unwrap();

        resolver.rollback_declarations_since(&baseline);

        assert!(!resolver.aliases().contains_key("LED"));
        assert!(!resolver.reserved().contains_key("PA2"));
        assert!(!resolver.aliases().contains_key("FAN"));
        assert!(!resolver.reserved().contains_key("PA4"));
    }

    #[test]
    fn removing_reservation_owner_after_later_alias_removes_moved_reservation() {
        let mut resolver = PinResolver::new(true);
        let baseline_owner = resolver.clone();
        resolver.reserve_pin("LED", "status_led").unwrap();
        let after_owner = resolver.clone();

        let baseline_alias = resolver.clone();
        resolver.alias_pin("LED", "PA1").unwrap();
        let after_alias = resolver.clone();

        resolver.remove_declarations_between(&baseline_owner, &after_owner);
        assert_eq!(resolver.aliases().get("LED").map(String::as_str), Some("PA1"));
        assert!(!resolver.reserved().contains_key("LED"));
        assert!(!resolver.reserved().contains_key("PA1"));

        // The later alias can still be unloaded independently.
        resolver.reserve_pin("PA2", "spi").unwrap();
        resolver.remove_declarations_between(&baseline_alias, &after_alias);
        assert!(!resolver.aliases().contains_key("LED"));
        assert_eq!(resolver.reserved().get("PA2").map(String::as_str), Some("spi"));
    }

    #[test]
    fn removing_later_alias_restores_earlier_symbolic_reservation() {
        let mut resolver = PinResolver::new(true);
        resolver.reserve_pin("LED", "status_led").unwrap();
        let baseline_alias = resolver.clone();

        resolver.alias_pin("LED", "PA1").unwrap();
        let after_alias = resolver.clone();

        resolver.remove_declarations_between(&baseline_alias, &after_alias);
        assert!(!resolver.aliases().contains_key("LED"));
        assert_eq!(resolver.reserved().get("LED").map(String::as_str), Some("status_led"));
        assert!(!resolver.reserved().contains_key("PA1"));
    }

    #[test]
    fn aliases_rewrite_pin_fields_and_keep_prefixes() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        assert_eq!(
            resolver.update_command("config_digital_out oid=1 pin=LED value=0").unwrap(),
            "config_digital_out oid=1 pin=PA1 value=0",
        );
        assert_eq!(
            resolver.update_command("config_spi oid=2 cs_pin=LED").unwrap(),
            "config_spi oid=2 cs_pin=PA1",
        );
    }


    #[test]
    fn pin_rewrite_matches_only_prefixed_pin_fields() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        assert_eq!(resolver.update_command("pin=LED").unwrap(), "pin=LED");
        assert_eq!(resolver.update_command("config_a pin=LED").unwrap(), "config_a pin=PA1");
        assert_eq!(resolver.update_command("config_b cs_pin=LED").unwrap(), "config_b cs_pin=PA1");
    }

    #[test]
    fn alias_and_physical_pin_cannot_both_be_active() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.update_command("config_a pin=PA1").unwrap();
        assert!(matches!(
            resolver.update_command("config_b pin=LED"),
            Err(PinResolverError::AliasUsedAlongsideTarget { .. })
        ));
    }

    #[test]
    fn active_pins_cannot_be_reserved_after_config_activation() {
        let mut resolver = PinResolver::new(true);
        resolver.update_command("config_a pin=PA1").unwrap();

        assert!(matches!(
            resolver.reserve_pin("PA1", "serial"),
            Err(PinResolverError::PinAlreadyActive {
                pin,
                active,
            }) if pin == "PA1" && active == "PA1"
        ));
        assert!(!resolver.reserved().contains_key("PA1"));
    }

    #[test]
    fn active_alias_target_cannot_be_reserved_after_alias_activation() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.update_command("config_a pin=LED").unwrap();

        assert!(matches!(
            resolver.reserve_pin("PA1", "serial"),
            Err(PinResolverError::PinAlreadyActive {
                pin,
                active,
            }) if pin == "PA1" && active == "LED"
        ));
        assert!(!resolver.reserved().contains_key("PA1"));
    }

    #[test]
    fn reserving_an_alias_reserves_its_physical_target() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();

        resolver.reserve_pin("LED", "status_led").unwrap();
        assert_eq!(resolver.reserved().get("PA1").map(String::as_str), Some("status_led"));
        assert!(!resolver.reserved().contains_key("LED"));
        assert!(matches!(
            resolver.update_command("config_a pin=LED"),
            Err(PinResolverError::ReservedPin { pin, owner })
                if pin == "LED" && owner == "status_led"
        ));
        assert!(matches!(
            resolver.reserve_pin("PA1", "spi"),
            Err(PinResolverError::ReservationConflict { pin, owner, requested })
                if pin == "PA1" && owner == "status_led" && requested == "spi"
        ));
    }

    #[test]
    fn alias_registration_moves_prior_reservation_to_physical_pin() {
        let mut resolver = PinResolver::new(true);
        resolver.reserve_pin("LED", "status_led").unwrap();

        resolver.alias_pin("LED", "PA1").unwrap();
        assert!(!resolver.reserved().contains_key("LED"));
        assert_eq!(resolver.reserved().get("PA1").map(String::as_str), Some("status_led"));
        assert!(matches!(
            resolver.update_command("config_a pin=LED"),
            Err(PinResolverError::ReservedPin { pin, owner })
                if pin == "LED" && owner == "status_led"
        ));
    }

    #[test]
    fn alias_registration_rejects_active_name_without_mutation() {
        let mut resolver = PinResolver::new(true);
        resolver.update_command("config_a pin=LED").unwrap();

        assert!(matches!(
            resolver.alias_pin("LED", "PA1"),
            Err(PinResolverError::PinAlreadyActive { pin, active })
                if pin == "LED" && active == "LED"
        ));
        assert!(!resolver.aliases().contains_key("LED"));
        assert_eq!(
            resolver.update_command("config_b pin=LED").unwrap(),
            "config_b pin=LED"
        );
    }

    #[test]
    fn alias_registration_preserves_state_on_reservation_conflict() {
        let mut resolver = PinResolver::new(true);
        resolver.reserve_pin("LED", "status_led").unwrap();
        resolver.reserve_pin("PA1", "spi").unwrap();

        assert!(matches!(
            resolver.alias_pin("LED", "PA1"),
            Err(PinResolverError::ReservationConflict { pin, owner, requested })
                if pin == "PA1" && owner == "spi" && requested == "status_led"
        ));
        assert_eq!(resolver.reserved().get("LED").map(String::as_str), Some("status_led"));
        assert_eq!(resolver.reserved().get("PA1").map(String::as_str), Some("spi"));
        assert!(!resolver.aliases().contains_key("LED"));
    }

    #[test]
    fn reserved_pins_are_rejected_after_alias_resolution() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.reserve_pin("PA1", "serial").unwrap();
        assert!(matches!(
            resolver.update_command("config_a pin=LED"),
            Err(PinResolverError::ReservedPin { .. })
        ));
        assert!(matches!(
            resolver.reserve_pin("PA1", "spi"),
            Err(PinResolverError::ReservationConflict { .. })
        ));
    }

    #[test]
    fn failed_multi_pin_command_does_not_activate_earlier_fields() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.reserve_pin("PA2", "serial").unwrap();

        assert!(matches!(
            resolver.update_command("config_a pin=LED cs_pin=PA2"),
            Err(PinResolverError::ReservedPin { .. })
        ));

        // The first field in the rejected command must not leave PA1 active.
        resolver.reserved.clear();
        assert_eq!(
            resolver.update_command("config_b pin=PA1").unwrap(),
            "config_b pin=PA1",
        );
    }

    #[test]
    fn equivalent_alias_registration_is_idempotent_after_chain_resolution() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.alias_pin("STATUS", "LED").unwrap();

        // STATUS already resolves to PA1; registering the same mapping via
        // the physical target must not be treated as a conflicting remap.
        assert!(resolver.alias_pin("STATUS", "PA1").is_ok());
        assert_eq!(resolver.aliases().get("STATUS").map(String::as_str), Some("PA1"));
    }

    #[test]
    fn alias_chains_are_flattened_and_bad_targets_rejected() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.alias_pin("STATUS", "LED").unwrap();
        assert_eq!(resolver.aliases().get("STATUS").map(String::as_str), Some("PA1"));
        assert!(matches!(
            resolver.alias_pin("BAD", "!PA1"),
            Err(PinResolverError::InvalidAliasTarget(_))
        ));
    }

    #[test]
    fn rejected_reserved_pin_does_not_activate_alias_state() {
        let mut resolver = PinResolver::new(true);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.reserve_pin("PA1", "serial").unwrap();

        assert!(matches!(
            resolver.update_command("config_a pin=LED"),
            Err(PinResolverError::ReservedPin { .. })
        ));

        // The rejected alias use must not make the physical pin appear to
        // have been activated by a prior successful command.
        resolver.reserved.clear();
        assert_eq!(
            resolver.update_command("config_b pin=PA1").unwrap(),
            "config_b pin=PA1",
        );
    }

    #[test]
    fn rejects_empty_aliases_and_alias_cycles_without_mutation() {
        let mut resolver = PinResolver::new(true);
        assert!(matches!(
            resolver.alias_pin("", "PA1"),
            Err(PinResolverError::InvalidAliasTarget(_))
        ));
        assert!(matches!(
            resolver.alias_pin("LED", ""),
            Err(PinResolverError::InvalidAliasTarget(_))
        ));

        resolver.alias_pin("LED", "STATUS").unwrap();
        assert!(matches!(
            resolver.alias_pin("STATUS", "LED"),
            Err(PinResolverError::InvalidAliasTarget(_))
        ));
        assert_eq!(resolver.aliases().get("LED").map(String::as_str), Some("STATUS"));
        assert!(!resolver.aliases().contains_key("STATUS"));
    }

    #[test]
    fn validate_aliases_can_be_disabled() {
        let mut resolver = PinResolver::new(false);
        resolver.alias_pin("LED", "PA1").unwrap();
        resolver.update_command("config_a pin=PA1").unwrap();
        assert_eq!(resolver.update_command("config_b pin=LED").unwrap(), "config_b pin=PA1");
    }
}
