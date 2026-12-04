//! Host-side heater feedback control.
//!
//! The control algorithms operate on smoothed Celsius readings and return a
//! normalized power request. MCU scheduling and output-pin ownership remain
//! in the MCU runtime, so the algorithms are independently testable.

use thiserror::Error;
use crate::mcu::{McuRegistry, McuRegistryError};
use crate::mcu_config::{HostMcuConfigBuilder, McuPwmOutConfig, McuPwmOutKind};

/// Klipper scales configured PID gains by this value internally.
pub const PID_PARAM_BASE: f64 = 255.0;

/// Errors produced by heater configuration or feedback updates.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum HeaterError {
    #[error("heater temperature limits must be finite and min_temp < max_temp")]
    InvalidTemperatureLimits,
    #[error("heater max_power must be finite and in (0, 1]")]
    InvalidMaxPower,
    #[error("heater smoothing time must be finite and positive")]
    InvalidSmoothTime,
    #[error("heater target {target} is outside configured range {min}..={max}")]
    TargetOutOfRange { target: f64, min: f64, max: f64 },
    #[error("measured temperature {temperature} is outside configured range {min}..={max}")]
    TemperatureOutOfRange { temperature: f64, min: f64, max: f64 },
    #[error("heater temperature or timestamp is not finite")]
    InvalidReading,
    #[error("heater readings must have strictly increasing timestamps")]
    NonMonotonicReading,
    #[error("PID gains must be finite and non-negative, with Ki > 0")]
    InvalidPidGains,
    #[error("watermark max_delta must be finite and positive")]
    InvalidWatermarkDelta,
    #[error("software PWM cycle_ticks must be nonzero")]
    InvalidPwmCycleTicks,
}

/// Safety and signal-conditioning parameters shared by heater controllers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HeaterConfig {
    pub min_temp: f64,
    pub max_temp: f64,
    pub max_power: f64,
    pub smooth_time: f64,
}

impl HeaterConfig {
    pub fn validate(self) -> Result<Self, HeaterError> {
        if !self.min_temp.is_finite()
            || !self.max_temp.is_finite()
            || self.min_temp >= self.max_temp
        {
            return Err(HeaterError::InvalidTemperatureLimits);
        }
        if !self.max_power.is_finite() || self.max_power <= 0.0 || self.max_power > 1.0 {
            return Err(HeaterError::InvalidMaxPower);
        }
        if !self.smooth_time.is_finite() || self.smooth_time <= 0.0 {
            return Err(HeaterError::InvalidSmoothTime);
        }
        Ok(self)
    }

    pub fn validate_target(self, target: f64) -> Result<f64, HeaterError> {
        if !target.is_finite() || target < self.min_temp || target > self.max_temp {
            return Err(HeaterError::TargetOutOfRange {
                target,
                min: self.min_temp,
                max: self.max_temp,
            });
        }
        Ok(target)
    }
}

/// PID gains are specified in Klipper's user-facing 255-scaled units.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PidConfig {
    pub kp: f64,
    pub ki: f64,
    pub kd: f64,
}

impl PidConfig {
    fn validate(self) -> Result<Self, HeaterError> {
        if !self.kp.is_finite()
            || !self.ki.is_finite()
            || !self.kd.is_finite()
            || self.kp < 0.0
            || self.ki <= 0.0
            || self.kd < 0.0
        {
            return Err(HeaterError::InvalidPidGains);
        }
        Ok(self)
    }
}

/// Heater feedback algorithm.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum HeaterControlConfig {
    Pid(PidConfig),
    Watermark { max_delta: f64 },
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HeaterOutput {
    pub timestamp: f64,
    pub measured_temp: f64,
    pub smoothed_temp: f64,
    pub target_temp: f64,
    /// Normalized duty in [0, max_power].
    pub power: f64,
}

/// PWM transport used by one configured heater output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaterPwmKind {
    Hardware,
    Software { cycle_ticks: u32 },
}

/// Identifies the already-configured MCU output queue and heater OID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaterOutputPin {
    pub mcu: String,
    pub queue_id: u64,
    pub oid: u8,
    pub pwm: HeaterPwmKind,
}

impl HeaterOutputPin {
    /// Build a runtime output handle from the MCU builder's retained metadata.
    /// The queue ID belongs to the live serial session and must be supplied by
    /// the owner of that session; OID, PWM mode, and cycle are never guessed.
    pub fn from_config(
        mcu: impl Into<String>,
        queue_id: u64,
        config: McuPwmOutConfig,
    ) -> Self {
        let pwm = match config.kind {
            McuPwmOutKind::Hardware { .. } => HeaterPwmKind::Hardware,
            McuPwmOutKind::Software { cycle_ticks } => {
                HeaterPwmKind::Software { cycle_ticks }
            }
        };
        Self {
            mcu: mcu.into(),
            queue_id,
            oid: config.oid,
            pwm,
        }
    }

    /// Resolve a named PWM object from one MCU's configuration snapshot.
    pub fn from_builder(
        mcu: impl Into<String>,
        queue_id: u64,
        builder: &HostMcuConfigBuilder,
        object: &str,
    ) -> Option<Self> {
        let config = builder.pwm_out_config(object)?;
        Some(Self::from_config(mcu, queue_id, config))
    }
}

/// Failure while calculating or scheduling heater output.
#[derive(Debug, Error)]
pub enum HeaterRuntimeError {
    #[error(transparent)]
    Control(#[from] HeaterError),
    #[error(transparent)]
    Mcu(#[from] McuRegistryError),
    #[error("software PWM cycle_ticks must be nonzero")]
    InvalidPwmCycleTicks,
    #[error("heater status publication failed: {0}")]
    Status(#[from] crate::PrinterError),
    #[error("heater sensor fault: {source}")]
    SensorConversion(#[from] crate::temperature::TemperatureError),
    #[error("heater verification fault: {0}")]
    Verification(#[from] VerifyHeaterError),
    #[error("heater sensor fault: {source}; failed to queue safe-off output: {output_error}")]
    SensorFault {
        source: HeaterError,
        output_error: String,
    },
}

/// Configuration for Klipper's periodic heater-rise verification.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VerifyHeaterConfig {
    /// Maximum accumulated temperature deficit before shutdown.
    pub max_error: f64,
    /// Interval between verification checks, in seconds.
    pub check_gain_time: f64,
    /// Minimum rise since the previous check that proves heating progress.
    pub heating_gain: f64,
    /// Temperature distance below target at which verification is suspended.
    pub hysteresis: f64,
}

impl Default for VerifyHeaterConfig {
    fn default() -> Self {
        Self {
            max_error: 120.0,
            check_gain_time: 20.0,
            heating_gain: 2.0,
            hysteresis: 5.0,
        }
    }
}

impl VerifyHeaterConfig {
    pub fn validate(self) -> Result<Self, VerifyHeaterError> {
        if !self.max_error.is_finite() || self.max_error <= 0.0
            || !self.check_gain_time.is_finite() || self.check_gain_time <= 0.0
            || !self.heating_gain.is_finite() || self.heating_gain < 0.0
            || !self.hysteresis.is_finite() || self.hysteresis < 0.0
        {
            return Err(VerifyHeaterError::InvalidConfig);
        }
        Ok(self)
    }
}

/// Errors reported by the heater temperature-rise safety monitor.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum VerifyHeaterError {
    #[error("heater verification parameters are invalid")]
    InvalidConfig,
    #[error("heater verification received a non-finite reading or timestamp")]
    InvalidReading,
    #[error("heater verification timestamps must be strictly increasing")]
    NonMonotonicTime,
    #[error("heater failed to make sufficient progress: accumulated error {error} exceeds {max_error} (target {target}, temperature {temperature})")]
    InsufficientHeating {
        error: f64,
        max_error: f64,
        target: f64,
        temperature: f64,
    },
}

/// Periodic heater-rise safety logic. Call check() at the configured interval.
#[derive(Debug, Clone)]
pub struct VerifyHeater {
    config: VerifyHeaterConfig,
    last_check_time: Option<f64>,
    last_temperature: Option<f64>,
    goal_temperature: Option<f64>,
    accumulated_error: f64,
}

impl VerifyHeater {
    pub fn new(config: VerifyHeaterConfig) -> Result<Self, VerifyHeaterError> {
        Ok(Self {
            config: config.validate()?,
            last_check_time: None,
            last_temperature: None,
            goal_temperature: None,
            accumulated_error: 0.0,
        })
    }

    pub fn config(&self) -> VerifyHeaterConfig { self.config }
    pub fn accumulated_error(&self) -> f64 { self.accumulated_error }

    /// Run one verification tick and request printer shutdown on a failed
    /// heating-progress check. The caller should invoke this from its heater
    /// safety timer using the latest sensor reading.
    pub fn check_with_shutdown(
        &mut self,
        printer: &crate::Printer,
        eventtime: f64,
        target: f64,
        temperature: f64,
    ) -> Result<bool, VerifyHeaterError> {
        let result = self.check(eventtime, target, temperature);
        if let Err(error @ VerifyHeaterError::InsufficientHeating { .. }) = &result {
            printer.invoke_shutdown(format!("Heater verification failed: {error}"));
        }
        result
    }

    /// Reset verification history after sensor reconnect or target disable.
    pub fn reset(&mut self) {
        self.last_check_time = None;
        self.last_temperature = None;
        self.goal_temperature = None;
        self.accumulated_error = 0.0;
    }

    /// Evaluate one verification tick. Returns true when the configured
    /// check interval elapsed and a check was performed.
    pub fn check(
        &mut self,
        eventtime: f64,
        target: f64,
        temperature: f64,
    ) -> Result<bool, VerifyHeaterError> {
        if !eventtime.is_finite() || !target.is_finite() || !temperature.is_finite() {
            return Err(VerifyHeaterError::InvalidReading);
        }
        if self.last_check_time.is_some_and(|previous| eventtime <= previous) {
            return Err(VerifyHeaterError::NonMonotonicTime);
        }
        if target <= 0.0 {
            self.reset();
            return Ok(false);
        }

        if self.goal_temperature != Some(target) || self.last_check_time.is_none() {
            self.goal_temperature = Some(target);
            self.last_check_time = Some(eventtime);
            self.last_temperature = Some(temperature);
            self.accumulated_error = 0.0;
            return Ok(false);
        }

        let previous_time = self.last_check_time.expect("checked above");
        if eventtime - previous_time < self.config.check_gain_time {
            return Ok(false);
        }

        let previous_temperature = self.last_temperature.unwrap_or(temperature);
        if temperature >= target - self.config.hysteresis
            || temperature >= previous_temperature + self.config.heating_gain
        {
            self.accumulated_error = 0.0;
        } else {
            self.accumulated_error += target - temperature;
        }
        self.last_check_time = Some(eventtime);
        self.last_temperature = Some(temperature);

        if self.accumulated_error > self.config.max_error {
            return Err(VerifyHeaterError::InsufficientHeating {
                error: self.accumulated_error,
                max_error: self.config.max_error,
                target,
                temperature,
            });
        }
        Ok(true)
    }
}

/// Klipper-facing status snapshot for one heater.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HeaterStatus {
    pub temperature: Option<f64>,
    pub target: f64,
    pub power: f64,
    pub smoothed_temperature: Option<f64>,
}

impl HeaterStatus {
    /// Serialize the fields exposed by Klipper's heater status object.
    pub fn to_json(self) -> serde_json::Value {
        serde_json::json!({
            "temperature": self.temperature,
            "target": self.target,
            "power": self.power,
        })
    }
}

/// Stateful heater controller with Klipper-style temperature smoothing.
#[derive(Debug, Clone)]
pub struct HeaterController {
    config: HeaterConfig,
    control: ControlState,
    target_temp: f64,
    last_temp_time: Option<f64>,
    last_temp: Option<f64>,
    smoothed_temp: Option<f64>,
    last_power: f64,
}

#[derive(Debug, Clone)]
enum ControlState {
    Pid(PidState),
    Watermark(WatermarkState),
}

#[derive(Debug, Clone)]
struct PidState {
    kp: f64,
    ki: f64,
    kd: f64,
    prev_temp: f64,
    prev_temp_time: f64,
    prev_temp_deriv: f64,
    prev_temp_integ: f64,
}

#[derive(Debug, Clone)]
struct WatermarkState {
    max_delta: f64,
    heating: bool,
}

impl HeaterController {
    pub fn new(
        config: HeaterConfig,
        control: HeaterControlConfig,
    ) -> Result<Self, HeaterError> {
        let config = config.validate()?;
        let control = match control {
            HeaterControlConfig::Pid(gains) => {
                let gains = gains.validate()?;
                ControlState::Pid(PidState {
                    kp: gains.kp / PID_PARAM_BASE,
                    ki: gains.ki / PID_PARAM_BASE,
                    kd: gains.kd / PID_PARAM_BASE,
                    // Klipper initializes the derivative history at ambient
                    // temperature and print-time zero.
                    prev_temp: 25.0,
                    prev_temp_time: 0.0,
                    prev_temp_deriv: 0.0,
                    prev_temp_integ: 0.0,
                })
            }
            HeaterControlConfig::Watermark { max_delta } => {
                if !max_delta.is_finite() || max_delta <= 0.0 {
                    return Err(HeaterError::InvalidWatermarkDelta);
                }
                ControlState::Watermark(WatermarkState {
                    max_delta,
                    heating: false,
                })
            }
        };
        Ok(Self {
            config,
            control,
            target_temp: 0.0,
            last_temp_time: None,
            last_temp: None,
            smoothed_temp: None,
            last_power: 0.0,
        })
    }

    pub fn config(&self) -> HeaterConfig {
        self.config
    }

    pub fn target_temp(&self) -> f64 {
        self.target_temp
    }

    pub fn last_power(&self) -> f64 {
        self.last_power
    }

    pub fn last_temperature(&self) -> Option<f64> {
        self.last_temp
    }

    pub fn smoothed_temperature(&self) -> Option<f64> {
        self.smoothed_temp
    }

    /// Return a consistent snapshot for status publication.
    pub fn status(&self) -> HeaterStatus {
        HeaterStatus {
            temperature: self.last_temp,
            target: self.target_temp,
            power: self.last_power,
            smoothed_temperature: self.smoothed_temp,
        }
    }

    /// Return the Klipper-compatible public status fields.
    pub fn status_fields(&self) -> serde_json::Value {
        self.status().to_json()
    }

    /// Register this controller's initial Klipper-facing status object.
    ///
    /// Call publish_status() after subsequent target or feedback changes.
    pub fn register_status(
        &self,
        printer: &crate::Printer,
        object_name: impl Into<String>,
    ) -> Result<(), crate::PrinterError> {
        printer.register_status_object(object_name, self.status_fields())
    }

    /// Publish this controller's current status through the Printer status
    /// registry. The named status object must have been registered first.
    pub fn publish_status(
        &self,
        printer: &crate::Printer,
        object_name: &str,
    ) -> Result<(), crate::PrinterError> {
        printer.update_status_object(object_name, self.status_fields())
    }

    /// Set a target in the configured safety range. Zero is the off command
    /// and is always accepted, including when min_temp is positive.
    pub fn set_target(&mut self, target: f64) -> Result<f64, HeaterError> {
        if target == 0.0 {
            self.target_temp = 0.0;
            self.last_power = 0.0;
            return Ok(0.0);
        }
        self.target_temp = self.config.validate_target(target)?;
        // Klipper preserves PID history when the target changes; only an
        // explicit feedback reset (for example after reconnect) clears it.
        Ok(self.target_temp)
    }

    /// Process one temperature update and calculate the next heater duty.
    ///
    /// Sensor values outside the configured safety limits immediately force
    /// zero power and return an error so the caller can initiate printer
    /// shutdown. Timestamps are calibrated MCU print-time seconds (monotonic),
    /// not raw MCU timer values or wall-clock timestamps.
    pub fn update(
        &mut self,
        timestamp: f64,
        temperature: f64,
    ) -> Result<HeaterOutput, HeaterError> {
        if !timestamp.is_finite() || !temperature.is_finite() {
            return Err(HeaterError::InvalidReading);
        }
        if self.last_temp_time.is_some_and(|previous| timestamp <= previous) {
            return Err(HeaterError::NonMonotonicReading);
        }
        let previous_time = self.last_temp_time;
        let dt = previous_time.map(|previous| timestamp - previous).unwrap_or(0.0);
        let previous_smoothed = self.smoothed_temp;
        self.last_temp_time = Some(timestamp);
        self.last_temp = Some(temperature);
        if temperature < self.config.min_temp || temperature > self.config.max_temp {
            self.last_power = 0.0;
            return Err(HeaterError::TemperatureOutOfRange {
                temperature,
                min: self.config.min_temp,
                max: self.config.max_temp,
            });
        }

        let smoothed = match previous_smoothed {
            Some(previous) => {
                let adjust = (dt / self.config.smooth_time).min(1.0);
                previous + (temperature - previous) * adjust
            }
            None => temperature,
        };
        self.smoothed_temp = Some(smoothed);

        // Match Klipper's ControlPID: the proportional and integral terms
        // use the unsmoothed sensor value; derivative filtering is performed
        // independently over smooth_time. Integral state is committed only
        // when the unconstrained output is within the available power range.
        let power = match &mut self.control {
            ControlState::Pid(pid) => {
                let time_diff = timestamp - pid.prev_temp_time;
                let temp_diff = temperature - pid.prev_temp;
                let derivative = if time_diff >= self.config.smooth_time {
                    temp_diff / time_diff
                } else {
                    (pid.prev_temp_deriv * (self.config.smooth_time - time_diff)
                        + temp_diff)
                        / self.config.smooth_time
                };
                let error = self.target_temp - temperature;
                let integral = (pid.prev_temp_integ + error * time_diff)
                    .clamp(0.0, self.config.max_power / pid.ki);
                let control = pid.kp * error + pid.ki * integral - pid.kd * derivative;
                let bounded = control.clamp(0.0, self.config.max_power);

                pid.prev_temp = temperature;
                pid.prev_temp_time = timestamp;
                pid.prev_temp_deriv = derivative;
                if control == bounded {
                    pid.prev_temp_integ = integral;
                }
                if self.target_temp <= 0.0 { 0.0 } else { bounded }
            }
            ControlState::Watermark(watermark) => {
                if watermark.heating
                    && temperature >= self.target_temp + watermark.max_delta
                {
                    watermark.heating = false;
                } else if !watermark.heating
                    && temperature <= self.target_temp - watermark.max_delta
                {
                    watermark.heating = true;
                }
                if watermark.heating && self.target_temp > 0.0 {
                    self.config.max_power
                } else {
                    0.0
                }
            }
        };
        self.last_power = power;
        Ok(HeaterOutput {
            timestamp,
            measured_temp: temperature,
            smoothed_temp: smoothed,
            target_temp: self.target_temp,
            power,
        })
    }

    /// Set a target and immediately schedule a safe-off command when
    /// disabling the heater. Positive targets are applied on the next sample.
    pub fn set_target_and_queue(
        &mut self,
        target: f64,
        mcus: &McuRegistry,
        output: &HeaterOutputPin,
        clock: u32,
    ) -> Result<f64, HeaterRuntimeError> {
        let target = self.set_target(target)?;
        if target == 0.0 {
            queue_heater_power(mcus, output, clock, 0.0)?;
        }
        Ok(target)
    }

    /// Run feedback control and schedule the resulting PWM value on the MCU.
    /// Any invalid feedback sample first queues zero power; failure to queue
    /// that safety command is reported together with the original sensor fault.
    pub fn update_and_queue(
        &mut self,
        mcus: &McuRegistry,
        output: &HeaterOutputPin,
        timestamp: f64,
        temperature: f64,
        clock: u32,
    ) -> Result<HeaterOutput, HeaterRuntimeError> {
        match self.update(timestamp, temperature) {
            Ok(result) => {
                queue_heater_power(mcus, output, clock, result.power)?;
                Ok(result)
            }
            Err(error) => {
                // Any invalid feedback sample makes the controller state
                // untrustworthy. Attempt a safe-off command before surfacing
                // the original fault to the printer lifecycle.
                match queue_heater_power(mcus, output, clock, 0.0) {
                    Ok(()) => Err(HeaterRuntimeError::Control(error)),
                    Err(output_error) => Err(HeaterRuntimeError::SensorFault {
                        source: error,
                        output_error: output_error.to_string(),
                    }),
                }
            }
        }
    }

    /// Apply a target at a calibrated print time. Turning a heater off
    /// queues zero PWM immediately instead of waiting for another ADC sample.
    /// Any clock or MCU scheduling failure requests printer shutdown.
    pub fn set_target_at_print_time_with_shutdown(
        &mut self,
        printer: &crate::Printer,
        mcus: &McuRegistry,
        output: &HeaterOutputPin,
        target: f64,
        schedule_print_time: f64,
    ) -> Result<f64, HeaterRuntimeError> {
        let target = match self.config.validate_target(target).or_else(|error| {
            if target == 0.0 { Ok(0.0) } else { Err(error) }
        }) {
            Ok(target) => target,
            Err(error) => return Err(HeaterRuntimeError::Control(error)),
        };
        if target != 0.0 {
            return self.set_target(target).map_err(HeaterRuntimeError::Control);
        }
        let clock = match mcus.print_time_to_clock32(&output.mcu, schedule_print_time) {
            Ok(clock) => clock,
            Err(error) => {
                printer.invoke_shutdown(format!(
                    "Heater safe-off clock conversion failed: {error}"
                ));
                return Err(HeaterRuntimeError::Mcu(error));
            }
        };
        match self.set_target_and_queue(0.0, mcus, output, clock) {
            Ok(target) => Ok(target),
            Err(error) => {
                printer.invoke_shutdown(format!("Heater safe-off scheduling failed: {error}"));
                Err(error)
            }
        }
    }

    /// Convert a sensor sample's MCU clock into print-time seconds and
    /// schedule the resulting PWM update at an explicit Klipper print time.
    ///
    /// The caller supplies the output print time (normally from the toolhead's
    /// move-time allocator); it is deliberately not guessed from the ADC
    /// report's older sample timestamp.
    pub fn update_and_queue_at_print_time_with_shutdown(
        &mut self,
        printer: &crate::Printer,
        mcus: &McuRegistry,
        output: &HeaterOutputPin,
        sample_clock: u32,
        schedule_print_time: f64,
        temperature: f64,
    ) -> Result<HeaterOutput, HeaterRuntimeError> {
        let timestamp = match mcus.clock32_to_print_time(&output.mcu, sample_clock) {
            Ok(timestamp) => timestamp,
            Err(error) => {
                printer.invoke_shutdown(format!(
                    "Heater MCU clock conversion failed: {error}"
                ));
                return Err(HeaterRuntimeError::Mcu(error));
            }
        };
        let schedule_clock = match mcus.print_time_to_clock32(
            &output.mcu, schedule_print_time,
        ) {
            Ok(clock) => clock,
            Err(error) => {
                printer.invoke_shutdown(format!(
                    "Heater PWM schedule clock conversion failed: {error}"
                ));
                return Err(HeaterRuntimeError::Mcu(error));
            }
        };
        self.update_and_queue_with_shutdown(
            printer,
            mcus,
            output,
            timestamp,
            temperature,
            schedule_clock,
        )
    }

    /// Run heater feedback, schedule the output, and transition the printer
    /// to shutdown on any feedback or MCU scheduling failure.
    ///
    /// The safe-off PWM command is attempted before this method requests
    /// shutdown. If scheduling the normal output failed, or the first safe-off
    /// attempt failed, this method retries safe-off and records any retry error
    /// in the shutdown reason.
    pub fn update_and_queue_with_shutdown(
        &mut self,
        printer: &crate::Printer,
        mcus: &McuRegistry,
        output: &HeaterOutputPin,
        timestamp: f64,
        temperature: f64,
        clock: u32,
    ) -> Result<HeaterOutput, HeaterRuntimeError> {
        let result = self.update_and_queue(
            mcus, output, timestamp, temperature, clock,
        );
        if let Err(error) = &result {
            // update_and_queue already attempts safe-off for invalid feedback.
            // A normal-power scheduling failure has not done so, and a prior
            // safe-off failure is worth retrying before the shutdown transition.
            let safe_off_error = match error {
                HeaterRuntimeError::Control(_) => None,
                _ => queue_heater_power(mcus, output, clock, 0.0).err(),
            };
            let reason = match safe_off_error {
                Some(safe_off_error) => format!(
                    "Heater control failure: {error}; safe-off retry failed: {safe_off_error}"
                ),
                None => format!("Heater control failure: {error}"),
            };
            printer.invoke_shutdown(reason);
        }
        result
    }

    /// Reset controller history after a sensor reconnect or control-profile
    /// replacement. The requested target is intentionally retained.
    pub fn reset_feedback(&mut self) {
        self.last_temp_time = None;
        self.last_temp = None;
        self.smoothed_temp = None;
        self.last_power = 0.0;
        match &mut self.control {
            ControlState::Pid(pid) => {
                pid.prev_temp = 25.0;
                pid.prev_temp_time = 0.0;
                pid.prev_temp_deriv = 0.0;
                pid.prev_temp_integ = 0.0;
            }
            ControlState::Watermark(watermark) => watermark.heating = false,
        }
    }

}

fn queue_heater_power(
    mcus: &McuRegistry,
    output: &HeaterOutputPin,
    clock: u32,
    power: f64,
) -> Result<(), HeaterRuntimeError> {
    let power = power.clamp(0.0, 1.0);
    match output.pwm {
        HeaterPwmKind::Hardware => {
            let value = (power * f64::from(u16::MAX)).round() as u16;
            mcus.queue_hardware_pwm_out(
                &output.mcu, output.queue_id, output.oid, clock, value,
            )?;
        }
        HeaterPwmKind::Software { cycle_ticks } => {
            if cycle_ticks == 0 {
                return Err(HeaterRuntimeError::InvalidPwmCycleTicks);
            }
            let on_ticks = (power * f64::from(cycle_ticks)).round() as u32;
            mcus.queue_software_pwm_out(
                &output.mcu, output.queue_id, output.oid, clock, on_ticks,
            )?;
        }
    }
    Ok(())
}

/// Coordinated heater runtime joining sensor history, closed-loop control,
/// rise verification, and MCU PWM scheduling.
///
/// The caller supplies the output print-time for each sensor sample. This is
/// intentionally explicit: a heater must use the toolhead's move-time
/// allocator rather than guessing a scheduling lead from an ADC timestamp.
#[derive(Debug)]
pub struct HeaterRuntime {
    controller: std::sync::Mutex<HeaterController>,
    verifier: std::sync::Mutex<VerifyHeater>,
    sensor: std::sync::Arc<crate::temperature::TemperatureSensorRuntime>,
    output: HeaterOutputPin,
    status_object: std::sync::Mutex<Option<String>>,
}

impl HeaterRuntime {
    pub fn new(
        controller: HeaterController,
        verifier: VerifyHeater,
        sensor: std::sync::Arc<crate::temperature::TemperatureSensorRuntime>,
        output: HeaterOutputPin,
    ) -> Self {
        Self {
            controller: std::sync::Mutex::new(controller),
            verifier: std::sync::Mutex::new(verifier),
            sensor,
            output,
            status_object: std::sync::Mutex::new(None),
        }
    }

    pub fn sensor(&self) -> &std::sync::Arc<crate::temperature::TemperatureSensorRuntime> {
        &self.sensor
    }

    pub fn output(&self) -> &HeaterOutputPin {
        &self.output
    }

    pub fn status(&self) -> HeaterStatus {
        self.controller.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .status()
    }

    pub fn register_status(
        &self,
        printer: &crate::Printer,
        object_name: impl Into<String>,
    ) -> Result<(), crate::PrinterError> {
        let object_name = object_name.into();
        self.controller.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .register_status(printer, object_name.clone())?;
        *self.status_object.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(object_name);
        Ok(())
    }

    fn publish_registered_status(
        &self,
        printer: &crate::Printer,
    ) -> Result<(), crate::PrinterError> {
        let object_name = self.status_object.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(object_name) = object_name {
            self.controller.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .publish_status(printer, &object_name)?;
        }
        Ok(())
    }

    pub fn publish_status(
        &self,
        printer: &crate::Printer,
        object_name: &str,
    ) -> Result<(), crate::PrinterError> {
        self.controller.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .publish_status(printer, object_name)
    }

    /// Change the target. Turning the heater off queues zero PWM at the
    /// caller-provided print-time immediately.
    pub fn set_target(
        &self,
        printer: &crate::Printer,
        mcus: &McuRegistry,
        target: f64,
        schedule_print_time: f64,
    ) -> Result<f64, HeaterRuntimeError> {
        let result = self.controller.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_target_at_print_time_with_shutdown(
                printer, mcus, &self.output, target, schedule_print_time,
            );
        if result.as_ref().is_ok_and(|value| *value == 0.0) {
            self.verifier.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .reset();
        }
        if result.is_ok() {
            self.publish_registered_status(printer)?;
        }
        result
    }

    /// Consume one converted sensor sample, run heater safety and control,
    /// then queue the PWM update. Invalid sensor conversions and verification
    /// failures request shutdown and attempt a safe-off output first.
    pub fn process_sample(
        &self,
        printer: &crate::Printer,
        mcus: &McuRegistry,
        sample_clock: u32,
        schedule_print_time: f64,
        temperature: Result<f64, crate::temperature::TemperatureError>,
    ) -> Result<HeaterOutput, HeaterRuntimeError> {
        let temperature = match temperature {
            Ok(value) => value,
            Err(error) => {
                let _ = self.sensor.record(sample_clock, Err(error.clone()));
                let safe_off = match mcus.print_time_to_clock32(&self.output.mcu, schedule_print_time) {
                    Ok(clock) => queue_heater_power(mcus, &self.output, clock, 0.0)
                        .map_err(|output_error| output_error.to_string()),
                    Err(output_error) => Err(output_error.to_string()),
                };
                let reason = match safe_off {
                    Ok(()) => format!("Heater sensor conversion failed: {error}"),
                    Err(output_error) => format!(
                        "Heater sensor conversion failed: {error}; safe-off scheduling failed: {output_error}"
                    ),
                };
                printer.invoke_shutdown(reason);
                return Err(HeaterRuntimeError::SensorConversion(error));
            }
        };

        self.sensor.record(sample_clock, Ok(temperature))?;
        let timestamp = match mcus.clock32_to_print_time(&self.output.mcu, sample_clock) {
            Ok(timestamp) => timestamp,
            Err(error) => {
                let safe_off = match mcus.print_time_to_clock32(&self.output.mcu, schedule_print_time) {
                    Ok(clock) => queue_heater_power(mcus, &self.output, clock, 0.0)
                        .map_err(|output_error| output_error.to_string()),
                    Err(output_error) => Err(output_error.to_string()),
                };
                let reason = match safe_off {
                    Ok(()) => format!("Heater sensor clock conversion failed: {error}"),
                    Err(output_error) => format!(
                        "Heater sensor clock conversion failed: {error}; safe-off scheduling failed: {output_error}"
                    ),
                };
                printer.invoke_shutdown(reason);
                return Err(HeaterRuntimeError::Mcu(error));
            }
        };

        let target = self.status().target;
        let verification = self.verifier.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .check(timestamp, target, temperature);
        if let Err(error) = verification {
            let safe_off = match mcus.print_time_to_clock32(&self.output.mcu, schedule_print_time) {
                Ok(clock) => queue_heater_power(mcus, &self.output, clock, 0.0)
                    .map_err(|output_error| output_error.to_string()),
                Err(output_error) => Err(output_error.to_string()),
            };
            let reason = match safe_off {
                Ok(()) => format!("Heater verification failed: {error}"),
                Err(output_error) => format!(
                    "Heater verification failed: {error}; safe-off scheduling failed: {output_error}"
                ),
            };
            printer.invoke_shutdown(reason);
            return Err(HeaterRuntimeError::Verification(error));
        }

        let output = self.controller.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .update_and_queue_at_print_time_with_shutdown(
                printer, mcus, &self.output, sample_clock, schedule_print_time, temperature,
            )?;
        self.publish_registered_status(printer)?;
        Ok(output)
    }

    pub fn reset_feedback(&self) {
        self.controller.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reset_feedback();
        self.verifier.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reset();
        self.sensor.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> HeaterConfig {
        HeaterConfig {
            min_temp: 0.0,
            max_temp: 300.0,
            max_power: 0.8,
            smooth_time: 1.0,
        }
    }

    #[test]
    fn heater_output_pin_uses_retained_hardware_and_software_pwm_metadata() {
        let mut builder = HostMcuConfigBuilder::default();
        let hardware_oid = builder.add_hardware_pwm_out(
            "hotend_pwm", "PA0", 400, 0, 0, 0, 0,
        ).unwrap();
        let software_oid = builder.add_software_pwm_out(
            "bed_pwm", "PA1", 800, 0, false, 0, 0,
        ).unwrap();

        let hardware = HeaterOutputPin::from_builder(
            "mcu", 17, &builder, "hotend_pwm",
        ).unwrap();
        assert_eq!(hardware, HeaterOutputPin {
            mcu: "mcu".to_owned(),
            queue_id: 17,
            oid: hardware_oid,
            pwm: HeaterPwmKind::Hardware,
        });

        let software = HeaterOutputPin::from_builder(
            "mcu", 18, &builder, "bed_pwm",
        ).unwrap();
        assert_eq!(software, HeaterOutputPin {
            mcu: "mcu".to_owned(),
            queue_id: 18,
            oid: software_oid,
            pwm: HeaterPwmKind::Software { cycle_ticks: 800 },
        });
        assert!(HeaterOutputPin::from_builder("mcu", 17, &builder, "missing").is_none());
    }

    #[test]
    fn heater_runtime_registers_initial_status_and_exposes_sensor_history() {
        let printer = crate::Printer::new();
        let controller = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        let sensor = std::sync::Arc::new(
            crate::temperature::TemperatureSensorRuntime::new(4).unwrap(),
        );
        let runtime = HeaterRuntime::new(
            controller,
            VerifyHeater::new(VerifyHeaterConfig::default()).unwrap(),
            sensor.clone(),
            HeaterOutputPin {
                mcu: "mcu".to_owned(),
                queue_id: 1,
                oid: 2,
                pwm: HeaterPwmKind::Hardware,
            },
        );

        runtime.register_status(&printer, "heater_bed").unwrap();
        sensor.record(10, Ok(42.0)).unwrap();
        assert_eq!(runtime.sensor().snapshot().unwrap().latest.temperature_celsius, 42.0);
        let status = printer.lookup_object::<serde_json::Value>("heater_bed").unwrap();
        assert_eq!(status["temperature"], serde_json::Value::Null);
        assert_eq!(runtime.status().target, 0.0);
    }

    #[test]
    fn verify_heater_defaults_match_klipper_safety_parameters() {
        assert_eq!(VerifyHeaterConfig::default(), VerifyHeaterConfig {
            max_error: 120.0,
            check_gain_time: 20.0,
            heating_gain: 2.0,
            hysteresis: 5.0,
        });
    }

    #[test]
    fn verify_heater_waits_for_interval_and_accumulates_failed_heating() {
        let mut verify = VerifyHeater::new(VerifyHeaterConfig {
            // Allow two failed intervals (80 degrees each), then trip on the
            // third. The configured threshold is exceeded at 240, not 160.
            max_error: 200.0, check_gain_time: 10.0, heating_gain: 2.0, hysteresis: 5.0,
        }).unwrap();
        assert!(!verify.check(0.0, 100.0, 20.0).unwrap());
        assert!(!verify.check(5.0, 100.0, 20.0).unwrap());
        assert!(verify.check(10.0, 100.0, 20.0).unwrap());
        assert_eq!(verify.accumulated_error(), 80.0);
        assert!(verify.check(20.0, 100.0, 20.0).is_ok());
        assert_eq!(verify.accumulated_error(), 160.0);
        assert!(matches!(
            verify.check(30.0, 100.0, 20.0),
            Err(VerifyHeaterError::InsufficientHeating { .. })
        ));
    }

    #[test]
    fn verify_heater_resets_on_heating_progress_target_change_and_disable() {
        let mut verify = VerifyHeater::new(VerifyHeaterConfig {
            max_error: 100.0, check_gain_time: 5.0, heating_gain: 2.0, hysteresis: 5.0,
        }).unwrap();
        verify.check(0.0, 100.0, 20.0).unwrap();
        verify.check(5.0, 100.0, 30.0).unwrap();
        assert_eq!(verify.accumulated_error(), 0.0);
        verify.check(10.0, 100.0, 30.0).unwrap();
        assert_eq!(verify.accumulated_error(), 70.0);
        verify.check(15.0, 110.0, 30.0).unwrap();
        assert_eq!(verify.accumulated_error(), 0.0);
        assert!(!verify.check(20.0, 0.0, 30.0).unwrap());
        assert_eq!(verify.accumulated_error(), 0.0);
    }

    #[test]
    fn verify_heater_requests_printer_shutdown_when_heating_fails() {
        let printer = crate::Printer::new();
        let mut verify = VerifyHeater::new(VerifyHeaterConfig {
            max_error: 10.0, check_gain_time: 1.0, heating_gain: 1.0, hysteresis: 2.0,
        }).unwrap();
        verify.check(0.0, 100.0, 20.0).unwrap();
        assert!(matches!(
            verify.check_with_shutdown(&printer, 1.0, 100.0, 20.0),
            Err(VerifyHeaterError::InsufficientHeating { .. })
        ));
        assert!(printer.is_shutdown());
        assert!(printer.state_message().contains("Heater verification failed"));
    }

    #[test]
    fn verify_heater_clears_error_near_target_and_rejects_bad_time() {
        let mut verify = VerifyHeater::new(VerifyHeaterConfig {
            max_error: 100.0, check_gain_time: 2.0, heating_gain: 1.0, hysteresis: 5.0,
        }).unwrap();
        verify.check(1.0, 100.0, 20.0).unwrap();
        verify.check(3.0, 100.0, 20.0).unwrap();
        assert_eq!(verify.accumulated_error(), 80.0);
        verify.check(5.0, 100.0, 96.0).unwrap();
        assert_eq!(verify.accumulated_error(), 0.0);
        assert!(matches!(
            verify.check(5.0, 100.0, 97.0),
            Err(VerifyHeaterError::NonMonotonicTime)
        ));
    }

    #[test]
    fn heater_status_can_be_published_to_printer_registry() {
        let printer = crate::Printer::new();
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        heater.register_status(&printer, "heater_bed").unwrap();
        heater.set_target(60.0).unwrap();
        heater.update(1.0, 20.0).unwrap();
        heater.publish_status(&printer, "heater_bed").unwrap();

        let status = printer.lookup_object::<serde_json::Value>("heater_bed").unwrap();
        assert_eq!(status["temperature"], 20.0);
        assert_eq!(status["target"], 60.0);
        assert_eq!(status["power"], 0.8);
    }

    #[test]
    fn heater_status_exposes_klipper_temperature_target_and_power() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        heater.set_target(100.0).unwrap();
        let initial = heater.status();
        assert_eq!(initial.temperature, None);
        assert_eq!(initial.target, 100.0);
        assert_eq!(initial.power, 0.0);

        heater.update(1.0, 90.0).unwrap();
        let status = heater.status_fields();
        assert_eq!(status["temperature"], 90.0);
        assert_eq!(status["target"], 100.0);
        assert_eq!(status["power"], 0.8);
        assert_eq!(heater.status().smoothed_temperature, Some(90.0));
    }

    #[test]
    fn pid_controller_scales_gains_limits_power_and_turns_off() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Pid(PidConfig { kp: 30.0, ki: 0.5, kd: 100.0 }),
        ).unwrap();
        heater.set_target(200.0).unwrap();
        let first = heater.update(1.0, 20.0).unwrap();
        assert_eq!(first.power, 0.8);
        let second = heater.update(2.0, 190.0).unwrap();
        assert!(second.power >= 0.0 && second.power <= 0.8);
        heater.set_target(0.0).unwrap();
        assert_eq!(heater.update(3.0, 190.0).unwrap().power, 0.0);
    }

    #[test]
    fn watermark_uses_hysteresis_without_chattering() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        heater.set_target(100.0).unwrap();
        assert_eq!(heater.update(1.0, 90.0).unwrap().power, 0.8);
        assert_eq!(heater.update(2.0, 101.0).unwrap().power, 0.8);
        assert_eq!(heater.update(3.0, 102.1).unwrap().power, 0.0);
        assert_eq!(heater.update(4.0, 99.0).unwrap().power, 0.0);
        assert_eq!(heater.update(5.0, 97.9).unwrap().power, 0.8);
    }

    #[test]
    fn heater_smoothing_and_safety_limits_are_enforced() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        heater.set_target(100.0).unwrap();
        heater.update(1.0, 20.0).unwrap();
        let smoothed = heater.update(1.5, 80.0).unwrap();
        assert!((smoothed.smoothed_temp - 50.0).abs() < 1e-12);
        assert!(matches!(
            heater.update(2.0, 301.0),
            Err(HeaterError::TemperatureOutOfRange { .. })
        ));
        assert_eq!(heater.last_power(), 0.0);
    }

    #[test]
    fn heater_rejects_invalid_targets_and_non_monotonic_updates() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        assert!(matches!(
            heater.set_target(301.0),
            Err(HeaterError::TargetOutOfRange { .. })
        ));
        heater.update(1.0, 20.0).unwrap();
        assert_eq!(
            heater.update(1.0, 21.0),
            Err(HeaterError::NonMonotonicReading)
        );
    }

    #[test]
    fn pid_uses_raw_temperature_and_preserves_integral_across_updates() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Pid(PidConfig {
                kp: 1.0,
                ki: 0.001,
                kd: 0.0,
            }),
        ).unwrap();
        heater.set_target(100.0).unwrap();
        heater.update(1.0, 20.0).unwrap();
        let second = heater.update(2.0, 40.0).unwrap();

        // P and I terms use the raw 40C sample, not the independently
        // smoothed feedback value (22C at this point).
        let expected = (1.0 / PID_PARAM_BASE) * 60.0
            + (0.001 / PID_PARAM_BASE) * 140.0;
        assert!((second.power - expected).abs() < 1e-12);
    }

    #[test]
    fn watermark_starts_off_until_temperature_crosses_lower_threshold() {
        let mut heater = HeaterController::new(
            config(),
            HeaterControlConfig::Watermark { max_delta: 2.0 },
        ).unwrap();
        heater.set_target(100.0).unwrap();
        assert_eq!(heater.update(1.0, 99.0).unwrap().power, 0.0);
        assert_eq!(heater.update(2.0, 97.9).unwrap().power, 0.8);
    }
}
