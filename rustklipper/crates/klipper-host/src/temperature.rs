//! ADC-to-temperature conversion primitives used by host-side temperature sensors.
//!
//! The conversion layer is deliberately independent of MCU transport: callers
//! feed normalized ADC fractions from `McuAnalogInReading` and retain control
//! over sampling cadence and sensor lifecycle.

use thiserror::Error;
use std::collections::VecDeque;

/// Invalid thermistor configuration or ADC sample.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum TemperatureError {
    #[error("thermistor pull-up and nominal resistance must be finite and positive")]
    InvalidResistance,
    #[error("thermistor nominal temperature must be above absolute zero")]
    InvalidNominalTemperature,
    #[error("thermistor beta must be finite and positive")]
    InvalidBeta,
    #[error("ADC fraction must be finite and strictly between zero and one; got {0}")]
    InvalidAdcFraction(f64),
    #[error("calibration table requires at least two points")]
    InsufficientTablePoints,
    #[error("calibration table ADC fractions must be finite, in (0, 1), and strictly increasing")]
    InvalidTableAdcOrder,
    #[error("calibration table temperatures must be finite")]
    InvalidTableTemperature,
    #[error("ADC fraction {value} is outside calibration range {min}..={max}")]
    OutsideCalibrationRange { value: f64, min: f64, max: f64 },
    #[error("temperature sampling window must contain at least one sample")]
    InvalidSampleWindow,
    #[error("temperature sample must be finite; got {0}")]
    InvalidTemperatureSample(f64),
}

/// Beta-model NTC thermistor conversion.
///
/// `nominal_temperature_celsius` is the temperature at `nominal_resistance`.
/// The ADC fraction is measured across the thermistor, with the pull-up
/// resistor connected to the supply (Klipper's standard thermistor divider).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Thermistor {
    pullup_resistance: f64,
    nominal_resistance: f64,
    nominal_temperature_kelvin: f64,
    beta: f64,
}

impl Thermistor {
    pub fn new(
        pullup_resistance: f64,
        nominal_resistance: f64,
        nominal_temperature_celsius: f64,
        beta: f64,
    ) -> Result<Self, TemperatureError> {
        if !pullup_resistance.is_finite()
            || pullup_resistance <= 0.0
            || !nominal_resistance.is_finite()
            || nominal_resistance <= 0.0
        {
            return Err(TemperatureError::InvalidResistance);
        }
        if !nominal_temperature_celsius.is_finite()
            || nominal_temperature_celsius <= -273.15
        {
            return Err(TemperatureError::InvalidNominalTemperature);
        }
        if !beta.is_finite() || beta <= 0.0 {
            return Err(TemperatureError::InvalidBeta);
        }
        Ok(Self {
            pullup_resistance,
            nominal_resistance,
            nominal_temperature_kelvin: nominal_temperature_celsius + 273.15,
            beta,
        })
    }

    pub fn resistance(&self, adc_fraction: f64) -> Result<f64, TemperatureError> {
        validate_adc_fraction(adc_fraction)?;
        Ok(self.pullup_resistance * adc_fraction / (1.0 - adc_fraction))
    }

    pub fn temperature_celsius(&self, adc_fraction: f64) -> Result<f64, TemperatureError> {
        let resistance = self.resistance(adc_fraction)?;
        let inverse_temperature = self.nominal_temperature_kelvin.recip()
            + (resistance / self.nominal_resistance).ln() / self.beta;
        if !inverse_temperature.is_finite() || inverse_temperature <= 0.0 {
            return Err(TemperatureError::InvalidNominalTemperature);
        }
        Ok(inverse_temperature.recip() - 273.15)
    }
}

/// Piecewise-linear ADC calibration table.
///
/// Points are stored in ascending ADC-fraction order. Temperatures may ascend
/// or descend, which supports both NTC and PTC sensors.
#[derive(Debug, Clone, PartialEq)]
pub struct TemperatureTable {
    points: Vec<(f64, f64)>,
}

impl TemperatureTable {
    pub fn new(points: impl IntoIterator<Item = (f64, f64)>) -> Result<Self, TemperatureError> {
        let points: Vec<_> = points.into_iter().collect();
        if points.len() < 2 {
            return Err(TemperatureError::InsufficientTablePoints);
        }
        if points.iter().any(|(adc, _)| !adc.is_finite() || *adc <= 0.0 || *adc >= 1.0)
            || points.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(TemperatureError::InvalidTableAdcOrder);
        }
        if points.iter().any(|(_, temperature)| !temperature.is_finite()) {
            return Err(TemperatureError::InvalidTableTemperature);
        }
        Ok(Self { points })
    }

    pub fn points(&self) -> &[(f64, f64)] {
        &self.points
    }

    pub fn temperature_celsius(&self, adc_fraction: f64) -> Result<f64, TemperatureError> {
        validate_adc_fraction(adc_fraction)?;
        let min = self.points[0].0;
        let max = self.points[self.points.len() - 1].0;
        if adc_fraction < min || adc_fraction > max {
            return Err(TemperatureError::OutsideCalibrationRange {
                value: adc_fraction,
                min,
                max,
            });
        }
        match self.points.binary_search_by(|(adc, _)| adc.total_cmp(&adc_fraction)) {
            Ok(index) => Ok(self.points[index].1),
            Err(upper) => {
                let (low_adc, low_temp) = self.points[upper - 1];
                let (high_adc, high_temp) = self.points[upper];
                let fraction = (adc_fraction - low_adc) / (high_adc - low_adc);
                Ok(low_temp + fraction * (high_temp - low_temp))
            }
        }
    }
}

/// One accepted temperature sample in MCU clock order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TemperatureSample {
    pub clock: u32,
    pub temperature_celsius: f64,
}

/// Rolling statistics over the most recent accepted temperature samples.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TemperatureSnapshot {
    pub latest: TemperatureSample,
    pub minimum_celsius: f64,
    pub maximum_celsius: f64,
    pub average_celsius: f64,
    pub sample_count: usize,
    pub first_clock: u32,
    pub last_clock: u32,
}

/// Bounded moving window for a temperature sensor.
///
/// Clock values are retained as opaque MCU ticks. This intentionally permits
/// the firmware's u32 clock wraparound; time conversion belongs to the MCU
/// clock calibration layer. Invalid converted samples never enter the window.
#[derive(Debug, Clone)]
pub struct TemperatureSampler {
    capacity: usize,
    samples: VecDeque<TemperatureSample>,
}

/// Shared runtime state for one configured MCU temperature sensor.
#[derive(Debug)]
pub struct TemperatureSensorRuntime {
    sampler: std::sync::Mutex<TemperatureSampler>,
    conversion_errors: std::sync::atomic::AtomicU64,
    last_error: std::sync::Mutex<Option<TemperatureError>>,
}

impl TemperatureSensorRuntime {
    pub fn new(window_size: usize) -> Result<Self, TemperatureError> {
        Ok(Self {
            sampler: std::sync::Mutex::new(TemperatureSampler::new(window_size)?),
            conversion_errors: std::sync::atomic::AtomicU64::new(0),
            last_error: std::sync::Mutex::new(None),
        })
    }

    /// Record one converted sample or retain its conversion failure for
    /// diagnostics. A failed sample does not disturb the rolling window.
    pub fn record(
        &self,
        clock: u32,
        temperature: Result<f64, TemperatureError>,
    ) -> Result<TemperatureSnapshot, TemperatureError> {
        match temperature {
            Ok(value) => {
                let snapshot = self.sampler.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(clock, value)?;
                *self.last_error.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                Ok(snapshot)
            }
            Err(error) => {
                self.conversion_errors.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                *self.last_error.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error.clone());
                Err(error)
            }
        }
    }

    pub fn snapshot(&self) -> Option<TemperatureSnapshot> {
        self.sampler.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .snapshot()
    }

    pub fn conversion_error_count(&self) -> u64 {
        self.conversion_errors.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn last_error(&self) -> Option<TemperatureError> {
        self.last_error.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn clear(&self) {
        self.sampler.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        *self.last_error.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

impl TemperatureSampler {
    pub fn new(capacity: usize) -> Result<Self, TemperatureError> {
        if capacity == 0 {
            return Err(TemperatureError::InvalidSampleWindow);
        }
        Ok(Self {
            capacity,
            samples: VecDeque::with_capacity(capacity),
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    pub fn clear(&mut self) {
        self.samples.clear();
    }

    pub fn push(
        &mut self,
        clock: u32,
        temperature_celsius: f64,
    ) -> Result<TemperatureSnapshot, TemperatureError> {
        if !temperature_celsius.is_finite() {
            return Err(TemperatureError::InvalidTemperatureSample(temperature_celsius));
        }
        if self.samples.len() == self.capacity {
            self.samples.pop_front();
        }
        self.samples.push_back(TemperatureSample {
            clock,
            temperature_celsius,
        });
        Ok(self.snapshot().expect("a sample was just inserted"))
    }

    pub fn snapshot(&self) -> Option<TemperatureSnapshot> {
        let latest = *self.samples.back()?;
        let first_clock = self.samples.front()?.clock;
        let mut minimum_celsius = f64::INFINITY;
        let mut maximum_celsius = f64::NEG_INFINITY;
        let mut sum = 0.0;
        for sample in &self.samples {
            minimum_celsius = minimum_celsius.min(sample.temperature_celsius);
            maximum_celsius = maximum_celsius.max(sample.temperature_celsius);
            sum += sample.temperature_celsius;
        }
        Some(TemperatureSnapshot {
            latest,
            minimum_celsius,
            maximum_celsius,
            average_celsius: sum / self.samples.len() as f64,
            sample_count: self.samples.len(),
            first_clock,
            last_clock: latest.clock,
        })
    }
}

fn validate_adc_fraction(adc_fraction: f64) -> Result<(), TemperatureError> {
    if !adc_fraction.is_finite() || adc_fraction <= 0.0 || adc_fraction >= 1.0 {
        return Err(TemperatureError::InvalidAdcFraction(adc_fraction));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn beta_thermistor_matches_nominal_point_and_direction() {
        let sensor = Thermistor::new(4_700.0, 100_000.0, 25.0, 4_050.0).unwrap();
        let nominal_adc = 100_000.0 / (100_000.0 + 4_700.0);
        assert!((sensor.temperature_celsius(nominal_adc).unwrap() - 25.0).abs() < 1e-10);
        assert!(sensor.temperature_celsius(0.90).unwrap()
            > sensor.temperature_celsius(nominal_adc).unwrap());
        assert!(sensor.temperature_celsius(0.99).unwrap()
            < sensor.temperature_celsius(nominal_adc).unwrap());
    }

    #[test]
    fn thermistor_rejects_invalid_configuration_and_adc_values() {
        assert_eq!(
            Thermistor::new(0.0, 100_000.0, 25.0, 4_050.0),
            Err(TemperatureError::InvalidResistance)
        );
        let sensor = Thermistor::new(4_700.0, 100_000.0, 25.0, 4_050.0).unwrap();
        assert!(matches!(
            sensor.temperature_celsius(1.0),
            Err(TemperatureError::InvalidAdcFraction(_))
        ));
    }

    #[test]
    fn calibration_table_interpolates_ntc_and_ptc_values() {
        let ntc = TemperatureTable::new([(0.1, 200.0), (0.5, 100.0), (0.9, 0.0)]).unwrap();
        assert_eq!(ntc.temperature_celsius(0.3).unwrap(), 150.0);
        let ptc = TemperatureTable::new([(0.1, -20.0), (0.5, 30.0), (0.9, 80.0)]).unwrap();
        assert!((ptc.temperature_celsius(0.7).unwrap() - 55.0).abs() < 1e-10);
        assert_eq!(ptc.temperature_celsius(0.5).unwrap(), 30.0);
    }

    #[test]
    fn temperature_sampler_tracks_bounded_rolling_statistics() {
        let mut sampler = TemperatureSampler::new(3).unwrap();
        assert!(sampler.snapshot().is_none());
        let first = sampler.push(10, 20.0).unwrap();
        assert_eq!(first.sample_count, 1);
        assert_eq!(first.average_celsius, 20.0);
        sampler.push(20, 30.0).unwrap();
        let full = sampler.push(30, 40.0).unwrap();
        assert_eq!(full.sample_count, 3);
        assert_eq!(full.minimum_celsius, 20.0);
        assert_eq!(full.maximum_celsius, 40.0);
        assert!((full.average_celsius - 30.0).abs() < 1e-12);
        let rolled = sampler.push(40, 50.0).unwrap();
        assert_eq!(rolled.sample_count, 3);
        assert_eq!(rolled.first_clock, 20);
        assert_eq!(rolled.last_clock, 40);
        assert_eq!(rolled.minimum_celsius, 30.0);
        assert_eq!(rolled.maximum_celsius, 50.0);
        assert!((rolled.average_celsius - 40.0).abs() < 1e-12);
    }

    #[test]
    fn temperature_sampler_rejects_non_finite_samples_without_mutating_window() {
        let mut sampler = TemperatureSampler::new(2).unwrap();
        sampler.push(u32::MAX, 25.0).unwrap();
        assert!(matches!(
            sampler.push(0, f64::NAN),
            Err(TemperatureError::InvalidTemperatureSample(_))
        ));
        let snapshot = sampler.snapshot().unwrap();
        assert_eq!(snapshot.sample_count, 1);
        assert_eq!(snapshot.latest.clock, u32::MAX);
        // MCU clock wraparound is valid and does not invalidate sample order.
        sampler.push(0, 26.0).unwrap();
        assert_eq!(sampler.snapshot().unwrap().last_clock, 0);
    }

    #[test]
    fn temperature_sensor_runtime_retains_window_and_conversion_diagnostics() {
        let runtime = TemperatureSensorRuntime::new(2).unwrap();
        runtime.record(10, Ok(25.0)).unwrap();
        runtime.record(20, Ok(27.0)).unwrap();
        assert_eq!(runtime.snapshot().unwrap().sample_count, 2);
        let failure = TemperatureError::InvalidAdcFraction(1.0);
        assert_eq!(runtime.record(30, Err(failure.clone())), Err(failure.clone()));
        assert_eq!(runtime.conversion_error_count(), 1);
        assert_eq!(runtime.last_error(), Some(failure));
        let snapshot = runtime.snapshot().unwrap();
        assert_eq!(snapshot.sample_count, 2);
        assert_eq!(snapshot.last_clock, 20);
        runtime.record(30, Ok(29.0)).unwrap();
        assert_eq!(runtime.conversion_error_count(), 1);
        assert_eq!(runtime.last_error(), None);
        let snapshot = runtime.snapshot().unwrap();
        assert_eq!(snapshot.sample_count, 2);
        assert_eq!(snapshot.first_clock, 20);
        assert_eq!(snapshot.last_clock, 30);
        assert!((snapshot.average_celsius - 28.0).abs() < 1e-12);
    }

    #[test]
    fn temperature_sampler_requires_nonzero_capacity_and_can_be_cleared() {
        assert_eq!(
            TemperatureSampler::new(0).err(),
            Some(TemperatureError::InvalidSampleWindow)
        );
        let mut sampler = TemperatureSampler::new(4).unwrap();
        sampler.push(1, 21.0).unwrap();
        sampler.clear();
        assert!(sampler.is_empty());
        assert!(sampler.snapshot().is_none());
    }

    #[test]
    fn calibration_table_rejects_bad_order_and_extrapolation() {
        assert_eq!(
            TemperatureTable::new([(0.5, 20.0), (0.4, 30.0)]),
            Err(TemperatureError::InvalidTableAdcOrder)
        );
        let table = TemperatureTable::new([(0.1, 200.0), (0.9, 0.0)]).unwrap();
        assert!(matches!(
            table.temperature_celsius(0.05),
            Err(TemperatureError::OutsideCalibrationRange { .. })
        ));
    }
}
