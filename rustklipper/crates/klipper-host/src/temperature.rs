//! ADC-to-temperature conversion primitives used by host-side temperature sensors.
//!
//! The conversion layer is deliberately independent of MCU transport: callers
//! feed normalized ADC fractions from `McuAnalogInReading` and retain control
//! over sampling cadence and sensor lifecycle.

use thiserror::Error;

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
