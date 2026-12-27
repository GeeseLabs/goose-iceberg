// Copyright 2026 GeeseLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Human-readable byte-size and duration parsers shared across `Goosefile.toml`
//! and client configuration.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

/// Error returned when parsing a byte size string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteSizeParseError {
    message: String,
}

impl ByteSizeParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ByteSizeParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ByteSizeParseError {}

/// Parses a non-negative byte size supporting raw byte integers, optional decimal
/// fractions with half-up rounding, optional `_` digit separators, and SI (`K`/`KB`,
/// `M`/`MB`, `G`/`GB`, `T`/`TB`, `P`/`PB`, `E`/`EB`) or IEC (`Ki`/`KiB`, `Mi`/`MiB`,
/// `Gi`/`GiB`, `Ti`/`TiB`, `Pi`/`PiB`, `Ei`/`EiB`) suffixes.
pub fn parse_byte_size(raw: &str) -> Result<u64, ByteSizeParseError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ByteSizeParseError::new("byte size cannot be empty"));
    }
    if trimmed.starts_with('-') {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': negative values are not allowed"
        )));
    }
    let split = trimmed
        .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '_'))
        .unwrap_or(trimmed.len());
    if split == 0 {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': expected a non-negative number with optional size suffix"
        )));
    }
    let num_str = &trimmed[..split];
    let suffix = trimmed[split..].trim();
    let unit: u128 = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "m" | "mb" => 1_000_000,
        "g" | "gb" => 1_000_000_000,
        "t" | "tb" => 1_000_000_000_000,
        "p" | "pb" => 1_000_000_000_000_000,
        "e" | "eb" => 1_000_000_000_000_000_000,
        "ki" | "kib" => 1u128 << 10,
        "mi" | "mib" => 1u128 << 20,
        "gi" | "gib" => 1u128 << 30,
        "ti" | "tib" => 1u128 << 40,
        "pi" | "pib" => 1u128 << 50,
        "ei" | "eib" => 1u128 << 60,
        _ => {
            return Err(ByteSizeParseError::new(format!(
                "invalid byte size '{raw}': unrecognized unit '{suffix}'"
            )));
        }
    };

    let (whole_str, frac_str) = match num_str.split_once('.') {
        Some((whole, frac)) => {
            if frac.contains('.') {
                return Err(ByteSizeParseError::new(format!(
                    "invalid byte size '{raw}': malformed decimal number"
                )));
            }
            (whole, Some(frac))
        }
        None => (num_str, None),
    };

    let mut whole_val: u128 = 0;
    let mut has_whole_digit = false;
    for byte in whole_str.bytes() {
        match byte {
            b'_' => continue,
            b'0'..=b'9' => {
                has_whole_digit = true;
                let digit = u128::from(byte - b'0');
                whole_val = whole_val
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(digit))
                    .ok_or_else(|| {
                        ByteSizeParseError::new(format!(
                            "invalid byte size '{raw}': value overflows u64"
                        ))
                    })?;
            }
            _ => {
                return Err(ByteSizeParseError::new(format!(
                    "invalid byte size '{raw}': malformed number"
                )));
            }
        }
    }
    if !has_whole_digit {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': expected a non-negative number with optional size suffix"
        )));
    }

    let whole_bytes = whole_val.checked_mul(unit).ok_or_else(|| {
        ByteSizeParseError::new(format!("invalid byte size '{raw}': value overflows u64"))
    })?;

    // Compute exact round-half-up(0.<frac> * unit) right-to-left without floating-point loss:
    // invariant `carry < unit`, so `d * unit + carry < 10 * unit < 2^64` never overflows `u128`.
    let frac_bytes = if let Some(frac) = frac_str {
        let mut carry: u128 = 0;
        let mut last_rem: u128 = 0;
        for byte in frac.bytes().rev() {
            match byte {
                b'_' => continue,
                b'0'..=b'9' => {
                    let acc = u128::from(byte - b'0') * unit + carry;
                    carry = acc / 10;
                    last_rem = acc % 10;
                }
                _ => {
                    return Err(ByteSizeParseError::new(format!(
                        "invalid byte size '{raw}': malformed decimal number"
                    )));
                }
            }
        }
        carry + u128::from(last_rem >= 5)
    } else {
        0
    };

    let total = whole_bytes.checked_add(frac_bytes).ok_or_else(|| {
        ByteSizeParseError::new(format!("invalid byte size '{raw}': value overflows u64"))
    })?;
    u64::try_from(total).map_err(|_| {
        ByteSizeParseError::new(format!("invalid byte size '{raw}': value overflows u64"))
    })
}

/// Error returned when parsing a [`DurationSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurationParseError {
    message: String,
}

impl DurationParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for DurationParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DurationParseError {}

/// Human-readable duration specification supporting explicit unit suffixes
/// (`ms`, `s`, `m`, `h`, `d`) and optional default-unit bare integer parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DurationSpec(Duration);

impl DurationSpec {
    /// Wrap a [`Duration`].
    pub const fn from_duration(duration: Duration) -> Self {
        Self(duration)
    }

    /// Construct a duration from milliseconds.
    pub const fn from_millis(ms: u64) -> Self {
        Self(Duration::from_millis(ms))
    }

    /// Construct a duration from seconds.
    pub const fn from_secs(secs: u64) -> Self {
        Self(Duration::from_secs(secs))
    }

    /// Return the inner [`Duration`].
    pub const fn as_duration(self) -> Duration {
        self.0
    }

    /// Return whole seconds.
    pub const fn as_secs(self) -> u64 {
        self.0.as_secs()
    }

    /// Returns the total duration in whole milliseconds if it fits in `u64`.
    pub fn checked_millis(self) -> Option<u64> {
        u64::try_from(self.0.as_millis()).ok()
    }

    /// Returns `true` when the duration has no sub-second remainder.
    pub const fn is_whole_secs(self) -> bool {
        self.0.subsec_nanos() == 0
    }

    /// Parses a duration string requiring an explicit unit suffix (`ms`, `s`, `m`, `h`, `d`).
    pub fn parse_str(raw: &str) -> Result<Self, DurationParseError> {
        Self::parse_with_default(raw, None)
    }

    /// Parses a duration string where bare non-negative integers are interpreted as seconds.
    pub fn parse_secs(raw: &str) -> Result<Self, DurationParseError> {
        Self::parse_with_default(raw, Some(DefaultUnit::Seconds))
    }

    /// Parses a duration string where bare non-negative integers are interpreted as milliseconds.
    pub fn parse_millis(raw: &str) -> Result<Self, DurationParseError> {
        Self::parse_with_default(raw, Some(DefaultUnit::Millis))
    }

    fn parse_with_default(
        raw: &str,
        default_unit: Option<DefaultUnit>,
    ) -> Result<Self, DurationParseError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DurationParseError::new("duration cannot be empty"));
        }
        if trimmed.starts_with('-') {
            return Err(DurationParseError::new(format!(
                "invalid duration '{raw}': negative values are not allowed"
            )));
        }
        let split = trimmed
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(trimmed.len());
        if split == 0 {
            return Err(DurationParseError::new(format!(
                "invalid duration '{raw}': expected a non-negative integer followed by ms, s, m, h, or d"
            )));
        }
        let value = trimmed[..split].parse::<u64>().map_err(|_| {
            DurationParseError::new(format!("invalid duration '{raw}': value overflows u64"))
        })?;
        let suffix = trimmed[split..].trim();
        if suffix.is_empty() {
            return match default_unit {
                Some(DefaultUnit::Millis) => Ok(Self::from_millis(value)),
                Some(DefaultUnit::Seconds) => Ok(Self::from_secs(value)),
                None => Err(DurationParseError::new(format!(
                    "invalid duration '{raw}': missing unit suffix (expected ms, s, m, h, or d)"
                ))),
            };
        }
        let unit = suffix.to_ascii_lowercase();
        let duration = match unit.as_str() {
            "ms" | "msec" | "msecs" => Duration::from_millis(value),
            "s" | "sec" | "secs" => Duration::from_secs(value),
            "m" | "min" | "mins" => {
                let secs = value.checked_mul(60).ok_or_else(|| {
                    DurationParseError::new(format!("invalid duration '{raw}': value overflows"))
                })?;
                Duration::from_secs(secs)
            }
            "h" | "hr" | "hrs" => {
                let secs = value.checked_mul(3_600).ok_or_else(|| {
                    DurationParseError::new(format!("invalid duration '{raw}': value overflows"))
                })?;
                Duration::from_secs(secs)
            }
            "d" | "day" | "days" => {
                let secs = value.checked_mul(86_400).ok_or_else(|| {
                    DurationParseError::new(format!("invalid duration '{raw}': value overflows"))
                })?;
                Duration::from_secs(secs)
            }
            _ => {
                return Err(DurationParseError::new(format!(
                    "invalid duration '{raw}': unknown unit '{suffix}' (expected ms, s, m, h, or d)"
                )));
            }
        };
        Ok(Self(duration))
    }
}

#[derive(Clone, Copy)]
enum DefaultUnit {
    Millis,
    Seconds,
}

impl From<Duration> for DurationSpec {
    fn from(duration: Duration) -> Self {
        Self(duration)
    }
}

impl From<DurationSpec> for Duration {
    fn from(spec: DurationSpec) -> Self {
        spec.0
    }
}

impl FromStr for DurationSpec {
    type Err = DurationParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_str(s)
    }
}

impl fmt::Display for DurationSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_zero() {
            return f.write_str("0s");
        }
        if self.0.subsec_nanos() != 0 {
            return write!(f, "{}ms", self.0.as_millis());
        }
        let secs = self.0.as_secs();
        if secs.is_multiple_of(86_400) {
            write!(f, "{}d", secs / 86_400)
        } else if secs.is_multiple_of(3_600) {
            write!(f, "{}h", secs / 3_600)
        } else if secs.is_multiple_of(60) {
            write!(f, "{}m", secs / 60)
        } else {
            write!(f, "{secs}s")
        }
    }
}
