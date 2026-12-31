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

//! Iceberg partition transforms. Temporal values use days or microseconds since the Unix epoch.
use std::fmt;
use std::str::FromStr;

use crate::IcebergType;
use crate::Literal;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
    Void,
}

impl fmt::Display for Transform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity => f.write_str("identity"),
            Self::Year => f.write_str("year"),
            Self::Month => f.write_str("month"),
            Self::Day => f.write_str("day"),
            Self::Hour => f.write_str("hour"),
            Self::Bucket(n) => write!(f, "bucket[{n}]"),
            Self::Truncate(n) => write!(f, "truncate[{n}]"),
            Self::Void => f.write_str("void"),
        }
    }
}

impl Transform {
    /// Default Iceberg partition field name for a source column under this transform.
    pub fn default_field_name(self, column: &str) -> String {
        match self {
            Self::Identity => column.to_owned(),
            Self::Year => format!("{column}_year"),
            Self::Month => format!("{column}_month"),
            Self::Day => format!("{column}_day"),
            Self::Hour => format!("{column}_hour"),
            Self::Bucket(n) => format!("{column}_bucket_{n}"),
            Self::Truncate(n) => format!("{column}_trunc_{n}"),
            Self::Void => format!("{column}_null"),
        }
    }
}

impl FromStr for Transform {
    type Err = SpecError;
    fn from_str(input: &str) -> Result<Self> {
        Ok(match input {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            "void" => Self::Void,
            _ => {
                let (op, width) = input
                    .strip_suffix(']')
                    .and_then(|s| s.split_once('['))
                    .ok_or_else(|| SpecError::transform("invalid transform"))?;
                let n = width
                    .parse::<u32>()
                    .map_err(|e| SpecError::transform(e.to_string()))?;
                ensure!(
                    (1..=i32::MAX as u32).contains(&n),
                    SpecErrorKind::InvalidTransform,
                    "invalid width"
                );
                match op {
                    "bucket" => Self::Bucket(n),
                    "truncate" => Self::Truncate(n),
                    _ => bail!(SpecErrorKind::InvalidTransform, "unknown transform"),
                }
            }
        })
    }
}

/// MurmurHash3 x86_32 with seed zero (Iceberg Appendix B).
pub fn murmur3(bytes: &[u8]) -> u32 {
    fn mix(k: u32) -> u32 {
        k.wrapping_mul(0xcc9e2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b873593)
    }
    let mut h = 0u32;
    let (chunks, remainder) = bytes.as_chunks::<4>();
    for chunk in chunks {
        h ^= mix(u32::from_le_bytes(*chunk));
        h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    let mut tail = [0; 4];
    tail[..remainder.len()].copy_from_slice(remainder);
    h ^= mix(u32::from_le_bytes(tail)) ^ bytes.len() as u32;
    h = (h ^ (h >> 16)).wrapping_mul(0x85ebca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2ae35);
    h ^ (h >> 16)
}

pub fn hash(value: &Literal) -> Result<u32> {
    use Literal::*;
    Ok(match value {
        Int(n) | Date(n) => murmur3(&i64::from(*n).to_le_bytes()),
        Long(n) | Timestamp(n) | Time(n) => murmur3(&n.to_le_bytes()),
        // Iceberg v3 Spec Appendix B Note 3 (`BucketTimestampNano`): floor-divide
        // nanoseconds to microseconds before Murmur3 hashing.
        TimestampNanos(n) => murmur3(&n.div_euclid(1_000).to_le_bytes()),
        String(s) => murmur3(s.as_bytes()),
        Binary(b) | Fixed(b) => murmur3(b),
        Uuid(u) => murmur3(u),
        Decimal(n) => {
            let b = n.to_be_bytes();
            let leading = if *n < 0 {
                n.leading_ones()
            } else {
                n.leading_zeros()
            };
            murmur3(&b[(leading - 1) as usize / 8..])
        }
        _ => bail!(SpecErrorKind::InvalidTransform, "unsupported bucket source"),
    })
}

impl Transform {
    pub fn supports(self, ty: &IcebergType) -> bool {
        let Some(ty) = ty.as_primitive() else {
            return false;
        };
        if ty == "variant" {
            return false;
        }
        match self {
            Self::Identity => ty != "unknown",
            Self::Void => true,
            Self::Year | Self::Month | Self::Day => {
                matches!(
                    ty,
                    "date" | "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns"
                )
            }
            Self::Hour => matches!(
                ty,
                "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns"
            ),
            Self::Bucket(_) => !matches!(ty, "float" | "double" | "boolean" | "unknown"),
            Self::Truncate(_) => {
                matches!(ty, "int" | "long" | "string" | "binary")
                    || crate::decimal_type(ty).is_some()
            }
        }
    }

    /// Identity, truncate and void preserve the source type, including fixed widths.
    /// Per Apache Iceberg spec, `day` produces `"date"` while `year`/`month`/`hour`/`bucket`
    /// produce `"int"`.
    pub fn result_type(self, source: &IcebergType) -> Result<&str> {
        ensure!(
            self.supports(source),
            SpecErrorKind::InvalidTransform,
            "invalid partition transform source"
        );
        Ok(match self {
            Self::Identity | Self::Void | Self::Truncate(_) => source
                .as_primitive()
                .ok_or_else(|| SpecError::transform("expected primitive source"))?,
            Self::Day => "date",
            Self::Bucket(_) | Self::Year | Self::Month | Self::Hour => "int",
        })
    }

    pub fn apply(self, v: &Literal) -> Result<Literal> {
        use Literal::*;
        if let Self::Bucket(n) | Self::Truncate(n) = self {
            ensure!(
                (1..=i32::MAX as u32).contains(&n),
                SpecErrorKind::InvalidTransform,
                "invalid width"
            );
        }
        if matches!(v, Null) {
            return Ok(Null);
        }
        Ok(match self {
            Self::Identity => v.clone(),
            Self::Void => Null,
            Self::Bucket(n) => Int(((hash(v)? & 0x7fffffff) % n) as i32),
            Self::Truncate(n) => match v {
                Int(i) => Int(i
                    .checked_sub(i.rem_euclid(n as i32))
                    .ok_or_else(|| SpecError::transform("truncate overflow"))?),
                Long(i) => Long(
                    i.checked_sub(i.rem_euclid(n.into()))
                        .ok_or_else(|| SpecError::transform("truncate overflow"))?,
                ),
                Decimal(i) => Decimal(
                    i.checked_sub(i.rem_euclid(n.into()))
                        .ok_or_else(|| SpecError::transform("truncate overflow"))?,
                ),
                String(s) => String(s.chars().take(n as usize).collect()),
                Binary(b) => Binary(b[..b.len().min(n as usize)].to_vec()),
                _ => bail!(
                    SpecErrorKind::InvalidTransform,
                    "unsupported truncate source"
                ),
            },
            Self::Hour => match v {
                Timestamp(t) => Int(t
                    .div_euclid(3_600_000_000)
                    .try_into()
                    .map_err(|_| SpecError::transform("hour transform overflow"))?),
                TimestampNanos(t) => Int(t
                    .div_euclid(3_600_000_000_000)
                    .try_into()
                    .map_err(|_| SpecError::transform("hour transform overflow"))?),
                _ => bail!(SpecErrorKind::InvalidTransform, "expected timestamp"),
            },
            _ => {
                let days = match v {
                    Date(d) => *d,
                    Timestamp(t) => t
                        .div_euclid(86_400_000_000)
                        .try_into()
                        .map_err(|_| SpecError::transform("date transform overflow"))?,
                    TimestampNanos(t) => t
                        .div_euclid(86_400_000_000_000)
                        .try_into()
                        .map_err(|_| SpecError::transform("date transform overflow"))?,
                    _ => bail!(
                        SpecErrorKind::InvalidTransform,
                        "expected date or timestamp"
                    ),
                };
                if self == Self::Day {
                    return Ok(Date(days));
                }
                let date = time::Date::from_julian_day(
                    days.checked_add(2440588)
                        .ok_or_else(|| SpecError::transform("date overflow"))?,
                )
                .map_err(|e| SpecError::transform(e.to_string()))?;
                let year = date.year() - 1970;
                Int(if self == Self::Year {
                    year
                } else {
                    year * 12 + date.month() as i32 - 1
                })
            }
        })
    }
}
