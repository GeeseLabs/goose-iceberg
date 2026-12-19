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

//! Flat Iceberg schemas. Metadata retains unprojected JSON attributes.
use std::collections::BTreeSet;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use time::Date;
use time::OffsetDateTime;
use time::format_description::well_known::Iso8601;
use time::format_description::well_known::Rfc3339;

fn default_struct_type() -> String {
    "struct".to_owned()
}

/// An Apache Iceberg struct schema shared by tables and views.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub struct Schema {
    #[serde(rename = "type", default = "default_struct_type")]
    pub schema_type: String,
    pub schema_id: i32,
    pub fields: Vec<Field>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub identifier_field_ids: Vec<i32>,
}

impl Schema {
    /// Construct a new struct schema with the given schema ID and fields.
    pub fn new(schema_id: i32, fields: Vec<Field>) -> Self {
        Self {
            schema_type: default_struct_type(),
            schema_id,
            fields,
            identifier_field_ids: Vec::new(),
        }
    }

    /// Return whether two schemas have identical structure, ignoring `schema_id`.
    pub fn same_structure(&self, other: &Self) -> bool {
        self.schema_type == other.schema_type
            && self.fields == other.fields
            && self.identifier_field_ids == other.identifier_field_ids
    }

    /// Validate Iceberg schema invariants: struct type, non-negative schema ID,
    /// unique valid field IDs/names/types, and valid identifier field IDs.
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema_type == "struct", "schema type must be struct");
        ensure!(self.schema_id >= 0, "invalid schema ID {}", self.schema_id);
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        for f in &self.fields {
            ensure!(
                f.id > 0
                    && f.id < 2147483448
                    && ids.insert(f.id)
                    && !f.name.is_empty()
                    && names.insert(&f.name),
                "invalid field ID or name"
            );
            f.default_literal()?;
            f.parse_default(&f.write_default)?;
        }
        let mut seen_ident = BTreeSet::new();
        for &id in &self.identifier_field_ids {
            ensure!(
                id >= 0
                    && seen_ident.insert(id)
                    && self.fields.iter().any(|f| f.id == id
                        && f.required
                        && !matches!(f.ty.as_str(), "float" | "double")),
                "invalid identifier field"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub struct Field {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub ty: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub initial_default: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub write_default: Value,
}

#[derive(Clone, Debug)]
pub enum Literal {
    Null,
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    Binary(Vec<u8>),
    Fixed(Vec<u8>),
    Uuid([u8; 16]),
    Date(i32),
    Time(i64),
    Timestamp(i64),
    Decimal(i128),
}

// Iceberg partition equality distinguishes signed zero but treats every
// representation of NaN as a single value of the corresponding type.
impl PartialEq for Literal {
    fn eq(&self, other: &Self) -> bool {
        use Literal::*;
        match (self, other) {
            (Null, Null) => true,
            (Boolean(a), Boolean(b)) => a == b,
            (Int(a), Int(b)) | (Date(a), Date(b)) => a == b,
            (Long(a), Long(b)) | (Time(a), Time(b)) | (Timestamp(a), Timestamp(b)) => a == b,
            (Float(a), Float(b)) => a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan()),
            (Double(a), Double(b)) => a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan()),
            (String(a), String(b)) => a == b,
            (Binary(a), Binary(b)) | (Fixed(a), Fixed(b)) => a == b,
            (Uuid(a), Uuid(b)) => a == b,
            (Decimal(a), Decimal(b)) => a == b,
            _ => false,
        }
    }
}
impl Eq for Literal {}

pub fn fixed_width(ty: &str) -> Option<usize> {
    ty.strip_prefix("fixed[")?
        .strip_suffix(']')?
        .parse::<usize>()
        .ok()
        .filter(|n| *n > 0 && *n <= i32::MAX as usize)
}
pub fn decimal_type(ty: &str) -> Option<(u8, i8)> {
    let (p, s) = ty
        .strip_prefix("decimal(")?
        .strip_suffix(')')?
        .split_once(',')?;
    let (p, s) = (p.trim().parse::<u8>().ok()?, s.trim().parse::<i8>().ok()?);
    ((1..=38).contains(&p) && (0..=p as i8).contains(&s)).then_some((p, s))
}

pub(crate) fn can_promote(from: &str, to: &str) -> bool {
    from == to
        || matches!((from, to), ("int", "long") | ("float", "double"))
        || matches!((decimal_type(from),decimal_type(to)),
            (Some((p,s)), Some((q,t))) if p <= q && s == t)
}

impl Field {
    pub fn new(id: i32, name: impl Into<String>, ty: impl Into<String>, required: bool) -> Self {
        Self {
            id,
            name: name.into(),
            ty: ty.into(),
            required,
            initial_default: Value::Null,
            write_default: Value::Null,
        }
    }
    /// Check an existing column's evolution or a post-creation addition.
    pub fn validate_evolution(&self, previous: Option<&Field>) -> Result<()> {
        if let Some(old) = previous {
            ensure!(
                old.required || !self.required,
                "optional field {} cannot become required",
                self.id
            );
            ensure!(
                old.id == self.id
                    && can_promote(&old.ty, &self.ty)
                    && old.initial_default == self.initial_default,
                "incompatible field history for {}",
                self.id
            );
        } else if self.required {
            ensure!(
                !self.initial_default.is_null() && !self.write_default.is_null(),
                "new required field {} needs initial and write defaults",
                self.id
            );
        }
        Ok(())
    }

    pub fn default_literal(&self) -> Result<Literal> {
        self.parse_default(&self.initial_default)
    }
    pub(crate) fn parse_default(&self, v: &Value) -> Result<Literal> {
        let text = || v.as_str().context("expected string default");
        let ty = self.ty.as_str();
        ensure!(
            matches!(
                ty,
                "boolean"
                    | "int"
                    | "long"
                    | "float"
                    | "double"
                    | "string"
                    | "binary"
                    | "uuid"
                    | "date"
                    | "time"
                    | "timestamp"
                    | "timestamptz"
            ) || fixed_width(ty).is_some()
                || decimal_type(ty).is_some(),
            "unsupported field type {ty}"
        );
        if v.is_null() {
            return Ok(Literal::Null);
        }
        Ok(match ty {
            "boolean" => Literal::Boolean(v.as_bool().context("expected boolean")?),
            "int" => Literal::Int(serde_json::from_value(v.clone())?),
            "long" => Literal::Long(v.as_i64().context("expected long")?),
            "float" => {
                let n = v.as_f64().context("expected float")? as f32;
                ensure!(n.is_finite(), "float overflow");
                Literal::Float(n)
            }
            "double" => Literal::Double(v.as_f64().context("expected double")?),
            "string" => Literal::String(text()?.into()),
            "uuid" => Literal::Uuid(uuid::Uuid::parse_str(text()?)?.into_bytes()),
            "date" => {
                Literal::Date(Date::parse(text()?, &Iso8601::DEFAULT)?.to_julian_day() - 2440588)
            }
            "time" => {
                let t = time::Time::parse(text()?, &Iso8601::DEFAULT)?;
                Literal::Time((t - time::Time::MIDNIGHT).whole_microseconds().try_into()?)
            }
            "timestamp" | "timestamptz" => {
                let t = if ty == "timestamp" {
                    time::PrimitiveDateTime::parse(text()?, &Iso8601::DEFAULT)?.assume_utc()
                } else {
                    OffsetDateTime::parse(text()?, &Rfc3339)?
                };
                Literal::Timestamp(t.unix_timestamp_nanos().div_euclid(1000).try_into()?)
            }
            _ if ty == "binary" || fixed_width(ty).is_some() => {
                let hex = text()?;
                ensure!(hex.is_ascii() && hex.len() % 2 == 0, "invalid hex");
                let bytes = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
                    .collect::<Result<Vec<_>, _>>()?;
                if ty == "binary" {
                    Literal::Binary(bytes)
                } else {
                    ensure!(Some(bytes.len()) == fixed_width(ty), "wrong fixed length");
                    Literal::Fixed(bytes)
                }
            }
            _ => {
                let Some((precision, scale)) = decimal_type(ty) else {
                    bail!("invalid decimal")
                };
                let raw = text()?;
                let (whole, frac) = raw.split_once('.').unwrap_or((raw, ""));
                ensure!(
                    frac.len() == scale as usize
                        && !whole.trim_start_matches('-').is_empty()
                        && frac.bytes().all(|b| b.is_ascii_digit()),
                    "invalid decimal"
                );
                let n = format!("{whole}{frac}").parse::<i128>()?;
                ensure!(
                    n.unsigned_abs() < 10u128.pow(precision.into()),
                    "decimal overflow"
                );
                Literal::Decimal(n)
            }
        })
    }
}

/// Encodes an unscaled two's-complement decimal integer in minimal big-endian bytes
/// (Apache Iceberg Appendix D single-value & Avro decimal representation).
pub fn decimal_to_be_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start + 1 < bytes.len()
        && ((bytes[start] == 0x00 && (bytes[start + 1] & 0x80) == 0)
            || (bytes[start] == 0xff && (bytes[start + 1] & 0x80) != 0))
    {
        start += 1;
    }
    bytes[start..].to_vec()
}

/// Decodes a signed big-endian two's-complement decimal integer (1..=16 bytes).
pub fn decimal_from_be_bytes(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if (bytes[0] & 0x80) != 0 { 0xff } else { 0x00 };
    let mut buf = [fill; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buf))
}

/// Encodes a [`Literal`] using Apache Iceberg Appendix D single-value binary serialization
/// (for manifest `lower_bounds` / `upper_bounds` and partition summaries).
pub fn encode_bound(value: &Literal) -> Option<Vec<u8>> {
    Some(match value {
        Literal::Null => return None,
        Literal::Boolean(b) => vec![u8::from(*b)],
        Literal::Int(v) | Literal::Date(v) => v.to_le_bytes().to_vec(),
        Literal::Long(v) | Literal::Time(v) | Literal::Timestamp(v) => v.to_le_bytes().to_vec(),
        Literal::Float(v) => v.to_le_bytes().to_vec(),
        Literal::Double(v) => v.to_le_bytes().to_vec(),
        Literal::String(s) => s.as_bytes().to_vec(),
        Literal::Binary(b) | Literal::Fixed(b) => b.clone(),
        Literal::Uuid(u) => u.to_vec(),
        Literal::Decimal(v) => decimal_to_be_bytes(*v),
    })
}

/// Decodes Apache Iceberg Appendix D single-value binary bytes into a [`Literal`] with strict
/// byte-length and decimal-precision validation.
pub fn decode_bound(bytes: &[u8], ty: &str) -> Option<Literal> {
    match ty {
        "boolean" if bytes.len() == 1 => Some(Literal::Boolean(bytes[0] != 0)),
        "int" if bytes.len() == 4 => Some(Literal::Int(i32::from_le_bytes(bytes.try_into().ok()?))),
        "date" if bytes.len() == 4 => {
            Some(Literal::Date(i32::from_le_bytes(bytes.try_into().ok()?)))
        }
        "long" if bytes.len() == 8 => {
            Some(Literal::Long(i64::from_le_bytes(bytes.try_into().ok()?)))
        }
        "time" if bytes.len() == 8 => {
            Some(Literal::Time(i64::from_le_bytes(bytes.try_into().ok()?)))
        }
        "timestamp" | "timestamptz" if bytes.len() == 8 => Some(Literal::Timestamp(
            i64::from_le_bytes(bytes.try_into().ok()?),
        )),
        "float" if bytes.len() == 4 => {
            Some(Literal::Float(f32::from_le_bytes(bytes.try_into().ok()?)))
        }
        "double" if bytes.len() == 8 => {
            Some(Literal::Double(f64::from_le_bytes(bytes.try_into().ok()?)))
        }
        "string" => Some(Literal::String(std::str::from_utf8(bytes).ok()?.to_owned())),
        "binary" => Some(Literal::Binary(bytes.to_vec())),
        "uuid" if bytes.len() == 16 => Some(Literal::Uuid(bytes.try_into().ok()?)),
        _ if fixed_width(ty).is_some_and(|w| bytes.len() == w) => {
            Some(Literal::Fixed(bytes.to_vec()))
        }
        _ => {
            let (precision, _scale) = decimal_type(ty)?;
            let value = decimal_from_be_bytes(bytes)?;
            let max = 10u128.checked_pow(precision.into())?;
            (value.unsigned_abs() < max).then_some(Literal::Decimal(value))
        }
    }
}
