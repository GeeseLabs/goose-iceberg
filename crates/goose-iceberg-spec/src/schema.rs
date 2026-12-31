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

//! Iceberg schemas. Metadata retains unprojected JSON attributes.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use time::Date;
use time::OffsetDateTime;
use time::format_description::well_known::Iso8601;
use time::format_description::well_known::Rfc3339;

use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;

const MICROS_PER_DAY: i64 = 86_400_000_000;
const NANOS_PER_MICRO: i64 = 1_000;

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
        ensure!(
            self.schema_type == "struct",
            SpecErrorKind::InvalidSchema,
            "schema type must be struct"
        );
        ensure!(
            self.schema_id >= 0,
            SpecErrorKind::InvalidSchema,
            "invalid schema ID {}",
            self.schema_id
        );
        let mut ids = BTreeSet::new();
        let mut identifiers = BTreeSet::new();
        let mut names = BTreeSet::new();
        for column in columns(&self.fields) {
            ensure!(
                (1..2147483448).contains(&column.id) && ids.insert(column.id),
                SpecErrorKind::InvalidSchema,
                "invalid or duplicate field ID {}",
                column.id
            );
            if let Some(f) = column.field {
                ensure!(
                    !f.name.is_empty() && names.insert((column.parent, &f.name)),
                    SpecErrorKind::InvalidSchema,
                    "invalid or duplicate field name"
                );
                if !f.initial_default.is_null() {
                    f.default_literal()?;
                }
                if !f.write_default.is_null() {
                    f.write_default_literal()?;
                }
            }
            if let Some(ty) = column.ty.as_primitive() {
                validate_primitive(ty)?;
                if column.required_path && !matches!(ty, "float" | "double" | "unknown" | "variant")
                {
                    identifiers.insert(column.id);
                }
            }
        }
        for id in &self.identifier_field_ids {
            ensure!(
                identifiers.remove(id),
                SpecErrorKind::InvalidSchema,
                "invalid identifier field"
            );
        }
        Ok(())
    }

    /// Highest assigned ID, including list elements and map keys and values.
    pub fn max_field_id(&self) -> i32 {
        max_field_id(&self.fields)
    }
}

pub(crate) fn max_field_id(fields: &[Field]) -> i32 {
    columns(fields).into_iter().map(|c| c.id).max().unwrap_or(0)
}

/// Iceberg encodes primitive names as strings and nested types as tagged objects.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(
    tag = "type",
    rename_all = "lowercase",
    rename_all_fields = "kebab-case"
)]
pub enum IcebergType {
    Struct {
        fields: Vec<Field>,
    },
    List {
        element_id: i32,
        element: Box<IcebergType>,
        element_required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        element_doc: Option<String>,
    },
    Map {
        key_id: i32,
        key: Box<IcebergType>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key_doc: Option<String>,
        value_id: i32,
        value: Box<IcebergType>,
        value_required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_doc: Option<String>,
    },
    #[serde(untagged)]
    Primitive(String),
}

impl IcebergType {
    pub fn as_primitive(&self) -> Option<&str> {
        match self {
            Self::Primitive(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Primitive(s) => s,
            Self::Struct { .. } => "struct",
            Self::List { .. } => "list",
            Self::Map { .. } => "map",
        }
    }
}

impl From<&str> for IcebergType {
    fn from(s: &str) -> Self {
        Self::Primitive(s.to_owned())
    }
}
impl From<String> for IcebergType {
    fn from(s: String) -> Self {
        Self::Primitive(s)
    }
}
impl fmt::Display for IcebergType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl PartialEq<str> for IcebergType {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}
impl PartialEq<&str> for IcebergType {
    fn eq(&self, other: &&str) -> bool {
        self == *other
    }
}

// Collection slots have IDs but are not named fields. A required identifier
// path can pass through required structs only, never through a collection.
pub(crate) struct Column<'a> {
    pub id: i32,
    pub parent: Option<i32>,
    pub field: Option<&'a Field>,
    ty: &'a IcebergType,
    required_path: bool,
}

pub(crate) fn columns(fields: &[Field]) -> Vec<Column<'_>> {
    fn visit<'a>(out: &mut Vec<Column<'a>>, column: Column<'a>) {
        let parent = Some(column.id);
        let required = column.required_path;
        let ty = column.ty;
        out.push(column);
        let slot = |id, ty| Column {
            id,
            parent,
            ty,
            field: None,
            required_path: false,
        };
        match ty {
            IcebergType::Primitive(_) => (),
            IcebergType::Struct { fields } => visit_fields(out, fields, parent, required),
            IcebergType::List {
                element_id,
                element,
                ..
            } => visit(out, slot(*element_id, element)),
            IcebergType::Map {
                key_id,
                key,
                value_id,
                value,
                ..
            } => {
                visit(out, slot(*key_id, key));
                visit(out, slot(*value_id, value));
            }
        }
    }
    fn visit_fields<'a>(
        out: &mut Vec<Column<'a>>,
        fields: &'a [Field],
        parent: Option<i32>,
        required: bool,
    ) {
        for field in fields {
            visit(
                out,
                Column {
                    id: field.id,
                    parent,
                    field: Some(field),
                    ty: &field.ty,
                    required_path: required && field.required,
                },
            );
        }
    }
    let mut out = Vec::new();
    visit_fields(&mut out, fields, None, true);
    out
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub struct Field {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub ty: IcebergType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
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
    TimestampNanos(i64),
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
            (Long(a), Long(b))
            | (Time(a), Time(b))
            | (Timestamp(a), Timestamp(b))
            | (TimestampNanos(a), TimestampNanos(b)) => a == b,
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

impl std::hash::Hash for Literal {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        use Literal::*;
        std::mem::discriminant(self).hash(state);
        match self {
            Null => {}
            Boolean(v) => v.hash(state),
            Int(v) | Date(v) => v.hash(state),
            Long(v) | Time(v) | Timestamp(v) | TimestampNanos(v) => v.hash(state),
            Float(v) => {
                let bits = if v.is_nan() { 0x7fc0_0000 } else { v.to_bits() };
                bits.hash(state);
            }
            Double(v) => {
                let bits = if v.is_nan() {
                    0x7ff8_0000_0000_0000
                } else {
                    v.to_bits()
                };
                bits.hash(state);
            }
            String(v) => v.hash(state),
            Binary(v) | Fixed(v) => v.hash(state),
            Uuid(v) => v.hash(state),
            Decimal(v) => v.hash(state),
        }
    }
}

impl PartialOrd for Literal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Literal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use Literal::*;
        let tag = |lit: &Self| -> u8 {
            match lit {
                Null => 0,
                Boolean(_) => 1,
                Int(_) => 2,
                Long(_) => 3,
                Float(_) => 4,
                Double(_) => 5,
                String(_) => 6,
                Binary(_) => 7,
                Fixed(_) => 8,
                Uuid(_) => 9,
                Date(_) => 10,
                Time(_) => 11,
                Timestamp(_) => 12,
                TimestampNanos(_) => 13,
                Decimal(_) => 14,
            }
        };
        let canon_f32 = |v: f32| {
            if v.is_nan() {
                f32::from_bits(0x7fc0_0000)
            } else {
                v
            }
        };
        let canon_f64 = |v: f64| {
            if v.is_nan() {
                f64::from_bits(0x7ff8_0000_0000_0000)
            } else {
                v
            }
        };
        match (self, other) {
            (Null, Null) => std::cmp::Ordering::Equal,
            (Boolean(a), Boolean(b)) => a.cmp(b),
            (Int(a), Int(b)) | (Date(a), Date(b)) => a.cmp(b),
            (Long(a), Long(b))
            | (Time(a), Time(b))
            | (Timestamp(a), Timestamp(b))
            | (TimestampNanos(a), TimestampNanos(b)) => a.cmp(b),
            (Float(a), Float(b)) => canon_f32(*a).total_cmp(&canon_f32(*b)),
            (Double(a), Double(b)) => canon_f64(*a).total_cmp(&canon_f64(*b)),
            (String(a), String(b)) => a.cmp(b),
            (Binary(a), Binary(b)) | (Fixed(a), Fixed(b)) => a.cmp(b),
            (Uuid(a), Uuid(b)) => a.cmp(b),
            (Decimal(a), Decimal(b)) => a.cmp(b),
            _ => tag(self).cmp(&tag(other)),
        }
    }
}

pub fn fixed_width(ty: &str) -> Option<usize> {
    ty.strip_prefix("fixed[")?
        .strip_suffix(']')?
        .trim()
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

fn validate_primitive(ty: &str) -> Result<()> {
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
                | "timestamp_ns"
                | "timestamptz_ns"
                | "unknown"
                | "variant"
        ) || fixed_width(ty).is_some()
            || decimal_type(ty).is_some(),
        SpecErrorKind::InvalidSchema,
        "unsupported field type {ty}"
    );
    Ok(())
}

fn can_promote(from: &IcebergType, to: &IcebergType) -> bool {
    use IcebergType::*;
    match (from, to) {
        (Struct { fields: old }, Struct { fields }) => {
            let previous: BTreeMap<_, _> = old.iter().map(|f| (f.id, f)).collect();
            fields
                .iter()
                .all(|f| f.validate_evolution(previous.get(&f.id).copied()).is_ok())
        }
        (
            List {
                element_id: a,
                element: old,
                element_required: required,
                ..
            },
            List {
                element_id: b,
                element,
                element_required,
                ..
            },
        ) => a == b && (*required || !element_required) && can_promote(old, element),
        (
            Map {
                key_id: a,
                key: old_key,
                value_id: b,
                value: old_value,
                value_required: required,
                ..
            },
            Map {
                key_id,
                key,
                value_id,
                value,
                value_required,
                ..
            },
        ) => {
            a == key_id
                && b == value_id
                && (*required || !value_required)
                && can_promote(old_key, key)
                && can_promote(old_value, value)
        }
        (Primitive(from), Primitive(to)) => {
            let (from, to) = (from.as_str(), to.as_str());
            from == to
                || matches!((from, to), ("int", "long") | ("float", "double"))
                || matches!(
                    (decimal_type(from), decimal_type(to)),
                    (Some((p, s)), Some((q, t))) if p <= q && s == t
                )
        }
        _ => false,
    }
}

fn parse_iso_timestamp_nanos(raw: &str, require_offset: bool) -> Result<i128> {
    let raw = raw.trim();
    if let Ok(dt) = OffsetDateTime::parse(raw, &Rfc3339) {
        return Ok(dt.unix_timestamp_nanos());
    }
    if !require_offset && let Ok(dt) = time::PrimitiveDateTime::parse(raw, &Iso8601::DEFAULT) {
        return Ok(dt.assume_utc().unix_timestamp_nanos());
    }
    // Also accept naive ISO-8601 timestamps without trailing offset on timestamptz when produced
    // by engines that omit `Z` in JSON defaults.
    if require_offset && let Ok(dt) = time::PrimitiveDateTime::parse(raw, &Iso8601::DEFAULT) {
        return Ok(dt.assume_utc().unix_timestamp_nanos());
    }
    Err(SpecError::schema(format!(
        "invalid ISO-8601 timestamp '{raw}'"
    )))
}

impl Field {
    pub fn new(
        id: i32,
        name: impl Into<String>,
        ty: impl Into<IcebergType>,
        required: bool,
    ) -> Self {
        Self {
            id,
            name: name.into(),
            ty: ty.into(),
            required,
            doc: None,
            initial_default: Value::Null,
            write_default: Value::Null,
        }
    }

    /// Attach column documentation text (`doc`).
    pub fn with_doc(mut self, doc: impl Into<String>) -> Self {
        self.doc = Some(doc.into());
        self
    }

    /// Attach an Iceberg v3 JSON `initial-default` value.
    pub fn with_initial_default(mut self, value: Value) -> Self {
        self.initial_default = value;
        self
    }

    /// Attach an Iceberg v3 JSON `write-default` value.
    pub fn with_write_default(mut self, value: Value) -> Self {
        self.write_default = value;
        self
    }

    /// Check an existing column's evolution or a post-creation addition.
    pub fn validate_evolution(&self, previous: Option<&Field>) -> Result<()> {
        if let Some(old) = previous {
            ensure!(
                old.required || !self.required,
                SpecErrorKind::InvalidSchema,
                "optional field {} cannot become required",
                self.id
            );
            ensure!(
                old.id == self.id
                    && can_promote(&old.ty, &self.ty)
                    && old.initial_default == self.initial_default,
                SpecErrorKind::InvalidSchema,
                "incompatible field history for {}",
                self.id
            );
        } else if self.required {
            ensure!(
                !self.initial_default.is_null() && !self.write_default.is_null(),
                SpecErrorKind::InvalidSchema,
                "new required field {} needs initial and write defaults",
                self.id
            );
        }
        Ok(())
    }

    /// Decode `self.initial_default` into a typed [`Literal`].
    pub fn default_literal(&self) -> Result<Literal> {
        self.parse_default(&self.initial_default)
    }

    /// Decode `self.write_default` into a typed [`Literal`].
    pub fn write_default_literal(&self) -> Result<Literal> {
        self.parse_default(&self.write_default)
    }

    /// Decode an Iceberg v3 JSON `initial-default` or `write-default` value into a [`Literal`].
    pub fn parse_default(&self, v: &Value) -> Result<Literal> {
        let text = || {
            v.as_str()
                .ok_or_else(|| SpecError::schema("expected string default"))
        };
        let Some(ty) = self.ty.as_primitive() else {
            ensure!(
                v.is_null(),
                SpecErrorKind::InvalidSchema,
                "non-null nested defaults are unsupported"
            );
            return Ok(Literal::Null);
        };
        validate_primitive(ty)?;
        if v.is_null() {
            return Ok(Literal::Null);
        }
        Ok(match ty {
            "boolean" => Literal::Boolean(
                v.as_bool()
                    .ok_or_else(|| SpecError::schema("expected boolean"))?,
            ),
            "int" => {
                Literal::Int(i32::deserialize(v).map_err(|e| SpecError::schema(e.to_string()))?)
            }
            "long" => Literal::Long(
                v.as_i64()
                    .ok_or_else(|| SpecError::schema("expected long"))?,
            ),
            "float" => {
                let n = v
                    .as_f64()
                    .ok_or_else(|| SpecError::schema("expected float"))?
                    as f32;
                ensure!(
                    n.is_finite(),
                    SpecErrorKind::InvalidSchema,
                    "float overflow"
                );
                Literal::Float(n)
            }
            "double" => Literal::Double(
                v.as_f64()
                    .ok_or_else(|| SpecError::schema("expected double"))?,
            ),
            "string" => Literal::String(text()?.into()),
            "uuid" => Literal::Uuid(
                uuid::Uuid::parse_str(text()?)
                    .map_err(|e| SpecError::schema(e.to_string()))?
                    .into_bytes(),
            ),
            "date" => {
                if let Some(s) = v.as_str() {
                    Literal::Date(Date::parse(s, &Iso8601::DEFAULT)?.to_julian_day() - 2440588)
                } else if let Some(days) = v.as_i64().and_then(|d| i32::try_from(d).ok()) {
                    Literal::Date(days)
                } else {
                    bail!(SpecErrorKind::InvalidSchema, "invalid date default")
                }
            }
            "time" => {
                if let Some(s) = v.as_str() {
                    let t = time::Time::parse(s, &Iso8601::DEFAULT)?;
                    Literal::Time(
                        (t - time::Time::MIDNIGHT)
                            .whole_microseconds()
                            .try_into()
                            .map_err(|_| SpecError::schema("time default overflow"))?,
                    )
                } else if let Some(us) = v.as_i64().filter(|us| (0..MICROS_PER_DAY).contains(us)) {
                    Literal::Time(us)
                } else {
                    bail!(SpecErrorKind::InvalidSchema, "invalid time default")
                }
            }
            "timestamp" | "timestamptz" => {
                if let Some(s) = v.as_str() {
                    let nanos = parse_iso_timestamp_nanos(s, ty == "timestamptz")?;
                    Literal::Timestamp(
                        nanos
                            .div_euclid(1_000)
                            .try_into()
                            .map_err(|_| SpecError::schema("timestamp default overflow"))?,
                    )
                } else if let Some(us) = v.as_i64() {
                    Literal::Timestamp(us)
                } else {
                    bail!(SpecErrorKind::InvalidSchema, "invalid timestamp default")
                }
            }
            "timestamp_ns" | "timestamptz_ns" => {
                if let Some(s) = v.as_str() {
                    let nanos = parse_iso_timestamp_nanos(s, ty == "timestamptz_ns")?;
                    Literal::TimestampNanos(
                        nanos
                            .try_into()
                            .map_err(|_| SpecError::schema("timestamp_ns default overflow"))?,
                    )
                } else if let Some(ns) = v.as_i64() {
                    Literal::TimestampNanos(ns)
                } else {
                    bail!(SpecErrorKind::InvalidSchema, "invalid timestamp_ns default")
                }
            }
            "unknown" => bail!(
                SpecErrorKind::InvalidSchema,
                "non-null unknown defaults are unsupported"
            ),
            "variant" => bail!(
                SpecErrorKind::InvalidSchema,
                "non-null variant defaults are unsupported"
            ),
            _ if ty == "binary" || fixed_width(ty).is_some() => {
                let hex = text()?;
                ensure!(
                    hex.is_ascii() && hex.len() % 2 == 0,
                    SpecErrorKind::InvalidSchema,
                    "invalid hex"
                );
                let bytes = (0..hex.len())
                    .step_by(2)
                    .map(|i| {
                        u8::from_str_radix(&hex[i..i + 2], 16)
                            .map_err(|e| SpecError::schema(e.to_string()))
                    })
                    .collect::<Result<Vec<_>>>()?;
                if ty == "binary" {
                    Literal::Binary(bytes)
                } else {
                    ensure!(
                        Some(bytes.len()) == fixed_width(ty),
                        SpecErrorKind::InvalidSchema,
                        "wrong fixed length"
                    );
                    Literal::Fixed(bytes)
                }
            }
            _ => {
                let Some((precision, scale)) = decimal_type(ty) else {
                    bail!(SpecErrorKind::InvalidSchema, "invalid decimal")
                };
                let raw = text()?;
                let (whole, frac) = raw.split_once('.').unwrap_or((raw, ""));
                ensure!(
                    frac.len() == scale as usize
                        && !whole.trim_start_matches('-').is_empty()
                        && frac.bytes().all(|b| b.is_ascii_digit()),
                    SpecErrorKind::InvalidSchema,
                    "invalid decimal"
                );
                let n = format!("{whole}{frac}")
                    .parse::<i128>()
                    .map_err(|e| SpecError::schema(e.to_string()))?;
                ensure!(
                    n.unsigned_abs() < 10u128.pow(precision.into()),
                    SpecErrorKind::InvalidSchema,
                    "decimal overflow"
                );
                Literal::Decimal(n)
            }
        })
    }
}

/// Converts a microsecond timestamp bound to an inclusive nanosecond bound (`+999 ns` when
/// `upper` is `true`, clamped to `[i64::MIN, i64::MAX]`) so manifest bounds computed in
/// microseconds still enclose every sub-microsecond nanosecond value in the data file.
pub fn timestamp_micros_to_nanos_bound(micros: i64, upper: bool) -> i64 {
    let nanos = i128::from(micros) * i128::from(NANOS_PER_MICRO);
    let nanos = if upper {
        nanos + i128::from(NANOS_PER_MICRO - 1)
    } else {
        nanos
    };
    nanos.clamp(i64::MIN.into(), i64::MAX.into()) as i64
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
        Literal::Long(v)
        | Literal::Time(v)
        | Literal::Timestamp(v)
        | Literal::TimestampNanos(v) => v.to_le_bytes().to_vec(),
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
        "timestamp_ns" | "timestamptz_ns" if bytes.len() == 8 => Some(Literal::TimestampNanos(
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
