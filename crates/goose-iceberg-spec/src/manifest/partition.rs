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

//! Keep partition datums out of JSON so non-finite values and signed zero
//! survive decoding. The manifest writer determines the physical Avro type.
use std::fmt::Write as _;

use super::*;
use crate::decimal_type;
use crate::fixed_width;
use crate::transform::Transform;

/// Maps Iceberg partition field `(field_id, logical_name)` pairs to collision-free valid Avro
/// field identifiers using Apache Iceberg `_xHH` hex escaping.
///
/// Reserves all logical names up front so an escaped name can never shadow an existing legal
/// field name in the same `r102` partition record.
pub fn avro_partition_names<'a>(fields: impl IntoIterator<Item = (i32, &'a str)>) -> Vec<String> {
    let entries: Vec<(i32, &'a str)> = fields.into_iter().collect();
    let reserved: BTreeSet<String> = entries.iter().map(|(_, n)| (*n).to_owned()).collect();
    let mut emitted = BTreeSet::new();
    entries
        .into_iter()
        .map(|(field_id, raw)| {
            let mut name = String::new();
            for ch in raw.chars() {
                if name.is_empty() && ch.is_ascii_digit() {
                    name.push('_');
                }
                if ch.is_ascii_alphanumeric() || ch == '_' {
                    name.push(ch);
                } else {
                    let _ = write!(name, "_x{:02X}", u32::from(ch));
                }
            }
            if name.is_empty() {
                name.push('_');
            }
            let needs_suffix = if name == raw {
                !emitted.insert(name.clone())
            } else {
                reserved.contains(&name) || !emitted.insert(name.clone())
            };
            if needs_suffix {
                let _ = write!(name, "_{}", field_id.unsigned_abs());
                while reserved.contains(&name) || !emitted.insert(name.clone()) {
                    name.push('_');
                }
            }
            name
        })
        .collect()
}

pub(super) struct PartitionField<'a> {
    pub id: u64,
    pub schema: Value,
    pub dropped_source: bool,
    name: &'a str,
    writer: &'a str,
    promoted: &'a str,
}

/// Minimal signed two's-complement byte width required to represent `precision` decimal digits
/// (Apache Iceberg Avro `fixed` decimal representation).
pub fn decimal_fixed_width(precision: u8) -> usize {
    let bits = 128 - (10u128.pow(precision.into()) - 1).leading_zeros();
    (bits + 1).div_ceil(8) as usize
}

pub(super) fn decimal_width(precision: u8) -> usize {
    decimal_fixed_width(precision)
}

impl<'a> PartitionField<'a> {
    pub fn resolve(
        table: &'a Table,
        writer_schema: &'a Value,
        spec: &'a Value,
    ) -> Result<Vec<Self>> {
        let specs = spec["fields"]
            .as_array()
            .context("missing partition fields")?;
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        let schema_id = i32::try_from(number(writer_schema, "schema-id")?)?;
        let sources = crate::schema::columns(table.schema_fields(schema_id)?);
        let mut raw_pairs = Vec::with_capacity(specs.len());
        for f in specs {
            let id = i32::try_from(number(f, "field-id")?)?;
            let name = string(f, "name")?;
            raw_pairs.push((id, name));
        }
        let avro_names = avro_partition_names(raw_pairs);
        let mut fields = Vec::with_capacity(specs.len());
        for (f, avro_name) in specs.iter().zip(avro_names) {
            let source_id = i32::try_from(
                f["source-id"]
                    .as_i64()
                    .context("missing partition source-id")?,
            )?;
            let historical = table.historical_field(source_id)?;
            let current_source = sources
                .iter()
                .find(|s| s.id == source_id)
                .and_then(|s| s.field);
            let dropped_source = current_source.is_none();
            let source = current_source.unwrap_or(historical);
            let name = string(f, "name")?;
            let id = number(f, "field-id")?;
            let transform = string(f, "transform")?.parse::<Transform>()?;
            let writer = transform.result_type(&source.ty)?;
            let promoted = transform.result_type(&historical.ty)?;
            let avro = match writer {
                "date" => json!({"type": "int", "logicalType": "date"}),
                "time" => json!({"type": "long", "logicalType": "time-micros"}),
                "timestamp" => {
                    json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": false})
                }
                "timestamptz" => {
                    json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": true})
                }
                "timestamp_ns" => {
                    json!({"type": "long", "logicalType": "timestamp-nanos", "adjust-to-utc": false})
                }
                "timestamptz_ns" => {
                    json!({"type": "long", "logicalType": "timestamp-nanos", "adjust-to-utc": true})
                }
                "binary" => json!("bytes"),
                "uuid" => {
                    json!({"type":"fixed","name":format!("uuid_{id}"),"size":16,"logicalType":"uuid"})
                }
                "int" | "long" | "float" | "double" | "string" | "boolean" => json!(writer),
                _ => {
                    if let Some(width) = fixed_width(writer) {
                        json!({"type":"fixed","name":format!("fixed_{id}"),"size":width})
                    } else {
                        let (precision, scale) =
                            decimal_type(writer).context("unsupported partition source type")?;
                        json!({"type":"fixed","name":format!("decimal_{id}"),"size":decimal_width(precision),
                        "logicalType":"decimal","precision":precision,"scale":scale})
                    }
                }
            };
            let schema =
                json!({"name":avro_name,"field-id":id,"type":["null",avro],"default":null});
            fields.push(Self {
                id,
                schema,
                dropped_source,
                name,
                writer,
                promoted,
            });
        }
        Ok(fields)
    }

    fn literal(&self, value: &Datum, avro_decimal_precision: Option<u8>) -> Result<Literal> {
        use Literal::*;
        let Datum::Union(_, value) = value else {
            bail!("expected optional partition value")
        };
        Ok(match (self.writer, value.as_ref()) {
            (_, Datum::Null) => Null,
            ("int", Datum::Int(n)) if self.promoted == "long" => Long((*n).into()),
            ("int", Datum::Int(n)) => Int(*n),
            ("long", Datum::Int(n)) if self.dropped_source => Long((*n).into()),
            ("long", Datum::Long(n)) => Long(*n),
            ("float", Datum::Float(x)) if self.promoted == "double" => Double((*x).into()),
            ("float", Datum::Float(x)) => Float(*x),
            ("double", Datum::Float(x)) if self.dropped_source => Double((*x).into()),
            ("double", Datum::Double(x)) => Double(*x),
            ("date", Datum::Int(n) | Datum::Date(n)) => Date(*n),
            ("time", Datum::Long(n) | Datum::TimeMicros(n)) => Time(*n),
            (
                "timestamp",
                Datum::Long(n) | Datum::TimestampMicros(n) | Datum::LocalTimestampMicros(n),
            ) => Timestamp(*n),
            ("timestamptz", Datum::Long(n) | Datum::TimestampMicros(n)) => Timestamp(*n),
            (
                "timestamp_ns",
                Datum::Long(n) | Datum::TimestampNanos(n) | Datum::LocalTimestampNanos(n),
            ) => TimestampNanos(*n),
            ("timestamptz_ns", Datum::Long(n) | Datum::TimestampNanos(n)) => TimestampNanos(*n),
            ("boolean", Datum::Boolean(v)) => Boolean(*v),
            ("string", Datum::String(s)) => String(s.clone()),
            ("binary", Datum::Bytes(b)) => Binary(b.clone()),
            ("uuid", Datum::Uuid(u)) => Uuid(*u.as_bytes()),
            (ty, Datum::Fixed(width, bytes)) => {
                ensure!(
                    Some(*width) == fixed_width(ty) && *width == bytes.len(),
                    "incorrect fixed width"
                );
                Fixed(bytes.clone())
            }
            (ty, Datum::Decimal(d)) => {
                let (target_p, _) = decimal_type(ty).context("unexpected decimal")?;
                let p = avro_decimal_precision.unwrap_or(target_p);
                let bytes = Vec::<u8>::try_from(d)?;
                ensure!(bytes.len() == decimal_width(p), "incorrect decimal width");
                let mut signed = [if bytes[0] & 128 == 0 { 0 } else { 255 }; 16];
                signed[16 - bytes.len()..].copy_from_slice(&bytes);
                let n = i128::from_be_bytes(signed);
                ensure!(n.unsigned_abs() < 10u128.pow(p.into()), "decimal overflow");
                Decimal(n)
            }
            _ => bail!("invalid partition value"),
        })
    }
}

/// Define each named fixed type once. UUID and fixed[16] have different
/// logical types even though they occupy the same number of bytes.
pub(super) fn writer_schema(fields: Vec<PartitionField<'_>>) -> Vec<Value> {
    let mut names = BTreeMap::new();
    fields
        .into_iter()
        .map(|mut field| {
            let ty = &mut field.schema["type"][1];
            if ty["type"] == "fixed" {
                let name = names
                    .entry(field.writer)
                    .or_insert_with(|| ty["name"].clone());
                if name != &ty["name"] {
                    *ty = name.clone();
                }
            }
            field.schema
        })
        .collect()
}

pub(super) fn read(
    datum: &mut Datum,
    fields: &[PartitionField<'_>],
    r102: &R102Info,
) -> Result<BTreeMap<String, Literal>> {
    fn member<'a>(record: &'a mut Datum, key: &str) -> Result<&'a mut Datum> {
        let Datum::Record(items) = record else {
            bail!("invalid record")
        };
        Ok(&mut items
            .iter_mut()
            .find(|(name, _)| name == key)
            .context("missing record member")?
            .1)
    }
    let partition = member(member(datum, "data_file")?, "partition")?;
    let Datum::Record(items) = std::mem::replace(partition, Datum::Null) else {
        bail!("invalid partition record")
    };
    ensure!(items.len() == fields.len(), "wrong partition width");
    let items: BTreeMap<_, _> = items.into_iter().collect();
    fields
        .iter()
        .map(|f| {
            let key = r102
                .names
                .get(&f.id)
                .map(String::as_str)
                .context("missing partition field in Avro schema")?;
            let value = items.get(key).context("missing partition value")?;
            let avro_p = r102.decimal_precisions.get(&f.id).copied();
            Ok((f.name.to_owned(), f.literal(value, avro_p)?))
        })
        .collect()
}

pub(super) fn write(
    body: &mut Avro,
    fields: &[PartitionField<'_>],
    values: &BTreeMap<String, Literal>,
) -> Result<()> {
    use Literal::*;
    ensure!(fields.len() == values.len(), "wrong partition width");
    for f in fields {
        let v = values.get(f.name).context("missing partition field")?;
        body.long(u64::from(!matches!(v, Null)));
        match (f.writer, v) {
            (_, Null) => (),
            ("int", Int(n)) | ("date", Date(n)) => body.long(i64::from(*n) as u64),
            ("long", Int(n)) => body.long(i64::from(*n) as u64),
            ("long", Long(n))
            | ("time", Time(n))
            | ("timestamp" | "timestamptz", Timestamp(n))
            | ("timestamp_ns" | "timestamptz_ns", TimestampNanos(n)) => body.long(*n as u64),
            ("string", String(s)) => body.string(s),
            ("boolean", Boolean(v)) => body.0.push(u8::from(*v)),
            ("float", Float(x)) => body.0.extend(x.to_le_bytes()),
            ("double", Float(x)) => body.0.extend(f64::from(*x).to_le_bytes()),
            ("double", Double(x)) => body.0.extend(x.to_le_bytes()),
            ("binary", Binary(bytes)) => {
                body.long(bytes.len() as u64);
                body.0.extend(bytes);
            }
            ("uuid", Uuid(bytes)) => body.0.extend(bytes),
            (ty, Fixed(bytes)) => {
                ensure!(
                    fixed_width(ty) == Some(bytes.len()),
                    "incorrect fixed width"
                );
                body.0.extend(bytes);
            }
            (ty, Decimal(n)) => {
                let (p, _) = decimal_type(ty).context("unexpected decimal")?;
                ensure!(n.unsigned_abs() < 10u128.pow(p.into()), "decimal overflow");
                body.0.extend(&n.to_be_bytes()[16 - decimal_width(p)..]);
            }
            _ => bail!("invalid partition type for {}", f.name),
        }
    }
    Ok(())
}
