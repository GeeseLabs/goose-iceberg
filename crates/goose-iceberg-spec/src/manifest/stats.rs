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

//! Optional Iceberg column statistics and manifest-list partition summaries.
use super::*;

/// Optional per-column file metrics and bounds stored in an Iceberg manifest entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnStats {
    pub column_sizes: BTreeMap<i32, u64>,
    pub value_counts: BTreeMap<i32, u64>,
    pub null_value_counts: BTreeMap<i32, u64>,
    pub nan_value_counts: BTreeMap<i32, u64>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

impl ColumnStats {
    pub fn is_empty(&self) -> bool {
        self.column_sizes.is_empty()
            && self.value_counts.is_empty()
            && self.null_value_counts.is_empty()
            && self.nan_value_counts.is_empty()
            && self.lower_bounds.is_empty()
            && self.upper_bounds.is_empty()
    }
}

/// Optional per-partition-field summary stored in an Iceberg manifest list entry.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartitionFieldSummary {
    pub contains_null: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contains_nan: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lower_bound: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upper_bound: Option<Vec<u8>>,
}

fn map_field(id: u32, name: &str, key_id: u32, value_type: &str) -> Value {
    let pair = format!("k{key_id}_v{}", key_id + 1);
    json!({
        "field-id": id,
        "name": name,
        "type": [
            "null",
            {
                "type": "array",
                "logicalType": "map",
                "items": record(&pair, vec![
                    field(key_id, "key", "int"),
                    field(key_id + 1, "value", value_type),
                ]),
            }
        ],
        "default": null,
    })
}

pub(super) fn entry_stats_fields() -> Vec<Value> {
    vec![
        map_field(108, "column_sizes", 117, "long"),
        map_field(109, "value_counts", 119, "long"),
        map_field(110, "null_value_counts", 121, "long"),
        map_field(137, "nan_value_counts", 138, "long"),
        map_field(125, "lower_bounds", 126, "bytes"),
        map_field(128, "upper_bounds", 129, "bytes"),
    ]
}

pub(super) fn list_partitions_field() -> Value {
    json!({
        "field-id": 507,
        "name": "partitions",
        "type": [
            "null",
            {
                "type": "array",
                "element-id": 508,
                "items": record(
                    "r508",
                    vec![
                        field(509, "contains_null", "boolean"),
                        opt(518, "contains_nan", "boolean"),
                        opt(510, "lower_bound", "bytes"),
                        opt(511, "upper_bound", "bytes"),
                    ],
                ),
            }
        ],
        "default": null,
    })
}

fn take_member(record: &mut Datum, key: &str) -> Option<Datum> {
    let Datum::Record(items) = record else {
        return None;
    };
    let (_, value) = items.iter_mut().find(|(name, _)| name == key)?;
    Some(std::mem::replace(value, Datum::Null))
}

fn unwrap_optional(datum: Datum) -> Result<Option<Datum>> {
    match datum {
        Datum::Null => Ok(None),
        Datum::Union(_, inner) => match *inner {
            Datum::Null => Ok(None),
            other => Ok(Some(other)),
        },
        other => Ok(Some(other)),
    }
}

fn read_metric_map(datum: Option<Datum>, field_name: &str) -> Result<BTreeMap<i32, u64>> {
    let Some(datum) = datum else {
        return Ok(BTreeMap::new());
    };
    let Some(inner) = unwrap_optional(datum)? else {
        return Ok(BTreeMap::new());
    };
    let Datum::Array(items) = inner else {
        anyhow::bail!("invalid Avro map for {field_name}");
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Datum::Record(fields) = item else {
            anyhow::bail!("invalid Avro map entry in {field_name}");
        };
        let mut key = None;
        let mut value = None;
        for (name, v) in fields {
            match (name.as_str(), v) {
                ("key", Datum::Int(k)) => key = Some(k),
                ("value", Datum::Long(n)) => value = Some(n),
                _ => {}
            }
        }
        let k = key.with_context(|| format!("missing key in {field_name}"))?;
        let v = value.with_context(|| format!("missing value in {field_name}"))?;
        ensure!(k >= 0, "invalid field ID in {field_name}");
        let v = u64::try_from(v).with_context(|| format!("negative count in {field_name}"))?;
        ensure!(
            out.insert(k, v).is_none(),
            "duplicate field ID {k} in {field_name}"
        );
    }
    Ok(out)
}

fn read_bound_map(datum: Option<Datum>, field_name: &str) -> Result<BTreeMap<i32, Vec<u8>>> {
    let Some(datum) = datum else {
        return Ok(BTreeMap::new());
    };
    let Some(inner) = unwrap_optional(datum)? else {
        return Ok(BTreeMap::new());
    };
    let Datum::Array(items) = inner else {
        anyhow::bail!("invalid Avro map for {field_name}");
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Datum::Record(fields) = item else {
            anyhow::bail!("invalid Avro map entry in {field_name}");
        };
        let mut key = None;
        let mut value = None;
        for (name, v) in fields {
            match (name.as_str(), v) {
                ("key", Datum::Int(k)) => key = Some(k),
                ("value", Datum::Bytes(b)) => value = Some(b),
                _ => {}
            }
        }
        let k = key.with_context(|| format!("missing key in {field_name}"))?;
        let b = value.with_context(|| format!("missing value in {field_name}"))?;
        ensure!(k >= 0, "invalid field ID in {field_name}");
        ensure!(
            out.insert(k, b).is_none(),
            "duplicate field ID {k} in {field_name}"
        );
    }
    Ok(out)
}

pub(super) fn read_entry_stats(datum: &mut Datum) -> Result<ColumnStats> {
    let Datum::Record(entry_fields) = datum else {
        anyhow::bail!("invalid manifest entry record");
    };
    let data_file = &mut entry_fields
        .iter_mut()
        .find(|(name, _)| name == "data_file")
        .context("missing data_file")?
        .1;
    let column_sizes = read_metric_map(take_member(data_file, "column_sizes"), "column_sizes")?;
    let value_counts = read_metric_map(take_member(data_file, "value_counts"), "value_counts")?;
    let null_value_counts = read_metric_map(
        take_member(data_file, "null_value_counts"),
        "null_value_counts",
    )?;
    let nan_value_counts = read_metric_map(
        take_member(data_file, "nan_value_counts"),
        "nan_value_counts",
    )?;
    let lower_bounds = read_bound_map(take_member(data_file, "lower_bounds"), "lower_bounds")?;
    let upper_bounds = read_bound_map(take_member(data_file, "upper_bounds"), "upper_bounds")?;
    Ok(ColumnStats {
        column_sizes,
        value_counts,
        null_value_counts,
        nan_value_counts,
        lower_bounds,
        upper_bounds,
    })
}

fn write_metric_map(body: &mut Avro, map: &BTreeMap<i32, u64>, field_name: &str) -> Result<()> {
    if map.is_empty() {
        body.long(0);
        return Ok(());
    }
    body.long(1);
    body.long(map.len() as u64);
    for (&k, &v) in map {
        ensure!(k >= 0, "invalid field ID in {field_name}");
        ensure!(v <= i64::MAX as u64, "statistic overflow in {field_name}");
        body.long(i64::from(k) as u64);
        body.long(v);
    }
    body.long(0);
    Ok(())
}

fn write_bound_map(body: &mut Avro, map: &BTreeMap<i32, Vec<u8>>, field_name: &str) -> Result<()> {
    if map.is_empty() {
        body.long(0);
        return Ok(());
    }
    body.long(1);
    body.long(map.len() as u64);
    for (&k, v) in map {
        ensure!(k >= 0, "invalid field ID in {field_name}");
        body.long(i64::from(k) as u64);
        body.bytes(v);
    }
    body.long(0);
    Ok(())
}

pub(super) fn write_entry_stats(body: &mut Avro, stats: &ColumnStats) -> Result<()> {
    write_metric_map(body, &stats.column_sizes, "column_sizes")?;
    write_metric_map(body, &stats.value_counts, "value_counts")?;
    write_metric_map(body, &stats.null_value_counts, "null_value_counts")?;
    write_metric_map(body, &stats.nan_value_counts, "nan_value_counts")?;
    write_bound_map(body, &stats.lower_bounds, "lower_bounds")?;
    write_bound_map(body, &stats.upper_bounds, "upper_bounds")?;
    Ok(())
}

pub(super) fn read_partition_summaries(
    datum: &mut Datum,
) -> Result<Option<Vec<PartitionFieldSummary>>> {
    let Some(raw) = take_member(datum, "partitions") else {
        return Ok(None);
    };
    let Some(inner) = unwrap_optional(raw)? else {
        return Ok(None);
    };
    let Datum::Array(items) = inner else {
        anyhow::bail!("invalid Avro partitions summary");
    };
    let mut summaries = Vec::with_capacity(items.len());
    for item in items {
        let Datum::Record(fields) = item else {
            anyhow::bail!("invalid partition summary record");
        };
        let mut contains_null = None;
        let mut contains_nan = None;
        let mut lower_bound = None;
        let mut upper_bound = None;
        for (name, v) in fields {
            match name.as_str() {
                "contains_null" => {
                    let Datum::Boolean(b) = v else {
                        anyhow::bail!("invalid contains_null");
                    };
                    contains_null = Some(b);
                }
                "contains_nan" => match unwrap_optional(v)? {
                    None => {}
                    Some(Datum::Boolean(b)) => contains_nan = Some(b),
                    _ => anyhow::bail!("invalid contains_nan"),
                },
                "lower_bound" => match unwrap_optional(v)? {
                    None => {}
                    Some(Datum::Bytes(b)) => lower_bound = Some(b),
                    _ => anyhow::bail!("invalid lower_bound"),
                },
                "upper_bound" => match unwrap_optional(v)? {
                    None => {}
                    Some(Datum::Bytes(b)) => upper_bound = Some(b),
                    _ => anyhow::bail!("invalid upper_bound"),
                },
                _ => {}
            }
        }
        summaries.push(PartitionFieldSummary {
            contains_null: contains_null.context("missing contains_null")?,
            contains_nan,
            lower_bound,
            upper_bound,
        });
    }
    Ok(Some(summaries))
}

pub(super) fn write_partition_summaries(
    body: &mut Avro,
    summaries: Option<&[PartitionFieldSummary]>,
) {
    let Some(summaries) = summaries else {
        body.long(0);
        return;
    };
    body.long(1);
    if !summaries.is_empty() {
        body.long(summaries.len() as u64);
        for s in summaries {
            body.bool(s.contains_null);
            match s.contains_nan {
                None => body.long(0),
                Some(b) => {
                    body.long(1);
                    body.bool(b);
                }
            }
            match &s.lower_bound {
                None => body.long(0),
                Some(b) => {
                    body.long(1);
                    body.bytes(b);
                }
            }
            match &s.upper_bound {
                None => body.long(0),
                Some(b) => {
                    body.long(1);
                    body.bytes(b);
                }
            }
        }
    }
    body.long(0);
}
