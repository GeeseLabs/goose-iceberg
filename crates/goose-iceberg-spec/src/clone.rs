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

//! Sans-IO metadata layout planning and snapshot entry preparation for zero-copy Apache Iceberg
//! table clones (`CREATE [OR REPLACE] TABLE dst CLONE src [AT (...)]`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde_json::Value;
use serde_json::json;

use crate::PartitionSpec;
use crate::Schema;
use crate::TableMetadata;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;

/// Inputs to [`build_cloned_metadata_plan`].
#[derive(Clone, Debug)]
pub struct CloneMetadataPlanInput<'a> {
    /// Source table metadata being cloned.
    pub src_meta: &'a TableMetadata,
    /// Schema ID active at the selected source snapshot (or current schema when cloning head).
    pub active_schema_id: i32,
    /// Source default partition spec ID chosen via [`select_active_default_spec_id`].
    pub active_default_spec_id: i32,
    /// Set of source partition spec IDs referenced by cloned data/delete entries (plus default).
    pub used_spec_ids: &'a BTreeSet<i32>,
    /// Existing destination table metadata when executing `CREATE OR REPLACE TABLE`.
    pub existing_dst: Option<&'a TableMetadata>,
    /// Canonical destination table root URI.
    pub dst_location: String,
    /// Table UUID to use when creating a fresh table (ignored if `existing_dst` already carries
    /// one).
    pub new_table_uuid: String,
    /// Timestamp (milliseconds since Unix epoch) recorded on `last-updated-ms`.
    pub now_ms: i64,
    /// Final destination properties (after caller applies ownership / `goose.managed_by` policy).
    pub properties: BTreeMap<String, String>,
}

/// Validated metadata skeleton and source-to-destination partition spec ID remap for a zero-copy
/// clone commit.
#[derive(Clone, Debug)]
pub struct CloneMetadataPlan {
    pub metadata: TableMetadata,
    pub spec_id_remap: BTreeMap<i32, i32>,
}

/// Entry descriptor carried across zero-copy clone snapshot staging.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloneEntry {
    /// Canonicalized file path (absolute URI).
    pub file_path: String,
    /// Content offset for Puffin deletion-vector blobs (`None` for Parquet/Goose files).
    pub content_offset: Option<i64>,
    /// Iceberg file content kind (`0 = DATA`, `1 = POSITION_DELETES`, `2 = EQUALITY_DELETES`).
    pub content: i32,
    /// True when this entry is a v3 Puffin deletion vector.
    pub is_puffin_dv: bool,
    /// Partition spec ID under which the entry was written.
    pub spec_id: i32,
    /// Entry status (`0 = EXISTING`, `1 = ADDED`, `2 = DELETED`).
    pub status: i32,
    /// Effective sequence number (inherited from manifest if omitted on entry).
    pub effective_sequence_number: u64,
    /// Snapshot ID associated with this entry.
    pub snapshot_id: Option<i64>,
    /// Sequence number written on the manifest entry.
    pub sequence_number: Option<u64>,
    /// File sequence number written on the manifest entry.
    pub file_sequence_number: Option<u64>,
    /// Iceberg v3 first row ID allocation (data files only).
    pub first_row_id: Option<u64>,
}

/// Live and historical file sets observed on an existing destination table before `replace: true`
/// so already-live shared files retain their exact `EXISTING` v3 row allocation and dropped
/// historical data files are never silently reintroduced.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrevDestinationState {
    pub live_by_key: BTreeMap<(String, Option<i64>), CloneEntry>,
    pub dropped_data_paths: BTreeSet<String>,
}

fn parsed_schemas(meta: &TableMetadata) -> Result<Vec<Schema>> {
    let arr = meta
        .json()
        .get("schemas")
        .and_then(Value::as_array)
        .ok_or_else(|| SpecError::metadata("schemas must be a JSON array"))?;
    arr.iter()
        .map(|v| Ok(serde_json::from_value::<Schema>(v.clone())?))
        .collect()
}

fn parsed_partition_specs(meta: &TableMetadata) -> Result<Vec<PartitionSpec>> {
    let arr = meta
        .json()
        .get("partition-specs")
        .and_then(Value::as_array)
        .ok_or_else(|| SpecError::metadata("partition-specs must be a JSON array"))?;
    arr.iter()
        .map(|v| Ok(serde_json::from_value::<PartitionSpec>(v.clone())?))
        .collect()
}

fn spec_compatible_with_schema(spec: &PartitionSpec, schema: &Schema) -> bool {
    spec.fields
        .iter()
        .all(|pf| pf.source(&schema.fields).is_some())
}

fn spec_fields_equal(a: &PartitionSpec, b: &PartitionSpec) -> bool {
    a.fields.len() == b.fields.len()
        && a.fields.iter().zip(&b.fields).all(|(x, y)| {
            x.source_id == y.source_id
                && x.source_ids == y.source_ids
                && x.name == y.name
                && x.transform.eq_ignore_ascii_case(&y.transform)
        })
}

fn sort_orders_compatible(raw: &Value, schema: &Schema) -> bool {
    let field_ids: BTreeSet<i32> = schema.fields.iter().map(|f| f.id).collect();
    let Some(orders) = raw.get("sort-orders").and_then(Value::as_array) else {
        return false;
    };
    orders.iter().all(|order| {
        order
            .get("fields")
            .and_then(Value::as_array)
            .is_some_and(|fields| {
                fields.iter().all(|f| {
                    f.get("source-id")
                        .and_then(Value::as_i64)
                        .and_then(|id| i32::try_from(id).ok())
                        .is_some_and(|id| field_ids.contains(&id))
                })
            })
    })
}

/// Select the source table partition spec ID to become the destination default spec when cloning
/// `active_schema_id` with data entries referencing `data_spec_ids`.
pub fn select_active_default_spec_id(
    src_meta: &TableMetadata,
    active_schema_id: i32,
    data_spec_ids: &[i32],
) -> Result<i32> {
    let schemas = parsed_schemas(src_meta)?;
    let active_schema = schemas
        .iter()
        .find(|s| s.schema_id == active_schema_id)
        .ok_or_else(|| {
            SpecError::metadata(format!(
                "Source Iceberg metadata has no schema {active_schema_id}"
            ))
        })?;
    let specs = parsed_partition_specs(src_meta)?;
    let default_spec_id = src_meta.json()["default-spec-id"].as_i64().unwrap_or(0) as i32;
    if specs
        .iter()
        .find(|s| s.spec_id == default_spec_id)
        .is_some_and(|s| spec_compatible_with_schema(s, active_schema))
    {
        return Ok(default_spec_id);
    }
    for &spec_id in data_spec_ids {
        if specs
            .iter()
            .find(|s| s.spec_id == spec_id)
            .is_some_and(|s| spec_compatible_with_schema(s, active_schema))
        {
            return Ok(spec_id);
        }
    }
    Ok(specs
        .iter()
        .find(|s| spec_compatible_with_schema(s, active_schema))
        .map_or(default_spec_id, |s| s.spec_id))
}

/// Collect the minimal set of partition spec IDs required by the destination clone metadata.
pub fn required_spec_ids(
    active_default_spec_id: i32,
    entry_spec_ids: impl IntoIterator<Item = i32>,
) -> BTreeSet<i32> {
    let mut ids = BTreeSet::new();
    ids.insert(active_default_spec_id);
    ids.extend(entry_spec_ids);
    ids
}

fn serialize_schema_with_struct_tag(schema: &Schema) -> Result<Value> {
    let mut val = serde_json::to_value(schema)?;
    val["type"] = json!("struct");
    Ok(val)
}

/// Build and validate the destination [`TableMetadata`] skeleton and partition-spec remap for a
/// zero-copy clone (either fresh or `CREATE OR REPLACE`).
pub fn build_cloned_metadata_plan(input: &CloneMetadataPlanInput<'_>) -> Result<CloneMetadataPlan> {
    let src_meta = input.src_meta;
    let src_json = src_meta.json();
    let src_schemas = parsed_schemas(src_meta)?;
    let active_schema = src_schemas
        .iter()
        .find(|s| s.schema_id == input.active_schema_id)
        .ok_or_else(|| {
            SpecError::metadata(format!(
                "Source Iceberg snapshot references unknown schema {}",
                input.active_schema_id
            ))
        })?;
    let src_specs = parsed_partition_specs(src_meta)?;
    let mut spec_id_remap = BTreeMap::new();

    let Some(prev) = input.existing_dst else {
        // Keep only schemas at or before `active_schema.schema_id` so historical snapshot clones
        // never carry future evolved schemas that violate schema-transition history rules.
        let mut schemas: Vec<Schema> = src_schemas
            .iter()
            .filter(|s| s.schema_id <= active_schema.schema_id)
            .cloned()
            .collect();
        if !schemas
            .iter()
            .any(|s| s.schema_id == active_schema.schema_id)
        {
            schemas.push(active_schema.clone());
        }
        let partition_specs: Vec<PartitionSpec> = src_specs
            .iter()
            .filter(|s| input.used_spec_ids.contains(&s.spec_id))
            .cloned()
            .collect();
        for spec in &partition_specs {
            spec_id_remap.insert(spec.spec_id, spec.spec_id);
        }
        let mut max_part_id = 999i32;
        for spec in &partition_specs {
            for pf in &spec.fields {
                max_part_id = max_part_id.max(pf.field_id);
            }
        }
        let src_last_col_id = src_json["last-column-id"].as_i64().unwrap_or(0) as i32;
        let last_column_id = schemas
            .iter()
            .flat_map(|s| s.fields.iter().map(|f| f.id))
            .fold(0, i32::max)
            .max(src_last_col_id);

        let (sort_orders, default_sort_order_id) =
            if sort_orders_compatible(src_json, active_schema) {
                (
                    src_json["sort-orders"].clone(),
                    src_json["default-sort-order-id"].clone(),
                )
            } else {
                (json!([{"order-id": 0, "fields": []}]), json!(0))
            };

        let schema_vals: Vec<Value> = schemas
            .iter()
            .map(serialize_schema_with_struct_tag)
            .collect::<Result<_>>()?;
        let mut raw = json!({
            "format-version": src_meta.format(),
            "table-uuid": input.new_table_uuid,
            "location": input.dst_location,
            "last-sequence-number": 0,
            "last-updated-ms": input.now_ms,
            "last-column-id": last_column_id,
            "schemas": schema_vals,
            "current-schema-id": active_schema.schema_id,
            "partition-specs": partition_specs,
            "default-spec-id": input.active_default_spec_id,
            "last-partition-id": max_part_id,
            "sort-orders": sort_orders,
            "default-sort-order-id": default_sort_order_id,
            "properties": input.properties,
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": [],
            "refs": {},
        });
        if src_meta.format() >= 3 {
            raw["next-row-id"] = json!(src_meta.next_row_id().unwrap_or(0));
        }
        let metadata = TableMetadata::validate(raw)?;
        metadata.validate_schema_transition(None)?;
        return Ok(CloneMetadataPlan {
            metadata,
            spec_id_remap,
        });
    };

    let prev_json = prev.json();
    let format_version = src_meta.format().max(prev.format());
    let prev_seq = prev_json["last-sequence-number"].as_u64().unwrap_or(0);
    let src_seq = src_json["last-sequence-number"].as_u64().unwrap_or(0);
    let last_sequence_number = prev_seq.max(src_seq);
    let prev_last_col = prev_json["last-column-id"].as_i64().unwrap_or(0) as i32;
    let src_last_col = src_json["last-column-id"].as_i64().unwrap_or(0) as i32;
    let last_column_id = prev_last_col.max(src_last_col);

    let mut schemas = parsed_schemas(prev)?;
    let prev_cur_schema: Schema = serde_json::from_value(prev.schema().clone())?;
    let current_schema_id = if prev_cur_schema.fields == active_schema.fields {
        prev.schema_id()
    } else {
        let next_sid = schemas
            .iter()
            .map(|s| s.schema_id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| SpecError::schema("Iceberg schema-id overflow"))?;
        let mut cloned_schema = active_schema.clone();
        cloned_schema.schema_id = next_sid;
        schemas.push(cloned_schema);
        next_sid
    };

    let mut partition_specs = parsed_partition_specs(prev)?;
    let mut max_spec_id = partition_specs.iter().map(|s| s.spec_id).max().unwrap_or(0);
    let mut max_part_field_id = prev_json
        .get("last-partition-id")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .unwrap_or(999);
    for spec in &partition_specs {
        for pf in &spec.fields {
            max_part_field_id = max_part_field_id.max(pf.field_id);
        }
    }
    for src_spec in src_specs
        .iter()
        .filter(|s| input.used_spec_ids.contains(&s.spec_id))
    {
        if let Some(existing) = partition_specs
            .iter()
            .find(|s| spec_fields_equal(s, src_spec))
        {
            spec_id_remap.insert(src_spec.spec_id, existing.spec_id);
        } else {
            max_spec_id = max_spec_id
                .checked_add(1)
                .ok_or_else(|| SpecError::metadata("Iceberg spec-id overflow"))?;
            let mut new_spec = src_spec.clone();
            new_spec.spec_id = max_spec_id;
            for pf in &mut new_spec.fields {
                max_part_field_id = max_part_field_id
                    .checked_add(1)
                    .ok_or_else(|| SpecError::metadata("Iceberg partition field-id overflow"))?;
                pf.field_id = max_part_field_id;
            }
            partition_specs.push(new_spec);
            spec_id_remap.insert(src_spec.spec_id, max_spec_id);
        }
    }
    let prev_default_spec = prev_json["default-spec-id"].as_i64().unwrap_or(0) as i32;
    let default_spec_id = spec_id_remap
        .get(&input.active_default_spec_id)
        .copied()
        .unwrap_or(prev_default_spec);

    let mut raw = prev_json.clone();
    raw["format-version"] = json!(format_version);
    if raw["table-uuid"].as_str().is_none_or(str::is_empty) {
        raw["table-uuid"] = json!(input.new_table_uuid);
    }
    raw["location"] = json!(input.dst_location);
    raw["last-sequence-number"] = json!(last_sequence_number);
    raw["last-updated-ms"] = json!(input.now_ms);
    raw["last-column-id"] = json!(last_column_id);
    raw["current-schema-id"] = json!(current_schema_id);
    raw["schemas"] = Value::Array(
        schemas
            .iter()
            .map(serialize_schema_with_struct_tag)
            .collect::<Result<_>>()?,
    );
    raw["partition-specs"] = serde_json::to_value(&partition_specs)?;
    raw["default-spec-id"] = json!(default_spec_id);
    raw["last-partition-id"] = json!(max_part_field_id);
    raw["properties"] = serde_json::to_value(&input.properties)?;
    if format_version >= 3 {
        let next_row_id = prev
            .next_row_id()
            .unwrap_or(0)
            .max(src_meta.next_row_id().unwrap_or(0));
        raw["next-row-id"] = json!(next_row_id);
    }
    if raw.get("sort-orders").is_none() && sort_orders_compatible(src_json, active_schema) {
        raw["sort-orders"] = src_json["sort-orders"].clone();
        raw["default-sort-order-id"] = src_json["default-sort-order-id"].clone();
    }

    let metadata = TableMetadata::validate(raw)?;
    metadata.validate_schema_transition(Some(prev))?;
    Ok(CloneMetadataPlan {
        metadata,
        spec_id_remap,
    })
}

/// Prepare cloned manifest entries for destination snapshot publication.
///
/// Enforces v3 invariants:
/// - Rejects legacy Parquet position delete files when `is_v3` is true (must be Puffin DVs).
/// - Rejects reintroducing a data file previously dropped in the replaced table's history so v3
///   row-ID allocation invariants remain intact.
/// - Preserves exact `EXISTING` status and `first_row_id` for files already live in the replaced
///   destination snapshot, while marking newly attached files as `ADDED` (`status = 1`).
pub fn prepare_cloned_entries(
    items: &[CloneEntry],
    spec_id_remap: &BTreeMap<i32, i32>,
    prev_state: &PrevDestinationState,
    dst_snap_id: i64,
    dst_seq: u64,
    is_v3: bool,
) -> Result<Vec<CloneEntry>> {
    ensure!(
        dst_snap_id > 0 && dst_seq > 0,
        "invalid destination snapshot or sequence"
    );
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if is_v3 && item.content == 1 && !item.is_puffin_dv {
            bail!(
                SpecErrorKind::InvalidManifest,
                "Cannot zero-copy clone Iceberg v3 table with legacy Parquet position delete files; compact to Puffin deletion vectors first"
            );
        }
        if item.content == 0 && prev_state.dropped_data_paths.contains(&item.file_path) {
            bail!(
                SpecErrorKind::InvalidManifest,
                "Cannot replace table via CLONE when reintroducing a previously dropped data file"
            );
        }
        let mut cloned = item.clone();
        if let Some(prev_live) = prev_state
            .live_by_key
            .get(&(item.file_path.clone(), item.content_offset))
        {
            cloned.spec_id = prev_live.spec_id;
            cloned.effective_sequence_number = prev_live.effective_sequence_number;
            cloned.status = 0;
            cloned.snapshot_id = prev_live.snapshot_id;
            cloned.sequence_number = prev_live
                .sequence_number
                .or(Some(prev_live.effective_sequence_number));
            cloned.file_sequence_number = prev_live
                .file_sequence_number
                .or(Some(prev_live.effective_sequence_number));
            cloned.first_row_id = prev_live.first_row_id;
        } else {
            cloned.spec_id = spec_id_remap
                .get(&item.spec_id)
                .copied()
                .unwrap_or(item.spec_id);
            cloned.status = 1;
            cloned.snapshot_id = Some(dst_snap_id);
            cloned.sequence_number = Some(item.effective_sequence_number);
            cloned.file_sequence_number = Some(dst_seq);
            if is_v3 && cloned.content == 0 {
                cloned.first_row_id = None;
            }
        }
        out.push(cloned);
    }
    Ok(out)
}
