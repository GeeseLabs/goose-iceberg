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

//! Sans-IO metadata-only Iceberg table evolution (`ALTER TABLE`): schema, table properties,
//! partition specifications, and sort orders.

use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use crate::Field;
use crate::IcebergType;
use crate::NullOrder;
use crate::PartitionField;
use crate::PartitionSpec;
use crate::Schema;
use crate::SortDirection;
use crate::SortField;
use crate::SortOrder;
use crate::TableMetadata;
use crate::decimal_type;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;
use crate::schema::columns;
use crate::transform::Transform;

/// Property name carrying the Iceberg fallback column name mapping for files without field IDs.
pub const NAME_MAPPING_PROPERTY: &str = "schema.name-mapping.default";

/// Names reserved by the Iceberg table format for top-level metadata fields.
pub const RESERVED_TABLE_PROPERTIES: [&str; 9] = [
    "format-version",
    "uuid",
    "snapshot-count",
    "current-snapshot-id",
    "current-snapshot-summary",
    "current-snapshot-timestamp-ms",
    "current-schema",
    "default-partition-spec",
    "default-sort-order",
];

/// Column or partition field identifier with explicit case-sensitivity semantics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentifierMatch {
    pub name: String,
    pub case_sensitive: bool,
}

impl IdentifierMatch {
    /// Case-insensitive identifier matcher (SQL unquoted identifier semantics).
    pub fn insensitive(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            case_sensitive: false,
        }
    }

    /// Case-sensitive identifier matcher (SQL quoted identifier semantics).
    pub fn sensitive(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            case_sensitive: true,
        }
    }

    /// Return `true` when `candidate` matches this identifier.
    pub fn matches(&self, candidate: &str) -> bool {
        if self.case_sensitive {
            self.name == candidate
        } else {
            self.name.eq_ignore_ascii_case(candidate)
        }
    }
}

/// Column-level mutation inside [`TableEvolution::AlterColumn`].
#[derive(Clone, Debug, PartialEq)]
pub enum ColumnAlteration {
    /// Promote a primitive column to a wider compatible Iceberg type (`int -> long`,
    /// `float -> double`, or `decimal(P, S) -> decimal(P', S)` with `P' > P`).
    PromoteType(IcebergType),
    /// Relax a `required` column to optional (disallowed for identifier columns).
    DropNotNull,
    /// Set or clear (`None` / empty string) the column's `doc` comment.
    SetComment(Option<String>),
}

/// Single sort key specification for [`TableEvolution::ReplaceSortOrder`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortFieldSpec {
    pub column: IdentifierMatch,
    pub transform: Transform,
    pub direction: SortDirection,
    pub null_order: NullOrder,
}

/// Metadata-only table evolution operation (`ALTER TABLE`).
#[derive(Clone, Debug, PartialEq)]
pub enum TableEvolution {
    AddColumn {
        name: IdentifierMatch,
        ty: IcebergType,
        comment: Option<String>,
        if_not_exists: bool,
    },
    DropColumn {
        name: IdentifierMatch,
        if_exists: bool,
    },
    RenameColumn {
        name: IdentifierMatch,
        new_name: IdentifierMatch,
    },
    AlterColumn {
        name: IdentifierMatch,
        change: ColumnAlteration,
    },
    SetProperties(BTreeMap<String, String>),
    UnsetProperties {
        keys: Vec<String>,
        if_exists: bool,
    },
    AddPartitionField {
        column: IdentifierMatch,
        transform: Transform,
        name: Option<String>,
    },
    DropPartitionField {
        name: IdentifierMatch,
    },
    ReplaceSortOrder {
        fields: Vec<SortFieldSpec>,
    },
}

/// Apply one metadata-only [`TableEvolution`] to `metadata`.
///
/// Returns `(next_metadata, true)` when the table changed, or `(metadata.clone(), false)` when the
/// requested state was already satisfied (for idempotent changes / `IF [NOT] EXISTS`). Every
/// mutation is verified through [`TableMetadata::validate`] and
/// [`TableMetadata::validate_schema_transition`].
pub fn apply_evolution(
    metadata: &TableMetadata,
    change: &TableEvolution,
    now_ms: i64,
) -> Result<(TableMetadata, bool)> {
    ensure!(now_ms >= 0, "invalid metadata update timestamp");
    let mut raw = metadata.json().clone();
    let changed = match change {
        TableEvolution::SetProperties(entries) => set_properties(&mut raw, entries)?,
        TableEvolution::UnsetProperties { keys, if_exists } => {
            unset_properties(&mut raw, keys, *if_exists)?
        }
        TableEvolution::AddPartitionField {
            column,
            transform,
            name,
        } => add_partition_field(&mut raw, metadata, column, *transform, name.as_deref())?,
        TableEvolution::DropPartitionField { name } => drop_partition_field(&mut raw, name)?,
        TableEvolution::ReplaceSortOrder { fields } => {
            replace_sort_order(&mut raw, metadata, fields)?
        }
        _ => apply_schema_evolution(&mut raw, metadata, change)?,
    };
    if !changed {
        return Ok((metadata.clone(), false));
    }
    let prev_updated = raw["last-updated-ms"].as_i64().unwrap_or(0);
    raw["last-updated-ms"] = json!(prev_updated.max(now_ms));
    let next = TableMetadata::validate(raw)?;
    next.validate_schema_transition(Some(metadata))?;
    Ok((next, true))
}

fn apply_schema_evolution(
    raw: &mut Value,
    metadata: &TableMetadata,
    change: &TableEvolution,
) -> Result<bool> {
    let mut schema: Schema = serde_json::from_value(metadata.schema().clone())?;
    let format_version = metadata.format();
    match change {
        TableEvolution::AddColumn {
            name,
            ty,
            comment,
            if_not_exists,
        } => {
            if schema.fields.iter().any(|field| name.matches(&field.name)) {
                if *if_not_exists {
                    return Ok(false);
                }
                bail!(
                    SpecErrorKind::InvalidSchema,
                    "Column '{}' already exists",
                    name.name
                );
            }
            check_partition_name(raw, &name.name)?;
            if ty.as_primitive() == Some("variant") && format_version < 3 {
                bail!(
                    SpecErrorKind::InvalidSchema,
                    "VARIANT columns require Iceberg format version 3"
                );
            }
            let last_col_id = raw["last-column-id"]
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| SpecError::metadata("invalid last-column-id"))?;
            let id = last_col_id
                .checked_add(1)
                .ok_or_else(|| SpecError::schema("Iceberg field ID overflow"))?;
            raw["last-column-id"] = json!(id);
            let mut field = Field::new(id, name.name.clone(), ty.clone(), false);
            field.doc = comment.clone();
            // Validate field type well-formedness (e.g. decimal/fixed/variant/nested).
            let probe = Schema::new(schema.schema_id, vec![field.clone()]);
            probe.validate()?;
            schema.fields.push(field);
            map_column_name(raw, id, &name.name)?;
        }
        TableEvolution::DropColumn { name, if_exists } => {
            let Some(index) = find_column(&schema, name)? else {
                if *if_exists {
                    return Ok(false);
                }
                return Err(unknown_column(&schema, name));
            };
            let field = schema.fields.remove(index);
            check_droppable(raw, &schema, &field)?;
            move_column_settings(raw, &field.name, None);
        }
        TableEvolution::RenameColumn { name, new_name } => {
            let index = existing_column(&schema, name)?;
            let old = schema.fields[index].name.clone();
            if old == new_name.name {
                return Ok(false);
            }
            let taken =
                |(other, field): (usize, &Field)| other != index && new_name.matches(&field.name);
            if schema.fields.iter().enumerate().any(taken) {
                bail!(
                    SpecErrorKind::InvalidSchema,
                    "Column '{}' already exists",
                    new_name.name
                );
            }
            let id = schema.fields[index].id;
            let own = |field: &PartitionField| {
                field.transform == "identity" && field.single_source_id() == Some(id)
            };
            if let Some(conflict) = active_partition_spec(raw)?
                .fields
                .iter()
                .find(|field| field.name == new_name.name && !own(field))
            {
                bail!(
                    SpecErrorKind::InvalidSchema,
                    "Column name '{}' conflicts with a partition field",
                    conflict.name
                );
            }
            schema.fields[index].name = new_name.name.clone();
            move_column_settings(raw, &old, Some(&new_name.name));
            map_column_name(raw, id, &new_name.name)?;
        }
        TableEvolution::AlterColumn { name, change } => {
            let index = existing_column(&schema, name)?;
            let field = &mut schema.fields[index];
            match change {
                ColumnAlteration::PromoteType(target) => {
                    let Some(promoted) = promoted_type(field, target)? else {
                        return Ok(false);
                    };
                    field.ty = promoted;
                }
                ColumnAlteration::DropNotNull => {
                    if !field.required {
                        return Ok(false);
                    }
                    if contains_identifier(field, &schema.identifier_field_ids) {
                        bail!(
                            SpecErrorKind::InvalidSchema,
                            "Cannot drop NOT NULL from identifier column '{}'",
                            field.name
                        );
                    }
                    field.required = false;
                }
                ColumnAlteration::SetComment(text) => {
                    let doc = text.as_deref().filter(|t| !t.is_empty()).map(str::to_owned);
                    if field.doc == doc {
                        return Ok(false);
                    }
                    field.doc = doc;
                }
            }
        }
        _ => unreachable!("handled above"),
    }

    let schemas_arr = raw["schemas"]
        .as_array_mut()
        .ok_or_else(|| SpecError::metadata("schemas must be a JSON array"))?;
    let next_schema_id = schemas_arr
        .iter()
        .filter_map(|s| s.get("schema-id").and_then(Value::as_i64))
        .filter_map(|v| i32::try_from(v).ok())
        .fold(-1, i32::max)
        .checked_add(1)
        .ok_or_else(|| SpecError::schema("Iceberg schema ID overflow"))?;
    schema.schema_id = next_schema_id;
    let mut schema_val = serde_json::to_value(&schema)?;
    schema_val["type"] = json!("struct");
    schemas_arr.push(schema_val);
    raw["current-schema-id"] = json!(next_schema_id);
    Ok(true)
}

fn find_column(schema: &Schema, name: &IdentifierMatch) -> Result<Option<usize>> {
    let fields = &schema.fields;
    if let Some(index) = fields.iter().position(|field| field.name == name.name) {
        return Ok(Some(index));
    }
    let mut matches = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| name.matches(&field.name));
    let found = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Ambiguous column '{}'",
            name.name
        );
    }
    Ok(found)
}

fn existing_column(schema: &Schema, name: &IdentifierMatch) -> Result<usize> {
    find_column(schema, name)?.ok_or_else(|| unknown_column(schema, name))
}

fn unknown_column(schema: &Schema, name: &IdentifierMatch) -> SpecError {
    let known: Vec<_> = schema.fields.iter().map(|f| f.name.as_str()).collect();
    SpecError::schema(format!(
        "Column '{}' not found in table schema [{}]",
        name.name,
        known.join(", ")
    ))
}

fn promoted_type(field: &Field, target: &IcebergType) -> Result<Option<IcebergType>> {
    if &field.ty == target {
        return Ok(None);
    }
    let (Some(from_raw), Some(to_raw)) = (field.ty.as_primitive(), target.as_primitive()) else {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Cannot change the type of column '{}' from {} to {}; Iceberg allows \
             int to long, float to double, and a wider decimal precision with the same scale",
            field.name,
            field.ty,
            target
        );
    };
    let promotes = match (from_raw, to_raw) {
        ("int", "long") | ("float", "double") => true,
        _ => match (decimal_type(from_raw), decimal_type(to_raw)) {
            (Some((p1, s1)), Some((p2, s2))) => s1 == s2 && p2 > p1,
            _ => false,
        },
    };
    if !promotes {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Cannot change the type of column '{}' from {from_raw} to {to_raw}; Iceberg allows \
             int to long, float to double, and a wider decimal precision with the same scale",
            field.name
        );
    }
    Ok(Some(target.clone()))
}

fn active_partition_spec(raw: &Value) -> Result<PartitionSpec> {
    let default_id = raw["default-spec-id"].as_i64().unwrap_or(0) as i32;
    let Some(specs) = raw.get("partition-specs").and_then(Value::as_array) else {
        return Ok(PartitionSpec::unpartitioned());
    };
    for spec in specs {
        if spec.get("spec-id").and_then(Value::as_i64) == Some(i64::from(default_id)) {
            return Ok(serde_json::from_value(spec.clone())?);
        }
    }
    Ok(PartitionSpec::unpartitioned())
}

fn check_partition_name(raw: &Value, column: &str) -> Result<()> {
    if active_partition_spec(raw)?
        .fields
        .iter()
        .any(|f| f.name == column)
    {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Column name '{column}' conflicts with a partition field"
        );
    }
    Ok(())
}

fn contains_identifier(field: &Field, identifiers: &[i32]) -> bool {
    !identifiers.is_empty()
        && columns(std::slice::from_ref(field))
            .into_iter()
            .any(|col| identifiers.contains(&col.id))
}

fn check_droppable(raw: &Value, remaining: &Schema, field: &Field) -> Result<()> {
    if remaining.fields.is_empty() {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Cannot drop the only column of a table"
        );
    }
    if contains_identifier(field, &remaining.identifier_field_ids) {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Cannot drop identifier column '{}'",
            field.name
        );
    }
    let uses = |source: Option<i32>, sources: Option<&[i32]>| {
        source == Some(field.id) || sources.is_some_and(|ids| ids.contains(&field.id))
    };
    if let Some(partition) = active_partition_spec(raw)?
        .fields
        .iter()
        .find(|part| part.transform != "void" && uses(part.source_id, part.source_ids.as_deref()))
    {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Cannot drop column '{}' because partition field '{}' uses it; drop the partition \
             field first",
            field.name,
            partition.name
        );
    }
    let default_order = raw.get("default-sort-order-id");
    let sorted = raw
        .get("sort-orders")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|candidate| candidate.get("order-id") == default_order)
        .flat_map(|candidate| candidate["fields"].as_array().into_iter().flatten())
        .any(|key| key["source-id"].as_i64() == Some(i64::from(field.id)));
    if sorted {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Cannot drop column '{}' because the table sort order uses it",
            field.name
        );
    }
    Ok(())
}

fn move_column_settings(raw: &mut Value, from: &str, to: Option<&str>) {
    let Some(props) = raw.get_mut("properties").and_then(Value::as_object_mut) else {
        return;
    };
    for setting in ["encoding", "compression"] {
        let key = |column: &str| format!("goose.write.column.{column}.{setting}");
        if let Some(value) = props.remove(&key(from))
            && let Some(to) = to
        {
            props.insert(key(to), value);
        }
    }
}

/// Add `name` for `field_id` in `schema.name-mapping.default` while preserving any historical
/// mappings owned by other field IDs so older field-ID-less files never misbind dropped or
/// renamed columns.
pub fn map_column_name(raw: &mut Value, field_id: i32, name: &str) -> Result<()> {
    let Some(existing) = raw
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|p| p.get(NAME_MAPPING_PROPERTY))
        .and_then(Value::as_str)
    else {
        return Ok(());
    };
    let malformed = || {
        SpecError::metadata(format!(
            "Invalid Iceberg property '{NAME_MAPPING_PROPERTY}'"
        ))
    };
    let mut mapping: Value = serde_json::from_str(existing).map_err(|_| malformed())?;
    let entries = mapping.as_array_mut().ok_or_else(malformed)?;
    let claimed_by_other = entries.iter().any(|entry| {
        entry["field-id"].as_i64() != Some(i64::from(field_id))
            && entry
                .get("names")
                .and_then(Value::as_array)
                .is_some_and(|names| names.iter().any(|known| known.as_str() == Some(name)))
    });
    if claimed_by_other {
        return Ok(());
    }
    let mut mapped = false;
    for entry in entries.iter_mut() {
        if entry["field-id"].as_i64() != Some(i64::from(field_id)) {
            continue;
        }
        let Some(names) = entry.get_mut("names").and_then(Value::as_array_mut) else {
            continue;
        };
        if !names.iter().any(|known| known.as_str() == Some(name)) {
            names.push(name.into());
        }
        mapped = true;
    }
    if !mapped {
        entries.push(json!({"field-id": field_id, "names": [name]}));
    }
    if let Some(props) = raw.get_mut("properties").and_then(Value::as_object_mut) {
        props.insert(NAME_MAPPING_PROPERTY.to_owned(), json!(mapping.to_string()));
    }
    Ok(())
}

fn check_property_key(key: &str) -> Result<()> {
    ensure!(!key.is_empty(), "Table property names cannot be empty");
    ensure!(
        !RESERVED_TABLE_PROPERTIES.contains(&key),
        "Table property '{key}' is reserved"
    );
    Ok(())
}

fn set_properties(raw: &mut Value, entries: &BTreeMap<String, String>) -> Result<bool> {
    if raw.get("properties").is_none_or(Value::is_null) {
        raw["properties"] = json!({});
    }
    let props = raw["properties"]
        .as_object_mut()
        .ok_or_else(|| SpecError::metadata("metadata properties must be an object"))?;
    let mut changed = false;
    for (key, value) in entries {
        check_property_key(key)?;
        if props.get(key).and_then(Value::as_str) != Some(value.as_str()) {
            props.insert(key.clone(), json!(value));
            changed = true;
        }
    }
    Ok(changed)
}

fn unset_properties(raw: &mut Value, keys: &[String], if_exists: bool) -> Result<bool> {
    if raw.get("properties").is_none_or(Value::is_null) {
        raw["properties"] = json!({});
    }
    let props = raw["properties"]
        .as_object_mut()
        .ok_or_else(|| SpecError::metadata("metadata properties must be an object"))?;
    let mut changed = false;
    for key in keys {
        check_property_key(key)?;
        if props.remove(key).is_some() {
            changed = true;
        } else if !if_exists {
            bail!("Table property '{key}' does not exist");
        }
    }
    Ok(changed)
}

fn last_partition_id(raw: &Value) -> Result<i32> {
    let mut max_id = raw
        .get("last-partition-id")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .unwrap_or(999);
    if let Some(specs) = raw.get("partition-specs").and_then(Value::as_array) {
        for spec in specs {
            if let Some(fields) = spec.get("fields").and_then(Value::as_array) {
                for field in fields {
                    if let Some(fid) = field
                        .get("field-id")
                        .and_then(Value::as_i64)
                        .and_then(|v| i32::try_from(v).ok())
                    {
                        max_id = max_id.max(fid);
                    }
                }
            }
        }
    }
    Ok(max_id)
}

fn add_partition_field(
    raw: &mut Value,
    metadata: &TableMetadata,
    column: &IdentifierMatch,
    transform: Transform,
    explicit_name: Option<&str>,
) -> Result<bool> {
    let schema: Schema = serde_json::from_value(metadata.schema().clone())?;
    let source = &schema.fields[existing_column(&schema, column)?];
    let name =
        explicit_name.map_or_else(|| transform.default_field_name(&source.name), str::to_owned);
    let mut field = PartitionField::new(source.id, 0, name, transform.to_string());
    if source.ty.as_primitive().is_none()
        || !transform.supports(&source.ty)
        || field.resolve(&schema.fields).is_none()
    {
        bail!(
            SpecErrorKind::InvalidTransform,
            "Partition transform {transform} does not support column '{}'",
            source.name
        );
    }
    let own_name = |column: &Field| transform == Transform::Identity && column.id == source.id;
    if schema
        .fields
        .iter()
        .any(|col| col.name.eq_ignore_ascii_case(&field.name) && !own_name(col))
    {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Partition field '{}' conflicts with a schema column",
            field.name
        );
    }
    let mut fields = active_partition_spec(raw)?.fields;
    if fields
        .iter()
        .any(|other| other.name.eq_ignore_ascii_case(&field.name))
    {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Partition field '{}' already exists",
            field.name
        );
    }
    let same = |other: &&PartitionField| {
        other.single_source_id() == field.source_id && other.transform == field.transform
    };
    if let Some(other) = fields.iter().find(same) {
        bail!(
            SpecErrorKind::InvalidSchema,
            "Partition field '{}' already applies {transform} to column '{}'",
            other.name,
            source.name
        );
    }
    let all_specs: Vec<PartitionSpec> =
        serde_json::from_value(raw["partition-specs"].clone()).unwrap_or_default();
    let known = all_specs
        .iter()
        .flat_map(|spec| &spec.fields)
        .find(|other| same(other) && other.name == field.name);
    let max_part = last_partition_id(raw)?;
    field.field_id = match known {
        Some(known) => known.field_id,
        None => max_part
            .checked_add(1)
            .ok_or_else(|| SpecError::metadata("Iceberg partition field ID overflow"))?,
    };
    raw["last-partition-id"] = json!(max_part.max(field.field_id));
    fields.push(field);
    use_partition_spec(raw, fields)
}

fn drop_partition_field(raw: &mut Value, name: &IdentifierMatch) -> Result<bool> {
    let mut fields = active_partition_spec(raw)?.fields;
    let Some(index) = fields
        .iter()
        .position(|field| field.name == name.name)
        .or_else(|| fields.iter().position(|field| name.matches(&field.name)))
    else {
        let known: Vec<_> = fields.iter().map(|f| f.name.as_str()).collect();
        bail!(
            SpecErrorKind::InvalidSchema,
            "Partition field '{}' not found in the current partition spec [{}]",
            name.name,
            known.join(", ")
        );
    };
    let last = last_partition_id(raw)?;
    raw["last-partition-id"] = json!(last);
    fields.remove(index);
    use_partition_spec(raw, fields)
}

fn use_partition_spec(raw: &mut Value, fields: Vec<PartitionField>) -> Result<bool> {
    let mut specs: Vec<PartitionSpec> = serde_json::from_value(raw["partition-specs"].clone())?;
    let same = |a: &PartitionField, b: &PartitionField| {
        a.field_id == b.field_id
            && a.source_id == b.source_id
            && a.source_ids == b.source_ids
            && a.name == b.name
            && a.transform == b.transform
    };
    if let Some(known) = specs.iter().find(|spec| {
        spec.fields.len() == fields.len()
            && spec.fields.iter().zip(&fields).all(|(a, b)| same(a, b))
    }) {
        raw["default-spec-id"] = json!(known.spec_id);
        return Ok(true);
    }
    let spec_id = specs
        .iter()
        .map(|spec| spec.spec_id)
        .fold(-1, i32::max)
        .checked_add(1)
        .ok_or_else(|| SpecError::metadata("Iceberg partition spec ID overflow"))?;
    specs.push(PartitionSpec { spec_id, fields });
    raw["partition-specs"] = serde_json::to_value(&specs)?;
    raw["default-spec-id"] = json!(spec_id);
    Ok(true)
}

fn replace_sort_order(
    raw: &mut Value,
    metadata: &TableMetadata,
    field_specs: &[SortFieldSpec],
) -> Result<bool> {
    let schema: Schema = serde_json::from_value(metadata.schema().clone())?;
    let mut sort_fields = Vec::with_capacity(field_specs.len());
    for spec in field_specs {
        ensure!(
            spec.transform != Transform::Void,
            SpecErrorKind::InvalidTransform,
            "Sort order fields cannot use the void transform"
        );
        let source = &schema.fields[existing_column(&schema, &spec.column)?];
        ensure!(
            source.ty.as_primitive().is_some() && spec.transform.supports(&source.ty),
            SpecErrorKind::InvalidTransform,
            "Sort transform {} does not support column '{}'",
            spec.transform,
            source.name
        );
        sort_fields.push(SortField {
            transform: spec.transform.to_string(),
            source_id: source.id,
            direction: spec.direction,
            null_order: spec.null_order,
        });
    }
    let mut orders: Vec<SortOrder> = serde_json::from_value(raw["sort-orders"].clone())?;
    let current_default = raw["default-sort-order-id"].as_i64().unwrap_or(0) as i32;
    if sort_fields.is_empty() {
        if !orders.iter().any(|o| o.order_id == 0) {
            orders.push(SortOrder::unsorted());
            raw["sort-orders"] = serde_json::to_value(&orders)?;
        }
        if current_default == 0 {
            return Ok(false);
        }
        raw["default-sort-order-id"] = json!(0);
        return Ok(true);
    }
    if let Some(existing) = orders.iter().find(|o| o.fields == sort_fields) {
        if current_default == existing.order_id {
            return Ok(false);
        }
        raw["default-sort-order-id"] = json!(existing.order_id);
        return Ok(true);
    }
    let next_order_id = orders
        .iter()
        .map(|o| o.order_id)
        .fold(0, i32::max)
        .checked_add(1)
        .ok_or_else(|| SpecError::metadata("Iceberg sort order ID overflow"))?;
    orders.push(SortOrder {
        order_id: next_order_id,
        fields: sort_fields,
    });
    raw["sort-orders"] = serde_json::to_value(&orders)?;
    raw["default-sort-order-id"] = json!(next_order_id);
    Ok(true)
}
