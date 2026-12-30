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

// Allocation checks adapted from GooseFlow (Copyright 2026 GooseFlow Developers, Apache-2.0).
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::Field;
use crate::Schema;
use crate::error::Context;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::schema::columns;
use crate::schema::max_field_id;
use crate::transform::Transform;

pub type Summary = BTreeMap<String, String>;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Snapshot {
    pub snapshot_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: u64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub summary: Summary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_row_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub added_rows: Option<u64>,
}

impl Snapshot {
    fn validate(&self, schemas: &BTreeMap<i32, (usize, Vec<Field>)>, last: u64) -> Result<()> {
        ensure!(
            matches!(
                self.summary.get("operation").map(String::as_str),
                Some("append" | "replace" | "overwrite" | "delete")
            ),
            "invalid snapshot operation"
        );
        ensure!(
            self.snapshot_id > 0
                && self.parent_snapshot_id.is_none_or(|id| id > 0)
                && !self.manifest_list.is_empty()
                && self.timestamp_ms >= 0
                && self.schema_id.is_none_or(|id| schemas.contains_key(&id))
                && (1..=last).contains(&self.sequence_number),
            "invalid snapshot"
        );
        Ok(())
    }

    pub fn allocation(&self) -> Result<Option<std::ops::Range<u64>>> {
        match (self.first_row_id, self.added_rows) {
            (None, None) => Ok(None),
            (Some(first), Some(count)) => {
                let end = first
                    .checked_add(count)
                    .filter(|v| *v <= i64::MAX as u64)
                    .context("row ID overflow")?;
                Ok(Some(first..end))
            }
            _ => bail!("incomplete snapshot row ID allocation"),
        }
    }
}

// Allocations are table-wide, including snapshots off the main branch.
// Expiration and conservative reservations can leave gaps.
fn allocation_cursor(metadata: &Value, snapshots: &BTreeMap<i64, Snapshot>) -> Result<Option<u64>> {
    let next = if metadata["format-version"] == 3 {
        let next = metadata["next-row-id"]
            .as_u64()
            .context("missing or invalid next-row-id")?;
        ensure!(i64::try_from(next).is_ok(), "next-row-id exceeds long");
        Some(next)
    } else {
        None
    };
    let mut ordered: Vec<_> = snapshots.values().collect();
    ordered.sort_unstable_by_key(|s| s.sequence_number);
    let mut end = None;
    for snapshot in ordered {
        let Some(range) = snapshot.allocation()? else {
            // An upgrade leaves the earlier snapshots unchanged.
            ensure!(end.is_none(), "missing snapshot row ID allocation");
            continue;
        };
        ensure!(
            end.is_none_or(|last| range.start >= last),
            "overlapping snapshot row ID ranges"
        );
        ensure!(
            range.end <= next.context("unexpected v3 row IDs")?,
            "snapshot row IDs exceed next-row-id"
        );
        end = Some(range.end);
    }
    Ok(next)
}

// Path-copy only the bits of the new ID, at most 63 branches even for
// adversarial IDs. Older proposals remain independently readable.
#[derive(Clone, Debug, Default)]
struct Appends(Option<Arc<Node>>);

#[derive(Clone, Debug)]
struct Node {
    snapshot: Arc<Snapshot>,
    children: [Appends; 2],
}

impl Appends {
    fn get(&self, id: i64) -> Option<&Snapshot> {
        let mut cursor = self;
        let mut bits = id as u64;
        while let Some(node) = &cursor.0 {
            if node.snapshot.snapshot_id == id {
                return Some(&node.snapshot);
            }
            cursor = &node.children[(bits & 1) as usize];
            bits >>= 1;
        }
        None
    }

    fn insert(&mut self, snapshot: &Snapshot) {
        let mut cursor = self;
        let mut bits = snapshot.snapshot_id as u64;
        while let Some(ref mut node) = cursor.0 {
            cursor = &mut Arc::make_mut(node).children[(bits & 1) as usize];
            bits >>= 1;
        }
        cursor.0 = Some(Arc::new(Node {
            snapshot: Arc::new(snapshot.clone()),
            children: Default::default(),
        }));
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Snapshots {
    base: Arc<BTreeMap<i64, Snapshot>>,
    // Filling an expired parent ID would invalidate an older child's sequence.
    reserved: Arc<HashSet<i64>>,
    appended: Appends,
}

impl Snapshots {
    pub(crate) fn get(&self, id: &i64) -> Option<&Snapshot> {
        self.appended.get(*id).or_else(|| self.base.get(id))
    }

    pub(crate) fn contains_key(&self, id: &i64) -> bool {
        self.get(id).is_some()
    }
}

/// Validated, immutable metadata. Preserve unknown properties, logs and schema attributes.
#[derive(Debug, Clone)]
pub struct TableMetadata {
    pub(crate) metadata: Arc<Value>,
    pub(crate) snapshots: Snapshots,
    // Materialize the public contiguous JSON and sorted map only on demand.
    materialized: Arc<OnceLock<(Value, BTreeMap<i64, Snapshot>)>>,
    last_sequence: u64,
    current: Option<i64>,
    next_row_id: Option<u64>,
    current_schema: i32,
    // Schema ID -> original JSON position and validated fields, in ID order.
    schemas: Arc<BTreeMap<i32, (usize, Vec<Field>)>>,
    parents: Arc<BTreeMap<i32, Option<i32>>>,
    historical: Arc<BTreeMap<i32, Field>>,
    introduced: Arc<BTreeMap<i32, i32>>,
    // Keep the first deletion and any gap preceding a deletion independently.
    dropped: Arc<BTreeMap<i32, i32>>,
    incomplete_drops: Arc<BTreeSet<i32>>,
}
fn positive_id(v: &Value) -> Result<i32> {
    let id = i32::try_from(v.as_i64().context("expected integer ID")?)?;
    ensure!(id >= 0, "invalid ID");
    Ok(id)
}
fn array<'a>(v: &'a Value, key: &str) -> Result<&'a Vec<Value>> {
    v[key]
        .as_array()
        .with_context(|| format!("expected array {key}"))
}
fn validate_specs(meta: &Value, historical: &BTreeMap<i32, Field>) -> Result<()> {
    let last = positive_id(&meta["last-partition-id"])?;
    let mut partitions = BTreeMap::new();
    for (list, key, default) in [
        ("partition-specs", "spec-id", "default-spec-id"),
        ("sort-orders", "order-id", "default-sort-order-id"),
    ] {
        let mut ids = BTreeSet::new();
        for spec in array(meta, list)? {
            let id = positive_id(&spec[key])?;
            ensure!(ids.insert(id), "duplicate {key}");
            let mut names = BTreeSet::new();
            let mut fields = BTreeSet::new();
            for f in array(spec, "fields")? {
                let source = positive_id(&f["source-id"])?;
                ensure!(
                    historical.contains_key(&source),
                    "unknown partition/sort source"
                );
                let transform = f["transform"]
                    .as_str()
                    .context("missing transform")?
                    .parse::<Transform>()?;
                ensure!(
                    transform.supports(&historical[&source].ty),
                    "transform does not support source type"
                );
                if key == "order-id" {
                    ensure!(
                        id != 0
                            && transform != Transform::Void
                            && matches!(f["direction"].as_str(), Some("asc" | "desc"))
                            && matches!(
                                f["null-order"].as_str(),
                                Some("nulls-first" | "nulls-last")
                            ),
                        "invalid sort field"
                    );
                } else {
                    let fid = positive_id(&f["field-id"])?;
                    ensure!(
                        (1000..=last).contains(&fid)
                            && fields.insert(fid)
                            && f["name"]
                                .as_str()
                                .is_some_and(|n| !n.is_empty() && names.insert(n)),
                        "invalid partition field"
                    );
                    ensure!(
                        partitions
                            .insert(fid, (source, transform))
                            .is_none_or(|p| p == (source, transform)),
                        "partition ID reused"
                    );
                }
            }
        }
        ensure!(
            ids.contains(&positive_id(&meta[default])?),
            "unknown {default}"
        );
    }
    Ok(())
}
impl TableMetadata {
    pub fn new(
        version: u8,
        uuid: &str,
        location: &str,
        now_ms: i64,
        fields: &[Field],
    ) -> Result<Self> {
        let mut meta = json!({
            "format-version":version,"table-uuid":uuid,"location":location,
            "last-sequence-number":0,"last-updated-ms":now_ms,
            "last-column-id":max_field_id(fields),
            "schemas":[{"type":"struct","schema-id":0,"fields":fields}],"current-schema-id":0,
            "partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
            "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,
            "properties":{},"snapshots":[],"snapshot-log":[],"metadata-log":[],"refs":{}
        });
        if version == 3 {
            meta["next-row-id"] = json!(0)
        }
        Self::validate(meta)
    }
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        Self::validate(serde_json::from_slice(bytes)?)
    }
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self.json())?)
    }
    pub fn validate(metadata: Value) -> Result<Self> {
        ensure!(
            matches!(metadata["format-version"].as_u64(), Some(2 | 3)),
            "expected Iceberg v2 or v3"
        );
        uuid::Uuid::parse_str(
            metadata["table-uuid"]
                .as_str()
                .context("missing table UUID")?,
        )?;
        ensure!(
            metadata["location"].as_str().is_some_and(|s| !s.is_empty())
                && metadata["last-updated-ms"].as_i64().is_some_and(|n| n >= 0),
            "invalid table location or update time"
        );
        ensure!(
            metadata["format-version"] == 3 || metadata.get("next-row-id").is_none(),
            "row IDs require v3"
        );
        if let Some(properties) = metadata.get("properties") {
            ensure!(
                properties
                    .as_object()
                    .is_some_and(|p| p.values().all(Value::is_string)),
                "properties must be a string map"
            );
        }
        let last = positive_id(&metadata["last-column-id"])?;
        let current_schema = positive_id(&metadata["current-schema-id"])?;
        let mut history = BTreeMap::new();
        for (i, schema) in array(&metadata, "schemas")?.iter().enumerate() {
            ensure!(schema["type"] == "struct", "invalid schema type");
            let schema = Schema::deserialize(schema)?;
            schema.validate()?;
            ensure!(
                history
                    .insert(schema.schema_id, (i, schema.fields))
                    .is_none(),
                "duplicate schema ID"
            );
        }
        let mut parents = BTreeMap::new();
        let mut historical = BTreeMap::<i32, Field>::new();
        let mut introduced = BTreeMap::new();
        let mut latest_ids = BTreeSet::new();
        let mut dropped = BTreeMap::new();
        let mut incomplete_drops = BTreeSet::new();
        let mut previous_schema = None;
        for (index, (&schema_id, (_, fields))) in history.iter().enumerate() {
            let mut ids = BTreeSet::new();
            for column in columns(fields) {
                let id = column.id;
                ensure!(id <= last, "field ID exceeds last-column-id");
                ids.insert(id);
                ensure!(
                    parents
                        .insert(id, column.parent)
                        .is_none_or(|p| p == column.parent),
                    "field {id} moved between parents"
                );
                introduced.entry(id).or_insert(schema_id);
                if let Some(f) = column.field {
                    // Root evolution checks its entire subtree, including
                    // required children added to existing structs. Also check
                    // previously seen nested fields in case a gap dropped them
                    // from their parent struct in an earlier schema.
                    if index > 0 {
                        if column.parent.is_none() {
                            f.validate_evolution(historical.get(&id))?;
                        } else if let Some(old) = historical.get(&id) {
                            f.validate_evolution(Some(old))?;
                        }
                    }
                    historical.insert(id, f.clone());
                }
            }
            for &id in latest_ids.difference(&ids) {
                dropped.entry(id).or_insert(schema_id);
                if previous_schema != Some(schema_id - 1) {
                    // A pruned definition may have promoted or relaxed this field.
                    // A subsequent adjacent drop cannot resolve that uncertainty.
                    incomplete_drops.insert(id);
                }
            }
            previous_schema = Some(schema_id);
            latest_ids = ids;
        }
        ensure!(history.contains_key(&current_schema), "unknown schema");
        validate_specs(&metadata, &historical)?;
        let last = metadata["last-sequence-number"]
            .as_u64()
            .filter(|v| *v <= i64::MAX as u64)
            .context("bad sequence")?;
        let mut snapshots = BTreeMap::new();
        let mut sequences = BTreeSet::new();
        if metadata.get("snapshots").is_some() {
            for item in array(&metadata, "snapshots")? {
                let s = Snapshot::deserialize(item)?;
                s.validate(&history, last)?;
                ensure!(
                    sequences.insert(s.sequence_number)
                        && snapshots.insert(s.snapshot_id, s).is_none(),
                    "invalid snapshot or duplicate sequence"
                );
            }
        }
        for s in snapshots.values() {
            if let Some(parent) = s.parent_snapshot_id.and_then(|id| snapshots.get(&id)) {
                ensure!(
                    parent.sequence_number < s.sequence_number,
                    "invalid parent sequence"
                );
            }
        }
        let next_row_id = allocation_cursor(&metadata, &snapshots)?;
        let current = match &metadata["current-snapshot-id"] {
            Value::Null => None,
            v => match v.as_i64().context("invalid current snapshot ID")? {
                -1 => None,
                id => {
                    ensure!(snapshots.contains_key(&id), "unknown current snapshot");
                    Some(id)
                }
            },
        };
        if let Some(refs) = metadata.get("refs") {
            let refs = refs.as_object().context("refs must be an object")?;
            for (name, r) in refs {
                ensure!(
                    !name.is_empty()
                        && r["snapshot-id"]
                            .as_i64()
                            .is_some_and(|id| snapshots.contains_key(&id))
                        && matches!(r["type"].as_str(), Some("branch" | "tag"))
                        && (name != "main" || r["type"] == "branch"),
                    "invalid reference"
                );
                for k in [
                    "min-snapshots-to-keep",
                    "max-snapshot-age-ms",
                    "max-ref-age-ms",
                ] {
                    if let Some(n) = r.get(k) {
                        ensure!(
                            n.as_i64().is_some_and(|v| v > 0)
                                && (k == "max-ref-age-ms" || r["type"] == "branch"),
                            "invalid ref retention"
                        )
                    }
                }
            }
            ensure!(
                refs.get("main").and_then(|r| r["snapshot-id"].as_i64()) == current,
                "main and current snapshot disagree"
            );
        }
        let reserved = snapshots
            .values()
            .flat_map(|s| std::iter::once(s.snapshot_id).chain(s.parent_snapshot_id))
            .collect();
        Ok(Self {
            metadata: Arc::new(metadata),
            snapshots: Snapshots {
                base: Arc::new(snapshots),
                reserved: Arc::new(reserved),
                appended: Appends::default(),
            },
            materialized: Arc::default(),
            last_sequence: last,
            current,
            next_row_id,
            current_schema,
            schemas: Arc::new(history),
            parents: Arc::new(parents),
            historical: Arc::new(historical),
            introduced: Arc::new(introduced),
            dropped: Arc::new(dropped),
            incomplete_drops: Arc::new(incomplete_drops),
        })
    }
    pub fn json(&self) -> &Value {
        if self.snapshots.appended.0.is_none() {
            &self.metadata
        } else {
            &self.materialize().0
        }
    }
    pub(crate) fn schema_fields(&self, id: i32) -> Result<&[Field]> {
        Ok(&self.schemas.get(&id).context("unknown writer schema")?.1)
    }
    pub fn fields(&self) -> &[Field] {
        &self.schemas[&self.current_schema].1
    }
    pub fn historical_field(&self, id: i32) -> Result<&Field> {
        self.historical.get(&id).context("unknown historical field")
    }
    /// Check metadata evolution before validating the actual data writers.
    pub fn validate_schema_transition(&self, prior: Option<&Self>) -> Result<()> {
        for column in columns(self.fields()) {
            if let Some(field) = column.field {
                field.validate_evolution(Some(&self.historical[&field.id]))?;
            }
            ensure!(
                !self.incomplete_drops.contains(&column.id),
                "incomplete history for deleted field {}",
                column.id
            );
        }
        // On creation the entire history is new. Selecting an existing schema
        // is allowed, but no new definition can revive a deleted field ID.
        let new_schemas = self
            .schemas
            .iter()
            .filter(|(id, _)| prior.is_none_or(|p| !p.schemas.contains_key(id)));
        for (&schema_id, (_, fields)) in new_schemas.clone() {
            for f in columns(fields) {
                ensure!(
                    self.dropped.get(&f.id).is_none_or(|&drop| drop > schema_id),
                    "cannot reuse deleted field {} in new schema {schema_id}",
                    f.id
                );
            }
        }
        let Some(prior) = prior else {
            return Ok(());
        };
        for (id, parent) in self.parents.iter() {
            ensure!(
                prior.parents.get(id).is_none_or(|p| p == parent),
                "field {id} moved between parents"
            );
            if let Some(field) = self.historical.get(id)
                && let Some(old) = prior.historical.get(id)
            {
                field.validate_evolution(Some(old))?;
            }
            // Preserve deletion evidence for named fields and collection slots.
            ensure!(
                !prior.dropped.contains_key(id) || self.dropped.contains_key(id),
                "erased deletion of field {id}"
            );
            ensure!(
                !prior.incomplete_drops.contains(id) || self.incomplete_drops.contains(id),
                "erased incomplete history for deleted field {id}"
            );
        }

        // A rename is traceable when the original definition remains in history.
        let retained_names: BTreeSet<_> = self
            .schemas
            .iter()
            .filter(|(id, _)| prior.schemas.contains_key(id))
            .flat_map(|(_, (_, fields))| {
                columns(fields)
                    .into_iter()
                    .filter_map(|c| c.field)
                    .map(|f| (f.id, f.name.as_str()))
            })
            .collect();
        // Start from the published current schema even when all its
        // definitions are pruned in this update. Each new schema can
        // carry forward only IDs still present after the preceding one.
        let mut active: BTreeSet<_> = columns(prior.fields()).into_iter().map(|f| f.id).collect();
        let last = prior.metadata["last-column-id"].as_i64().unwrap();
        let mut seen = BTreeSet::new();
        for (&schema_id, (_, fields)) in new_schemas {
            let cols = columns(fields);
            for f in &cols {
                let allocated = i64::from(f.id) <= last;
                ensure!(
                    !allocated || (active.contains(&f.id) && !prior.dropped.contains_key(&f.id)),
                    "cannot reuse deleted field {} in new schema {schema_id}",
                    f.id
                );
                let Some(field) = f.field else { continue };
                if allocated {
                    let previous = prior.historical_field(f.id)?;
                    ensure!(
                        previous.name == field.name
                            || retained_names.contains(&(f.id, previous.name.as_str())),
                        "untraceable reuse of column ID {}",
                        f.id
                    );
                    field.validate_evolution(Some(previous))?;
                } else if f.parent.is_none() && seen.insert(f.id) {
                    field.validate_evolution(None)?;
                }
            }
            active = cols.iter().map(|f| f.id).collect();
        }
        Ok(())
    }

    pub fn branch_heads(&self) -> BTreeSet<i64> {
        let mut heads: BTreeSet<_> = self.current.into_iter().collect();
        if let Some(refs) = self.json()["refs"].as_object() {
            for r in refs.values().filter(|r| r["type"] == "branch") {
                heads.insert(r["snapshot-id"].as_i64().unwrap());
            }
        }
        heads
    }

    /// A new file cannot claim to predate a deletion, even when no snapshot
    /// was taken between introducing and dropping the field.
    fn validate_new_writer(&self, prior: &Self, writer: i32) -> Result<()> {
        for table in [prior, self] {
            for id in table.dropped.keys() {
                ensure!(
                    writer >= table.introduced[id],
                    "writer schema {writer} predates deleted field {id}"
                );
            }
        }
        // An atomic drop can also prune the field's only definition.
        for (&id, &introduced) in prior.introduced.iter() {
            ensure!(
                writer >= introduced || self.introduced.contains_key(&id),
                "writer schema {writer} predates deleted field {id}"
            );
        }
        Ok(())
    }

    /// Validate a data file's original ADDED manifest against the selected
    /// reader. The writer may belong to a snapshot expiring in this commit.
    /// An EXISTING entry alone cannot prove a restored required field was written.
    pub(crate) fn validate_data_writer(
        &self,
        prior: Option<&Self>,
        writer: Option<i32>,
        newly_added: bool,
        earlier_schema: Option<i32>,
    ) -> Result<()> {
        let Some(id) = writer else {
            for field in columns(self.fields()).into_iter().filter_map(|c| c.field) {
                ensure!(
                    !field.required || !self.dropped.contains_key(&field.id),
                    "unknown writer for deleted field {}",
                    field.id
                );
            }
            return Ok(());
        };
        if newly_added && let Some(prior) = prior {
            self.validate_new_writer(prior, id)?;
        }
        let (_, fields) = self
            .schemas
            .get(&id)
            .or_else(|| prior?.schemas.get(&id))
            .context("unknown data writer schema")?;
        let by_id: BTreeMap<_, _> = columns(fields)
            .into_iter()
            .map(|c| (c.id, c.field))
            .collect();
        for column in columns(self.fields()) {
            let Some(field) = column.field else { continue };
            if let Some(old) = by_id.get(&field.id) {
                // Root evolution already descends through every matching member.
                if column.parent.is_none() {
                    field.validate_evolution(*old)?;
                }
            } else if field.required && column.parent.is_none_or(|p| by_id.contains_key(&p)) {
                // Both the writer and every earlier snapshot must predate
                // introduction. A rollback can reuse a lower schema ID.
                // Expiring a schema cannot move introduction forward.
                let introduced = self.introduced[&field.id];
                let introduced = prior
                    .and_then(|table| table.introduced.get(&field.id))
                    .map_or(introduced, |&old| old.min(introduced));
                ensure!(
                    id < introduced
                        && earlier_schema.is_none_or(|schema| schema < introduced)
                        && !field.initial_default.is_null(),
                    "writer schema {id} lacks required deleted field {}",
                    field.id
                );
            }
        }
        Ok(())
    }
    pub fn schema(&self) -> &Value {
        &self.metadata["schemas"][self.schemas[&self.current_schema].0]
    }
    pub fn schema_id(&self) -> i32 {
        self.current_schema
    }
    pub fn format(&self) -> u8 {
        self.metadata["format-version"].as_u64().unwrap() as u8
    }
    pub fn current(&self) -> Option<&Snapshot> {
        self.current.and_then(|id| self.snapshots.get(&id))
    }
    pub fn snapshots(&self) -> &BTreeMap<i64, Snapshot> {
        if self.snapshots.appended.0.is_none() {
            &self.snapshots.base
        } else {
            &self.materialize().1
        }
    }
    pub fn next_row_id(&self) -> Option<u64> {
        self.next_row_id
    }

    /// Reserve the next table-wide range. Each count is the number of live
    /// rows needing IDs in a data manifest (including unassigned v2 files).
    pub fn reserve(
        &self,
        snapshot: &mut Snapshot,
        counts: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<u64>> {
        let start = self.next_row_id.context("row IDs require v3")?;
        let mut cursor = start;
        let mut first = Vec::new();
        for count in counts {
            first.push(cursor);
            cursor = cursor
                .checked_add(count)
                .filter(|n| *n <= i64::MAX as u64)
                .context("row ID overflow")?;
        }
        snapshot.first_row_id = Some(start);
        snapshot.added_rows = Some(cursor - start);
        Ok(first)
    }
    /// Append without revalidating or copying prior snapshots. The public
    /// JSON and sorted snapshot views are built on first access.
    pub fn with_snapshot(&self, snapshot: &Snapshot) -> Result<Self> {
        snapshot.validate(&self.schemas, i64::MAX as u64)?;
        let id = snapshot.snapshot_id;
        ensure!(
            snapshot.sequence_number > self.last_sequence
                && snapshot.parent_snapshot_id == self.current
                && snapshot.first_row_id == self.next_row_id,
            "stale snapshot proposal"
        );
        ensure!(
            !self.snapshots.reserved.contains(&id) && self.snapshots.appended.get(id).is_none(),
            "duplicate snapshot or expired parent ID"
        );
        let log = &self.metadata["snapshot-log"];
        ensure!(log.is_null() || log.is_array(), "bad log");
        let mut next = self.clone();
        next.next_row_id = snapshot.allocation()?.map(|r| r.end);
        next.current = Some(id);
        next.last_sequence = snapshot.sequence_number;
        next.snapshots.appended.insert(snapshot);
        next.materialized = Arc::default();
        Ok(next)
    }

    fn materialize(&self) -> &(Value, BTreeMap<i64, Snapshot>) {
        self.materialized.get_or_init(|| {
            let mut meta = (*self.metadata).clone();
            let mut snapshots = (*self.snapshots.base).clone();
            let mut pending = Vec::new();
            let mut cursor = self.current;
            while let Some(s) = cursor.and_then(|id| self.snapshots.appended.get(id)) {
                pending.push(s);
                cursor = s.parent_snapshot_id;
            }
            for s in pending.into_iter().rev() {
                snapshots.insert(s.snapshot_id, s.clone());
                for (key, item) in [
                    ("snapshots", json!(s)),
                    (
                        "snapshot-log",
                        json!({"timestamp-ms":s.timestamp_ms,"snapshot-id":s.snapshot_id}),
                    ),
                ] {
                    if meta[key].is_null() {
                        meta[key] = json!([]);
                    }
                    meta[key].as_array_mut().expect("validated log").push(item);
                }
            }
            let head = self.current().expect("appended snapshot");
            if let Some(end) = self.next_row_id {
                meta["next-row-id"] = json!(end);
            }
            meta["last-sequence-number"] = json!(self.last_sequence);
            meta["last-updated-ms"] = json!(head.timestamp_ms);
            meta["current-snapshot-id"] = json!(head.snapshot_id);
            if meta["refs"]["main"].is_null() {
                meta["refs"]["main"] = json!({"type":"branch"});
            }
            meta["refs"]["main"]["snapshot-id"] = json!(head.snapshot_id);
            (meta, snapshots)
        })
    }
}
