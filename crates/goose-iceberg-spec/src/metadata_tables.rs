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

//! Strongly-typed sans-IO extractors for the 11 standard Apache Iceberg system metadata tables:
//! `$snapshots`, `$history`, `$refs`, `$metadata_log_entries`, `$manifests`, `$all_manifests`,
//! `$files`, `$data_files`, `$delete_files`, `$entries`, and `$partitions`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use serde_json::Map;
use serde_json::Value;

use crate::SnapshotRefKind;
use crate::TableMetadata;
use crate::error::Result;
use crate::manifest::PartitionFieldSummary;
use crate::manifest::raw::RawManifestEntry;
use crate::manifest::raw::RawManifestListEntry;
use crate::manifest::raw::RawPartitionValue;
use crate::refs::snapshot_refs;

/// The 11 standard read-only Apache Iceberg system metadata tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetadataTableKind {
    Snapshots,
    History,
    Refs,
    MetadataLogEntries,
    Manifests,
    AllManifests,
    Files,
    DataFiles,
    DeleteFiles,
    Entries,
    Partitions,
}

impl MetadataTableKind {
    /// All 11 supported Apache Iceberg system metadata table kinds in canonical order.
    pub const ALL: &'static [Self] = &[
        Self::Snapshots,
        Self::History,
        Self::Refs,
        Self::MetadataLogEntries,
        Self::Manifests,
        Self::AllManifests,
        Self::Files,
        Self::DataFiles,
        Self::DeleteFiles,
        Self::Entries,
        Self::Partitions,
    ];

    /// Parse a case-insensitive metadata table name with or without a leading `$`.
    pub fn parse(name: &str) -> Option<Self> {
        let trimmed = name.strip_prefix('$').unwrap_or(name);
        match trimmed.to_ascii_lowercase().as_str() {
            "snapshots" => Some(Self::Snapshots),
            "history" => Some(Self::History),
            "refs" => Some(Self::Refs),
            "metadata_log_entries" => Some(Self::MetadataLogEntries),
            "manifests" => Some(Self::Manifests),
            "all_manifests" => Some(Self::AllManifests),
            "files" => Some(Self::Files),
            "data_files" => Some(Self::DataFiles),
            "delete_files" => Some(Self::DeleteFiles),
            "entries" => Some(Self::Entries),
            "partitions" => Some(Self::Partitions),
            _ => None,
        }
    }

    /// Canonical lowercase metadata table name without leading `$`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Snapshots => "snapshots",
            Self::History => "history",
            Self::Refs => "refs",
            Self::MetadataLogEntries => "metadata_log_entries",
            Self::Manifests => "manifests",
            Self::AllManifests => "all_manifests",
            Self::Files => "files",
            Self::DataFiles => "data_files",
            Self::DeleteFiles => "delete_files",
            Self::Entries => "entries",
            Self::Partitions => "partitions",
        }
    }

    /// Return `true` if evaluating this metadata table requires reading at least one manifest list
    /// Avro file.
    pub const fn requires_manifest_list(self) -> bool {
        matches!(
            self,
            Self::Manifests
                | Self::AllManifests
                | Self::Files
                | Self::DataFiles
                | Self::DeleteFiles
                | Self::Entries
                | Self::Partitions
        )
    }

    /// Return `true` if evaluating this metadata table requires reading manifest Avro files.
    pub const fn requires_manifests(self) -> bool {
        matches!(
            self,
            Self::Files | Self::DataFiles | Self::DeleteFiles | Self::Entries | Self::Partitions
        )
    }

    /// Return `true` if evaluating this metadata table scans across all snapshots in metadata
    /// rather than only the selected snapshot.
    pub const fn scans_all_snapshots(self) -> bool {
        matches!(self, Self::AllManifests)
    }
}

impl fmt::Display for MetadataTableKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Row of `$snapshots`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRecord {
    pub committed_at_ms: i64,
    pub snapshot_id: i64,
    pub parent_id: Option<i64>,
    pub operation: Option<String>,
    pub manifest_list: String,
    pub summary: BTreeMap<String, String>,
}

/// Row of `$history`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryRecord {
    pub made_current_at_ms: i64,
    pub snapshot_id: i64,
    pub parent_id: Option<i64>,
    pub is_current_ancestor: bool,
}

/// Row of `$refs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefRecord {
    pub name: String,
    pub kind: SnapshotRefKind,
    pub snapshot_id: i64,
    pub max_reference_age_in_ms: Option<i64>,
    pub min_snapshots_to_keep: Option<i32>,
    pub max_snapshot_age_in_ms: Option<i64>,
}

/// Row of `$metadata_log_entries`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataLogRecord {
    pub timestamp_ms: i64,
    pub file: String,
    pub latest_snapshot_id: Option<i64>,
    pub latest_schema_id: Option<i32>,
    pub latest_sequence_number: Option<u64>,
}

/// Row of `$manifests` and `$all_manifests`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestRecord {
    pub content: i32,
    pub path: String,
    pub length: i64,
    pub partition_spec_id: i32,
    pub added_snapshot_id: i64,
    pub added_data_files_count: Option<i32>,
    pub existing_data_files_count: Option<i32>,
    pub deleted_data_files_count: Option<i32>,
    pub added_rows_count: Option<i64>,
    pub existing_rows_count: Option<i64>,
    pub deleted_rows_count: Option<i64>,
    pub partition_summaries: Vec<PartitionFieldSummary>,
    /// Populated for `$all_manifests` with the snapshot ID whose manifest list first referenced
    /// this manifest; `None` for single-snapshot `$manifests`.
    pub reference_snapshot_id: Option<i64>,
}

/// Row of `$files`, `$data_files`, and `$delete_files` (also embedded in [`ManifestEntryRecord`]).
#[derive(Clone, Debug, PartialEq)]
pub struct FileRecord {
    pub content: i32,
    pub file_path: String,
    pub file_format: String,
    pub spec_id: i32,
    pub partition: BTreeMap<String, RawPartitionValue>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: BTreeMap<i32, i64>,
    pub value_counts: BTreeMap<i32, i64>,
    pub null_value_counts: BTreeMap<i32, i64>,
    pub nan_value_counts: BTreeMap<i32, i64>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    pub split_offsets: Vec<i64>,
    pub equality_ids: Vec<i32>,
    pub sort_order_id: Option<i32>,
    pub referenced_data_file: Option<String>,
    pub content_offset: Option<i64>,
    pub content_size_in_bytes: Option<i64>,
    pub first_row_id: Option<i64>,
}

impl FileRecord {
    /// Construct a strongly-typed [`FileRecord`] from a decoded [`RawManifestEntry`].
    pub fn from_raw_entry(entry: &RawManifestEntry, spec_id: i32) -> Self {
        let df = &entry.data_file;
        let partition = df
            .partition
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Self {
            content: df.content,
            file_path: df.file_path.clone(),
            file_format: df.file_format.clone(),
            spec_id,
            partition,
            record_count: df.record_count,
            file_size_in_bytes: df.file_size_in_bytes,
            column_sizes: df.column_sizes.clone(),
            value_counts: df.value_counts.clone(),
            null_value_counts: df.null_value_counts.clone(),
            nan_value_counts: df.nan_value_counts.clone(),
            lower_bounds: df.lower_bounds.clone(),
            upper_bounds: df.upper_bounds.clone(),
            split_offsets: df.split_offsets.clone(),
            equality_ids: df.equality_ids.clone(),
            sort_order_id: df.sort_order_id,
            referenced_data_file: df.referenced_data_file.clone(),
            content_offset: df.content_offset,
            content_size_in_bytes: df.content_size_in_bytes,
            first_row_id: entry.first_row_id,
        }
    }
}

/// Row of `$entries` (preserving `ADDED`, `EXISTING`, and `DELETED` manifest entries).
#[derive(Clone, Debug, PartialEq)]
pub struct ManifestEntryRecord {
    pub status: i32,
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    pub data_file: FileRecord,
}

/// Row of `$partitions`.
#[derive(Clone, Debug, PartialEq)]
pub struct PartitionRecord {
    pub partition: BTreeMap<String, RawPartitionValue>,
    pub spec_id: i32,
    pub record_count: i64,
    pub file_count: i32,
    pub total_data_file_size_in_bytes: i64,
    pub position_delete_record_count: i64,
    pub position_delete_file_count: i32,
    pub equality_delete_record_count: i64,
    pub equality_delete_file_count: i32,
    pub last_updated_at_ms: Option<i64>,
    pub last_updated_snapshot_id: Option<i64>,
}

/// Extract `$snapshots` records sorted by `(committed_at_ms, sequence_number, snapshot_id)`.
pub fn extract_snapshots(metadata: &TableMetadata) -> Vec<SnapshotRecord> {
    let mut snaps: Vec<_> = metadata.snapshots().values().collect();
    snaps.sort_by_key(|s| (s.timestamp_ms, s.sequence_number, s.snapshot_id));
    snaps
        .into_iter()
        .map(|snap| SnapshotRecord {
            committed_at_ms: snap.timestamp_ms,
            snapshot_id: snap.snapshot_id,
            parent_id: snap.parent_snapshot_id,
            operation: snap.summary.get("operation").cloned(),
            manifest_list: snap.manifest_list.clone(),
            summary: snap.summary.clone(),
        })
        .collect()
}

/// Extract `$history` records from `snapshot-log` (falling back to snapshots in commit order when
/// `snapshot-log` is absent or empty) with cycle-safe `is_current_ancestor` computation.
pub fn extract_history(metadata: &TableMetadata) -> Vec<HistoryRecord> {
    let snapshots = metadata.snapshots();
    let mut current_ancestors = BTreeSet::new();
    let mut next = metadata.current().map(|s| s.snapshot_id);
    while let Some(id) = next {
        if !current_ancestors.insert(id) {
            break;
        }
        next = snapshots
            .get(&id)
            .and_then(|s| s.parent_snapshot_id)
            .filter(|&parent| parent >= 0);
    }

    let entries: Vec<(i64, i64)> = if let Some(log) = metadata
        .json()
        .get("snapshot-log")
        .and_then(Value::as_array)
        && !log.is_empty()
    {
        log.iter()
            .filter_map(|entry| {
                let ts = entry.get("timestamp-ms")?.as_i64()?;
                let sid = entry.get("snapshot-id")?.as_i64()?;
                Some((ts, sid))
            })
            .collect()
    } else {
        let mut snaps: Vec<_> = snapshots.values().collect();
        snaps.sort_by_key(|s| (s.timestamp_ms, s.sequence_number, s.snapshot_id));
        snaps
            .into_iter()
            .map(|s| (s.timestamp_ms, s.snapshot_id))
            .collect()
    };

    entries
        .into_iter()
        .map(|(made_current_at_ms, snapshot_id)| HistoryRecord {
            made_current_at_ms,
            snapshot_id,
            parent_id: snapshots
                .get(&snapshot_id)
                .and_then(|s| s.parent_snapshot_id),
            is_current_ancestor: current_ancestors.contains(&snapshot_id),
        })
        .collect()
}

/// Extract `$refs` records sorted by reference name (including the implicit `main` branch when
/// `current-snapshot-id` is set and `refs` omits an explicit `"main"` entry).
pub fn extract_refs(metadata: &TableMetadata) -> Result<Vec<RefRecord>> {
    let mut refs = snapshot_refs(metadata)?;
    if !refs.contains_key("main")
        && let Some(current) = metadata.current()
    {
        refs.insert(
            "main".to_owned(),
            crate::SnapshotRef {
                snapshot_id: current.snapshot_id,
                kind: SnapshotRefKind::Branch,
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        );
    }
    Ok(refs
        .into_iter()
        .map(|(name, spec)| RefRecord {
            name,
            kind: spec.kind,
            snapshot_id: spec.snapshot_id,
            max_reference_age_in_ms: spec.max_ref_age_ms,
            min_snapshots_to_keep: spec
                .min_snapshots_to_keep
                .and_then(|v| i32::try_from(v).ok()),
            max_snapshot_age_in_ms: spec.max_snapshot_age_ms,
        })
        .collect())
}

/// Extract `$metadata_log_entries` from `metadata-log` plus an optional `current_metadata_file`,
/// matching each entry to the latest snapshot committed at or before its `timestamp_ms`.
pub fn extract_metadata_log_entries(
    metadata: &TableMetadata,
    current_metadata_file: Option<&str>,
) -> Vec<MetadataLogRecord> {
    let mut raw_entries: Vec<(i64, String)> = metadata
        .json()
        .get("metadata-log")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let ts = entry.get("timestamp-ms")?.as_i64()?;
            let file = entry.get("metadata-file")?.as_str()?.to_owned();
            Some((ts, file))
        })
        .collect();

    if let Some(current_file) = current_metadata_file.filter(|s| !s.is_empty()) {
        let already_present = raw_entries.iter().any(|(_, file)| file == current_file);
        if !already_present {
            let last_updated_ms = metadata
                .json()
                .get("last-updated-ms")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            raw_entries.push((last_updated_ms, current_file.to_owned()));
        }
    }

    raw_entries.sort_by_key(|(ts, _)| *ts);

    let mut snaps: Vec<_> = metadata.snapshots().values().collect();
    snaps.sort_by_key(|s| (s.timestamp_ms, s.sequence_number, s.snapshot_id));

    raw_entries
        .into_iter()
        .map(|(timestamp_ms, file)| {
            let latest = snaps
                .iter()
                .rev()
                .find(|s| s.timestamp_ms <= timestamp_ms)
                .copied();
            MetadataLogRecord {
                timestamp_ms,
                file,
                latest_snapshot_id: latest.map(|s| s.snapshot_id),
                latest_schema_id: latest.and_then(|s| s.schema_id),
                latest_sequence_number: latest.map(|s| s.sequence_number),
            }
        })
        .collect()
}

fn manifest_record_from_raw(
    entry: &RawManifestListEntry,
    reference_snapshot_id: Option<i64>,
) -> ManifestRecord {
    ManifestRecord {
        content: entry.content,
        path: entry.manifest_path.clone(),
        length: entry.manifest_length,
        partition_spec_id: entry.partition_spec_id,
        added_snapshot_id: entry.added_snapshot_id,
        added_data_files_count: entry.added_files_count,
        existing_data_files_count: entry.existing_files_count,
        deleted_data_files_count: entry.deleted_files_count,
        added_rows_count: entry.added_rows_count,
        existing_rows_count: entry.existing_rows_count,
        deleted_rows_count: entry.deleted_rows_count,
        partition_summaries: entry.partitions.clone().unwrap_or_default(),
        reference_snapshot_id,
    }
}

/// Extract `$manifests` records for a single snapshot's decoded manifest list.
pub fn extract_manifests(entries: &[RawManifestListEntry]) -> Vec<ManifestRecord> {
    entries
        .iter()
        .map(|entry| manifest_record_from_raw(entry, None))
        .collect()
}

/// Extract `$all_manifests` records across `(snapshot_id, manifest_list_entries)` pairs,
/// deduplicating shared manifests by `(manifest_path, partition_spec_id, added_snapshot_id)` while
/// retaining the first referencing `snapshot_id`.
pub fn extract_all_manifests(
    snapshot_lists: &[(i64, &[RawManifestListEntry])],
) -> Vec<ManifestRecord> {
    let mut seen: BTreeSet<(&str, i32, i64)> = BTreeSet::new();
    let mut out = Vec::new();
    for &(snapshot_id, list) in snapshot_lists {
        for entry in list {
            if seen.insert((
                entry.manifest_path.as_str(),
                entry.partition_spec_id,
                entry.added_snapshot_id,
            )) {
                out.push(manifest_record_from_raw(entry, Some(snapshot_id)));
            }
        }
    }
    out
}

/// Extract `$files` records (all live data + delete entries, excluding `status == 2` `DELETED`).
pub fn extract_files(spec_id: i32, entries: &[RawManifestEntry]) -> Vec<FileRecord> {
    entries
        .iter()
        .filter(|e| e.status != 2)
        .map(|e| FileRecord::from_raw_entry(e, spec_id))
        .collect()
}

/// Extract `$data_files` records (live data files: `status != 2 && content == 0`).
pub fn extract_data_files(spec_id: i32, entries: &[RawManifestEntry]) -> Vec<FileRecord> {
    entries
        .iter()
        .filter(|e| e.status != 2 && e.data_file.content == 0)
        .map(|e| FileRecord::from_raw_entry(e, spec_id))
        .collect()
}

/// Extract `$delete_files` records (live position & equality delete files:
/// `status != 2 && content != 0`).
pub fn extract_delete_files(spec_id: i32, entries: &[RawManifestEntry]) -> Vec<FileRecord> {
    entries
        .iter()
        .filter(|e| e.status != 2 && e.data_file.content != 0)
        .map(|e| FileRecord::from_raw_entry(e, spec_id))
        .collect()
}

/// Extract `$entries` records (including `ADDED`, `EXISTING`, and `DELETED` entries), applying
/// Iceberg v2/v3 manifest inheritance for omitted `snapshot_id`, `sequence_number`, and
/// `file_sequence_number` on `ADDED` (`status == 1`) entries.
pub fn extract_entries(
    spec_id: i32,
    manifest_added_snapshot_id: i64,
    manifest_sequence_number: i64,
    entries: &[RawManifestEntry],
) -> Vec<ManifestEntryRecord> {
    entries
        .iter()
        .map(|entry| {
            let snapshot_id = entry.snapshot_id.or(Some(manifest_added_snapshot_id));
            let is_added = entry.status == 1;
            let sequence_number = entry
                .sequence_number
                .or_else(|| is_added.then_some(manifest_sequence_number));
            let file_sequence_number = entry
                .file_sequence_number
                .or_else(|| is_added.then_some(manifest_sequence_number));
            ManifestEntryRecord {
                status: entry.status,
                snapshot_id,
                sequence_number,
                file_sequence_number,
                data_file: FileRecord::from_raw_entry(entry, spec_id),
            }
        })
        .collect()
}

/// Lowercase `0x`-prefixed hex encoding for raw byte values (bounds, binary/fixed partition
/// values).
pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2 + 2);
    out.push_str("0x");
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Render a [`RawPartitionValue`] into canonical deterministic JSON.
pub fn raw_partition_value_to_json(value: &RawPartitionValue) -> Value {
    match value {
        RawPartitionValue::Null => Value::Null,
        RawPartitionValue::Boolean(b) => Value::Bool(*b),
        RawPartitionValue::Int(v) | RawPartitionValue::Date(v) => Value::from(*v),
        RawPartitionValue::Long(v)
        | RawPartitionValue::TimestampMicros(v)
        | RawPartitionValue::TimeMicros(v) => Value::from(*v),
        RawPartitionValue::Float(v) if v.is_finite() => serde_json::json!(*v),
        RawPartitionValue::Float(v) => Value::String(v.to_string()),
        RawPartitionValue::Double(v) if v.is_finite() => serde_json::json!(*v),
        RawPartitionValue::Double(v) => Value::String(v.to_string()),
        RawPartitionValue::String(s) => Value::String(s.clone()),
        RawPartitionValue::Bytes(b)
        | RawPartitionValue::Fixed(b)
        | RawPartitionValue::Decimal { bytes: b, .. } => Value::String(hex_encode(b)),
        RawPartitionValue::Uuid(u) => Value::String(hex_encode(u)),
    }
}

/// Render an ordered partition map into a canonical deterministic JSON object.
pub fn partition_to_json(partition: &BTreeMap<String, RawPartitionValue>) -> Value {
    let mut map = Map::new();
    for (k, v) in partition {
        map.insert(k.clone(), raw_partition_value_to_json(v));
    }
    Value::Object(map)
}

#[derive(Default)]
struct PartitionTotals {
    partition: BTreeMap<String, RawPartitionValue>,
    record_count: i64,
    file_count: i32,
    total_data_file_size_in_bytes: i64,
    pos_del_records: i64,
    pos_del_files: i32,
    eq_del_records: i64,
    eq_del_files: i32,
    last_updated: Option<(i64, i64)>,
}

impl PartitionTotals {
    fn add(&mut self, entry: &RawManifestEntry, updated: Option<(i64, i64)>) {
        let df = &entry.data_file;
        match df.content {
            0 => {
                self.total_data_file_size_in_bytes = self
                    .total_data_file_size_in_bytes
                    .saturating_add(df.file_size_in_bytes);
                self.record_count = self.record_count.saturating_add(df.record_count);
                self.file_count = self.file_count.saturating_add(1);
            }
            1 => {
                self.pos_del_records = self.pos_del_records.saturating_add(df.record_count);
                self.pos_del_files = self.pos_del_files.saturating_add(1);
            }
            2 => {
                self.eq_del_records = self.eq_del_records.saturating_add(df.record_count);
                self.eq_del_files = self.eq_del_files.saturating_add(1);
            }
            _ => {}
        }
        self.last_updated = self.last_updated.max(updated);
    }
}

/// Streaming incremental aggregator for `$partitions` records, allowing callers to feed one
/// manifest at a time without buffering all manifests in memory.
pub struct PartitionAggregator {
    snap_ts_by_id: BTreeMap<i64, i64>,
    groups: BTreeMap<(i32, String), PartitionTotals>,
}

impl PartitionAggregator {
    /// Construct a new aggregator indexed by snapshot timestamps from `metadata`.
    pub fn new(metadata: &TableMetadata) -> Self {
        let snap_ts_by_id = metadata
            .snapshots()
            .values()
            .map(|s| (s.snapshot_id, s.timestamp_ms))
            .collect();
        Self {
            snap_ts_by_id,
            groups: BTreeMap::new(),
        }
    }

    /// Observe a single [`RawManifestEntry`] belonging to a manifest with `spec_id` and
    /// `manifest_added_snapshot_id`. Ignores `DELETED` (`status == 2`) entries.
    ///
    /// Returns `true` when this entry opened a new `(spec_id, partition)` group (useful for
    /// memory-budget accounting).
    pub fn observe_entry(
        &mut self,
        spec_id: i32,
        manifest_added_snapshot_id: i64,
        entry: &RawManifestEntry,
    ) -> bool {
        if entry.status == 2 {
            return false;
        }
        let partition: BTreeMap<String, RawPartitionValue> = entry
            .data_file
            .partition
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key_str = partition_to_json(&partition).to_string();
        let snapshot = entry.snapshot_id.unwrap_or(manifest_added_snapshot_id);
        let updated = self.snap_ts_by_id.get(&snapshot).map(|&ms| (ms, snapshot));
        let group_key = (spec_id, key_str);
        match self.groups.entry(group_key) {
            std::collections::btree_map::Entry::Occupied(mut occ) => {
                occ.get_mut().add(entry, updated);
                false
            }
            std::collections::btree_map::Entry::Vacant(vac) => {
                let totals = vac.insert(PartitionTotals {
                    partition,
                    ..Default::default()
                });
                totals.add(entry, updated);
                true
            }
        }
    }

    /// Observe all entries of one decoded manifest.
    pub fn observe_manifest(
        &mut self,
        spec_id: i32,
        manifest_added_snapshot_id: i64,
        entries: &[RawManifestEntry],
    ) {
        for entry in entries {
            self.observe_entry(spec_id, manifest_added_snapshot_id, entry);
        }
    }

    /// Return the number of distinct `(spec_id, partition)` groups currently tracked.
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Finalize and emit deterministically sorted `$partitions` records.
    pub fn finish(self) -> Vec<PartitionRecord> {
        self.groups
            .into_iter()
            .map(|((spec_id, _), totals)| PartitionRecord {
                partition: totals.partition,
                spec_id,
                record_count: totals.record_count,
                file_count: totals.file_count,
                total_data_file_size_in_bytes: totals.total_data_file_size_in_bytes,
                position_delete_record_count: totals.pos_del_records,
                position_delete_file_count: totals.pos_del_files,
                equality_delete_record_count: totals.eq_del_records,
                equality_delete_file_count: totals.eq_del_files,
                last_updated_at_ms: totals.last_updated.map(|(ms, _)| ms),
                last_updated_snapshot_id: totals.last_updated.map(|(_, id)| id),
            })
            .collect()
    }
}
