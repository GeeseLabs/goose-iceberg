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

//! Dual-snapshot file-level diff and `snapshot.summary` watermark helpers for incremental view
//! maintenance (IVM) across GeeseLabs engines.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::Entry;
use crate::Summary;
use crate::TableMetadata;
use crate::error::Context;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::location::object_key;

/// File-level delta between two Iceberg snapshots along a verified ancestor chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotDiff {
    pub from_snapshot_id: Option<i64>,
    pub to_snapshot_id: i64,
    /// Chronological `snapshot.summary["operation"]` values across `(from_snapshot_id,
    /// to_snapshot_id]` (oldest to newest). Empty when `from_snapshot_id == Some(to_snapshot_id)`.
    pub operations: Vec<String>,
    /// Data files (`content == 0`) present in `to` and absent from `from` (weight `+1`).
    pub added_data_files: Vec<Entry>,
    /// Data files (`content == 0`) present in `from` and absent from `to` (weight `-1`).
    pub deleted_data_files: Vec<Entry>,
    /// Delete files (`content == 1 | 2`, including v3 Puffin DVs) added between `from` and `to`.
    pub added_delete_files: Vec<Entry>,
    /// Delete files (`content == 1 | 2`) removed between `from` and `to`.
    pub deleted_delete_files: Vec<Entry>,
}

impl SnapshotDiff {
    /// Returns `true` when no data or delete files changed between snapshots.
    pub fn is_empty(&self) -> bool {
        self.added_data_files.is_empty()
            && self.deleted_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.deleted_delete_files.is_empty()
    }

    /// Returns `true` only when every snapshot strictly between `from_snapshot_id` and
    /// `to_snapshot_id` (inclusive) is a pure `"replace"` (compaction/rewrite with zero logical
    /// row changes). Returns `false` if any `append`, `overwrite`, or `delete` occurred in the
    /// range, or for an initial load (`from_snapshot_id == None`).
    pub fn is_pure_replace(&self) -> bool {
        self.from_snapshot_id.is_some()
            && !self.operations.is_empty()
            && self.operations.iter().all(|op| op == "replace")
    }

    /// Returns `true` when no files were removed and no delete files changed.
    pub fn is_append_only(&self) -> bool {
        self.deleted_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.deleted_delete_files.is_empty()
    }

    /// Returns `true` when any added or removed delete file is an equality delete (`content == 2`).
    pub fn has_equality_deletes(&self) -> bool {
        self.added_delete_files.iter().any(|e| e.content == 2)
            || self.deleted_delete_files.iter().any(|e| e.content == 2)
    }
}

/// Returns `true` when `ancestor_id` is `descendant_id` or reachable via an unbroken
/// `parent_snapshot_id` chain in `table`.
pub fn is_ancestor(table: &TableMetadata, ancestor_id: i64, descendant_id: i64) -> bool {
    let snapshots = table.snapshots();
    if !snapshots.contains_key(&descendant_id) {
        return false;
    }
    let mut cursor = Some(descendant_id);
    let mut visited = BTreeSet::new();
    while let Some(id) = cursor {
        if id == ancestor_id {
            return true;
        }
        if !visited.insert(id) {
            return false;
        }
        cursor = snapshots.get(&id).and_then(|s| s.parent_snapshot_id);
    }
    false
}

fn lineage_operations(
    table: &TableMetadata,
    from_snapshot_id: Option<i64>,
    to_snapshot_id: i64,
) -> Result<Vec<String>> {
    let snapshots = table.snapshots();
    ensure!(
        snapshots.contains_key(&to_snapshot_id),
        "unknown target snapshot {to_snapshot_id}"
    );
    let mut ops = Vec::new();
    let mut visited = BTreeSet::new();
    let mut cursor = Some(to_snapshot_id);
    let mut reached_from = from_snapshot_id.is_none();

    while let Some(id) = cursor {
        if Some(id) == from_snapshot_id {
            reached_from = true;
            break;
        }
        ensure!(visited.insert(id), "cycle detected in snapshot lineage");
        let Some(snap) = snapshots.get(&id) else {
            if let Some(from_id) = from_snapshot_id {
                bail!(
                    "source snapshot {from_id} is not on an unbroken ancestor chain to {to_snapshot_id}; full rescan required"
                );
            }
            break;
        };
        let op = snap
            .summary
            .get("operation")
            .with_context(|| format!("snapshot {id} missing operation in summary"))?;
        ops.push(op.clone());
        cursor = snap.parent_snapshot_id;
    }

    if !reached_from {
        let from_id = from_snapshot_id.unwrap_or_default();
        bail!(
            "source snapshot {from_id} is not an ancestor of target snapshot {to_snapshot_id}; full rescan required"
        );
    }
    ops.reverse();
    Ok(ops)
}

type EntryKey = (u64, String, Option<u64>, Option<u64>);

fn entry_key(entry: &Entry) -> Result<EntryKey> {
    Ok((
        entry.content,
        object_key(&entry.path)?,
        entry.offset,
        entry.length,
    ))
}

/// Computes the exact file-level delta between `from_entries` (at `from_snapshot_id`) and
/// `to_entries` (at `to_snapshot_id`).
///
/// Fails closed with an error if `from_snapshot_id` is `Some(id)` and not on an unbroken
/// `parent_snapshot_id` ancestor chain leading to `to_snapshot_id` (e.g. expired intermediate
/// snapshot, rollback, or sibling branch), preventing silent blind file diffs.
///
/// Entries are matched by `(content, canonical object_key(path), content_offset, content_size)`
/// so Puffin files containing multiple deletion vectors at distinct offsets are tracked
/// individually.
pub fn diff_snapshots(
    table: &TableMetadata,
    from_snapshot_id: Option<i64>,
    from_entries: &[Entry],
    to_snapshot_id: i64,
    to_entries: &[Entry],
) -> Result<SnapshotDiff> {
    let operations = lineage_operations(table, from_snapshot_id, to_snapshot_id)?;
    if from_snapshot_id == Some(to_snapshot_id) {
        return Ok(SnapshotDiff {
            from_snapshot_id,
            to_snapshot_id,
            operations,
            added_data_files: Vec::new(),
            deleted_data_files: Vec::new(),
            added_delete_files: Vec::new(),
            deleted_delete_files: Vec::new(),
        });
    }

    let mut from_map = BTreeMap::new();
    for entry in from_entries {
        from_map.insert(entry_key(entry)?, entry);
    }
    let mut to_map = BTreeMap::new();
    for entry in to_entries {
        to_map.insert(entry_key(entry)?, entry);
    }

    let mut added_data_files = Vec::new();
    let mut added_delete_files = Vec::new();
    for (key, entry) in &to_map {
        if !from_map.contains_key(key) {
            if entry.content == 0 {
                added_data_files.push((*entry).clone());
            } else {
                added_delete_files.push((*entry).clone());
            }
        }
    }

    let mut deleted_data_files = Vec::new();
    let mut deleted_delete_files = Vec::new();
    for (key, entry) in &from_map {
        if !to_map.contains_key(key) {
            if entry.content == 0 {
                deleted_data_files.push((*entry).clone());
            } else {
                deleted_delete_files.push((*entry).clone());
            }
        }
    }

    Ok(SnapshotDiff {
        from_snapshot_id,
        to_snapshot_id,
        operations,
        added_data_files,
        deleted_data_files,
        added_delete_files,
        deleted_delete_files,
    })
}

/// Reads an IVM watermark property from an Iceberg `snapshot.summary` map.
pub fn snapshot_summary_watermark<'a>(summary: &'a Summary, key: &str) -> Option<&'a str> {
    summary.get(key).map(String::as_str)
}

/// Attaches a custom IVM watermark property to an Iceberg `snapshot.summary` map without
/// overwriting reserved Iceberg summary keys (e.g. `operation`).
pub fn set_snapshot_summary_watermark(
    summary: &mut Summary,
    key: impl Into<String>,
    value: impl Into<String>,
) -> Result<()> {
    let key = key.into();
    let value = value.into();
    ensure!(!key.is_empty(), "watermark key must not be empty");
    ensure!(!value.is_empty(), "watermark value must not be empty");
    ensure!(
        !matches!(
            key.as_str(),
            "operation"
                | "added-data-files"
                | "deleted-data-files"
                | "added-records"
                | "deleted-records"
                | "total-data-files"
                | "total-records"
                | "total-delete-files"
                | "total-position-deletes"
                | "total-equality-deletes"
        ),
        "refusing to overwrite reserved Iceberg summary key '{key}'"
    );
    summary.insert(key, value);
    Ok(())
}
