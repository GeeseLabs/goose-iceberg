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

//! Optimistic concurrency control (OCC) rebase validation for Iceberg row-level DML commits.
//!
//! Proves snapshot-chain compatibility, file-level stability, Puffin deletion-vector row
//! disjointness, and pure-`replace` (`OPTIMIZE`) file substitution without performing any I/O.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use roaring::RoaringTreemap;

use crate::Snapshot;
use crate::TableMetadata;
use crate::error::Result;
use crate::error::SpecError;
use crate::manifest::Entry;

const APPEND_FORBIDDEN_NONZERO_KEYS: &[&str] = &[
    "deleted-data-files",
    "added-delete-files",
    "removed-delete-files",
    "added-position-delete-files",
    "removed-position-delete-files",
    "added-equality-delete-files",
    "removed-equality-delete-files",
    "added-dvs",
    "removed-dvs",
    "added-position-deletes",
    "removed-position-deletes",
    "added-equality-deletes",
    "removed-equality-deletes",
];

const REPLACE_FORBIDDEN_ADDED_DELETE_KEYS: &[&str] = &[
    "added-delete-files",
    "added-position-delete-files",
    "added-equality-delete-files",
    "added-dvs",
    "added-position-deletes",
    "added-equality-deletes",
];

/// Isolation policy governing which intervening commits a row-level DML commit may rebase over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ConflictPolicy {
    /// Strictest isolation: only pure physical `replace` (`OPTIMIZE`) commits may intervene.
    Serializable,
    /// Snapshot isolation: pure `append` and pure `replace` commits may intervene.
    #[default]
    Snapshot,
    /// Row-disjoint isolation: concurrent `append`, `replace`, `delete`, or `overwrite` commits
    /// may intervene provided every targeted data file stays live (or was replaced solely by a
    /// pure `replace`) and any concurrent deletes on targeted files are disjoint Puffin DVs.
    Disjoint,
}

/// Validated intervening snapshot lineage between a request's `base_snapshot_id` and the current
/// table head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebaseChain {
    /// Snapshot ID the writer originally read from.
    pub base_snapshot_id: i64,
    /// Sequence number of `base_snapshot_id`.
    pub base_sequence_number: u64,
    /// Set of intervening snapshot IDs strictly after `base_snapshot_id` up to and including head.
    pub intervening_snapshots: BTreeSet<i64>,
    /// Intervening snapshot IDs ordered chronologically from oldest (child of base) to head.
    pub intervening_ordered: Vec<i64>,
    /// Whether intervening delete files are permitted (true only under
    /// [`ConflictPolicy::Disjoint`]).
    pub allow_intervening_deletes: bool,
    /// True when every intervening snapshot is a pure `replace` (`OPTIMIZE`) commit.
    pub all_intervening_pure_replace: bool,
}

/// Normalized snapshot entry metadata used by sans-IO OCC file disjointness proofs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackedEntry {
    /// Canonicalized file identity key (as normalized by the caller's storage layer).
    pub file_key: String,
    /// Effective sequence number (inherited from manifest when entry omits it).
    pub effective_sequence_number: u64,
    /// Snapshot ID that introduced this entry, if recorded.
    pub snapshot_id: Option<i64>,
    /// Partition spec ID under which this entry was written.
    pub spec_id: i32,
    /// Iceberg file content kind (`0 = DATA`, `1 = POSITION_DELETES`, `2 = EQUALITY_DELETES`).
    pub content: i32,
    /// True when this entry is a v3 Puffin deletion vector targeting a single data file.
    pub is_puffin_dv: bool,
    /// Canonicalized `referenced_data_file` key when this entry is a scoped delete/DV.
    pub referenced_data_file_key: Option<String>,
    /// Number of records recorded in this file entry.
    pub record_count: u64,
}

impl TrackedEntry {
    /// Construct a [`TrackedEntry`] from a high-level manifest [`Entry`] using caller-provided
    /// canonicalization for file paths.
    pub fn from_manifest_entry(
        entry: &Entry,
        mut normalize_path: impl FnMut(&str) -> String,
    ) -> Self {
        let is_puffin_dv = entry.content == 1
            && (entry
                .file_format
                .as_deref()
                .is_some_and(|f| f.eq_ignore_ascii_case("PUFFIN"))
                || entry.offset.is_some());
        Self {
            file_key: normalize_path(&entry.path),
            effective_sequence_number: entry.sequence,
            snapshot_id: Some(entry.snapshot),
            spec_id: entry.spec_id,
            content: i32::try_from(entry.content).unwrap_or(i32::MAX),
            is_puffin_dv,
            referenced_data_file_key: entry.reference.as_deref().map(normalize_path),
            record_count: entry.count,
        }
    }

    /// True when this entry was introduced strictly after `chain.base_snapshot_id`.
    pub fn is_intervening(&self, chain: &RebaseChain) -> bool {
        self.effective_sequence_number > chain.base_sequence_number
            || self
                .snapshot_id
                .is_some_and(|sid| chain.intervening_snapshots.contains(&sid))
    }
}

/// Loaded data and delete entries for a single snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotFileSet {
    pub data: Vec<TrackedEntry>,
    pub deletes: Vec<TrackedEntry>,
}

fn summary_zero(snap: &Snapshot, key: &str) -> bool {
    snap.summary
        .get(key)
        .is_none_or(|raw| raw.parse::<u64>() == Ok(0))
}

/// Return `true` when `snap` is a pure append (no deleted data files and no delete-file mutations).
pub fn is_pure_append(snap: &Snapshot) -> bool {
    snap.summary.get("operation").map(String::as_str) == Some("append")
        && APPEND_FORBIDDEN_NONZERO_KEYS
            .iter()
            .all(|key| summary_zero(snap, key))
}

/// Return `true` when `snap` is a pure physical `replace` (`OPTIMIZE`) without newly added deletes.
pub fn is_pure_replace(snap: &Snapshot) -> bool {
    snap.summary.get("operation").map(String::as_str) == Some("replace")
        && REPLACE_FORBIDDEN_ADDED_DELETE_KEYS
            .iter()
            .all(|key| summary_zero(snap, key))
}

/// Return `true` when `snap` has an Iceberg DML/compaction operation admissible under
/// [`ConflictPolicy::Disjoint`].
pub fn is_disjoint_dml_op(snap: &Snapshot) -> bool {
    matches!(
        snap.summary.get("operation").map(String::as_str),
        Some("append" | "replace" | "delete" | "overwrite")
    )
}

/// Validate that every intervening snapshot strictly between `base_snapshot_id` and
/// `metadata.current()` satisfies `policy` on an unchanged schema.
pub fn validate_rebase_chain(
    metadata: &TableMetadata,
    base_snapshot_id: i64,
    base_schema_id: Option<i32>,
    policy: ConflictPolicy,
) -> Result<RebaseChain> {
    let Some(head) = metadata.current() else {
        return Err(SpecError::conflict(format!(
            "Iceberg DML conflict: expected snapshot {base_snapshot_id}, found None"
        )));
    };
    let current_id = head.snapshot_id;
    let snapshots = metadata.snapshots();
    let Some(base_snap) = snapshots.get(&base_snapshot_id) else {
        return Err(SpecError::conflict(format!(
            "Iceberg DML conflict: base snapshot {base_snapshot_id} is no longer retained (head {current_id})"
        )));
    };
    let expected_schema_id = base_schema_id.or(base_snap.schema_id);
    if expected_schema_id != Some(metadata.schema_id()) {
        return Err(SpecError::conflict(format!(
            "Iceberg DML conflict: schema evolved since base snapshot {base_snapshot_id}"
        )));
    }

    let mut intervening = BTreeSet::new();
    let mut intervening_ordered = Vec::new();
    let mut all_intervening_pure_replace = true;
    let mut cursor = Some(current_id);
    while let Some(snap_id) = cursor {
        if snap_id == base_snapshot_id {
            intervening_ordered.reverse();
            return Ok(RebaseChain {
                base_snapshot_id,
                base_sequence_number: base_snap.sequence_number,
                intervening_snapshots: intervening,
                intervening_ordered,
                allow_intervening_deletes: policy == ConflictPolicy::Disjoint,
                all_intervening_pure_replace,
            });
        }
        if !intervening.insert(snap_id) {
            return Err(SpecError::conflict(format!(
                "Iceberg DML conflict: cyclic snapshot lineage at {snap_id}"
            )));
        }
        intervening_ordered.push(snap_id);
        let Some(snap) = snapshots.get(&snap_id) else {
            return Err(SpecError::conflict(format!(
                "Iceberg DML conflict: ancestor snapshot {snap_id} missing from metadata"
            )));
        };
        if snap.schema_id != expected_schema_id {
            return Err(SpecError::conflict(format!(
                "Iceberg DML conflict: schema evolved in concurrent snapshot {snap_id}"
            )));
        }
        all_intervening_pure_replace &= is_pure_replace(snap);
        let allowed = match policy {
            ConflictPolicy::Serializable => is_pure_replace(snap),
            ConflictPolicy::Snapshot => is_pure_append(snap) || is_pure_replace(snap),
            ConflictPolicy::Disjoint => is_disjoint_dml_op(snap),
        };
        if !allowed {
            let op = snap
                .summary
                .get("operation")
                .map_or("unknown", String::as_str);
            return Err(SpecError::conflict(format!(
                "Iceberg DML conflict: concurrent {op} snapshot {snap_id} cannot rebase under {policy:?} isolation (base {base_snapshot_id}, head {current_id})"
            )));
        }
        cursor = snap.parent_snapshot_id;
    }

    Err(SpecError::conflict(format!(
        "Iceberg DML conflict: base snapshot {base_snapshot_id} is not an ancestor of head {current_id}"
    )))
}

/// Prove that the newly added Puffin deletion-vector positions (`head_dv - base_dv`) are strictly
/// disjoint from `requested_positions`.
pub fn validate_dv_disjointness(
    head_dv: &RoaringTreemap,
    base_dv: &RoaringTreemap,
    requested_positions: &RoaringTreemap,
) -> Result<()> {
    let delta_dv = head_dv - base_dv;
    if !(&delta_dv & requested_positions).is_empty() {
        return Err(SpecError::conflict(
            "Iceberg DML conflict: concurrent Puffin DV modified overlapping row position(s) in target data file",
        ));
    }
    Ok(())
}

/// Check file-level stability and concurrent delete admissibility for every live targeted data file
/// in `head_files`, calling `delete_applies` for partition/sequence applicability and
/// `load_dv_pair` to fetch `(head_dv, base_dv)` only when an intervening Puffin DV touches a
/// target.
pub fn validate_live_target_disjointness<FApplies, FLoadDv>(
    chain: &RebaseChain,
    head_files: &SnapshotFileSet,
    requested_by_key: &BTreeMap<String, RoaringTreemap>,
    mut delete_applies: FApplies,
    mut load_dv_pair: FLoadDv,
) -> Result<()>
where
    FApplies: FnMut(&TrackedEntry, &TrackedEntry) -> bool,
    FLoadDv: FnMut(&TrackedEntry) -> Result<(RoaringTreemap, RoaringTreemap, bool)>,
{
    let intervening_deletes: Vec<&TrackedEntry> = head_files
        .deletes
        .iter()
        .filter(|d| d.is_intervening(chain))
        .collect();

    if !chain.allow_intervening_deletes && !intervening_deletes.is_empty() {
        return Err(SpecError::conflict(
            "Iceberg DML conflict: concurrent snapshot introduced delete files",
        ));
    }

    for data in &head_files.data {
        let Some(req_pos) = requested_by_key.get(&data.file_key) else {
            continue;
        };
        if data.is_intervening(chain) {
            return Err(SpecError::conflict(
                "Iceberg DML target data file was modified by a concurrent snapshot",
            ));
        }
        if intervening_deletes.is_empty() {
            continue;
        }
        let applicable: Vec<&TrackedEntry> = intervening_deletes
            .iter()
            .copied()
            .filter(|del| delete_applies(data, del))
            .collect();
        if applicable.is_empty() {
            continue;
        }
        let all_target_dvs = applicable.iter().all(|del| {
            del.is_puffin_dv
                && del
                    .referenced_data_file_key
                    .as_deref()
                    .is_some_and(|rf| rf == data.file_key)
        });
        if !all_target_dvs {
            return Err(SpecError::conflict(
                "Iceberg DML conflict: concurrent snapshot added a non-DV delete file affecting a target data file",
            ));
        }
        let (dv_head, dv_base, head_has_non_dv) = load_dv_pair(data)?;
        if head_has_non_dv {
            return Err(SpecError::conflict(
                "Iceberg DML conflict: target data file has non-DV delete files alongside concurrent Puffin DV",
            ));
        }
        validate_dv_disjointness(&dv_head, &dv_base, req_pos)?;
    }

    Ok(())
}

/// Prove that every missing target file in `missing_keys` was live in `base_files`, was never
/// removed or targeted by any intervening non-`replace` snapshot, and was replaced solely by pure
/// physical `replace` (`OPTIMIZE`) compaction.
pub fn missing_targets_replaced_solely_by_pure_replace<FLoadSnap, FApplies>(
    chain: &RebaseChain,
    metadata: &TableMetadata,
    base_files: &SnapshotFileSet,
    missing_keys: &BTreeSet<String>,
    mut load_snapshot_files: FLoadSnap,
    mut delete_applies: FApplies,
) -> Result<bool>
where
    FLoadSnap: FnMut(&Snapshot) -> Result<SnapshotFileSet>,
    FApplies: FnMut(&TrackedEntry, &TrackedEntry) -> bool,
{
    if missing_keys.is_empty() {
        return Ok(false);
    }
    let mut base_missing: BTreeMap<&str, &TrackedEntry> = BTreeMap::new();
    for data in &base_files.data {
        if missing_keys.contains(&data.file_key) {
            base_missing.insert(data.file_key.as_str(), data);
        }
    }
    if base_missing.len() != missing_keys.len() {
        return Ok(false);
    }

    if chain.all_intervening_pure_replace {
        return Ok(!chain.intervening_ordered.is_empty());
    }

    let snapshots = metadata.snapshots();
    let mut still_live: BTreeSet<String> = missing_keys.clone();
    let mut saw_pure_replace = false;
    for &snap_id in &chain.intervening_ordered {
        let Some(snap) = snapshots.get(&snap_id) else {
            return Ok(false);
        };
        if is_pure_append(snap) {
            continue;
        }
        let snap_files = load_snapshot_files(snap)?;
        let snap_live: BTreeSet<&str> = snap_files
            .data
            .iter()
            .map(|d| d.file_key.as_str())
            .collect();
        let removed_here: Vec<String> = still_live
            .iter()
            .filter(|k| !snap_live.contains(k.as_str()))
            .cloned()
            .collect();
        if is_pure_replace(snap) {
            if !removed_here.is_empty() {
                saw_pure_replace = true;
                for k in removed_here {
                    still_live.remove(&k);
                }
            }
            continue;
        }
        if !removed_here.is_empty() {
            return Ok(false);
        }
        let snap_new_deletes: Vec<&TrackedEntry> = snap_files
            .deletes
            .iter()
            .filter(|d| {
                d.snapshot_id == Some(snap.snapshot_id)
                    || d.effective_sequence_number == snap.sequence_number
            })
            .collect();
        if !snap_new_deletes.is_empty() {
            for k in &still_live {
                if let Some(data) = base_missing.get(k.as_str())
                    && snap_new_deletes.iter().any(|del| delete_applies(data, del))
                {
                    return Ok(false);
                }
            }
        }
    }

    Ok(saw_pure_replace && still_live.is_empty())
}
