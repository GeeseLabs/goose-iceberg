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

//! Sans-IO Iceberg lifecycle maintenance state machines:
//! - Snapshot expiration (`EXPIRE SNAPSHOTS`) retention & metadata pruning
//! - Orphan file GC candidate filtering under safety-window + live-set guards
//! - `MAINTAIN` commit-layer invariants (`replace`-only check, v3 manifest row-ID range
//!   disjointness, and immutable snapshot-GC transition verification)

use std::collections::BTreeSet;
use std::hash::Hash;

use serde_json::Value;
use serde_json::json;

use crate::TableMetadata;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;

/// Planned metadata transition for `EXPIRE SNAPSHOTS`.
#[derive(Clone, Debug)]
pub struct ExpireSnapshotsPlan {
    pub kept_snapshot_ids: BTreeSet<i64>,
    pub expired_snapshot_ids: BTreeSet<i64>,
    pub next_metadata: TableMetadata,
}

/// Candidate object discovered during orphan file GC scanning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrphanCandidate {
    /// Original object URI / path to delete if orphaned.
    pub uri: String,
    /// Canonical key matching the caller's live-file key set.
    pub canonical_key: String,
    /// Object size in bytes.
    pub size_bytes: u64,
    /// Last-modified timestamp in milliseconds since Unix epoch (`None` is conservatively kept).
    pub last_modified_ms: Option<i64>,
}

/// Result of pure sans-IO orphan file GC filtering.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrphanGcPlan {
    pub orphan_uris: Vec<String>,
    pub total_reclaimed_bytes: u64,
}

/// Compute the set of snapshot IDs that must be retained under Iceberg snapshot expiration rules.
///
/// Always protects:
/// - `current-snapshot-id`,
/// - every snapshot referenced by any branch or tag in `refs`,
/// - per-branch ancestor retention (`min-snapshots-to-keep` / `max-snapshot-age-ms`, falling back
///   to `history.expire.*` table properties and treating an omitted `main` ref as an implicit
///   branch),
/// - the most recent `retain_last.max(1)` snapshots by `(timestamp_ms, sequence_number)`,
/// - any snapshot with `timestamp_ms >= older_than_ms`.
pub fn retained_snapshot_ids(
    metadata: &TableMetadata,
    retain_last: usize,
    older_than_ms: Option<i64>,
    now_ms: i64,
) -> Result<BTreeSet<i64>> {
    let retain_count = retain_last.max(1);
    let mut keep_ids = BTreeSet::new();
    let snapshots = metadata.snapshots();
    let current_id = metadata.current().map(|s| s.snapshot_id);
    if let Some(cur) = current_id {
        keep_ids.insert(cur);
    }

    let raw = metadata.json();
    let props = raw.get("properties").and_then(Value::as_object);
    let refs = raw
        .get("refs")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_object()
                .ok_or_else(|| SpecError::metadata("Invalid Iceberg snapshot refs"))
        })
        .transpose()?;

    // An omitted `main` ref inherits table retention properties just like an explicit branch.
    let implicit_main = current_id
        .filter(|&id| id >= 0 && !refs.is_some_and(|r| r.contains_key("main")))
        .map(|id| json!({"type": "branch", "snapshot-id": id}));

    for reference in refs
        .into_iter()
        .flat_map(|r| r.values())
        .chain(implicit_main.as_ref())
    {
        let id = reference
            .get("snapshot-id")
            .and_then(Value::as_i64)
            .ok_or_else(|| SpecError::metadata("Invalid snapshot ref ID"))?;
        let mut head = snapshots
            .get(&id)
            .ok_or_else(|| SpecError::metadata("Snapshot ref points to missing snapshot"))?;
        keep_ids.insert(id);

        if reference.get("type").and_then(Value::as_str) == Some("branch") {
            let read_retention = |key: &str| -> Result<Option<u64>> {
                if let Some(value) = reference.get(key) {
                    return value.as_u64().map(Some).ok_or_else(|| {
                        SpecError::metadata(format!("Invalid branch retention {key}"))
                    });
                }
                props
                    .and_then(|p| p.get(&format!("history.expire.{key}")))
                    .and_then(Value::as_str)
                    .map(|v| {
                        v.parse::<u64>().map_err(|_| {
                            SpecError::metadata(format!("Invalid table retention {key}"))
                        })
                    })
                    .transpose()
            };
            let min_count = read_retention("min-snapshots-to-keep")?
                .unwrap_or(0)
                .max(retain_count as u64);
            let cutoff = read_retention("max-snapshot-age-ms")?
                .map(|age| now_ms.saturating_sub(i64::try_from(age).unwrap_or(i64::MAX)));
            let mut visited = BTreeSet::from([id]);
            while let Some(parent) = head.parent_snapshot_id.and_then(|p| snapshots.get(&p)) {
                if !visited.insert(parent.snapshot_id) {
                    bail!("Cycle in snapshot ancestry");
                }
                if visited.len() as u64 <= min_count
                    || cutoff.is_some_and(|c| parent.timestamp_ms >= c)
                {
                    keep_ids.insert(parent.snapshot_id);
                }
                head = parent;
            }
        }
    }

    let mut by_recency: Vec<_> = snapshots.values().collect();
    by_recency.sort_by_key(|s| (s.timestamp_ms, s.sequence_number));
    for snap in by_recency.iter().rev().take(retain_count) {
        keep_ids.insert(snap.snapshot_id);
    }
    if let Some(cutoff) = older_than_ms {
        for snap in snapshots.values() {
            if snap.timestamp_ms >= cutoff {
                keep_ids.insert(snap.snapshot_id);
            }
        }
    }

    Ok(keep_ids)
}

/// Build a validated [`ExpireSnapshotsPlan`] pruning expired snapshots and `snapshot-log` entries
/// while keeping every immutable metadata field, schema, partition spec, ref, and retained
/// snapshot untouched.
pub fn plan_expire_snapshots(
    metadata: &TableMetadata,
    retain_last: usize,
    older_than_ms: Option<i64>,
    now_ms: i64,
) -> Result<ExpireSnapshotsPlan> {
    ensure!(now_ms >= 0, "invalid expiration timestamp");
    let kept = retained_snapshot_ids(metadata, retain_last, older_than_ms, now_ms)?;
    let expired: BTreeSet<i64> = metadata
        .snapshots()
        .keys()
        .copied()
        .filter(|id| !kept.contains(id))
        .collect();
    if expired.is_empty() {
        return Ok(ExpireSnapshotsPlan {
            kept_snapshot_ids: kept,
            expired_snapshot_ids: expired,
            next_metadata: metadata.clone(),
        });
    }

    let mut raw = metadata.json().clone();
    if let Some(snaps) = raw.get_mut("snapshots").and_then(Value::as_array_mut) {
        snaps.retain(|s| {
            s.get("snapshot-id")
                .and_then(Value::as_i64)
                .is_some_and(|id| kept.contains(&id))
        });
    }
    if let Some(log) = raw.get_mut("snapshot-log").and_then(Value::as_array_mut) {
        log.retain(|entry| {
            entry
                .get("snapshot-id")
                .and_then(Value::as_i64)
                .is_some_and(|id| kept.contains(&id))
        });
    }
    let prev_updated = raw["last-updated-ms"].as_i64().unwrap_or(0);
    raw["last-updated-ms"] = json!(prev_updated.max(now_ms));
    let next_metadata = TableMetadata::validate(raw)?;

    let empty_set: BTreeSet<&str> = BTreeSet::new();
    validate_snapshot_gc_transition(metadata, &next_metadata, &empty_set, &empty_set)?;

    Ok(ExpireSnapshotsPlan {
        kept_snapshot_ids: kept,
        expired_snapshot_ids: expired,
        next_metadata,
    })
}

/// Filter orphan file candidates against the `live_keys` set and a safety-window `cutoff_ms`.
///
/// Any candidate present in `live_keys`, missing a `last_modified_ms`, or modified at or after
/// `cutoff_ms` is preserved.
pub fn plan_orphan_gc(
    candidates: &[OrphanCandidate],
    live_keys: &BTreeSet<String>,
    cutoff_ms: i64,
) -> OrphanGcPlan {
    let mut orphan_uris = Vec::new();
    let mut total_reclaimed_bytes = 0u64;
    for candidate in candidates {
        if live_keys.contains(&candidate.canonical_key) {
            continue;
        }
        if candidate
            .last_modified_ms
            .is_none_or(|modified| modified >= cutoff_ms)
        {
            continue;
        }
        orphan_uris.push(candidate.uri.clone());
        total_reclaimed_bytes = total_reclaimed_bytes.saturating_add(candidate.size_bytes);
    }
    OrphanGcPlan {
        orphan_uris,
        total_reclaimed_bytes,
    }
}

/// Enforce that `MAINTAIN` data compaction commits only emit Iceberg `replace` snapshots.
pub fn validate_maintain_commit_operation(operation: &str) -> Result<()> {
    ensure!(
        operation == "replace",
        SpecErrorKind::InvalidMetadata,
        "MAINTAIN privilege only permits 'replace' compaction snapshots, rejected operation '{operation}'"
    );
    Ok(())
}

/// Validate that every newly allocated v3 data manifest row-ID range `[first, first + unassigned)`
/// lies within `[floor, ceiling)` and that no two ranges overlap.
pub fn validate_v3_manifest_row_id_ranges(
    ranges: &[(Option<u64>, u64)],
    floor: u64,
    ceiling: u64,
) -> Result<()> {
    let mut checked: Vec<(u64, u64)> = Vec::new();
    for &(first_opt, unassigned_rows) in ranges {
        if unassigned_rows == 0 {
            continue;
        }
        let Some(first) = first_opt else {
            bail!(
                SpecErrorKind::InvalidManifest,
                "MAINTAIN v3 compaction output manifest missing first_row_id"
            );
        };
        let end = first
            .checked_add(unassigned_rows)
            .ok_or_else(|| SpecError::manifest("v3 manifest row ID range overflow"))?;
        ensure!(
            first >= floor && end <= ceiling,
            SpecErrorKind::InvalidManifest,
            "MAINTAIN v3 compaction row ID range [{first}, {end}) outside [{floor}, {ceiling})"
        );
        checked.push((first, end));
    }
    checked.sort_unstable_by_key(|&(start, _)| start);
    for pair in checked.windows(2) {
        ensure!(
            pair[0].1 <= pair[1].0,
            SpecErrorKind::InvalidManifest,
            "MAINTAIN v3 compaction produced overlapping row ID ranges [{}, {}) and [{}, {})",
            pair[0].0,
            pair[0].1,
            pair[1].0,
            pair[1].1
        );
    }
    Ok(())
}

/// Validate a snapshot expiration (`EXPIRE SNAPSHOTS`) metadata transition and GC deletion set
/// before publishing metadata or deleting files.
pub fn validate_snapshot_gc_transition<K: Ord + Eq + Hash>(
    before: &TableMetadata,
    after: &TableMetadata,
    kept_files: &BTreeSet<K>,
    files_to_delete: &BTreeSet<K>,
) -> Result<()> {
    let b = before.json();
    let a = after.json();
    for field in [
        "table-uuid",
        "format-version",
        "location",
        "properties",
        "last-sequence-number",
        "next-row-id",
        "last-column-id",
    ] {
        ensure!(
            a.get(field) == b.get(field),
            "MAINTAIN snapshot GC cannot change immutable table field '{field}'"
        );
    }
    ensure!(
        after.current().map(|s| s.snapshot_id) == before.current().map(|s| s.snapshot_id),
        "MAINTAIN snapshot GC cannot change current-snapshot-id"
    );
    ensure!(
        after.schema_id() == before.schema_id() && a.get("schemas") == b.get("schemas"),
        "MAINTAIN snapshot GC cannot modify table schemas"
    );
    ensure!(
        a.get("default-spec-id") == b.get("default-spec-id")
            && a.get("partition-specs") == b.get("partition-specs"),
        "MAINTAIN snapshot GC cannot modify partition specs"
    );
    ensure!(
        a.get("refs") == b.get("refs"),
        "MAINTAIN snapshot GC cannot modify branch or tag refs"
    );

    let before_snaps = before.snapshots();
    let after_snaps = after.snapshots();
    if let Some(cur) = before.current() {
        ensure!(
            after_snaps.contains_key(&cur.snapshot_id),
            "MAINTAIN snapshot GC cannot expire current snapshot {}",
            cur.snapshot_id
        );
    }
    if let Some(refs) = b.get("refs").and_then(Value::as_object) {
        for (ref_name, spec) in refs {
            if let Some(sid) = spec.get("snapshot-id").and_then(Value::as_i64) {
                ensure!(
                    after_snaps.contains_key(&sid),
                    "MAINTAIN snapshot GC cannot expire snapshot {sid} referenced by '{ref_name}'"
                );
            }
        }
    }
    for (&snap_id, after_snap) in after_snaps {
        let Some(before_snap) = before_snaps.get(&snap_id) else {
            bail!("MAINTAIN snapshot GC cannot introduce new snapshot {snap_id}");
        };
        ensure!(
            after_snap.parent_snapshot_id == before_snap.parent_snapshot_id
                && after_snap.sequence_number == before_snap.sequence_number
                && after_snap.timestamp_ms == before_snap.timestamp_ms
                && after_snap.manifest_list == before_snap.manifest_list
                && after_snap.schema_id == before_snap.schema_id
                && after_snap.first_row_id == before_snap.first_row_id
                && after_snap.added_rows == before_snap.added_rows
                && after_snap.summary == before_snap.summary,
            "MAINTAIN snapshot GC cannot mutate retained snapshot {snap_id}"
        );
    }
    ensure!(
        files_to_delete.is_disjoint(kept_files),
        "MAINTAIN snapshot GC attempted to delete a file still referenced by retained snapshots"
    );
    Ok(())
}
