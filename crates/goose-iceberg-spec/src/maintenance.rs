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
//! - Orphan file GC candidate filtering under table-root, control-file, live-set, and grace-window
//!   guards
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
use crate::location::object_key;

/// Table-relative control files that orphan GC must never classify as deletable.
pub const PROTECTED_TABLE_CONTROL_FILES: &[&str] =
    &["metadata/.commit.lock", "metadata/version-hint.text"];

/// Unified retention parameters for snapshot expiration and catalog retention planning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotRetentionPolicy {
    /// Default minimum number of snapshots to keep on each branch ancestry (`>= 1`).
    pub min_snapshots_to_keep: u64,
    /// Optional default maximum age in milliseconds (`now_ms - timestamp_ms <= max_age_ms` is
    /// retained) applied to branch ancestries (unless overridden by branch or table
    /// `history.expire.max-snapshot-age-ms` properties) and to unreferenced staged snapshots.
    pub max_snapshot_age_ms: Option<u64>,
    /// Optional explicit timestamp floor (`timestamp_ms >= older_than_ms` is retained across all
    /// snapshots, e.g. SQL `EXPIRE SNAPSHOTS OLDER THAN <ts>`).
    pub older_than_ms: Option<i64>,
    /// When `true`, also retain the global `min_snapshots_to_keep` most recent snapshots even if
    /// they do not lie on any branch ancestry (SQL `RETAIN LAST N`). When `false`, unreferenced
    /// snapshots are retained only within the table/policy age window.
    pub retain_global_last: bool,
}

impl SnapshotRetentionPolicy {
    /// Construct a strict branch/tag retention policy (used by catalog retention planning).
    pub const fn for_catalog(min_snapshots_to_keep: u64, max_snapshot_age_ms: u64) -> Self {
        Self {
            min_snapshots_to_keep,
            max_snapshot_age_ms: Some(max_snapshot_age_ms),
            older_than_ms: None,
            retain_global_last: false,
        }
    }

    /// Construct a SQL `EXPIRE SNAPSHOTS` retention policy.
    pub fn for_expire_snapshots(retain_last: usize, older_than_ms: Option<i64>) -> Self {
        Self {
            min_snapshots_to_keep: retain_last.max(1) as u64,
            max_snapshot_age_ms: None,
            older_than_ms,
            retain_global_last: true,
        }
    }
}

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
    /// Canonical key matching the caller's live-file key set (from [`object_key`]).
    pub canonical_key: String,
    /// Object size in bytes.
    pub size_bytes: u64,
    /// Last-modified timestamp in milliseconds since Unix epoch (`None` or negative is
    /// conservatively kept).
    pub last_modified_ms: Option<i64>,
}

/// Result of pure sans-IO orphan file GC filtering.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrphanGcPlan {
    pub orphan_uris: Vec<String>,
    pub orphan_keys: BTreeSet<String>,
    pub total_reclaimed_bytes: u64,
}

/// Normalize a table root location into a canonical trailing-slash prefix via [`object_key`].
pub fn canonical_table_root(table_location: &str) -> Result<String> {
    let key = object_key(table_location)?;
    Ok(if key.ends_with('/') {
        key
    } else {
        format!("{key}/")
    })
}

/// Return `true` iff `canonical_key` lies strictly under `canonical_root`, contains no `.` or `..`
/// traversal segment, is not a directory marker (`/`), and is not a protected catalog control file
/// (`metadata/.commit.lock`, `metadata/version-hint.text`).
pub fn is_deletable_table_object(canonical_root: &str, canonical_key: &str) -> bool {
    let Some(relative) = canonical_key.strip_prefix(canonical_root) else {
        return false;
    };
    !relative.is_empty()
        && !relative.ends_with('/')
        && !relative.split('/').any(|part| matches!(part, "." | ".."))
        && !PROTECTED_TABLE_CONTROL_FILES.contains(&relative)
}

/// Return `true` iff `last_modified_ms` is strictly older than `now_ms` by more than `grace_ms`.
///
/// Conservatively returns `false` when `last_modified_ms` is `None`, negative, ahead of `now_ms`
/// (clock skew), or exactly on the `grace_ms` boundary.
pub fn is_past_orphan_grace(last_modified_ms: Option<i64>, now_ms: i64, grace_ms: u64) -> bool {
    let Some(modified) = last_modified_ms else {
        return false;
    };
    modified >= 0 && now_ms > modified && now_ms.abs_diff(modified) > grace_ms
}

/// Compute the set of snapshot IDs that must be retained under the unified Iceberg snapshot
/// expiration and retention rules.
///
/// Always protects:
/// - `current-snapshot-id`,
/// - every snapshot referenced by any branch or tag in `refs`,
/// - per-branch ancestor retention (`min-snapshots-to-keep` / `max-snapshot-age-ms`, falling back
///   to `history.expire.*` table properties and then `policy`, treating an omitted `main` ref as an
///   implicit branch, with cycle detection),
/// - recent unreferenced snapshots (e.g. staged writes not yet attached to a branch ancestry)
///   within the table/policy `max-snapshot-age-ms` window,
/// - when `policy.retain_global_last` is `true`, the global `min_snapshots_to_keep` most recent
///   snapshots by `(timestamp_ms, sequence_number)`,
/// - any snapshot with `timestamp_ms >= older_than_ms`.
pub fn compute_retained_snapshots(
    metadata: &TableMetadata,
    policy: SnapshotRetentionPolicy,
    now_ms: i64,
) -> Result<BTreeSet<i64>> {
    ensure!(
        policy.min_snapshots_to_keep > 0 && now_ms >= 0,
        "invalid retention policy or clock"
    );
    let mut keep_ids = BTreeSet::new();
    let mut branch_ancestors = BTreeSet::new();
    let snapshots = metadata.snapshots();
    let current_id = metadata.current().map(|s| s.snapshot_id);
    if let Some(cur) = current_id {
        keep_ids.insert(cur);
    }

    let raw = metadata.json();
    let props = raw.get("properties").and_then(Value::as_object);
    let table_prop_u64 = |key: &str| -> Result<Option<u64>> {
        props
            .and_then(|p| p.get(&format!("history.expire.{key}")))
            .and_then(Value::as_str)
            .map(|v| {
                v.parse::<u64>()
                    .map_err(|_| SpecError::metadata(format!("Invalid table retention {key}")))
            })
            .transpose()
    };
    let table_min_keep = table_prop_u64("min-snapshots-to-keep")?;
    let table_max_age = table_prop_u64("max-snapshot-age-ms")?;

    let refs = raw
        .get("refs")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_object()
                .ok_or_else(|| SpecError::metadata("Invalid Iceberg snapshot refs"))
        })
        .transpose()?;

    // An omitted `main` ref inherits table/policy retention just like an explicit branch.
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
            let ref_u64 = |key: &str| -> Result<Option<u64>> {
                reference
                    .get(key)
                    .filter(|v| !v.is_null())
                    .map(|value| {
                        value.as_u64().ok_or_else(|| {
                            SpecError::metadata(format!("Invalid branch retention {key}"))
                        })
                    })
                    .transpose()
            };
            let min_count = {
                let configured = ref_u64("min-snapshots-to-keep")?.or(table_min_keep);
                if policy.retain_global_last {
                    configured.unwrap_or(0).max(policy.min_snapshots_to_keep)
                } else {
                    configured.unwrap_or(policy.min_snapshots_to_keep)
                }
            };
            let max_age_ms = ref_u64("max-snapshot-age-ms")?
                .or(table_max_age)
                .or(policy.max_snapshot_age_ms);

            let mut visited = BTreeSet::from([id]);
            branch_ancestors.insert(id);
            while let Some(parent) = head.parent_snapshot_id.and_then(|p| snapshots.get(&p)) {
                if !visited.insert(parent.snapshot_id) {
                    bail!("Cycle in snapshot ancestry");
                }
                branch_ancestors.insert(parent.snapshot_id);
                let within_age = max_age_ms.is_some_and(|age| {
                    now_ms <= parent.timestamp_ms || now_ms.abs_diff(parent.timestamp_ms) <= age
                });
                if visited.len() as u64 <= min_count || within_age {
                    keep_ids.insert(parent.snapshot_id);
                }
                head = parent;
            }
        }
    }

    // Recent unreferenced snapshots (e.g. staged writes) receive the table/policy age window.
    if let Some(age) = table_max_age.or(policy.max_snapshot_age_ms) {
        for snap in snapshots.values() {
            if !branch_ancestors.contains(&snap.snapshot_id)
                && (now_ms <= snap.timestamp_ms || now_ms.abs_diff(snap.timestamp_ms) <= age)
            {
                keep_ids.insert(snap.snapshot_id);
            }
        }
    }

    if policy.retain_global_last {
        let mut by_recency: Vec<_> = snapshots.values().collect();
        by_recency.sort_by_key(|s| (s.timestamp_ms, s.sequence_number));
        let retain_count = usize::try_from(policy.min_snapshots_to_keep).unwrap_or(usize::MAX);
        for snap in by_recency.iter().rev().take(retain_count) {
            keep_ids.insert(snap.snapshot_id);
        }
    }

    if let Some(cutoff) = policy.older_than_ms {
        for snap in snapshots.values() {
            if snap.timestamp_ms >= cutoff {
                keep_ids.insert(snap.snapshot_id);
            }
        }
    }

    Ok(keep_ids)
}

/// Convenience wrapper for SQL `EXPIRE SNAPSHOTS` retention rules.
pub fn retained_snapshot_ids(
    metadata: &TableMetadata,
    retain_last: usize,
    older_than_ms: Option<i64>,
    now_ms: i64,
) -> Result<BTreeSet<i64>> {
    compute_retained_snapshots(
        metadata,
        SnapshotRetentionPolicy::for_expire_snapshots(retain_last, older_than_ms),
        now_ms,
    )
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

/// Filter orphan file candidates under `table_location` against `live_keys` and a `grace_ms`
/// safety window relative to `now_ms`.
///
/// Never marks:
/// - paths outside `table_location`,
/// - directory markers, `.` or `..` traversal segments, or protected catalog control files
///   (`metadata/.commit.lock`, `metadata/version-hint.text`),
/// - objects present in `live_keys`,
/// - objects with missing/negative `last_modified_ms`, clock skew (`modified >= now_ms`), or
///   modified within `grace_ms` (`now_ms - modified <= grace_ms`).
pub fn plan_orphan_gc(
    table_location: &str,
    candidates: &[OrphanCandidate],
    live_keys: &BTreeSet<String>,
    now_ms: i64,
    grace_ms: u64,
) -> Result<OrphanGcPlan> {
    let canonical_root = canonical_table_root(table_location)?;
    let mut orphan_uris = Vec::new();
    let mut orphan_keys = BTreeSet::new();
    let mut total_reclaimed_bytes = 0u64;
    for candidate in candidates {
        if !is_deletable_table_object(&canonical_root, &candidate.canonical_key)
            || live_keys.contains(&candidate.canonical_key)
            || !is_past_orphan_grace(candidate.last_modified_ms, now_ms, grace_ms)
        {
            continue;
        }
        if orphan_keys.insert(candidate.canonical_key.clone()) {
            orphan_uris.push(candidate.uri.clone());
            total_reclaimed_bytes = total_reclaimed_bytes.saturating_add(candidate.size_bytes);
        }
    }
    Ok(OrphanGcPlan {
        orphan_uris,
        orphan_keys,
        total_reclaimed_bytes,
    })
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
