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

//! Sans-IO Apache Iceberg snapshot selector resolution and branch/tag reference evolution.

use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use crate::Snapshot;
use crate::SnapshotRef;
use crate::SnapshotRefKind;
use crate::SnapshotSelector;
use crate::TableMetadata;
use crate::diff::is_ancestor;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::bail;
use crate::error::ensure;

/// Mutation to `metadata.refs` (branch or tag lifecycle operation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefUpdate {
    /// Create (or, when `replace` is true, move) a named branch pointing to `snapshot_id`.
    CreateBranch {
        name: String,
        snapshot_id: i64,
        min_snapshots_to_keep: Option<i64>,
        max_snapshot_age_ms: Option<i64>,
        max_ref_age_ms: Option<i64>,
        replace: bool,
    },
    /// Create (or, when `replace` is true, move) a named tag pointing to `snapshot_id`.
    CreateTag {
        name: String,
        snapshot_id: i64,
        max_ref_age_ms: Option<i64>,
        replace: bool,
    },
    /// Fast-forward an existing branch to `target_snapshot_id`, requiring the branch's current
    /// snapshot to be an ancestor of `target_snapshot_id` (or equal to it).
    FastForwardBranch {
        name: String,
        target_snapshot_id: i64,
    },
    /// Remove a non-`main` branch or tag.
    RemoveRef {
        name: String,
        expected_kind: Option<SnapshotRefKind>,
        if_exists: bool,
    },
}

/// Read all parsed [`SnapshotRef`] entries from `metadata.refs`.
pub fn snapshot_refs(metadata: &TableMetadata) -> Result<BTreeMap<String, SnapshotRef>> {
    let mut out = BTreeMap::new();
    let Some(map) = metadata.json().get("refs").and_then(Value::as_object) else {
        return Ok(out);
    };
    for (name, raw) in map {
        let parsed: SnapshotRef = serde_json::from_value(raw.clone())?;
        out.insert(name.clone(), parsed);
    }
    Ok(out)
}

/// Resolve a [`SnapshotSelector`] against `metadata`.
///
/// - [`SnapshotSelector::Current`] returns `Ok(None)` for an empty table with no current snapshot.
/// - [`SnapshotSelector::SnapshotId`], [`SnapshotSelector::Branch`], and [`SnapshotSelector::Tag`]
///   error when the requested snapshot or reference does not exist (or has the wrong ref kind).
/// - [`SnapshotSelector::TimestampMs`] selects the latest snapshot in `snapshot-log` (or snapshot
///   table when `snapshot-log` is absent) whose timestamp is `<= target_ms`.
pub fn resolve_selector<'a>(
    metadata: &'a TableMetadata,
    selector: &SnapshotSelector,
) -> Result<Option<&'a Snapshot>> {
    let snapshots = metadata.snapshots();
    match selector {
        SnapshotSelector::Current => Ok(metadata.current()),
        SnapshotSelector::SnapshotId(id) => {
            let snap = snapshots
                .get(id)
                .ok_or_else(|| SpecError::metadata(format!("Iceberg snapshot {id} not found")))?;
            Ok(Some(snap))
        }
        SnapshotSelector::Branch(name) => {
            resolve_named_ref(metadata, name, SnapshotRefKind::Branch).map(Some)
        }
        SnapshotSelector::Tag(name) => {
            resolve_named_ref(metadata, name, SnapshotRefKind::Tag).map(Some)
        }
        SnapshotSelector::TimestampMs(target_ms) => {
            let best_from_log = metadata
                .json()
                .get("snapshot-log")
                .and_then(Value::as_array)
                .and_then(|log| {
                    log.iter()
                        .filter_map(|entry| {
                            let ts = entry.get("timestamp-ms")?.as_i64()?;
                            let sid = entry.get("snapshot-id")?.as_i64()?;
                            (ts <= *target_ms).then_some((ts, sid))
                        })
                        .filter(|(_, sid)| snapshots.contains_key(sid))
                        .max_by_key(|(ts, _)| *ts)
                        .and_then(|(_, sid)| snapshots.get(&sid))
                });
            if let Some(snap) = best_from_log {
                return Ok(Some(snap));
            }
            let best_direct = snapshots
                .values()
                .filter(|s| s.timestamp_ms <= *target_ms)
                .max_by_key(|s| (s.timestamp_ms, s.sequence_number));
            let snap = best_direct.ok_or_else(|| {
                SpecError::metadata(format!(
                    "No Iceberg snapshot found at or before timestamp {target_ms}"
                ))
            })?;
            Ok(Some(snap))
        }
    }
}

fn resolve_named_ref<'a>(
    metadata: &'a TableMetadata,
    name: &str,
    expected_kind: SnapshotRefKind,
) -> Result<&'a Snapshot> {
    let snapshots = metadata.snapshots();
    let refs = snapshot_refs(metadata)?;
    if let Some(entry) = refs.get(name) {
        ensure!(
            entry.kind == expected_kind,
            "Iceberg ref '{name}' is a {}, not a {}",
            entry.kind.as_str(),
            expected_kind.as_str()
        );
        return snapshots.get(&entry.snapshot_id).ok_or_else(|| {
            SpecError::metadata(format!(
                "Iceberg {} '{name}' points to missing snapshot {}",
                expected_kind.as_str(),
                entry.snapshot_id
            ))
        });
    }
    if expected_kind == SnapshotRefKind::Branch
        && name == "main"
        && let Some(cur) = metadata.current()
    {
        return Ok(cur);
    }
    bail!("Iceberg {} '{name}' not found", expected_kind.as_str())
}

fn validate_ref_name(name: &str) -> Result<()> {
    ensure!(!name.trim().is_empty(), "Iceberg ref name cannot be empty");
    Ok(())
}

fn validate_positive_opt(label: &str, val: Option<i64>) -> Result<()> {
    if let Some(v) = val {
        ensure!(v > 0, "Iceberg ref {label} must be positive, found {v}");
    }
    Ok(())
}

/// Apply a [`RefUpdate`] to `metadata`, returning `(updated_metadata, changed)`.
///
/// The returned [`TableMetadata`] is fully re-validated through [`TableMetadata::validate`].
pub fn apply_ref_update(
    metadata: &TableMetadata,
    update: &RefUpdate,
    now_ms: i64,
) -> Result<(TableMetadata, bool)> {
    ensure!(now_ms >= 0, "invalid metadata update timestamp");
    let snapshots = metadata.snapshots();
    let mut raw = metadata.json().clone();
    if raw.get("refs").is_none_or(Value::is_null) {
        raw["refs"] = json!({});
    }
    let refs_obj = raw["refs"]
        .as_object_mut()
        .ok_or_else(|| SpecError::metadata("metadata refs must be a JSON object"))?;

    let mut changed = false;
    match update {
        RefUpdate::CreateBranch {
            name,
            snapshot_id,
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            max_ref_age_ms,
            replace,
        } => {
            validate_ref_name(name)?;
            validate_positive_opt("min-snapshots-to-keep", *min_snapshots_to_keep)?;
            validate_positive_opt("max-snapshot-age-ms", *max_snapshot_age_ms)?;
            validate_positive_opt("max-ref-age-ms", *max_ref_age_ms)?;
            ensure!(
                snapshots.contains_key(snapshot_id),
                "Cannot point branch '{name}' to unknown snapshot {snapshot_id}"
            );
            if let Some(existing) = refs_obj.get(name) {
                let parsed: SnapshotRef = serde_json::from_value(existing.clone())?;
                if parsed.kind != SnapshotRefKind::Branch {
                    bail!("Iceberg ref '{name}' already exists as a tag");
                }
                if !replace {
                    bail!("Iceberg branch '{name}' already exists");
                }
            } else if name == "main" && metadata.current().is_some() && !replace {
                bail!("Iceberg branch 'main' already exists");
            }
            let next_ref = SnapshotRef {
                snapshot_id: *snapshot_id,
                kind: SnapshotRefKind::Branch,
                min_snapshots_to_keep: *min_snapshots_to_keep,
                max_snapshot_age_ms: *max_snapshot_age_ms,
                max_ref_age_ms: *max_ref_age_ms,
            };
            let next_val = serde_json::to_value(&next_ref)?;
            if refs_obj.get(name) != Some(&next_val) {
                refs_obj.insert(name.clone(), next_val);
                changed = true;
            }
            if name == "main" && raw["current-snapshot-id"].as_i64() != Some(*snapshot_id) {
                raw["current-snapshot-id"] = json!(*snapshot_id);
                changed = true;
            }
        }
        RefUpdate::CreateTag {
            name,
            snapshot_id,
            max_ref_age_ms,
            replace,
        } => {
            validate_ref_name(name)?;
            ensure!(name != "main", "Cannot create a tag named 'main'");
            validate_positive_opt("max-ref-age-ms", *max_ref_age_ms)?;
            ensure!(
                snapshots.contains_key(snapshot_id),
                "Cannot point tag '{name}' to unknown snapshot {snapshot_id}"
            );
            if let Some(existing) = refs_obj.get(name) {
                let parsed: SnapshotRef = serde_json::from_value(existing.clone())?;
                if parsed.kind != SnapshotRefKind::Tag {
                    bail!("Iceberg ref '{name}' already exists as a branch");
                }
                if !replace {
                    bail!("Iceberg tag '{name}' already exists");
                }
            }
            let next_ref = SnapshotRef {
                snapshot_id: *snapshot_id,
                kind: SnapshotRefKind::Tag,
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: *max_ref_age_ms,
            };
            let next_val = serde_json::to_value(&next_ref)?;
            if refs_obj.get(name) != Some(&next_val) {
                refs_obj.insert(name.clone(), next_val);
                changed = true;
            }
        }
        RefUpdate::FastForwardBranch {
            name,
            target_snapshot_id,
        } => {
            validate_ref_name(name)?;
            ensure!(
                snapshots.contains_key(target_snapshot_id),
                "Cannot fast-forward branch '{name}' to unknown snapshot {target_snapshot_id}"
            );
            let existing = if let Some(raw_ref) = refs_obj.get(name) {
                let parsed: SnapshotRef = serde_json::from_value(raw_ref.clone())?;
                ensure!(
                    parsed.kind == SnapshotRefKind::Branch,
                    "Cannot fast-forward tag '{name}'"
                );
                parsed
            } else if name == "main"
                && let Some(cur) = metadata.current()
            {
                SnapshotRef {
                    snapshot_id: cur.snapshot_id,
                    kind: SnapshotRefKind::Branch,
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                }
            } else {
                bail!("Iceberg branch '{name}' not found");
            };
            if existing.snapshot_id != *target_snapshot_id {
                ensure!(
                    is_ancestor(metadata, existing.snapshot_id, *target_snapshot_id),
                    "Cannot fast-forward branch '{name}': snapshot {} is not an ancestor of {}",
                    existing.snapshot_id,
                    target_snapshot_id
                );
                let mut updated = existing;
                updated.snapshot_id = *target_snapshot_id;
                refs_obj.insert(name.clone(), serde_json::to_value(&updated)?);
                if name == "main" {
                    raw["current-snapshot-id"] = json!(*target_snapshot_id);
                }
                changed = true;
            }
        }
        RefUpdate::RemoveRef {
            name,
            expected_kind,
            if_exists,
        } => {
            validate_ref_name(name)?;
            ensure!(name != "main", "Cannot remove the 'main' branch");
            let Some(existing) = refs_obj.get(name) else {
                if *if_exists {
                    return Ok((metadata.clone(), false));
                }
                bail!("Iceberg ref '{name}' not found");
            };
            if let Some(expected) = expected_kind {
                let parsed: SnapshotRef = serde_json::from_value(existing.clone())?;
                ensure!(
                    parsed.kind == *expected,
                    "Iceberg ref '{name}' is a {}, not a {}",
                    parsed.kind.as_str(),
                    expected.as_str()
                );
            }
            refs_obj.remove(name);
            changed = true;
        }
    }

    if !changed {
        return Ok((metadata.clone(), false));
    }
    let prev_updated = raw["last-updated-ms"].as_i64().unwrap_or(0);
    raw["last-updated-ms"] = json!(prev_updated.max(now_ms));
    let validated = TableMetadata::validate(raw)?;
    Ok((validated, true))
}
