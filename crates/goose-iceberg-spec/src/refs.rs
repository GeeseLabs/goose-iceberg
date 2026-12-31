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

/// Resolve a [`SnapshotSelector`] against `metadata` via [`TableMetadata::resolve_selector`].
pub fn resolve_selector<'a>(
    metadata: &'a TableMetadata,
    selector: &SnapshotSelector,
) -> Result<Option<&'a Snapshot>> {
    metadata.resolve_selector(selector)
}

fn validate_ref_name(name: &str) -> Result<()> {
    let trimmed = name.trim();
    ensure!(
        !trimmed.is_empty() && trimmed == name,
        "Iceberg ref name cannot be empty or have leading/trailing whitespace"
    );
    Ok(())
}

fn append_snapshot_log_if_needed(
    raw: &mut Value,
    snapshot_id: i64,
    timestamp_ms: i64,
) -> Result<()> {
    if raw.get("snapshot-log").is_none_or(Value::is_null) {
        raw["snapshot-log"] = json!([]);
    }
    let log = raw["snapshot-log"]
        .as_array_mut()
        .ok_or_else(|| SpecError::metadata("metadata snapshot-log must be a JSON array"))?;
    let last_id = log
        .last()
        .and_then(|entry| entry.get("snapshot-id"))
        .and_then(Value::as_i64);
    if last_id != Some(snapshot_id) {
        log.push(json!({
            "timestamp-ms": timestamp_ms,
            "snapshot-id": snapshot_id,
        }));
    }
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
    let prev_updated = raw["last-updated-ms"].as_i64().unwrap_or(0);
    let updated_ms = prev_updated.max(now_ms);
    let mut main_head_changed_to: Option<i64> = None;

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
                main_head_changed_to = Some(*snapshot_id);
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
                    main_head_changed_to = Some(*target_snapshot_id);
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
    if let Some(new_main_id) = main_head_changed_to {
        append_snapshot_log_if_needed(&mut raw, new_main_id, updated_ms)?;
    }
    raw["last-updated-ms"] = json!(updated_ms);
    let validated = TableMetadata::validate(raw)?;
    Ok((validated, true))
}
