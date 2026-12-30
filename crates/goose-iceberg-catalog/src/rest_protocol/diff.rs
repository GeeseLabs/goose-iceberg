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

//! Pure sans-IO Iceberg REST v1 table & view commit diffing and HTTP status / publish-ambiguity
//! classification.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewMetadata;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

use super::payloads::CommitTableRequest;
use super::payloads::RestTableIdentifier;
use crate::CreateViewRequest;
use crate::ReplaceViewRequest;
use crate::error::CatalogStoreError;
use crate::error::CatalogStoreErrorKind;
use crate::error::Context;
use crate::error::Result;
use crate::error::ensure;

/// Classify a non-2xx Iceberg REST HTTP status code into a [`CatalogStoreErrorKind`].
pub const fn classify_rest_http_status(status: u16) -> CatalogStoreErrorKind {
    match status {
        400 | 406 | 422 => CatalogStoreErrorKind::InvalidInput,
        401 => CatalogStoreErrorKind::AuthRequired,
        403 => CatalogStoreErrorKind::AccessDenied,
        404 => CatalogStoreErrorKind::NotFound,
        408 | 504 => CatalogStoreErrorKind::Timeout,
        409 => CatalogStoreErrorKind::Conflict,
        410 | 419 => CatalogStoreErrorKind::Expired,
        429 => CatalogStoreErrorKind::QuotaExceeded,
        _ => CatalogStoreErrorKind::Transport,
    }
}

fn redact_uri_query_in_text(text: &str) -> String {
    text.split_whitespace()
        .map(|word| {
            if word.contains("://")
                && let Some((head, _)) = word.split_once('?')
            {
                format!("{head}?[redacted]")
            } else {
                word.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Extract a sanitized, bounded (`<= 256` chars, control-char-free) diagnostic message from an
/// Iceberg REST `{"error": {"message": "..."}}` body, returning `None` if the text contains
/// credential-bearing keywords.
pub fn extract_safe_iceberg_error_detail(body: &[u8]) -> Option<String> {
    let parsed = serde_json::from_slice::<Value>(body).ok()?;
    let detail = parsed.get("error")?.get("message")?.as_str()?;
    let safe = redact_uri_query_in_text(detail);
    let lower = safe.to_ascii_lowercase();
    if ["token", "secret", "password", "authorization", "credential"]
        .iter()
        .any(|kw| lower.contains(kw))
    {
        return None;
    }
    let cleaned: String = safe.chars().filter(|c| !c.is_control()).take(256).collect();
    (!cleaned.is_empty()).then_some(cleaned)
}

/// Return `true` when an error kind proves a mutating REST publish request was definitively
/// rejected before taking effect.
pub const fn is_definite_publish_rejection(kind: CatalogStoreErrorKind) -> bool {
    kind.is_definite_publish_rejection()
}

/// Classify a mutating REST publish error: preserves definitive rejections (`Conflict`,
/// `AccessDenied`, `AuthRequired`, `Expired`, `InvalidInput`, `NotFound`) and promotes ambiguous
/// transport/timeout/5xx/decode failures to [`CatalogStoreErrorKind::CommitUnknown`].
pub fn classify_publish_error(error: CatalogStoreError) -> CatalogStoreError {
    if is_definite_publish_rejection(error.kind()) {
        return error;
    }
    let detail = error.message().to_owned();
    CatalogStoreError::commit_unknown(format!("Iceberg REST commit outcome unknown: {detail}"))
}

fn items<'a>(metadata: &'a Value, collection: &str) -> impl Iterator<Item = &'a Value> {
    metadata[collection].as_array().into_iter().flatten()
}

fn normalized_refs(metadata: &Value) -> Map<String, Value> {
    let mut refs = metadata["refs"].as_object().cloned().unwrap_or_default();
    if let Some(id) = metadata["current-snapshot-id"]
        .as_i64()
        .filter(|&id| id >= 0)
    {
        refs.entry("main")
            .or_insert_with(|| json!({"type": "branch", "snapshot-id": id}));
    }
    refs
}

/// Build Iceberg REST table commit `requirements` pinning every present identifier and branch/tag
/// snapshot reference of `base` (or `[{"type": "assert-create"}]` when `base` is `None` or
/// `Value::Null`).
pub fn build_table_commit_requirements(base: Option<&Value>) -> Vec<Value> {
    let Some(base) = base.filter(|v| !v.is_null()) else {
        return vec![json!({"type": "assert-create"})];
    };
    let mut requirements = vec![json!({"type": "assert-table-uuid", "uuid": base["table-uuid"]})];
    for (kind, field, key) in [
        (
            "assert-current-schema-id",
            "current-schema-id",
            "current-schema-id",
        ),
        (
            "assert-last-assigned-field-id",
            "last-assigned-field-id",
            "last-column-id",
        ),
        (
            "assert-default-spec-id",
            "default-spec-id",
            "default-spec-id",
        ),
        (
            "assert-last-assigned-partition-id",
            "last-assigned-partition-id",
            "last-partition-id",
        ),
        (
            "assert-default-sort-order-id",
            "default-sort-order-id",
            "default-sort-order-id",
        ),
    ] {
        if let Some(value) = base.get(key).filter(|v| !v.is_null()) {
            requirements.push(json!({"type": kind, (field): value}));
        }
    }
    let refs = normalized_refs(base);
    let names: BTreeSet<&str> = refs.keys().map(String::as_str).chain(["main"]).collect();
    for name in names {
        let snapshot = refs.get(name).map(|r| &r["snapshot-id"]);
        requirements.push(json!({
            "type": "assert-ref-snapshot-id",
            "ref": name,
            "snapshot-id": snapshot,
        }));
    }
    requirements
}

/// Options controlling Iceberg REST table commit update generation.
#[derive(Clone, Copy, Debug, Default)]
pub struct TableUpdateDiffOptions {
    /// Emit `-1` (`last-added`) when `set-current-schema`, `set-default-spec`, or
    /// `set-default-sort-order` selects a definition added in the same commit request.
    pub use_last_added_id_sentinel: bool,
    /// Reject removals from `schemas`, `partition-specs`, or `sort-orders` and mutations to
    /// `statistics`, `partition-statistics`, or `encryption-keys`.
    pub strict_immutable_collections: bool,
    /// Trim trailing `/` on `set-location` updates.
    pub trim_location_slash: bool,
}

/// Compute Iceberg REST table commit `updates` transforming `base` (`Value::Null` for a new table)
/// into `next`, starting from `initial_updates` (e.g. an explicit `assign-uuid` from
/// `stage-create`).
pub fn build_table_commit_updates(
    base: &Value,
    next: &Value,
    mut updates: Vec<Value>,
    options: TableUpdateDiffOptions,
) -> Result<Vec<Value>> {
    if base.is_null()
        && updates.iter().all(|u| u["action"] != "assign-uuid")
        && !next["table-uuid"].is_null()
    {
        updates.push(json!({"action": "assign-uuid", "uuid": next["table-uuid"]}));
    }
    if base["format-version"] != next["format-version"] {
        updates.push(json!({
            "action": "upgrade-format-version",
            "format-version": next["format-version"],
        }));
    }
    if base.is_null() || base["location"] != next["location"] {
        let loc_str = next["location"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("missing location")?;
        let loc = if options.trim_location_slash {
            loc_str.trim_end_matches('/')
        } else {
            loc_str
        };
        updates.push(json!({"action": "set-location", "location": loc}));
    }

    let mut last_added: BTreeMap<&str, &Value> = BTreeMap::new();
    for (collection, id, action, field, selector) in [
        ("schemas", "schema-id", "add-schema", "schema", "schema-id"),
        ("partition-specs", "spec-id", "add-spec", "spec", "spec-id"),
        (
            "sort-orders",
            "order-id",
            "add-sort-order",
            "sort-order",
            "sort-order-id",
        ),
    ] {
        let mut prior_by_id: BTreeMap<i64, &Value> = BTreeMap::new();
        for v in items(base, collection) {
            let key = v[id]
                .as_i64()
                .with_context(|| format!("missing integer {id} in {collection}"))?;
            prior_by_id.insert(key, v);
        }
        for item in items(next, collection) {
            let key = item[id]
                .as_i64()
                .with_context(|| format!("missing integer {id} in {collection}"))?;
            if let Some(prior) = prior_by_id.remove(&key) {
                ensure!(
                    item == prior,
                    CatalogStoreErrorKind::InvalidInput,
                    "changed immutable {id}"
                );
            } else {
                updates.push(json!({"action": action, (field): item}));
                last_added.insert(selector, &item[id]);
            }
        }
        if options.strict_immutable_collections {
            ensure!(
                prior_by_id.is_empty(),
                CatalogStoreErrorKind::InvalidInput,
                "unsupported removal from {collection}"
            );
        }
    }

    for (key, action, field) in [
        ("current-schema-id", "set-current-schema", "schema-id"),
        ("default-spec-id", "set-default-spec", "spec-id"),
        (
            "default-sort-order-id",
            "set-default-sort-order",
            "sort-order-id",
        ),
    ] {
        if base[key] != next[key] {
            let id = if options.use_last_added_id_sentinel
                && last_added.get(field) == Some(&&next[key])
            {
                json!(-1)
            } else {
                next[key].clone()
            };
            updates.push(json!({"action": action, (field): id}));
        }
    }

    let previous_ids: BTreeSet<i64> = items(base, "snapshots")
        .filter_map(|s| s["snapshot-id"].as_i64())
        .collect();
    let next_ids: BTreeSet<i64> = items(next, "snapshots")
        .filter_map(|s| s["snapshot-id"].as_i64())
        .collect();
    let mut added_snapshots: Vec<&Value> = items(next, "snapshots")
        .filter(|s| {
            !s["snapshot-id"]
                .as_i64()
                .is_some_and(|id| previous_ids.contains(&id))
        })
        .collect();
    added_snapshots.sort_by_key(|s| s["sequence-number"].as_u64());
    for snap in added_snapshots {
        updates.push(json!({"action": "add-snapshot", "snapshot": snap}));
    }

    let before_refs = normalized_refs(base);
    let after_refs = normalized_refs(next);
    let ref_names: BTreeSet<&str> = before_refs
        .keys()
        .chain(after_refs.keys())
        .map(String::as_str)
        .collect();
    for name in ref_names {
        if before_refs.get(name) != after_refs.get(name) {
            if let Some(reference) = after_refs.get(name) {
                let mut update = reference.clone();
                update["action"] = json!("set-snapshot-ref");
                update["ref-name"] = json!(name);
                updates.push(update);
            } else {
                updates.push(json!({"action": "remove-snapshot-ref", "ref-name": name}));
            }
        }
    }

    let expired: Vec<i64> = previous_ids.difference(&next_ids).copied().collect();
    if !expired.is_empty() {
        updates.push(json!({"action": "remove-snapshots", "snapshot-ids": expired}));
    }

    let empty = Map::new();
    let before_props = base["properties"].as_object().unwrap_or(&empty);
    let after_props = next["properties"].as_object().unwrap_or(&empty);
    let changed_props: Map<String, Value> = after_props
        .iter()
        .filter(|(k, v)| before_props.get(*k) != Some(*v))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if !changed_props.is_empty() {
        updates.push(json!({"action": "set-properties", "updates": changed_props}));
    }
    let removed_props: Vec<&String> = before_props
        .keys()
        .filter(|k| !after_props.contains_key(*k))
        .collect();
    if !removed_props.is_empty() {
        updates.push(json!({"action": "remove-properties", "removals": removed_props}));
    }

    if options.strict_immutable_collections {
        for k in ["statistics", "partition-statistics", "encryption-keys"] {
            ensure!(
                base[k] == next[k] || (base.is_null() && next[k] == json!([])),
                CatalogStoreErrorKind::InvalidInput,
                "unsupported update to {k}"
            );
        }
    }

    Ok(updates)
}

/// Build a complete [`CommitTableRequest`] from optional `base` metadata (`raw_base` for
/// requirements, `normalized_base` for diffing) and `next` validated [`TableMetadata`].
pub fn build_table_commit_changes(
    identifier: Option<RestTableIdentifier>,
    raw_base: Option<&Value>,
    normalized_base: &Value,
    next: &TableMetadata,
    initial_updates: Vec<Value>,
    options: TableUpdateDiffOptions,
) -> Result<CommitTableRequest> {
    let requirements = build_table_commit_requirements(raw_base);
    let updates =
        build_table_commit_updates(normalized_base, next.json(), initial_updates, options)?;
    Ok(CommitTableRequest {
        identifier,
        requirements,
        updates,
    })
}

/// Validate a [`CreateViewRequest`] locally and produce the draft [`ViewMetadata`] whose current
/// version and schema serialize into [`super::payloads::CreateViewPayload`].
pub fn build_validated_view_draft(
    view_uuid: impl Into<String>,
    fallback_location: &str,
    request: &CreateViewRequest,
) -> Result<ViewMetadata> {
    ViewMetadata::create(
        view_uuid,
        request
            .location
            .clone()
            .unwrap_or_else(|| fallback_location.to_owned()),
        request.schema.clone(),
        request.representations.clone(),
        request.default_catalog.clone(),
        request.default_namespace.clone(),
        request.properties.clone(),
        request.timestamp_ms,
    )
    .map_err(CatalogStoreError::from)
}

/// Compute the evolved [`ViewMetadata`] and Iceberg REST `POST .../views/{view}` commit JSON
/// payload (`assert-view-uuid`, `add-schema`, `add-view-version`, `set-current-view-version`,
/// `set-properties`, `remove-properties`) for replacing an existing view.
pub fn build_replace_view_commit(
    identifier: &RestTableIdentifier,
    prior: &ViewMetadata,
    current_etag: Option<&str>,
    request: ReplaceViewRequest,
) -> Result<(ViewMetadata, Value)> {
    if let Some(expected) = request.expected_etag.as_deref() {
        ensure!(!expected.is_empty(), "expected ETag cannot be empty");
        if current_etag != Some(expected) {
            return Err(crate::CatalogError::CommitConflict {
                resource: format!("{}.{}", identifier.namespace.join("."), identifier.name),
                detail: format!("expected etag {expected}"),
            }
            .into());
        }
    }

    let next = prior.replace(
        request.schema,
        request.representations,
        request.default_catalog,
        request.default_namespace,
        request.properties,
        request.timestamp_ms,
    )?;
    next.validate_transition(prior)?;

    const LAST_ADDED_ID: i32 = -1;
    let prior_schema_ids: BTreeSet<i32> = prior.schemas.iter().map(|s| s.schema_id).collect();
    let mut updates = Vec::new();
    let mut added_schema_id = None;
    for schema in &next.schemas {
        if !prior_schema_ids.contains(&schema.schema_id) {
            added_schema_id = Some(schema.schema_id);
            updates.push(json!({
                "action": "add-schema",
                "schema": schema,
            }));
        }
    }
    let mut new_version = next.current_version()?.clone();
    if added_schema_id == Some(new_version.schema_id) {
        new_version.schema_id = LAST_ADDED_ID;
    }
    updates.push(json!({
        "action": "add-view-version",
        "view-version": new_version,
    }));
    updates.push(json!({
        "action": "set-current-view-version",
        "view-version-id": LAST_ADDED_ID,
    }));

    let mut set_props = BTreeMap::new();
    for (k, v) in &next.properties {
        if prior.properties.get(k) != Some(v) {
            set_props.insert(k.clone(), v.clone());
        }
    }
    if !set_props.is_empty() {
        updates.push(json!({
            "action": "set-properties",
            "updates": set_props,
        }));
    }
    let removals: Vec<&String> = prior
        .properties
        .keys()
        .filter(|k| !next.properties.contains_key(*k))
        .collect();
    if !removals.is_empty() {
        updates.push(json!({
            "action": "remove-properties",
            "removals": removals,
        }));
    }

    let payload = json!({
        "identifier": identifier,
        "requirements": [{
            "type": "assert-view-uuid",
            "uuid": prior.view_uuid,
        }],
        "updates": updates,
    });
    Ok((next, payload))
}
