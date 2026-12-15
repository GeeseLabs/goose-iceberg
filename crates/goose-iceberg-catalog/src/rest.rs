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

//! Iceberg REST v1. Versions are metadata locations. The server publishes
//! metadata from the updates, while callers stage immutable files through ObjectIO.
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_spec::TableMetadata;
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

use crate::Catalog;
use crate::Conflict;
use crate::DurabilityUncertain;
use crate::ObjectIO;
use crate::http;

pub struct RestCatalog {
    client: Client,
    headers: HeaderMap,
    collection: String,
    url: String,
    namespace: Vec<String>,
    name: String,
    location: String,
    io: Arc<dyn ObjectIO>,
}

impl RestCatalog {
    /// Supply raw namespace components and a slash-delimited catalog prefix.
    pub fn new(
        endpoint: &str,
        prefix: &str,
        namespace: &[&str],
        name: &str,
        location: &str,
        io: Arc<dyn ObjectIO>,
    ) -> Result<Self> {
        let valid = |s: &str| !matches!(s, "" | "." | "..") && !s.contains('\u{1f}');
        ensure!(
            !namespace.is_empty() && namespace.iter().all(|s| valid(s)) && valid(name),
            "invalid table identifier"
        );
        if let Some((scheme, target)) = location.split_once("://") {
            ensure!(
                !scheme.is_empty()
                    && !target.trim_matches('/').is_empty()
                    && (scheme != "s3" || !target.starts_with('/')),
                "invalid table location"
            );
        }
        let location = location.trim_end_matches('/');
        ensure!(!location.is_empty(), "empty table location");
        let mut root = format!("{}/v1", endpoint.trim_end_matches('/'));
        for part in prefix
            .trim_matches('/')
            .split('/')
            .filter(|p| !p.is_empty())
        {
            ensure!(valid(part), "invalid prefix");
            root.push('/');
            root.push_str(&http::encode(part));
        }
        let collection = format!(
            "{root}/namespaces/{}/tables",
            http::encode(&namespace.join("\u{1f}"))
        );
        Ok(Self {
            client: http::client(endpoint)?,
            headers: HeaderMap::new(),
            url: format!("{collection}/{}", http::encode(name)),
            collection,
            namespace: namespace.iter().map(|s| s.to_string()).collect(),
            name: name.into(),
            location: location.into(),
            io,
        })
    }

    pub fn with_bearer_token(self, token: &str) -> Result<Self> {
        ensure!(!token.is_empty(), "empty token");
        self.with_header("authorization", &format!("Bearer {token}"))
    }
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self> {
        let mut value = HeaderValue::from_str(value)?;
        value.set_sensitive(true);
        self.headers
            .insert(HeaderName::from_bytes(name.as_bytes())?, value);
        Ok(self)
    }
    fn post(&self, url: &str, body: Value, publish: bool) -> Result<Value> {
        let req = self
            .client
            .post(url)
            .headers(self.headers.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(&body)?)
            .build()?;
        let result = http::json(http::send(&self.client, req, publish)?);
        if publish {
            result.context(DurabilityUncertain)
        } else {
            result
        }
    }
    fn stage(&self, next: &TableMetadata) -> Result<Value> {
        let n = next.json();
        let mut properties = n.get("properties").cloned().unwrap_or(json!({}));
        properties["format-version"] = json!(next.format().to_string());
        let spec = items(n, "partition-specs")
            .find(|s| s["spec-id"] == n["default-spec-id"])
            .context("missing partition spec")?;
        let order = items(n, "sort-orders")
            .find(|s| s["order-id"] == n["default-sort-order-id"])
            .context("missing sort order")?;
        let staged = self.post(
            &self.collection,
            json!({"name":self.name,"schema":next.schema(),"location":self.location,
            "partition-spec":spec,"write-order":order,"properties":properties,"stage-create":true}),
            false,
        )?;
        let table = TableMetadata::validate(staged["metadata"].clone())?;
        ensure!(
            self.same_location(http::field(table.json(), "location")?)?
                && table.fields() == next.fields()
                && table.format() == next.format()
                && items(table.json(), "partition-specs").any(|s| s == spec)
                && items(table.json(), "sort-orders").any(|s| s == order),
            "catalog remapped staged table"
        );
        Ok(table.json()["table-uuid"].clone())
    }
}

impl ObjectIO for RestCatalog {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        self.io.validate_object_path(path)
    }
    fn get(&self, path: &str) -> Result<Vec<u8>> {
        self.io.get(path)
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.io.put(path, bytes)
    }
}
impl Catalog for RestCatalog {
    fn location(&self) -> &str {
        &self.location
    }
    fn same_location(&self, other: &str) -> Result<bool> {
        Ok(self.location == other.trim_end_matches('/'))
    }
    fn load(&self) -> Result<Option<(String, Vec<u8>)>> {
        let req = self
            .client
            .get(&self.url)
            .headers(self.headers.clone())
            .build()?;
        let response = http::send(&self.client, req, false)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let result = http::json(response)?;
        let version = http::field(&result, "metadata-location")?;
        let table = match result.get("metadata") {
            Some(metadata) => TableMetadata::validate(metadata.clone())?,
            None => TableMetadata::parse(&self.get(version)?)?,
        };
        ensure!(
            self.same_location(http::field(table.json(), "location")?)?,
            "unexpected table location"
        );
        Ok(Some((version.into(), table.to_bytes()?)))
    }
    fn compare_and_swap(&self, expected: Option<&str>, metadata: &[u8]) -> Result<String> {
        let next = TableMetadata::parse(metadata)?;
        ensure!(
            self.same_location(http::field(next.json(), "location")?)?,
            "wrong table location"
        );
        let mut initial = vec![];
        let prior = if let Some(expected) = expected {
            let (version, bytes) = self.load()?.context(Conflict)?;
            ensure!(version == expected, Conflict);
            let prior = TableMetadata::parse(&bytes)?;
            ensure!(
                prior.json()["table-uuid"] == next.json()["table-uuid"],
                "wrong table UUID"
            );
            prior.json().clone()
        } else {
            // A staged create may assign the table UUID. Consumers reload after publication.
            initial.push(json!({"action":"assign-uuid","uuid":self.stage(&next)?}));
            Value::Null
        };
        let (requirements, updates) = changes(&prior, &next, initial)?;
        let result = self.post(
            &self.url,
            json!({"identifier":{"namespace":self.namespace,"name":self.name},
            "requirements":requirements,"updates":updates}),
            true,
        )?;
        Ok(http::field(&result, "metadata-location")
            .context(DurabilityUncertain)?
            .into())
    }
}

fn items<'a>(v: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    v[key].as_array().into_iter().flatten()
}

fn refs(v: &Value) -> Map<String, Value> {
    let mut refs = v["refs"].as_object().cloned().unwrap_or_default();
    if let Some(id) = v["current-snapshot-id"].as_i64().filter(|id| *id > 0) {
        refs.entry("main")
            .or_insert(json!({"type":"branch","snapshot-id":id}));
    }
    refs
}

fn changes(
    old: &Value,
    next: &TableMetadata,
    mut updates: Vec<Value>,
) -> Result<(Vec<Value>, Vec<Value>)> {
    let n = next.json();
    let mut requirements = if old.is_null() {
        vec![json!({"type":"assert-create"})]
    } else {
        vec![
            json!({"type":"assert-table-uuid","uuid":old["table-uuid"]}),
            json!({"type":"assert-current-schema-id","current-schema-id":old["current-schema-id"]}),
            json!({"type":"assert-last-assigned-field-id","last-assigned-field-id":old["last-column-id"]}),
            json!({"type":"assert-last-assigned-partition-id","last-assigned-partition-id":old["last-partition-id"]}),
            json!({"type":"assert-default-spec-id","default-spec-id":old["default-spec-id"]}),
            json!({"type":"assert-default-sort-order-id","default-sort-order-id":old["default-sort-order-id"]}),
        ]
    };
    if n["format-version"] != old["format-version"] {
        updates.push(json!({"action":"upgrade-format-version","format-version":next.format()}));
    }
    if old.is_null() {
        let location = http::field(n, "location")?.trim_end_matches('/');
        updates.push(json!({"action":"set-location","location":location}));
    }
    for (collection, id, action, field) in [
        ("schemas", "schema-id", "add-schema", "schema"),
        ("partition-specs", "spec-id", "add-spec", "spec"),
        ("sort-orders", "order-id", "add-sort-order", "sort-order"),
    ] {
        for item in items(n, collection) {
            if let Some(prior) = items(old, collection).find(|v| v[id] == item[id]) {
                ensure!(item == prior, "changed immutable {id}");
            } else {
                updates.push(json!({"action":action,(field):item}));
            }
        }
        ensure!(
            items(old, collection).all(|v| items(n, collection).any(|i| i[id] == v[id])),
            "unsupported removal from {collection}"
        );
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
        if old[key] != n[key] {
            updates.push(json!({"action":action,(field):n[key]}));
        }
    }
    let previous_ids: BTreeSet<_> = items(old, "snapshots")
        .map(|s| s["snapshot-id"].as_i64().unwrap())
        .collect();
    let mut added = items(n, "snapshots")
        .filter(|s| !previous_ids.contains(&s["snapshot-id"].as_i64().unwrap()))
        .collect::<Vec<_>>();
    added.sort_by_key(|s| s["sequence-number"].as_u64());
    for s in added {
        updates.push(json!({"action":"add-snapshot","snapshot":s}));
    }
    let before = refs(old);
    let after = refs(n);
    let names: BTreeSet<_> = before
        .keys()
        .chain(after.keys())
        .map(String::as_str)
        .chain(["main"])
        .collect();
    for name in names {
        if !old.is_null() {
            requirements.push(json!({"type":"assert-ref-snapshot-id","ref":name,"snapshot-id":before.get(name).map(|r|&r["snapshot-id"])}));
        }
        if before.get(name) != after.get(name) {
            if let Some(r) = after.get(name) {
                let mut update = r.clone();
                update["action"] = json!("set-snapshot-ref");
                update["ref-name"] = json!(name);
                updates.push(update);
            } else {
                updates.push(json!({"action":"remove-snapshot-ref","ref-name":name}));
            }
        }
    }
    let expired: Vec<_> = previous_ids
        .into_iter()
        .filter(|id| !next.snapshots().contains_key(id))
        .collect();
    if !expired.is_empty() {
        updates.push(json!({"action":"remove-snapshots","snapshot-ids":expired}));
    }
    let mut properties = Map::new();
    for (k, v) in n["properties"].as_object().into_iter().flatten() {
        if &old["properties"][k] != v {
            properties.insert(k.clone(), v.clone());
        }
    }
    if !properties.is_empty() {
        updates.push(json!({"action":"set-properties","updates":properties}));
    }
    let removed: Vec<_> = old["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(k, _)| n["properties"].get(k).is_none())
        .map(|(k, _)| k)
        .collect();
    if !removed.is_empty() {
        updates.push(json!({"action":"remove-properties","removals":removed}));
    }
    for k in ["statistics", "partition-statistics", "encryption-keys"] {
        ensure!(
            old[k] == n[k] || (old.is_null() && n[k] == json!([])),
            "unsupported update to {k}"
        );
    }
    Ok((requirements, updates))
}
