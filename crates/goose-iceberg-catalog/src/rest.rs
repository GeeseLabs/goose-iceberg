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
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewMetadata;
use goose_iceberg_spec::ViewVersion;
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

use crate::Catalog;
use crate::CatalogError;
use crate::Conflict;
use crate::CreateViewRequest;
use crate::DurabilityUncertain;
use crate::LoadedView;
use crate::Namespace;
use crate::ObjectIO;
use crate::ReplaceViewRequest;
use crate::TableIdent;
use crate::ViewCatalog;
use crate::http;

pub struct RestCatalog {
    client: Client,
    headers: HeaderMap,
    root: String,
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
            root,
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

    fn views_collection_url(&self, namespace: &Namespace) -> Result<String> {
        validate_rest_namespace(namespace)?;
        Ok(format!(
            "{}/namespaces/{}/views",
            self.root,
            http::encode(&namespace.levels().join("\u{1f}"))
        ))
    }

    fn view_url(&self, ident: &TableIdent) -> Result<String> {
        let collection = self.views_collection_url(&ident.namespace)?;
        ensure!(
            valid_rest_segment(&ident.name),
            "invalid REST view identifier"
        );
        Ok(format!("{collection}/{}", http::encode(&ident.name)))
    }

    fn decode_load_view(&self, ident: &TableIdent, body: Value) -> Result<LoadedView> {
        let response: RestLoadViewResponse = serde_json::from_value(body)?;
        let metadata = match response.metadata {
            Some(metadata) => {
                metadata.validate()?;
                metadata
            }
            None => {
                let loc = response
                    .metadata_location
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .context("REST view response missing metadata and metadata-location")?;
                ViewMetadata::parse(&self.get(loc)?)?
            }
        };
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: response.metadata_location.clone(),
            metadata_location: response.metadata_location,
        })
    }

    /// List all Iceberg views in `namespace` (`GET /v1/{prefix}/namespaces/{ns}/views`).
    pub fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        let url = self.views_collection_url(namespace)?;
        let req = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .build()?;
        let response = http::send_view(&self.client, req, false)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CatalogError::NotFound(namespace.to_string()).into());
        }
        let parsed: RestListViewsResponse = serde_json::from_value(http::json(response)?)?;
        let mut views = Vec::with_capacity(parsed.identifiers.len());
        for item in parsed.identifiers {
            let ns = Namespace::new(item.namespace)?;
            views.push(TableIdent::new(ns, item.name)?);
        }
        views.sort();
        Ok(views)
    }

    /// Create an Iceberg View v1 (`POST /v1/{prefix}/namespaces/{ns}/views`).
    pub fn create_view(
        &self,
        ident: &TableIdent,
        request: CreateViewRequest,
    ) -> Result<LoadedView> {
        let url = self.views_collection_url(&ident.namespace)?;
        ensure!(
            valid_rest_segment(&ident.name),
            "invalid REST view identifier"
        );
        let preview = ViewMetadata::create(
            uuid::Uuid::new_v4().to_string(),
            request
                .location
                .clone()
                .unwrap_or_else(|| self.location.clone()),
            request.schema.clone(),
            request.representations.clone(),
            request.default_catalog.clone(),
            request.default_namespace.clone(),
            request.properties.clone(),
            request.timestamp_ms,
        )?;
        let version = preview.current_version()?;
        let payload = RestCreateViewPayload {
            name: &ident.name,
            location: request.location.as_deref(),
            schema: &request.schema,
            view_version: version,
            properties: &request.properties,
        };
        let req = self
            .client
            .post(&url)
            .headers(self.headers.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(&payload)?)
            .build()?;
        let response = match http::send_view(&self.client, req, true) {
            Ok(resp) => resp,
            Err(err) if err.is::<Conflict>() => {
                return Err(CatalogError::AlreadyExists(ident.to_string()).into());
            }
            Err(err) => return Err(err),
        };
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CatalogError::NotFound(ident.namespace.to_string()).into());
        }
        let body = http::json(response).context(DurabilityUncertain)?;
        self.decode_load_view(ident, body)
    }

    /// Load an Iceberg View v1 (`GET /v1/{prefix}/namespaces/{ns}/views/{view}`).
    pub fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        let url = self.view_url(ident)?;
        let req = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .build()?;
        let response = http::send_view(&self.client, req, false)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CatalogError::NotFound(ident.to_string()).into());
        }
        self.decode_load_view(ident, http::json(response)?)
    }

    /// Atomically replace an Iceberg View v1 (`POST /v1/{prefix}/namespaces/{ns}/views/{view}`).
    pub fn replace_view(
        &self,
        ident: &TableIdent,
        request: ReplaceViewRequest,
    ) -> Result<LoadedView> {
        self.replace_view_with_origin(ident, request, &crate::WriteOrigin::Adhoc)
    }

    /// Check the current owner's write policy before replacing a view.
    pub fn replace_view_with_origin(
        &self,
        ident: &TableIdent,
        request: ReplaceViewRequest,
        origin: &crate::WriteOrigin,
    ) -> Result<LoadedView> {
        let url = self.view_url(ident)?;
        let loaded = self.load_view(ident)?;
        crate::check_managed_write(&ident.to_string(), &loaded.metadata.properties, origin)?;
        if let Some(expected) = request.expected_etag.as_deref() {
            ensure!(!expected.is_empty(), "expected ETag cannot be empty");
            if loaded.etag.as_deref() != Some(expected) {
                return Err(CatalogError::CommitConflict {
                    resource: ident.to_string(),
                    detail: format!("expected etag {expected}"),
                }
                .into());
            }
        }
        let next = loaded.metadata.replace(
            request.schema,
            request.representations,
            request.default_catalog,
            request.default_namespace,
            request.properties,
            request.timestamp_ms,
        )?;
        next.validate_transition(&loaded.metadata)?;

        const LAST_ADDED_ID: i32 = -1;
        let requirements = vec![json!({
            "type": "assert-view-uuid",
            "uuid": loaded.metadata.view_uuid,
        })];
        let mut updates = Vec::new();
        let prior_schema_ids: BTreeSet<i32> = loaded
            .metadata
            .schemas
            .iter()
            .map(|s| s.schema_id)
            .collect();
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
            if loaded.metadata.properties.get(k) != Some(v) {
                set_props.insert(k.clone(), v.clone());
            }
        }
        if !set_props.is_empty() {
            updates.push(json!({
                "action": "set-properties",
                "updates": set_props,
            }));
        }
        let removals: Vec<&String> = loaded
            .metadata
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
            "identifier": {
                "namespace": ident.namespace.levels(),
                "name": ident.name,
            },
            "requirements": requirements,
            "updates": updates,
        });
        let req = self
            .client
            .post(&url)
            .headers(self.headers.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(&payload)?)
            .build()?;
        let response = match http::send_view(&self.client, req, true) {
            Ok(resp) => resp,
            Err(err) if err.is::<Conflict>() => {
                return Err(CatalogError::CommitConflict {
                    resource: ident.to_string(),
                    detail: "concurrent view modification".into(),
                }
                .into());
            }
            Err(err) => return Err(err),
        };
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CatalogError::NotFound(ident.to_string()).into());
        }
        let body = http::json(response).context(DurabilityUncertain)?;
        self.decode_load_view(ident, body)
    }

    /// Drop an Iceberg View v1 (`DELETE /v1/{prefix}/namespaces/{ns}/views/{view}`).
    pub fn drop_view(&self, ident: &TableIdent) -> Result<()> {
        self.drop_view_with_origin(ident, &crate::WriteOrigin::Adhoc)
    }

    /// Drop a view after checking the current owner's write policy.
    /// REST compares the metadata location at GET time. DELETE is not atomic with GET.
    pub fn drop_view_with_origin(
        &self,
        ident: &TableIdent,
        origin: &crate::WriteOrigin,
    ) -> Result<()> {
        self.drop_view_checked(ident, None, origin)
    }

    /// Check the expected view version before dropping as an ad-hoc writer.
    /// REST compares the metadata location at GET time. DELETE is not atomic with GET.
    pub fn drop_view_if_match(&self, ident: &TableIdent, expected_etag: &str) -> Result<()> {
        self.drop_view_if_match_with_origin(ident, expected_etag, &crate::WriteOrigin::Adhoc)
    }

    /// Check both ownership and the expected view version before deletion.
    /// REST compares the metadata location at GET time. DELETE is not atomic with GET.
    pub fn drop_view_if_match_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        origin: &crate::WriteOrigin,
    ) -> Result<()> {
        self.drop_view_checked(ident, Some(expected_etag), origin)
    }

    fn drop_view_checked(
        &self,
        ident: &TableIdent,
        expected: Option<&str>,
        origin: &crate::WriteOrigin,
    ) -> Result<()> {
        let loaded = self.load_view(ident)?;
        loaded.check_drop(origin, expected)?;
        let url = self.view_url(ident)?;
        let req = self
            .client
            .delete(&url)
            .headers(self.headers.clone())
            .build()?;
        let response = match http::send_view(&self.client, req, true) {
            Ok(resp) => resp,
            Err(err) if err.is::<Conflict>() => {
                return Err(CatalogError::CommitConflict {
                    resource: ident.to_string(),
                    detail: "concurrent view modification".into(),
                }
                .into());
            }
            Err(err) => return Err(err),
        };
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CatalogError::NotFound(ident.to_string()).into());
        }
        Ok(())
    }
}

impl ViewCatalog for RestCatalog {
    fn create_view(&self, ident: &TableIdent, request: CreateViewRequest) -> Result<LoadedView> {
        RestCatalog::create_view(self, ident, request)
    }

    fn replace_view(&self, ident: &TableIdent, request: ReplaceViewRequest) -> Result<LoadedView> {
        RestCatalog::replace_view(self, ident, request)
    }

    fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        RestCatalog::load_view(self, ident)
    }

    fn drop_view(&self, ident: &TableIdent) -> Result<()> {
        RestCatalog::drop_view(self, ident)
    }

    fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        RestCatalog::list_views(self, namespace)
    }
}

impl ObjectIO for RestCatalog {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        self.io.validate_object_path(path)
    }
    fn get(&self, path: &str) -> Result<Vec<u8>> {
        self.io.get(path)
    }
    fn get_many(&self, paths: &[&str]) -> Result<Vec<Vec<u8>>> {
        self.io.get_many(paths)
    }
    fn object_key(&self, path: &str) -> Result<String> {
        self.io.object_key(path)
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.io.put(path, bytes)
    }
}
impl Catalog for RestCatalog {
    fn location(&self) -> &str {
        &self.location
    }
    fn table_name(&self) -> String {
        format!("{}.{}", self.namespace.join("."), self.name)
    }
    fn same_location(&self, other: &str) -> Result<bool> {
        Ok(self.location == other.trim_end_matches('/'))
    }
    fn revalidate_before_commit(&self) -> bool {
        // Refresh the build version before validation. CAS then reads the
        // server's base for the REST requirements and updates.
        true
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

fn valid_rest_segment(s: &str) -> bool {
    !matches!(s, "" | "." | "..") && !s.contains('\u{1f}')
}

fn validate_rest_namespace(namespace: &Namespace) -> Result<()> {
    ensure!(
        !namespace.levels().is_empty() && namespace.levels().iter().all(|s| valid_rest_segment(s)),
        "invalid REST namespace identifier"
    );
    Ok(())
}

#[derive(Debug, Deserialize)]
struct RestViewIdentifier {
    namespace: Vec<String>,
    name: String,
}

#[derive(Debug, Deserialize)]
struct RestListViewsResponse {
    #[serde(default)]
    identifiers: Vec<RestViewIdentifier>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct RestCreateViewPayload<'a> {
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<&'a str>,
    schema: &'a Schema,
    view_version: &'a ViewVersion,
    properties: &'a BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RestLoadViewResponse {
    #[serde(default)]
    metadata_location: Option<String>,
    #[serde(default)]
    metadata: Option<ViewMetadata>,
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
        let mut prior_by_id: BTreeMap<i64, &Value> = items(old, collection)
            .map(|v| {
                let key = v[id]
                    .as_i64()
                    .with_context(|| format!("missing integer {id} in {collection}"))?;
                Ok((key, v))
            })
            .collect::<Result<_>>()?;
        for item in items(n, collection) {
            let key = item[id]
                .as_i64()
                .with_context(|| format!("missing integer {id} in {collection}"))?;
            if let Some(prior) = prior_by_id.remove(&key) {
                ensure!(item == prior, "changed immutable {id}");
            } else {
                updates.push(json!({"action":action,(field):item}));
            }
        }
        ensure!(
            prior_by_id.is_empty(),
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
