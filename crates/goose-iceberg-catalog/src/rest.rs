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

//! Iceberg REST v1 synchronous `reqwest::blocking` catalog adapter built atop
//! [`crate::rest_protocol`].
//!
//! Versions are metadata locations. The server publishes metadata from the updates, while callers
//! stage immutable files through [`ObjectIO`].

use std::sync::Arc;

use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewMetadata;
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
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
use crate::error::Context;
use crate::error::Result;
use crate::error::ensure;
use crate::http;
pub use crate::rest_protocol::*;

pub struct RestCatalog {
    client: Client,
    headers: HeaderMap,
    routes: RestRoutes,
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
        ensure!(
            !namespace.is_empty()
                && namespace.iter().all(|s| valid_rest_segment(s))
                && valid_rest_segment(name),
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
        let routes = RestRoutes::from_slash_prefix(prefix)?;
        let ns_key = encode_namespace_key(namespace)?;
        let base = endpoint.trim_end_matches('/');
        let root = RestRoutes::full_url(base, routes.root());
        let collection = RestRoutes::full_url(base, &routes.tables_path(&ns_key));
        let url = RestRoutes::full_url(base, &routes.table_path(&ns_key, name));
        Ok(Self {
            client: http::client(endpoint)?,
            headers: HeaderMap::new(),
            routes,
            root,
            collection,
            url,
            namespace: namespace.iter().map(|s| (*s).to_owned()).collect(),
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
        let spec = items(n, "partition-specs")
            .find(|s| s["spec-id"] == n["default-spec-id"])
            .context("missing partition spec")?;
        let order = items(n, "sort-orders")
            .find(|s| s["order-id"] == n["default-sort-order-id"])
            .context("missing sort order")?;
        let mut properties = n.get("properties").cloned().unwrap_or(json!({}));
        properties["format-version"] = json!(next.format().to_string());
        let staged = self.post(
            &self.collection,
            json!({
                "name": self.name,
                "schema": next.schema(),
                "location": self.location,
                "partition-spec": spec,
                "write-order": order,
                "properties": properties,
                "stage-create": true,
            }),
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

    fn base_origin(&self) -> &str {
        self.root
            .strip_suffix(self.routes.root())
            .unwrap_or(&self.root)
    }

    fn views_collection_url(&self, namespace: &Namespace) -> Result<String> {
        let ns_key = encode_namespace_key(namespace.levels())?;
        Ok(RestRoutes::full_url(
            self.base_origin(),
            &self.routes.views_path(&ns_key),
        ))
    }

    fn view_url(&self, ident: &TableIdent) -> Result<String> {
        let ns_key = encode_namespace_key(ident.namespace.levels())?;
        ensure!(
            valid_rest_segment(&ident.name),
            "invalid REST view identifier"
        );
        Ok(RestRoutes::full_url(
            self.base_origin(),
            &self.routes.view_path(&ns_key, &ident.name),
        ))
    }

    fn decode_load_view(&self, ident: &TableIdent, body: Value) -> Result<LoadedView> {
        let response: LoadViewResponse = serde_json::from_value(body)?;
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
        let parsed: ListTablesResponse = serde_json::from_value(http::json(response)?)?;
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
        let preview =
            build_validated_view_draft(uuid::Uuid::new_v4().to_string(), &self.location, &request)?;
        let version = preview.current_version()?;
        let payload = CreateViewPayload {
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
        let rest_ident = RestTableIdentifier {
            namespace: ident.namespace.levels().to_vec(),
            name: ident.name.clone(),
        };
        let (_, payload) = build_replace_view_commit(
            &rest_ident,
            &loaded.metadata,
            loaded.etag.as_deref(),
            request,
        )?;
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
            initial.push(json!({"action": "assign-uuid", "uuid": self.stage(&next)?}));
            Value::Null
        };
        let commit_req = build_table_commit_changes(
            Some(RestTableIdentifier {
                namespace: self.namespace.clone(),
                name: self.name.clone(),
            }),
            (!prior.is_null()).then_some(&prior),
            &prior,
            &next,
            initial,
            TableUpdateDiffOptions {
                use_last_added_id_sentinel: false,
                strict_immutable_collections: true,
                trim_location_slash: true,
            },
        )?;
        let result = self.post(&self.url, serde_json::to_value(&commit_req)?, true)?;
        Ok(http::field(&result, "metadata-location")
            .context(DurabilityUncertain)?
            .into())
    }
}

fn items<'a>(v: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    v[key].as_array().into_iter().flatten()
}
