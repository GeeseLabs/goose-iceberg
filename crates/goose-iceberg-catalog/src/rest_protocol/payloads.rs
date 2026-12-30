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

//! Transport-agnostic HTTP request descriptors and Iceberg REST v1 JSON request/response payloads.

use std::collections::BTreeMap;
use std::fmt;

use goose_iceberg_spec::Schema;
use goose_iceberg_spec::ViewMetadata;
use goose_iceberg_spec::ViewVersion;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::error::CatalogStoreError;
use crate::error::Result;

/// Transport-agnostic HTTP request descriptor produced by REST protocol builders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestHttpRequest {
    pub method: &'static str,
    pub path: String,
    pub body: Option<Vec<u8>>,
    pub content_type: Option<&'static str>,
    /// Whether `X-Iceberg-Access-Delegation: vended-credentials` should be sent.
    pub access_delegation: bool,
    /// Whether automatic transport-level retry is safe (reads / token requests only; never
    /// mutating catalog commits).
    pub idempotent_read: bool,
    /// Whether a lost response leaves publication durability uncertain.
    pub is_publication: bool,
}

impl RestHttpRequest {
    /// Construct a `GET` request descriptor.
    pub fn get(path: impl Into<String>, access_delegation: bool) -> Self {
        Self {
            method: "GET",
            path: path.into(),
            body: None,
            content_type: None,
            access_delegation,
            idempotent_read: true,
            is_publication: false,
        }
    }

    /// Construct a JSON `POST` request descriptor.
    pub fn post_json<T: Serialize>(
        path: impl Into<String>,
        payload: &T,
        access_delegation: bool,
        is_publication: bool,
    ) -> Result<Self> {
        Ok(Self {
            method: "POST",
            path: path.into(),
            body: Some(encode_json_payload(payload)?),
            content_type: Some("application/json"),
            access_delegation,
            idempotent_read: false,
            is_publication,
        })
    }

    /// Construct a `DELETE` request descriptor.
    pub fn delete(path: impl Into<String>, is_publication: bool) -> Self {
        Self {
            method: "DELETE",
            path: path.into(),
            body: None,
            content_type: None,
            access_delegation: false,
            idempotent_read: false,
            is_publication,
        }
    }

    /// Standard HTTP header pairs for this request (`Accept`, optional `Content-Type`, optional
    /// `X-Iceberg-Access-Delegation`, optional `Authorization: Bearer <token>`).
    pub fn headers(&self, bearer_token: Option<&str>) -> Vec<(&'static str, String)> {
        let mut headers = vec![("Accept", "application/json".to_owned())];
        if let Some(ct) = self.content_type {
            headers.push(("Content-Type", ct.to_owned()));
        } else if self.body.is_some() {
            headers.push(("Content-Type", "application/json".to_owned()));
        }
        if self.access_delegation {
            headers.push((
                "X-Iceberg-Access-Delegation",
                "vended-credentials".to_owned(),
            ));
        }
        if let Some(token) = bearer_token {
            headers.push(("Authorization", format!("Bearer {token}")));
        }
        headers
    }
}

/// Paginated Iceberg REST list response wrapper (`next-page-token`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct RestPage<T> {
    #[serde(flatten)]
    pub items: T,
    #[serde(rename = "next-page-token", default)]
    pub next_page_token: Option<String>,
}

/// Response payload of `GET /v1/{prefix}/namespaces`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListNamespacesResponse {
    #[serde(default)]
    pub namespaces: Vec<Vec<String>>,
}

/// Qualified table or view identifier in Iceberg REST JSON payloads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestTableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
}

/// Response payload of `GET /v1/{prefix}/namespaces/{ns}/tables` and `.../views`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListTablesResponse {
    #[serde(default)]
    pub identifiers: Vec<RestTableIdentifier>,
}

/// Request payload of `POST /v1/{prefix}/namespaces`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateNamespaceRequest {
    pub namespace: Vec<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

/// Request payload of `POST /v1/{prefix}/tables/rename`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameTableRequest {
    pub source: RestTableIdentifier,
    pub destination: RestTableIdentifier,
}

/// Response payload of `GET /v1/{prefix}/namespaces/{ns}/tables/{table}` and
/// `POST /v1/{prefix}/namespaces/{ns}/tables`, parameterized over the caller's vended
/// storage-credential grant type `G` and config map `C` (defaulting to raw JSON/map).
#[derive(Clone, Serialize, Deserialize)]
pub struct LoadTableResponse<G = Value, C = BTreeMap<String, String>> {
    #[serde(rename = "storage-credentials", default)]
    pub storage_credentials: Vec<G>,
    #[serde(rename = "metadata-location", default)]
    pub metadata_location: Option<String>,
    #[serde(default)]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub config: C,
}

impl<G, C> fmt::Debug for LoadTableResponse<G, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LoadTableResponse([redacted])")
    }
}

/// Request payload of `POST /v1/{prefix}/namespaces/{ns}/tables` (create or `stage-create`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CreateTableRequest {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    pub schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_spec: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_order: Option<Value>,
    #[serde(default)]
    pub stage_create: bool,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

impl CreateTableRequest {
    /// Build a minimal `stage-create` probe request asking the catalog to assign a table UUID,
    /// storage location, and vended credentials without creating the table.
    pub fn staging_probe(name: impl Into<String>, location: Option<String>) -> Self {
        Self {
            name: name.into(),
            location,
            schema: json!({
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "staged", "type": "long", "required": false}],
            }),
            partition_spec: None,
            write_order: None,
            stage_create: true,
            properties: BTreeMap::new(),
        }
    }

    /// Build a [`CreateTableRequest`] directly from a validated Iceberg `TableMetadata` JSON value,
    /// recording `"format-version"` in `properties` per the Iceberg REST specification.
    pub fn from_metadata_json(
        name: impl Into<String>,
        metadata: &Value,
        include_location: bool,
        stage_create: bool,
    ) -> Self {
        let active = |collection: &str, id: &str, current: &str| {
            metadata[collection]
                .as_array()
                .into_iter()
                .flatten()
                .find(|item| item[id] == metadata[current])
                .cloned()
        };
        let mut properties: BTreeMap<String, String> = metadata["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
            .collect();
        if !metadata["format-version"].is_null() {
            properties.insert(
                "format-version".into(),
                metadata["format-version"].to_string(),
            );
        }
        let location = if include_location {
            metadata["location"]
                .as_str()
                .map(|s| s.trim_end_matches('/').to_owned())
        } else {
            None
        };
        Self {
            name: name.into(),
            location,
            schema: active("schemas", "schema-id", "current-schema-id").unwrap_or_default(),
            partition_spec: active("partition-specs", "spec-id", "default-spec-id"),
            write_order: active("sort-orders", "order-id", "default-sort-order-id"),
            stage_create,
            properties,
        }
    }
}

/// Request payload of `POST /v1/{prefix}/namespaces/{ns}/tables/{table}` (atomic table commit).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CommitTableRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identifier: Option<RestTableIdentifier>,
    pub requirements: Vec<Value>,
    pub updates: Vec<Value>,
}

/// Response payload of `POST /v1/{prefix}/namespaces/{ns}/tables/{table}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CommitTableResponse {
    pub metadata_location: String,
    pub metadata: Value,
}

/// Request payload of `POST /v1/{prefix}/namespaces/{ns}/views`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct CreateViewPayload<'a> {
    pub name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<&'a str>,
    pub schema: &'a Schema,
    pub view_version: &'a ViewVersion,
    pub properties: &'a BTreeMap<String, String>,
}

/// Response payload of `GET` / `POST` on Iceberg REST view endpoints.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct LoadViewResponse {
    #[serde(default)]
    pub metadata_location: Option<String>,
    #[serde(default)]
    pub metadata: Option<ViewMetadata>,
}

/// Serialize a REST request payload to JSON bytes, mapping failures to
/// [`CatalogStoreError::internal`].
pub fn encode_json_payload<T: Serialize>(payload: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(payload).map_err(|e| {
        CatalogStoreError::internal(format!("Cannot encode Iceberg REST request: {e}"))
    })
}

/// Deserialize a REST response JSON body, mapping syntax/schema mismatches to
/// [`CatalogStoreError::data_corruption`].
pub fn decode_json_response<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body)
        .map_err(|_| CatalogStoreError::data_corruption("Invalid Iceberg REST response"))
}

/// Deserialize and structurally validate an inline [`LoadViewResponse`] requiring both
/// `metadata-location` and `metadata`.
pub fn decode_validated_view_response(body: &[u8]) -> Result<(String, ViewMetadata)> {
    let response: LoadViewResponse = decode_json_response(body)?;
    let location = response
        .metadata_location
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CatalogStoreError::data_corruption(
                "Invalid Iceberg REST view response: missing metadata-location",
            )
        })?;
    let metadata = response.metadata.ok_or_else(|| {
        CatalogStoreError::data_corruption("Invalid Iceberg REST view response: missing metadata")
    })?;
    metadata.validate().map_err(|e| {
        CatalogStoreError::data_corruption(format!("Invalid Iceberg REST view metadata: {e}"))
    })?;
    Ok((location, metadata))
}
