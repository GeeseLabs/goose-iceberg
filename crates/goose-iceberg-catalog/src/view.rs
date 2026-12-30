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

//! Apache Iceberg View Spec v1 catalog abstractions and request/response types.

use std::collections::BTreeMap;

use goose_iceberg_spec::Schema;
use goose_iceberg_spec::ViewMetadata;
use goose_iceberg_spec::ViewRepresentation;

use crate::error::Result;
use crate::error::ensure;
use crate::s3_cas::Namespace;
use crate::s3_cas::TableIdent;

/// Request payload to create a new Apache Iceberg View v1.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateViewRequest {
    pub schema: Schema,
    pub representations: Vec<ViewRepresentation>,
    pub default_catalog: Option<String>,
    pub default_namespace: Vec<String>,
    pub location: Option<String>,
    pub properties: BTreeMap<String, String>,
    pub timestamp_ms: i64,
}

impl CreateViewRequest {
    /// Construct a new view creation request with empty properties and default
    /// namespace/catalog.
    pub fn new(
        schema: Schema,
        representations: Vec<ViewRepresentation>,
        default_namespace: Vec<String>,
        timestamp_ms: i64,
    ) -> Self {
        Self {
            schema,
            representations,
            default_catalog: None,
            default_namespace,
            location: None,
            properties: BTreeMap::new(),
            timestamp_ms,
        }
    }

    /// Attach an explicit default catalog name.
    pub fn with_default_catalog(mut self, catalog: impl Into<String>) -> Self {
        self.default_catalog = Some(catalog.into());
        self
    }

    /// Attach an explicit storage location for the view metadata.
    pub fn with_location(mut self, location: impl Into<String>) -> Self {
        self.location = Some(location.into());
        self
    }

    /// Attach view properties.
    pub fn with_properties(mut self, properties: BTreeMap<String, String>) -> Self {
        self.properties = properties;
        self
    }
}

/// Request payload to atomically replace an existing Iceberg View v1 with a new version.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplaceViewRequest {
    /// Optional concurrency token (ETag or metadata location) expected by CAS.
    /// When `Some`, replacement fails with [`crate::CatalogError::CommitConflict`]
    /// if the view was concurrently modified.
    pub expected_etag: Option<String>,
    pub schema: Schema,
    pub representations: Vec<ViewRepresentation>,
    pub default_catalog: Option<String>,
    pub default_namespace: Vec<String>,
    pub properties: Option<BTreeMap<String, String>>,
    pub timestamp_ms: i64,
}

impl ReplaceViewRequest {
    /// Construct a view replacement request preserving existing properties.
    pub fn new(
        schema: Schema,
        representations: Vec<ViewRepresentation>,
        default_namespace: Vec<String>,
        timestamp_ms: i64,
    ) -> Self {
        Self {
            expected_etag: None,
            schema,
            representations,
            default_catalog: None,
            default_namespace,
            properties: None,
            timestamp_ms,
        }
    }

    /// Require an exact optimistic concurrency token (`If-Match`) on replace.
    pub fn with_expected_etag(mut self, etag: impl Into<String>) -> Self {
        self.expected_etag = Some(etag.into());
        self
    }

    /// Attach an explicit default catalog name for the new version.
    pub fn with_default_catalog(mut self, catalog: impl Into<String>) -> Self {
        self.default_catalog = Some(catalog.into());
        self
    }

    /// Replace the view properties map on the new version.
    pub fn with_properties(mut self, properties: BTreeMap<String, String>) -> Self {
        self.properties = Some(properties);
        self
    }
}

/// Loaded Iceberg View v1 metadata paired with its concurrency token and storage path.
#[derive(Debug, Clone, PartialEq)]
pub struct LoadedView {
    pub ident: TableIdent,
    pub metadata: ViewMetadata,
    pub etag: Option<String>,
    pub metadata_location: Option<String>,
}

/// Catalog operations for Apache Iceberg View Spec v1.
pub trait ViewCatalog: Send + Sync {
    /// Atomically create a view at `ident`. Fails with
    /// [`crate::CatalogError::AlreadyExists`] if a view or table already exists
    /// at the same `(namespace, name)`.
    fn create_view(&self, ident: &TableIdent, request: CreateViewRequest) -> Result<LoadedView>;

    /// Atomically replace an existing view by appending a new version. Fails with
    /// [`crate::CatalogError::NotFound`] if missing or
    /// [`crate::CatalogError::CommitConflict`] on concurrent modification.
    fn replace_view(&self, ident: &TableIdent, request: ReplaceViewRequest) -> Result<LoadedView>;

    /// Load an existing view and its concurrency token. Fails with
    /// [`crate::CatalogError::NotFound`] if missing.
    fn load_view(&self, ident: &TableIdent) -> Result<LoadedView>;

    /// Drop an existing view. Fails with [`crate::CatalogError::NotFound`] if missing.
    fn drop_view(&self, ident: &TableIdent) -> Result<()>;

    /// List all views directly under `namespace`, sorted by identifier.
    fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>>;
}

/// Object selected by a catalog lookup. REST catalogs defer resolution to the server.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogObjectKind {
    /// Physical table.
    Table,
    /// Logical view.
    View,
}

impl CatalogObjectKind {
    pub(crate) fn resolve(ident: &TableIdent, table: bool, view: bool) -> Result<Option<Self>> {
        match (table, view) {
            (true, true) => Err(crate::CatalogError::AmbiguousIdentifier(ident.to_string()).into()),
            (true, false) => Ok(Some(Self::Table)),
            (false, true) => Ok(Some(Self::View)),
            (false, false) => Ok(None),
        }
    }
}

impl LoadedView {
    pub(crate) fn check_drop(
        &self,
        origin: &crate::WriteOrigin,
        expected: Option<&str>,
    ) -> Result<()> {
        crate::check_managed_write(&self.ident.to_string(), &self.metadata.properties, origin)?;
        if let Some(tag) = expected {
            ensure!(!tag.is_empty(), "expected ETag cannot be empty");
            if self.etag.as_deref() != Some(tag) {
                return Err(crate::CatalogError::CommitConflict {
                    resource: self.ident.to_string(),
                    detail: format!("expected etag {tag}"),
                }
                .into());
            }
        }
        Ok(())
    }
}
