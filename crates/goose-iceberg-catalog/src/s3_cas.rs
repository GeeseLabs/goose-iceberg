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

//! Serverless object-store Iceberg catalog driver using S3 conditional writes
//! (`If-None-Match: *` and `If-Match: <etag>`).
//!
//! Layout under a normalized warehouse prefix `W`:
//!
//! - Namespace marker: `W/_catalog/namespaces/<encoded-levels>/_namespace.json`
//! - Table pointer: `W/_catalog/tables/<encoded-levels>/<encoded-table>.json`
//! - View metadata: `W/_catalog/views/<encoded-levels>/<encoded-view>.json`
//! - Immutable metadata: `<table-location>/metadata/v<version>-<uuid>.metadata.json`
//!
//! Every identifier segment is percent-encoded so that `.` is escaped (`%2E`).
//! As a result, `_namespace.json` and `<table-name>.json` can never collide
//! with nested namespace directories.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewMetadata;
use percent_encoding::AsciiSet;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::percent_decode_str;
use percent_encoding::utf8_percent_encode;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use crate::Catalog;
use crate::CatalogError;
use crate::CommitBase;
use crate::CommitOptions;
use crate::Conflict;
use crate::CreateViewRequest;
use crate::DurabilityUncertain;
use crate::LoadedView;
use crate::ObjectIO;
use crate::ReplaceViewRequest;
use crate::ViewCatalog;
use crate::WriteOrigin;
use crate::check_managed_table_write;
use crate::validate_transition_with_options;

const POINTER_FORMAT_VERSION: u32 = 1;
const NAMESPACE_FORMAT_VERSION: u32 = 1;
const CATALOG_DIR: &str = "_catalog";
const NAMESPACE_MARKER: &str = "_namespace.json";

/// Percent-encode every byte except ASCII alphanumeric, `-`, and `_`.
/// Escaping `.` prevents any collision between identifier segments and
/// `.json` marker/pointer filenames.
const SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_');

/// Object payload paired with the entity tag (`ETag`) returned on the same read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedObject {
    pub etag: String,
    pub bytes: Vec<u8>,
}

/// Result of an atomic conditional write (`If-None-Match: *` or `If-Match`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalWrite {
    /// Object was written and now carries the returned entity tag.
    Written { etag: String },
    /// Precondition failed (`412 Precondition Failed`, `409 Conflict`, or missing target on
    /// `If-Match`).
    PreconditionFailed,
}

/// Object-store operations required by [`S3CasCatalog`].
///
/// Implementations must provide atomic conditional writes (`If-None-Match: *`
/// and `If-Match: <etag>`) and single-request versioned reads returning the
/// payload together with its entity tag.
pub trait CasObjectStore: ObjectIO {
    /// Check existence without reading a body when the backend supports stat.
    fn exists(&self, key: &str) -> Result<bool, S3CasError> {
        match self.get_with_etag(key).map_err(S3CasError::from) {
            Ok(object) => Ok(object.is_some()),
            Err(S3CasError::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Read an object together with its current entity tag in a single request.
    /// Returns `Ok(None)` when the object does not exist.
    fn get_with_etag(&self, path: &str) -> Result<Option<VersionedObject>>;

    /// Atomically create an object only if it does not already exist
    /// (`If-None-Match: *`).
    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> Result<ConditionalWrite>;

    /// Atomically replace an object only if its current entity tag matches
    /// `expected_etag` (`If-Match: <expected_etag>`).
    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> Result<ConditionalWrite>;

    /// Delete an object. Deleting a missing object must succeed.
    fn delete(&self, path: &str) -> Result<()>;

    /// Delete multiple objects. Deleting a missing object must succeed.
    ///
    /// Backends supporting batch or concurrent deletion can override this method.
    fn delete_many(&self, keys: &[String]) -> Result<(), S3CasError> {
        for key in keys {
            self.delete(key).map_err(S3CasError::from)?;
        }
        Ok(())
    }

    /// Atomically delete an object only if its current ETag matches `expected_etag`
    /// (`If-Match: <expected_etag>`).
    ///
    /// Backends must implement true conditional deletion rather than a non-atomic
    /// read-then-delete sequence.
    fn delete_if_match(&self, path: &str, expected_etag: &str) -> Result<ConditionalWrite>;

    /// List absolute object locations under `prefix`, sorted lexically.
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;
}

/// Hierarchical Iceberg namespace identifier (one or more non-empty levels).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Namespace {
    levels: Vec<String>,
}

impl Namespace {
    /// Validate and construct a namespace from one or more levels.
    pub fn new<I, S>(levels: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let levels: Vec<String> = levels.into_iter().map(Into::into).collect();
        if levels.is_empty() {
            return Err(S3CasError::InvalidIdentifier("namespace cannot be empty".into()).into());
        }
        for level in &levels {
            validate_segment("namespace level", level)?;
        }
        Ok(Self { levels })
    }

    /// Construct a single-level namespace.
    pub fn single(name: impl Into<String>) -> Result<Self> {
        Self::new([name])
    }

    /// Return the namespace levels.
    pub fn levels(&self) -> &[String] {
        &self.levels
    }

    /// Return the parent namespace, or `None` for a top-level namespace.
    pub fn parent(&self) -> Option<Self> {
        if self.levels.len() <= 1 {
            None
        } else {
            Some(Self {
                levels: self.levels[..self.levels.len() - 1].to_vec(),
            })
        }
    }

    pub(crate) fn encoded_path(&self) -> String {
        self.levels
            .iter()
            .map(|level| encode_segment(level))
            .collect::<Vec<_>>()
            .join("/")
    }
}

impl fmt::Display for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.levels.join("."))
    }
}

/// Qualified table identifier (`namespace` + `name`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableIdent {
    pub namespace: Namespace,
    pub name: String,
}

impl TableIdent {
    /// Validate and construct a qualified table identifier.
    pub fn new(namespace: Namespace, name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        validate_segment("table name", &name)?;
        Ok(Self { namespace, name })
    }
}

impl fmt::Display for TableIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.namespace, self.name)
    }
}

/// Typed catalog errors returned by [`S3CasCatalog`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3CasError {
    NotFound(String),
    Operation(String),
    Uncertain(String),
    Ownership(CatalogError),
    InvalidIdentifier(String),
    NamespaceAlreadyExists(Namespace),
    NamespaceNotFound(Namespace),
    NamespaceNotEmpty(Namespace),
    TableAlreadyExists(TableIdent),
    TableNotFound(TableIdent),
    CommitConflict {
        table: TableIdent,
        expected_etag: Option<String>,
    },
    NamespaceConflict {
        namespace: Namespace,
        expected_etag: String,
    },
    CorruptPointer {
        path: String,
        detail: String,
    },
}

impl fmt::Display for S3CasError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(path) => write!(f, "object not found: {path}"),
            Self::Operation(detail) => f.write_str(detail),
            Self::Uncertain(detail) => write!(f, "publication uncertain: {detail}"),
            Self::Ownership(error) => error.fmt(f),
            Self::InvalidIdentifier(detail) => write!(f, "invalid catalog identifier: {detail}"),
            Self::NamespaceAlreadyExists(ns) => write!(f, "namespace already exists: {ns}"),
            Self::NamespaceNotFound(ns) => write!(f, "namespace not found: {ns}"),
            Self::NamespaceNotEmpty(ns) => write!(f, "namespace is not empty: {ns}"),
            Self::TableAlreadyExists(table) => write!(f, "table already exists: {table}"),
            Self::TableNotFound(table) => write!(f, "table not found: {table}"),
            Self::CommitConflict {
                table,
                expected_etag,
            } => match expected_etag {
                Some(etag) => write!(f, "commit conflict on {table} (expected etag {etag})"),
                None => write!(f, "commit conflict on {table} (expected create)"),
            },
            Self::NamespaceConflict {
                namespace,
                expected_etag,
            } => write!(
                f,
                "concurrent modification on namespace {namespace} (expected etag {expected_etag})"
            ),
            Self::CorruptPointer { path, detail } => {
                write!(f, "corrupt catalog object at {path}: {detail}")
            }
        }
    }
}

impl std::error::Error for S3CasError {}

impl From<anyhow::Error> for S3CasError {
    fn from(error: anyhow::Error) -> Self {
        if error.is::<DurabilityUncertain>() {
            Self::Uncertain(format!("{error:#}"))
        } else if let Some(err) = error.downcast_ref::<CatalogError>() {
            Self::Ownership(err.clone())
        } else {
            error
                .downcast::<Self>()
                .unwrap_or_else(|e| Self::Operation(format!("{e:#}")))
        }
    }
}

/// On-store namespace marker document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct NamespaceRecord {
    format_version: u32,
    namespace: Vec<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

/// Loaded namespace metadata and current object ETag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedNamespace {
    pub namespace: Namespace,
    pub properties: BTreeMap<String, String>,
    pub etag: String,
}

/// Summary of an atomic namespace property update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespacePropertiesUpdate {
    pub etag: String,
    pub updated: Vec<String>,
    pub removed: Vec<String>,
    pub missing: Vec<String>,
    pub properties: BTreeMap<String, String>,
}

/// On-store JSON pointer referencing the active immutable Iceberg metadata file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePointer {
    pub format_version: u32,
    pub table_uuid: String,
    pub metadata_version: u64,
    pub metadata_location: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_metadata_location: Option<String>,
}

/// Loaded table state returned by [`S3CasCatalog::load_table`] and [`S3CasCatalog::rename_table`].
#[derive(Debug, Clone)]
pub struct LoadedTable {
    pub ident: TableIdent,
    pub etag: String,
    pub pointer: TablePointer,
    pub metadata: TableMetadata,
    pub raw_metadata: Vec<u8>,
}

/// Published table state returned by [`S3CasCatalog::create_table`] and
/// [`S3CasCatalog::commit_table`].
#[derive(Debug, Clone)]
pub struct CommittedTable {
    pub ident: TableIdent,
    pub etag: String,
    pub pointer: TablePointer,
    pub metadata: TableMetadata,
}

/// Serverless Iceberg catalog backed by conditional object-store writes.
#[derive(Clone)]
pub struct S3CasCatalog {
    warehouse: String,
    store: Arc<dyn CasObjectStore>,
}

impl S3CasCatalog {
    /// Construct a catalog rooted at `warehouse` (for example `s3://bucket/warehouse`).
    pub fn new(warehouse: impl Into<String>, store: Arc<dyn CasObjectStore>) -> Result<Self> {
        let warehouse = normalize_warehouse(&warehouse.into())?;
        Ok(Self { warehouse, store })
    }

    /// Return the normalized warehouse root URI without a trailing slash.
    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// Return the underlying [`CasObjectStore`].
    pub fn store(&self) -> &Arc<dyn CasObjectStore> {
        &self.store
    }

    /// Compute a unique immutable default table data/metadata root under the warehouse.
    ///
    /// Each table root carries a fresh UUID so renaming a table and later creating and
    /// purging a new table under the old identifier never overlaps the renamed table's
    /// live objects.
    pub fn default_table_location(&self, ident: &TableIdent) -> Result<String> {
        validate_ident(ident)?;
        Ok(format!(
            "{}/{}/{}-{}",
            self.warehouse,
            ident.namespace.encoded_path(),
            encode_segment(&ident.name),
            Uuid::new_v4()
        ))
    }

    /// Atomically create a namespace using `If-None-Match: *`.
    ///
    /// For nested namespaces, the immediate parent namespace must already exist.
    pub fn create_namespace(
        &self,
        namespace: &Namespace,
        properties: BTreeMap<String, String>,
    ) -> Result<LoadedNamespace> {
        validate_namespace(namespace)?;
        if let Some(parent) = namespace.parent()
            && !self.namespace_exists(&parent)?
        {
            return Err(S3CasError::NamespaceNotFound(parent).into());
        }
        let path = self.namespace_marker_path(namespace);
        let record = NamespaceRecord {
            format_version: NAMESPACE_FORMAT_VERSION,
            namespace: namespace.levels().to_vec(),
            properties: properties.clone(),
        };
        let bytes = serde_json::to_vec(&record)?;
        let etag = match self.store.put_if_not_exists(&path, &bytes) {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::NamespaceAlreadyExists(namespace.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        if let Some(parent) = namespace.parent()
            && !self.namespace_exists(&parent)?
        {
            let _ = self.store.delete_if_match(&path, &etag);
            return Err(S3CasError::NamespaceNotFound(parent).into());
        }
        Ok(LoadedNamespace {
            namespace: namespace.clone(),
            properties,
            etag,
        })
    }

    /// Return whether `namespace` exists.
    pub fn namespace_exists(&self, namespace: &Namespace) -> Result<bool> {
        validate_namespace(namespace)?;
        Ok(self.store.exists(&self.namespace_marker_path(namespace))?)
    }

    /// Load namespace properties and the marker's current ETag.
    pub fn load_namespace(&self, namespace: &Namespace) -> Result<LoadedNamespace> {
        validate_namespace(namespace)?;
        let path = self.namespace_marker_path(namespace);
        let obj = self
            .store
            .get_with_etag(&path)?
            .ok_or_else(|| S3CasError::NamespaceNotFound(namespace.clone()))?;
        let record = parse_namespace_record(&path, namespace, &obj.bytes)?;
        Ok(LoadedNamespace {
            namespace: namespace.clone(),
            properties: record.properties,
            etag: obj.etag,
        })
    }

    /// Load namespace properties.
    pub fn load_namespace_properties(
        &self,
        namespace: &Namespace,
    ) -> Result<BTreeMap<String, String>> {
        Ok(self.load_namespace(namespace)?.properties)
    }

    /// Atomically update namespace properties using `If-Match` against the loaded ETag.
    pub fn update_namespace_properties(
        &self,
        namespace: &Namespace,
        updates: BTreeMap<String, String>,
        removals: &[String],
    ) -> Result<NamespacePropertiesUpdate> {
        validate_namespace(namespace)?;
        for key in removals {
            ensure!(
                !updates.contains_key(key),
                "namespace property '{key}' cannot appear in both updates and removals"
            );
        }
        let path = self.namespace_marker_path(namespace);
        let loaded = self.load_namespace(namespace)?;
        let mut next_props = loaded.properties;
        let mut updated = Vec::new();
        let mut removed = Vec::new();
        let mut missing = Vec::new();

        for key in removals {
            if next_props.remove(key).is_some() {
                removed.push(key.clone());
            } else {
                missing.push(key.clone());
            }
        }
        for (key, value) in updates {
            next_props.insert(key.clone(), value);
            updated.push(key);
        }

        let record = NamespaceRecord {
            format_version: NAMESPACE_FORMAT_VERSION,
            namespace: namespace.levels().to_vec(),
            properties: next_props.clone(),
        };
        let bytes = serde_json::to_vec(&record)?;
        let etag = match self.store.put_if_match(&path, &loaded.etag, &bytes) {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::NamespaceConflict {
                    namespace: namespace.clone(),
                    expected_etag: loaded.etag,
                }
                .into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };

        Ok(NamespacePropertiesUpdate {
            etag,
            updated,
            removed,
            missing,
            properties: next_props,
        })
    }

    /// List direct child namespaces under `parent`, or top-level namespaces when `parent` is
    /// `None`.
    pub fn list_namespaces(&self, parent: Option<&Namespace>) -> Result<Vec<Namespace>> {
        let prefix = if let Some(parent) = parent {
            validate_namespace(parent)?;
            if !self.namespace_exists(parent)? {
                return Err(S3CasError::NamespaceNotFound(parent.clone()).into());
            }
            format!("{}/{}/", self.namespaces_root(), parent.encoded_path())
        } else {
            format!("{}/", self.namespaces_root())
        };
        let marker_suffix = format!("/{NAMESPACE_MARKER}");
        let mut out = BTreeSet::new();
        for path in self.store.list_prefix(&prefix)? {
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            let Some(child_encoded) = rest.strip_suffix(&marker_suffix) else {
                continue;
            };
            if child_encoded.is_empty() || child_encoded.contains('/') {
                continue;
            }
            let child = decode_segment(child_encoded, &path)?;
            let mut levels = parent.map_or_else(Vec::new, |p| p.levels().to_vec());
            levels.push(child);
            out.insert(Namespace::new(levels)?);
        }
        Ok(out.into_iter().collect())
    }

    /// Drop an empty namespace. Fails closed with [`S3CasError::NamespaceNotEmpty`]
    /// if any table or child namespace exists under it.
    pub fn drop_namespace(&self, namespace: &Namespace) -> Result<()> {
        validate_namespace(namespace)?;
        let marker_path = self.namespace_marker_path(namespace);
        let Some(marker) = self.store.get_with_etag(&marker_path)? else {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        };

        let tables_prefix = format!("{}/{}/", self.tables_root(), namespace.encoded_path());
        if !self.store.list_prefix(&tables_prefix)?.is_empty() {
            return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
        }

        let views_prefix = format!("{}/{}/", self.views_root(), namespace.encoded_path());
        if !self.store.list_prefix(&views_prefix)?.is_empty() {
            return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
        }

        let ns_prefix = format!("{}/{}/", self.namespaces_root(), namespace.encoded_path());
        for path in self.store.list_prefix(&ns_prefix)? {
            if path != marker_path {
                return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
            }
        }

        match self.store.delete_if_match(&marker_path, &marker.etag)? {
            ConditionalWrite::Written { .. } => Ok(()),
            ConditionalWrite::PreconditionFailed => Err(CatalogError::CommitConflict {
                resource: namespace.to_string(),
                detail: format!("expected etag {}", marker.etag),
            }
            .into()),
        }
    }

    /// Atomically create a table by staging its initial immutable metadata file
    /// and creating its catalog pointer with `If-None-Match: *`.
    ///
    /// On a duplicate-table conflict, the staged metadata file is deleted on a
    /// best-effort basis so failed creators leave no orphan metadata files.
    pub fn create_table(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
    ) -> Result<CommittedTable> {
        validate_ident(ident)?;
        if !self.namespace_exists(&ident.namespace)? {
            return Err(S3CasError::NamespaceNotFound(ident.namespace.clone()).into());
        }
        if self.view_exists(ident)? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        let table_location = extract_table_location(metadata)?;
        let table_uuid = extract_table_uuid(metadata)?;
        validate_transition_with_options(
            self.store.as_ref(),
            None,
            metadata,
            &CommitOptions::default(),
        )?;

        let metadata_bytes = metadata.to_bytes()?;
        let metadata_location = self.stage_metadata(&table_location, 1, &metadata_bytes)?;

        let pointer = TablePointer {
            format_version: POINTER_FORMAT_VERSION,
            table_uuid,
            metadata_version: 1,
            metadata_location: metadata_location.clone(),
            previous_metadata_location: None,
        };
        let pointer_path = self.table_pointer_path(ident);
        let pointer_bytes = serde_json::to_vec(&pointer)?;

        let etag = match self.store.put_if_not_exists(&pointer_path, &pointer_bytes) {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                let _ = self.store.delete(&metadata_location);
                return Err(S3CasError::TableAlreadyExists(ident.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        // Linearize against a concurrent create_view on the same identifier.
        if self.view_exists(ident)? {
            if matches!(
                self.store.delete_if_match(&pointer_path, &etag),
                Ok(ConditionalWrite::Written { .. })
            ) {
                let _ = self.store.delete(&metadata_location);
            }
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        Ok(CommittedTable {
            ident: ident.clone(),
            etag,
            pointer,
            metadata: metadata.clone(),
        })
    }

    /// Load a table pointer (with its current ETag) and its referenced Iceberg metadata.
    pub fn load_table(&self, ident: &TableIdent) -> Result<LoadedTable> {
        validate_ident(ident)?;
        let pointer_path = self.table_pointer_path(ident);
        let obj = self
            .store
            .get_with_etag(&pointer_path)?
            .ok_or_else(|| S3CasError::TableNotFound(ident.clone()))?;
        let pointer = parse_table_pointer(&pointer_path, &obj.bytes)?;
        let raw_metadata = self.store.get(&pointer.metadata_location)?;
        let metadata = TableMetadata::parse(&raw_metadata)?;
        let metadata_uuid = extract_table_uuid(&metadata)?;
        if metadata_uuid != pointer.table_uuid {
            return Err(S3CasError::CorruptPointer {
                path: pointer_path,
                detail: format!(
                    "table-uuid mismatch: pointer has {}, metadata has {}",
                    pointer.table_uuid, metadata_uuid
                ),
            }
            .into());
        }
        Ok(LoadedTable {
            ident: ident.clone(),
            etag: obj.etag,
            pointer,
            metadata,
            raw_metadata,
        })
    }

    /// Return whether `ident` exists in the catalog.
    pub fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        validate_ident(ident)?;
        Ok(self.store.exists(&self.table_pointer_path(ident))?)
    }

    /// List all tables directly under `namespace`.
    pub fn list_tables(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        validate_namespace(namespace)?;
        if !self.namespace_exists(namespace)? {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        }
        let prefix = format!("{}/{}/", self.tables_root(), namespace.encoded_path());
        let mut tables = BTreeSet::new();
        for path in self.store.list_prefix(&prefix)? {
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            if rest.contains('/') {
                continue;
            }
            let Some(encoded_name) = rest.strip_suffix(".json") else {
                continue;
            };
            let name = decode_segment(encoded_name, &path)?;
            tables.insert(TableIdent::new(namespace.clone(), name)?);
        }
        Ok(tables.into_iter().collect())
    }

    /// Atomically advance a table to `next` using `If-Match: expected_etag`.
    ///
    /// Performs ownership-fence enforcement (defaulting to [`crate::WriteOrigin::Adhoc`])
    /// and full Iceberg transition validation before staging the immutable
    /// metadata file. Use [`Self::commit_table_with_options`] for managed
    /// writers or operator overrides.
    pub fn commit_table(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &TableMetadata,
    ) -> Result<CommittedTable> {
        self.commit_table_with_options(ident, expected_etag, next, &CommitOptions::default())
    }

    /// Atomically advance a table to `next` using `If-Match: expected_etag` and
    /// an explicit [`WriteOrigin`].
    pub fn commit_table_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &TableMetadata,
        origin: &WriteOrigin,
    ) -> Result<CommittedTable> {
        self.commit_table_with_options(
            ident,
            expected_etag,
            next,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Atomically advance a table to `next` using `If-Match: expected_etag` and
    /// explicit [`CommitOptions`].
    ///
    /// Performs ownership-fence enforcement and full Iceberg transition
    /// validation before staging the immutable metadata file. On a definitive
    /// CAS conflict (`412` / `409`), the newly staged metadata file is deleted
    /// on a best-effort basis and [`S3CasError::CommitConflict`] is returned.
    /// On an uncertain transport error, the staged metadata file is preserved
    /// and the error is wrapped with [`DurabilityUncertain`].
    pub fn commit_table_with_options(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &TableMetadata,
        options: &CommitOptions,
    ) -> Result<CommittedTable> {
        validate_ident(ident)?;
        ensure!(!expected_etag.is_empty(), "expected ETag cannot be empty");
        let loaded = self.load_table(ident)?;
        if loaded.etag != expected_etag {
            return Err(S3CasError::CommitConflict {
                table: ident.clone(),
                expected_etag: Some(expected_etag.to_owned()),
            }
            .into());
        }

        let loaded = self.commit_loaded(ident, &loaded, next, options)?;
        Ok(CommittedTable {
            ident: loaded.ident,
            etag: loaded.etag,
            pointer: loaded.pointer,
            metadata: loaded.metadata,
        })
    }

    /// Commit against an unmodified result of [`Self::load_table`]. The ETag
    /// guards the mutable pointer. Metadata files always have immutable names.
    pub fn commit_table_from_loaded(
        &self,
        ident: &TableIdent,
        loaded: &LoadedTable,
        next: &TableMetadata,
        options: &CommitOptions,
    ) -> Result<LoadedTable, S3CasError> {
        self.commit_loaded(ident, loaded, next, options)
            .map_err(Into::into)
    }

    fn commit_loaded(
        &self,
        ident: &TableIdent,
        loaded: &LoadedTable,
        next: &TableMetadata,
        options: &CommitOptions,
    ) -> Result<LoadedTable> {
        validate_ident(ident)?;
        ensure!(
            ident == &loaded.ident
                && !loaded.etag.is_empty()
                && loaded.pointer.format_version == POINTER_FORMAT_VERSION
                && loaded.pointer.table_uuid == extract_table_uuid(&loaded.metadata)?,
            "wrong loaded table"
        );
        check_managed_table_write(&ident.to_string(), &loaded.metadata, &options.write_origin)?;
        check_managed_table_write(&ident.to_string(), next, &options.write_origin)?;

        let prior_location = extract_table_location(&loaded.metadata)?;
        let next_location = extract_table_location(next)?;
        ensure!(prior_location == next_location, "wrong table location");
        validate_transition_with_options(
            self.store.as_ref(),
            Some(&loaded.metadata),
            next,
            options,
        )?;
        self.publish(ident, &loaded.pointer, &loaded.etag, next, next.to_bytes()?)
    }

    fn publish(
        &self,
        ident: &TableIdent,
        prior: &TablePointer,
        expected_etag: &str,
        next: &TableMetadata,
        metadata_bytes: Vec<u8>,
    ) -> Result<LoadedTable> {
        let next_location = extract_table_location(next)?;

        let next_version = prior
            .metadata_version
            .checked_add(1)
            .context("metadata version overflow")?;
        let next_uuid = extract_table_uuid(next)?;
        ensure!(prior.table_uuid == next_uuid, "wrong table UUID");
        let metadata_location =
            self.stage_metadata(&next_location, next_version, &metadata_bytes)?;

        let pointer = TablePointer {
            format_version: POINTER_FORMAT_VERSION,
            table_uuid: next_uuid,
            metadata_version: next_version,
            metadata_location: metadata_location.clone(),
            previous_metadata_location: Some(prior.metadata_location.clone()),
        };
        let pointer_path = self.table_pointer_path(ident);
        let pointer_bytes = serde_json::to_vec(&pointer)?;

        match self
            .store
            .put_if_match(&pointer_path, expected_etag, &pointer_bytes)
        {
            Ok(ConditionalWrite::Written { etag }) => Ok(LoadedTable {
                raw_metadata: metadata_bytes,
                ident: ident.clone(),
                etag,
                pointer,
                metadata: next.clone(),
            }),
            Ok(ConditionalWrite::PreconditionFailed) => {
                let _ = self.store.delete(&metadata_location);
                Err(S3CasError::CommitConflict {
                    table: ident.clone(),
                    expected_etag: Some(expected_etag.to_owned()),
                }
                .into())
            }
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// Drop a table pointer and, when `purge` is `true`, delete objects under
    /// the table's location after the pointer has been removed.
    ///
    /// Enforces the `goose.managed_by` ownership fence using
    /// [`WriteOrigin::Adhoc`] by default. Use [`Self::drop_table_with_options`]
    /// or [`Self::drop_table_with_origin`] for managed drops or operator
    /// overrides.
    pub fn drop_table(&self, ident: &TableIdent, purge: bool) -> Result<()> {
        self.drop_table_with_options(ident, purge, &CommitOptions::default())
    }

    /// Drop a table pointer with an explicit [`WriteOrigin`] and, when `purge`
    /// is `true`, delete objects under the table's location after the pointer
    /// has been removed.
    pub fn drop_table_with_origin(
        &self,
        ident: &TableIdent,
        purge: bool,
        origin: &WriteOrigin,
    ) -> Result<()> {
        self.drop_table_with_options(
            ident,
            purge,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Drop a table pointer with explicit [`CommitOptions`] and, when `purge`
    /// is `true`, delete objects under the table's location after the pointer
    /// has been removed.
    pub fn drop_table_with_options(
        &self,
        ident: &TableIdent,
        purge: bool,
        options: &CommitOptions,
    ) -> Result<()> {
        validate_ident(ident)?;
        let pointer_path = self.table_pointer_path(ident);
        let obj = self
            .store
            .get_with_etag(&pointer_path)?
            .ok_or_else(|| S3CasError::TableNotFound(ident.clone()))?;
        let pointer = parse_table_pointer(&pointer_path, &obj.bytes)?;
        let raw = self.store.get(&pointer.metadata_location)?;
        let metadata = TableMetadata::parse(&raw)?;
        check_managed_table_write(&ident.to_string(), &metadata, &options.write_origin)?;

        let purge_prefix = if purge {
            let table_location = extract_table_location(&metadata)?;
            let catalog_root = self.catalog_root();
            ensure!(
                table_location != self.warehouse
                    && !catalog_root.starts_with(&format!("{table_location}/")),
                "refusing to purge table location overlapping catalog metadata"
            );
            Some(format!("{table_location}/"))
        } else {
            None
        };

        match self.store.delete_if_match(&pointer_path, &obj.etag) {
            Ok(ConditionalWrite::Written { .. }) => {}
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::CommitConflict {
                    table: ident.clone(),
                    expected_etag: Some(obj.etag),
                }
                .into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        }

        if let Some(prefix) = purge_prefix {
            let to_delete = self.store.list_prefix(&prefix)?;
            if !to_delete.is_empty() {
                let _ = self.store.delete_many(&to_delete);
            }
        }
        Ok(())
    }

    /// Rename a table pointer from `from` to `to`.
    ///
    /// Enforces the `goose.managed_by` ownership fence using
    /// [`WriteOrigin::Adhoc`] by default. Use [`Self::rename_table_with_options`]
    /// or [`Self::rename_table_with_origin`] for managed renames or operator
    /// overrides.
    pub fn rename_table(&self, from: &TableIdent, to: &TableIdent) -> Result<LoadedTable> {
        self.rename_table_with_options(from, to, &CommitOptions::default())
    }

    /// Rename a table pointer from `from` to `to` with an explicit [`WriteOrigin`].
    pub fn rename_table_with_origin(
        &self,
        from: &TableIdent,
        to: &TableIdent,
        origin: &WriteOrigin,
    ) -> Result<LoadedTable> {
        self.rename_table_with_options(
            from,
            to,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Rename a table pointer from `from` to `to` with explicit [`CommitOptions`].
    ///
    /// Checks the `goose.managed_by` ownership fence against the loaded source
    /// metadata before creating the target pointer atomically with
    /// `If-None-Match: *`, then conditionally deletes the source pointer with
    /// `If-Match`. If a concurrent commit, drop, or view creation interferes,
    /// the newly created `to` pointer is rolled back.
    pub fn rename_table_with_options(
        &self,
        from: &TableIdent,
        to: &TableIdent,
        options: &CommitOptions,
    ) -> Result<LoadedTable> {
        validate_ident(from)?;
        validate_ident(to)?;
        if from == to {
            let src = self.load_table(from)?;
            check_managed_table_write(&from.to_string(), &src.metadata, &options.write_origin)?;
            return Ok(src);
        }
        if !self.namespace_exists(&to.namespace)? {
            return Err(S3CasError::NamespaceNotFound(to.namespace.clone()).into());
        }
        if self.view_exists(to)? {
            return Err(CatalogError::AlreadyExists(to.to_string()).into());
        }

        let from_path = self.table_pointer_path(from);
        let to_path = self.table_pointer_path(to);
        let src = self.load_table(from)?;
        check_managed_table_write(&from.to_string(), &src.metadata, &options.write_origin)?;
        let pointer_bytes = serde_json::to_vec(&src.pointer)?;

        let dst_etag = match self.store.put_if_not_exists(&to_path, &pointer_bytes) {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::TableAlreadyExists(to.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };

        // Linearize against a concurrent create_view on the destination identifier.
        if self.view_exists(to)? {
            let _ = self.store.delete_if_match(&to_path, &dst_etag);
            return Err(CatalogError::AlreadyExists(to.to_string()).into());
        }

        match self.store.delete_if_match(&from_path, &src.etag) {
            Ok(ConditionalWrite::Written { .. }) => {}
            Ok(ConditionalWrite::PreconditionFailed) => {
                let _ = self.store.delete_if_match(&to_path, &dst_etag);
                return Err(S3CasError::CommitConflict {
                    table: from.clone(),
                    expected_etag: Some(src.etag),
                }
                .into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        }

        Ok(LoadedTable {
            ident: to.clone(),
            etag: dst_etag,
            pointer: src.pointer,
            metadata: src.metadata,
            raw_metadata: src.raw_metadata,
        })
    }

    /// Compute the default view metadata location under the warehouse root.
    pub fn default_view_location(&self, ident: &TableIdent) -> Result<String> {
        self.default_table_location(ident)
    }

    /// Probe both object types and report conflicting pointers without choosing a winner.
    pub fn resolve_object(&self, ident: &TableIdent) -> Result<Option<crate::CatalogObjectKind>> {
        validate_ident(ident)?;
        crate::CatalogObjectKind::resolve(
            ident,
            self.table_exists(ident)?,
            self.view_exists(ident)?,
        )
    }

    /// Return whether a view at `ident` exists in the catalog.
    pub fn view_exists(&self, ident: &TableIdent) -> Result<bool> {
        validate_ident(ident)?;
        Ok(self.store.exists(&self.view_path(ident))?)
    }

    /// Atomically create an Iceberg View Spec v1 entry using `If-None-Match: *`.
    ///
    /// Fails with [`CatalogError::AlreadyExists`] if either a view or a table
    /// already exists at `ident`.
    pub fn create_view(
        &self,
        ident: &TableIdent,
        request: CreateViewRequest,
    ) -> Result<LoadedView> {
        validate_ident(ident)?;
        if !self.namespace_exists(&ident.namespace)? {
            return Err(S3CasError::NamespaceNotFound(ident.namespace.clone()).into());
        }
        if self.table_exists(ident)? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        let location = match request.location {
            Some(loc) => normalize_warehouse(&loc)?,
            None => self.default_view_location(ident)?,
        };
        let metadata = ViewMetadata::create(
            Uuid::new_v4().to_string(),
            location,
            request.schema,
            request.representations,
            request.default_catalog,
            request.default_namespace,
            request.properties,
            request.timestamp_ms,
        )?;
        let bytes = metadata.to_bytes()?;
        let path = self.view_path(ident);
        let etag = match self.store.put_if_not_exists(&path, &bytes) {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(CatalogError::AlreadyExists(ident.to_string()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        // Linearize against a concurrent create_table on the same identifier.
        if self.table_exists(ident)? {
            let _ = self.store.delete_if_match(&path, &etag);
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: Some(etag),
            metadata_location: Some(path),
        })
    }

    /// Load an Iceberg View Spec v1 entry together with its current ETag.
    pub fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        validate_ident(ident)?;
        let path = self.view_path(ident);
        let obj = self
            .store
            .get_with_etag(&path)?
            .ok_or_else(|| CatalogError::NotFound(ident.to_string()))?;
        let metadata = ViewMetadata::parse(&obj.bytes)?;
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: Some(obj.etag),
            metadata_location: Some(path),
        })
    }

    /// Atomically replace an existing view using `If-Match: <etag>`, appending
    /// a new version while preserving version history.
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
        validate_ident(ident)?;
        let loaded = self.load_view(ident)?;
        crate::check_managed_write(&ident.to_string(), &loaded.metadata.properties, origin)?;
        let current_etag = loaded.etag.as_deref().context("loaded view missing ETag")?;
        let expected_etag = match request.expected_etag {
            Some(expected) => {
                ensure!(!expected.is_empty(), "expected ETag cannot be empty");
                if current_etag != expected {
                    return Err(CatalogError::CommitConflict {
                        resource: ident.to_string(),
                        detail: format!("expected etag {expected}"),
                    }
                    .into());
                }
                expected
            }
            None => current_etag.to_owned(),
        };
        let next = loaded.metadata.replace(
            request.schema,
            request.representations,
            request.default_catalog,
            request.default_namespace,
            request.properties,
            request.timestamp_ms,
        )?;
        next.validate_transition(&loaded.metadata)?;
        let bytes = next.to_bytes()?;
        let path = self.view_path(ident);
        match self.store.put_if_match(&path, &expected_etag, &bytes) {
            Ok(ConditionalWrite::Written { etag }) => Ok(LoadedView {
                ident: ident.clone(),
                metadata: next,
                etag: Some(etag),
                metadata_location: Some(path),
            }),
            Ok(ConditionalWrite::PreconditionFailed) => Err(CatalogError::CommitConflict {
                resource: ident.to_string(),
                detail: format!("expected etag {expected_etag}"),
            }
            .into()),
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// Drop a view using conditional `If-Match` against the loaded ETag.
    pub fn drop_view(&self, ident: &TableIdent) -> Result<()> {
        self.drop_view_with_origin(ident, &crate::WriteOrigin::Adhoc)
    }

    /// Drop a view after checking the current owner's write policy.
    pub fn drop_view_with_origin(
        &self,
        ident: &TableIdent,
        origin: &crate::WriteOrigin,
    ) -> Result<()> {
        self.drop_view_checked(ident, None, origin)
    }

    /// Check the expected view version before dropping as an ad-hoc writer.
    pub fn drop_view_if_match(&self, ident: &TableIdent, expected_etag: &str) -> Result<()> {
        self.drop_view_if_match_with_origin(ident, expected_etag, &crate::WriteOrigin::Adhoc)
    }

    /// Check both ownership and the expected view version before deletion.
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
        let tag = loaded.etag.as_deref().context("loaded view missing ETag")?;
        match self.store.delete_if_match(&self.view_path(ident), tag) {
            Ok(ConditionalWrite::Written { .. }) => Ok(()),
            Ok(ConditionalWrite::PreconditionFailed) => Err(CatalogError::CommitConflict {
                resource: ident.to_string(),
                detail: format!("expected etag {tag}"),
            }
            .into()),
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// List all views directly under `namespace`.
    pub fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        validate_namespace(namespace)?;
        if !self.namespace_exists(namespace)? {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        }
        let prefix = format!("{}/{}/", self.views_root(), namespace.encoded_path());
        let mut views = BTreeSet::new();
        for path in self.store.list_prefix(&prefix)? {
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            if rest.contains('/') {
                continue;
            }
            let Some(encoded_name) = rest.strip_suffix(".json") else {
                continue;
            };
            let name = decode_segment(encoded_name, &path)?;
            views.insert(TableIdent::new(namespace.clone(), name)?);
        }
        Ok(views.into_iter().collect())
    }

    /// Construct a single-table [`Catalog`] handle for `ident` at `location`.
    ///
    /// The handle can be passed directly to [`crate::commit`] and [`crate::update`].
    pub fn table_handle(
        &self,
        ident: TableIdent,
        location: impl Into<String>,
    ) -> Result<S3CasTableHandle> {
        validate_ident(&ident)?;
        let location = normalize_warehouse(&location.into())?;
        let pointer_path = self.table_pointer_path(&ident);
        Ok(S3CasTableHandle {
            catalog: self.clone(),
            ident,
            location,
            pointer_path,
            write_origin: WriteOrigin::Adhoc,
        })
    }

    /// Open a single-table [`Catalog`] handle for an existing table using its
    /// recorded location.
    pub fn open_table_handle(&self, ident: TableIdent) -> Result<S3CasTableHandle> {
        let loaded = self.load_table(&ident)?;
        let location = extract_table_location(&loaded.metadata)?;
        self.table_handle(ident, location)
    }

    fn stage_metadata(
        &self,
        table_location: &str,
        version: u64,
        metadata_bytes: &[u8],
    ) -> Result<String> {
        let metadata_location = format!(
            "{}/metadata/v{:05}-{}.metadata.json",
            table_location.trim_end_matches('/'),
            version,
            Uuid::new_v4()
        );
        self.store.validate_object_path(&metadata_location)?;
        match self
            .store
            .put_if_not_exists(&metadata_location, metadata_bytes)?
        {
            ConditionalWrite::Written { .. } => Ok(metadata_location),
            ConditionalWrite::PreconditionFailed => {
                bail!("immutable metadata file already exists: {metadata_location}")
            }
        }
    }

    fn catalog_root(&self) -> String {
        format!("{}/{CATALOG_DIR}", self.warehouse)
    }

    fn namespaces_root(&self) -> String {
        format!("{}/{CATALOG_DIR}/namespaces", self.warehouse)
    }

    fn tables_root(&self) -> String {
        format!("{}/{CATALOG_DIR}/tables", self.warehouse)
    }

    fn views_root(&self) -> String {
        format!("{}/{CATALOG_DIR}/views", self.warehouse)
    }

    fn namespace_marker_path(&self, namespace: &Namespace) -> String {
        format!(
            "{}/{}/{NAMESPACE_MARKER}",
            self.namespaces_root(),
            namespace.encoded_path()
        )
    }

    fn table_pointer_path(&self, ident: &TableIdent) -> String {
        format!(
            "{}/{}/{}.json",
            self.tables_root(),
            ident.namespace.encoded_path(),
            encode_segment(&ident.name)
        )
    }

    fn view_path(&self, ident: &TableIdent) -> String {
        format!(
            "{}/{}/{}.json",
            self.views_root(),
            ident.namespace.encoded_path(),
            encode_segment(&ident.name)
        )
    }
}

impl ViewCatalog for S3CasCatalog {
    fn create_view(&self, ident: &TableIdent, request: CreateViewRequest) -> Result<LoadedView> {
        S3CasCatalog::create_view(self, ident, request)
    }

    fn replace_view(&self, ident: &TableIdent, request: ReplaceViewRequest) -> Result<LoadedView> {
        S3CasCatalog::replace_view(self, ident, request)
    }

    fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        S3CasCatalog::load_view(self, ident)
    }

    fn drop_view(&self, ident: &TableIdent) -> Result<()> {
        S3CasCatalog::drop_view(self, ident)
    }

    fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        S3CasCatalog::list_views(self, namespace)
    }
}

/// Per-table adapter implementing [`ObjectIO`] and [`Catalog`] over an [`S3CasCatalog`].
#[derive(Clone)]
pub struct S3CasTableHandle {
    catalog: S3CasCatalog,
    ident: TableIdent,
    location: String,
    pointer_path: String,
    write_origin: WriteOrigin,
}

impl S3CasTableHandle {
    /// Attach an explicit [`WriteOrigin`] used to enforce the
    /// `goose.managed_by` ownership fence in [`Catalog::compare_and_swap`].
    pub fn with_write_origin(mut self, origin: WriteOrigin) -> Self {
        self.write_origin = origin;
        self
    }

    /// Return the [`WriteOrigin`] enforced by this handle.
    pub fn write_origin(&self) -> &WriteOrigin {
        &self.write_origin
    }

    /// Return the table identifier bound to this handle.
    pub fn ident(&self) -> &TableIdent {
        &self.ident
    }

    /// Return the underlying [`S3CasCatalog`].
    pub fn catalog(&self) -> &S3CasCatalog {
        &self.catalog
    }

    fn publish(
        &self,
        pointer: &TablePointer,
        etag: &str,
        next: &TableMetadata,
        bytes: Vec<u8>,
    ) -> Result<String> {
        match self
            .catalog
            .publish(&self.ident, pointer, etag, next, bytes)
        {
            Ok(table) => Ok(table.etag),
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::CommitConflict { .. })
                ) =>
            {
                Err(Conflict.into())
            }
            Err(err) => Err(err),
        }
    }

    fn compare_and_swap_inner(
        &self,
        expected: Option<&str>,
        metadata: &[u8],
        origin: &WriteOrigin,
    ) -> Result<String> {
        let next = TableMetadata::parse(metadata)?;
        let next_location = extract_table_location(&next)?;
        ensure!(self.same_location(&next_location)?, "wrong table location");
        let next_uuid = extract_table_uuid(&next)?;

        match expected {
            None => {
                if !self.catalog.namespace_exists(&self.ident.namespace)? {
                    return Err(S3CasError::NamespaceNotFound(self.ident.namespace.clone()).into());
                }
                if self.catalog.view_exists(&self.ident)? {
                    return Err(CatalogError::AlreadyExists(self.ident.to_string()).into());
                }
                check_managed_table_write(&self.table_name(), &next, origin)?;
                let metadata_location = self.catalog.stage_metadata(&self.location, 1, metadata)?;
                let pointer = TablePointer {
                    format_version: POINTER_FORMAT_VERSION,
                    table_uuid: next_uuid,
                    metadata_version: 1,
                    metadata_location: metadata_location.clone(),
                    previous_metadata_location: None,
                };
                let pointer_bytes = serde_json::to_vec(&pointer)?;
                let etag = match self
                    .catalog
                    .store
                    .put_if_not_exists(&self.pointer_path, &pointer_bytes)
                {
                    Ok(ConditionalWrite::Written { etag }) => etag,
                    Ok(ConditionalWrite::PreconditionFailed) => {
                        let _ = self.catalog.store.delete(&metadata_location);
                        return Err(Conflict.into());
                    }
                    Err(err) => return Err(err.context(DurabilityUncertain)),
                };
                // Linearize against a concurrent create_view on the same identifier.
                if self.catalog.view_exists(&self.ident)? {
                    if matches!(
                        self.catalog
                            .store
                            .delete_if_match(&self.pointer_path, &etag),
                        Ok(ConditionalWrite::Written { .. })
                    ) {
                        let _ = self.catalog.store.delete(&metadata_location);
                    }
                    return Err(CatalogError::AlreadyExists(self.ident.to_string()).into());
                }
                Ok(etag)
            }
            Some(expected_etag) => {
                ensure!(!expected_etag.is_empty(), "expected ETag cannot be empty");
                let current = self
                    .catalog
                    .store
                    .get_with_etag(&self.pointer_path)?
                    .ok_or(Conflict)?;
                if current.etag != expected_etag {
                    return Err(Conflict.into());
                }
                let prior_pointer = parse_table_pointer(&self.pointer_path, &current.bytes)?;
                let prior_raw = self.catalog.store.get(&prior_pointer.metadata_location)?;
                let prior_metadata = TableMetadata::parse(&prior_raw)?;
                check_managed_table_write(&self.table_name(), &prior_metadata, origin)?;
                check_managed_table_write(&self.table_name(), &next, origin)?;
                self.publish(&prior_pointer, expected_etag, &next, metadata.to_vec())
            }
        }
    }
}

impl ObjectIO for S3CasTableHandle {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        self.catalog.store.validate_object_path(path)
    }

    fn get(&self, path: &str) -> Result<Vec<u8>> {
        self.catalog.store.get(path)
    }

    fn get_many(&self, paths: &[&str]) -> Result<Vec<Vec<u8>>> {
        self.catalog.store.get_many(paths)
    }
    fn object_key(&self, path: &str) -> Result<String> {
        self.catalog.store.object_key(path)
    }

    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.catalog.store.put(path, bytes)
    }
}

impl Catalog for S3CasTableHandle {
    fn location(&self) -> &str {
        &self.location
    }

    fn table_name(&self) -> String {
        self.ident.to_string()
    }

    fn same_location(&self, other: &str) -> Result<bool> {
        Ok(other.trim_end_matches('/') == self.location)
    }

    fn load(&self) -> Result<Option<(String, Vec<u8>)>> {
        let Some(obj) = self.catalog.store.get_with_etag(&self.pointer_path)? else {
            return Ok(None);
        };
        let pointer = parse_table_pointer(&self.pointer_path, &obj.bytes)?;
        let raw_metadata = self.catalog.store.get(&pointer.metadata_location)?;
        Ok(Some((obj.etag, raw_metadata)))
    }

    fn load_for_commit(&self) -> Result<Option<CommitBase<'_>>> {
        let loaded = match self.catalog.load_table(&self.ident) {
            Ok(loaded) => loaded,
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                return Ok(None);
            }
            Err(err) => return Err(err),
        };
        ensure!(
            self.same_location(&extract_table_location(&loaded.metadata)?)?,
            "wrong table location"
        );
        Ok(Some(CommitBase {
            version: loaded.etag,
            metadata: loaded.metadata,
            publish: Box::new(move |etag, _, next, _| {
                self.publish(&loaded.pointer, etag, next, next.to_bytes()?)
            }),
        }))
    }

    fn default_write_origin(&self) -> WriteOrigin {
        self.write_origin.clone()
    }

    fn compare_and_swap(&self, expected: Option<&str>, metadata: &[u8]) -> Result<String> {
        self.compare_and_swap_inner(expected, metadata, &self.write_origin)
    }

    fn compare_and_swap_with_options(
        &self,
        expected: Option<&str>,
        metadata: &[u8],
        options: &CommitOptions,
    ) -> Result<String> {
        self.compare_and_swap_inner(expected, metadata, &options.write_origin)
    }
}

fn normalize_warehouse(raw: &str) -> Result<String> {
    let trimmed = raw.trim_end_matches('/');
    ensure!(
        !trimmed.is_empty() && !trimmed.contains('\0'),
        "invalid warehouse location"
    );
    Ok(trimmed.to_owned())
}

fn validate_segment(kind: &str, segment: &str) -> Result<()> {
    if segment.is_empty() || segment.contains('\0') {
        return Err(S3CasError::InvalidIdentifier(format!(
            "{kind} cannot be empty or contain NUL"
        ))
        .into());
    }
    Ok(())
}

pub(crate) fn validate_namespace(namespace: &Namespace) -> Result<()> {
    if namespace.levels.is_empty() {
        return Err(S3CasError::InvalidIdentifier("namespace cannot be empty".into()).into());
    }
    for level in &namespace.levels {
        validate_segment("namespace level", level)?;
    }
    Ok(())
}

pub(crate) fn validate_ident(ident: &TableIdent) -> Result<()> {
    validate_namespace(&ident.namespace)?;
    validate_segment("table name", &ident.name)
}

pub(crate) fn encode_segment(segment: &str) -> String {
    utf8_percent_encode(segment, SEGMENT_ENCODE_SET).to_string()
}

pub(crate) fn decode_segment(encoded: &str, path: &str) -> Result<String> {
    percent_decode_str(encoded)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|err| {
            S3CasError::CorruptPointer {
                path: path.to_owned(),
                detail: format!("invalid percent-encoded segment '{encoded}': {err}"),
            }
            .into()
        })
}

fn parse_namespace_record(
    path: &str,
    expected: &Namespace,
    bytes: &[u8],
) -> Result<NamespaceRecord> {
    let record: NamespaceRecord =
        serde_json::from_slice(bytes).map_err(|err| S3CasError::CorruptPointer {
            path: path.to_owned(),
            detail: format!("invalid namespace JSON: {err}"),
        })?;
    if record.format_version != NAMESPACE_FORMAT_VERSION {
        return Err(S3CasError::CorruptPointer {
            path: path.to_owned(),
            detail: format!(
                "unsupported namespace format_version {}",
                record.format_version
            ),
        }
        .into());
    }
    if record.namespace != expected.levels() {
        return Err(S3CasError::CorruptPointer {
            path: path.to_owned(),
            detail: format!(
                "namespace marker mismatch: expected {:?}, got {:?}",
                expected.levels(),
                record.namespace
            ),
        }
        .into());
    }
    Ok(record)
}

fn parse_table_pointer(path: &str, bytes: &[u8]) -> Result<TablePointer> {
    let pointer: TablePointer =
        serde_json::from_slice(bytes).map_err(|err| S3CasError::CorruptPointer {
            path: path.to_owned(),
            detail: format!("invalid table pointer JSON: {err}"),
        })?;
    if pointer.format_version != POINTER_FORMAT_VERSION {
        return Err(S3CasError::CorruptPointer {
            path: path.to_owned(),
            detail: format!(
                "unsupported table pointer format_version {}",
                pointer.format_version
            ),
        }
        .into());
    }
    if pointer.metadata_version == 0
        || pointer.table_uuid.is_empty()
        || pointer.metadata_location.is_empty()
    {
        return Err(S3CasError::CorruptPointer {
            path: path.to_owned(),
            detail: "table pointer missing required fields".into(),
        }
        .into());
    }
    Ok(pointer)
}

fn extract_table_location(metadata: &TableMetadata) -> Result<String> {
    let loc = metadata.json()["location"]
        .as_str()
        .context("table metadata missing location")?
        .trim_end_matches('/');
    ensure!(!loc.is_empty(), "table metadata location cannot be empty");
    Ok(loc.to_owned())
}

fn extract_table_uuid(metadata: &TableMetadata) -> Result<String> {
    let uuid = metadata.json()["table-uuid"]
        .as_str()
        .context("table metadata missing table-uuid")?;
    ensure!(
        !uuid.is_empty(),
        "table metadata table-uuid cannot be empty"
    );
    Ok(uuid.to_owned())
}
