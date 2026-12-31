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

//! Runtime-agnostic async multi-table, generic-dataset, and Iceberg View v1 catalog orchestration
//! built directly over [`StorageIo`], sharing on-store pointer codecs, path escaping, and
//! `goose.managed_by` ownership fencing with [`crate::S3CasCatalog`].

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewMetadata;
use uuid::Uuid;

use crate::CatalogError;
use crate::CatalogObjectKind;
use crate::CreateViewRequest;
use crate::DurabilityUncertain;
use crate::LoadedView;
use crate::ReplaceViewRequest;
use crate::WriteOrigin;
use crate::async_io::StorageIo;
use crate::check_managed_table_write;
use crate::check_managed_write;
use crate::error::CatalogStoreErrorKind;
use crate::error::Context;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::s3_cas::CATALOG_DIR;
use crate::s3_cas::CATALOG_META_FILE;
use crate::s3_cas::CatalogMeta;
use crate::s3_cas::CatalogTableEntry;
use crate::s3_cas::CatalogTablePointer;
use crate::s3_cas::CommittedTable;
use crate::s3_cas::ConditionalWrite;
use crate::s3_cas::GenericTablePointer;
use crate::s3_cas::GenericTablePropertiesUpdate;
use crate::s3_cas::LoadedGenericTable;
use crate::s3_cas::LoadedNamespace;
use crate::s3_cas::LoadedTable;
use crate::s3_cas::NAMESPACE_FORMAT_VERSION;
use crate::s3_cas::NAMESPACE_MARKER;
use crate::s3_cas::Namespace;
use crate::s3_cas::NamespacePropertiesUpdate;
use crate::s3_cas::NamespaceRecord;
use crate::s3_cas::POINTER_FORMAT_VERSION;
use crate::s3_cas::S3CasError;
use crate::s3_cas::TableIdent;
use crate::s3_cas::TablePointer;
use crate::s3_cas::decode_segment;
use crate::s3_cas::default_iceberg_format;
use crate::s3_cas::encode_segment;
use crate::s3_cas::extract_table_location;
use crate::s3_cas::extract_table_uuid;
use crate::s3_cas::normalize_table_location;
use crate::s3_cas::normalize_warehouse;
use crate::s3_cas::parse_catalog_meta;
use crate::s3_cas::parse_catalog_table_pointer;
use crate::s3_cas::parse_namespace_record;
use crate::s3_cas::validate_ident;
use crate::s3_cas::validate_namespace;

/// Serverless async Iceberg & format-general catalog backed by conditional writes on
/// [`StorageIo`].
#[derive(Clone)]
pub struct AsyncS3CasCatalog {
    warehouse: String,
    store: Arc<dyn StorageIo>,
}

impl AsyncS3CasCatalog {
    /// Construct an async CAS catalog rooted at `warehouse` (for example `s3://bucket/warehouse`).
    pub fn new(warehouse: impl Into<String>, store: Arc<dyn StorageIo>) -> Result<Self> {
        let warehouse = normalize_warehouse(&warehouse.into())?;
        Ok(Self { warehouse, store })
    }

    /// Return the normalized warehouse root URI without a trailing slash.
    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// Borrow the underlying [`StorageIo`].
    pub fn store(&self) -> &Arc<dyn StorageIo> {
        &self.store
    }

    /// Compute a unique default table data/metadata root under the warehouse.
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

    /// Compute the default view metadata location under the warehouse root.
    pub fn default_view_location(&self, ident: &TableIdent) -> Result<String> {
        self.default_table_location(ident)
    }

    /// Load and validate `_catalog/catalog_meta.json` if present on storage.
    pub async fn load_catalog_meta(&self) -> Result<Option<CatalogMeta>> {
        let path = self.catalog_meta_path();
        match self.store.get_with_etag(&path).await {
            Ok(Some(obj)) => Ok(Some(parse_catalog_meta(&path, &obj.bytes)?)),
            Ok(None) => Ok(None),
            Err(err) if err.kind() == CatalogStoreErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Idempotently initialize `_catalog/catalog_meta.json` via `put_if_not_exists`.
    pub async fn ensure_catalog_meta(&self) -> Result<CatalogMeta> {
        if let Some(existing) = self.load_catalog_meta().await? {
            return Ok(existing);
        }
        let path = self.catalog_meta_path();
        let meta = CatalogMeta::default();
        let bytes = serde_json::to_vec(&meta)?;
        match self.store.put_if_not_exists(&path, &bytes).await {
            Ok(ConditionalWrite::Written { .. }) => Ok(meta),
            Ok(ConditionalWrite::PreconditionFailed) => {
                self.load_catalog_meta().await?.ok_or_else(|| {
                    S3CasError::Operation("catalog_meta.json disappeared after conflict".into())
                        .into()
                })
            }
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// Atomically create a namespace (`If-None-Match: *`). For nested namespaces, the immediate
    /// parent namespace must already exist.
    pub async fn create_namespace(
        &self,
        namespace: &Namespace,
        properties: BTreeMap<String, String>,
    ) -> Result<LoadedNamespace> {
        validate_namespace(namespace)?;
        if let Some(parent) = namespace.parent()
            && !self.namespace_exists(&parent).await?
        {
            return Err(S3CasError::NamespaceNotFound(parent).into());
        }
        self.ensure_catalog_meta().await?;
        let path = self.namespace_marker_path(namespace);
        let record = NamespaceRecord {
            format_version: NAMESPACE_FORMAT_VERSION,
            namespace: namespace.levels().to_vec(),
            properties: properties.clone(),
        };
        let bytes = serde_json::to_vec(&record)?;
        let etag = match self.store.put_if_not_exists(&path, &bytes).await {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::NamespaceAlreadyExists(namespace.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        if let Some(parent) = namespace.parent()
            && !self.namespace_exists(&parent).await?
        {
            let _ = self.store.delete_if_match(&path, &etag).await;
            return Err(S3CasError::NamespaceNotFound(parent).into());
        }
        Ok(LoadedNamespace {
            namespace: namespace.clone(),
            properties,
            etag,
        })
    }

    /// Idempotently create each missing prefix level in `namespace`.
    pub async fn ensure_namespace_path(&self, namespace: &Namespace) -> Result<()> {
        validate_namespace(namespace)?;
        for depth in 1..=namespace.levels().len() {
            let prefix = Namespace::new(namespace.levels()[..depth].iter().cloned())?;
            match self.create_namespace(&prefix, BTreeMap::new()).await {
                Ok(_) => {}
                Err(err) if err.is_conflict() => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Return whether `namespace` exists.
    pub async fn namespace_exists(&self, namespace: &Namespace) -> Result<bool> {
        validate_namespace(namespace)?;
        self.store
            .exists(&self.namespace_marker_path(namespace))
            .await
    }

    /// Load namespace properties and current ETag.
    pub async fn load_namespace(&self, namespace: &Namespace) -> Result<LoadedNamespace> {
        validate_namespace(namespace)?;
        let path = self.namespace_marker_path(namespace);
        let obj = self
            .store
            .get_with_etag(&path)
            .await?
            .ok_or_else(|| S3CasError::NamespaceNotFound(namespace.clone()))?;
        let record = parse_namespace_record(&path, namespace, &obj.bytes)?;
        Ok(LoadedNamespace {
            namespace: namespace.clone(),
            properties: record.properties,
            etag: obj.etag,
        })
    }

    /// Load namespace properties.
    pub async fn load_namespace_properties(
        &self,
        namespace: &Namespace,
    ) -> Result<BTreeMap<String, String>> {
        Ok(self.load_namespace(namespace).await?.properties)
    }

    /// Atomically update namespace properties using `If-Match` against the loaded ETag.
    pub async fn update_namespace_properties(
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
        let loaded = self.load_namespace(namespace).await?;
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
        let etag = match self.store.put_if_match(&path, &loaded.etag, &bytes).await {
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

    /// List direct child namespaces under `parent` (or top-level namespaces when `parent` is
    /// `None`).
    pub async fn list_namespaces(&self, parent: Option<&Namespace>) -> Result<Vec<Namespace>> {
        let prefix = if let Some(parent) = parent {
            validate_namespace(parent)?;
            if !self.namespace_exists(parent).await? {
                return Err(S3CasError::NamespaceNotFound(parent.clone()).into());
            }
            format!("{}/{}/", self.namespaces_root(), parent.encoded_path())
        } else {
            format!("{}/", self.namespaces_root())
        };
        let marker_suffix = format!("/{NAMESPACE_MARKER}");
        let mut out = BTreeSet::new();
        for path in self.store.list_prefix(&prefix).await? {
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

    /// Recursively list every registered namespace in the warehouse, sorted canonically.
    pub async fn list_all_namespaces(&self) -> Result<Vec<Namespace>> {
        let mut out = BTreeSet::new();
        let mut stack = self.list_namespaces(None).await?;
        while let Some(ns) = stack.pop() {
            let children = self.list_namespaces(Some(&ns)).await?;
            out.insert(ns);
            stack.extend(children);
        }
        Ok(out.into_iter().collect())
    }

    /// Drop an empty namespace using `If-Match`. Fails closed with
    /// [`S3CasError::NamespaceNotEmpty`] if any table, view, or child namespace exists.
    pub async fn drop_namespace(&self, namespace: &Namespace) -> Result<()> {
        validate_namespace(namespace)?;
        let marker_path = self.namespace_marker_path(namespace);
        let Some(marker) = self.store.get_with_etag(&marker_path).await? else {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        };
        let tables_prefix = format!("{}/{}/", self.tables_root(), namespace.encoded_path());
        if !self.store.list_prefix(&tables_prefix).await?.is_empty() {
            return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
        }
        let views_prefix = format!("{}/{}/", self.views_root(), namespace.encoded_path());
        if !self.store.list_prefix(&views_prefix).await?.is_empty() {
            return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
        }
        let ns_prefix = format!("{}/{}/", self.namespaces_root(), namespace.encoded_path());
        for path in self.store.list_prefix(&ns_prefix).await? {
            if path != marker_path {
                return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
            }
        }
        match self
            .store
            .delete_if_match(&marker_path, &marker.etag)
            .await?
        {
            ConditionalWrite::Written { .. } => Ok(()),
            ConditionalWrite::PreconditionFailed => Err(CatalogError::CommitConflict {
                resource: namespace.to_string(),
                detail: format!("expected etag {}", marker.etag),
            }
            .into()),
        }
    }

    /// Return whether a table pointer exists at `ident`.
    pub async fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        validate_ident(ident)?;
        self.store.exists(&self.table_pointer_path(ident)).await
    }

    /// Return whether a view exists at `ident`.
    pub async fn view_exists(&self, ident: &TableIdent) -> Result<bool> {
        validate_ident(ident)?;
        self.store.exists(&self.view_path(ident)).await
    }

    /// Probe both table and view namespaces and reject ambiguous collisions.
    pub async fn resolve_object(&self, ident: &TableIdent) -> Result<Option<CatalogObjectKind>> {
        validate_ident(ident)?;
        CatalogObjectKind::resolve(
            ident,
            self.table_exists(ident).await?,
            self.view_exists(ident).await?,
        )
    }

    /// Load a parsed table pointer (Iceberg or generic format) and its ETag.
    pub async fn load_table_pointer(
        &self,
        ident: &TableIdent,
    ) -> Result<(String, CatalogTablePointer)> {
        validate_ident(ident)?;
        let _ = self.load_catalog_meta().await?;
        let pointer_path = self.table_pointer_path(ident);
        let obj = self
            .store
            .get_with_etag(&pointer_path)
            .await?
            .ok_or_else(|| S3CasError::TableNotFound(ident.clone()))?;
        let pointer = parse_catalog_table_pointer(&pointer_path, &obj.bytes)?;
        Ok((obj.etag, pointer))
    }

    /// Load a format-general table entry (Iceberg or generic).
    pub async fn load_table_entry(&self, ident: &TableIdent) -> Result<CatalogTableEntry> {
        let (etag, pointer) = self.load_table_pointer(ident).await?;
        let pointer_path = self.table_pointer_path(ident);
        match pointer {
            CatalogTablePointer::Iceberg(pointer) => {
                let raw_metadata = match self.store.get(&pointer.metadata_location).await {
                    Ok(bytes) => bytes,
                    Err(err) if err.kind() == CatalogStoreErrorKind::NotFound => {
                        return Err(S3CasError::MissingMetadata {
                            table: ident.clone(),
                            metadata_location: pointer.metadata_location,
                            detail: err.message().to_owned(),
                        }
                        .into());
                    }
                    Err(err) => return Err(err),
                };
                let metadata = TableMetadata::parse(&raw_metadata).map_err(|err| {
                    S3CasError::InvalidMetadata {
                        path: pointer.metadata_location.clone(),
                        detail: err.to_string(),
                    }
                })?;
                let meta_uuid = extract_table_uuid(&metadata)?;
                if meta_uuid != pointer.table_uuid {
                    return Err(S3CasError::CorruptPointer {
                        path: pointer_path,
                        detail: format!(
                            "table UUID mismatch: pointer has {}, metadata has {meta_uuid}",
                            pointer.table_uuid
                        ),
                    }
                    .into());
                }
                Ok(CatalogTableEntry::Iceberg(LoadedTable {
                    ident: ident.clone(),
                    etag,
                    pointer,
                    metadata,
                    raw_metadata,
                }))
            }
            CatalogTablePointer::Generic(pointer) => {
                Ok(CatalogTableEntry::Generic(LoadedGenericTable {
                    ident: ident.clone(),
                    etag,
                    pointer,
                }))
            }
        }
    }

    /// Load an Iceberg table entry (fails if the identifier points to a generic table).
    pub async fn load_table(&self, ident: &TableIdent) -> Result<LoadedTable> {
        match self.load_table_entry(ident).await? {
            CatalogTableEntry::Iceberg(loaded) => Ok(loaded),
            CatalogTableEntry::Generic(generic) => Err(S3CasError::CorruptPointer {
                path: self.table_pointer_path(ident),
                detail: format!(
                    "expected iceberg table at {ident}, found '{}' table",
                    generic.pointer.format
                ),
            }
            .into()),
        }
    }

    /// Load a generic (non-Iceberg) table pointer, or `None` if absent or Iceberg.
    pub async fn load_generic_table(
        &self,
        ident: &TableIdent,
    ) -> Result<Option<LoadedGenericTable>> {
        match self.load_table_pointer(ident).await {
            Ok((etag, CatalogTablePointer::Generic(pointer))) => Ok(Some(LoadedGenericTable {
                ident: ident.clone(),
                etag,
                pointer,
            })),
            Ok((_, CatalogTablePointer::Iceberg(_))) => Ok(None),
            Err(err) if err.kind() == CatalogStoreErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// List all tables directly under `namespace`.
    pub async fn list_tables(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        validate_namespace(namespace)?;
        if !self.namespace_exists(namespace).await? {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        }
        let prefix = format!("{}/{}/", self.tables_root(), namespace.encoded_path());
        let mut tables = BTreeSet::new();
        for path in self.store.list_prefix(&prefix).await? {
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

    /// List all tables across every registered namespace in the warehouse.
    pub async fn list_all_tables(&self) -> Result<Vec<TableIdent>> {
        let mut out = Vec::new();
        for ns in self.list_all_namespaces().await? {
            out.extend(self.list_tables(&ns).await?);
        }
        Ok(out)
    }

    /// Atomically create an Iceberg table as `origin`, enforcing `goose.managed_by` ownership.
    pub async fn create_table_with_origin(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
        origin: &WriteOrigin,
    ) -> Result<CommittedTable> {
        validate_ident(ident)?;
        check_managed_table_write(&ident.to_string(), metadata, origin)?;
        if !self.namespace_exists(&ident.namespace).await? {
            return Err(S3CasError::NamespaceNotFound(ident.namespace.clone()).into());
        }
        if self.view_exists(ident).await? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        self.ensure_catalog_meta().await?;
        let table_location = extract_table_location(metadata)?;
        let table_uuid = extract_table_uuid(metadata)?;
        let metadata_bytes = metadata.to_bytes()?;
        let metadata_location = self
            .stage_metadata(&table_location, 1, &metadata_bytes)
            .await?;
        let pointer = TablePointer {
            format_version: POINTER_FORMAT_VERSION,
            format: default_iceberg_format(),
            table_uuid,
            metadata_version: 1,
            metadata_location: metadata_location.clone(),
            previous_metadata_location: None,
        };
        let pointer_path = self.table_pointer_path(ident);
        let pointer_bytes = serde_json::to_vec(&pointer)?;
        let etag = match self
            .store
            .put_if_not_exists(&pointer_path, &pointer_bytes)
            .await
        {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                let _ = self.store.delete(&metadata_location).await;
                return Err(S3CasError::TableAlreadyExists(ident.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        if self.view_exists(ident).await? {
            if matches!(
                self.store.delete_if_match(&pointer_path, &etag).await,
                Ok(ConditionalWrite::Written { .. })
            ) {
                let _ = self.store.delete(&metadata_location).await;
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

    /// Atomically create an Iceberg table as [`WriteOrigin::Adhoc`].
    pub async fn create_table(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
    ) -> Result<CommittedTable> {
        self.create_table_with_origin(ident, metadata, &WriteOrigin::Adhoc)
            .await
    }

    /// Atomically commit a new Iceberg table metadata version via `If-Match`, enforcing
    /// `goose.managed_by` on both prior and proposed metadata.
    pub async fn commit_table_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &TableMetadata,
        origin: &WriteOrigin,
    ) -> Result<CommittedTable> {
        validate_ident(ident)?;
        ensure!(!expected_etag.is_empty(), "expected ETag cannot be empty");
        let loaded = self.load_table(ident).await?;
        if loaded.etag != expected_etag {
            return Err(S3CasError::CommitConflict {
                table: ident.clone(),
                expected_etag: Some(expected_etag.to_owned()),
            }
            .into());
        }
        check_managed_table_write(&ident.to_string(), &loaded.metadata, origin)?;
        check_managed_table_write(&ident.to_string(), next, origin)?;

        let next_uuid = extract_table_uuid(next)?;
        ensure!(
            next_uuid == loaded.pointer.table_uuid,
            "table UUID mismatch during commit"
        );
        let table_location = extract_table_location(next)?;
        let next_version = loaded
            .pointer
            .metadata_version
            .checked_add(1)
            .context("metadata version overflow")?;
        let metadata_bytes = next.to_bytes()?;
        let metadata_location = self
            .stage_metadata(&table_location, next_version, &metadata_bytes)
            .await?;
        let next_pointer = TablePointer {
            format_version: POINTER_FORMAT_VERSION,
            format: default_iceberg_format(),
            table_uuid: next_uuid,
            metadata_version: next_version,
            metadata_location: metadata_location.clone(),
            previous_metadata_location: Some(loaded.pointer.metadata_location),
        };
        let pointer_path = self.table_pointer_path(ident);
        let pointer_bytes = serde_json::to_vec(&next_pointer)?;
        match self
            .store
            .put_if_match(&pointer_path, expected_etag, &pointer_bytes)
            .await
        {
            Ok(ConditionalWrite::Written { etag }) => Ok(CommittedTable {
                ident: ident.clone(),
                etag,
                pointer: next_pointer,
                metadata: next.clone(),
            }),
            Ok(ConditionalWrite::PreconditionFailed) => {
                let _ = self.store.delete(&metadata_location).await;
                Err(S3CasError::CommitConflict {
                    table: ident.clone(),
                    expected_etag: Some(expected_etag.to_owned()),
                }
                .into())
            }
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// Atomically commit a new Iceberg table metadata version as [`WriteOrigin::Adhoc`].
    pub async fn commit_table(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &TableMetadata,
    ) -> Result<CommittedTable> {
        self.commit_table_with_origin(ident, expected_etag, next, &WriteOrigin::Adhoc)
            .await
    }

    /// Atomically create a generic (non-Iceberg) table pointer using `If-None-Match: *`.
    pub async fn create_generic_table_with_origin(
        &self,
        ident: &TableIdent,
        pointer: &GenericTablePointer,
        origin: &WriteOrigin,
    ) -> Result<LoadedGenericTable> {
        validate_ident(ident)?;
        let pointer = pointer.normalized()?;
        check_managed_write(&ident.to_string(), &pointer.properties, origin)?;
        if !self.namespace_exists(&ident.namespace).await? {
            return Err(S3CasError::NamespaceNotFound(ident.namespace.clone()).into());
        }
        if self.view_exists(ident).await? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        self.ensure_catalog_meta().await?;
        let pointer_path = self.table_pointer_path(ident);
        let bytes = serde_json::to_vec(&pointer)?;
        let etag = match self.store.put_if_not_exists(&pointer_path, &bytes).await {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::TableAlreadyExists(ident.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        if self.view_exists(ident).await? {
            let _ = self.store.delete_if_match(&pointer_path, &etag).await;
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        Ok(LoadedGenericTable {
            ident: ident.clone(),
            etag,
            pointer,
        })
    }

    /// Atomically update properties of a generic table pointer via `If-Match`.
    pub async fn update_generic_table_properties_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: Option<&str>,
        updates: BTreeMap<String, String>,
        removals: &[String],
        origin: &WriteOrigin,
    ) -> Result<GenericTablePropertiesUpdate> {
        validate_ident(ident)?;
        for key in removals {
            ensure!(
                !updates.contains_key(key),
                "table property '{key}' cannot appear in both updates and removals"
            );
        }
        let Some(loaded) = self.load_generic_table(ident).await? else {
            return Err(S3CasError::TableNotFound(ident.clone()).into());
        };
        if let Some(expected) = expected_etag
            && loaded.etag != expected
        {
            return Err(S3CasError::CommitConflict {
                table: ident.clone(),
                expected_etag: Some(expected.to_owned()),
            }
            .into());
        }
        check_managed_write(&ident.to_string(), &loaded.pointer.properties, origin)?;
        let mut next = loaded.pointer.clone();
        let mut updated = Vec::new();
        let mut removed = Vec::new();
        let mut missing = Vec::new();
        for key in removals {
            if next.properties.remove(key).is_some() {
                removed.push(key.clone());
            } else {
                missing.push(key.clone());
            }
        }
        for (key, value) in updates {
            next.properties.insert(key.clone(), value);
            updated.push(key);
        }
        check_managed_write(&ident.to_string(), &next.properties, origin)?;
        let pointer_path = self.table_pointer_path(ident);
        let bytes = serde_json::to_vec(&next)?;
        let etag = match self
            .store
            .put_if_match(&pointer_path, &loaded.etag, &bytes)
            .await
        {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::CommitConflict {
                    table: ident.clone(),
                    expected_etag: Some(loaded.etag),
                }
                .into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        let properties = next.properties.clone();
        Ok(GenericTablePropertiesUpdate {
            table: LoadedGenericTable {
                ident: ident.clone(),
                etag: etag.clone(),
                pointer: next,
            },
            etag,
            updated,
            removed,
            missing,
            properties,
        })
    }

    /// Drop a table (Iceberg or generic) with ownership fencing and optional data purge.
    pub async fn drop_table_with_origin(
        &self,
        ident: &TableIdent,
        purge: bool,
        origin: &WriteOrigin,
    ) -> Result<()> {
        validate_ident(ident)?;
        let pointer_path = self.table_pointer_path(ident);
        let obj = self
            .store
            .get_with_etag(&pointer_path)
            .await?
            .ok_or_else(|| S3CasError::TableNotFound(ident.clone()))?;
        let pointer = parse_catalog_table_pointer(&pointer_path, &obj.bytes)?;
        let purge_target = match pointer {
            CatalogTablePointer::Iceberg(ptr) => {
                let raw_metadata = self.store.get(&ptr.metadata_location).await?;
                let metadata = TableMetadata::parse(&raw_metadata)?;
                check_managed_table_write(&ident.to_string(), &metadata, origin)?;
                if purge {
                    let loc = extract_table_location(&metadata)?;
                    self.validate_purge_location(&loc)?;
                    Some((loc, false))
                } else {
                    None
                }
            }
            CatalogTablePointer::Generic(ptr) => {
                check_managed_write(&ident.to_string(), &ptr.properties, origin)?;
                if purge {
                    let loc = normalize_table_location(&ptr.location)?;
                    self.validate_purge_location(&loc)?;
                    Some((loc, true))
                } else {
                    None
                }
            }
        };
        match self.store.delete_if_match(&pointer_path, &obj.etag).await {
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
        if let Some((table_location, include_exact)) = purge_target {
            if include_exact {
                let _ = self.store.delete(&table_location).await;
            }
            let prefix = format!("{table_location}/");
            let to_delete = self.store.list_prefix(&prefix).await?;
            if !to_delete.is_empty() {
                let _ = self.store.delete_many(&to_delete).await;
            }
        }
        Ok(())
    }

    /// Drop a table as [`WriteOrigin::Adhoc`].
    pub async fn drop_table(&self, ident: &TableIdent, purge: bool) -> Result<()> {
        self.drop_table_with_origin(ident, purge, &WriteOrigin::Adhoc)
            .await
    }

    /// Rename an Iceberg table pointer atomically with ownership fencing and view-collision
    /// rollback.
    pub async fn rename_table_with_origin(
        &self,
        from: &TableIdent,
        to: &TableIdent,
        origin: &WriteOrigin,
    ) -> Result<LoadedTable> {
        validate_ident(from)?;
        validate_ident(to)?;
        if from == to {
            let src = self.load_table(from).await?;
            check_managed_table_write(&from.to_string(), &src.metadata, origin)?;
            return Ok(src);
        }
        if !self.namespace_exists(&to.namespace).await? {
            return Err(S3CasError::NamespaceNotFound(to.namespace.clone()).into());
        }
        if self.view_exists(to).await? {
            return Err(CatalogError::AlreadyExists(to.to_string()).into());
        }
        let from_path = self.table_pointer_path(from);
        let to_path = self.table_pointer_path(to);
        let src = self.load_table(from).await?;
        check_managed_table_write(&from.to_string(), &src.metadata, origin)?;
        let pointer_bytes = serde_json::to_vec(&src.pointer)?;
        let dst_etag = match self.store.put_if_not_exists(&to_path, &pointer_bytes).await {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(S3CasError::TableAlreadyExists(to.clone()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        if self.view_exists(to).await? {
            let _ = self.store.delete_if_match(&to_path, &dst_etag).await;
            return Err(CatalogError::AlreadyExists(to.to_string()).into());
        }
        match self.store.delete_if_match(&from_path, &src.etag).await {
            Ok(ConditionalWrite::Written { .. }) => Ok(LoadedTable {
                ident: to.clone(),
                etag: dst_etag,
                pointer: src.pointer,
                metadata: src.metadata,
                raw_metadata: src.raw_metadata,
            }),
            Ok(ConditionalWrite::PreconditionFailed) => {
                let _ = self.store.delete_if_match(&to_path, &dst_etag).await;
                Err(S3CasError::CommitConflict {
                    table: from.clone(),
                    expected_etag: Some(src.etag),
                }
                .into())
            }
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// Rename an Iceberg table as [`WriteOrigin::Adhoc`].
    pub async fn rename_table(&self, from: &TableIdent, to: &TableIdent) -> Result<LoadedTable> {
        self.rename_table_with_origin(from, to, &WriteOrigin::Adhoc)
            .await
    }

    /// Atomically create an Iceberg View v1 entry as `origin`.
    pub async fn create_view_with_origin(
        &self,
        ident: &TableIdent,
        request: CreateViewRequest,
        origin: &WriteOrigin,
    ) -> Result<LoadedView> {
        validate_ident(ident)?;
        check_managed_write(&ident.to_string(), &request.properties, origin)?;
        if !self.namespace_exists(&ident.namespace).await? {
            return Err(S3CasError::NamespaceNotFound(ident.namespace.clone()).into());
        }
        if self.table_exists(ident).await? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        self.ensure_catalog_meta().await?;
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
        let etag = match self.store.put_if_not_exists(&path, &bytes).await {
            Ok(ConditionalWrite::Written { etag }) => etag,
            Ok(ConditionalWrite::PreconditionFailed) => {
                return Err(CatalogError::AlreadyExists(ident.to_string()).into());
            }
            Err(err) => return Err(err.context(DurabilityUncertain)),
        };
        if self.table_exists(ident).await? {
            let _ = self.store.delete_if_match(&path, &etag).await;
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: Some(etag),
            metadata_location: Some(path),
        })
    }

    /// Atomically create a view as [`WriteOrigin::Adhoc`].
    pub async fn create_view(
        &self,
        ident: &TableIdent,
        request: CreateViewRequest,
    ) -> Result<LoadedView> {
        self.create_view_with_origin(ident, request, &WriteOrigin::Adhoc)
            .await
    }

    /// Load an Iceberg View v1 entry together with its current ETag.
    pub async fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        validate_ident(ident)?;
        let path = self.view_path(ident);
        let obj = self
            .store
            .get_with_etag(&path)
            .await?
            .ok_or_else(|| CatalogError::NotFound(ident.to_string()))?;
        let metadata = ViewMetadata::parse(&obj.bytes)?;
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: Some(obj.etag),
            metadata_location: Some(path),
        })
    }

    /// Atomically replace an Iceberg View v1 entry using `If-Match` and ownership fencing.
    pub async fn replace_view_with_origin(
        &self,
        ident: &TableIdent,
        request: ReplaceViewRequest,
        origin: &WriteOrigin,
    ) -> Result<LoadedView> {
        validate_ident(ident)?;
        let loaded = self.load_view(ident).await?;
        check_managed_write(&ident.to_string(), &loaded.metadata.properties, origin)?;
        if let Some(props) = &request.properties {
            check_managed_write(&ident.to_string(), props, origin)?;
        }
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
        match self.store.put_if_match(&path, &expected_etag, &bytes).await {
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

    /// Atomically replace a view as [`WriteOrigin::Adhoc`].
    pub async fn replace_view(
        &self,
        ident: &TableIdent,
        request: ReplaceViewRequest,
    ) -> Result<LoadedView> {
        self.replace_view_with_origin(ident, request, &WriteOrigin::Adhoc)
            .await
    }

    /// Drop a view with ownership fencing and optional `If-Match` version check.
    pub async fn drop_view_if_match_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: Option<&str>,
        origin: &WriteOrigin,
    ) -> Result<()> {
        let loaded = self.load_view(ident).await?;
        loaded.check_drop(origin, expected_etag)?;
        let tag = loaded.etag.as_deref().context("loaded view missing ETag")?;
        match self
            .store
            .delete_if_match(&self.view_path(ident), tag)
            .await
        {
            Ok(ConditionalWrite::Written { .. }) => Ok(()),
            Ok(ConditionalWrite::PreconditionFailed) => Err(CatalogError::CommitConflict {
                resource: ident.to_string(),
                detail: format!("expected etag {tag}"),
            }
            .into()),
            Err(err) => Err(err.context(DurabilityUncertain)),
        }
    }

    /// Drop a view as [`WriteOrigin::Adhoc`].
    pub async fn drop_view(&self, ident: &TableIdent) -> Result<()> {
        self.drop_view_if_match_with_origin(ident, None, &WriteOrigin::Adhoc)
            .await
    }

    /// List all views directly under `namespace`.
    pub async fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        validate_namespace(namespace)?;
        if !self.namespace_exists(namespace).await? {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        }
        let prefix = format!("{}/{}/", self.views_root(), namespace.encoded_path());
        let mut views = BTreeSet::new();
        for path in self.store.list_prefix(&prefix).await? {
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

    /// List all views across every registered namespace in the warehouse.
    pub async fn list_all_views(&self) -> Result<Vec<TableIdent>> {
        let mut out = Vec::new();
        for ns in self.list_all_namespaces().await? {
            out.extend(self.list_views(&ns).await?);
        }
        Ok(out)
    }

    async fn stage_metadata(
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
            .put_if_not_exists(&metadata_location, metadata_bytes)
            .await?
        {
            ConditionalWrite::Written { .. } => Ok(metadata_location),
            ConditionalWrite::PreconditionFailed => {
                bail!("immutable metadata file already exists: {metadata_location}")
            }
        }
    }

    fn validate_purge_location(&self, table_location: &str) -> Result<()> {
        let catalog_root = self.catalog_root();
        ensure!(
            table_location != self.warehouse
                && table_location != catalog_root
                && !catalog_root.starts_with(&format!("{table_location}/"))
                && !table_location.starts_with(&format!("{catalog_root}/")),
            "refusing to purge table location overlapping catalog metadata"
        );
        Ok(())
    }

    fn catalog_root(&self) -> String {
        format!("{}/{CATALOG_DIR}", self.warehouse)
    }

    fn catalog_meta_path(&self) -> String {
        format!("{}/{CATALOG_META_FILE}", self.catalog_root())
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
