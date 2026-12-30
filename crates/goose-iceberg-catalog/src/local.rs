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

// Adapted from GooseFlow (Copyright 2026 GooseFlow Developers, Apache-2.0).
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs::File;
use std::fs::{self};
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewMetadata;
use goose_iceberg_spec::location::duckdb_location;
use goose_iceberg_spec::location::local_path;
use uuid::Uuid;

use super::Catalog;
use super::CatalogError;
use super::CatalogMeta;
use super::CatalogTableEntry;
use super::CatalogTablePointer;
use super::CommitOptions;
use super::Conflict;
use super::CreateViewRequest;
use super::DurabilityUncertain;
use super::GenericTablePointer;
use super::GenericTablePropertiesUpdate;
use super::LoadedGenericTable;
use super::LoadedNamespace;
use super::LoadedTable;
use super::LoadedView;
use super::Namespace;
use super::NamespacePropertiesUpdate;
use super::ObjectIO;
use super::ReplaceViewRequest;
use super::S3CasError;
use super::TableIdent;
use super::TablePointer;
use super::ViewCatalog;
use super::WriteOrigin;
use super::check_managed_write;
use super::default_iceberg_format;
use super::s3_cas::CATALOG_DIR;
use super::s3_cas::CATALOG_META_FILE;
use super::s3_cas::NAMESPACE_FORMAT_VERSION;
use super::s3_cas::NAMESPACE_MARKER;
use super::s3_cas::NamespaceRecord;
use super::s3_cas::POINTER_FORMAT_VERSION;
use super::s3_cas::decode_segment;
use super::s3_cas::encode_segment;
use super::s3_cas::extract_table_uuid;
use super::s3_cas::normalize_table_location;
use super::s3_cas::parse_catalog_meta;
use super::s3_cas::parse_catalog_table_pointer;
use super::s3_cas::parse_generic_table_pointer;
use super::s3_cas::parse_namespace_record;
use super::s3_cas::validate_ident;
use super::s3_cas::validate_namespace;
use crate::error::Context;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;

pub struct LocalCatalog {
    root: PathBuf,
    uri: String,
    #[cfg(test)]
    fault: Option<(&'static str, &'static str)>,
}
impl LocalCatalog {
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        // Resolve existing prefixes before handling "..". A target may
        // not exist yet, including under a symlinked warehouse.
        let mut root = PathBuf::new();
        for part in std::path::absolute(path)?.components() {
            match part {
                std::path::Component::ParentDir => {
                    root.pop();
                }
                std::path::Component::CurDir => {}
                _ => {
                    root.push(part);
                    match root.symlink_metadata() {
                        Ok(_) => root = root.canonicalize()?,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        let path = root.to_str().context("non-UTF8 table location")?;
        let uri = duckdb_location(path)?;
        Ok(Self {
            root,
            uri,
            #[cfg(test)]
            fault: None,
        })
    }
    fn metadata(&self) -> PathBuf {
        self.root.join("metadata")
    }
    // Object identity is lexical in the spec. Reject even in-table links,
    // including dangling ones, but allow a not-yet-staged suffix.
    fn object_path(location: &str) -> Result<PathBuf> {
        let path = PathBuf::from(local_path(location)?);
        let mut prefix = PathBuf::new();
        for part in path.components() {
            prefix.push(part);
            match prefix.symlink_metadata() {
                Ok(meta) => ensure!(!meta.is_symlink(), "symlink in object path {location}"),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(path)
    }
    fn hint(&self) -> Result<Option<u64>> {
        use std::io::Read;
        match File::open(self.metadata().join("version-hint.text")) {
            Ok(file) => {
                let mut s = String::new();
                file.take(65).read_to_string(&mut s)?;
                ensure!(s.len() <= 64, "oversized version hint");
                let v = s.trim().parse::<u64>()?;
                ensure!(v > 0, "invalid version");
                Ok(Some(v))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // Only canonical numbered files are commits. NamedTempFile staging names
    // are invisible even if a process dies after syncing their contents.
    fn published_version(&self) -> Result<Option<u64>> {
        let hint = self.hint()?;
        let mut latest = None;
        for item in fs::read_dir(self.metadata())? {
            let item = item?;
            let name = item.file_name();
            let Some(digits) = name
                .to_str()
                .and_then(|n| n.strip_prefix('v'))
                .and_then(|n| n.strip_suffix(".metadata.json"))
                .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            else {
                continue;
            };
            let version = digits.parse::<u64>()?;
            ensure!(
                version > 0 && digits == version.to_string() && item.file_type()?.is_file(),
                "invalid numbered metadata file"
            );
            latest = latest.max(Some(version));
        }
        ensure!(hint <= latest, "version hint ahead of published metadata");
        Ok(latest)
    }

    fn ensure_dir(&self, dir: &Path) -> Result<()> {
        ensure!(dir.starts_with(&self.root), "directory outside table");
        let mut missing = Vec::new();
        for child in dir.ancestors() {
            if child.try_exists()? {
                break;
            }
            missing.push(child);
        }
        fs::create_dir_all(dir)?;
        for child in missing {
            self.checkpoint(child, "parent-sync")?;
            File::open(child.parent().context("missing parent")?)?.sync_all()?;
        }
        Ok(())
    }

    fn checkpoint(&self, _path: &Path, _stage: &str) -> Result<()> {
        #[cfg(test)]
        if let Some((file, stage)) = self.fault {
            ensure!(
                !_path.ends_with(file) || stage != _stage,
                "injected failure at {stage}"
            );
        }
        Ok(())
    }

    fn install(&self, path: &Path, bytes: &[u8], replace: bool) -> Result<()> {
        let dir = path.parent().context("missing parent")?;
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        temp.write_all(bytes)?;
        self.checkpoint(path, "file-sync")?;
        temp.as_file().sync_all()?;
        self.checkpoint(path, "rename")?;
        if replace {
            temp.persist(path)?;
        } else {
            temp.persist_noclobber(path)?;
        }
        Ok(())
    }

    fn sync_directory(&self, path: &Path) -> Result<()> {
        let dir = path.parent().context("missing parent")?;
        self.checkpoint(path, "dir-sync")?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    fn catalog_root(&self) -> PathBuf {
        self.root.join(CATALOG_DIR)
    }

    fn catalog_meta_path(&self) -> PathBuf {
        self.catalog_root().join(CATALOG_META_FILE)
    }

    fn namespaces_root(&self) -> PathBuf {
        self.catalog_root().join("namespaces")
    }

    fn namespace_dir(&self, namespace: &Namespace) -> PathBuf {
        let mut dir = self.namespaces_root();
        for level in namespace.levels() {
            dir.push(encode_segment(level));
        }
        dir
    }

    fn namespace_marker_path(&self, namespace: &Namespace) -> PathBuf {
        self.namespace_dir(namespace).join(NAMESPACE_MARKER)
    }

    fn tables_root(&self) -> PathBuf {
        self.catalog_root().join("tables")
    }

    fn table_dir_for_namespace(&self, namespace: &Namespace) -> PathBuf {
        let mut dir = self.tables_root();
        for level in namespace.levels() {
            dir.push(encode_segment(level));
        }
        dir
    }

    fn table_pointer_path(&self, ident: &TableIdent) -> PathBuf {
        self.table_dir_for_namespace(&ident.namespace)
            .join(format!("{}.json", encode_segment(&ident.name)))
    }

    fn views_root(&self) -> PathBuf {
        self.catalog_root().join("views")
    }

    fn view_dir_for_namespace(&self, namespace: &Namespace) -> PathBuf {
        let mut dir = self.views_root();
        for level in namespace.levels() {
            dir.push(encode_segment(level));
        }
        dir
    }

    fn view_file_path(&self, ident: &TableIdent) -> PathBuf {
        self.view_dir_for_namespace(&ident.namespace)
            .join(format!("{}.json", encode_segment(&ident.name)))
    }

    fn default_table_path(&self, ident: &TableIdent) -> PathBuf {
        let mut dir = self.root.clone();
        for level in ident.namespace.levels() {
            dir.push(encode_segment(level));
        }
        dir.push(encode_segment(&ident.name));
        dir
    }

    fn lock_views(&self) -> Result<File> {
        let dir = self.views_root();
        self.ensure_dir(&dir)?;
        let lock = File::options()
            .create(true)
            .append(true)
            .open(dir.join(".view.lock"))?;
        lock.lock()?;
        Ok(lock)
    }

    fn lock_catalog(&self) -> Result<File> {
        let dir = self.catalog_root();
        self.ensure_dir(&dir)?;
        let lock = File::options()
            .create(true)
            .append(true)
            .open(dir.join(".catalog.lock"))?;
        lock.lock()?;
        Ok(lock)
    }

    /// Load and validate `<warehouse>/_catalog/catalog_meta.json` if present on disk.
    pub fn load_catalog_meta(&self) -> Result<Option<CatalogMeta>> {
        let path = self.catalog_meta_path();
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(parse_catalog_meta(&path.to_string_lossy(), &bytes)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Ensure `<warehouse>/_catalog/catalog_meta.json`
    /// (`{"engine": "goose-cas-catalog", "format_version": 1}`) exists and carries a
    /// supported `format_version`, using atomic no-clobber file creation on the local
    /// filesystem.
    pub fn ensure_catalog_meta(&self) -> Result<CatalogMeta> {
        if let Some(existing) = self.load_catalog_meta()? {
            return Ok(existing);
        }
        let dir = self.catalog_root();
        self.ensure_dir(&dir)?;
        let path = self.catalog_meta_path();
        let meta = CatalogMeta::default();
        let bytes = serde_json::to_vec(&meta)?;
        match self.install(&path, &bytes, false) {
            Ok(()) => {
                self.sync_directory(&path).context(DurabilityUncertain)?;
                Ok(meta)
            }
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                self.load_catalog_meta()?.ok_or_else(|| {
                    S3CasError::Operation("catalog_meta.json disappeared after conflict".into())
                        .into()
                })
            }
            Err(err) => Err(err),
        }
    }

    fn check_catalog_meta_if_present(&self) -> Result<()> {
        let _ = self.load_catalog_meta()?;
        Ok(())
    }

    fn table_exists_for_ident(&self, ident: &TableIdent) -> Result<bool> {
        let mut pointer = self.root.join("_catalog").join("tables");
        for level in ident.namespace.levels() {
            pointer.push(encode_segment(level));
        }
        pointer.push(format!("{}.json", encode_segment(&ident.name)));
        if pointer.try_exists()? {
            return Ok(true);
        }

        let encoded_meta = self.default_table_path(ident).join("metadata");
        if Self::has_published_table_metadata(&encoded_meta)? {
            return Ok(true);
        }

        let raw_safe = ident
            .namespace
            .levels()
            .iter()
            .all(|level| is_safe_raw_component(level))
            && is_safe_raw_component(&ident.name);
        if !raw_safe {
            return Ok(false);
        }

        let mut raw_dir = self.root.clone();
        for level in ident.namespace.levels() {
            raw_dir.push(level);
        }
        raw_dir.push(&ident.name);
        let raw_meta = raw_dir.join("metadata");
        Ok(raw_meta != encoded_meta && Self::has_published_table_metadata(&raw_meta)?)
    }

    fn has_published_table_metadata(metadata_dir: &Path) -> Result<bool> {
        if !metadata_dir.is_dir() {
            return Ok(false);
        }
        for entry in fs::read_dir(metadata_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|n| n.ends_with(".metadata.json") || n == "version-hint.text")
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn lock_and_check_colliding_view_in_warehouse(&self) -> Result<Vec<File>> {
        let mut locks = Vec::new();
        for ancestor in self.root.ancestors().skip(1) {
            let views_root = ancestor.join("_catalog").join("views");
            if !views_root.is_dir() {
                continue;
            }
            let Ok(relative) = self.root.strip_prefix(ancestor) else {
                continue;
            };
            let parts: Vec<String> = relative
                .components()
                .filter_map(|c| match c {
                    std::path::Component::Normal(s) => s.to_str().map(str::to_owned),
                    _ => None,
                })
                .collect();
            if parts.len() < 2 {
                continue;
            }
            let lock = File::options()
                .create(true)
                .append(true)
                .open(views_root.join(".view.lock"))?;
            lock.lock()?;
            locks.push(lock);

            let (ns_parts, name_part) = (&parts[..parts.len() - 1], &parts[parts.len() - 1]);

            let mut as_encoded = views_root.clone();
            for part in ns_parts {
                as_encoded.push(part);
            }
            as_encoded.push(format!("{name_part}.json"));
            if as_encoded.try_exists()? {
                let decoded_ns: Vec<String> = ns_parts
                    .iter()
                    .map(|p| decode_segment(p, &as_encoded.to_string_lossy()))
                    .collect::<Result<_>>()?;
                let decoded_name = decode_segment(name_part, &as_encoded.to_string_lossy())?;
                return Err(CatalogError::AlreadyExists(format!(
                    "{}.{}",
                    decoded_ns.join("."),
                    decoded_name
                ))
                .into());
            }

            let mut re_encoded = views_root;
            for part in ns_parts {
                re_encoded.push(encode_segment(part));
            }
            re_encoded.push(format!("{}.json", encode_segment(name_part)));
            if re_encoded != as_encoded && re_encoded.try_exists()? {
                return Err(CatalogError::AlreadyExists(format!(
                    "{}.{}",
                    ns_parts.join("."),
                    name_part
                ))
                .into());
            }
        }
        Ok(locks)
    }

    /// Open a table-scoped [`LocalCatalog`] for `ident` under this warehouse root.
    pub fn table_catalog(&self, ident: &TableIdent) -> Result<Self> {
        validate_ident(ident)?;
        Self::new(self.default_table_path(ident))
    }

    /// Compute a unique default local `file:///` location for a new table under this warehouse
    /// root.
    pub fn default_table_location(&self, ident: &TableIdent) -> Result<String> {
        validate_ident(ident)?;
        let mut dir = self.root.clone();
        for level in ident.namespace.levels() {
            dir.push(encode_segment(level));
        }
        dir.push(format!(
            "{}-{}",
            encode_segment(&ident.name),
            Uuid::new_v4()
        ));
        let text = dir.to_str().context("non-UTF8 table location")?;
        Ok(duckdb_location(text)?)
    }

    /// Atomically create a namespace marker under `<warehouse>/_catalog/namespaces/`.
    ///
    /// For nested namespaces, the immediate parent namespace must already exist.
    pub fn create_namespace(
        &self,
        namespace: &Namespace,
        properties: BTreeMap<String, String>,
    ) -> Result<LoadedNamespace> {
        validate_namespace(namespace)?;
        let _lock = self.lock_catalog()?;
        if let Some(parent) = namespace.parent()
            && !self.namespace_exists(&parent)?
        {
            return Err(S3CasError::NamespaceNotFound(parent).into());
        }
        self.ensure_catalog_meta()?;
        let path = self.namespace_marker_path(namespace);
        let parent_dir = path
            .parent()
            .context("missing namespace parent directory")?;
        self.ensure_dir(parent_dir)?;
        let record = NamespaceRecord {
            format_version: NAMESPACE_FORMAT_VERSION,
            namespace: namespace.levels().to_vec(),
            properties: properties.clone(),
        };
        let bytes = serde_json::to_vec(&record)?;
        match self.install(&path, &bytes, false) {
            Ok(()) => {}
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                return Err(S3CasError::NamespaceAlreadyExists(namespace.clone()).into());
            }
            Err(err) => return Err(err),
        }
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(LoadedNamespace {
            namespace: namespace.clone(),
            properties,
            etag: local_pointer_etag(&bytes),
        })
    }

    /// Return whether `namespace` has an explicit marker under `<warehouse>/_catalog/namespaces/`.
    pub fn namespace_exists(&self, namespace: &Namespace) -> Result<bool> {
        validate_namespace(namespace)?;
        Ok(self.namespace_marker_path(namespace).try_exists()?)
    }

    /// Load namespace properties and current ETag from `<warehouse>/_catalog/namespaces/`.
    pub fn load_namespace(&self, namespace: &Namespace) -> Result<LoadedNamespace> {
        validate_namespace(namespace)?;
        self.check_catalog_meta_if_present()?;
        let path = self.namespace_marker_path(namespace);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
            }
            Err(e) => return Err(e.into()),
        };
        let record = parse_namespace_record(&path.to_string_lossy(), namespace, &bytes)?;
        Ok(LoadedNamespace {
            namespace: namespace.clone(),
            properties: record.properties,
            etag: local_pointer_etag(&bytes),
        })
    }

    /// Load namespace properties.
    pub fn load_namespace_properties(
        &self,
        namespace: &Namespace,
    ) -> Result<BTreeMap<String, String>> {
        Ok(self.load_namespace(namespace)?.properties)
    }

    /// Atomically update namespace properties under the catalog lock.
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
        let _lock = self.lock_catalog()?;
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

        let path = self.namespace_marker_path(namespace);
        let record = NamespaceRecord {
            format_version: NAMESPACE_FORMAT_VERSION,
            namespace: namespace.levels().to_vec(),
            properties: next_props.clone(),
        };
        let bytes = serde_json::to_vec(&record)?;
        self.install(&path, &bytes, true)?;
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(NamespacePropertiesUpdate {
            etag: local_pointer_etag(&bytes),
            updated,
            removed,
            missing,
            properties: next_props,
        })
    }

    /// List direct child namespaces under `parent`, or top-level namespaces when `parent` is
    /// `None`.
    pub fn list_namespaces(&self, parent: Option<&Namespace>) -> Result<Vec<Namespace>> {
        self.check_catalog_meta_if_present()?;
        let dir = if let Some(parent) = parent {
            validate_namespace(parent)?;
            if !self.namespace_exists(parent)? {
                return Err(S3CasError::NamespaceNotFound(parent.clone()).into());
            }
            self.namespace_dir(parent)
        } else {
            self.namespaces_root()
        };
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = BTreeSet::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            if !entry.path().join(NAMESPACE_MARKER).is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(encoded) = name.to_str() else {
                continue;
            };
            let decoded = decode_segment(encoded, &entry.path().to_string_lossy())?;
            let mut levels = parent.map_or_else(Vec::new, |p| p.levels().to_vec());
            levels.push(decoded);
            out.insert(Namespace::new(levels)?);
        }
        Ok(out.into_iter().collect())
    }

    /// Drop an empty namespace marker. Fails closed with [`S3CasError::NamespaceNotEmpty`] if
    /// any table, view, or child namespace exists under it.
    pub fn drop_namespace(&self, namespace: &Namespace) -> Result<()> {
        validate_namespace(namespace)?;
        let _cat_lock = self.lock_catalog()?;
        let marker_path = self.namespace_marker_path(namespace);
        if !marker_path.try_exists()? {
            return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
        }
        if !self.list_tables(namespace)?.is_empty()
            || !self.list_views(namespace)?.is_empty()
            || self.has_directory_table_in_namespace(namespace)?
        {
            return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
        }
        if !self.list_namespaces(Some(namespace))?.is_empty() {
            return Err(S3CasError::NamespaceNotEmpty(namespace.clone()).into());
        }
        match fs::remove_file(&marker_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(S3CasError::NamespaceNotFound(namespace.clone()).into());
            }
            Err(e) => return Err(e.into()),
        }
        self.sync_directory(&marker_path)
            .context(DurabilityUncertain)?;
        Ok(())
    }

    fn has_directory_table_in_namespace(&self, namespace: &Namespace) -> Result<bool> {
        let mut encoded_ns_dir = self.root.clone();
        for level in namespace.levels() {
            encoded_ns_dir.push(encode_segment(level));
        }
        let entries = match fs::read_dir(&encoded_ns_dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && Self::has_published_table_metadata(&entry.path().join("metadata"))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Return whether a table (pointer-backed or local directory-backed) exists at `ident`.
    pub fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        validate_ident(ident)?;
        self.table_exists_for_ident(ident)
    }

    /// List all pointer-registered tables under `<warehouse>/_catalog/tables/<namespace>/`.
    pub fn list_tables(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        validate_namespace(namespace)?;
        self.check_catalog_meta_if_present()?;
        let pointer_dir = self.table_dir_for_namespace(namespace);
        let entries = match fs::read_dir(&pointer_dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut tables = BTreeSet::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(encoded_name) = name.to_str().and_then(|n| n.strip_suffix(".json")) else {
                continue;
            };
            let decoded = decode_segment(encoded_name, &entry.path().to_string_lossy())?;
            tables.insert(TableIdent::new(namespace.clone(), decoded)?);
        }
        Ok(tables.into_iter().collect())
    }

    /// Load a parsed pointer from `<warehouse>/_catalog/tables/<ns>/<table>.json` together with
    /// its current ETag.
    pub fn load_table_pointer(&self, ident: &TableIdent) -> Result<(String, CatalogTablePointer)> {
        validate_ident(ident)?;
        self.check_catalog_meta_if_present()?;
        let path = self.table_pointer_path(ident);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(S3CasError::TableNotFound(ident.clone()).into());
            }
            Err(e) => return Err(e.into()),
        };
        let pointer = parse_catalog_table_pointer(&path.to_string_lossy(), &bytes)?;
        Ok((local_pointer_etag(&bytes), pointer))
    }

    /// Load a format-general catalog table entry (supporting `_catalog/tables/` Iceberg and
    /// generic pointers as well as directory-backed local Iceberg tables).
    pub fn load_table_entry(&self, ident: &TableIdent) -> Result<CatalogTableEntry> {
        validate_ident(ident)?;
        self.check_catalog_meta_if_present()?;
        let pointer_path = self.table_pointer_path(ident);
        match fs::read(&pointer_path) {
            Ok(bytes) => {
                let etag = local_pointer_etag(&bytes);
                let path_str = pointer_path.to_string_lossy();
                match parse_catalog_table_pointer(&path_str, &bytes)? {
                    CatalogTablePointer::Iceberg(pointer) => {
                        let raw_metadata = self.get(&pointer.metadata_location)?;
                        let metadata = TableMetadata::parse(&raw_metadata)?;
                        let metadata_uuid = extract_table_uuid(&metadata)?;
                        if metadata_uuid != pointer.table_uuid {
                            return Err(S3CasError::CorruptPointer {
                                path: path_str.into_owned(),
                                detail: format!(
                                    "table-uuid mismatch: pointer has {}, metadata has {}",
                                    pointer.table_uuid, metadata_uuid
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
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let tbl_cat = self.table_catalog(ident)?;
                if let Some((ver_str, raw_metadata)) = tbl_cat.load()? {
                    let metadata = TableMetadata::parse(&raw_metadata)?;
                    let table_uuid = extract_table_uuid(&metadata)?;
                    let metadata_version = ver_str.parse::<u64>()?;
                    let metadata_location =
                        format!("{}/metadata/v{ver_str}.metadata.json", tbl_cat.location());
                    let pointer = TablePointer {
                        format_version: POINTER_FORMAT_VERSION,
                        format: default_iceberg_format(),
                        table_uuid,
                        metadata_version,
                        metadata_location,
                        previous_metadata_location: None,
                    };
                    Ok(CatalogTableEntry::Iceberg(LoadedTable {
                        ident: ident.clone(),
                        etag: ver_str,
                        pointer,
                        metadata,
                        raw_metadata,
                    }))
                } else {
                    Err(S3CasError::TableNotFound(ident.clone()).into())
                }
            }
            Err(e) => Err(e.into()),
        }
    }

    /// List and load all table entries directly under `namespace`, sorted by [`TableIdent`].
    pub fn list_table_entries(&self, namespace: &Namespace) -> Result<Vec<CatalogTableEntry>> {
        self.check_catalog_meta_if_present()?;
        let idents = self.list_tables(namespace)?;
        let mut entries = Vec::with_capacity(idents.len());
        for ident in idents {
            match self.load_table_entry(&ident) {
                Ok(entry) => entries.push(entry),
                Err(err)
                    if matches!(
                        err.downcast_ref::<S3CasError>(),
                        Some(S3CasError::TableNotFound(_))
                    ) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(entries)
    }

    /// Atomically create a non-Iceberg generic table pointer under
    /// `<warehouse>/_catalog/tables/<ns>/<table>.json`, enforcing `goose.managed_by` with
    /// [`WriteOrigin::Adhoc`].
    pub fn create_generic_table(
        &self,
        ident: &TableIdent,
        pointer: &GenericTablePointer,
    ) -> Result<LoadedGenericTable> {
        self.create_generic_table_with_options(ident, pointer, &CommitOptions::default())
    }

    /// Atomically create a non-Iceberg generic table pointer with an explicit [`WriteOrigin`].
    pub fn create_generic_table_with_origin(
        &self,
        ident: &TableIdent,
        pointer: &GenericTablePointer,
        origin: &WriteOrigin,
    ) -> Result<LoadedGenericTable> {
        self.create_generic_table_with_options(
            ident,
            pointer,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Atomically create a non-Iceberg generic table pointer with explicit [`CommitOptions`].
    pub fn create_generic_table_with_options(
        &self,
        ident: &TableIdent,
        pointer: &GenericTablePointer,
        options: &CommitOptions,
    ) -> Result<LoadedGenericTable> {
        validate_ident(ident)?;
        let pointer = pointer.normalized()?;
        check_managed_write(
            &ident.to_string(),
            &pointer.properties,
            &options.write_origin,
        )?;
        let _view_lock = self.lock_views()?;
        let _cat_lock = self.lock_catalog()?;
        if self.view_exists(ident)? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        if self.table_exists_for_ident(ident)? {
            return Err(S3CasError::TableAlreadyExists(ident.clone()).into());
        }
        self.ensure_catalog_meta()?;

        let path = self.table_pointer_path(ident);
        let parent = path
            .parent()
            .context("missing table pointer parent directory")?;
        self.ensure_dir(parent)?;
        let bytes = serde_json::to_vec(&pointer)?;
        match self.install(&path, &bytes, false) {
            Ok(()) => {}
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                return Err(S3CasError::TableAlreadyExists(ident.clone()).into());
            }
            Err(err) => return Err(err),
        }
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(LoadedGenericTable {
            ident: ident.clone(),
            etag: local_pointer_etag(&bytes),
            pointer,
        })
    }

    /// Load a non-Iceberg generic table pointer from
    /// `<warehouse>/_catalog/tables/<ns>/<table>.json`.
    pub fn load_generic_table(&self, ident: &TableIdent) -> Result<LoadedGenericTable> {
        validate_ident(ident)?;
        self.check_catalog_meta_if_present()?;
        let path = self.table_pointer_path(ident);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(S3CasError::TableNotFound(ident.clone()).into());
            }
            Err(e) => return Err(e.into()),
        };
        let pointer = parse_generic_table_pointer(&path.to_string_lossy(), &bytes)?;
        Ok(LoadedGenericTable {
            ident: ident.clone(),
            etag: local_pointer_etag(&bytes),
            pointer,
        })
    }

    /// Atomically replace an existing local generic table pointer, verifying `expected_etag`
    /// and enforcing `goose.managed_by` with [`WriteOrigin::Adhoc`].
    pub fn replace_generic_table(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &GenericTablePointer,
    ) -> Result<LoadedGenericTable> {
        self.replace_generic_table_with_options(
            ident,
            expected_etag,
            next,
            &CommitOptions::default(),
        )
    }

    /// Atomically replace an existing local generic table pointer with an explicit [`WriteOrigin`].
    pub fn replace_generic_table_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &GenericTablePointer,
        origin: &WriteOrigin,
    ) -> Result<LoadedGenericTable> {
        self.replace_generic_table_with_options(
            ident,
            expected_etag,
            next,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Atomically replace an existing local generic table pointer with explicit [`CommitOptions`].
    pub fn replace_generic_table_with_options(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        next: &GenericTablePointer,
        options: &CommitOptions,
    ) -> Result<LoadedGenericTable> {
        validate_ident(ident)?;
        ensure!(!expected_etag.is_empty(), "expected ETag cannot be empty");
        let next = next.normalized()?;
        let _cat_lock = self.lock_catalog()?;
        let loaded = self.load_generic_table(ident)?;
        check_managed_write(
            &ident.to_string(),
            &loaded.pointer.properties,
            &options.write_origin,
        )?;
        check_managed_write(&ident.to_string(), &next.properties, &options.write_origin)?;
        if loaded.etag != expected_etag {
            return Err(S3CasError::CommitConflict {
                table: ident.clone(),
                expected_etag: Some(expected_etag.to_owned()),
            }
            .into());
        }

        let path = self.table_pointer_path(ident);
        let bytes = serde_json::to_vec(&next)?;
        self.install(&path, &bytes, true)?;
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(LoadedGenericTable {
            ident: ident.clone(),
            etag: local_pointer_etag(&bytes),
            pointer: next,
        })
    }

    /// Atomically update properties on a local generic table pointer, enforcing
    /// `goose.managed_by` with [`WriteOrigin::Adhoc`].
    pub fn update_generic_table_properties(
        &self,
        ident: &TableIdent,
        expected_etag: Option<&str>,
        updates: BTreeMap<String, String>,
        removals: &[String],
    ) -> Result<GenericTablePropertiesUpdate> {
        self.update_generic_table_properties_with_options(
            ident,
            expected_etag,
            updates,
            removals,
            &CommitOptions::default(),
        )
    }

    /// Atomically update properties on a local generic table pointer with an explicit
    /// [`WriteOrigin`].
    pub fn update_generic_table_properties_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: Option<&str>,
        updates: BTreeMap<String, String>,
        removals: &[String],
        origin: &WriteOrigin,
    ) -> Result<GenericTablePropertiesUpdate> {
        self.update_generic_table_properties_with_options(
            ident,
            expected_etag,
            updates,
            removals,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Atomically update properties on a local generic table pointer with explicit
    /// [`CommitOptions`].
    pub fn update_generic_table_properties_with_options(
        &self,
        ident: &TableIdent,
        expected_etag: Option<&str>,
        updates: BTreeMap<String, String>,
        removals: &[String],
        options: &CommitOptions,
    ) -> Result<GenericTablePropertiesUpdate> {
        validate_ident(ident)?;
        if let Some(tag) = expected_etag {
            ensure!(!tag.is_empty(), "expected ETag cannot be empty");
        }
        for key in removals {
            ensure!(
                !updates.contains_key(key),
                "table property '{key}' cannot appear in both updates and removals"
            );
        }
        let _cat_lock = self.lock_catalog()?;
        let loaded = self.load_generic_table(ident)?;
        check_managed_write(
            &ident.to_string(),
            &loaded.pointer.properties,
            &options.write_origin,
        )?;

        let mut next_props = loaded.pointer.properties.clone();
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
        check_managed_write(&ident.to_string(), &next_props, &options.write_origin)?;

        if let Some(expected) = expected_etag
            && loaded.etag != expected
        {
            return Err(S3CasError::CommitConflict {
                table: ident.clone(),
                expected_etag: Some(expected.to_owned()),
            }
            .into());
        }

        let mut next_pointer = loaded.pointer;
        next_pointer.properties = next_props.clone();
        let path = self.table_pointer_path(ident);
        let bytes = serde_json::to_vec(&next_pointer)?;
        self.install(&path, &bytes, true)?;
        self.sync_directory(&path).context(DurabilityUncertain)?;
        let etag = local_pointer_etag(&bytes);
        let table = LoadedGenericTable {
            ident: ident.clone(),
            etag: etag.clone(),
            pointer: next_pointer,
        };
        Ok(GenericTablePropertiesUpdate {
            table,
            etag,
            updated,
            removed,
            missing,
            properties: next_props,
        })
    }

    /// Rename a local generic table pointer from `from` to `to`, enforcing `goose.managed_by`
    /// with [`WriteOrigin::Adhoc`].
    pub fn rename_generic_table(
        &self,
        from: &TableIdent,
        to: &TableIdent,
    ) -> Result<LoadedGenericTable> {
        self.rename_generic_table_with_options(from, to, &CommitOptions::default())
    }

    /// Rename a local generic table pointer from `from` to `to` with an explicit [`WriteOrigin`].
    pub fn rename_generic_table_with_origin(
        &self,
        from: &TableIdent,
        to: &TableIdent,
        origin: &WriteOrigin,
    ) -> Result<LoadedGenericTable> {
        self.rename_generic_table_with_options(
            from,
            to,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Rename a local generic table pointer from `from` to `to` with explicit [`CommitOptions`].
    pub fn rename_generic_table_with_options(
        &self,
        from: &TableIdent,
        to: &TableIdent,
        options: &CommitOptions,
    ) -> Result<LoadedGenericTable> {
        validate_ident(from)?;
        validate_ident(to)?;
        let _view_lock = self.lock_views()?;
        let _cat_lock = self.lock_catalog()?;
        if from == to {
            let src = self.load_generic_table(from)?;
            check_managed_write(
                &from.to_string(),
                &src.pointer.properties,
                &options.write_origin,
            )?;
            return Ok(src);
        }
        if self.view_exists(to)? {
            return Err(CatalogError::AlreadyExists(to.to_string()).into());
        }
        if self.table_exists_for_ident(to)? {
            return Err(S3CasError::TableAlreadyExists(to.clone()).into());
        }

        let src = self.load_generic_table(from)?;
        check_managed_write(
            &from.to_string(),
            &src.pointer.properties,
            &options.write_origin,
        )?;
        let from_path = self.table_pointer_path(from);
        let to_path = self.table_pointer_path(to);
        let to_parent = to_path
            .parent()
            .context("missing destination table pointer parent directory")?;
        self.ensure_dir(to_parent)?;
        let bytes = serde_json::to_vec(&src.pointer)?;
        match self.install(&to_path, &bytes, false) {
            Ok(()) => {}
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                return Err(S3CasError::TableAlreadyExists(to.clone()).into());
            }
            Err(err) => return Err(err),
        }
        self.sync_directory(&to_path).context(DurabilityUncertain)?;
        fs::remove_file(&from_path)?;
        self.sync_directory(&from_path)
            .context(DurabilityUncertain)?;
        Ok(LoadedGenericTable {
            ident: to.clone(),
            etag: local_pointer_etag(&bytes),
            pointer: src.pointer,
        })
    }

    /// Drop a local generic table pointer and optionally purge its target file/directory inside
    /// the warehouse, enforcing `goose.managed_by` with [`WriteOrigin::Adhoc`].
    pub fn drop_generic_table(&self, ident: &TableIdent, purge: bool) -> Result<()> {
        self.drop_generic_table_with_options(ident, None, purge, &CommitOptions::default())
    }

    /// Drop a local generic table pointer with an explicit [`WriteOrigin`].
    pub fn drop_generic_table_with_origin(
        &self,
        ident: &TableIdent,
        purge: bool,
        origin: &WriteOrigin,
    ) -> Result<()> {
        self.drop_generic_table_with_options(
            ident,
            None,
            purge,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Drop a local generic table pointer only if its ETag matches `expected_etag`.
    pub fn drop_generic_table_if_match(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        purge: bool,
    ) -> Result<()> {
        self.drop_generic_table_with_options(
            ident,
            Some(expected_etag),
            purge,
            &CommitOptions::default(),
        )
    }

    /// Drop a local generic table pointer only if its ETag matches `expected_etag`, enforcing
    /// `goose.managed_by` with an explicit [`WriteOrigin`].
    pub fn drop_generic_table_if_match_with_origin(
        &self,
        ident: &TableIdent,
        expected_etag: &str,
        purge: bool,
        origin: &WriteOrigin,
    ) -> Result<()> {
        self.drop_generic_table_with_options(
            ident,
            Some(expected_etag),
            purge,
            &CommitOptions::new().with_write_origin(origin.clone()),
        )
    }

    /// Drop a local generic table pointer with optional `expected_etag` CAS and explicit
    /// [`CommitOptions`].
    pub fn drop_generic_table_with_options(
        &self,
        ident: &TableIdent,
        expected_etag: Option<&str>,
        purge: bool,
        options: &CommitOptions,
    ) -> Result<()> {
        validate_ident(ident)?;
        if let Some(tag) = expected_etag {
            ensure!(!tag.is_empty(), "expected ETag cannot be empty");
        }
        let _cat_lock = self.lock_catalog()?;
        let loaded = self.load_generic_table(ident)?;
        check_managed_write(
            &ident.to_string(),
            &loaded.pointer.properties,
            &options.write_origin,
        )?;
        if let Some(expected) = expected_etag
            && loaded.etag != expected
        {
            return Err(S3CasError::CommitConflict {
                table: ident.clone(),
                expected_etag: Some(expected.to_owned()),
            }
            .into());
        }

        let purge_path = if purge {
            let normalized = normalize_table_location(&loaded.pointer.location)?;
            let target = Self::object_path(&normalized)?;
            let catalog_dir = self.catalog_root();
            ensure!(
                target.starts_with(&self.root)
                    && target != self.root
                    && !target.starts_with(&catalog_dir)
                    && !catalog_dir.starts_with(&target),
                "refusing to purge table location outside warehouse or overlapping catalog metadata"
            );
            Some(target)
        } else {
            None
        };

        let path = self.table_pointer_path(ident);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(S3CasError::TableNotFound(ident.clone()).into());
            }
            Err(e) => return Err(e.into()),
        }
        self.sync_directory(&path).context(DurabilityUncertain)?;

        if let Some(target) = purge_path {
            match fs::symlink_metadata(&target) {
                Ok(meta) if meta.is_dir() => fs::remove_dir_all(&target)?,
                Ok(_) => fs::remove_file(&target)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Compute the default local `file:///` location for a view under this warehouse root.
    pub fn default_view_location(&self, ident: &TableIdent) -> Result<String> {
        validate_ident(ident)?;
        let path = self.default_table_path(ident);
        let text = path.to_str().context("non-UTF8 view location")?;
        Ok(duckdb_location(text)?)
    }

    /// Probe both object types and report conflicting pointers without choosing a winner.
    pub fn resolve_object(&self, ident: &TableIdent) -> Result<Option<crate::CatalogObjectKind>> {
        validate_ident(ident)?;
        crate::CatalogObjectKind::resolve(
            ident,
            self.table_exists_for_ident(ident)?,
            self.view_exists(ident)?,
        )
    }

    /// Return whether a view exists at `ident` under `<warehouse>/_catalog/views/`.
    pub fn view_exists(&self, ident: &TableIdent) -> Result<bool> {
        validate_ident(ident)?;
        Ok(self.view_file_path(ident).try_exists()?)
    }

    /// Atomically create a view under `<warehouse>/_catalog/views/<ns>/<view>.json`.
    ///
    /// Fails with [`CatalogError::AlreadyExists`] if a view or table already
    /// exists at `ident`.
    pub fn create_view(
        &self,
        ident: &TableIdent,
        request: CreateViewRequest,
    ) -> Result<LoadedView> {
        validate_ident(ident)?;
        let _lock = self.lock_views()?;
        if self.table_exists_for_ident(ident)? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        let path = self.view_file_path(ident);
        if path.try_exists()? {
            return Err(CatalogError::AlreadyExists(ident.to_string()).into());
        }
        self.ensure_catalog_meta()?;
        let location = match request.location {
            Some(loc) => loc,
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
        let parent = path.parent().context("missing view parent directory")?;
        self.ensure_dir(parent)?;
        match self.install(&path, &bytes, false) {
            Ok(()) => {}
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                return Err(CatalogError::AlreadyExists(ident.to_string()).into());
            }
            Err(err) => return Err(err),
        }
        self.sync_directory(&path).context(DurabilityUncertain)?;
        let etag = local_view_etag(metadata.current_version_id, &bytes);
        let metadata_location = duckdb_location(path.to_str().context("non-UTF8 view path")?)?;
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: Some(etag),
            metadata_location: Some(metadata_location),
        })
    }

    /// Load a local Iceberg View v1 from `<warehouse>/_catalog/views/<ns>/<view>.json`.
    pub fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        validate_ident(ident)?;
        let path = self.view_file_path(ident);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CatalogError::NotFound(ident.to_string()).into());
            }
            Err(e) => return Err(e.into()),
        };
        let metadata = ViewMetadata::parse(&bytes)?;
        let etag = local_view_etag(metadata.current_version_id, &bytes);
        let metadata_location = duckdb_location(path.to_str().context("non-UTF8 view path")?)?;
        Ok(LoadedView {
            ident: ident.clone(),
            metadata,
            etag: Some(etag),
            metadata_location: Some(metadata_location),
        })
    }

    /// Atomically replace an existing local view, verifying `expected_etag` when supplied.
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
        let _lock = self.lock_views()?;
        let path = self.view_file_path(ident);
        let prior_bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CatalogError::NotFound(ident.to_string()).into());
            }
            Err(e) => return Err(e.into()),
        };
        let prior = ViewMetadata::parse(&prior_bytes)?;
        crate::check_managed_write(&ident.to_string(), &prior.properties, origin)?;
        let current_etag = local_view_etag(prior.current_version_id, &prior_bytes);
        if let Some(expected) = request.expected_etag.as_deref() {
            ensure!(!expected.is_empty(), "expected ETag cannot be empty");
            if current_etag != expected {
                return Err(CatalogError::CommitConflict {
                    resource: ident.to_string(),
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
        next.validate_transition(&prior)?;
        let next_bytes = next.to_bytes()?;
        self.install(&path, &next_bytes, true)?;
        self.sync_directory(&path).context(DurabilityUncertain)?;
        let etag = local_view_etag(next.current_version_id, &next_bytes);
        let metadata_location = duckdb_location(path.to_str().context("non-UTF8 view path")?)?;
        Ok(LoadedView {
            ident: ident.clone(),
            metadata: next,
            etag: Some(etag),
            metadata_location: Some(metadata_location),
        })
    }

    /// Drop a local view file atomically under the view lock.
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
        validate_ident(ident)?;
        let _lock = self.lock_views()?;
        let loaded = self.load_view(ident)?;
        loaded.check_drop(origin, expected)?;
        let path = self.view_file_path(ident);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(CatalogError::NotFound(ident.to_string()).into());
            }
            Err(e) => return Err(e.into()),
        }
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(())
    }

    /// List all views directly under `namespace`.
    pub fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        validate_namespace(namespace)?;
        let dir = self.view_dir_for_namespace(namespace);
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut views = BTreeSet::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(encoded_name) = name.to_str().and_then(|n| n.strip_suffix(".json")) else {
                continue;
            };
            let decoded = decode_segment(encoded_name, &entry.path().to_string_lossy())?;
            views.insert(TableIdent::new(namespace.clone(), decoded)?);
        }
        Ok(views.into_iter().collect())
    }
}

fn is_safe_raw_component(segment: &str) -> bool {
    if segment.is_empty() || segment.contains(['/', '\\']) || matches!(segment, "." | "..") {
        return false;
    }
    let mut components = Path::new(segment).components();
    matches!(components.next(), Some(std::path::Component::Normal(_)))
        && components.next().is_none()
}

fn local_view_etag(version_id: i64, bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("\"local-v{version_id}-{hash:016x}\"")
}

fn local_pointer_etag(bytes: &[u8]) -> String {
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x84222325cbf29ce4;
    for (idx, &byte) in bytes.iter().enumerate() {
        h1 ^= u64::from(byte);
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 ^= u64::from(byte).wrapping_add(idx as u64);
        h2 = h2.rotate_left(5).wrapping_mul(0x9e3779b97f4a7c15);
    }
    format!("\"local-p{:x}-{h1:016x}{h2:016x}\"", bytes.len())
}

impl ViewCatalog for LocalCatalog {
    fn create_view(&self, ident: &TableIdent, request: CreateViewRequest) -> Result<LoadedView> {
        LocalCatalog::create_view(self, ident, request)
    }

    fn replace_view(&self, ident: &TableIdent, request: ReplaceViewRequest) -> Result<LoadedView> {
        LocalCatalog::replace_view(self, ident, request)
    }

    fn load_view(&self, ident: &TableIdent) -> Result<LoadedView> {
        LocalCatalog::load_view(self, ident)
    }

    fn drop_view(&self, ident: &TableIdent) -> Result<()> {
        LocalCatalog::drop_view(self, ident)
    }

    fn list_views(&self, namespace: &Namespace) -> Result<Vec<TableIdent>> {
        LocalCatalog::list_views(self, namespace)
    }
}

impl Catalog for LocalCatalog {
    fn location(&self) -> &str {
        &self.uri
    }
    fn same_location(&self, other: &str) -> Result<bool> {
        let other = Self::new(local_path(other)?)?;
        if self.root == other.root {
            return Ok(true);
        }
        // Target names are ASCII. Probe only case-only collisions, in the
        // closest existing shared directory, without creating either table.
        if !self.uri.eq_ignore_ascii_case(&other.uri) {
            return Ok(false);
        }

        for dir in self.root.ancestors() {
            if other.root.starts_with(dir) && dir.try_exists()? {
                let probe = tempfile::Builder::new()
                    .prefix(".goose-iceberg-")
                    .tempfile_in(dir)?;
                let alias = probe.path().file_name().unwrap().to_ascii_uppercase();
                return Ok(dir.join(alias).try_exists()?);
            }
        }
        bail!("no shared directory for local target locations")
    }
    fn load(&self) -> Result<Option<(String, Vec<u8>)>> {
        if !self.metadata().try_exists()? {
            return Ok(None);
        }
        let Some(v) = self.published_version()? else {
            return Ok(None);
        };
        // Fence a publication that may have failed before its directory sync.
        let path = self.metadata().join(format!("v{v}.metadata.json"));
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(Some((v.to_string(), fs::read(path)?)))
    }
    fn compare_and_swap(&self, expected: Option<&str>, metadata: &[u8]) -> Result<String> {
        let _view_locks = if expected.is_none() {
            self.lock_and_check_colliding_view_in_warehouse()?
        } else {
            Vec::new()
        };
        let dir = self.metadata();
        self.ensure_dir(&dir)?;
        let lock = File::options()
            .create(true)
            .append(true)
            .open(dir.join(".commit.lock"))?;
        lock.lock()?;
        let prior = self.published_version()?;
        if prior.map(|v| v.to_string()).as_deref() != expected {
            return Err(Conflict.into());
        }
        let version = prior
            .unwrap_or(0)
            .checked_add(1)
            .context("version overflow")?
            .to_string();
        // Publishing the numbered name is the commit point, even when a
        // subsequent sync or hint update fails. Never retry that as a CAS miss.
        let path = dir.join(format!("v{version}.metadata.json"));
        self.install(&path, metadata, false)?;
        self.sync_directory(&path).context(DurabilityUncertain)?;
        let hint = dir.join("version-hint.text");
        self.install(&hint, version.as_bytes(), true)
            .and_then(|()| self.sync_directory(&hint))
            .context(DurabilityUncertain)?;
        Ok(version)
    }
}

impl ObjectIO for LocalCatalog {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        if path.starts_with('/') || path.starts_with("file://") {
            Self::object_path(path)?;
        }
        Ok(())
    }
    fn get(&self, path: &str) -> Result<Vec<u8>> {
        fs::read(Self::object_path(path)?).with_context(|| format!("reading {path}"))
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.put_if_absent(path, bytes).map(|_| ())
    }
}

impl LocalCatalog {
    /// Atomically install a staged object. Return false for an identical retry.
    pub fn put_if_absent(&self, path: &str, bytes: &[u8]) -> Result<bool> {
        let path = Self::object_path(path)?;
        ensure!(
            path.starts_with(&self.root) && path != self.root,
            "object outside table"
        );
        let parent = path.parent().context("missing parent")?;
        if parent == self.metadata() {
            let name = path
                .file_name()
                .context("missing name")?
                .to_string_lossy()
                .to_ascii_lowercase();
            ensure!(
                !matches!(name.as_str(), "version-hint.text" | ".commit.lock")
                    && !name.ends_with(".metadata.json"),
                "catalog-owned path"
            );
        }
        self.ensure_dir(parent)?;
        let created = match self.install(&path, bytes, false) {
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                ensure!(fs::read(&path)? == bytes, "immutable object already exists");
                false
            }
            result => {
                result?;
                true
            }
        };
        self.sync_directory(&path)?;
        Ok(created)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn individual_publication_barriers() -> Result<()> {
        for (file, stage) in [
            ("metadata", "parent-sync"),
            ("v1.metadata.json", "file-sync"),
            ("v1.metadata.json", "rename"),
            ("v1.metadata.json", "dir-sync"),
            ("version-hint.text", "file-sync"),
            ("version-hint.text", "rename"),
            ("version-hint.text", "dir-sync"),
        ] {
            let dir = tempfile::tempdir()?;
            let mut local = LocalCatalog::new(dir.path().join("new/warehouse/table"))?;
            local.fault = Some((file, stage));
            let err = local.compare_and_swap(None, b"first").unwrap_err();
            let visible = file == "version-hint.text" || stage == "dir-sync";
            assert_eq!(err.is::<DurabilityUncertain>(), visible);
            if visible {
                assert_eq!(
                    local.hint()?,
                    (file == "version-hint.text" && stage == "dir-sync").then_some(1)
                );
                local.fault = Some(("v1.metadata.json", "dir-sync"));
                assert!(local.load().unwrap_err().is::<DurabilityUncertain>());
                // A fresh reader cannot rely on publisher-local state.
                let mut reopened = LocalCatalog::new(&local.root)?;
                reopened.fault = local.fault;
                assert!(reopened.load().unwrap_err().is::<DurabilityUncertain>());
                reopened.fault = None;
                assert_eq!(reopened.load()?.unwrap(), ("1".into(), b"first".to_vec()));
            }
            local.fault = None;
            assert_eq!(
                local.load()?,
                visible.then(|| ("1".into(), b"first".to_vec()))
            );
            local.compare_and_swap(visible.then_some("1"), b"retry")?;
            assert_eq!(local.load()?.unwrap().1, b"retry");
        }
        let dir = tempfile::tempdir()?;
        let mut local = LocalCatalog::new(dir.path().join("new/warehouse/table"))?;
        let file = format!("{}/data/data.parquet", local.location());
        local.fault = Some(("data", "parent-sync"));
        assert!(local.put(&file, b"staged").is_err());
        assert!(local.get(&file).is_err());
        local.fault = None;
        local.put(&file, b"staged")?;
        assert_eq!(local.get(&file)?, b"staged");
        Ok(())
    }

    #[test]
    fn missing_and_stale_hints_cannot_replace_commits() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let local = LocalCatalog::new(dir.path())?;
        let metadata = local.metadata();
        fs::create_dir(&metadata)?;
        fs::write(metadata.join(".tmp123"), b"unpublished")?;
        assert!(local.load()?.is_none());
        local.compare_and_swap(None, b"first")?;
        local.compare_and_swap(Some("1"), b"second")?;
        let hint = metadata.join("version-hint.text");
        fs::remove_file(&hint)?;
        for stale in [false, true] {
            if stale {
                fs::write(&hint, b"1")?;
            }
            assert_eq!(local.load()?.unwrap(), ("2".into(), b"second".to_vec()));
            for expected in [None, Some("1")] {
                assert!(
                    local
                        .compare_and_swap(expected, b"wrong")
                        .unwrap_err()
                        .is::<Conflict>()
                );
            }
            assert_eq!(fs::read(metadata.join("v1.metadata.json"))?, b"first");
            assert_eq!(fs::read(metadata.join("v2.metadata.json"))?, b"second");
        }
        Ok(())
    }

    #[test]
    fn existing_next_version_is_already_published() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let local = LocalCatalog::new(dir.path())?;
        local.compare_and_swap(None, b"first")?;
        let path = local.metadata().join("v2.metadata.json");
        fs::write(&path, b"other")?;
        assert!(
            local
                .compare_and_swap(Some("1"), b"mine")
                .unwrap_err()
                .is::<Conflict>()
        );
        assert_eq!(fs::read(path)?, b"other");
        assert_eq!(local.compare_and_swap(Some("2"), b"third")?, "3");
        Ok(())
    }

    #[test]
    fn immutable_retry_and_physical_aliases() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut local = LocalCatalog::new(dir.path().join("data lake"))?;
        let file = format!("{}/data/item", local.location());
        local.fault = Some(("item", "dir-sync"));
        assert!(local.put(&file, b"original").is_err());
        assert_eq!(local.get(&file)?, b"original");
        assert!(local.put(&file, b"original").is_err());
        local.fault = None;
        local.put(&file, b"original")?;
        assert!(local.put(&file, b"different").is_err());
        for alias in ["/data/./item", "/data//item", "/data/%2e/item"] {
            let alias = format!("{}{alias}", local.location());
            assert_eq!(local.get(&alias)?, b"original");
            assert!(local.put(&alias, b"different").is_err());
        }
        let parent = format!("{}/data/../data/item", local.location());
        assert!(local.get(&parent).is_err());
        assert!(local.put(&parent, b"original").is_err());
        assert!(local.same_location(&local.uri.replace(' ', "%20"))?);
        assert_eq!(
            local.same_location(&local.uri.replace("lake", "Lake"))?,
            dir.path().join("data Lake").exists()
        );
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&local.root, dir.path().join("alias"))?;
            assert!(local.same_location(dir.path().join("alias").to_str().unwrap())?);
        }
        Ok(())
    }

    #[test]
    fn one_winner_for_concurrent_publication() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let local = LocalCatalog::new(dir.path())?;
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            let attempts = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        local.compare_and_swap(None, b"winner")
                    })
                })
                .collect::<Vec<_>>();
            let mut wins = 0;
            for attempt in attempts {
                match attempt.join().unwrap() {
                    Ok(v) => {
                        assert_eq!(v, "1");
                        wins += 1
                    }
                    Err(e) => assert!(e.is::<Conflict>()),
                }
            }
            assert_eq!(wins, 1);
        });
        assert_eq!(local.load()?.unwrap(), ("1".into(), b"winner".to_vec()));
        Ok(())
    }
}
