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

//! Atomic metadata publication for a single table. Objects must be staged
//! under immutable names before committing a metadata version.
//!
//! ```
//! # #[cfg(feature = "local")]
//! # {
//! use goose_iceberg_catalog::Catalog;
//! use goose_iceberg_catalog::CommitOutcome;
//! use goose_iceberg_catalog::CommitRequirement;
//! use goose_iceberg_catalog::LocalCatalog;
//! use goose_iceberg_catalog::commit;
//! use goose_iceberg_spec::Field;
//! use goose_iceberg_spec::TableMetadata;
//!
//! let dir = tempfile::tempdir()?;
//! let catalog = LocalCatalog::new(dir.path())?;
//! let table = TableMetadata::new(
//!     2,
//!     "a865af03-c178-4d48-87b3-97a230841462",
//!     catalog.location(),
//!     0,
//!     &[Field::new(1, "item", "long", true)],
//! )?;
//! let create = CommitRequirement::Create;
//! assert_eq!(
//!     commit(&catalog, create, &table)?,
//!     CommitOutcome::Published("1".into())
//! );
//! assert_eq!(commit(&catalog, create, &table)?, CommitOutcome::Conflict);
//! # }
//! # Ok::<(), goose_iceberg_catalog::CatalogStoreError>(())
//! ```
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::location::object_key;
use goose_iceberg_spec::manifest;
use goose_iceberg_spec::manifest::ManifestFile;

pub mod async_io;
pub mod async_rest;
pub mod async_s3_cas;
pub mod error;
#[path = "ownership.rs"]
mod fence;
pub mod governance;
#[cfg(any(feature = "rest", feature = "s3-tables"))]
mod http;
pub mod rest_protocol;

pub use async_io::BoxFuture;
pub use async_io::Clock;
pub use async_io::HttpIo;
pub use async_io::HttpRequest;
pub use async_io::HttpResponse;
pub use async_io::RequestSigner;
pub use async_io::StorageIo;
pub use async_io::SystemClock;
pub use async_rest::AsyncLoadedView;
pub use async_rest::AsyncRestAuth;
pub use async_rest::AsyncRestClient;
pub use async_s3_cas::AsyncS3CasCatalog;
pub use error::CatalogStoreError;
pub use error::CatalogStoreErrorKind;
use error::Context;
pub use error::Result;
use error::ensure;
/// Ownership checks and publication options.
pub mod ownership {
    pub use crate::fence::*;

    /// Options for managed writes and validation of immutable snapshot history.
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct CommitOptions {
        pub write_origin: WriteOrigin,
        pub strict_history_validation: bool,
    }

    impl CommitOptions {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn with_write_origin(mut self, origin: WriteOrigin) -> Self {
            self.write_origin = origin;
            self
        }

        /// Re-read the full history, including retained data files, to detect
        /// reuse of historical paths or corruption of previously published objects.
        pub fn with_strict_history_validation(mut self, strict: bool) -> Self {
            self.strict_history_validation = strict;
            self
        }
    }

    impl From<crate::fence::CommitOptions> for CommitOptions {
        fn from(options: crate::fence::CommitOptions) -> Self {
            Self::new().with_write_origin(options.write_origin)
        }
    }
}
pub use goose_iceberg_spec::HEALTH_SUMMARY_KEYS;
pub use goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;
pub use goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY;
pub use goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
pub use goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
pub use goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
pub use goose_iceberg_spec::summary;
pub use ownership::CatalogError;
pub use ownership::CommitOptions;
pub use ownership::MANAGED_BY_GOOSEFLOW;
pub use ownership::MANAGED_BY_POSTBERG;
pub use ownership::MANAGED_BY_PROPERTY;
pub use ownership::WriteOrigin;
pub use ownership::check_managed_table_write;
pub use ownership::check_managed_write;
pub use ownership::table_properties;
#[cfg(feature = "rest")]
pub mod rest;
#[cfg(not(feature = "rest"))]
/// Transport-agnostic Apache Iceberg REST Catalog v1 protocol (always available even without the
/// `rest` / `reqwest::blocking` feature).
pub mod rest {
    pub use crate::rest_protocol::*;
}
pub mod retention;
#[cfg(feature = "rest")]
pub use rest::RestCatalog;
pub mod s3_cas;
pub use s3_cas::CATALOG_META_ENGINE;
pub use s3_cas::CATALOG_META_FILE;
pub use s3_cas::CATALOG_META_FORMAT_VERSION;
pub use s3_cas::CasObjectStore;
pub use s3_cas::CatalogMeta;
pub use s3_cas::CatalogTableEntry;
pub use s3_cas::CatalogTablePointer;
pub use s3_cas::CommittedTable;
pub use s3_cas::ConditionalWrite;
pub use s3_cas::GenericColumnSpec;
pub use s3_cas::GenericTablePointer;
pub use s3_cas::GenericTablePropertiesUpdate;
pub use s3_cas::ICEBERG_TABLE_FORMAT;
pub use s3_cas::LoadedGenericTable;
pub use s3_cas::LoadedNamespace;
pub use s3_cas::LoadedTable;
pub use s3_cas::Namespace;
pub use s3_cas::NamespacePropertiesUpdate;
pub use s3_cas::S3CasCatalog;
pub use s3_cas::S3CasError;
pub use s3_cas::S3CasTableHandle;
pub use s3_cas::TableIdent;
pub use s3_cas::TablePointer;
pub use s3_cas::VersionedObject;
pub use s3_cas::default_iceberg_format;
#[cfg(feature = "s3-tables")]
pub mod s3_tables;
#[cfg(feature = "s3-tables")]
pub use s3_tables::S3TablesCatalog;
pub mod view;
pub use view::CatalogObjectKind;
pub use view::CreateViewRequest;
pub use view::LoadedView;
pub use view::ReplaceViewRequest;
pub use view::ViewCatalog;
#[cfg(feature = "local")]
mod local;
#[cfg(feature = "local")]
pub use local::LocalCatalog;

pub trait ObjectIO: Send + Sync {
    /// Check storage-specific path constraints without reading the object.
    fn validate_object_path(&self, _path: &str) -> Result<()> {
        Ok(())
    }
    fn get(&self, path: &str) -> Result<Vec<u8>>;
    /// Read objects in input order, including repeated paths.
    fn get_many(&self, paths: &[&str]) -> Result<Vec<Vec<u8>>> {
        paths.iter().map(|p| self.get(p)).collect()
    }
    /// Canonical identity used for deduplicating immutable objects.
    fn object_key(&self, path: &str) -> Result<String> {
        Ok(object_key(path)?)
    }
    /// Never replace an existing object with different bytes.
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()>;
}
/// A version and its publication operation, kept together for one CAS attempt.
pub struct CommitBase<'a> {
    version: String,
    metadata: TableMetadata,
    publish: Box<Publish<'a>>,
}

type Publish<'a> =
    dyn FnOnce(&str, &TableMetadata, &TableMetadata, &CommitOptions) -> Result<String> + 'a;

pub trait Catalog: ObjectIO {
    fn location(&self) -> &str;
    /// Human-readable table identifier used in diagnostics and ownership-fence errors.
    fn table_name(&self) -> String {
        self.location().to_owned()
    }
    fn same_location(&self, other: &str) -> Result<bool> {
        Ok(self.location() == other)
    }
    fn load(&self) -> Result<Option<(String, Vec<u8>)>>;
    /// Whether an update must recheck its version after building the new metadata.
    fn revalidate_before_commit(&self) -> bool {
        false
    }
    /// Retain any adapter-specific state needed to publish against this version.
    fn load_for_commit(&self) -> Result<Option<CommitBase<'_>>> {
        self.load()?
            .map(|(version, bytes)| {
                Ok(CommitBase {
                    version,
                    metadata: TableMetadata::parse(&bytes)?,
                    publish: Box::new(|version, _, next, options| {
                        self.compare_and_swap_with_options(
                            Some(version),
                            &next.to_bytes()?,
                            options,
                        )
                    }),
                })
            })
            .transpose()
    }

    /// Default [`WriteOrigin`] used by [`commit`] and [`update`] when no
    /// explicit [`CommitOptions`] are provided.
    fn default_write_origin(&self) -> WriteOrigin {
        WriteOrigin::Adhoc
    }
    /// Low-level atomic publication. Use commit for Iceberg validation.
    fn compare_and_swap(&self, expected: Option<&str>, metadata: &[u8]) -> Result<String>;
    /// Low-level atomic publication with explicit [`CommitOptions`].
    fn compare_and_swap_with_options(
        &self,
        expected: Option<&str>,
        metadata: &[u8],
        _options: &CommitOptions,
    ) -> Result<String> {
        self.compare_and_swap(expected, metadata)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitRequirement<'a> {
    Create,
    Version(&'a str),
}
#[derive(Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Published(String),
    Conflict,
}

pub fn entries(
    io: &dyn ObjectIO,
    table: &TableMetadata,
    snapshot: &Snapshot,
) -> Result<Vec<Entry>> {
    let mut lists = Lists::default();
    lists.load(io, [snapshot])?;
    let list = lists.get(snapshot);
    let objects = fetch(io, list.iter().map(|m| m.manifest_path.as_str()))?;
    let decoded = decode(io, table, snapshot, list, &objects)?;
    Ok(decoded.entries)
}

type Objects = BTreeMap<String, Vec<u8>>;

fn fetch<'a>(io: &dyn ObjectIO, paths: impl IntoIterator<Item = &'a str>) -> Result<Objects> {
    let mut unique = BTreeMap::new();
    for path in paths {
        io.validate_object_path(path)?;
        unique.entry(io.object_key(path)?).or_insert(path);
    }
    if unique.is_empty() {
        return Ok(Objects::new());
    }
    let values = io.get_many(&unique.values().copied().collect::<Vec<_>>())?;
    ensure!(values.len() == unique.len(), "incomplete object batch");
    Ok(unique.into_keys().zip(values).collect())
}

#[derive(Default)]
struct Lists {
    by_id: BTreeMap<i64, String>,
    decoded: BTreeMap<String, (Vec<u8>, Vec<ManifestFile>)>,
}

impl Lists {
    fn load<'a>(
        &mut self,
        io: &dyn ObjectIO,
        snapshots: impl IntoIterator<Item = &'a Snapshot>,
    ) -> Result<()> {
        let mut pending = BTreeMap::new();
        for s in snapshots {
            if !self.by_id.contains_key(&s.snapshot_id) {
                pending.insert(s.snapshot_id, (s, io.object_key(&s.manifest_list)?));
            }
        }
        let mut objects = fetch(
            io,
            pending
                .values()
                .filter(|(_, key)| !self.decoded.contains_key(key))
                .map(|(s, _)| s.manifest_list.as_str()),
        )?;
        for (id, (s, key)) in pending {
            if let Some((bytes, list)) = self.decoded.get(&key) {
                io.validate_object_path(&s.manifest_list)?;
                manifest::validate_shared_list(s, bytes, list)?;
            } else {
                let bytes = objects.remove(&key).context("missing manifest list")?;
                let list = manifest::decode_list(s, &bytes)?;
                self.decoded.insert(key.clone(), (bytes, list));
            }
            self.by_id.insert(id, key);
        }
        Ok(())
    }

    fn get(&self, snapshot: &Snapshot) -> &[ManifestFile] {
        &self.decoded[&self.by_id[&snapshot.snapshot_id]].1
    }
}

fn decode(
    io: &dyn ObjectIO,
    table: &TableMetadata,
    snapshot: &Snapshot,
    list: &[ManifestFile],
    objects: &Objects,
) -> Result<manifest::DecodedSnapshot> {
    let decoded = manifest::decode_predecoded(table, snapshot, list, |path| {
        Ok::<_, CatalogStoreError>(
            objects
                .get(&io.object_key(path)?)
                .context("missing manifest")?,
        )
    })?;
    let mut paths = BTreeSet::new();
    for entry in &decoded.entries {
        io.validate_object_path(&entry.path)?;
        ensure!(
            paths.insert((io.object_key(&entry.path)?, entry.offset)),
            "duplicate live file"
        );
        if let Some(target) = &entry.reference {
            io.validate_object_path(target)?;
        }
    }
    Ok(decoded)
}

fn validate_ids(prior: &TableMetadata, next: &TableMetadata) -> Result<bool> {
    let mut retained = true;
    for cursor in ["last-column-id", "last-partition-id"] {
        ensure!(
            next.json()[cursor].as_u64() >= prior.json()[cursor].as_u64(),
            "{cursor} regression"
        );
    }
    // Compare the full metadata, including unprojected snapshot attributes
    // and the immutable manifest-list location, before trusting prior IDs.
    for (list, key) in [
        ("schemas", "schema-id"),
        ("partition-specs", "spec-id"),
        ("snapshots", "snapshot-id"),
    ] {
        let mut old: BTreeMap<_, _> = prior.json()[list]
            .as_array()
            .into_iter()
            .flatten()
            .map(|item| (item[key].as_u64().unwrap(), item))
            .collect();
        for item in next.json()[list].as_array().into_iter().flatten() {
            let id = item[key].as_u64().unwrap();
            ensure!(
                old.remove(&id).is_none_or(|previous| previous == item),
                "incompatible reuse of {key} {id}"
            );
        }
        retained &= list == "snapshots" || old.is_empty();
    }

    let last = prior.json()["last-partition-id"].as_u64().unwrap();
    fn partitions(table: &TableMetadata) -> impl Iterator<Item = (u64, u64, &str, &str)> {
        table.json()["partition-specs"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|spec| spec["fields"].as_array().unwrap())
            .map(|f| {
                (
                    f["field-id"].as_u64().unwrap(),
                    f["source-id"].as_u64().unwrap(),
                    f["name"].as_str().unwrap(),
                    f["transform"].as_str().unwrap(),
                )
            })
    }
    let previous: BTreeSet<_> = partitions(prior).collect();
    for field in partitions(next) {
        ensure!(
            field.0 > last || previous.contains(&field),
            "incompatible reuse of partition field ID {}",
            field.0
        );
    }
    Ok(retained)
}

/// A v2 file can survive a manifest rewrite and the expiration of its
/// original snapshot. Keep both identities so a new manifest cannot simply
/// claim an older snapshot, or introduce a file under an EXISTING status.
#[derive(Default)]
struct PositionHistory {
    manifests: BTreeMap<String, (i64, u64)>,
    files: BTreeMap<String, Entry>,
    snapshots: BTreeSet<i64>,
}

impl PositionHistory {
    fn observe(
        &mut self,
        s: &Snapshot,
        list: &[manifest::ManifestFile],
        mut files: &[Entry],
        published: bool,
        version: u8,
    ) -> Result<()> {
        for m in list {
            // decode has checked the counters and emits live entries in list order.
            let count = m.added_files_count as usize + m.existing_files_count as usize;
            let (live, rest) = files.split_at(count);
            files = rest;
            for entry in live.iter().filter(|e| e.content == 1 && e.offset.is_none()) {
                let manifest = object_key(&m.manifest_path)?;
                let origin = (m.added_snapshot_id, m.sequence_number);
                let file = entry.provenance()?;
                let can_add = version == 2 && entry.snapshot == s.snapshot_id;
                let expired_origin = published && !self.snapshots.contains(&entry.snapshot);
                if !can_add && !expired_origin && self.files.get(&file.path) != Some(&file) {
                    return Err(manifest::HistoryValidationError::new(
                        "unpublished position delete, merge new positions into a replacement Puffin deletion vector",
                    )
                    .into());
                } else if can_add || expired_origin {
                    // Only a v2 origin or a published snapshot with an expired
                    // origin may establish a file's provenance.
                    let old = self
                        .files
                        .entry(file.path.clone())
                        .or_insert_with(|| file.clone());
                    ensure!(*old == file, "inconsistent position delete file history");
                }
                if (!published || self.snapshots.contains(&m.added_snapshot_id))
                    && m.added_snapshot_id != s.snapshot_id
                    && self.manifests.get(&manifest) != Some(&origin)
                {
                    return Err(manifest::HistoryValidationError::new(
                        "unpublished position delete manifest",
                    )
                    .into());
                }
                ensure!(
                    self.manifests
                        .insert(manifest, origin)
                        .is_none_or(|old| old == origin),
                    "inconsistent position delete manifest history"
                );
            }
        }
        self.snapshots.insert(s.snapshot_id);
        Ok(())
    }
}

// Lists have unique canonical paths. Removing each match proves multiplicity
// and comparing the complete descriptor also checks inherited row assignments.
fn additions(
    io: &dyn ObjectIO,
    parent: &[ManifestFile],
    child: &[ManifestFile],
    id: i64,
) -> Result<Option<Vec<ManifestFile>>> {
    let mut retained = BTreeMap::new();
    for m in parent {
        if retained
            .insert(io.object_key(&m.manifest_path)?, m)
            .is_some()
        {
            return Ok(None);
        }
    }
    let mut seen_added = BTreeSet::new();
    let mut added = Vec::new();
    for m in child {
        let key = io.object_key(&m.manifest_path)?;
        if let Some(old) = retained.remove(&key) {
            if old != m {
                return Ok(None);
            }
        } else if m.added_snapshot_id == id
            && m.existing_files_count == 0
            && m.deleted_files_count == 0
            && m.existing_rows_count == 0
            && m.deleted_rows_count == 0
            && seen_added.insert(key)
        {
            added.push(m.clone());
        } else {
            return Ok(None);
        }
    }
    if !retained.is_empty() {
        return Ok(None);
    }
    // Never skip live data manifests when adding new data manifests (`content == 0`):
    // skipping `M_cur` would miss duplicate live file paths across `parent` and `child`
    // (`Fast != Strict`), risking publication of an unreadable snapshot. Fall through to
    // Tier 2b (`O(M_cur + ΔM)`). Only empty commits and pure delete-manifest additions
    // (`content == 1`, which still load all retained delete manifests) stay on this fast path.
    if added.iter().any(|m| m.content == 0) {
        return Ok(None);
    }
    if added.iter().any(|m| m.content == 1) {
        added.extend(parent.iter().filter(|m| m.content == 1).cloned());
    }
    Ok(Some(added))
}

fn all_retained_from_parent(
    io: &dyn ObjectIO,
    parent: &[ManifestFile],
    child: &[ManifestFile],
    child_id: i64,
) -> Result<bool> {
    let parent_keys: BTreeSet<String> = parent
        .iter()
        .map(|m| io.object_key(&m.manifest_path))
        .collect::<Result<_>>()?;
    for m in child {
        if m.added_snapshot_id != child_id
            && !parent_keys.contains(&io.object_key(&m.manifest_path)?)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn may_need_full_history(err: &CatalogStoreError) -> bool {
    err.is_history_validation()
}

fn validate_snapshots(
    io: &dyn ObjectIO,
    prior: Option<&TableMetadata>,
    next: &TableMetadata,
    incremental: bool,
) -> Result<()> {
    let mut history = manifest::AllocationHistory::default();
    let mut positions = PositionHistory::default();
    // Read each immutable snapshot once. Use the prior schema and specs for
    // expired objects whose definitions may also be pruned by this commit.
    let mut snapshots = Vec::new();
    if let Some(prior) = prior {
        for s in prior.snapshots().values() {
            let table = if next.snapshots().contains_key(&s.snapshot_id) {
                next
            } else {
                prior
            };
            snapshots.push((s, table, true));
        }
    }
    for s in next.snapshots().values() {
        if !prior.is_some_and(|p| p.snapshots().contains_key(&s.snapshot_id)) {
            snapshots.push((s, next, false));
        }
    }
    let lookup = |id: i64| {
        next.snapshots()
            .get(&id)
            .or_else(|| prior?.snapshots().get(&id))
    };
    for (s, _, _) in &snapshots {
        if let Some(parent) = s.parent_snapshot_id.and_then(lookup) {
            ensure!(
                parent.sequence_number < s.sequence_number,
                "invalid parent sequence"
            );
        }
    }
    let mut lists = Lists::default();
    let mut deltas = BTreeMap::new();
    let mut tier2b_skipped_ancestors = false;
    if let Some(p) = prior.filter(|p| incremental && manifest::retains_branch_heads(p, next)) {
        let new: Vec<_> = snapshots
            .iter()
            .filter(|(_, _, published)| !published)
            .map(|(s, _, _)| *s)
            .collect();
        if new.is_empty() {
            return Ok(());
        }
        // Single-snapshot commits advancing an already-published branch head only need
        // `parent` + `s` (or all prior branch heads on multi-branch tables), never the
        // full S-snapshot history, because `prior` is immutable and already validated
        // under the same schema & format version.
        if new.len() == 1
            && (p.json()["schemas"]
                .as_array()
                .is_some_and(|schemas| schemas.len() == 1)
                || p.snapshots().values().all(|s| s.schema_id.is_some()))
        {
            let s = new[0];
            let heads = p.branch_heads();
            if let Some(parent) = s.parent_snapshot_id.and_then(|id| p.snapshots().get(&id))
                && heads.contains(&parent.snapshot_id)
            {
                lists.load(io, [parent, s])?;
                if !s.summary.contains_key("gooseflow.manifests-crc32")
                    && let Some(delta) =
                        additions(io, lists.get(parent), lists.get(s), s.snapshot_id)?
                {
                    // Tier 2a (O(ΔM)): empty snapshot or pure delete/DV manifest addition —
                    // read only new delete manifests plus all retained delete manifests.
                    history.seed_writers(p);
                    deltas.insert(s.snapshot_id, delta);
                    snapshots.retain(|(_, _, published)| !published);
                } else if all_retained_from_parent(
                    io,
                    lists.get(parent),
                    lists.get(s),
                    s.snapshot_id,
                )? {
                    // Tier 2b (O(M_cur + ΔM)): data append / manifest merge / compaction /
                    // DML / rewrite — validate `s` strictly against published branch head(s)
                    // without rescanning historical snapshots S_1..S_{S-2}.
                    history.seed_writers(p);
                    tier2b_skipped_ancestors = p.snapshots().len() > heads.len();
                    snapshots.retain(|(snap, _, _)| {
                        heads.contains(&snap.snapshot_id) || snap.snapshot_id == s.snapshot_id
                    });
                }
            }
        }
    }
    snapshots.sort_unstable_by_key(|(s, _, _)| s.sequence_number);
    lists.load(io, snapshots.iter().map(|(s, _, _)| *s))?;
    let selected = |s: &Snapshot| {
        deltas
            .get(&s.snapshot_id)
            .map_or_else(|| lists.get(s), Vec::as_slice)
    };
    let objects = fetch(
        io,
        snapshots
            .iter()
            .flat_map(|(s, _, _)| selected(s))
            .map(|m| m.manifest_path.as_str()),
    )?;
    let run = (|| -> Result<()> {
        for (s, table, published) in snapshots {
            let list = selected(s);
            let decoded = decode(io, table, s, list, &objects)?;
            if !deltas.is_empty() {
                // Retained deletes have already passed publication checks. Seed
                // their provenance before checking additions against them.
                let split = list.partition_point(|m| m.added_snapshot_id == s.snapshot_id);
                let count: usize = list[..split]
                    .iter()
                    .map(|m| m.added_files_count as usize)
                    .sum();
                let (_, retained) = decoded.entries.split_at(count);
                if !retained.is_empty() {
                    let parent = s.parent_snapshot_id.and_then(lookup).unwrap();
                    positions.observe(parent, &list[split..], retained, true, next.format())?;
                }
            }
            history.observe_decoded(prior, s, list, &decoded)?;
            positions.observe(s, list, &decoded.entries, published, next.format())?;
        }
        Ok(history.validate_writers(prior, next)?)
    })();
    match run {
        Ok(()) => Ok(()),
        Err(err) if tier2b_skipped_ancestors && may_need_full_history(&err) => {
            // Valid commits that reference a skipped non-head ancestor (e.g., revert/cherry-pick
            // or multi-branch v2->v3 upgrade donor copy) fall back to full-history validation to
            // maintain exact behavioral parity with `strict_history_validation = true`.
            validate_snapshots(io, prior, next, false)
        }
        Err(err) => Err(err),
    }
}

fn validate_transition_with_options(
    io: &dyn ObjectIO,
    prior: Option<&TableMetadata>,
    next: &TableMetadata,
    options: &CommitOptions,
) -> Result<()> {
    next.validate_schema_transition(prior)?;
    let mut incremental = false;
    if let Some(prior) = prior {
        ensure!(
            prior.json()["table-uuid"] == next.json()["table-uuid"]
                && prior.format() <= next.format()
                && prior.next_row_id() <= next.next_row_id(),
            "table identity or row cursor changed"
        );
        incremental = validate_ids(prior, next)?
            && !options.strict_history_validation
            && prior.schema_id() == next.schema_id()
            && prior.json()["schemas"] == next.json()["schemas"]
            && prior.format() == next.format();
        let last = prior.json()["last-sequence-number"].as_u64().unwrap();
        ensure!(
            next.json()["last-sequence-number"].as_u64().unwrap() >= last,
            "sequence regression"
        );
        for s in next.snapshots().values() {
            if !prior.snapshots().contains_key(&s.snapshot_id) {
                if next.format() == 3
                    && let Some(parent) = s.parent_snapshot_id
                {
                    ensure!(
                        prior.snapshots().contains_key(&parent)
                            || next.snapshots().contains_key(&parent),
                        "unknown parent of new snapshot"
                    );
                }
                ensure!(
                    s.sequence_number > last
                        && (next.format() == 2
                            || s.first_row_id
                                .is_some_and(|v| v >= prior.next_row_id().unwrap_or(0))),
                    "unreserved snapshot"
                );
            }
        }
    }
    validate_snapshots(io, prior, next, incremental)
}

/// Validate retained allocations on all branches before CAS. The version read here
/// is advisory. The adapter must repeat the version check under its write lock.
///
/// Uses [`Catalog::default_write_origin`] (which defaults to [`WriteOrigin::Adhoc`])
/// so existing callers are automatically prevented from mutating `goose.managed_by`
/// tables unless the catalog handle carries an authorized origin. Use
/// [`commit_with_options`] to supply an explicit [`WriteOrigin`].
pub fn commit(
    catalog: &dyn Catalog,
    requirement: CommitRequirement<'_>,
    next: &TableMetadata,
) -> Result<CommitOutcome> {
    let options = CommitOptions::new().with_write_origin(catalog.default_write_origin());
    commit_with_options(catalog, requirement, next, &options)
}

/// Like [`commit`], with explicit [`CommitOptions`] (for example a managed
/// [`WriteOrigin`] or operator override).
pub fn commit_with_options(
    catalog: &dyn Catalog,
    requirement: CommitRequirement<'_>,
    next: &TableMetadata,
    options: &CommitOptions,
) -> Result<CommitOutcome> {
    let expected = match requirement {
        CommitRequirement::Create => None,
        CommitRequirement::Version(v) => Some(v),
    };
    let loaded = catalog.load_for_commit()?;
    if loaded.as_ref().map(|base| base.version.as_str()) != expected {
        return Ok(CommitOutcome::Conflict);
    }
    commit_loaded(catalog, loaded, next, options)
}

fn commit_loaded(
    catalog: &dyn Catalog,
    loaded: Option<CommitBase<'_>>,
    next: &TableMetadata,
    options: &CommitOptions,
) -> Result<CommitOutcome> {
    ensure!(
        catalog.same_location(next.json()["location"].as_str().unwrap())?,
        "wrong table location"
    );
    let prior = loaded.as_ref().map(|base| &base.metadata);
    let table_name = catalog.table_name();
    if let Some(prior_meta) = prior {
        check_managed_table_write(&table_name, prior_meta, &options.write_origin)?;
    }
    check_managed_table_write(&table_name, next, &options.write_origin)?;
    validate_transition_with_options(catalog, prior, next, options)?;
    let result = match loaded {
        Some(base) => (base.publish)(&base.version, &base.metadata, next, options),
        None => catalog.compare_and_swap_with_options(None, &next.to_bytes()?, options),
    };
    match result {
        Ok(version) => Ok(CommitOutcome::Published(version)),
        Err(e) if e.is::<Conflict>() => Ok(CommitOutcome::Conflict),
        Err(e) => Err(e),
    }
}

/// Rebuild on a definitive conflict only. An uncertain publication must be
/// reconciled by reloading the catalog and inspecting the intended snapshot.
///
/// Uses [`Catalog::default_write_origin`] (which defaults to [`WriteOrigin::Adhoc`]);
/// use [`update_with_options`] to supply an explicit [`WriteOrigin`].
pub fn update(
    catalog: &dyn Catalog,
    retries: usize,
    build: impl FnMut(Option<&TableMetadata>) -> Result<TableMetadata>,
) -> Result<CommitOutcome> {
    let options = CommitOptions::new().with_write_origin(catalog.default_write_origin());
    update_with_options(catalog, retries, &options, build)
}

/// Like [`update`], enforcing the ownership fence using `options.write_origin`.
pub fn update_with_options(
    catalog: &dyn Catalog,
    retries: usize,
    options: &CommitOptions,
    mut build: impl FnMut(Option<&TableMetadata>) -> Result<TableMetadata>,
) -> Result<CommitOutcome> {
    for attempt in 0..=retries {
        let loaded = catalog.load_for_commit()?;
        let prior = loaded.as_ref().map(|base| &base.metadata);
        if let Some(prior_meta) = prior {
            check_managed_table_write(&catalog.table_name(), prior_meta, &options.write_origin)?;
        }
        let next = build(prior)?;
        let result = if catalog.revalidate_before_commit() {
            let requirement = loaded.as_ref().map_or(CommitRequirement::Create, |base| {
                CommitRequirement::Version(&base.version)
            });
            commit_with_options(catalog, requirement, &next, options)?
        } else {
            commit_loaded(catalog, loaded, &next, options)?
        };
        if result != CommitOutcome::Conflict || attempt == retries {
            return Ok(result);
        }
    }
    unreachable!()
}
#[derive(Debug)]
pub struct Conflict;

impl std::fmt::Display for Conflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("catalog version changed")
    }
}
impl std::error::Error for Conflict {}

/// Publication may have succeeded. Reconcile against the catalog before retrying.
#[derive(Debug)]
pub struct DurabilityUncertain;
impl std::fmt::Display for DurabilityUncertain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("metadata publication or durability is uncertain")
    }
}
impl std::error::Error for DurabilityUncertain {}
