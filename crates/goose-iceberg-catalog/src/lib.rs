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
//! # Ok::<(), anyhow::Error>(())
//! ```
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::location::object_key;
use goose_iceberg_spec::manifest;

pub mod governance;
#[cfg(any(feature = "rest", feature = "s3-tables"))]
mod http;
pub mod ownership;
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
pub mod retention;
#[cfg(feature = "rest")]
pub use rest::RestCatalog;
pub mod s3_cas;
pub use s3_cas::CasObjectStore;
pub use s3_cas::ConditionalWrite;
pub use s3_cas::Namespace;
pub use s3_cas::S3CasCatalog;
pub use s3_cas::S3CasError;
pub use s3_cas::S3CasTableHandle;
pub use s3_cas::TableIdent;
pub use s3_cas::VersionedObject;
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
    /// Never replace an existing object with different bytes.
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()>;
}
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
    Ok(load_snapshot(io, table, snapshot)?.1.entries)
}

fn load_snapshot(
    io: &dyn ObjectIO,
    table: &TableMetadata,
    snapshot: &Snapshot,
) -> Result<(Vec<manifest::ManifestFile>, manifest::DecodedSnapshot)> {
    io.validate_object_path(&snapshot.manifest_list)?;
    let list = io.get(&snapshot.manifest_list)?;
    let mut objects = BTreeMap::new();
    let manifests = manifest::decode_list(snapshot, &list)?;
    for m in &manifests {
        io.validate_object_path(&m.manifest_path)?;
        let data = io.get(&m.manifest_path)?;
        ensure!(
            data.len() as u64 == m.manifest_length,
            "wrong manifest length"
        );
        objects.insert(m.manifest_path.clone(), data);
    }
    let decoded = manifest::decode_with_writers(table, snapshot, &list, &objects)?;
    for entry in &decoded.entries {
        io.validate_object_path(&entry.path)?;
        if let Some(target) = &entry.reference {
            io.validate_object_path(target)?;
        }
    }
    Ok((manifests, decoded))
}

fn validate_ids(prior: &TableMetadata, next: &TableMetadata) -> Result<()> {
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
        let old: BTreeMap<_, _> = prior.json()[list]
            .as_array()
            .into_iter()
            .flatten()
            .map(|item| (item[key].as_u64().unwrap(), item))
            .collect();
        for item in next.json()[list].as_array().into_iter().flatten() {
            let id = item[key].as_u64().unwrap();
            ensure!(
                old.get(&id).is_none_or(|previous| *previous == item),
                "incompatible reuse of {key} {id}"
            );
        }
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
    Ok(())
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
                if !can_add && !expired_origin {
                    ensure!(
                        self.files.get(&file.path) == Some(&file),
                        "unpublished position delete, merge new positions into a replacement Puffin deletion vector"
                    );
                } else {
                    // Only a v2 origin or a published snapshot with an expired
                    // origin may establish a file's provenance.
                    let old = self
                        .files
                        .entry(file.path.clone())
                        .or_insert_with(|| file.clone());
                    ensure!(*old == file, "inconsistent position delete file history");
                }
                if !published || self.snapshots.contains(&m.added_snapshot_id) {
                    ensure!(
                        m.added_snapshot_id == s.snapshot_id
                            || self.manifests.get(&manifest) == Some(&origin),
                        "unpublished position delete manifest"
                    );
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

fn validate_snapshots(
    io: &dyn ObjectIO,
    prior: Option<&TableMetadata>,
    next: &TableMetadata,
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
    snapshots.sort_unstable_by_key(|(s, _, _)| s.sequence_number);
    for (s, table, published) in snapshots {
        // The union can expose a parent link that neither metadata version
        // could check alone, for example an expired ID being reintroduced.
        if let Some(parent) = s
            .parent_snapshot_id
            .and_then(|id| next.snapshots().get(&id))
        {
            ensure!(
                parent.sequence_number < s.sequence_number,
                "invalid parent sequence"
            );
        }
        let (list, decoded) = load_snapshot(io, table, s)?;
        history.observe_decoded(prior, s, &list, &decoded)?;
        positions.observe(s, &list, &decoded.entries, published, next.format())?;
    }
    history.validate_writers(prior, next)
}

pub(crate) fn validate_transition(
    io: &dyn ObjectIO,
    prior: Option<&TableMetadata>,
    next: &TableMetadata,
) -> Result<()> {
    next.validate_schema_transition(prior)?;
    if let Some(prior) = prior {
        ensure!(
            prior.json()["table-uuid"] == next.json()["table-uuid"]
                && prior.format() <= next.format()
                && prior.next_row_id() <= next.next_row_id(),
            "table identity or row cursor changed"
        );
        validate_ids(prior, next)?;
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
    validate_snapshots(io, prior, next)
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
    let loaded = catalog.load()?;
    if loaded.as_ref().map(|(v, _)| v.as_str()) != expected {
        return Ok(CommitOutcome::Conflict);
    }
    ensure!(
        catalog.same_location(next.json()["location"].as_str().unwrap())?,
        "wrong table location"
    );
    let prior = loaded
        .map(|(_, bytes)| TableMetadata::parse(&bytes))
        .transpose()?;
    let table_name = catalog.table_name();
    if let Some(prior_meta) = prior.as_ref() {
        check_managed_table_write(&table_name, prior_meta, &options.write_origin)?;
    }
    check_managed_table_write(&table_name, next, &options.write_origin)?;
    validate_transition(catalog, prior.as_ref(), next)?;
    match catalog.compare_and_swap_with_options(expected, &next.to_bytes()?, options) {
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
        let loaded = catalog.load()?;
        let prior = loaded
            .as_ref()
            .map(|(_, bytes)| TableMetadata::parse(bytes))
            .transpose()?;
        if let Some(prior_meta) = prior.as_ref() {
            check_managed_table_write(&catalog.table_name(), prior_meta, &options.write_origin)?;
        }
        let requirement = loaded.as_ref().map_or(CommitRequirement::Create, |(v, _)| {
            CommitRequirement::Version(v)
        });
        let result = commit_with_options(catalog, requirement, &build(prior.as_ref())?, options)?;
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
