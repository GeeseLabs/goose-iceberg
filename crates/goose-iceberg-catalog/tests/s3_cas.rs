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

#[macro_use]
#[path = "common/view_fence.rs"]
mod view_fence;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use anyhow::Result;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::Catalog;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::CommitOutcome;
use goose_iceberg_catalog::CommitRequirement;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::DurabilityUncertain;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::ViewCatalog;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::commit;
use goose_iceberg_catalog::commit_with_options;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_catalog::update;
use goose_iceberg_catalog::update_with_options;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewRepresentation;
use goose_iceberg_spec::manifest;

const WAREHOUSE: &str = "s3://lake/warehouse";

type PutHook = Box<dyn FnOnce(&InMemoryCasStore, &str) + Send>;

#[derive(Default)]
struct StoreState {
    objects: BTreeMap<String, (String, Vec<u8>)>,
    next_etag: u64,
    fail_next_put_if_match_after_write: bool,
    fail_next_put_if_not_exists_after_write: Option<String>,
    after_put_if_not_exists: Option<(String, PutHook)>,
    before_delete_if_match: Option<(String, PutHook)>,
}

#[derive(Default)]
struct InMemoryCasStore {
    state: Mutex<StoreState>,
    if_match_conflicts: AtomicU64,
    if_none_match_conflicts: AtomicU64,
}

impl InMemoryCasStore {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn count_metadata_files(&self, table_location: &str) -> usize {
        let prefix = format!("{table_location}/metadata/v");
        let guard = self.state.lock().unwrap();
        guard
            .objects
            .keys()
            .filter(|k| k.starts_with(&prefix) && k.ends_with(".metadata.json"))
            .count()
    }

    fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    fn fail_next_put_if_match_after_write(&self) {
        self.state
            .lock()
            .unwrap()
            .fail_next_put_if_match_after_write = true;
    }

    fn fail_next_put_if_not_exists_after_write(&self, suffix: impl Into<String>) {
        self.state
            .lock()
            .unwrap()
            .fail_next_put_if_not_exists_after_write = Some(suffix.into());
    }

    fn on_after_put_if_not_exists(&self, path_suffix: impl Into<String>, hook: PutHook) {
        self.state.lock().unwrap().after_put_if_not_exists = Some((path_suffix.into(), hook));
    }

    fn on_before_delete_if_match(&self, path_suffix: impl Into<String>, hook: PutHook) {
        self.state.lock().unwrap().before_delete_if_match = Some((path_suffix.into(), hook));
    }
}

impl ObjectIO for InMemoryCasStore {
    fn validate_object_path(&self, path: &str) -> goose_iceberg_catalog::Result<()> {
        if !path.starts_with("s3://lake/") || path.contains("..") {
            return Err(goose_iceberg_catalog::CatalogStoreError::invalid_input(
                format!("invalid object path: {path}"),
            ));
        }
        Ok(())
    }

    fn get(&self, path: &str) -> goose_iceberg_catalog::Result<Vec<u8>> {
        let guard = self.state.lock().unwrap();
        match guard.objects.get(path) {
            Some((_, bytes)) => Ok(bytes.clone()),
            None => Err(goose_iceberg_catalog::CatalogStoreError::not_found(
                format!("not found: {path}"),
            )),
        }
    }

    fn put(&self, path: &str, bytes: &[u8]) -> goose_iceberg_catalog::Result<()> {
        self.validate_object_path(path)?;
        let mut guard = self.state.lock().unwrap();
        if let Some((_, existing)) = guard.objects.get(path) {
            if existing.as_slice() == bytes {
                return Ok(());
            }
            return Err(goose_iceberg_catalog::CatalogStoreError::conflict(format!(
                "immutable object already exists: {path}"
            )));
        }
        guard.next_etag += 1;
        let etag = format!("\"etag-{}\"", guard.next_etag);
        guard
            .objects
            .insert(path.to_owned(), (etag, bytes.to_vec()));
        Ok(())
    }
}

impl CasObjectStore for InMemoryCasStore {
    fn get_with_etag(&self, path: &str) -> goose_iceberg_catalog::Result<Option<VersionedObject>> {
        self.validate_object_path(path)?;
        let guard = self.state.lock().unwrap();
        Ok(guard
            .objects
            .get(path)
            .map(|(etag, bytes)| VersionedObject {
                etag: etag.clone(),
                bytes: bytes.clone(),
            }))
    }

    fn put_if_not_exists(
        &self,
        path: &str,
        bytes: &[u8],
    ) -> goose_iceberg_catalog::Result<ConditionalWrite> {
        self.validate_object_path(path)?;
        let mut hook = None;
        let result = {
            let mut guard = self.state.lock().unwrap();
            if guard.objects.contains_key(path) {
                self.if_none_match_conflicts.fetch_add(1, Ordering::Relaxed);
                return Ok(ConditionalWrite::PreconditionFailed);
            }
            guard.next_etag += 1;
            let etag = format!("\"etag-{}\"", guard.next_etag);
            guard
                .objects
                .insert(path.to_owned(), (etag.clone(), bytes.to_vec()));
            if let Some(suffix) = guard.fail_next_put_if_not_exists_after_write.as_deref()
                && path.ends_with(suffix)
            {
                guard.fail_next_put_if_not_exists_after_write = None;
                return Err(goose_iceberg_catalog::CatalogStoreError::transport(
                    "simulated transport reset after server write",
                ));
            }
            if let Some((suffix, _)) = guard.after_put_if_not_exists.as_ref()
                && path.ends_with(suffix)
            {
                hook = guard.after_put_if_not_exists.take().map(|(_, h)| h);
            }
            ConditionalWrite::Written { etag }
        };
        if let Some(h) = hook {
            h(self, path);
        }
        Ok(result)
    }

    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> goose_iceberg_catalog::Result<ConditionalWrite> {
        self.validate_object_path(path)?;
        let mut guard = self.state.lock().unwrap();
        match guard.objects.get(path) {
            Some((current_etag, _)) if current_etag == expected_etag => {
                guard.next_etag += 1;
                let etag = format!("\"etag-{}\"", guard.next_etag);
                guard
                    .objects
                    .insert(path.to_owned(), (etag.clone(), bytes.to_vec()));
                if guard.fail_next_put_if_match_after_write {
                    guard.fail_next_put_if_match_after_write = false;
                    return Err(goose_iceberg_catalog::CatalogStoreError::timeout(
                        "simulated transport timeout after server CAS write",
                    ));
                }
                Ok(ConditionalWrite::Written { etag })
            }
            _ => {
                self.if_match_conflicts.fetch_add(1, Ordering::Relaxed);
                Ok(ConditionalWrite::PreconditionFailed)
            }
        }
    }

    fn delete(&self, path: &str) -> goose_iceberg_catalog::Result<()> {
        self.validate_object_path(path)?;
        self.state.lock().unwrap().objects.remove(path);
        Ok(())
    }

    fn delete_if_match(
        &self,
        path: &str,
        expected_etag: &str,
    ) -> goose_iceberg_catalog::Result<ConditionalWrite> {
        self.validate_object_path(path)?;
        if expected_etag.is_empty() {
            return Err(goose_iceberg_catalog::CatalogStoreError::invalid_input(
                "expected ETag cannot be empty",
            ));
        }
        let hook = {
            let mut guard = self.state.lock().unwrap();
            if let Some((suffix, _)) = guard.before_delete_if_match.as_ref()
                && path.ends_with(suffix)
            {
                guard.before_delete_if_match.take().map(|(_, h)| h)
            } else {
                None
            }
        };
        if let Some(h) = hook {
            h(self, path);
        }
        let mut guard = self.state.lock().unwrap();
        match guard.objects.get(path) {
            Some((current_etag, _)) if current_etag == expected_etag => {
                guard.objects.remove(path);
                Ok(ConditionalWrite::Written {
                    etag: expected_etag.to_owned(),
                })
            }
            _ => {
                self.if_match_conflicts.fetch_add(1, Ordering::Relaxed);
                Ok(ConditionalWrite::PreconditionFailed)
            }
        }
    }

    fn list_prefix(&self, prefix: &str) -> goose_iceberg_catalog::Result<Vec<String>> {
        let guard = self.state.lock().unwrap();
        Ok(guard
            .objects
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}

fn empty_metadata(location: &str, uuid: &str) -> goose_iceberg_catalog::Result<TableMetadata> {
    Ok(TableMetadata::new(
        3,
        uuid,
        location,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )?)
}

fn append_snapshot(
    io: &dyn ObjectIO,
    prior: &TableMetadata,
    snapshot_id: i64,
    attempt: usize,
    extra_summary: &[(&str, &str)],
) -> goose_iceberg_catalog::Result<TableMetadata> {
    let location = prior.json()["location"].as_str().unwrap();
    let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
    let base = format!("{location}/metadata/snap-{snapshot_id}-{attempt}");
    let mut summary = BTreeMap::from([("operation".to_owned(), "append".to_owned())]);
    for (k, v) in extra_summary {
        summary.insert((*k).to_owned(), (*v).to_owned());
    }
    let mut snap = Snapshot {
        snapshot_id,
        parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 1_700_000_000_000 + snapshot_id,
        manifest_list: format!("{base}.list"),
        summary,
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let data = Entry {
        path: format!("{location}/data/part-{snapshot_id}-{attempt}.parquet"),
        size: 64,
        snapshot: snapshot_id,
        count: 10,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };
    let (m, manifest_bytes) =
        manifest::encode_manifest(prior, &snap, format!("{base}.avro"), &[data], &[], [7; 16])?;
    io.put(&m.manifest_path, &manifest_bytes)?;
    let mut list = [m];
    manifest::allocate_list(prior, &mut snap, &mut list)?;
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [9; 16])?,
    )?;
    Ok(prior.with_snapshot(&snap)?)
}

#[test]
fn namespace_crud_nested_and_properties() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store)?;

    assert!(Namespace::new(Vec::<String>::new()).is_err());
    assert!(Namespace::single("").is_err());
    assert!(Namespace::single("bad\0name").is_err());

    let root_ns = Namespace::single("analytics")?;
    let dotted_ns = Namespace::single("analytics.v1")?;
    let nested_ns = Namespace::new(["analytics", "prod"])?;
    let orphan_nested = Namespace::new(["missing", "child"])?;

    let err = catalog
        .create_namespace(&orphan_nested, BTreeMap::new())
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::NamespaceNotFound(Namespace::single(
            "missing"
        )?))
    );

    let created = catalog.create_namespace(
        &root_ns,
        BTreeMap::from([
            ("owner".into(), "data".into()),
            ("tier".into(), "gold".into()),
        ]),
    )?;
    assert_eq!(created.properties["owner"], "data");
    assert!(catalog.namespace_exists(&root_ns)?);

    let dup = catalog
        .create_namespace(&root_ns, BTreeMap::new())
        .unwrap_err();
    assert_eq!(
        dup.downcast_ref::<S3CasError>(),
        Some(&S3CasError::NamespaceAlreadyExists(root_ns.clone()))
    );

    catalog.create_namespace(&dotted_ns, BTreeMap::new())?;
    catalog.create_namespace(&nested_ns, BTreeMap::new())?;

    assert_eq!(
        catalog.list_namespaces(None)?,
        vec![root_ns.clone(), dotted_ns.clone()]
    );
    assert_eq!(
        catalog.list_namespaces(Some(&root_ns))?,
        vec![nested_ns.clone()]
    );

    // Update properties and verify overlap rejection.
    assert!(
        catalog
            .update_namespace_properties(
                &root_ns,
                BTreeMap::from([("owner".into(), "x".into())]),
                &["owner".into()],
            )
            .is_err()
    );
    let updated = catalog.update_namespace_properties(
        &root_ns,
        BTreeMap::from([
            ("owner".into(), "platform".into()),
            ("env".into(), "prod".into()),
        ]),
        &["tier".into(), "absent".into()],
    )?;
    assert_eq!(updated.removed, vec!["tier"]);
    assert_eq!(updated.missing, vec!["absent"]);
    assert_eq!(
        catalog.load_namespace_properties(&root_ns)?,
        BTreeMap::from([
            ("env".into(), "prod".into()),
            ("owner".into(), "platform".into()),
        ])
    );

    // Non-empty namespace (child namespace) cannot be dropped.
    let err = catalog.drop_namespace(&root_ns).unwrap_err();
    assert_eq!(
        err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::NamespaceNotEmpty(root_ns.clone()))
    );

    // Non-empty namespace (contains a table) cannot be dropped.
    let ident = TableIdent::new(nested_ns.clone(), "events")?;
    let loc = catalog.default_table_location(&ident)?;
    let meta = empty_metadata(&loc, "11111111-1111-4111-8111-111111111111")?;
    catalog.create_table(&ident, &meta)?;
    let err = catalog.drop_namespace(&nested_ns).unwrap_err();
    assert_eq!(
        err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::NamespaceNotEmpty(nested_ns.clone()))
    );

    catalog.drop_table(&ident, true)?;
    catalog.drop_namespace(&nested_ns)?;
    catalog.drop_namespace(&root_ns)?;
    assert!(!catalog.namespace_exists(&root_ns)?);

    let err = catalog.drop_namespace(&root_ns).unwrap_err();
    assert_eq!(
        err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::NamespaceNotFound(root_ns))
    );
    Ok(())
}

#[test]
fn table_crud_summary_roundtrip_and_orphan_cleanup() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("warehouse_ns")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns.clone(), "orders.v1")?;
    let sibling = TableIdent::new(ns.clone(), "customers")?;
    let loc = catalog.default_table_location(&ident)?;
    let sibling_loc = catalog.default_table_location(&sibling)?;

    let v1 = empty_metadata(&loc, "22222222-2222-4222-8222-222222222222")?;
    let created = catalog.create_table(&ident, &v1)?;
    assert_eq!(created.pointer.metadata_version, 1);
    assert!(catalog.table_exists(&ident)?);
    assert_eq!(store.count_metadata_files(&loc), 1);

    // Duplicate create fails closed and deletes its staged orphan metadata file.
    let dup_err = catalog.create_table(&ident, &v1).unwrap_err();
    assert_eq!(
        dup_err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::TableAlreadyExists(ident.clone()))
    );
    assert_eq!(store.count_metadata_files(&loc), 1);

    // Commit with custom snapshot.summary entries and verify verbatim preservation.
    let v2 = append_snapshot(
        store.as_ref(),
        &created.metadata,
        101,
        0,
        &[
            ("custom.watermark", "2026-12-17T00:00:00Z"),
            ("custom.batch-id", "batch-42"),
        ],
    )?;
    let committed = catalog.commit_table(&ident, &created.etag, &v2)?;
    assert_eq!(committed.pointer.metadata_version, 2);
    assert_eq!(
        committed.pointer.previous_metadata_location.as_deref(),
        Some(created.pointer.metadata_location.as_str())
    );
    assert_eq!(store.count_metadata_files(&loc), 2);

    let reloaded = catalog.load_table(&ident)?;
    let snap = reloaded.metadata.current().unwrap();
    assert_eq!(snap.snapshot_id, 101);
    assert_eq!(snap.summary["operation"], "append");
    assert_eq!(snap.summary["custom.watermark"], "2026-12-17T00:00:00Z");
    assert_eq!(snap.summary["custom.batch-id"], "batch-42");

    // Stale ETag commit fails with CommitConflict, leaves pointer untouched and 0 orphans.
    let stale_v3 = append_snapshot(store.as_ref(), &reloaded.metadata, 102, 0, &[])?;
    let conflict = catalog
        .commit_table(&ident, &created.etag, &stale_v3)
        .unwrap_err();
    assert_eq!(
        conflict.downcast_ref::<S3CasError>(),
        Some(&S3CasError::CommitConflict {
            table: ident.clone(),
            expected_etag: Some(created.etag.clone()),
        })
    );
    assert_eq!(catalog.load_table(&ident)?.pointer.metadata_version, 2);
    assert_eq!(store.count_metadata_files(&loc), 2);

    // Create sibling table and list tables.
    let sibling_meta = empty_metadata(&sibling_loc, "33333333-3333-4333-8333-333333333333")?;
    catalog.create_table(&sibling, &sibling_meta)?;
    assert_eq!(
        catalog.list_tables(&ns)?,
        vec![sibling.clone(), ident.clone()]
    );

    // Drop with purge removes table files but preserves sibling table and catalog namespace.
    catalog.drop_table(&ident, true)?;
    assert!(!catalog.table_exists(&ident)?);
    assert_eq!(store.count_metadata_files(&loc), 0);
    assert!(catalog.table_exists(&sibling)?);
    assert_eq!(store.count_metadata_files(&sibling_loc), 1);

    // Second drop returns TableNotFound.
    let drop_again = catalog.drop_table(&ident, false).unwrap_err();
    assert_eq!(
        drop_again.downcast_ref::<S3CasError>(),
        Some(&S3CasError::TableNotFound(ident))
    );
    Ok(())
}

#[test]
fn eight_concurrent_writers_linearizable_zero_lost_writes() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("bench")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns, "concurrent_events")?;
    let loc = catalog.default_table_location(&ident)?;
    let v1 = empty_metadata(&loc, "44444444-4444-4444-8444-444444444444")?;
    catalog.create_table(&ident, &v1)?;

    const WRITERS: usize = 8;
    const COMMITS_PER_WRITER: usize = 4;
    let barrier = Barrier::new(WRITERS);

    std::thread::scope(|s| -> Result<()> {
        let mut handles = Vec::with_capacity(WRITERS);
        for worker in 0..WRITERS {
            let catalog = catalog.clone();
            let ident = ident.clone();
            let store = store.clone();
            let barrier = &barrier;
            handles.push(s.spawn(move || -> Result<()> {
                barrier.wait();
                for step in 0..COMMITS_PER_WRITER {
                    let snapshot_id = (worker as i64) * 100 + (step as i64) + 1;
                    let mut attempt = 0usize;
                    loop {
                        let loaded = catalog.load_table(&ident)?;
                        let next = append_snapshot(
                            store.as_ref(),
                            &loaded.metadata,
                            snapshot_id,
                            attempt,
                            &[("worker", &worker.to_string())],
                        )?;
                        match catalog.commit_table(&ident, &loaded.etag, &next) {
                            Ok(_) => break,
                            Err(err)
                                if matches!(
                                    err.downcast_ref::<S3CasError>(),
                                    Some(S3CasError::CommitConflict { .. })
                                ) =>
                            {
                                attempt += 1;
                                assert!(attempt < 256, "exceeded retry budget");
                            }
                            Err(err) => return Err(err.into()),
                        }
                    }
                }
                Ok(())
            }));
        }
        for h in handles {
            h.join().expect("writer thread panicked")?;
        }
        Ok(())
    })?;

    let final_table = catalog.load_table(&ident)?;
    let expected_commits = (WRITERS * COMMITS_PER_WRITER) as u64;
    assert_eq!(final_table.pointer.metadata_version, 1 + expected_commits);
    assert_eq!(
        final_table.metadata.snapshots().len(),
        WRITERS * COMMITS_PER_WRITER
    );

    // Every single commit survived with strictly monotonic sequence numbers 1..=32.
    let mut seqs = BTreeSet::new();
    for worker in 0..WRITERS {
        for step in 0..COMMITS_PER_WRITER {
            let snapshot_id = (worker as i64) * 100 + (step as i64) + 1;
            let snap = final_table
                .metadata
                .snapshots()
                .get(&snapshot_id)
                .unwrap_or_else(|| panic!("lost snapshot {snapshot_id}"));
            assert_eq!(snap.summary["worker"], worker.to_string());
            seqs.insert(snap.sequence_number);
        }
    }
    assert_eq!(
        seqs.into_iter().collect::<Vec<_>>(),
        (1..=expected_commits).collect::<Vec<_>>()
    );

    // Contention actually occurred and every failed attempt cleaned up its orphan metadata JSON.
    assert_eq!(
        store.count_metadata_files(&loc),
        (1 + expected_commits) as usize
    );
    Ok(())
}

#[test]
fn eight_concurrent_writers_via_catalog_trait_update_and_retry_exhaustion() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("trait_ns")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns, "shared")?;
    let loc = catalog.default_table_location(&ident)?;
    let handle = catalog.table_handle(ident.clone(), &loc)?;
    let initial = empty_metadata(&loc, "55555555-5555-4555-8555-555555555555")?;
    let first = commit(&handle, CommitRequirement::Create, &initial)?;
    let CommitOutcome::Published(first_etag) = first else {
        panic!("expected initial publish");
    };
    assert_eq!(
        commit(&handle, CommitRequirement::Create, &initial)?,
        CommitOutcome::Conflict
    );

    const WRITERS: usize = 8;
    const COMMITS_PER_WRITER: usize = 3;
    let barrier = Barrier::new(WRITERS);

    std::thread::scope(|s| -> Result<()> {
        let mut threads = Vec::with_capacity(WRITERS);
        for worker in 0..WRITERS {
            let handle = handle.clone();
            let barrier = &barrier;
            threads.push(s.spawn(move || -> Result<()> {
                barrier.wait();
                for step in 0..COMMITS_PER_WRITER {
                    let snapshot_id = (worker as i64) * 100 + (step as i64) + 1;
                    let mut attempt = 0usize;
                    let outcome = update(&handle, 128, |prior| {
                        let prior = prior.expect("table must exist");
                        let next = append_snapshot(&handle, prior, snapshot_id, attempt, &[])?;
                        attempt += 1;
                        Ok(next)
                    })?;
                    assert!(matches!(outcome, CommitOutcome::Published(_)));
                }
                Ok(())
            }));
        }
        for t in threads {
            t.join().expect("writer panicked")?;
        }
        Ok(())
    })?;

    let final_table = catalog.load_table(&ident)?;
    let expected_commits = (WRITERS * COMMITS_PER_WRITER) as u64;
    assert_eq!(final_table.pointer.metadata_version, 1 + expected_commits);
    assert_eq!(
        final_table.metadata.snapshots().len(),
        WRITERS * COMMITS_PER_WRITER
    );
    assert_eq!(
        store.count_metadata_files(&loc),
        (1 + expected_commits) as usize
    );

    // Retry exhaustion explicitly returns CommitOutcome::Conflict without leaving orphans.
    let stale_next = append_snapshot(&handle, &final_table.metadata, 9999, 0, &[])?;
    assert_eq!(
        commit(
            &handle,
            CommitRequirement::Version(&first_etag),
            &stale_next
        )?,
        CommitOutcome::Conflict
    );
    assert_eq!(
        store.count_metadata_files(&loc),
        (1 + expected_commits) as usize
    );
    Ok(())
}

#[test]
fn concurrent_rename_drop_and_commit_boundaries() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns_a = Namespace::single("src")?;
    let ns_b = Namespace::single("dst")?;
    catalog.create_namespace(&ns_a, BTreeMap::new())?;
    catalog.create_namespace(&ns_b, BTreeMap::new())?;

    let src = TableIdent::new(ns_a.clone(), "t1")?;
    let dst = TableIdent::new(ns_b.clone(), "t1_renamed")?;
    let loc = catalog.default_table_location(&src)?;
    let v1 = empty_metadata(&loc, "66666666-6666-4666-8666-666666666666")?;
    let created = catalog.create_table(&src, &v1)?;

    // Race 1: commit advances `src` after `rename_table` creates `dst` and before `src` deletion.
    // `rename_table` must detect the ETag mismatch, roll back `dst`, and return CommitConflict.
    {
        let cat_for_hook = catalog.clone();
        let src_for_hook = src.clone();
        let store_for_hook = store.clone();
        let etag = created.etag.clone();
        let v1_meta = created.metadata.clone();
        store.on_after_put_if_not_exists(
            "t1_renamed.json",
            Box::new(move |_, _| {
                let v2 = append_snapshot(store_for_hook.as_ref(), &v1_meta, 501, 0, &[]).unwrap();
                cat_for_hook
                    .commit_table(&src_for_hook, &etag, &v2)
                    .unwrap();
            }),
        );
    }
    let err = catalog.rename_table(&src, &dst).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { table, .. }) if table == &src
    ));
    assert!(!catalog.table_exists(&dst)?);
    let src_after = catalog.load_table(&src)?;
    assert_eq!(src_after.pointer.metadata_version, 2);
    assert_eq!(src_after.metadata.current().unwrap().snapshot_id, 501);

    // Race 2: concurrent drop of `src` while `rename_table` is in flight -> rollback `dst`.
    let src2 = TableIdent::new(ns_a.clone(), "t2")?;
    let dst2 = TableIdent::new(ns_b.clone(), "t2_renamed")?;
    let loc2 = catalog.default_table_location(&src2)?;
    let m2 = empty_metadata(&loc2, "77777777-7777-4777-8777-777777777777")?;
    catalog.create_table(&src2, &m2)?;
    {
        let cat_for_hook = catalog.clone();
        let src2_for_hook = src2.clone();
        store.on_after_put_if_not_exists(
            "t2_renamed.json",
            Box::new(move |_, _| {
                cat_for_hook.drop_table(&src2_for_hook, false).unwrap();
            }),
        );
    }
    let err = catalog.rename_table(&src2, &dst2).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { table, .. }) if table == &src2
    ));
    assert!(!catalog.table_exists(&src2)?);
    assert!(!catalog.table_exists(&dst2)?);

    // Race 3: two concurrent renames targeting the same destination -> exactly one wins.
    let r_a = TableIdent::new(ns_a.clone(), "race_a")?;
    let r_b = TableIdent::new(ns_a.clone(), "race_b")?;
    let target = TableIdent::new(ns_b.clone(), "contested")?;
    catalog.create_table(
        &r_a,
        &empty_metadata(
            &catalog.default_table_location(&r_a)?,
            "88888888-8888-4888-8888-888888888888",
        )?,
    )?;
    catalog.create_table(
        &r_b,
        &empty_metadata(
            &catalog.default_table_location(&r_b)?,
            "99999999-9999-4999-8999-999999999999",
        )?,
    )?;
    let barrier = Barrier::new(2);
    let (res_a, res_b) = std::thread::scope(|s| {
        let ca = catalog.clone();
        let cb = catalog.clone();
        let ra = r_a.clone();
        let rb = r_b.clone();
        let ta = target.clone();
        let tb = target.clone();
        let b = &barrier;
        let ha = s.spawn(move || {
            b.wait();
            ca.rename_table(&ra, &ta)
        });
        let hb = s.spawn(move || {
            b.wait();
            cb.rename_table(&rb, &tb)
        });
        (ha.join().unwrap(), hb.join().unwrap())
    });
    assert_ne!(res_a.is_ok(), res_b.is_ok());
    let loser_err = if let Err(e) = res_a {
        assert!(catalog.table_exists(&r_a)?);
        assert!(!catalog.table_exists(&r_b)?);
        e
    } else {
        assert!(!catalog.table_exists(&r_a)?);
        assert!(catalog.table_exists(&r_b)?);
        res_b.unwrap_err()
    };
    assert_eq!(
        loser_err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::TableAlreadyExists(target.clone()))
    );
    assert!(catalog.table_exists(&target)?);

    // Normal rename succeeds and subsequent commits on the new identifier work.
    let renamed = catalog.rename_table(&src, &dst)?;
    assert!(!catalog.table_exists(&src)?);
    assert!(catalog.table_exists(&dst)?);
    let v3 = append_snapshot(store.as_ref(), &renamed.metadata, 502, 0, &[])?;
    let committed = catalog.commit_table(&dst, &renamed.etag, &v3)?;
    assert_eq!(committed.pointer.metadata_version, 3);
    Ok(())
}

#[test]
fn durability_uncertain_preserves_staged_metadata() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("faults")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns.clone(), "uncertain_commit")?;
    let loc = catalog.default_table_location(&ident)?;
    let v1 = empty_metadata(&loc, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")?;
    let created = catalog.create_table(&ident, &v1)?;

    // Simulate transport timeout AFTER server-side CAS write succeeded.
    let v2 = append_snapshot(store.as_ref(), &created.metadata, 701, 0, &[])?;
    store.fail_next_put_if_match_after_write();
    let err = catalog
        .commit_table(&ident, &created.etag, &v2)
        .unwrap_err();
    assert!(err.is::<DurabilityUncertain>());

    // Staged metadata JSON was NOT deleted so reload/reconciliation succeeds cleanly.
    assert_eq!(store.count_metadata_files(&loc), 2);
    let reconciled = catalog.load_table(&ident)?;
    assert_eq!(reconciled.pointer.metadata_version, 2);
    assert_eq!(reconciled.metadata.current().unwrap().snapshot_id, 701);

    // Same guarantee on create_table transport failure after pointer write.
    let ident2 = TableIdent::new(ns, "uncertain_create")?;
    let loc2 = catalog.default_table_location(&ident2)?;
    let m2 = empty_metadata(&loc2, "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")?;
    store.fail_next_put_if_not_exists_after_write("uncertain_create.json");
    let err2 = catalog.create_table(&ident2, &m2).unwrap_err();
    assert!(err2.is::<DurabilityUncertain>());
    assert_eq!(store.count_metadata_files(&loc2), 1);
    assert_eq!(catalog.load_table(&ident2)?.pointer.metadata_version, 1);

    // Sanity: store keys remain well-formed under warehouse.
    assert!(store.keys().iter().all(|k| k.starts_with(WAREHOUSE)));
    Ok(())
}

fn sample_view_schema(schema_id: i32) -> Schema {
    Schema::new(
        schema_id,
        vec![
            Field::new(1, "id", "long", true),
            Field::new(2, "total", "double", false),
        ],
    )
}

#[test]
fn s3_cas_view_crud_cas_conflicts_and_table_view_collisions() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("analytics")?;
    let nested = Namespace::new(["analytics", "prod"])?;
    catalog.create_namespace(&ns, BTreeMap::new())?;
    catalog.create_namespace(&nested, BTreeMap::new())?;

    let view_id = TableIdent::new(nested.clone(), "daily.orders")?;
    let create_req = CreateViewRequest::new(
        sample_view_schema(0),
        vec![ViewRepresentation::goose_sql(
            "SELECT id, amount AS total FROM orders",
        )],
        vec!["analytics".into(), "prod".into()],
        1_700_000_000_000,
    )
    .with_default_catalog("lake")
    .with_properties(BTreeMap::from([("owner".into(), "bi".into())]));

    let created = catalog.create_view(&view_id, create_req.clone())?;
    assert_eq!(created.metadata.current_version_id, 1);
    assert_eq!(
        created.metadata_location.as_deref(),
        Some("s3://lake/warehouse/_catalog/views/analytics/prod/daily%2Eorders.json")
    );
    assert!(catalog.view_exists(&view_id)?);

    // If-None-Match duplicate create fails with AlreadyExists.
    let dup_err = catalog.create_view(&view_id, create_req).unwrap_err();
    assert_eq!(
        dup_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(view_id.to_string()))
    );

    // Direction 1 collision: cannot create a table with the same identifier as an existing view.
    let table_loc = catalog.default_table_location(&view_id)?;
    let table_meta = empty_metadata(&table_loc, "cccccccc-cccc-4ccc-8ccc-cccccccccccc")?;
    let tbl_collision = catalog.create_table(&view_id, &table_meta).unwrap_err();
    assert_eq!(
        tbl_collision.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(view_id.to_string()))
    );
    assert_eq!(store.count_metadata_files(&table_loc), 0);
    assert!(!catalog.table_exists(&view_id)?);

    // Direction 2 collision: cannot create a view with the same identifier as an existing table.
    let tbl_id = TableIdent::new(nested.clone(), "raw_events")?;
    let raw_loc = catalog.default_table_location(&tbl_id)?;
    let raw_meta = empty_metadata(&raw_loc, "dddddddd-dddd-4ddd-8ddd-dddddddddddd")?;
    catalog.create_table(&tbl_id, &raw_meta)?;
    let view_collision = catalog
        .create_view(
            &tbl_id,
            CreateViewRequest::new(
                sample_view_schema(0),
                vec![ViewRepresentation::goose_sql(
                    "SELECT 1 AS id, 2.0 AS total",
                )],
                vec!["analytics".into(), "prod".into()],
                1_700_000_000_010,
            ),
        )
        .unwrap_err();
    assert_eq!(
        view_collision.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(tbl_id.to_string()))
    );
    assert!(!catalog.view_exists(&tbl_id)?);

    // Rename table onto existing view is also rejected with AlreadyExists.
    let rename_collision = catalog.rename_table(&tbl_id, &view_id).unwrap_err();
    assert_eq!(
        rename_collision.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(view_id.to_string()))
    );

    // Load & replace view with If-Match ETag CAS.
    let loaded = catalog.load_view(&view_id)?;
    assert_eq!(loaded.metadata, created.metadata);
    let v1_etag = loaded.etag.clone().unwrap();

    let v2 = catalog.replace_view(
        &view_id,
        ReplaceViewRequest::new(
            Schema::new(
                0,
                vec![
                    Field::new(1, "id", "long", true),
                    Field::new(2, "total", "double", false),
                    Field::new(3, "currency", "string", false),
                ],
            ),
            vec![ViewRepresentation::goose_sql(
                "SELECT id, amount AS total, currency FROM orders",
            )],
            vec!["analytics".into(), "prod".into()],
            1_700_000_001_000,
        )
        .with_expected_etag(&v1_etag),
    )?;
    assert_eq!(v2.metadata.current_version_id, 2);
    assert_eq!(v2.metadata.versions.len(), 2);
    assert_eq!(v2.metadata.current_schema_id()?, 1);
    assert_ne!(v2.etag, created.etag);

    // Stale ETag replace fails with CommitConflict and leaves v2 untouched.
    let conflict = catalog
        .replace_view(
            &view_id,
            ReplaceViewRequest::new(
                sample_view_schema(0),
                vec![ViewRepresentation::goose_sql(
                    "SELECT 0 AS id, 0.0 AS total",
                )],
                vec!["analytics".into(), "prod".into()],
                1_700_000_002_000,
            )
            .with_expected_etag(&v1_etag),
        )
        .unwrap_err();
    assert!(matches!(
        conflict.downcast_ref::<CatalogError>(),
        Some(CatalogError::CommitConflict { resource, .. }) if resource == &view_id.to_string()
    ));
    assert_eq!(catalog.load_view(&view_id)?.metadata.current_version_id, 2);

    // Stale ETag conditional drop also fails with CommitConflict.
    let drop_conflict = catalog.drop_view_if_match(&view_id, &v1_etag).unwrap_err();
    assert!(matches!(
        drop_conflict.downcast_ref::<CatalogError>(),
        Some(CatalogError::CommitConflict { .. })
    ));

    // List views via ViewCatalog trait object.
    let view_cat: &dyn ViewCatalog = &catalog;
    assert_eq!(view_cat.list_views(&nested)?, vec![view_id.clone()]);

    // Namespace containing a view cannot be dropped even after dropping its table.
    catalog.drop_table(&tbl_id, true)?;
    let ns_err = catalog.drop_namespace(&nested).unwrap_err();
    assert_eq!(
        ns_err.downcast_ref::<S3CasError>(),
        Some(&S3CasError::NamespaceNotEmpty(nested.clone()))
    );

    // Drop view succeeds, second drop and load return NotFound, and namespace can now be dropped.
    view_cat.drop_view(&view_id)?;
    assert!(!catalog.view_exists(&view_id)?);
    assert_eq!(
        view_cat
            .load_view(&view_id)
            .unwrap_err()
            .downcast_ref::<CatalogError>(),
        Some(&CatalogError::NotFound(view_id.to_string()))
    );
    assert_eq!(
        view_cat
            .drop_view(&view_id)
            .unwrap_err()
            .downcast_ref::<CatalogError>(),
        Some(&CatalogError::NotFound(view_id.to_string()))
    );
    catalog.drop_namespace(&nested)?;
    Ok(())
}

#[test]
fn s3_cas_managed_by_ownership_fence_blocks_adhoc_and_wrong_manager() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("managed")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns, "accounts")?;
    let loc = catalog.default_table_location(&ident)?;
    let mut raw = empty_metadata(&loc, "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee")?
        .json()
        .clone();
    raw["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_POSTBERG);
    let managed = TableMetadata::validate(raw)?;
    let created = catalog.create_table(&ident, &managed)?;
    assert_eq!(store.count_metadata_files(&loc), 1);

    // Prepare a replace/compaction commit proposal.
    let v2 = append_snapshot(store.as_ref(), &created.metadata, 901, 0, &[])?;
    let mut replace_raw = v2.json().clone();
    replace_raw["snapshots"][0]["summary"]["operation"] = serde_json::json!("replace");
    let replace_v2 = TableMetadata::validate(replace_raw)?;

    // Adhoc (default commit_table) is blocked before staging any metadata file.
    let adhoc_err = catalog
        .commit_table(&ident, &created.etag, &replace_v2)
        .unwrap_err();
    assert_eq!(
        adhoc_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    assert_eq!(store.count_metadata_files(&loc), 1);

    // Wrong manager (gooseflow) is blocked.
    let wrong_mgr_err = catalog
        .commit_table_with_options(
            &ident,
            &created.etag,
            &replace_v2,
            &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW)),
        )
        .unwrap_err();
    assert_eq!(
        wrong_mgr_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );
    assert_eq!(store.count_metadata_files(&loc), 1);

    // Owning manager (postberg) succeeds.
    let committed = catalog.commit_table_with_options(
        &ident,
        &created.etag,
        &replace_v2,
        &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG)),
    )?;
    assert_eq!(committed.pointer.metadata_version, 2);

    // Explicit Override escape hatch also succeeds.
    let v3 = append_snapshot(store.as_ref(), &committed.metadata, 902, 0, &[])?;
    let overridden = catalog.commit_table_with_options(
        &ident,
        &committed.etag,
        &v3,
        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
    )?;
    assert_eq!(overridden.pointer.metadata_version, 3);

    // Convenience commit_table_with_origin path succeeds for owner and rejects Adhoc / wrong
    // manager.
    let v4 = append_snapshot(store.as_ref(), &overridden.metadata, 903, 0, &[])?;
    let adhoc_convenience_err = catalog
        .commit_table_with_origin(&ident, &overridden.etag, &v4, &WriteOrigin::Adhoc)
        .unwrap_err();
    assert_eq!(
        adhoc_convenience_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    let takeover_raw = {
        let mut j = v4.json().clone();
        j["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_GOOSEFLOW);
        TableMetadata::validate(j)?
    };
    let takeover_err = catalog
        .commit_table_with_origin(
            &ident,
            &overridden.etag,
            &takeover_raw,
            &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
        )
        .unwrap_err();
    assert_eq!(
        takeover_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );
    let committed_v4 = catalog.commit_table_with_origin(
        &ident,
        &overridden.etag,
        &v4,
        &WriteOrigin::managed(MANAGED_BY_POSTBERG),
    )?;
    assert_eq!(committed_v4.pointer.metadata_version, 4);
    Ok(())
}

#[test]
fn s3_cas_table_handle_enforces_write_origin_on_create_and_update() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("handle_fence")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    // 1. Default Adhoc handle cannot create a table already stamped goose.managed_by=postberg.
    let managed_ident = TableIdent::new(ns.clone(), "orders")?;
    let managed_loc = catalog.default_table_location(&managed_ident)?;
    let mut raw = empty_metadata(&managed_loc, "11111111-2222-4333-8444-555555555555")?
        .json()
        .clone();
    raw["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_POSTBERG);
    raw["properties"]["custom.note"] = serde_json::json!("initial");
    let managed_v1 = TableMetadata::validate(raw)?;

    let adhoc_handle = catalog.table_handle(managed_ident.clone(), &managed_loc)?;
    assert_eq!(adhoc_handle.write_origin(), &WriteOrigin::Adhoc);
    let create_err = adhoc_handle
        .compare_and_swap(None, &managed_v1.to_bytes()?)
        .unwrap_err();
    assert_eq!(
        create_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: managed_ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    assert!(!catalog.table_exists(&managed_ident)?);
    assert_eq!(store.count_metadata_files(&managed_loc), 0);

    // Mismatched manager handle is also blocked on create.
    let gooseflow_handle = catalog
        .table_handle(managed_ident.clone(), &managed_loc)?
        .with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW));
    assert_eq!(
        gooseflow_handle.write_origin(),
        &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW)
    );
    let wrong_create_err = gooseflow_handle
        .compare_and_swap(None, &managed_v1.to_bytes()?)
        .unwrap_err();
    assert_eq!(
        wrong_create_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: managed_ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );
    assert_eq!(store.count_metadata_files(&managed_loc), 0);

    // 2. Managed("postberg") handle creates the postberg-stamped table and later commits to it.
    let postberg_handle = catalog
        .table_handle(managed_ident.clone(), &managed_loc)?
        .with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
    assert_eq!(
        postberg_handle.write_origin(),
        &WriteOrigin::managed(MANAGED_BY_POSTBERG)
    );
    let etag_v1 = postberg_handle.compare_and_swap(None, &managed_v1.to_bytes()?)?;
    assert_eq!(store.count_metadata_files(&managed_loc), 1);

    let v2 = append_snapshot(store.as_ref(), &managed_v1, 1001, 0, &[])?;

    // 3. Default Adhoc handle (via open_table_handle) is rejected when updating the managed table,
    //    even if the proposal strips goose.managed_by (prior metadata fence).
    let reopened_adhoc = catalog.open_table_handle(managed_ident.clone())?;
    assert_eq!(reopened_adhoc.write_origin(), &WriteOrigin::Adhoc);
    let adhoc_update_err = reopened_adhoc
        .compare_and_swap(Some(&etag_v1), &v2.to_bytes()?)
        .unwrap_err();
    assert_eq!(
        adhoc_update_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: managed_ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );

    let mut stripped_json = v2.json().clone();
    stripped_json["properties"]
        .as_object_mut()
        .unwrap()
        .remove(MANAGED_BY_PROPERTY);
    let stripped_v2 = TableMetadata::validate(stripped_json)?;
    let strip_err = reopened_adhoc
        .compare_and_swap(Some(&etag_v1), &stripped_v2.to_bytes()?)
        .unwrap_err();
    assert_eq!(
        strip_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: managed_ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );

    // Another manager cannot take over the table by rewriting goose.managed_by in next metadata.
    let mut takeover_json = v2.json().clone();
    takeover_json["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_GOOSEFLOW);
    let takeover_v2 = TableMetadata::validate(takeover_json)?;
    let takeover_err = gooseflow_handle
        .compare_and_swap(Some(&etag_v1), &takeover_v2.to_bytes()?)
        .unwrap_err();
    assert_eq!(
        takeover_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: managed_ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );
    assert_eq!(store.count_metadata_files(&managed_loc), 1);

    // Owning manager can commit and evolve/clear other properties on the table.
    let mut evolved_json = v2.json().clone();
    evolved_json["properties"]
        .as_object_mut()
        .unwrap()
        .remove("custom.note");
    evolved_json["properties"]["custom.stage"] = serde_json::json!("v2");
    let evolved_v2 = TableMetadata::validate(evolved_json)?;
    let etag_v2 = postberg_handle.compare_and_swap(Some(&etag_v1), &evolved_v2.to_bytes()?)?;
    assert_ne!(etag_v2, etag_v1);
    assert_eq!(store.count_metadata_files(&managed_loc), 2);
    let loaded = catalog.load_table(&managed_ident)?;
    assert_eq!(loaded.pointer.metadata_version, 2);
    assert_eq!(loaded.metadata.json()["properties"]["custom.stage"], "v2");
    assert!(
        loaded.metadata.json()["properties"]
            .get("custom.note")
            .is_none()
    );

    // 4. Regression: default Adhoc handle creates and commits unmanaged tables normally.
    let unmanaged_ident = TableIdent::new(ns, "scratch")?;
    let unmanaged_loc = catalog.default_table_location(&unmanaged_ident)?;
    let unmanaged_v1 = empty_metadata(&unmanaged_loc, "66666666-7777-4888-8999-aaaaaaaaaaaa")?;
    let unmanaged_handle = catalog.table_handle(unmanaged_ident.clone(), &unmanaged_loc)?;
    assert_eq!(unmanaged_handle.write_origin(), &WriteOrigin::Adhoc);
    let u_etag1 = unmanaged_handle.compare_and_swap(None, &unmanaged_v1.to_bytes()?)?;
    let unmanaged_v2 = append_snapshot(store.as_ref(), &unmanaged_v1, 2001, 0, &[])?;
    let u_etag2 = unmanaged_handle.compare_and_swap(Some(&u_etag1), &unmanaged_v2.to_bytes()?)?;
    assert_ne!(u_etag2, u_etag1);
    assert_eq!(
        catalog
            .load_table(&unmanaged_ident)?
            .pointer
            .metadata_version,
        2
    );
    Ok(())
}

#[test]
fn s3_cas_drop_table_enforces_managed_by_ownership_fence() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("drop_fence")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let make_managed = |name: &str, uuid: &str| -> Result<(TableIdent, String)> {
        let ident = TableIdent::new(ns.clone(), name)?;
        let loc = catalog.default_table_location(&ident)?;
        let mut raw = empty_metadata(&loc, uuid)?.json().clone();
        raw["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_POSTBERG);
        let meta = TableMetadata::validate(raw)?;
        catalog.create_table(&ident, &meta)?;
        Ok((ident, loc))
    };

    let (t1, loc1) = make_managed("ledger_a", "12121212-3434-4565-8787-909090909090")?;

    // Default Adhoc drop_table fails closed for both purge=false and purge=true.
    for purge in [false, true] {
        let err = catalog.drop_table(&t1, purge).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CatalogError>(),
            Some(&CatalogError::OwnershipConflict {
                table: t1.to_string(),
                managed_by: MANAGED_BY_POSTBERG.to_owned(),
                writer: "adhoc".to_owned(),
            })
        );
        assert!(catalog.table_exists(&t1)?);
        assert_eq!(store.count_metadata_files(&loc1), 1);
    }

    // Mismatched manager (gooseflow) is rejected via drop_table_with_origin and
    // drop_table_with_options.
    let err_origin = catalog
        .drop_table_with_origin(&t1, true, &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW))
        .unwrap_err();
    assert_eq!(
        err_origin.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: t1.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );
    let err_opts = catalog
        .drop_table_with_options(
            &t1,
            false,
            &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW)),
        )
        .unwrap_err();
    assert_eq!(
        err_opts.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: t1.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );
    assert!(catalog.table_exists(&t1)?);
    assert_eq!(store.count_metadata_files(&loc1), 1);

    // Owning manager (postberg) succeeds via drop_table_with_origin.
    catalog.drop_table_with_origin(&t1, true, &WriteOrigin::managed(MANAGED_BY_POSTBERG))?;
    assert!(!catalog.table_exists(&t1)?);
    assert_eq!(store.count_metadata_files(&loc1), 0);

    // Explicit Override escape hatch succeeds via drop_table_with_options.
    let (t2, loc2) = make_managed("ledger_b", "23232323-4545-4676-8898-010101010101")?;
    catalog.drop_table_with_options(
        &t2,
        true,
        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
    )?;
    assert!(!catalog.table_exists(&t2)?);
    assert_eq!(store.count_metadata_files(&loc2), 0);

    // Regression: unmanaged tables still drop with default Adhoc drop_table.
    let unmanaged = TableIdent::new(ns, "unmanaged_events")?;
    let unmanaged_loc = catalog.default_table_location(&unmanaged)?;
    catalog.create_table(
        &unmanaged,
        &empty_metadata(&unmanaged_loc, "34343434-5656-4787-8909-121212121212")?,
    )?;
    catalog.drop_table(&unmanaged, true)?;
    assert!(!catalog.table_exists(&unmanaged)?);
    assert_eq!(store.count_metadata_files(&unmanaged_loc), 0);
    Ok(())
}

#[test]
fn s3_cas_table_handle_commit_and_update_coordinate_write_origin_both_directions() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("coord_fence")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns, "events")?;
    let loc = catalog.default_table_location(&ident)?;
    let mut raw = empty_metadata(&loc, "45454545-6767-4898-8a0a-bcdef0123456")?
        .json()
        .clone();
    raw["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_POSTBERG);
    let managed_v1 = TableMetadata::validate(raw)?;

    // Direction 1: default Adhoc handle + explicit CommitOptions on commit_with_options /
    // update_with_options.
    let adhoc_handle = catalog.table_handle(ident.clone(), &loc)?;
    assert_eq!(adhoc_handle.default_write_origin(), WriteOrigin::Adhoc);

    // Adhoc options fail OwnershipConflict on create.
    let err = commit_with_options(
        &adhoc_handle,
        CommitRequirement::Create,
        &managed_v1,
        &CommitOptions::default(),
    )
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );

    // Managed("postberg") options on default Adhoc handle succeed on create.
    let postberg_opts =
        CommitOptions::default().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
    let CommitOutcome::Published(etag_v1) = commit_with_options(
        &adhoc_handle,
        CommitRequirement::Create,
        &managed_v1,
        &postberg_opts,
    )?
    else {
        panic!("expected published v1");
    };

    // Reopened default Adhoc handle: Adhoc options fail, Managed("postberg") and Override
    // options succeed via commit_with_options and update_with_options.
    let reopened_adhoc = catalog.open_table_handle(ident.clone())?;
    let v2 = append_snapshot(store.as_ref(), &managed_v1, 3001, 0, &[])?;
    let err = commit_with_options(
        &reopened_adhoc,
        CommitRequirement::Version(&etag_v1),
        &v2,
        &CommitOptions::default(),
    )
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    let CommitOutcome::Published(etag_v2) = commit_with_options(
        &reopened_adhoc,
        CommitRequirement::Version(&etag_v1),
        &v2,
        &postberg_opts,
    )?
    else {
        panic!("expected published v2");
    };
    assert_ne!(etag_v2, etag_v1);

    let CommitOutcome::Published(etag_v3) =
        update_with_options(&reopened_adhoc, 1, &postberg_opts, |prior| {
            append_snapshot(store.as_ref(), prior.unwrap(), 3002, 0, &[])
        })?
    else {
        panic!("expected published v3");
    };
    assert_ne!(etag_v3, etag_v2);

    let CommitOutcome::Published(etag_v4) = update_with_options(
        &reopened_adhoc,
        1,
        &CommitOptions::default().with_write_origin(WriteOrigin::Override),
        |prior| append_snapshot(store.as_ref(), prior.unwrap(), 3003, 0, &[]),
    )?
    else {
        panic!("expected published v4");
    };
    assert_ne!(etag_v4, etag_v3);

    // Direction 2: handle configured with with_write_origin(Managed("postberg")) + plain
    // commit(&h, ...) / update(&h, ...) succeeds; Adhoc / wrong-owner handles fail.
    let postberg_handle = catalog
        .open_table_handle(ident.clone())?
        .with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
    let gooseflow_handle = catalog
        .open_table_handle(ident.clone())?
        .with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW));

    let loaded_v4 = catalog.load_table(&ident)?;
    let v5 = append_snapshot(store.as_ref(), &loaded_v4.metadata, 3004, 0, &[])?;

    for (handle, expected_writer) in [
        (&reopened_adhoc, "adhoc"),
        (&gooseflow_handle, MANAGED_BY_GOOSEFLOW),
    ] {
        let commit_err = commit(handle, CommitRequirement::Version(&etag_v4), &v5).unwrap_err();
        assert_eq!(
            commit_err.downcast_ref::<CatalogError>(),
            Some(&CatalogError::OwnershipConflict {
                table: ident.to_string(),
                managed_by: MANAGED_BY_POSTBERG.to_owned(),
                writer: expected_writer.to_owned(),
            })
        );
        let update_err = update(handle, 1, |_| Ok(v5.clone())).unwrap_err();
        assert_eq!(
            update_err.downcast_ref::<CatalogError>(),
            Some(&CatalogError::OwnershipConflict {
                table: ident.to_string(),
                managed_by: MANAGED_BY_POSTBERG.to_owned(),
                writer: expected_writer.to_owned(),
            })
        );
    }

    // Explicit Adhoc options override even a postberg-configured handle.
    let override_down_err = commit_with_options(
        &postberg_handle,
        CommitRequirement::Version(&etag_v4),
        &v5,
        &CommitOptions::default(),
    )
    .unwrap_err();
    assert_eq!(
        override_down_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );

    let CommitOutcome::Published(etag_v5) =
        commit(&postberg_handle, CommitRequirement::Version(&etag_v4), &v5)?
    else {
        panic!("expected published v5");
    };
    assert_ne!(etag_v5, etag_v4);

    let CommitOutcome::Published(etag_v6) = update(&postberg_handle, 1, |prior| {
        append_snapshot(store.as_ref(), prior.unwrap(), 3005, 0, &[])
    })?
    else {
        panic!("expected published v6");
    };
    assert_ne!(etag_v6, etag_v5);
    assert_eq!(catalog.load_table(&ident)?.pointer.metadata_version, 6);
    Ok(())
}

#[test]
fn s3_cas_unmanaged_to_managed_stamping_and_owner_relinquish() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("stamp_fence")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns, "metrics")?;
    let loc = catalog.default_table_location(&ident)?;
    let unmanaged_v1 = empty_metadata(&loc, "56565656-7878-49a9-8b1b-cdef01234567")?;
    let created = catalog.create_table(&ident, &unmanaged_v1)?;

    // Build a proposal that stamps goose.managed_by=postberg onto the unmanaged table.
    let mut stamped_json = created.metadata.json().clone();
    stamped_json["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_POSTBERG);
    let stamped_v2 = TableMetadata::validate(stamped_json)?;

    // Adhoc and mismatched manager are rejected on commit_table* and S3CasTableHandle.
    let err = catalog
        .commit_table(&ident, &created.etag, &stamped_v2)
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    let err = catalog
        .commit_table_with_origin(
            &ident,
            &created.etag,
            &stamped_v2,
            &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
        )
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );

    let adhoc_handle = catalog.open_table_handle(ident.clone())?;
    let handle_err = adhoc_handle
        .compare_and_swap(Some(&created.etag), &stamped_v2.to_bytes()?)
        .unwrap_err();
    assert_eq!(
        handle_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: ident.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );

    // Owning manager (postberg) can claim the unmanaged table, then relinquish it.
    let claimed = catalog.commit_table_with_origin(
        &ident,
        &created.etag,
        &stamped_v2,
        &WriteOrigin::managed(MANAGED_BY_POSTBERG),
    )?;
    assert_eq!(claimed.pointer.metadata_version, 2);

    let mut relinquished_json = claimed.metadata.json().clone();
    relinquished_json["properties"]
        .as_object_mut()
        .unwrap()
        .remove(MANAGED_BY_PROPERTY);
    let relinquished_v3 = TableMetadata::validate(relinquished_json)?;
    let relinquished = catalog.commit_table_with_origin(
        &ident,
        &claimed.etag,
        &relinquished_v3,
        &WriteOrigin::managed(MANAGED_BY_POSTBERG),
    )?;
    assert_eq!(relinquished.pointer.metadata_version, 3);

    // Now unmanaged again, Adhoc commits succeed.
    let v4 = append_snapshot(store.as_ref(), &relinquished.metadata, 4001, 0, &[])?;
    let committed = catalog.commit_table(&ident, &relinquished.etag, &v4)?;
    assert_eq!(committed.pointer.metadata_version, 4);
    Ok(())
}

#[test]
fn s3_cas_rename_table_enforces_managed_by_ownership_fence() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store)?;
    let ns = Namespace::single("rename_fence")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let src = TableIdent::new(ns.clone(), "src_managed")?;
    let dst = TableIdent::new(ns.clone(), "dst_managed")?;
    let dst2 = TableIdent::new(ns.clone(), "dst_managed_override")?;
    let loc = catalog.default_table_location(&src)?;
    let mut raw = empty_metadata(&loc, "67676767-8989-4aba-8c2c-def012345678")?
        .json()
        .clone();
    raw["properties"][MANAGED_BY_PROPERTY] = serde_json::json!(MANAGED_BY_POSTBERG);
    catalog.create_table(&src, &TableMetadata::validate(raw)?)?;

    // Default Adhoc rename is rejected.
    let adhoc_err = catalog.rename_table(&src, &dst).unwrap_err();
    assert_eq!(
        adhoc_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: src.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    assert!(catalog.table_exists(&src)?);
    assert!(!catalog.table_exists(&dst)?);

    // Wrong manager is rejected via rename_table_with_origin and rename_table_with_options.
    let wrong_err = catalog
        .rename_table_with_origin(&src, &dst, &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW))
        .unwrap_err();
    assert_eq!(
        wrong_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: src.to_string(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        })
    );

    // Owning manager succeeds.
    let renamed =
        catalog.rename_table_with_origin(&src, &dst, &WriteOrigin::managed(MANAGED_BY_POSTBERG))?;
    assert_eq!(renamed.ident, dst);
    assert!(!catalog.table_exists(&src)?);
    assert!(catalog.table_exists(&dst)?);

    // Explicit Override succeeds via rename_table_with_options.
    let overridden = catalog.rename_table_with_options(
        &dst,
        &dst2,
        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
    )?;
    assert_eq!(overridden.ident, dst2);
    assert!(!catalog.table_exists(&dst)?);
    assert!(catalog.table_exists(&dst2)?);

    // Regression: unmanaged tables still rename with default Adhoc rename_table.
    let u_src = TableIdent::new(ns.clone(), "u_src")?;
    let u_dst = TableIdent::new(ns, "u_dst")?;
    let u_loc = catalog.default_table_location(&u_src)?;
    catalog.create_table(
        &u_src,
        &empty_metadata(&u_loc, "78787878-9a9a-4bcb-8d3d-ef0123456789")?,
    )?;
    catalog.rename_table(&u_src, &u_dst)?;
    assert!(!catalog.table_exists(&u_src)?);
    assert!(catalog.table_exists(&u_dst)?);
    Ok(())
}

#[test]
fn s3_cas_drop_table_uses_conditional_delete_if_match() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("drop_cas")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns, "racing_drop")?;
    let loc = catalog.default_table_location(&ident)?;
    let v1 = empty_metadata(&loc, "89898989-abab-4cdc-8e4e-f0123456789a")?;
    let created = catalog.create_table(&ident, &v1)?;

    // Inject a concurrent commit that advances the table pointer right before
    // drop_table_with_options calls delete_if_match.
    let cat_hook = catalog.clone();
    let ident_hook = ident.clone();
    let store_hook = store.clone();
    let etag_v1 = created.etag.clone();
    let v1_clone = created.metadata.clone();
    store.on_before_delete_if_match(
        "racing_drop.json",
        Box::new(move |_, _| {
            let v2 = append_snapshot(store_hook.as_ref(), &v1_clone, 5001, 0, &[]).unwrap();
            cat_hook.commit_table(&ident_hook, &etag_v1, &v2).unwrap();
        }),
    );

    let err = catalog.drop_table(&ident, true).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { table, expected_etag })
            if table == &ident && expected_etag.as_deref() == Some(created.etag.as_str())
    ));
    // Table pointer and both metadata files must still be intact (not deleted or purged).
    let loaded = catalog.load_table(&ident)?;
    assert_eq!(loaded.pointer.metadata_version, 2);
    assert_eq!(store.count_metadata_files(&loc), 2);
    Ok(())
}

#[test]
fn s3_cas_table_view_two_key_race_rolls_back_table_writes() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("race_sym")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let view_req = || {
        CreateViewRequest::new(
            Schema::new(0, vec![Field::new(1, "id", "long", true)]),
            vec![ViewRepresentation::goose_sql("SELECT 1 AS id")],
            vec!["race_sym".into()],
            1_700_000_000_000,
        )
    };

    // 1. Race during S3CasCatalog::create_table: concurrent view appears right after table pointer
    //    write -> pointer & staged metadata rolled back, AlreadyExists returned.
    let t1 = TableIdent::new(ns.clone(), "race_create")?;
    let loc1 = catalog.default_table_location(&t1)?;
    let m1 = empty_metadata(&loc1, "9a9a9a9a-bcbc-4ded-8f5f-0123456789ab")?;
    {
        let cat_hook = catalog.clone();
        let t1_hook = t1.clone();
        let req = view_req();
        store.on_after_put_if_not_exists(
            "race_create.json",
            Box::new(move |_, _| {
                // Simulate concurrent view writer bypassing pre-check by writing view key.
                let view_path = format!("{WAREHOUSE}/_catalog/views/race_sym/race_create.json");
                let meta = goose_iceberg_spec::ViewMetadata::create(
                    "fa6506c3-7681-40c8-86dc-e36561f83385",
                    cat_hook.default_view_location(&t1_hook).unwrap(),
                    req.schema,
                    req.representations,
                    req.default_catalog,
                    req.default_namespace,
                    req.properties,
                    req.timestamp_ms,
                )
                .unwrap();
                cat_hook
                    .store()
                    .put_if_not_exists(&view_path, &meta.to_bytes().unwrap())
                    .unwrap();
            }),
        );
    }
    let err = catalog.create_table(&t1, &m1).unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(t1.to_string()))
    );
    assert!(!catalog.table_exists(&t1)?);
    assert!(catalog.view_exists(&t1)?);
    assert_eq!(store.count_metadata_files(&loc1), 0);

    // 2. Race during S3CasCatalog::rename_table_with_options: concurrent view appears at
    //    destination right after destination pointer write -> destination rolled back, source
    //    preserved.
    let src = TableIdent::new(ns.clone(), "race_rename_src")?;
    let dst = TableIdent::new(ns.clone(), "race_rename_dst")?;
    let src_loc = catalog.default_table_location(&src)?;
    let m_src = empty_metadata(&src_loc, "abababab-cdcd-4efe-8060-123456789abc")?;
    catalog.create_table(&src, &m_src)?;
    {
        let cat_hook = catalog.clone();
        let dst_hook = dst.clone();
        let req = view_req();
        store.on_after_put_if_not_exists(
            "race_rename_dst.json",
            Box::new(move |_, _| {
                let view_path = format!("{WAREHOUSE}/_catalog/views/race_sym/race_rename_dst.json");
                let meta = goose_iceberg_spec::ViewMetadata::create(
                    "fa6506c3-7681-40c8-86dc-e36561f83386",
                    cat_hook.default_view_location(&dst_hook).unwrap(),
                    req.schema,
                    req.representations,
                    req.default_catalog,
                    req.default_namespace,
                    req.properties,
                    req.timestamp_ms,
                )
                .unwrap();
                cat_hook
                    .store()
                    .put_if_not_exists(&view_path, &meta.to_bytes().unwrap())
                    .unwrap();
            }),
        );
    }
    let err = catalog.rename_table(&src, &dst).unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(dst.to_string()))
    );
    assert!(catalog.table_exists(&src)?);
    assert!(!catalog.table_exists(&dst)?);
    assert!(catalog.view_exists(&dst)?);

    // 3. Race during S3CasTableHandle::compare_and_swap(None): concurrent view appears right after
    //    handle pointer write -> pointer & staged metadata rolled back.
    let t3 = TableIdent::new(ns, "race_handle_create")?;
    let loc3 = catalog.default_table_location(&t3)?;
    let m3 = empty_metadata(&loc3, "bcbcbcbc-dede-4f0f-8171-23456789abcd")?;
    let handle = catalog.table_handle(t3.clone(), &loc3)?;
    {
        let cat_hook = catalog.clone();
        let t3_hook = t3.clone();
        let req = view_req();
        store.on_after_put_if_not_exists(
            "race_handle_create.json",
            Box::new(move |_, _| {
                let view_path =
                    format!("{WAREHOUSE}/_catalog/views/race_sym/race_handle_create.json");
                let meta = goose_iceberg_spec::ViewMetadata::create(
                    "fa6506c3-7681-40c8-86dc-e36561f83387",
                    cat_hook.default_view_location(&t3_hook).unwrap(),
                    req.schema,
                    req.representations,
                    req.default_catalog,
                    req.default_namespace,
                    req.properties,
                    req.timestamp_ms,
                )
                .unwrap();
                cat_hook
                    .store()
                    .put_if_not_exists(&view_path, &meta.to_bytes().unwrap())
                    .unwrap();
            }),
        );
    }
    let err = handle.compare_and_swap(None, &m3.to_bytes()?).unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(t3.to_string()))
    );
    assert!(!catalog.table_exists(&t3)?);
    assert!(catalog.view_exists(&t3)?);
    assert_eq!(store.count_metadata_files(&loc3), 0);
    Ok(())
}

#[test]
fn managed_view_writes_and_ambiguous_pointers() -> Result<()> {
    use goose_iceberg_catalog::CatalogObjectKind;
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("analytics")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;
    let id = TableIdent::new(ns, "daily")?;
    check_view_fence!(catalog, id, sample_view_schema(0));
    store.put(
        &format!("{WAREHOUSE}/_catalog/tables/analytics/daily.json"),
        b"{}",
    )?;
    assert_eq!(
        catalog
            .resolve_object(&id)
            .unwrap_err()
            .downcast_ref::<CatalogError>(),
        Some(&CatalogError::AmbiguousIdentifier(id.to_string()))
    );
    catalog.drop_view_with_origin(&id, &WriteOrigin::Override)?;
    assert_eq!(catalog.resolve_object(&id)?, Some(CatalogObjectKind::Table));
    Ok(())
}

#[test]
fn rename_recreate_and_drop_purge_preserves_renamed_table_data() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("analytics")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;
    let orig = TableIdent::new(ns.clone(), "events")?;
    let renamed = TableIdent::new(ns, "events_archive")?;

    let loc_a = catalog.default_table_location(&orig)?;
    let meta_a = empty_metadata(&loc_a, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")?;
    catalog.create_table(&orig, &meta_a)?;
    let live_data = format!("{loc_a}/data/00000.parquet");
    store.put(&live_data, b"live-parquet-bytes")?;

    catalog.rename_table(&orig, &renamed)?;

    let loc_new = catalog.default_table_location(&orig)?;
    assert_ne!(
        loc_a, loc_new,
        "recreated table under old identifier must get a distinct immutable UUID root"
    );
    let meta_new = empty_metadata(&loc_new, "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")?;
    catalog.create_table(&orig, &meta_new)?;
    let temp_data = format!("{loc_new}/data/00000.parquet");
    store.put(&temp_data, b"temp-parquet-bytes")?;

    catalog.drop_table(&orig, true)?;
    assert!(!catalog.table_exists(&orig)?);
    assert!(store.get(&temp_data).is_err());

    // Renamed table's live metadata and data objects must remain intact.
    let loaded = catalog.load_table(&renamed)?;
    assert_eq!(
        loaded.metadata.json()["table-uuid"],
        "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    );
    assert_eq!(store.get(&live_data)?, b"live-parquet-bytes");
    Ok(())
}

#[test]
fn rename_rollback_preserves_concurrently_updated_destination_pointer() -> Result<()> {
    let store = InMemoryCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("analytics")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;
    let src = TableIdent::new(ns.clone(), "src")?;
    let dst = TableIdent::new(ns, "dst")?;

    let src_loc = catalog.default_table_location(&src)?;
    let m_src = empty_metadata(&src_loc, "cccccccc-cccc-4ccc-8ccc-cccccccccccc")?;
    catalog.create_table(&src, &m_src)?;

    // After rename writes `dst`, concurrently drop `src` (forcing rename to fail on
    // `delete_if_match(from_path)`) AND commit a newer version onto `dst` (advancing its ETag).
    // Conditional rollback (`delete_if_match(to_path, dst_etag)`) must NOT clobber the newer `dst`.
    let cat_hook = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let src_hook = src.clone();
    let dst_hook = dst.clone();
    store.state.lock().unwrap().after_put_if_not_exists = Some((
        "/dst.json".to_owned(),
        Box::new(move |_st, _path| {
            cat_hook.drop_table(&src_hook, false).unwrap();
            let loaded = cat_hook.load_table(&dst_hook).unwrap();
            let mut updated_json = loaded.metadata.json().clone();
            updated_json["last-updated-ms"] = serde_json::json!(9_999_999);
            let updated = TableMetadata::validate(updated_json).unwrap();
            cat_hook
                .commit_table(&dst_hook, &loaded.etag, &updated)
                .unwrap();
        }),
    ));

    let err = catalog.rename_table(&src, &dst).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { .. })
    ));
    let surviving = catalog.load_table(&dst)?;
    assert_eq!(surviving.metadata.json()["last-updated-ms"], 9_999_999);
    Ok(())
}

#[test]
fn delete_if_match_rejects_stale_etag_atomically() -> Result<()> {
    let store = InMemoryCasStore::new();
    let path = format!("{WAREHOUSE}/_catalog/tables/db/t.json");
    let ConditionalWrite::Written { etag: e1 } = store.put_if_not_exists(&path, b"v1")? else {
        panic!("expected initial write");
    };
    let ConditionalWrite::Written { etag: e2 } = store.put_if_match(&path, &e1, b"v2")? else {
        panic!("expected update");
    };
    assert_eq!(
        store.delete_if_match(&path, &e1)?,
        ConditionalWrite::PreconditionFailed
    );
    assert_eq!(store.get(&path)?, b"v2");
    assert_eq!(
        store.delete_if_match(&path, &e2)?,
        ConditionalWrite::Written { etag: e2 }
    );
    assert!(store.get(&path).is_err());
    Ok(())
}
