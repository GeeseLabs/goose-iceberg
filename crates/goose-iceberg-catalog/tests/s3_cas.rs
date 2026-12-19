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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use anyhow::Result;
use anyhow::bail;
use goose_iceberg_catalog::CasObjectStore;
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
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_catalog::update;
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
}

impl ObjectIO for InMemoryCasStore {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        if !path.starts_with("s3://lake/") || path.contains("..") {
            bail!("invalid object path: {path}");
        }
        Ok(())
    }

    fn get(&self, path: &str) -> Result<Vec<u8>> {
        let guard = self.state.lock().unwrap();
        match guard.objects.get(path) {
            Some((_, bytes)) => Ok(bytes.clone()),
            None => bail!("not found: {path}"),
        }
    }

    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.validate_object_path(path)?;
        let mut guard = self.state.lock().unwrap();
        if let Some((_, existing)) = guard.objects.get(path) {
            if existing.as_slice() == bytes {
                return Ok(());
            }
            bail!("immutable object already exists: {path}");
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
    fn get_with_etag(&self, path: &str) -> Result<Option<VersionedObject>> {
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

    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> Result<ConditionalWrite> {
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
                bail!("simulated transport reset after server write");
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
    ) -> Result<ConditionalWrite> {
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
                    bail!("simulated transport timeout after server CAS write");
                }
                Ok(ConditionalWrite::Written { etag })
            }
            _ => {
                self.if_match_conflicts.fetch_add(1, Ordering::Relaxed);
                Ok(ConditionalWrite::PreconditionFailed)
            }
        }
    }

    fn delete(&self, path: &str) -> Result<()> {
        self.validate_object_path(path)?;
        self.state.lock().unwrap().objects.remove(path);
        Ok(())
    }

    fn delete_if_match(&self, path: &str, expected_etag: &str) -> Result<ConditionalWrite> {
        self.validate_object_path(path)?;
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

    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let guard = self.state.lock().unwrap();
        Ok(guard
            .objects
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}

fn empty_metadata(location: &str, uuid: &str) -> Result<TableMetadata> {
    TableMetadata::new(
        3,
        uuid,
        location,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )
}

fn append_snapshot(
    io: &dyn ObjectIO,
    prior: &TableMetadata,
    snapshot_id: i64,
    attempt: usize,
    extra_summary: &[(&str, &str)],
) -> Result<TableMetadata> {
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
    prior.with_snapshot(&snap)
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
                            Err(err) => return Err(err),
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
    Ok(())
}
