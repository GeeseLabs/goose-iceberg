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
use std::sync::Arc;
use std::sync::Mutex;

use anyhow::Context;
use anyhow::Result;
use goose_iceberg_catalog::retention::RetentionPolicy;
use goose_iceberg_catalog::s3_cas::LoadedTable;
use goose_iceberg_catalog::*;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest::*;
use serde_json::json;

const ROOT: &str = "s3://lake/db/table";

#[derive(Default)]
struct Store {
    files: Mutex<BTreeMap<String, VersionedObject>>,
    reads: Mutex<Vec<String>>,
    batches: Mutex<Vec<usize>>,
    delete_batches: Mutex<Vec<usize>>,
}

impl Store {
    fn write(&self, path: &str, expected: Option<&str>, bytes: &[u8]) -> ConditionalWrite {
        let mut files = self.files.lock().unwrap();
        if files.get(path).map(|v| v.etag.as_str()) != expected {
            return ConditionalWrite::PreconditionFailed;
        }
        let etag = uuid::Uuid::new_v4().to_string();
        files.insert(
            path.into(),
            VersionedObject {
                etag: etag.clone(),
                bytes: bytes.into(),
            },
        );
        ConditionalWrite::Written { etag }
    }

    fn reads(&self) -> Vec<String> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }
    fn batches(&self) -> Vec<usize> {
        std::mem::take(&mut *self.batches.lock().unwrap())
    }
    fn delete_batches(&self) -> Vec<usize> {
        std::mem::take(&mut *self.delete_batches.lock().unwrap())
    }
}

impl ObjectIO for Store {
    fn get(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self.get_with_etag(path)?.context("missing object")?.bytes)
    }
    fn get_many(&self, paths: &[&str]) -> Result<Vec<Vec<u8>>> {
        self.batches.lock().unwrap().push(paths.len());
        paths.iter().map(|p| self.get(p)).collect()
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        assert!(matches!(
            self.write(path, None, bytes),
            ConditionalWrite::Written { .. }
        ));
        Ok(())
    }
}
impl CasObjectStore for Store {
    fn get_with_etag(&self, path: &str) -> Result<Option<VersionedObject>> {
        self.reads.lock().unwrap().push(path.into());
        Ok(self.files.lock().unwrap().get(path).cloned())
    }
    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> Result<ConditionalWrite> {
        Ok(self.write(path, None, bytes))
    }
    fn put_if_match(&self, path: &str, expected: &str, bytes: &[u8]) -> Result<ConditionalWrite> {
        Ok(self.write(path, Some(expected), bytes))
    }
    fn delete(&self, path: &str) -> Result<()> {
        self.files.lock().unwrap().remove(path);
        Ok(())
    }
    fn delete_many(&self, keys: &[String]) -> Result<(), S3CasError> {
        self.delete_batches.lock().unwrap().push(keys.len());
        let mut files = self.files.lock().unwrap();
        for key in keys {
            files.remove(key);
        }
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .files
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}

struct Fixture {
    io: Arc<Store>,
    catalog: S3CasCatalog,
    head: LoadedTable,
    list: Vec<ManifestFile>,
}

impl Fixture {
    fn new(n: i64) -> Result<Self> {
        let io = Arc::new(Store::default());
        let catalog = S3CasCatalog::new("s3://lake", io.clone())?;
        let id = TableIdent::new(Namespace::single("db")?, "table")?;
        catalog.create_namespace(&id.namespace, BTreeMap::new())?;
        catalog.create_table(
            &id,
            &TableMetadata::new(
                3,
                "75571def-3975-4f2e-aa05-6c6c2c553372",
                ROOT,
                0,
                &[Field::new(1, "id", "long", true)],
            )?,
        )?;
        let head = catalog.load_table(&id)?;
        let mut f = Self {
            io,
            catalog,
            head,
            list: vec![],
        };
        for i in 1..=n {
            let next = f.stage(i, &i.to_string(), "append")?;
            f.commit(&next)?;
        }
        f.io.reads();
        f.io.batches();
        Ok(f)
    }

    fn stage(&mut self, id: i64, name: &str, op: &str) -> Result<TableMetadata> {
        let t = &self.head.metadata;
        let mut snap = Snapshot {
            snapshot_id: id,
            sequence_number: id as u64,
            timestamp_ms: id,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            summary: [("operation".into(), op.into())].into(),
            schema_id: Some(0),
            manifest_list: format!("{ROOT}/list-{id}"),
            first_row_id: None,
            added_rows: None,
        };
        let mut entry = Entry {
            path: format!("{ROOT}/data/{name}"),
            size: 64,
            count: 1,
            snapshot: id,
            sequence: id as u64,
            file_sequence: id as u64,
            ..Entry::default()
        };
        if op == "delete" {
            entry.content = 1;
            entry.offset = Some(4);
            entry.length = Some(20);
            entry.reference = Some(format!("{ROOT}/data/1"));
        }
        let (m, bytes) =
            encode_manifest(t, &snap, format!("{ROOT}/m-{id}"), &[entry], &[], [1; 16])?;
        self.io.put(&m.manifest_path, &bytes)?;
        self.list.push(m);
        allocate_list(t, &mut snap, &mut self.list)?;
        self.io.put(
            &snap.manifest_list,
            &encode_list(&snap, &self.list, [2; 16])?,
        )?;
        t.with_snapshot(&snap)
    }

    fn commit(&mut self, next: &TableMetadata) -> Result<()> {
        self.head = self.catalog.commit_table_from_loaded(
            &self.head.ident,
            &self.head,
            next,
            &CommitOptions::default(),
        )?;
        Ok(())
    }
}

fn expire_first(t: &TableMetadata) -> Result<TableMetadata> {
    let mut json = t.json().clone();
    for key in ["snapshots", "snapshot-log"] {
        json[key].as_array_mut().unwrap().remove(0);
    }
    TableMetadata::validate(json)
}

#[test]
fn append_expire_and_retention_read_budgets() -> Result<()> {
    let mut f = Fixture::new(24)?;
    let next = f.stage(25, "25", "append")?;
    f.commit(&next)?;
    assert_eq!(f.io.batches(), [2, 1]);
    assert_eq!(
        f.io.reads(),
        ["list-24", "list-25", "m-25"].map(|p| format!("{ROOT}/{p}"))
    );
    let policy = RetentionPolicy {
        min_snapshots_to_keep: 1,
        max_snapshot_age_ms: 0,
    };
    let plan = policy.plan(&next, &*f.io, &f.head.pointer.metadata_location, 100)?;
    assert_eq!(f.io.batches(), [25, 25]);
    let reads = f.io.reads();
    assert_eq!(reads.len(), 50);
    for m in &f.list {
        assert_eq!(reads.iter().filter(|p| **p == m.manifest_path).count(), 1);
        assert!(plan.reachable_objects().contains(&m.manifest_path));
    }
    let mut meta = next.json().clone();
    meta["properties"]["owner"] = json!("alice");
    f.commit(&TableMetadata::validate(meta)?)?;
    f.commit(&expire_first(&f.head.metadata)?)?;
    assert!(f.io.reads().is_empty());
    let handle = f.catalog.table_handle(f.head.ident.clone(), ROOT)?;
    assert!(matches!(
        update(&handle, 0, |t| Ok(t.unwrap().clone()))?,
        CommitOutcome::Published(_)
    ));
    assert_eq!(f.io.reads().len(), 2);
    assert!(matches!(
        f.commit(&f.head.metadata.clone())
            .unwrap_err()
            .downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { .. })
    ));
    Ok(())
}

#[test]
fn retained_deletes_are_checked_without_reading_data_manifests() -> Result<()> {
    let mut f = Fixture::new(24)?;
    let next = f.stage(25, "a.puffin", "delete")?;
    f.commit(&next)?;
    assert_eq!(f.io.reads().len(), 3);
    let next = f.stage(26, "b.puffin", "delete")?;
    assert!(
        f.commit(&next)
            .unwrap_err()
            .to_string()
            .contains("duplicate deletion vector")
    );
    assert_eq!(
        f.io.reads(),
        ["list-25", "list-26", "m-25", "m-26"].map(|p| format!("{ROOT}/{p}"))
    );
    Ok(())
}

#[test]
fn rewrites_and_strict_validation_read_history_once() -> Result<()> {
    let mut f = Fixture::new(2)?;
    f.list[0].first_row_id = Some(1);
    f.list[1].first_row_id = Some(0);
    let next = expire_first(&f.stage(3, "3", "append")?)?;
    assert!(
        f.commit(&next)
            .unwrap_err()
            .to_string()
            .contains("changed row allocation")
    );
    assert_eq!(f.io.reads().len(), 6);

    let mut f = Fixture::new(2)?;
    f.list.clear();
    let next = f.stage(3, "3", "replace")?;
    f.commit(&next)?;
    assert_eq!(f.io.reads().len(), 6);

    let next = f.stage(4, "1", "append")?;
    let strict = CommitOptions::new().with_strict_history_validation(true);
    let error = f
        .catalog
        .commit_table_from_loaded(&f.head.ident, &f.head, &next, &strict)
        .unwrap_err();
    assert!(
        error.to_string().contains("changed row allocation"),
        "{error}"
    );
    assert_eq!(f.io.batches(), [2, 1, 3, 4, 4]);
    Ok(())
}

#[test]
fn empty_append_multi_manifest_multi_snapshot_and_purge_batch() -> Result<()> {
    // 1. Empty append (0 new manifests) hits Tier 2 with only 2 manifest-list GETs.
    let mut f = Fixture::new(6)?;
    let t = &f.head.metadata;
    let mut empty_snap = Snapshot {
        snapshot_id: 7,
        sequence_number: 7,
        timestamp_ms: 7,
        parent_snapshot_id: t.current().map(|s| s.snapshot_id),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        manifest_list: format!("{ROOT}/list-7"),
        first_row_id: None,
        added_rows: None,
    };
    allocate_list(t, &mut empty_snap, &mut f.list)?;
    f.io.put(
        &empty_snap.manifest_list,
        &encode_list(&empty_snap, &f.list, [2; 16])?,
    )?;
    let next = t.with_snapshot(&empty_snap)?;
    f.commit(&next)?;
    assert_eq!(
        f.io.reads(),
        ["list-6", "list-7"].map(|p| format!("{ROOT}/{p}"))
    );

    // 2. Multi-manifest append (>= 2 new manifests in 1 snapshot) rejects duplicate paths across
    //    the new manifests and succeeds with 2 + 2 = 4 GETs when distinct.
    let t = &f.head.metadata;
    let mut snap_dup = Snapshot {
        snapshot_id: 8,
        sequence_number: 8,
        timestamp_ms: 8,
        parent_snapshot_id: t.current().map(|s| s.snapshot_id),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        manifest_list: format!("{ROOT}/list-8-dup"),
        first_row_id: None,
        added_rows: None,
    };
    let e_dup = Entry {
        path: format!("{ROOT}/data/dup"),
        size: 64,
        count: 1,
        snapshot: 8,
        sequence: 8,
        file_sequence: 8,
        ..Entry::default()
    };
    let (m8a, b8a) = encode_manifest(
        t,
        &snap_dup,
        format!("{ROOT}/m-8a"),
        std::slice::from_ref(&e_dup),
        &[],
        [1; 16],
    )?;
    let (m8b, b8b) = encode_manifest(t, &snap_dup, format!("{ROOT}/m-8b"), &[e_dup], &[], [3; 16])?;
    f.io.put(&m8a.manifest_path, &b8a)?;
    f.io.put(&m8b.manifest_path, &b8b)?;
    let mut dup_list = f.list.clone();
    dup_list.push(m8a);
    dup_list.push(m8b);
    allocate_list(t, &mut snap_dup, &mut dup_list)?;
    f.io.put(
        &snap_dup.manifest_list,
        &encode_list(&snap_dup, &dup_list, [2; 16])?,
    )?;
    let bad = t.with_snapshot(&snap_dup)?;
    let dup_err = f.commit(&bad).unwrap_err().to_string();
    assert!(
        dup_err.contains("inconsistent live file") || dup_err.contains("duplicate live file"),
        "{dup_err}"
    );
    f.io.reads();

    let t = &f.head.metadata;
    let mut snap_ok = Snapshot {
        snapshot_id: 8,
        sequence_number: 8,
        timestamp_ms: 8,
        parent_snapshot_id: t.current().map(|s| s.snapshot_id),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        manifest_list: format!("{ROOT}/list-8"),
        first_row_id: None,
        added_rows: None,
    };
    let e8c = Entry {
        path: format!("{ROOT}/data/8c"),
        size: 64,
        count: 2,
        snapshot: 8,
        sequence: 8,
        file_sequence: 8,
        ..Entry::default()
    };
    let e8d = Entry {
        path: format!("{ROOT}/data/8d"),
        size: 64,
        count: 3,
        snapshot: 8,
        sequence: 8,
        file_sequence: 8,
        ..Entry::default()
    };
    let (m8c, b8c) = encode_manifest(t, &snap_ok, format!("{ROOT}/m-8c"), &[e8c], &[], [1; 16])?;
    let (m8d, b8d) = encode_manifest(t, &snap_ok, format!("{ROOT}/m-8d"), &[e8d], &[], [3; 16])?;
    f.io.put(&m8c.manifest_path, &b8c)?;
    f.io.put(&m8d.manifest_path, &b8d)?;
    f.list.push(m8c);
    f.list.push(m8d);
    allocate_list(t, &mut snap_ok, &mut f.list)?;
    f.io.put(
        &snap_ok.manifest_list,
        &encode_list(&snap_ok, &f.list, [2; 16])?,
    )?;
    let next = t.with_snapshot(&snap_ok)?;
    f.commit(&next)?;
    assert_eq!(f.io.reads().len(), 4);

    // 3. Chained multi-snapshot commit (new.len() == 2) falls back to Tier 1A safely.
    let mut f2 = Fixture::new(2)?;
    let mid = f2.stage(3, "3", "append")?;
    let mut snap4 = Snapshot {
        snapshot_id: 4,
        sequence_number: 4,
        timestamp_ms: 4,
        parent_snapshot_id: Some(3),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        manifest_list: format!("{ROOT}/list-4"),
        first_row_id: None,
        added_rows: None,
    };
    let e4 = Entry {
        path: format!("{ROOT}/data/4"),
        size: 64,
        count: 1,
        snapshot: 4,
        sequence: 4,
        file_sequence: 4,
        ..Entry::default()
    };
    let (m4, b4) = encode_manifest(&mid, &snap4, format!("{ROOT}/m-4"), &[e4], &[], [1; 16])?;
    f2.io.put(&m4.manifest_path, &b4)?;
    f2.list.push(m4);
    allocate_list(&mid, &mut snap4, &mut f2.list)?;
    f2.io.put(
        &snap4.manifest_list,
        &encode_list(&snap4, &f2.list, [2; 16])?,
    )?;
    let multi = mid.with_snapshot(&snap4)?;
    f2.commit(&multi)?;
    // Tier 1A reads all 4 manifest lists + all 4 unique manifests = 8 GETs.
    assert_eq!(f2.io.reads().len(), 8);

    // 4. drop_table(purge = true) batches object deletion through CasObjectStore::delete_many.
    let expected_objects = f2.io.list_prefix(&format!("{ROOT}/"))?.len();
    assert!(expected_objects >= 8);
    f2.catalog.drop_table(&f2.head.ident, true)?;
    assert_eq!(f2.io.delete_batches(), [expected_objects]);
    assert!(f2.io.list_prefix(&format!("{ROOT}/"))?.is_empty());
    Ok(())
}
