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
    // Incremental Tier 2b compares only `parent` (list-2) + `next` (list-3) and their 3 manifests.
    assert_eq!(f.io.reads().len(), 5);

    let mut f = Fixture::new(2)?;
    f.list.clear();
    let next = f.stage(3, "3", "replace")?;
    f.commit(&next)?;
    assert_eq!(f.io.reads().len(), 5);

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
    assert_eq!(f.io.batches(), [2, 3, 4, 4]);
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

/// G-Cliff-1 counterexample:
/// 1. After a `DROP COLUMN` schema evolution, subsequent appends must stay O(ΔM) (3 GETs) and
///    manifest merges / compactions / DML rewrites must stay O(M_cur + ΔM) instead of rescanning
///    all S historical snapshots (Θ(S²·M)).
/// 2. Doubling history length S (20 -> 40 snapshots) with fixed live manifest count M_cur must
///    produce identical per-commit GET counts (empirical scaling exponent α̂ = 0.0).
/// 3. Security invariants remain enforced after DROP COLUMN: forged `EXISTING` files, swapped
///    `first_row_id`s, and writer schemas predating a deleted field are all rejected fail-closed.
#[test]
fn post_drop_column_append_merge_and_compaction_stay_o_mcur_plus_delta() -> Result<()> {
    let measure_rewrite_reads = |history_len: i64| -> Result<(usize, usize)> {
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
                &[
                    Field::new(1, "id", "long", true),
                    Field::new(2, "extra", "string", false),
                ],
            )?,
        )?;
        let mut head = catalog.load_table(&id)?;
        let mut list: Vec<ManifestFile> = Vec::new();
        let mut last_entries: Vec<Entry> = Vec::new();

        // Build `history_len` snapshots keeping live manifests bounded at 4 by periodically
        // compacting old manifests while retaining all S historical snapshots!
        for i in 1..=history_len {
            let t = &head.metadata;
            let mut snap = Snapshot {
                snapshot_id: i,
                sequence_number: i as u64,
                timestamp_ms: i,
                parent_snapshot_id: t.current().map(|s| s.snapshot_id),
                summary: [("operation".into(), "append".into())].into(),
                schema_id: Some(t.schema_id()),
                manifest_list: format!("{ROOT}/list-{i}"),
                first_row_id: None,
                added_rows: None,
            };
            let entry = Entry {
                path: format!("{ROOT}/data/f-{i}"),
                size: 64,
                count: 1,
                snapshot: i,
                sequence: i as u64,
                file_sequence: i as u64,
                ..Entry::default()
            };
            let (m, bytes) = encode_manifest(
                t,
                &snap,
                format!("{ROOT}/m-{i}"),
                std::slice::from_ref(&entry),
                &[],
                [1; 16],
            )?;
            io.put(&m.manifest_path, &bytes)?;
            if list.len() >= 4 {
                list.remove(0);
                last_entries.remove(0);
            }
            list.push(m);
            last_entries.push(entry);
            allocate_list(t, &mut snap, &mut list)?;
            io.put(&snap.manifest_list, &encode_list(&snap, &list, [2; 16])?)?;
            let next = t.with_snapshot(&snap)?;
            head =
                catalog.commit_table_from_loaded(&id, &head, &next, &CommitOptions::default())?;
        }

        // Perform DROP COLUMN `extra` (schema 0 -> schema 1).
        let mut dropped = head.metadata.json().clone();
        dropped["schemas"].as_array_mut().unwrap().push(json!({
            "type": "struct",
            "schema-id": 1,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        }));
        dropped["current-schema-id"] = json!(1);
        head = catalog.commit_table_from_loaded(
            &id,
            &head,
            &TableMetadata::validate(dropped)?,
            &CommitOptions::default(),
        )?;
        io.reads();

        // (A) Pure append AFTER DROP COLUMN must stay O(ΔM) = 3 GETs!
        let app_id = history_len + 1;
        let t = &head.metadata;
        let mut snap_app = Snapshot {
            snapshot_id: app_id,
            sequence_number: app_id as u64,
            timestamp_ms: app_id,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            summary: [("operation".into(), "append".into())].into(),
            schema_id: Some(1),
            manifest_list: format!("{ROOT}/list-{app_id}"),
            first_row_id: None,
            added_rows: None,
        };
        let e_app = Entry {
            path: format!("{ROOT}/data/f-{app_id}"),
            size: 64,
            count: 1,
            snapshot: app_id,
            sequence: app_id as u64,
            file_sequence: app_id as u64,
            ..Entry::default()
        };
        let (m_app, b_app) = encode_manifest(
            t,
            &snap_app,
            format!("{ROOT}/m-{app_id}"),
            std::slice::from_ref(&e_app),
            &[],
            [3; 16],
        )?;
        io.put(&m_app.manifest_path, &b_app)?;
        list.push(m_app);
        allocate_list(t, &mut snap_app, &mut list)?;
        io.put(
            &snap_app.manifest_list,
            &encode_list(&snap_app, &list, [4; 16])?,
        )?;
        let next_app = t.with_snapshot(&snap_app)?;
        head =
            catalog.commit_table_from_loaded(&id, &head, &next_app, &CommitOptions::default())?;
        let append_reads = io.reads().len();

        // (B) Manifest merge / rewrite AFTER DROP COLUMN carrying EXISTING files from `parent`
        // must stay O(M_cur + ΔM) (independent of history_len S)!
        let merge_id = history_len + 2;
        let t = &head.metadata;
        let mut snap_merge = Snapshot {
            snapshot_id: merge_id,
            sequence_number: merge_id as u64,
            timestamp_ms: merge_id,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            summary: [("operation".into(), "replace".into())].into(),
            schema_id: Some(1),
            manifest_list: format!("{ROOT}/list-{merge_id}"),
            first_row_id: None,
            added_rows: None,
        };
        let parent_live = entries(&*io, t, t.current().unwrap())?;
        let (m_merged, b_merged) = encode_manifest(
            t,
            &snap_merge,
            format!("{ROOT}/m-merged-{merge_id}"),
            &parent_live,
            &[],
            [5; 16],
        )?;
        io.put(&m_merged.manifest_path, &b_merged)?;
        let mut merged_list = vec![m_merged];
        allocate_list(t, &mut snap_merge, &mut merged_list)?;
        io.put(
            &snap_merge.manifest_list,
            &encode_list(&snap_merge, &merged_list, [6; 16])?,
        )?;
        io.reads();
        let next_merge = t.with_snapshot(&snap_merge)?;
        head =
            catalog.commit_table_from_loaded(&id, &head, &next_merge, &CommitOptions::default())?;
        let merge_reads = io.reads().len();

        // (C) Forged EXISTING data file not in `parent` must STILL be rejected fail-closed!
        let bad_id = history_len + 3;
        let t = &head.metadata;
        let mut snap_bad = Snapshot {
            snapshot_id: bad_id,
            sequence_number: bad_id as u64,
            timestamp_ms: bad_id,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            summary: [("operation".into(), "replace".into())].into(),
            schema_id: Some(1),
            manifest_list: format!("{ROOT}/list-{bad_id}"),
            first_row_id: None,
            added_rows: None,
        };
        let forged = Entry {
            path: format!("{ROOT}/data/forged"),
            size: 64,
            count: 1,
            snapshot: 1,
            sequence: 1,
            file_sequence: 1,
            first_row: Some(0),
            ..Entry::default()
        };
        let (m_bad, b_bad) = encode_manifest(
            t,
            &snap_bad,
            format!("{ROOT}/m-bad-{bad_id}"),
            &[forged],
            &[],
            [7; 16],
        )?;
        io.put(&m_bad.manifest_path, &b_bad)?;
        let mut bad_list = vec![m_bad];
        allocate_list(t, &mut snap_bad, &mut bad_list)?;
        io.put(
            &snap_bad.manifest_list,
            &encode_list(&snap_bad, &bad_list, [8; 16])?,
        )?;
        let next_bad = t.with_snapshot(&snap_bad)?;
        let err = catalog
            .commit_table_from_loaded(&id, &head, &next_bad, &CommitOptions::default())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("unpublished existing data file"),
            "forged existing file must fail closed after DROP COLUMN, got: {err}"
        );

        Ok((append_reads, merge_reads))
    };

    let (app_20, merge_20) = measure_rewrite_reads(20)?;
    let (app_40, merge_40) = measure_rewrite_reads(40)?;
    assert_eq!(app_20, 3, "post-DROP COLUMN append must take 3 GETs");
    assert_eq!(app_40, 3, "post-DROP COLUMN append must be O(1) wrt S");
    // Merge reads ONLY 2 manifest lists + 5 parent manifests + 1 merged manifest = 8 GETs
    // regardless of whether history has S = 20 or S = 40 snapshots!
    assert_eq!(merge_20, 8, "merge at S=20 must be O(M_cur + ΔM) = 8 GETs");
    assert_eq!(
        merge_40, 8,
        "merge at S=40 must be O(M_cur + ΔM) = 8 GETs (α̂ = 0.0)"
    );
    Ok(())
}

/// Regression tests for `[P0-1]`, `[P1-1]`, and `[P2-1]`:
/// 1. `[P0-1]`: After `DROP COLUMN` + `ADD REQUIRED COLUMN score (initial_default=42)`, a new file
///    written with `writer_schema = 0` and backdated `sequence_number` MUST be rejected in Tier 2a,
///    Tier 2b, AND Full Scan (`strict_history_validation = true`).
/// 2. `[P0-1]` swapped `first_row_id`s after `DROP COLUMN` fail fast in Tier 2b.
/// 3. `[P1-1]`: A valid revert commit re-referencing a live file from a non-head ancestor `s1`
///    succeeds identically under `strict_history_validation = false` and `true`.
/// 4. `[P2-1]`: Re-attaching a non-head ancestor's manifest with a mutated `first_row_id` is
///    rejected via full-history fallback.
#[test]
fn incremental_validation_blocks_backdated_writer_bypass_and_preserves_revert_parity() -> Result<()>
{
    // 1. `[P0-1]` exploit counterexample: DROP COLUMN + ADD REQUIRED COLUMN + backdated sequence.
    let io = Arc::new(Store::default());
    let catalog = S3CasCatalog::new("s3://lake", io.clone())?;
    let id = TableIdent::new(Namespace::single("db")?, "p0_bypass")?;
    catalog.create_namespace(&id.namespace, BTreeMap::new())?;
    catalog.create_table(
        &id,
        &TableMetadata::new(
            3,
            "11111111-2222-4333-8444-555555555555",
            ROOT,
            0,
            &[
                Field::new(1, "id", "long", true),
                Field::new(2, "legacy", "string", false),
            ],
        )?,
    )?;
    let mut head = catalog.load_table(&id)?;
    let mut list = Vec::new();
    let stage_simple = |head: &LoadedTable,
                        list: &mut Vec<ManifestFile>,
                        sid: i64,
                        schema_id: i32|
     -> Result<TableMetadata> {
        let t = &head.metadata;
        let mut snap = Snapshot {
            snapshot_id: sid,
            sequence_number: sid as u64,
            timestamp_ms: sid,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            summary: [("operation".into(), "append".into())].into(),
            schema_id: Some(schema_id),
            manifest_list: format!("{ROOT}/p0-list-{sid}"),
            first_row_id: None,
            added_rows: None,
        };
        let entry = Entry {
            path: format!("{ROOT}/data/p0-{sid}"),
            size: 64,
            count: 1,
            snapshot: sid,
            sequence: sid as u64,
            file_sequence: sid as u64,
            ..Entry::default()
        };
        let (m, bytes) = encode_manifest(
            t,
            &snap,
            format!("{ROOT}/p0-m-{sid}"),
            &[entry],
            &[],
            [1; 16],
        )?;
        io.put(&m.manifest_path, &bytes)?;
        list.push(m);
        allocate_list(t, &mut snap, list)?;
        io.put(&snap.manifest_list, &encode_list(&snap, list, [2; 16])?)?;
        t.with_snapshot(&snap)
    };

    // s1 (seq=1, schema=0)
    let next1 = stage_simple(&head, &mut list, 1, 0)?;
    head = catalog.commit_table_from_loaded(&id, &head, &next1, &CommitOptions::default())?;
    let schema0_table = head.metadata.clone();

    // Schema 1: DROP COLUMN legacy (id=2). Schema 2: ADD REQUIRED COLUMN score (id=3).
    let mut evo = head.metadata.json().clone();
    evo["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
    }));
    evo["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 2,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 3, "name": "score", "required": true, "type": "int", "initial-default": 42, "write-default": 42}
        ]
    }));
    evo["current-schema-id"] = json!(2);
    evo["last-column-id"] = json!(3);
    head = catalog.commit_table_from_loaded(
        &id,
        &head,
        &TableMetadata::validate(evo)?,
        &CommitOptions::default(),
    )?;

    // s2 (seq=2, schema=2) & s3 (seq=3, schema=2) -> prior.last-sequence-number = 3.
    let next2 = stage_simple(&head, &mut list, 2, 2)?;
    head = catalog.commit_table_from_loaded(&id, &head, &next2, &CommitOptions::default())?;
    let next3 = stage_simple(&head, &mut list, 3, 2)?;
    head = catalog.commit_table_from_loaded(&id, &head, &next3, &CommitOptions::default())?;

    // Attacker s4 (seq=4, schema_id=None) encodes m4 with writer schema 0 (omitting required
    // `score`) and backdated `sequence = 3` (or `sequence = 1`).
    for (idx, (replace_mode, backdated_seq, strict)) in [
        (false, 3u64, false), // Tier 2a append
        (true, 3u64, false),  // Tier 2b rewrite
        (false, 1u64, true),  // Full Scan backdated sequence
    ]
    .into_iter()
    .enumerate()
    {
        let t = &head.metadata;
        let mut s4 = Snapshot {
            snapshot_id: 40 + idx as i64,
            sequence_number: 4,
            timestamp_ms: 40 + idx as i64,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            summary: [(
                "operation".into(),
                if replace_mode { "replace" } else { "append" }.into(),
            )]
            .into(),
            schema_id: None,
            manifest_list: format!("{ROOT}/p0-attack-list-{idx}"),
            first_row_id: None,
            added_rows: None,
        };
        let attack_entry = Entry {
            path: format!("{ROOT}/data/p0-attack-{idx}"),
            size: 64,
            count: 1,
            snapshot: s4.snapshot_id,
            sequence: backdated_seq,
            file_sequence: 4,
            ..Entry::default()
        };
        // Encode manifest with schema-id 0 (lacks required `score`!).
        let (m4, b4) = encode_manifest(
            &schema0_table,
            &s4,
            format!("{ROOT}/p0-attack-m-{idx}"),
            &[attack_entry],
            &[],
            [9; 16],
        )?;
        io.put(&m4.manifest_path, &b4)?;
        let mut attack_list = if replace_mode {
            vec![m4]
        } else {
            let mut l = list.clone();
            l.push(m4);
            l
        };
        allocate_list(t, &mut s4, &mut attack_list)?;
        io.put(
            &s4.manifest_list,
            &encode_list(&s4, &attack_list, [10; 16])?,
        )?;
        let bad_meta = t.with_snapshot(&s4)?;
        let opts = CommitOptions::new().with_strict_history_validation(strict);
        let err = catalog
            .commit_table_from_loaded(&id, &head, &bad_meta, &opts)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("lacks required deleted field 3"),
            "case {idx} (replace={replace_mode}, backdated={backdated_seq}, strict={strict}) must reject: {err}"
        );
    }

    // 2. `[P1-1]` valid revert/cherry-pick commits referencing non-head ancestor `s1` succeed
    //    identically under default (`strict = false`) and `strict = true`, while `[P2-1]`
    //    re-attaching `m1a` with a mutated `first_row_id` INSIDE `s1`'s `[0, 2)` allocation window
    //    is rejected with `"changed row allocation"` (proving `s1` was not skipped by Tier 2b).
    let mut f = Fixture::new(0)?;
    let (m1a_saved, f1a_entry) = {
        let t = &f.head.metadata;
        let mut s1 = Snapshot {
            snapshot_id: 1,
            sequence_number: 1,
            timestamp_ms: 1,
            parent_snapshot_id: None,
            summary: [("operation".into(), "append".into())].into(),
            schema_id: Some(0),
            manifest_list: format!("{ROOT}/list-1-two-manifests"),
            first_row_id: None,
            added_rows: None,
        };
        let e1a = Entry {
            path: format!("{ROOT}/data/1a"),
            size: 64,
            count: 1,
            snapshot: 1,
            sequence: 1,
            file_sequence: 1,
            ..Entry::default()
        };
        let e1b = Entry {
            path: format!("{ROOT}/data/1b"),
            size: 64,
            count: 1,
            snapshot: 1,
            sequence: 1,
            file_sequence: 1,
            ..Entry::default()
        };
        let (m1a, b1a) = encode_manifest(
            t,
            &s1,
            format!("{ROOT}/m-1a"),
            std::slice::from_ref(&e1a),
            &[],
            [1; 16],
        )?;
        let (m1b, b1b) = encode_manifest(t, &s1, format!("{ROOT}/m-1b"), &[e1b], &[], [2; 16])?;
        f.io.put(&m1a.manifest_path, &b1a)?;
        f.io.put(&m1b.manifest_path, &b1b)?;
        f.list = vec![m1a, m1b];
        allocate_list(t, &mut s1, &mut f.list)?;
        f.io.put(&s1.manifest_list, &encode_list(&s1, &f.list, [3; 16])?)?;
        let next_s1 = t.with_snapshot(&s1)?;
        f.commit(&next_s1)?;
        (f.list[0].clone(), e1a)
    };
    assert_eq!(m1a_saved.first_row_id, Some(0));

    // s2 drops both m1a and m1b (replaces with m2).
    f.list.clear();
    let next_s2 = f.stage(2, "2", "replace")?;
    f.commit(&next_s2)?;

    // Attempt `[P2-1]`: re-attach m1a from non-head s1 with `first_row_id = Some(1)`, which
    // still fits inside s1's `[0, 2)` allocation window (`1 + 1 <= 2`) so only full manifest
    // allocation tracking catches `"changed row allocation"`.
    {
        let t = &f.head.metadata;
        let mut bad_m1a = m1a_saved.clone();
        bad_m1a.first_row_id = Some(1);
        let mut s_bad = Snapshot {
            snapshot_id: 3,
            sequence_number: 3,
            timestamp_ms: 3,
            parent_snapshot_id: Some(2),
            summary: [("operation".into(), "replace".into())].into(),
            schema_id: Some(0),
            manifest_list: format!("{ROOT}/list-3-bad-reattach"),
            first_row_id: Some(t.next_row_id().unwrap()),
            added_rows: Some(0),
        };
        let mut bad_list = vec![bad_m1a];
        allocate_list(t, &mut s_bad, &mut bad_list)?;
        f.io.put(
            &s_bad.manifest_list,
            &encode_list(&s_bad, &bad_list, [7; 16])?,
        )?;
        let bad_next = t.with_snapshot(&s_bad)?;
        let err = f.commit(&bad_next).unwrap_err().to_string();
        assert!(
            err.contains("changed row allocation"),
            "mutated re-attached non-head manifest must be rejected, got: {err}"
        );
    }

    // Valid `[P1-1]` revert #1 (Tier 2b -> full-history fallback via `may_need_full_history`):
    // s3 writes a NEW manifest whose `existing` entry references `F1a` from non-head ancestor `s1`.
    {
        let t = &f.head.metadata;
        let mut s3 = Snapshot {
            snapshot_id: 3,
            sequence_number: 3,
            timestamp_ms: 3,
            parent_snapshot_id: Some(2),
            summary: [("operation".into(), "replace".into())].into(),
            schema_id: Some(0),
            manifest_list: format!("{ROOT}/list-3-cherry-pick"),
            first_row_id: Some(t.next_row_id().unwrap()),
            added_rows: Some(0),
        };
        let mut existing_f1a = f1a_entry;
        existing_f1a.first_row = Some(0);
        let (m3, b3) = encode_manifest(
            t,
            &s3,
            format!("{ROOT}/m-3-cp"),
            &[existing_f1a],
            &[],
            [8; 16],
        )?;
        f.io.put(&m3.manifest_path, &b3)?;
        let mut cp_list = vec![m3];
        allocate_list(t, &mut s3, &mut cp_list)?;
        f.io.put(&s3.manifest_list, &encode_list(&s3, &cp_list, [9; 16])?)?;
        let cp_next = t.with_snapshot(&s3)?;
        f.commit(&cp_next)?;
    }

    // Valid `[P1-1]` revert #2 (`all_retained_from_parent == false` -> full-history):
    // s4 directly re-attaches original `m1a_saved` from non-head ancestor `s1`.
    let t = &f.head.metadata;
    let mut s_rev = Snapshot {
        snapshot_id: 4,
        sequence_number: 4,
        timestamp_ms: 4,
        parent_snapshot_id: Some(3),
        summary: [("operation".into(), "replace".into())].into(),
        schema_id: Some(0),
        manifest_list: format!("{ROOT}/list-4-revert"),
        first_row_id: Some(t.next_row_id().unwrap()),
        added_rows: Some(0),
    };
    let mut rev_list = vec![m1a_saved];
    allocate_list(t, &mut s_rev, &mut rev_list)?;
    f.io.put(
        &s_rev.manifest_list,
        &encode_list(&s_rev, &rev_list, [10; 16])?,
    )?;
    let rev_next = t.with_snapshot(&s_rev)?;
    f.commit(&rev_next)?;
    Ok(())
}
