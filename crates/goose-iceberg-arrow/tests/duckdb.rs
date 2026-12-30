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

//! Create real versioned tables and compare the shared reader with DuckDB's native extension.
use std::io::Write;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;

use anyhow::Result;
use anyhow::ensure;
use arrow_array::Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::lineage_fields;
use goose_iceberg_arrow::position_deletes;
use goose_iceberg_arrow::scan;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_arrow::write_equality_deletes;
use goose_iceberg_arrow::write_parquet;
use goose_iceberg_arrow::write_puffin_dv_for_file;
use goose_iceberg_catalog::Catalog;
use goose_iceberg_catalog::CommitOutcome;
use goose_iceberg_catalog::CommitRequirement;
use goose_iceberg_catalog::LocalCatalog;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::commit;
use goose_iceberg_catalog::entries;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::location::local_path;
use goose_iceberg_spec::manifest;
use goose_iceberg_spec::puffin::Vectors;
use goose_iceberg_spec::puffin::puffin_blobs;
use goose_iceberg_spec::puffin::write_puffin;
use goose_iceberg_storage::OpendalObjectIO;
use serde_json::Value;
use serde_json::json;

struct Fixture {
    io: LocalCatalog,
    storage: OpendalObjectIO,
    table: TableMetadata,
    live: Vec<Entry>,
    checks: Vec<(String, bool, Value)>,
}
impl Fixture {
    fn new(path: std::path::PathBuf, format: u8) -> Result<Self> {
        let io = LocalCatalog::new(&path)?;
        let storage = OpendalObjectIO::fs(&path)?;
        let table = TableMetadata::new(
            format,
            "0f7969e7-8c70-4376-8ec2-ab04945b093e",
            io.location(),
            1700000000000,
            &[Field::new(1, "item", "long", true)],
        )?;
        Ok(Self {
            io,
            storage,
            table,
            live: vec![],
            checks: vec![],
        })
    }
    fn next(&self) -> i64 {
        self.table.snapshots().len() as i64 + 1
    }
    fn put(&self, suffix: &str, bytes: &[u8]) -> Result<Entry> {
        let id = self.next();
        let path = format!("{}/data/{id}-{suffix}", self.io.location());
        self.storage.put(&path, bytes)?;
        Ok(Entry {
            path,
            size: bytes.len() as u64,
            snapshot: id,
            sequence: id as u64,
            file_sequence: id as u64,
            ..Entry::default()
        })
    }
    fn append(&mut self, rows: Vec<i64>) -> Result<()> {
        let count = rows.len() as u64;
        let batch = RecordBatch::try_new(
            arrow_schema(self.table.fields())?,
            vec![Arc::new(Int64Array::from(rows))],
        )?;
        let written = write_data_file(self.table.fields(), &[batch], ParquetCompression::Snappy)?;
        assert_eq!(written.record_count, count);
        let mut data = self.put("rows.parquet", &written.bytes)?;
        data.count = count;
        self.live.push(data);
        self.publish("append", &[])
    }
    fn delete(&mut self, pos: u64) -> Result<()> {
        let path = self.live[0].path.clone();
        let vectors = Vectors::from([(path.clone(), [pos].into_iter().collect())]);
        let mut delete = if self.table.format() == 2 {
            self.put("pos.parquet", &position_deletes(&vectors)?)?
        } else {
            let written =
                write_puffin_dv_for_file(&path, &vectors[&path], self.next(), self.next())?;
            let staged = self.put("dv.puffin", &written.bytes)?;
            Entry {
                path: staged.path,
                ..written.entry
            }
        };
        delete.content = 1;
        delete.count = 1;
        self.live.push(delete);
        self.publish("delete", &[])
    }
    fn stage(&self, op: &str, removed: &[Entry]) -> Result<TableMetadata> {
        let id = self.next();
        let base = format!("{}/metadata/snap-{id}", self.io.location());
        let mut snap = Snapshot {
            snapshot_id: id,
            parent_snapshot_id: self.table.current().map(|s| s.snapshot_id),
            sequence_number: id as u64,
            timestamp_ms: 1700000000000 + id,
            manifest_list: format!("{base}.avro"),
            summary: [("operation".into(), op.into())].into(),
            schema_id: Some(self.table.schema_id()),
            first_row_id: None,
            added_rows: None,
        };
        let mut list = vec![];
        for kind in 0..=1 {
            let group = |entries: &[Entry]| {
                entries
                    .iter()
                    .filter(|e| u64::from(e.content != 0) == kind)
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let live = group(&self.live);
            let gone = group(removed);
            if live.is_empty() && gone.is_empty() {
                continue;
            }
            let (mut m, bytes) = manifest::encode_manifest(
                &self.table,
                &snap,
                format!("{base}-{kind}.avro"),
                &live,
                &gone,
                [kind as u8 + 10; 16],
            )?;
            self.storage.put(&m.manifest_path, &bytes)?;
            if kind == 0
                && live
                    .iter()
                    .all(|e| e.snapshot != id && e.first_row.is_some())
            {
                m.first_row_id = self.table.next_row_id();
            }
            list.push(m)
        }
        manifest::allocate_list(&self.table, &mut snap, &mut list)?;
        self.storage.put(
            &snap.manifest_list,
            &manifest::encode_list(&snap, &list, [22; 16])?,
        )?;
        Ok(self.table.with_snapshot(&snap)?)
    }
    fn publish(&mut self, op: &str, removed: &[Entry]) -> Result<()> {
        let id = self.next();
        let table = self.stage(op, removed)?;
        let v = (id - 1).to_string();
        let req = if id == 1 {
            CommitRequirement::Create
        } else {
            CommitRequirement::Version(&v)
        };
        assert_eq!(
            commit(&self.io, req, &table)?,
            CommitOutcome::Published(id.to_string())
        );
        self.table = TableMetadata::parse(&self.io.load()?.unwrap().1)?;
        self.live = entries(&self.io, &self.table, self.table.current().unwrap())?;
        Ok(())
    }
    fn read(&self) -> Result<RecordBatch> {
        let mut fields = self.table.fields().to_vec();
        if self.table.format() == 3 {
            fields.extend(lineage_fields())
        }
        let rows = scan(&self.table, &self.live, &fields, |p| {
            Ok(self.io.get(p)?.into())
        })?;
        Ok(arrow_select::concat::concat_batches(
            &arrow_schema(&fields)?,
            &rows,
        )?)
    }
    fn check(&mut self, expected: Value) -> Result<()> {
        let rows = self.read()?;
        let actual = (0..rows.num_rows())
            .map(|i| {
                (0..rows.num_columns())
                    .map(|j| {
                        rows.column(j)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .value(i)
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(json!(actual), expected);
        let path = format!(
            "{}/metadata/v{}.metadata.json",
            local_path(self.io.location())?,
            self.next() - 1
        );
        self.checks.push((path, self.table.format() == 3, expected));
        Ok(())
    }
    fn compact(&mut self) -> Result<()> {
        let batch = self.read()?;
        let removed = std::mem::take(&mut self.live);
        let mut file = self.put("compact.parquet", &write_parquet(&batch)?)?;
        file.count = batch.num_rows() as u64;
        self.live.push(file);
        self.publish("replace", &removed)?;
        assert_eq!(batch, self.read()?);
        Ok(())
    }
}

#[test]
fn native_iceberg_scan() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut v2 = Fixture::new(dir.path().join("v2"), 2)?;
    v2.append(vec![1, 2, 3])?;
    v2.check(json!([[1], [2], [3]]))?;
    v2.delete(1)?;
    v2.check(json!([[1], [3]]))?;
    let mut meta = v2.table.json().clone();
    meta["current-schema-id"] = json!(1);
    meta["last-column-id"] = json!(2);
    meta["schemas"].as_array_mut().unwrap().push(json!({"type":"struct","schema-id":1,"fields":[
        {"id":1,"name":"renamed","type":"long","required":true},
        {"id":2,"name":"score","type":"long","required":true,"initial-default":42,"write-default":42}
    ]}));
    v2.table = TableMetadata::validate(meta)?;
    v2.publish("replace", &[])?;
    v2.check(json!([[1, 42], [3, 42]]))?;
    v2.compact()?;
    v2.check(json!([[1, 42], [3, 42]]))?;

    let mut v3 = Fixture::new(dir.path().join("v3 数据 lake"), 3)?;
    v3.append(vec![4, 5, 6])?;
    v3.check(json!([[4, 0, 1], [5, 1, 1], [6, 2, 1]]))?;
    v3.delete(0)?;
    v3.check(json!([[5, 1, 1], [6, 2, 1]]))?;
    v3.compact()?;
    v3.check(json!([[5, 1, 1], [6, 2, 1]]))?;

    let mut upgrade = Fixture::new(dir.path().join("升级 100% #?"), 2)?;
    upgrade.append(vec![7, 8])?;
    let mut meta = upgrade.table.json().clone();
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(0);
    upgrade.table = TableMetadata::validate(meta)?;
    upgrade.append(vec![9])?;
    let old = entries(&upgrade.io, &upgrade.table, &upgrade.table.snapshots()[&1])?;
    let lineage = lineage_fields();
    for fields in [&lineage[..], &lineage[1..]] {
        let rows = scan(&upgrade.table, &old, fields, |p| {
            Ok(upgrade.io.get(p)?.into())
        })?;
        assert_eq!(rows[0].num_rows(), 2);
        assert!(rows[0].columns().iter().all(|a| a.null_count() == 2));
        let mut bad = upgrade.live[0].clone();
        bad.first_row = None;
        assert!(
            scan(&upgrade.table, &[bad], fields, |p| Ok(upgrade
                .io
                .get(p)?
                .into()))
            .is_err()
        );
    }
    assert_eq!(upgrade.live[0].first_row, Some(0));
    assert_eq!(upgrade.live[1].first_row, Some(2));
    upgrade.check(json!([[7, 0, 1], [8, 1, 1], [9, 2, 2]]))?;
    upgrade.compact()?;
    upgrade.check(json!([[7, 0, 1], [8, 1, 1], [9, 2, 2]]))?;

    let mut eq = Fixture::new(dir.path().join("equality"), 2)?;
    eq.append(vec![10, 20, 30])?;
    let batch = RecordBatch::try_new(
        arrow_schema(eq.table.fields())?,
        vec![Arc::new(Int64Array::from(vec![20]))],
    )?;
    let written = write_equality_deletes(eq.table.fields(), &[1], &[batch])?;
    eq.live.push(Entry {
        content: 2,
        equality_ids: vec![1],
        count: written.record_count,
        ..eq.put("eq.parquet", &written.bytes)?
    });
    eq.publish("delete", &[])?;
    eq.check(json!([[10], [30]]))?;

    let mut stats_v3 = Fixture::new(dir.path().join("stats_v3"), 3)?;
    let mut meta = stats_v3.table.json().clone();
    meta["last-column-id"] = json!(2);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "score", "long", true)));
    meta["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 1, "field-id": 1000, "name": "item", "transform": "identity"}]
    }]);
    meta["last-partition-id"] = json!(1000);
    stats_v3.table = TableMetadata::validate(meta)?;
    let batch = RecordBatch::try_new(
        arrow_schema(stats_v3.table.fields())?,
        vec![
            Arc::new(Int64Array::from(vec![10, 10])),
            Arc::new(Int64Array::from(vec![100, 200])),
        ],
    )?;
    let written = write_data_file(
        stats_v3.table.fields(),
        &[batch],
        ParquetCompression::Snappy,
    )?;
    let mut entry = stats_v3.put("stats.parquet", &written.bytes)?;
    entry.count = written.record_count;
    entry.partition.insert("item".into(), Literal::Long(10));
    entry.stats = manifest::ColumnStats {
        column_sizes: [(1, 64), (2, 64)].into(),
        value_counts: [(1, 2), (2, 2)].into(),
        null_value_counts: [(1, 0), (2, 0)].into(),
        nan_value_counts: [(1, 0), (2, 0)].into(),
        lower_bounds: [
            (1, 10i64.to_le_bytes().to_vec()),
            (2, 100i64.to_le_bytes().to_vec()),
        ]
        .into(),
        upper_bounds: [
            (1, 10i64.to_le_bytes().to_vec()),
            (2, 200i64.to_le_bytes().to_vec()),
        ]
        .into(),
    };
    let mut snap = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1700000000001,
        manifest_list: format!("{}/metadata/snap-1.avro", stats_v3.io.location()),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(stats_v3.table.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mut m, m_bytes) = manifest::encode_manifest(
        &stats_v3.table,
        &snap,
        format!("{}/metadata/snap-1-0.avro", stats_v3.io.location()),
        &[entry.clone()],
        &[],
        [31; 16],
    )?;
    m.partitions = Some(vec![manifest::PartitionFieldSummary {
        contains_null: false,
        contains_nan: Some(false),
        lower_bound: Some(10i64.to_le_bytes().to_vec()),
        upper_bound: Some(10i64.to_le_bytes().to_vec()),
    }]);
    stats_v3.storage.put(&m.manifest_path, &m_bytes)?;
    let mut list = [m];
    manifest::allocate_list(&stats_v3.table, &mut snap, &mut list)?;
    stats_v3.storage.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [32; 16])?,
    )?;
    let next_table = stats_v3.table.with_snapshot(&snap)?;
    assert_eq!(
        commit(&stats_v3.io, CommitRequirement::Create, &next_table)?,
        CommitOutcome::Published("1".into())
    );
    stats_v3.table = TableMetadata::parse(&stats_v3.io.load()?.unwrap().1)?;
    stats_v3.live = entries(
        &stats_v3.io,
        &stats_v3.table,
        stats_v3.table.current().unwrap(),
    )?;
    assert_eq!(stats_v3.live[0].stats, entry.stats);
    stats_v3.check(json!([[10, 100, 0, 1], [10, 200, 1, 1]]))?;

    let mut checks = v2.checks;
    checks.extend(eq.checks);
    checks.extend(v3.checks);
    checks.extend(upgrade.checks);
    checks.extend(stats_v3.checks);
    let mut child =
        Command::new(std::env::var_os("DUCKDB_PYTHON").unwrap_or_else(|| "python3".into()))
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scan.py"))
            .stdin(Stdio::piped())
            .spawn()?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&checks)?)?;
    ensure!(
        child.wait()?.success(),
        "DuckDB 2.0.1 native interoperability failed"
    );
    Ok(())
}

#[test]
fn v3_rejects_forged_position_delete_history() -> Result<()> {
    for case in ["v2-manifest", "existing"] {
        let dir = tempfile::tempdir()?;
        let mut f = Fixture::new(dir.path().to_owned(), 3)?;
        f.append(vec![10, 20])?;
        f.delete(0)?;
        f.check(json!([[20, 1, 1]]))?;

        let prior = f.table.current().unwrap();
        let mut list = manifest::decode_list(prior, &f.io.get(&prior.manifest_list)?)?;
        let mut next = Snapshot {
            snapshot_id: 3,
            sequence_number: 3,
            parent_snapshot_id: Some(2),
            manifest_list: format!("{}/metadata/proposed", f.io.location()),
            ..prior.clone()
        };
        let vectors = Vectors::from([(f.live[0].path.clone(), [1].into_iter().collect())]);
        let pos = Entry {
            content: 1,
            count: 1,
            snapshot: if case == "existing" { 1 } else { 2 },
            sequence: 2,
            file_sequence: 2,
            ..f.put("pos.parquet", &position_deletes(&vectors)?)?
        };
        let v2 = Fixture::new(dir.path().join("writer"), 2)?;
        let (writer, origin) = if case == "v2-manifest" {
            (&v2.table, prior)
        } else {
            (&f.table, &next)
        };
        let (m, bytes) = manifest::encode_manifest(
            writer,
            origin,
            format!("{}/metadata/forged", f.io.location()),
            &[pos],
            &[],
            [55; 16],
        )?;
        f.io.put(&m.manifest_path, &bytes)?;
        list.push(m);
        manifest::allocate_list(&f.table, &mut next, &mut list)?;
        f.io.put(
            &next.manifest_list,
            &manifest::encode_list(&next, &list, [56; 16])?,
        )?;
        let proposed = f.table.with_snapshot(&next)?;
        let err = commit(&f.io, CommitRequirement::Version("2"), &proposed).unwrap_err();
        assert!(err.to_string().contains("position delete"), "{case}: {err}");
        assert_eq!(f.io.load()?.unwrap().0, "2");
    }
    Ok(())
}

#[test]
fn upgraded_position_delete_must_match_published_v2_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 2)?;
    f.append(vec![10, 20])?;
    f.delete(0)?;
    let mut meta = f.table.json().clone();
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(0);
    f.table = TableMetadata::validate(meta)?;
    let prior = f.table.current().unwrap();
    let mut retained = manifest::decode_list(prior, &f.io.get(&prior.manifest_list)?)?;
    let delete = retained.pop().unwrap();
    assert_eq!(delete.content, 1);
    // Even a correct v2 snapshot and file sequence cannot authenticate a
    // previously unpublished path, a substituted manifest or a changed data sequence.
    for case in ["path", "manifest", "sequence", "file-sequence"] {
        let mut next = Snapshot {
            snapshot_id: 3,
            sequence_number: 3,
            parent_snapshot_id: Some(2),
            manifest_list: format!("{}/metadata/list-{case}", f.io.location()),
            ..prior.clone()
        };
        let mut pos = f.live[1].clone();
        match case {
            "path" => {
                let vectors = Vectors::from([(f.live[0].path.clone(), [1].into_iter().collect())]);
                let new = f.put("new.parquet", &position_deletes(&vectors)?)?;
                pos.path = new.path;
                pos.size = new.size;
            }
            "sequence" => pos.sequence = 1,
            "file-sequence" => {
                pos.file_sequence = 1;
                pos.sequence = 1;
            }
            _ => {}
        }
        let v2 = Fixture::new(dir.path().join("v2"), 2)?;
        let (writer, origin) = if case == "manifest" {
            (&v2.table, prior)
        } else {
            (&f.table, &next)
        };
        let (m, bytes) = manifest::encode_manifest(
            writer,
            origin,
            format!("{}/metadata/forged-{case}", f.io.location()),
            &[pos],
            &[],
            [40; 16],
        )?;
        f.io.put(&m.manifest_path, &bytes)?;
        let mut list = retained.clone();
        list.push(m);
        manifest::allocate_list(&f.table, &mut next, &mut list)?;
        f.io.put(
            &next.manifest_list,
            &manifest::encode_list(&next, &list, [41; 16])?,
        )?;
        let proposed = f.table.with_snapshot(&next)?;
        let error = commit(&f.io, CommitRequirement::Version("2"), &proposed).unwrap_err();
        assert!(
            error.to_string().contains("position delete"),
            "{case}: {error}"
        );
        assert_eq!(f.io.load()?.unwrap().0, "2");
    }
    // Rewriting an existing position entry into a v3 manifest is legal.
    f.publish("replace", &[])?;
    f.check(json!([[20, 1, 1]]))?;
    let mut meta = f.table.json().clone();
    for key in ["snapshots", "snapshot-log"] {
        meta[key]
            .as_array_mut()
            .unwrap()
            .retain(|s| s["snapshot-id"] == 3);
    }
    let t = TableMetadata::validate(meta)?;
    assert_eq!(
        commit(&f.io, CommitRequirement::Version("3"), &t)?,
        CommitOutcome::Published("4".into())
    );
    assert_eq!(
        commit(&f.io, CommitRequirement::Version("4"), &t)?,
        CommitOutcome::Published("5".into())
    );
    Ok(())
}

#[test]
fn required_score_rejected_with_missing_and_null_parquet_values() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    let mut meta = f.table.json().clone();
    meta["schemas"][0]["fields"][0]["name"] = json!("id");
    f.table = TableMetadata::validate(meta)?;
    f.append(vec![10])?;
    let mut meta = f.table.json().clone();
    let mut schema = f.table.schema().clone();
    schema["schema-id"] = json!(1);
    schema["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "score", "long", false)));
    meta["schemas"].as_array_mut().unwrap().push(schema.clone());
    meta["current-schema-id"] = json!(1);
    meta["last-column-id"] = json!(2);
    f.table = TableMetadata::validate(meta)?;
    let batch = RecordBatch::try_new(
        arrow_schema(f.table.fields())?,
        vec![
            Arc::new(Int64Array::from(vec![20])),
            Arc::new(Int64Array::from(vec![None])),
        ],
    )?;
    let mut file = f.put("null.parquet", &write_parquet(&batch)?)?;
    file.count = 1;
    f.live.push(file);
    f.publish("append", &[])?;
    assert_eq!(f.read()?.column(1).null_count(), 2);

    let mut meta = f.table.json().clone();
    schema["schema-id"] = json!(2);
    schema["fields"][1]["required"] = json!(true);
    meta["schemas"].as_array_mut().unwrap().push(schema);
    meta["current-schema-id"] = json!(2);
    let result = TableMetadata::validate(meta)
        .map_err(goose_iceberg_catalog::CatalogStoreError::from)
        .and_then(|t| commit(&f.io, CommitRequirement::Version("2"), &t));
    assert!(result.unwrap_err().to_string().contains("optional"));
    assert_eq!(f.io.load()?.unwrap().0, "2");
    Ok(())
}

#[test]
fn new_positions_require_one_replacement_vector() -> Result<()> {
    for replace in [false, true] {
        let dir = tempfile::tempdir()?;
        let mut f = Fixture::new(dir.path().to_owned(), 3)?;
        f.append(vec![10, 20])?;
        f.delete(0)?;
        if !replace {
            let error = f.delete(1).unwrap_err();
            assert!(error.to_string().contains("duplicate deletion vector"));
            assert_eq!(f.io.load()?.unwrap().0, "2");
            continue;
        }
        let old = f.live.pop().unwrap();
        let path = f.live[0].path.clone();
        let vectors = Vectors::from([(path.clone(), [0, 1].into_iter().collect())]);
        let bytes = write_puffin(&vectors)?;
        let blob = &puffin_blobs(&bytes)?[0];
        let replacement = Entry {
            content: 1,
            count: 2,
            reference: Some(path),
            offset: Some(blob.offset as u64),
            length: Some(blob.length as u64),
            ..f.put("merged.puffin", &bytes)?
        };
        f.live.push(replacement);
        f.publish("delete", &[old])?;
        assert_eq!(f.read()?.num_rows(), 0);
    }
    Ok(())
}

fn expire_ancestors(t: &TableMetadata) -> Result<TableMetadata> {
    let mut meta = t.json().clone();
    for key in ["snapshots", "snapshot-log"] {
        meta[key]
            .as_array_mut()
            .unwrap()
            .retain(|s| s["snapshot-id"] == t.current().unwrap().snapshot_id);
    }
    Ok(TableMetadata::validate(meta)?)
}

#[test]
fn forged_existing_file_cannot_take_expiring_row_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    f.append(vec![10, 20])?;
    f.check(json!([[10, 0, 1], [20, 1, 1]]))?;

    let batch = RecordBatch::try_new(
        arrow_schema(f.table.fields())?,
        vec![Arc::new(Int64Array::from(vec![30, 40]))],
    )?;
    let b = f.put("b.parquet", &write_parquet(&batch)?)?;
    // Preserve A's origin, sequences, record count and explicit assignment.
    f.live[0].path = b.path;
    f.live[0].size = b.size;
    f.table = expire_ancestors(&f.stage("replace", &[])?)?;
    let s = f.table.current().unwrap();
    assert_eq!(s.allocation()?, Some(2..2));
    assert_eq!(
        manifest::decode_list(s, &f.io.get(&s.manifest_list)?)?[0].existing_files_count,
        1
    );
    f.live = entries(&f.io, &f.table, s)?;
    f.check(json!([[30, 0, 1], [40, 1, 1]]))?;
    let err = commit(&f.io, CommitRequirement::Version("1"), &f.table).unwrap_err();
    assert!(
        err.to_string().contains("unpublished existing data file"),
        "{err}"
    );
    assert_eq!(f.io.load()?.unwrap().0, "1");
    Ok(())
}

#[test]
#[cfg(unix)]
fn local_symlink_cannot_reallocate_the_same_parquet_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    let batch = RecordBatch::try_new(
        arrow_schema(f.table.fields())?,
        vec![Arc::new(Int64Array::from(vec![10, 20]))],
    )?;
    let bytes = write_parquet(&batch)?;
    let path = format!("{}/data/a.parquet", f.io.location());
    f.io.put(&path, &bytes)?;
    f.live.push(Entry {
        path,
        size: bytes.len() as u64,
        count: 2,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    });
    f.publish("append", &[])?;
    f.check(json!([[10, 0, 1], [20, 1, 1]]))?;

    std::os::unix::fs::symlink("data", dir.path().join("alias"))?;
    let alias = format!("{}/alias/a.parquet", f.io.location());
    assert_eq!(std::fs::read(local_path(&alias)?)?, bytes);
    f.live[0] = Entry {
        path: alias.clone(),
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        first_row: None,
        ..f.live[0].clone()
    };
    let next = expire_ancestors(&f.stage("replace", &[])?)?;
    assert_eq!(next.current().unwrap().allocation()?, Some(2..4));
    let err = commit(&f.io, CommitRequirement::Version("1"), &next).unwrap_err();
    assert!(err.to_string().contains("symlink"), "{err}");
    assert_eq!(f.io.load()?.unwrap().0, "1");
    assert!(f.io.get(&alias).is_err());
    assert!(f.io.put(&alias, &bytes).is_err());
    Ok(())
}

#[test]
#[cfg(unix)]
fn local_delete_and_manifest_symlinks_are_rejected() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    f.append(vec![10, 20])?;
    f.delete(0)?;
    let s = f.table.current().unwrap();
    let list = manifest::decode_list(s, &f.io.get(&s.manifest_list)?)?;
    for path in [&f.live[1].path, &list[0].manifest_path, &s.manifest_list] {
        let path = std::path::PathBuf::from(local_path(path)?);
        let original = path.with_extension("original");
        std::fs::rename(&path, &original)?;
        std::os::unix::fs::symlink(&original, &path)?;
        let err = entries(&f.io, &f.table, s).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        std::fs::remove_file(&path)?;
        std::fs::rename(original, path)?;
    }
    f.io.validate_object_path("s3://bucket/alias/../a//b")?;
    Ok(())
}

#[test]
fn local_dot_alias_cannot_reallocate_the_same_parquet_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    f.append(vec![10, 20])?;
    f.check(json!([[10, 0, 1], [20, 1, 1]]))?;
    let original = &f.live[0].path;
    let alias = original.replace("/data/", "/data/./");
    assert_ne!(&alias, original);
    assert_eq!(f.io.get(&alias)?, f.io.get(original)?);
    f.live[0] = Entry {
        path: alias,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        first_row: None,
        ..f.live[0].clone()
    };
    f.table = expire_ancestors(&f.stage("replace", &[])?)?;
    f.live = entries(&f.io, &f.table, f.table.current().unwrap())?;
    f.check(json!([[10, 2, 2], [20, 3, 2]]))?;
    let err = commit(&f.io, CommitRequirement::Version("1"), &f.table).unwrap_err();
    assert!(err.to_string().contains("changed row allocation"), "{err}");
    assert_eq!(f.io.load()?.unwrap().0, "1");
    Ok(())
}

#[test]
fn promote_partition_upgrade_and_expire_with_legacy_positions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 2)?;
    let mut meta = f.table.json().clone();
    meta["last-column-id"] = json!(2);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "key", "int", true)));
    meta["last-partition-id"] = json!(1000);
    meta["partition-specs"][0]["fields"] =
        json!([{"name":"part","source-id":2,"field-id":1000,"transform":"identity"}]);
    f.table = TableMetadata::validate(meta)?;
    let batch = RecordBatch::try_new(
        arrow_schema(f.table.fields())?,
        vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Int32Array::from(vec![7, 7])),
        ],
    )?;
    let mut data = f.put("rows.parquet", &write_parquet(&batch)?)?;
    data.count = 2;
    data.partition.insert("part".into(), Literal::Int(7));
    let vectors = Vectors::from([(data.path.clone(), [0].into_iter().collect())]);
    let pos = Entry {
        content: 1,
        count: 1,
        partition: data.partition.clone(),
        ..f.put("positions.parquet", &position_deletes(&vectors)?)?
    };
    f.live = vec![data, pos];
    f.publish("append", &[])?;
    assert_eq!(f.live[1].partition["part"], Literal::Int(7));
    assert_eq!(f.read()?.num_rows(), 1);

    let mut meta = f.table.json().clone();
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(0);
    let mut schema = f.table.schema().clone();
    schema["schema-id"] = json!(1);
    schema["fields"][1]["type"] = json!("long");
    meta["schemas"].as_array_mut().unwrap().push(schema);
    meta["current-schema-id"] = json!(1);
    f.table = TableMetadata::validate(meta)?;
    let prior = f.table.current().unwrap();
    let mut list = manifest::decode_list(prior, &f.io.get(&prior.manifest_list)?)?;
    let mut snap = Snapshot {
        snapshot_id: 2,
        sequence_number: 2,
        parent_snapshot_id: Some(1),
        schema_id: Some(1),
        manifest_list: format!("{}/metadata/upgrade.avro", f.io.location()),
        ..prior.clone()
    };
    manifest::allocate_list(&f.table, &mut snap, &mut list)?;
    f.io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [7; 16])?,
    )?;
    let next = expire_ancestors(&f.table.with_snapshot(&snap)?)?;
    assert_eq!(
        commit(&f.io, CommitRequirement::Version("1"), &next)?,
        CommitOutcome::Published("2".into())
    );
    f.table = TableMetadata::parse(&f.io.load()?.unwrap().1)?;
    f.live = entries(&f.io, &f.table, &snap)?;
    assert_eq!(f.live[1].partition["part"], Literal::Long(7));
    f.check(json!([[20, 7, 1, 1]]))?;
    Ok(())
}

fn check_pruned_field(old: Field, physical: Option<i64>, expected_error: &str) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    let mut meta = f.table.json().clone();
    meta["last-column-id"] = json!(old.id);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(old));
    f.table = TableMetadata::validate(meta.clone())?;
    commit(&f.io, CommitRequirement::Create, &f.table)?;

    let mut evolved = f.table.schema().clone();
    evolved["schema-id"] = json!(1);
    evolved["fields"][1] = json!(Field::new(old.id, &old.name, "long", false));
    meta["schemas"].as_array_mut().unwrap().push(evolved);
    meta["current-schema-id"] = json!(1);
    f.table = TableMetadata::validate(meta)?;
    let batch = RecordBatch::try_new(
        arrow_schema(f.table.fields())?,
        vec![
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(Int64Array::from(vec![physical])),
        ],
    )?;
    let mut data = f.put("evolved.parquet", &write_parquet(&batch)?)?;
    data.count = 1;
    f.live.push(data);
    f.table = f.stage("append", &[])?;
    commit(&f.io, CommitRequirement::Version("1"), &f.table)?;
    f.live = entries(&f.io, &f.table, f.table.current().unwrap())?;
    let read = f.read()?;
    let col = read
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(col.iter().collect::<Vec<_>>(), [physical]);

    // Direct selection of schema 0 must fail even with all history intact.
    let mut meta = f.table.json().clone();
    meta["current-schema-id"] = json!(0);
    let err = commit(
        &f.io,
        CommitRequirement::Version("2"),
        &TableMetadata::validate(meta.clone())?,
    )
    .unwrap_err();
    assert!(err.to_string().contains(expected_error), "{err}");

    let mut dropped = f.table.schema().clone();
    dropped["schema-id"] = json!(2);
    dropped["fields"].as_array_mut().unwrap().pop();
    meta["schemas"].as_array_mut().unwrap().push(dropped);
    meta["current-schema-id"] = json!(2);
    f.table = TableMetadata::validate(meta)?;
    f.table = f.stage("replace", &[])?;
    commit(&f.io, CommitRequirement::Version("2"), &f.table)?;
    assert_eq!(
        entries(&f.io, &f.table, f.table.current().unwrap())?,
        f.live
    );

    let expired = expire_ancestors(&f.table)?;
    let mut pruned = expired.json().clone();
    pruned["schemas"].as_array_mut().unwrap().remove(1);
    let t = TableMetadata::validate(pruned.clone())?;
    let err = commit(&f.io, CommitRequirement::Version("3"), &t).unwrap_err();
    assert!(err.to_string().contains(expected_error), "{err}");
    assert_eq!(f.io.load()?.unwrap().0, "3");

    // Simulate a catalog written by the old validator to exercise the
    // second commit independently of the new pruning guard.
    f.io.compare_and_swap(Some("3"), &t.to_bytes()?)?;
    let mut restored = pruned["schemas"][0].clone();
    restored["schema-id"] = json!(3);
    // A second drop must not mask the missing schema 1 promotion or
    // relaxation, even when the proposed current schema omits the field.
    let mut redropped = pruned.clone();
    let mut fourth = t.schema().clone();
    fourth["schema-id"] = json!(4);
    redropped["schemas"]
        .as_array_mut()
        .unwrap()
        .extend([restored.clone(), fourth]);
    redropped["current-schema-id"] = json!(4);
    let err = commit(
        &f.io,
        CommitRequirement::Version("4"),
        &TableMetadata::validate(redropped)?,
    )
    .unwrap_err();
    assert!(err.to_string().contains("deleted field"), "{err}");
    for switch in [true, false] {
        let mut bad = pruned.clone();
        if switch {
            bad["current-schema-id"] = json!(0);
        } else {
            bad["schemas"]
                .as_array_mut()
                .unwrap()
                .push(restored.clone());
            bad["current-schema-id"] = json!(3);
        }
        let err = TableMetadata::validate(bad)
            .map_err(goose_iceberg_catalog::CatalogStoreError::from)
            .and_then(|t| commit(&f.io, CommitRequirement::Version("4"), &t))
            .unwrap_err();
        assert!(err.to_string().contains("deleted field"), "{err}");
    }
    assert_eq!(f.io.load()?.unwrap().0, "4");
    Ok(())
}

#[test]
fn long_column_cannot_be_demoted_or_restored_as_int_after_pruning() -> Result<()> {
    check_pruned_field(
        Field::new(20, "value", "int", false),
        Some(5_000_000_000),
        "incompatible field history",
    )
}

#[test]
fn null_score_cannot_become_required_after_pruning() -> Result<()> {
    check_pruned_field(Field::new(2, "score", "long", true), None, "optional")
}

#[test]
fn missing_required_score_cannot_be_restored_after_a_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut f = Fixture::new(dir.path().to_owned(), 3)?;
    let mut meta = f.table.json().clone();
    meta["last-column-id"] = json!(2);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "score", "long", true)));
    f.table = TableMetadata::validate(meta.clone())?;
    commit(&f.io, CommitRequirement::Create, &f.table)?;
    meta["current-schema-id"] = json!(1);
    meta["schemas"].as_array_mut().unwrap().push(json!({
        "schema-id":1, "type":"struct", "fields":[Field::new(1, "item", "long", true)]
    }));
    f.table = TableMetadata::validate(meta)?;
    let batch = RecordBatch::try_new(
        arrow_schema(f.table.fields())?,
        vec![Arc::new(Int64Array::from(vec![10]))],
    )?;
    let mut data = f.put("missing.parquet", &write_parquet(&batch)?)?;
    data.count = 1;
    f.live.push(data);
    f.table = f.stage("append", &[])?;
    commit(&f.io, CommitRequirement::Version("1"), &f.table)?;
    let mut meta = f.table.json().clone();
    meta["current-schema-id"] = json!(0);
    let err = commit(
        &f.io,
        CommitRequirement::Version("2"),
        &TableMetadata::validate(meta)?,
    )
    .unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    Ok(())
}
