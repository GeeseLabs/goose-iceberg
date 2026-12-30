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

#![cfg(feature = "local")]

use anyhow::Result;
use goose_iceberg_catalog::Catalog;
use goose_iceberg_catalog::CommitOutcome;
use goose_iceberg_catalog::CommitRequirement;
use goose_iceberg_catalog::LocalCatalog;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::commit;
use goose_iceberg_catalog::update;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use serde_json::json;

fn empty(io: &LocalCatalog) -> goose_iceberg_catalog::Result<TableMetadata> {
    Ok(TableMetadata::new(
        3,
        "e7017fd8-37b4-47d6-a444-5288f14ba204",
        io.location(),
        0,
        &[Field::new(1, "id", "long", true)],
    )?)
}

#[test]
fn rebase_after_conflict() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut attempts = 0;
    let result = update(&io, 1, |old| {
        attempts += 1;
        if let Some(table) = old {
            let mut meta = table.json().clone();
            meta["properties"]["owner"] = json!("second");
            Ok(TableMetadata::validate(meta)?)
        } else {
            let table = empty(&io)?;
            assert_eq!(
                commit(&io, CommitRequirement::Create, &table)?,
                CommitOutcome::Published("1".into())
            );
            Ok(table)
        }
    })?;
    assert_eq!(result, CommitOutcome::Published("2".into()));
    assert_eq!(attempts, 2);
    assert_eq!(
        TableMetadata::parse(&io.load()?.unwrap().1)?.json()["properties"]["owner"],
        "second"
    );
    Ok(())
}

#[test]
fn side_branch_cannot_hide_allocation_from_cas() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut t = empty(&io)?;
    for id in 1..=2 {
        let path = format!("{}/metadata/{id}", io.location());
        let mut s = Snapshot {
            snapshot_id: id,
            parent_snapshot_id: t.current().map(|s| s.snapshot_id),
            sequence_number: id as u64,
            timestamp_ms: id,
            manifest_list: format!("{path}.list"),
            summary: [("operation".into(), "append".into())].into(),
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        };
        let data = Entry {
            path: format!("{}/data/{id}", io.location()),
            size: 16,
            snapshot: id,
            count: 1,
            sequence: id as u64,
            file_sequence: id as u64,
            ..Entry::default()
        };
        let (m, bytes) = manifest::encode_manifest(&t, &s, path, &[data], &[], [1; 16])?;
        io.put(&m.manifest_path, &bytes)?;
        let mut list = [m];
        manifest::allocate_list(&t, &mut s, &mut list)?;
        io.put(
            &s.manifest_list,
            &manifest::encode_list(&s, &list, [2; 16])?,
        )?;
        t = t.with_snapshot(&s)?;
    }
    let mut meta = t.json().clone();
    meta["current-snapshot-id"] = json!(1);
    meta["refs"] =
        json!({"main":{"type":"branch","snapshot-id":1},"side":{"type":"branch","snapshot-id":2}});
    meta["next-row-id"] = json!(1);
    meta["snapshots"][1]["added-rows"] = json!(0);
    let invalid = TableMetadata::validate(meta)?;
    assert!(commit(&io, CommitRequirement::Create, &invalid).is_err());
    assert!(io.load()?.is_none());
    assert_eq!(
        commit(&io, CommitRequirement::Create, &t)?,
        CommitOutcome::Published("1".into())
    );
    Ok(())
}

#[test]
fn cas_preserves_id_cursors_and_definitions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut meta = empty(&io)?.json().clone();
    meta["last-column-id"] = json!(20);
    meta["last-partition-id"] = json!(1005);
    commit(
        &io,
        CommitRequirement::Create,
        &TableMetadata::validate(meta.clone())?,
    )?;
    for (pointer, value) in [
        ("/last-column-id", json!(1)),
        ("/last-partition-id", json!(999)),
        ("/schemas/0/fields/0/name", json!("other")),
        (
            "/partition-specs/0/fields",
            json!([{"field-id":1001,"source-id":1,"name":"part","transform":"identity"}]),
        ),
    ] {
        let mut bad = meta.clone();
        *bad.pointer_mut(pointer).unwrap() = value;
        assert!(
            commit(
                &io,
                CommitRequirement::Version("1"),
                &TableMetadata::validate(bad)?
            )
            .is_err(),
            "{pointer}"
        );
    }
    assert_eq!(io.load()?.unwrap().0, "1");
    Ok(())
}

#[test]
fn retained_manifests_and_rewritten_files_keep_their_row_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = empty(&io)?;
    let mut first = Snapshot {
        snapshot_id: 20,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1,
        manifest_list: format!("{}/metadata/first", io.location()),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let mut list = Vec::new();
    for name in ["a", "b"] {
        let entry = Entry {
            path: format!("{}/data/{name}", io.location()),
            count: 2,
            size: 10,
            snapshot: 20,
            sequence: 1,
            file_sequence: 1,
            ..Entry::default()
        };
        let (m, bytes) = manifest::encode_manifest(
            &t,
            &first,
            format!("{}/metadata/{name}", io.location()),
            &[entry],
            &[],
            [1; 16],
        )?;
        io.put(&m.manifest_path, &bytes)?;
        list.push(m);
    }
    manifest::allocate_list(&t, &mut first, &mut list)?;
    io.put(
        &first.manifest_list,
        &manifest::encode_list(&first, &list, [2; 16])?,
    )?;
    let t = t.with_snapshot(&first)?;
    commit(&io, CommitRequirement::Create, &t)?;
    let mut files = goose_iceberg_catalog::entries(&io, &t, &first)?;
    for case in ["swap", "rewrite", "valid"] {
        let mut second = Snapshot {
            snapshot_id: 10,
            sequence_number: 2,
            parent_snapshot_id: Some(20),
            manifest_list: format!("{}/metadata/{case}", io.location()),
            ..first.clone()
        };
        let mut retained = list.clone();
        if case == "swap" {
            retained[0].first_row_id = Some(2);
            retained[1].first_row_id = Some(0);
        } else if case == "rewrite" {
            files[0].first_row = Some(2);
            files[1].first_row = Some(0);
            let (m, bytes) = manifest::encode_manifest(
                &t,
                &second,
                format!("{}/metadata/new", io.location()),
                &files,
                &[],
                [3; 16],
            )?;
            io.put(&m.manifest_path, &bytes)?;
            retained = vec![m];
        } else {
            retained.reverse();
        }
        manifest::allocate_list(&t, &mut second, &mut retained)?;
        io.put(
            &second.manifest_list,
            &manifest::encode_list(&second, &retained, [4; 16])?,
        )?;
        let next = t.with_snapshot(&second)?;
        let result = commit(&io, CommitRequirement::Version("1"), &next);
        if case == "valid" {
            assert_eq!(result?, CommitOutcome::Published("2".into()));
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("changed row allocation")
            );
        }
    }
    Ok(())
}

fn snapshot(io: &LocalCatalog, id: i64, parent: Option<i64>) -> Snapshot {
    Snapshot {
        snapshot_id: id,
        parent_snapshot_id: parent,
        sequence_number: id as u64,
        timestamp_ms: id,
        manifest_list: format!("{}/metadata/list-{id}", io.location()),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    }
}

fn stage_data(
    io: &LocalCatalog,
    table: &TableMetadata,
    s: &Snapshot,
    name: &str,
    existing: &[Entry],
) -> Result<manifest::ManifestFile> {
    let new = Entry {
        path: format!("{}/data/{name}", io.location()),
        count: 2,
        size: 10,
        snapshot: s.snapshot_id,
        sequence: s.sequence_number,
        file_sequence: s.sequence_number,
        ..Entry::default()
    };
    let (m, bytes) = manifest::encode_manifest(
        table,
        s,
        format!("{}/metadata/{name}", io.location()),
        if existing.is_empty() {
            std::slice::from_ref(&new)
        } else {
            existing
        },
        &[],
        [1; 16],
    )?;
    io.put(&m.manifest_path, &bytes)?;
    Ok(m)
}

fn stage_list(
    io: &LocalCatalog,
    t: &TableMetadata,
    mut s: Snapshot,
    list: &mut [manifest::ManifestFile],
) -> Result<TableMetadata> {
    manifest::allocate_list(t, &mut s, list)?;
    io.put(&s.manifest_list, &manifest::encode_list(&s, list, [2; 16])?)?;
    Ok(t.with_snapshot(&s)?)
}

fn expire(t: &TableMetadata, id: i64) -> Result<TableMetadata> {
    let mut meta = t.json().clone();
    for key in ["snapshots", "snapshot-log"] {
        meta[key]
            .as_array_mut()
            .unwrap()
            .retain(|s| s["snapshot-id"] != id);
    }
    Ok(TableMetadata::validate(meta)?)
}

#[test]
fn atomic_update_can_retain_an_allocation_from_its_new_parent() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = empty(&io)?;
    commit(&io, CommitRequirement::Create, &t)?;
    let first = snapshot(&io, 1, None);
    let mut list = [stage_data(&io, &t, &first, "a", &[])?];
    let t = stage_list(&io, &t, first, &mut list)?;
    assert_eq!(t.current().unwrap().allocation()?, Some(0..2));
    let mut changed = list.clone();
    changed[0].first_row_id = None;
    let mut bad = snapshot(&io, 2, Some(1));
    bad.manifest_list.push_str("-changed");
    let bad = stage_list(&io, &t, bad, &mut changed)?;
    let err = commit(&io, CommitRequirement::Version("1"), &bad).unwrap_err();
    assert!(err.to_string().contains("changed row allocation"), "{err}");

    let t = stage_list(&io, &t, snapshot(&io, 2, Some(1)), &mut list)?;
    assert_eq!(t.current().unwrap().allocation()?, Some(2..2));
    assert_eq!(
        commit(&io, CommitRequirement::Version("1"), &t)?,
        CommitOutcome::Published("2".into())
    );
    Ok(())
}

#[test]
fn expiration_cannot_hide_swapped_manifest_or_file_allocations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = empty(&io)?;
    let first = snapshot(&io, 1, None);
    let mut list = [
        stage_data(&io, &t, &first, "a", &[])?,
        stage_data(&io, &t, &first, "b", &[])?,
    ];
    let t = stage_list(&io, &t, first, &mut list)?;
    assert_eq!(list.each_ref().map(|m| m.first_row_id), [Some(0), Some(2)]);
    commit(&io, CommitRequirement::Create, &t)?;
    let mut files = goose_iceberg_catalog::entries(&io, &t, t.current().unwrap())?;
    files[0].first_row = Some(2);
    files[1].first_row = Some(0);
    for rewrite in [false, true] {
        let mut s = snapshot(&io, 2, Some(1));
        let mut proposed = list.to_vec();
        if rewrite {
            s.manifest_list.push_str("-rewrite");
            let mut m = stage_data(&io, &t, &s, "rewrite", &files)?;
            m.first_row_id = Some(4);
            proposed = vec![m];
        } else {
            proposed[0].first_row_id = Some(2);
            proposed[1].first_row_id = Some(0);
        }
        let next = expire(&stage_list(&io, &t, s, &mut proposed)?, 1)?;
        assert_eq!(next.current().unwrap().allocation()?, Some(4..4));
        let error = commit(&io, CommitRequirement::Version("1"), &next).unwrap_err();
        assert!(
            error.to_string().contains("changed row allocation"),
            "{error}"
        );
        assert_eq!(io.load()?.unwrap().0, "1");
    }
    Ok(())
}

fn upgraded(io: &LocalCatalog) -> Result<(TableMetadata, manifest::ManifestFile)> {
    let mut meta = empty(io)?.json().clone();
    meta["format-version"] = json!(2);
    meta.as_object_mut().unwrap().remove("next-row-id");
    let t = TableMetadata::validate(meta)?;
    let s = snapshot(io, 1, None);
    let mut list = [stage_data(io, &t, &s, "old", &[])?];
    let t = stage_list(io, &t, s, &mut list)?;
    let mut meta = t.json().clone();
    meta["refs"]["legacy"] = json!({"type":"tag","snapshot-id":1});
    commit(
        io,
        CommitRequirement::Create,
        &TableMetadata::validate(meta.clone())?,
    )?;
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(0);
    let [m] = list;
    Ok((TableMetadata::validate(meta)?, m))
}

#[test]
fn sibling_branches_allocate_the_same_v2_file_independently() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let (t, old) = upgraded(&io)?;
    let mut left = [old.clone()];
    let t = stage_list(&io, &t, snapshot(&io, 2, Some(1)), &mut left)?;
    commit(&io, CommitRequirement::Version("1"), &t)?;
    let mut meta = t.json().clone();
    meta["refs"]["left"] = meta["refs"]["main"].clone();
    meta["refs"]["main"]["snapshot-id"] = json!(1);
    meta["current-snapshot-id"] = json!(1);
    let t = TableMetadata::validate(meta)?;
    let mut right = [old];
    let t = stage_list(&io, &t, snapshot(&io, 3, Some(1)), &mut right)?;
    assert_eq!(
        (left[0].first_row_id, right[0].first_row_id),
        (Some(0), Some(2))
    );
    assert_eq!(
        commit(&io, CommitRequirement::Version("2"), &t)?,
        CommitOutcome::Published("3".into())
    );
    let bad = stage_list(&io, &t, snapshot(&io, 4, Some(3)), &mut left)?;
    assert!(commit(&io, CommitRequirement::Version("3"), &bad).is_err());
    Ok(())
}

#[test]
fn tagged_v2_survives_expiration_of_first_v3_assignment() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let (t, old) = upgraded(&io)?;
    let mut list = [old];
    let t = stage_list(&io, &t, snapshot(&io, 2, Some(1)), &mut list)?;
    commit(&io, CommitRequirement::Version("1"), &t)?;
    let t = stage_list(&io, &t, snapshot(&io, 3, Some(2)), &mut list)?;
    commit(&io, CommitRequirement::Version("2"), &t)?;
    let t = expire(&t, 2)?;
    assert_eq!(
        commit(&io, CommitRequirement::Version("3"), &t)?,
        CommitOutcome::Published("4".into())
    );
    let t = stage_list(&io, &t, snapshot(&io, 4, Some(3)), &mut list)?;
    assert_eq!(
        commit(&io, CommitRequirement::Version("4"), &t)?,
        CommitOutcome::Published("5".into())
    );
    Ok(())
}

#[test]
fn retained_explicit_manifest_at_cursor_can_follow_a_new_allocation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = empty(&io)?;
    let first = snapshot(&io, 1, None);
    let mut list = [stage_data(&io, &t, &first, "a", &[])?];
    let t = stage_list(&io, &t, first, &mut list)?;
    let files = goose_iceberg_catalog::entries(&io, &t, t.current().unwrap())?;
    let second = snapshot(&io, 2, Some(1));
    let mut retained = stage_data(&io, &t, &second, "explicit", &files)?;
    retained.first_row_id = Some(2);
    let t = stage_list(&io, &t, second, std::slice::from_mut(&mut retained))?;
    assert_eq!(t.current().unwrap().allocation()?, Some(2..2));
    commit(&io, CommitRequirement::Create, &t)?;
    let third = snapshot(&io, 3, Some(2));
    let mut list = [stage_data(&io, &t, &third, "new", &[])?, retained];
    let t = stage_list(&io, &t, third, &mut list)?;
    assert_eq!(list.each_ref().map(|m| m.first_row_id), [Some(2), Some(2)]);
    assert_eq!(
        commit(&io, CommitRequirement::Version("1"), &t)?,
        CommitOutcome::Published("2".into())
    );
    Ok(())
}

#[test]
fn pruning_cannot_reset_column_or_partition_id_history() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut meta = empty(&io)?.json().clone();
    meta["schemas"][0]["fields"][0] = json!(Field::new(20, "value", "long", false));
    meta["last-column-id"] = json!(20);
    meta["partition-specs"][0]["fields"] =
        json!([{"field-id":1005,"source-id":20,"name":"part","transform":"identity"}]);
    meta["last-partition-id"] = json!(1005);
    commit(
        &io,
        CommitRequirement::Create,
        &TableMetadata::validate(meta.clone())?,
    )?;
    meta["schemas"][0]["schema-id"] = json!(1);
    meta["current-schema-id"] = json!(1);
    meta["partition-specs"][0]["spec-id"] = json!(1);
    meta["default-spec-id"] = json!(1);
    for (path, value) in [
        ("/schemas/0/fields/0/type", json!("string")),
        ("/schemas/0/fields/0/name", json!("unrelated")),
        ("/schemas/0/fields/0/required", json!(true)),
        ("/partition-specs/0/fields/0/transform", json!("bucket[8]")),
        ("/partition-specs/0/fields/0/name", json!("other")),
        ("/partition-specs/0/fields/0/field-id", json!(1004)),
        (
            "/schemas/0/fields/1",
            json!(Field::new(19, "gap", "long", false)),
        ),
        (
            "/schemas/0/fields/1",
            json!(Field::new(21, "required", "long", true)),
        ),
    ] {
        let mut bad = meta.clone();
        if path.ends_with("/1") {
            bad["last-column-id"] = json!(21);
            bad["schemas"][0]["fields"]
                .as_array_mut()
                .unwrap()
                .push(value);
        } else {
            *bad.pointer_mut(path).unwrap() = value;
        }
        let bad = TableMetadata::validate(bad)?;
        assert!(
            commit(&io, CommitRequirement::Version("1"), &bad).is_err(),
            "{path}"
        );
    }
    let mut both = meta.clone();
    both["schemas"][0]["fields"][0]["type"] = json!("string");
    both["partition-specs"][0]["fields"][0]["transform"] = json!("bucket[8]");
    assert!(
        commit(
            &io,
            CommitRequirement::Version("1"),
            &TableMetadata::validate(both)?
        )
        .is_err()
    );
    assert_eq!(
        commit(
            &io,
            CommitRequirement::Version("1"),
            &TableMetadata::validate(meta)?
        )?,
        CommitOutcome::Published("2".into())
    );
    Ok(())
}

fn stage_with_score(io: &LocalCatalog, required: bool) -> Result<TableMetadata> {
    let mut meta = empty(io)?.json().clone();
    meta["last-column-id"] = json!(2);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "score", "int", required)));
    let t = TableMetadata::validate(meta)?;
    let first = snapshot(io, 1, None);
    let mut list = [stage_data(io, &t, &first, "a", &[])?];
    stage_list(io, &t, first, &mut list)
}

fn with_score(io: &LocalCatalog, required: bool) -> Result<TableMetadata> {
    let t = stage_with_score(io, required)?;
    commit(io, CommitRequirement::Create, &t)?;
    Ok(t)
}

fn without_score(t: &TableMetadata) -> Result<TableMetadata> {
    let mut meta = t.json().clone();
    let mut dropped = t.schema().clone();
    let id = t.schema_id() + 1;
    dropped["schema-id"] = json!(id);
    dropped["fields"].as_array_mut().unwrap().pop();
    meta["schemas"].as_array_mut().unwrap().push(dropped);
    meta["current-schema-id"] = json!(id);
    Ok(TableMetadata::validate(meta)?)
}

fn drop_score(io: &LocalCatalog, required: bool) -> Result<TableMetadata> {
    let t = without_score(&with_score(io, required)?)?;
    commit(io, CommitRequirement::Version("1"), &t)?;
    Ok(t)
}

#[test]
fn create_rejects_reuse_of_a_deleted_field_with_historical_data() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = without_score(&stage_with_score(&io, false)?)?;
    let mut meta = t.json().clone();
    let mut ranked = t.schema().clone();
    ranked["schema-id"] = json!(2);
    ranked["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "rank", "int", false)));
    meta["schemas"].as_array_mut().unwrap().push(ranked);
    meta["current-schema-id"] = json!(2);
    let err = commit(
        &io,
        CommitRequirement::Create,
        &TableMetadata::validate(meta.clone())?,
    )
    .unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    assert!(io.load()?.is_none());

    meta["last-column-id"] = json!(3);
    meta["schemas"][2]["fields"][1]["id"] = json!(3);
    assert_eq!(
        commit(
            &io,
            CommitRequirement::Create,
            &TableMetadata::validate(meta)?
        )?,
        CommitOutcome::Published("1".into())
    );
    Ok(())
}

#[test]
fn only_an_existing_schema_can_restore_a_dropped_id() -> Result<()> {
    for required in [false, true] {
        let dir = tempfile::tempdir()?;
        let io = LocalCatalog::new(dir.path())?;
        let mut meta = drop_score(&io, required)?.json().clone();
        let mut restored = meta["schemas"][0].clone();
        restored["schema-id"] = json!(2);
        restored["fields"][1]["type"] = json!("long");
        meta["current-schema-id"] = json!(0);
        assert_eq!(
            commit(
                &io,
                CommitRequirement::Version("2"),
                &TableMetadata::validate(meta.clone())?
            )?,
            CommitOutcome::Published("3".into())
        );
        // Even after a safe switch, the deletion remains in history.
        meta["schemas"].as_array_mut().unwrap().push(restored);
        meta["current-schema-id"] = json!(2);
        let err = commit(
            &io,
            CommitRequirement::Version("3"),
            &TableMetadata::validate(meta)?,
        )
        .unwrap_err();
        assert!(err.to_string().contains("deleted field 2"), "{err}");
    }
    Ok(())
}

#[test]
fn pruning_the_only_definition_cannot_hide_an_atomic_drop_and_reuse() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut meta = empty(&io)?.json().clone();
    let mut dropped = meta["schemas"][0].clone();
    dropped["schema-id"] = json!(1);
    meta["last-column-id"] = json!(2);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "score", "int", false)));
    commit(
        &io,
        CommitRequirement::Create,
        &TableMetadata::validate(meta.clone())?,
    )?;
    let mut second = meta["schemas"][0].clone();
    second["schema-id"] = json!(2);
    meta["schemas"] = json!([dropped, second]);
    meta["current-schema-id"] = json!(2);
    let err = commit(
        &io,
        CommitRequirement::Version("1"),
        &TableMetadata::validate(meta.clone())?,
    )
    .unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    meta["last-column-id"] = json!(3);
    meta["schemas"][1]["fields"][1]["id"] = json!(3);
    assert_eq!(
        commit(
            &io,
            CommitRequirement::Version("1"),
            &TableMetadata::validate(meta)?
        )?,
        CommitOutcome::Published("2".into())
    );
    Ok(())
}

#[test]
fn atomic_drop_write_and_switch_back_checks_every_new_writer() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = without_score(&with_score(&io, true)?)?;
    let mut second = snapshot(&io, 2, Some(1));
    second.schema_id = Some(1);
    let mut list = [stage_data(&io, &t, &second, "b", &[])?];
    let mut meta = stage_list(&io, &t, second, &mut list)?.json().clone();
    meta["current-schema-id"] = json!(0);
    let next = TableMetadata::validate(meta.clone())?;
    let err = commit(&io, CommitRequirement::Version("1"), &next).unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");

    // Replacing that file in a later snapshot of the same proposal cannot
    // hide the intervening write, even if its schema ID was omitted.
    meta["snapshots"][1]
        .as_object_mut()
        .unwrap()
        .remove("schema-id");
    let next = TableMetadata::validate(meta)?;
    let third = snapshot(&io, 3, Some(2));
    let mut list = [stage_data(&io, &next, &third, "c", &[])?];
    let next = stage_list(&io, &next, third, &mut list)?;
    let err = commit(&io, CommitRequirement::Version("1"), &next).unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    assert_eq!(io.load()?.unwrap().0, "1");
    Ok(())
}

#[test]
fn snapshot_schema_must_match_new_data_but_not_retained_manifests() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = drop_score(&io, true)?;
    let first = t.current().unwrap();
    let mut list = manifest::decode_list(first, &io.get(&first.manifest_list)?)?;
    let second = snapshot(&io, 2, Some(1));
    list.push(stage_data(&io, &t, &second, "b", &[])?);
    let bad = stage_list(&io, &t, second, &mut list)?;
    let err = commit(&io, CommitRequirement::Version("2"), &bad).unwrap_err();
    assert!(err.to_string().contains("writer schema"), "{err}");
    let mut meta = bad.json().clone();
    meta["snapshots"][1]["schema-id"] = json!(1);
    assert_eq!(
        commit(
            &io,
            CommitRequirement::Version("2"),
            &TableMetadata::validate(meta)?
        )?,
        CommitOutcome::Published("3".into())
    );
    Ok(())
}

#[test]
fn snapshot_schema_must_match_an_existing_only_data_manifest() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let original = with_score(&io, true)?;
    let files = goose_iceberg_catalog::entries(&io, &original, original.current().unwrap())?;
    let t = without_score(&original)?;
    let mut second = snapshot(&io, 2, Some(1));
    second.schema_id = Some(1);
    let mut list = [stage_data(&io, &original, &second, "rewrite", &files)?];
    assert_eq!(list[0].added_snapshot_id, 2);
    assert_eq!(list[0].added_files_count, 0);
    assert_eq!(list[0].existing_files_count, 1);
    let bad = stage_list(&io, &t, second, &mut list)?;
    let err = commit(&io, CommitRequirement::Version("1"), &bad).unwrap_err();
    assert!(err.to_string().contains("writer schema"), "{err}");
    assert_eq!(io.load()?.unwrap().0, "1");
    Ok(())
}

fn introduce_score(t: &TableMetadata) -> Result<TableMetadata> {
    let mut score = Field::new(2, "score", "int", true);
    score.initial_default = json!(42);
    score.write_default = json!(42);
    let mut added = t.schema().clone();
    added["schema-id"] = json!(1);
    added["fields"].as_array_mut().unwrap().push(json!(score));
    let mut meta = t.json().clone();
    meta["last-column-id"] = json!(2);
    meta["schemas"].as_array_mut().unwrap().push(added);
    meta["current-schema-id"] = json!(1);
    Ok(TableMetadata::validate(meta)?)
}

fn restore_score(t: &TableMetadata) -> Result<TableMetadata> {
    let mut meta = t.json().clone();
    meta["current-schema-id"] = json!(1);
    Ok(TableMetadata::validate(meta)?)
}

#[test]
fn new_data_cannot_claim_a_schema_predating_a_deleted_field() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let original = empty(&io)?;
    commit(&io, CommitRequirement::Create, &original)?;
    let added = introduce_score(&original)?;
    commit(&io, CommitRequirement::Version("1"), &added)?;
    let dropped = without_score(&added)?;
    commit(&io, CommitRequirement::Version("2"), &dropped)?;

    // No snapshot records the introduction. Both snapshot and manifest
    // declare schema 0, but this is the first write after the deletion.
    let first = snapshot(&io, 1, None);
    let mut list = [stage_data(&io, &original, &first, "late", &[])?];
    let written = stage_list(&io, &dropped, first, &mut list)?;
    for proposal in [written.clone(), restore_score(&written)?] {
        let err = commit(&io, CommitRequirement::Version("3"), &proposal).unwrap_err();
        assert!(err.to_string().contains("deleted field 2"), "{err}");
    }
    // The failed write left no post-deletion data under the restored reader.
    assert_eq!(
        commit(
            &io,
            CommitRequirement::Version("3"),
            &restore_score(&dropped)?
        )?,
        CommitOutcome::Published("4".into())
    );
    Ok(())
}

#[test]
fn atomic_drop_and_write_cannot_hide_the_only_definition_of_score() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let original = empty(&io)?;
    let added = introduce_score(&original)?;
    commit(&io, CommitRequirement::Create, &added)?;
    let dropped = without_score(&added)?;
    let first = snapshot(&io, 1, None);
    let mut list = [stage_data(&io, &original, &first, "late", &[])?];
    let written = stage_list(&io, &dropped, first, &mut list)?;
    let mut pruned = written.json().clone();
    pruned["schemas"].as_array_mut().unwrap().remove(1);
    for proposal in [written, TableMetadata::validate(pruned)?] {
        let err = commit(&io, CommitRequirement::Version("1"), &proposal).unwrap_err();
        assert!(err.to_string().contains("deleted field 2"), "{err}");
    }
    Ok(())
}

#[test]
fn historical_schema_cannot_default_score_after_a_snapshot_wrote_it() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let original = empty(&io)?;
    let added = introduce_score(&original)?;
    let mut first = snapshot(&io, 1, None);
    first.schema_id = Some(1);
    let mut list = [stage_data(&io, &added, &first, "with-score", &[])?];
    let dropped = without_score(&stage_list(&io, &added, first, &mut list)?)?;
    let second = snapshot(&io, 2, Some(1));
    let mut list = [stage_data(&io, &original, &second, "late", &[])?];
    let legacy = stage_list(&io, &dropped, second, &mut list)?;

    // On import the evidence is in the proposed history alone.
    let err = commit(&io, CommitRequirement::Create, &restore_score(&legacy)?).unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    commit(&io, CommitRequirement::Create, &legacy)?;
    // Expiring that evidence in the restore must still check the prior history.
    let restored = restore_score(&expire(&legacy, 1)?)?;
    let err = commit(&io, CommitRequirement::Version("1"), &restored).unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    Ok(())
}

#[test]
fn restoring_a_required_field_defaults_only_files_predating_its_introduction() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = empty(&io)?;
    let first = snapshot(&io, 1, None);
    let mut list = [stage_data(&io, &t, &first, "a", &[])?];
    let t = stage_list(&io, &t, first, &mut list)?;
    commit(&io, CommitRequirement::Create, &t)?;
    let added = introduce_score(&t)?;
    commit(&io, CommitRequirement::Version("1"), &added)?;
    let dropped = without_score(&added)?;
    commit(&io, CommitRequirement::Version("2"), &dropped)?;

    let restored = restore_score(&dropped)?;
    assert_eq!(
        commit(&io, CommitRequirement::Version("3"), &restored)?,
        CommitOutcome::Published("4".into())
    );

    // The same default cannot cover a file written under the deletion schema.
    let mut second = snapshot(&io, 2, Some(1));
    second.schema_id = Some(2);
    let mut list = [stage_data(&io, &dropped, &second, "b", &[])?];
    let bad = stage_list(&io, &restored, second, &mut list)?;
    let err = commit(&io, CommitRequirement::Version("4"), &bad).unwrap_err();
    assert!(err.to_string().contains("deleted field 2"), "{err}");
    Ok(())
}

#[test]
fn expiration_of_replaced_data_allows_required_field_rollback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = with_score(&io, true)?;
    let mut second = snapshot(&io, 2, Some(1));
    second.summary.insert("operation".into(), "replace".into());
    let mut list = [stage_data(&io, &t, &second, "b", &[])?];
    let t = stage_list(&io, &t, second, &mut list)?;
    commit(&io, CommitRequirement::Version("1"), &t)?;
    let t = expire(&t, 1)?;
    assert_eq!(t.snapshots().len(), 1);
    assert_eq!(t.json()["last-sequence-number"], 2);
    commit(&io, CommitRequirement::Version("2"), &t)?;
    let t = without_score(&t)?;
    commit(&io, CommitRequirement::Version("3"), &t)?;
    let mut meta = t.json().clone();
    meta["current-schema-id"] = json!(0);
    assert_eq!(
        commit(
            &io,
            CommitRequirement::Version("4"),
            &TableMetadata::validate(meta)?
        )?,
        CommitOutcome::Published("5".into())
    );
    Ok(())
}

#[test]
fn existing_entries_keep_the_original_writer_across_manifest_rewrites() -> Result<()> {
    for missing in [false, true] {
        let dir = tempfile::tempdir()?;
        let io = LocalCatalog::new(dir.path())?;
        let t = drop_score(&io, true)?;
        let mut second = snapshot(&io, 2, Some(1));
        second.schema_id = Some(i32::from(missing));
        let mut original = t.json().clone();
        original["current-schema-id"] = json!(0);
        let original = TableMetadata::validate(original)?;
        let writer = if missing { &t } else { &original };
        let mut list = [stage_data(&io, writer, &second, "b", &[])?];
        let t = stage_list(&io, &t, second, &mut list)?;
        commit(&io, CommitRequirement::Version("2"), &t)?;

        // Rewrite the manifest with the opposite schema. No data was added.
        let files = goose_iceberg_catalog::entries(&io, &t, t.current().unwrap())?;
        let mut third = snapshot(&io, 3, Some(2));
        third.schema_id = Some(i32::from(!missing));
        let rewrite = if missing { &original } else { &t };
        let mut list = [stage_data(&io, rewrite, &third, "rewrite", &files)?];
        let t = stage_list(&io, &t, third, &mut list)?;
        commit(&io, CommitRequirement::Version("3"), &t)?;
        let mut restored = t.json().clone();
        restored["current-schema-id"] = json!(0);
        let restored = TableMetadata::validate(restored)?;
        let result = commit(&io, CommitRequirement::Version("4"), &restored);
        if missing {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("deleted field 2"), "{err}");
            // Once the origin expires, the rewrite header still cannot prove
            // that the original file contained score.
            let t = expire(&t, 2)?;
            commit(&io, CommitRequirement::Version("4"), &t)?;
            let mut restored = t.json().clone();
            restored["current-schema-id"] = json!(0);
            let err = commit(
                &io,
                CommitRequirement::Version("5"),
                &TableMetadata::validate(restored)?,
            )
            .unwrap_err();
            assert!(err.to_string().contains("unknown writer"), "{err}");
        } else {
            assert_eq!(result?, CommitOutcome::Published("5".into()));
            // Expiration after successful validation must not strand the
            // unchanged schema and live file on the next metadata update.
            let expired = expire(&restored, 2)?;
            commit(&io, CommitRequirement::Version("5"), &expired)?;
            assert_eq!(
                commit(&io, CommitRequirement::Version("6"), &expired)?,
                CommitOutcome::Published("7".into())
            );
        }
    }
    Ok(())
}

#[test]
fn legacy_gap_survives_a_second_adjacent_drop_and_pruning() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut meta = empty(&io)?.json().clone();
    let mut dropped = meta["schemas"][0].clone();
    dropped["schema-id"] = json!(2);
    meta["last-column-id"] = json!(2);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(Field::new(2, "score", "int", false)));
    let mut restored = meta["schemas"][0].clone();
    restored["schema-id"] = json!(3);
    let mut fourth = dropped.clone();
    fourth["schema-id"] = json!(4);
    meta["schemas"]
        .as_array_mut()
        .unwrap()
        .extend([dropped, restored, fourth]);
    meta["current-schema-id"] = json!(4);
    // Simulate legacy metadata that already accepted both drops.
    io.compare_and_swap(None, &TableMetadata::validate(meta.clone())?.to_bytes()?)?;
    for prune in [false, true] {
        let mut bad = meta.clone();
        if prune {
            bad["schemas"].as_array_mut().unwrap().drain(0..2);
        } else {
            bad["current-schema-id"] = json!(3);
        }
        let err = commit(
            &io,
            CommitRequirement::Version("1"),
            &TableMetadata::validate(bad)?,
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("incomplete history for deleted field 2"),
            "{err}"
        );
    }
    Ok(())
}

#[test]
fn side_branch_write_without_score_only_allows_optional_restoration() -> Result<()> {
    for required in [false, true] {
        let dir = tempfile::tempdir()?;
        let io = LocalCatalog::new(dir.path())?;
        let t = drop_score(&io, required)?;
        let mut second = snapshot(&io, 2, Some(1));
        second.schema_id = Some(1);
        let mut list = [stage_data(&io, &t, &second, "b", &[])?];
        let mut meta = stage_list(&io, &t, second, &mut list)?.json().clone();
        meta["current-snapshot-id"] = json!(1);
        meta["refs"]["side"] = meta["refs"]["main"].clone();
        meta["refs"]["main"]["snapshot-id"] = json!(1);
        let written = TableMetadata::validate(meta.clone())?;
        meta["current-schema-id"] = json!(0);
        let restored = TableMetadata::validate(meta)?;
        if required {
            let err = commit(&io, CommitRequirement::Version("2"), &restored).unwrap_err();
            assert!(err.to_string().contains("deleted field 2"), "{err}");
        }
        commit(&io, CommitRequirement::Version("2"), &written)?;
        let result = commit(&io, CommitRequirement::Version("3"), &restored);
        if required {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("deleted field 2"), "{err}");
        } else {
            assert_eq!(result?, CommitOutcome::Published("4".into()));
        }
    }
    Ok(())
}

#[test]
fn selecting_an_older_schema_cannot_restore_required_fields() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let mut meta = empty(&io)?.json().clone();
    let mut optional = meta["schemas"][0].clone();
    optional["schema-id"] = json!(1);
    optional["fields"][0]["required"] = json!(false);
    meta["schemas"].as_array_mut().unwrap().push(optional);
    meta["current-schema-id"] = json!(1);
    commit(
        &io,
        CommitRequirement::Create,
        &TableMetadata::validate(meta.clone())?,
    )?;
    meta["current-schema-id"] = json!(0);
    let error = commit(
        &io,
        CommitRequirement::Version("1"),
        &TableMetadata::validate(meta)?,
    )
    .unwrap_err();
    assert!(error.to_string().contains("optional"));
    Ok(())
}

#[test]
fn inherited_sibling_assignment_survives_donor_expiration() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let (t, old) = upgraded(&io)?;
    let mut list = [old];
    let t = stage_list(&io, &t, snapshot(&io, 2, Some(1)), &mut list)?;
    assert_eq!(t.current().unwrap().allocation()?, Some(0..2));
    commit(&io, CommitRequirement::Version("1"), &t)?;

    let mut meta = t.json().clone();
    meta["current-snapshot-id"] = json!(1);
    meta["refs"]["main"]["snapshot-id"] = json!(1);
    let t = TableMetadata::validate(meta)?;
    let t = stage_list(&io, &t, snapshot(&io, 3, Some(1)), &mut list)?;
    assert_eq!(t.current().unwrap().allocation()?, Some(2..2));
    assert_eq!(
        goose_iceberg_catalog::entries(&io, &t, t.current().unwrap())?[0].first_row,
        Some(0)
    );
    commit(&io, CommitRequirement::Version("2"), &t)?;
    let t = expire(&t, 2)?;
    assert_eq!(t.snapshots().keys().copied().collect::<Vec<_>>(), [1, 3]);
    commit(&io, CommitRequirement::Version("3"), &t)?;
    assert_eq!(
        commit(&io, CommitRequirement::Version("4"), &t)?,
        CommitOutcome::Published("5".into())
    );

    // The inherited assignment now anchors descendants, including after
    // the original donor is no longer available for validation.
    let mut changed = list.clone();
    changed[0].first_row_id = None;
    let mut bad = snapshot(&io, 4, Some(3));
    bad.manifest_list.push_str("-changed");
    let bad = stage_list(&io, &t, bad, &mut changed)?;
    assert!(commit(&io, CommitRequirement::Version("5"), &bad).is_err());
    let t = stage_list(&io, &t, snapshot(&io, 4, Some(3)), &mut list)?;
    assert_eq!(
        commit(&io, CommitRequirement::Version("5"), &t)?,
        CommitOutcome::Published("6".into())
    );
    Ok(())
}

#[test]
fn inherited_data_requires_matching_origin_count_and_ancestry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let io = LocalCatalog::new(dir.path())?;
    let t = empty(&io)?;
    let first = snapshot(&io, 1, None);
    let mut list = [stage_data(&io, &t, &first, "a", &[])?];
    let t = stage_list(&io, &t, first, &mut list)?;
    commit(&io, CommitRequirement::Create, &t)?;
    let original = &goose_iceberg_catalog::entries(&io, &t, t.current().unwrap())?[0];
    for case in ["count", "size", "sequence", "origin", "unrelated", "fresh"] {
        let mut base = t.clone();
        let mut file = original.clone();
        match case {
            "count" => file.count = 1,
            "size" => file.size += 1,
            "sequence" => file.sequence = 0,
            "origin" => file.snapshot = 99,
            "unrelated" => {
                let mut meta = t.json().clone();
                meta["current-snapshot-id"] = json!(-1);
                meta["refs"] = json!({});
                base = TableMetadata::validate(meta)?;
            }
            "fresh" => {
                file.path.push_str("-new");
                file.first_row = Some(2);
            }
            _ => unreachable!(),
        }
        let mut s = snapshot(&io, 2, base.current().map(|s| s.snapshot_id));
        s.manifest_list.push_str(case);
        let mut m = stage_data(&io, &base, &s, case, &[file])?;
        if case != "fresh" {
            m.first_row_id = Some(2);
        }
        let next = expire(&stage_list(&io, &base, s, &mut [m])?, 1)?;
        let err = commit(&io, CommitRequirement::Version("1"), &next).unwrap_err();
        assert!(err.to_string().contains("data file"), "{case}: {err}");
    }
    let mut changed = t.json().clone();
    changed["snapshots"][0]["extra"] = json!(1);
    assert!(
        commit(
            &io,
            CommitRequirement::Version("1"),
            &TableMetadata::validate(changed)?
        )
        .is_err()
    );
    assert_eq!(io.load()?.unwrap().0, "1");
    Ok(())
}

#[test]
fn pruning_preserves_widened_types_and_deletions() -> Result<()> {
    for (from, to) in [("float", "double"), ("decimal(9,2)", "decimal(18,2)")] {
        let dir = tempfile::tempdir()?;
        let io = LocalCatalog::new(dir.path())?;
        let mut meta = empty(&io)?.json().clone();
        meta["last-column-id"] = json!(20);
        let schema = |id, ty| {
            json!({"schema-id":id, "type":"struct",
            "fields":[Field::new(1,"id","long",true), Field::new(20,"value",ty,false)]})
        };
        let mut dropped = meta["schemas"][0].clone();
        dropped["schema-id"] = json!(3);
        meta["schemas"]
            .as_array_mut()
            .unwrap()
            .extend([schema(1, from), schema(2, to), dropped]);
        meta["current-schema-id"] = json!(3);
        commit(
            &io,
            CommitRequirement::Create,
            &TableMetadata::validate(meta.clone())?,
        )?;
        for prune in [2, 3] {
            let mut bad = meta.clone();
            bad["schemas"].as_array_mut().unwrap().remove(prune);
            if prune == 3 {
                bad["current-schema-id"] = json!(0);
            }
            let err = commit(
                &io,
                CommitRequirement::Version("1"),
                &TableMetadata::validate(bad)?,
            )
            .unwrap_err();
            assert!(
                err.to_string().contains(if prune == 2 {
                    "incompatible field"
                } else {
                    "erased deletion"
                }),
                "{err}"
            );
        }
        // Prune the narrower definition, then all definitions. The high
        // water mark still prevents reuse but permits a new ID with defaults.
        for version in ["1", "2"] {
            meta["schemas"].as_array_mut().unwrap().remove(1);
            assert!(matches!(
                commit(
                    &io,
                    CommitRequirement::Version(version),
                    &TableMetadata::validate(meta.clone())?
                )?,
                CommitOutcome::Published(_)
            ));
        }
        meta["current-schema-id"] = json!(4);
        meta["schemas"]
            .as_array_mut()
            .unwrap()
            .push(schema(4, from));
        assert!(
            commit(
                &io,
                CommitRequirement::Version("3"),
                &TableMetadata::validate(meta.clone())?
            )
            .is_err()
        );
        meta["last-column-id"] = json!(21);
        meta["schemas"][2]["fields"][1] = json!({"id":21,"name":"value","type":"long",
            "required":true,"initial-default":42,"write-default":42});
        assert_eq!(
            commit(
                &io,
                CommitRequirement::Version("3"),
                &TableMetadata::validate(meta)?
            )?,
            CommitOutcome::Published("4".into())
        );
    }
    Ok(())
}

#[test]
fn retention_shared_manifests_and_delete_files() -> Result<()> {
    use goose_iceberg_catalog::retention::RetentionPolicy;
    use goose_iceberg_spec::location::object_key;
    use goose_iceberg_spec::puffin::puffin_blobs;
    use goose_iceberg_spec::puffin::write_puffin;
    for version in [2, 3] {
        let dir = tempfile::tempdir()?;
        let io = LocalCatalog::new(dir.path())?;
        let root = io.location();
        let t = TableMetadata::new(
            version,
            "0f7969e7-8c70-4376-8ec2-ab04945b093e",
            root,
            0,
            &[Field::new(1, "key", "long", true)],
        )?;
        let first = snapshot(&io, 1, None);
        let mut list = vec![stage_data(&io, &t, &first, "shared", &[])?];
        let t = stage_list(&io, &t, first, &mut list)?;
        let data = format!("{root}/data/shared");
        let delete = Entry {
            path: format!("{root}/data/pos.parquet"),
            content: 1,
            count: 1,
            size: 10,
            snapshot: 2,
            sequence: 2,
            file_sequence: 2,
            ..Entry::default()
        };
        let eq = Entry {
            path: format!("{root}/data/eq.parquet"),
            content: 2,
            equality_ids: vec![1],
            ..delete.clone()
        };
        let mut pos = delete;
        if version == 3 {
            let bytes = write_puffin(&[(data.clone(), [0].into_iter().collect())].into())?;
            let blob = &puffin_blobs(&bytes)?[0];
            pos.path = format!("{root}/data/dv.puffin");
            pos.offset = Some(blob.offset as u64);
            pos.length = Some(blob.length as u64);
            pos.size = bytes.len() as u64;
            pos.reference = Some(data.clone());
            io.put(&pos.path, &bytes)?;
        }
        let second = snapshot(&io, 2, Some(1));
        let (m, bytes) = manifest::encode_manifest(
            &t,
            &second,
            format!("{root}/metadata/deletes"),
            &[pos.clone(), eq.clone()],
            &[],
            [4; 16],
        )?;
        io.put(&m.manifest_path, &bytes)?;
        list.push(m);
        let t = stage_list(&io, &t, second, &mut list)?;
        let head = format!("{root}/metadata/v2.metadata.json");
        let old = format!("{root}/metadata/v1.metadata.json");
        let mut value = t.json().clone();
        value["metadata-log"] = json!([{"metadata-file":old,"timestamp-ms":1}]);
        let t = TableMetadata::validate(value)?;
        let policy = RetentionPolicy {
            min_snapshots_to_keep: 1,
            max_snapshot_age_ms: 5,
        };
        let plan = policy.plan(&t, &io, &head, 100)?;
        assert_eq!(plan.retained_snapshots(), &[2].into());
        let live = [
            &head,
            &old,
            &t.current().unwrap().manifest_list,
            &list[0].manifest_path,
            &list[1].manifest_path,
            &data,
            &eq.path,
            &pos.path,
        ];
        assert_eq!(
            plan.reachable_objects(),
            &live
                .into_iter()
                .map(|s| object_key(s))
                .collect::<std::result::Result<_, _>>()?
        );
        let gone = &t.snapshots()[&1].manifest_list;
        let fresh = format!("{root}/data/staged");
        let hint = format!("{root}/metadata/version-hint.text");
        let candidates = plan.orphan_candidates(
            [
                (gone.as_str(), 89),
                (&fresh, 90),
                (&hint, 0),
                (&data, 0),
                (&head, 0),
                ("/outside", 0),
            ],
            10,
        )?;
        assert_eq!(candidates, [object_key(gone)?].into());
        let path = object_key(&list[0].manifest_path)?;
        std::fs::write(&path, vec![0; list[0].manifest_length as usize])?;
        assert!(policy.plan(&t, &io, &head, 100).is_err());
        std::fs::remove_file(path)?;
        assert!(policy.plan(&t, &io, &head, 100).is_err());
    }
    Ok(())
}
