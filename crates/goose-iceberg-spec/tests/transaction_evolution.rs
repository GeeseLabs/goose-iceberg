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

use goose_iceberg_spec::Field;
use goose_iceberg_spec::IcebergType;
use goose_iceberg_spec::NullOrder;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::SnapshotRefKind;
use goose_iceberg_spec::SnapshotSelector;
use goose_iceberg_spec::SortDirection;
use goose_iceberg_spec::SpecErrorKind;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::clone::CloneEntry;
use goose_iceberg_spec::clone::CloneMetadataPlanInput;
use goose_iceberg_spec::clone::PrevDestinationState;
use goose_iceberg_spec::clone::build_cloned_metadata_plan;
use goose_iceberg_spec::clone::prepare_cloned_entries;
use goose_iceberg_spec::clone::required_spec_ids;
use goose_iceberg_spec::clone::select_active_default_spec_id;
use goose_iceberg_spec::evolution::ColumnAlteration;
use goose_iceberg_spec::evolution::IdentifierMatch;
use goose_iceberg_spec::evolution::NAME_MAPPING_PROPERTY;
use goose_iceberg_spec::evolution::SortFieldSpec;
use goose_iceberg_spec::evolution::TableEvolution;
use goose_iceberg_spec::evolution::apply_evolution;
use goose_iceberg_spec::occ_rebase::ConflictPolicy;
use goose_iceberg_spec::occ_rebase::SnapshotFileSet;
use goose_iceberg_spec::occ_rebase::TrackedEntry;
use goose_iceberg_spec::occ_rebase::is_pure_append;
use goose_iceberg_spec::occ_rebase::is_pure_replace;
use goose_iceberg_spec::occ_rebase::missing_targets_replaced_solely_by_pure_replace;
use goose_iceberg_spec::occ_rebase::validate_dv_disjointness;
use goose_iceberg_spec::occ_rebase::validate_live_target_disjointness;
use goose_iceberg_spec::occ_rebase::validate_rebase_chain;
use goose_iceberg_spec::refs::RefUpdate;
use goose_iceberg_spec::refs::apply_ref_update;
use goose_iceberg_spec::refs::resolve_selector;
use goose_iceberg_spec::refs::snapshot_refs;
use goose_iceberg_spec::transform::Transform;
use roaring::RoaringTreemap;

fn base_v3_table() -> TableMetadata {
    TableMetadata::new(
        3,
        "a865af03-c178-4d48-87b3-97a230841462",
        "s3://lake/orders",
        1_000,
        &[
            Field::new(1, "id", "int", true),
            Field::new(2, "amount", "decimal(10, 2)", false),
            Field::new(3, "ts", "timestamp", false),
            Field::new(4, "score", "float", false),
        ],
    )
    .expect("valid v3 table")
}

fn make_snapshot(
    id: i64,
    parent: Option<i64>,
    seq: u64,
    schema_id: i32,
    op: &str,
    extra: &[(&str, &str)],
    rows: Option<(u64, u64)>,
) -> Snapshot {
    let mut summary = Summary::new();
    summary.insert("operation".to_owned(), op.to_owned());
    for (k, v) in extra {
        summary.insert((*k).to_owned(), (*v).to_owned());
    }
    Snapshot {
        snapshot_id: id,
        parent_snapshot_id: parent,
        sequence_number: seq,
        timestamp_ms: (seq as i64) * 1_000,
        manifest_list: format!("s3://lake/orders/metadata/snap-{id}.avro"),
        summary,
        schema_id: Some(schema_id),
        first_row_id: rows.map(|(f, _)| f),
        added_rows: rows.map(|(_, a)| a),
    }
}

#[test]
fn occ_rebase_chain_enforces_isolation_policies_and_schema_stability() {
    let mut table = base_v3_table();
    let s1 = make_snapshot(101, None, 1, 0, "append", &[], Some((0, 10)));
    table = table.with_snapshot(&s1).unwrap();
    let s2 = make_snapshot(102, Some(101), 2, 0, "replace", &[], Some((10, 0)));
    table = table.with_snapshot(&s2).unwrap();
    let s3 = make_snapshot(103, Some(102), 3, 0, "append", &[], Some((10, 5)));
    table = table.with_snapshot(&s3).unwrap();

    assert!(is_pure_append(&s1));
    assert!(is_pure_replace(&s2));

    // Serializable rejects intervening append (s3), Snapshot allows append + replace.
    let err = validate_rebase_chain(&table, 101, Some(0), ConflictPolicy::Serializable)
        .expect_err("serializable must reject intervening append");
    assert!(err.is_conflict());

    let chain = validate_rebase_chain(&table, 101, Some(0), ConflictPolicy::Snapshot).unwrap();
    assert_eq!(chain.base_snapshot_id, 101);
    assert_eq!(chain.base_sequence_number, 1);
    assert_eq!(chain.intervening_ordered, vec![102, 103]);
    assert!(!chain.all_intervening_pure_replace);
    assert!(!chain.allow_intervening_deletes);

    // Intervening delete allowed only under Disjoint.
    let s4 = make_snapshot(
        104,
        Some(103),
        4,
        0,
        "delete",
        &[("added-dvs", "1")],
        Some((15, 0)),
    );
    table = table.with_snapshot(&s4).unwrap();
    assert!(
        validate_rebase_chain(&table, 101, Some(0), ConflictPolicy::Snapshot)
            .unwrap_err()
            .is_conflict()
    );
    let disjoint = validate_rebase_chain(&table, 101, Some(0), ConflictPolicy::Disjoint).unwrap();
    assert!(disjoint.allow_intervening_deletes);

    // Schema evolution since base snapshot is rejected across all policies.
    let (evolved, changed) = apply_evolution(
        &table,
        &TableEvolution::AddColumn {
            name: IdentifierMatch::insensitive("note"),
            ty: IcebergType::from("string"),
            comment: None,
            if_not_exists: false,
        },
        5_000,
    )
    .unwrap();
    assert!(changed);
    assert!(
        validate_rebase_chain(&evolved, 101, Some(0), ConflictPolicy::Disjoint)
            .unwrap_err()
            .is_conflict()
    );
}

#[test]
fn occ_disjointness_and_pure_replace_proofs() {
    let mut table = base_v3_table();
    let s1 = make_snapshot(10, None, 1, 0, "append", &[], Some((0, 100)));
    table = table.with_snapshot(&s1).unwrap();
    let s2 = make_snapshot(
        20,
        Some(10),
        2,
        0,
        "delete",
        &[("added-dvs", "1")],
        Some((100, 0)),
    );
    table = table.with_snapshot(&s2).unwrap();
    let chain = validate_rebase_chain(&table, 10, Some(0), ConflictPolicy::Disjoint).unwrap();

    let data_entry = TrackedEntry {
        file_key: "s3://lake/orders/data/f1.parquet".into(),
        effective_sequence_number: 1,
        snapshot_id: Some(10),
        spec_id: 0,
        content: 0,
        is_puffin_dv: false,
        referenced_data_file_key: None,
        record_count: 100,
    };
    let dv_entry = TrackedEntry {
        file_key: "s3://lake/orders/data/dv2.puffin".into(),
        effective_sequence_number: 2,
        snapshot_id: Some(20),
        spec_id: 0,
        content: 1,
        is_puffin_dv: true,
        referenced_data_file_key: Some("s3://lake/orders/data/f1.parquet".into()),
        record_count: 1,
    };
    let head_files = SnapshotFileSet {
        data: vec![data_entry.clone()],
        deletes: vec![dv_entry],
    };

    let mut base_dv = RoaringTreemap::new();
    base_dv.insert(1);
    let mut head_dv = base_dv.clone();
    head_dv.insert(5);

    // Disjoint requested row 9 succeeds.
    let mut req_ok = RoaringTreemap::new();
    req_ok.insert(9);
    validate_dv_disjointness(&head_dv, &base_dv, &req_ok).unwrap();
    let targets_ok = BTreeMap::from([(data_entry.file_key.clone(), req_ok)]);
    validate_live_target_disjointness(
        &chain,
        &head_files,
        &targets_ok,
        |_, _| true,
        |_| Ok((head_dv.clone(), base_dv.clone(), false)),
    )
    .unwrap();

    // Overlapping requested row 5 conflicts.
    let mut req_conflict = RoaringTreemap::new();
    req_conflict.insert(5);
    let targets_bad = BTreeMap::from([(data_entry.file_key.clone(), req_conflict)]);
    let err = validate_live_target_disjointness(
        &chain,
        &head_files,
        &targets_bad,
        |_, _| true,
        |_| Ok((head_dv.clone(), base_dv.clone(), false)),
    )
    .unwrap_err();
    assert!(err.is_conflict());

    // Pure replace proof: f1 replaced by s3 (replace) succeeds when s2 didn't touch f1.
    let s3 = make_snapshot(30, Some(20), 3, 0, "replace", &[], Some((100, 0)));
    table = table.with_snapshot(&s3).unwrap();
    let chain2 = validate_rebase_chain(&table, 10, Some(0), ConflictPolicy::Disjoint).unwrap();
    let base_files = SnapshotFileSet {
        data: vec![data_entry.clone()],
        deletes: Vec::new(),
    };
    let missing = BTreeSet::from([data_entry.file_key.clone()]);
    let pure = missing_targets_replaced_solely_by_pure_replace(
        &chain2,
        &table,
        &base_files,
        &missing,
        |snap| {
            Ok(if snap.snapshot_id == 20 {
                SnapshotFileSet {
                    data: vec![data_entry.clone()],
                    deletes: Vec::new(),
                }
            } else {
                SnapshotFileSet::default()
            })
        },
        |_, _| false,
    )
    .unwrap();
    assert!(pure);
}

#[test]
fn refs_branch_tag_lifecycle_fast_forward_and_selector_resolution() {
    let mut table = base_v3_table();
    let s1 = make_snapshot(1, None, 1, 0, "append", &[], Some((0, 5)));
    table = table.with_snapshot(&s1).unwrap();
    let s2 = make_snapshot(2, Some(1), 2, 0, "append", &[], Some((5, 5)));
    table = table.with_snapshot(&s2).unwrap();

    // Create branch at s1 and tag at s1.
    let (table, changed) = apply_ref_update(
        &table,
        &RefUpdate::CreateBranch {
            name: "audit".into(),
            snapshot_id: 1,
            min_snapshots_to_keep: Some(2),
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
            replace: false,
        },
        3_000,
    )
    .unwrap();
    assert!(changed);
    let (table, changed) = apply_ref_update(
        &table,
        &RefUpdate::CreateTag {
            name: "v1".into(),
            snapshot_id: 1,
            max_ref_age_ms: Some(86_400_000),
            replace: false,
        },
        3_100,
    )
    .unwrap();
    assert!(changed);

    // Selectors resolve branch, tag, snapshot ID, and timestamp.
    assert_eq!(
        resolve_selector(&table, &SnapshotSelector::Branch("audit".into()))
            .unwrap()
            .unwrap()
            .snapshot_id,
        1
    );
    assert_eq!(
        resolve_selector(&table, &SnapshotSelector::Tag("v1".into()))
            .unwrap()
            .unwrap()
            .snapshot_id,
        1
    );
    assert_eq!(
        resolve_selector(&table, &SnapshotSelector::TimestampMs(1_500))
            .unwrap()
            .unwrap()
            .snapshot_id,
        1
    );
    assert!(resolve_selector(&table, &SnapshotSelector::Tag("audit".into())).is_err());

    // Fast-forward audit from s1 -> s2 succeeds; removing main fails.
    let (table, changed) = apply_ref_update(
        &table,
        &RefUpdate::FastForwardBranch {
            name: "audit".into(),
            target_snapshot_id: 2,
        },
        3_200,
    )
    .unwrap();
    assert!(changed);
    assert_eq!(snapshot_refs(&table).unwrap()["audit"].snapshot_id, 2);
    assert!(
        apply_ref_update(
            &table,
            &RefUpdate::RemoveRef {
                name: "main".into(),
                expected_kind: Some(SnapshotRefKind::Branch),
                if_exists: false,
            },
            3_300,
        )
        .is_err()
    );

    // Removing tag v1 succeeds and if_exists is idempotent.
    let (table, changed) = apply_ref_update(
        &table,
        &RefUpdate::RemoveRef {
            name: "v1".into(),
            expected_kind: Some(SnapshotRefKind::Tag),
            if_exists: false,
        },
        3_400,
    )
    .unwrap();
    assert!(changed);
    let (_, changed_again) = apply_ref_update(
        &table,
        &RefUpdate::RemoveRef {
            name: "v1".into(),
            expected_kind: Some(SnapshotRefKind::Tag),
            if_exists: true,
        },
        3_500,
    )
    .unwrap();
    assert!(!changed_again);

    // Leading/trailing whitespace in ref names is rejected.
    assert!(
        apply_ref_update(
            &table,
            &RefUpdate::CreateTag {
                name: " padded ".into(),
                snapshot_id: 1,
                max_ref_age_ms: None,
                replace: false,
            },
            3_600,
        )
        .is_err()
    );

    // Replacing `main` updates both `current-snapshot-id` and `snapshot-log` so in-memory
    // timestamp selectors immediately observe the rollback.
    let (rolled_back, changed) = apply_ref_update(
        &table,
        &RefUpdate::CreateBranch {
            name: "main".into(),
            snapshot_id: 1,
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
            replace: true,
        },
        3_700,
    )
    .unwrap();
    assert!(changed);
    assert_eq!(rolled_back.current().unwrap().snapshot_id, 1);
    assert_eq!(
        resolve_selector(&rolled_back, &SnapshotSelector::TimestampMs(3_700))
            .unwrap()
            .unwrap()
            .snapshot_id,
        1
    );
}

#[test]
fn table_evolution_covers_schema_properties_partitions_sort_order_and_name_mapping() {
    let table = base_v3_table();

    // Seed name-mapping property to verify historical mapping preservation on rename + add.
    let (table, changed) = apply_evolution(
        &table,
        &TableEvolution::SetProperties(BTreeMap::from([(
            NAME_MAPPING_PROPERTY.to_owned(),
            r#"[{"field-id":1,"names":["id"]},{"field-id":4,"names":["score"]}]"#.to_owned(),
        )])),
        2_000,
    )
    .unwrap();
    assert!(changed);

    // Reserved property rejected.
    assert!(
        apply_evolution(
            &table,
            &TableEvolution::SetProperties(BTreeMap::from([(
                "format-version".to_owned(),
                "3".to_owned(),
            )])),
            2_100,
        )
        .is_err()
    );

    // Promote int -> long, float -> double, decimal(10,2) -> decimal(18,2).
    let (table, changed) = apply_evolution(
        &table,
        &TableEvolution::AlterColumn {
            name: IdentifierMatch::insensitive("ID"),
            change: ColumnAlteration::PromoteType(IcebergType::from("long")),
        },
        2_200,
    )
    .unwrap();
    assert!(changed);
    let (table, changed) = apply_evolution(
        &table,
        &TableEvolution::AlterColumn {
            name: IdentifierMatch::insensitive("amount"),
            change: ColumnAlteration::PromoteType(IcebergType::from("decimal(18, 2)")),
        },
        2_300,
    )
    .unwrap();
    assert!(changed);
    // Narrowing rejected.
    let err = apply_evolution(
        &table,
        &TableEvolution::AlterColumn {
            name: IdentifierMatch::insensitive("id"),
            change: ColumnAlteration::PromoteType(IcebergType::from("int")),
        },
        2_400,
    )
    .unwrap_err();
    assert_eq!(err.kind(), SpecErrorKind::InvalidSchema);

    // Rename `score` -> `rating` preserves historical mapping for field 4, then adding a new
    // `score` column must NOT steal field 4's historical mapping.
    let (table, _) = apply_evolution(
        &table,
        &TableEvolution::RenameColumn {
            name: IdentifierMatch::insensitive("score"),
            new_name: IdentifierMatch::insensitive("rating"),
        },
        2_500,
    )
    .unwrap();
    let (table, _) = apply_evolution(
        &table,
        &TableEvolution::AddColumn {
            name: IdentifierMatch::insensitive("score"),
            ty: IcebergType::from("double"),
            comment: Some("reintroduced".into()),
            if_not_exists: false,
        },
        2_600,
    )
    .unwrap();
    let nm: serde_json::Value = serde_json::from_str(
        table.json()["properties"][NAME_MAPPING_PROPERTY]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let f4 = nm
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["field-id"] == 4)
        .unwrap();
    assert!(f4["names"].as_array().unwrap().iter().any(|n| n == "score"));
    assert!(
        f4["names"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n == "rating")
    );

    // Add partition field `day(ts)` and sort order on `id ASC NULLS FIRST`.
    let (table, _) = apply_evolution(
        &table,
        &TableEvolution::AddPartitionField {
            column: IdentifierMatch::insensitive("ts"),
            transform: Transform::Day,
            name: None,
        },
        2_700,
    )
    .unwrap();
    assert_eq!(table.json()["default-spec-id"], 1);
    let (table, _) = apply_evolution(
        &table,
        &TableEvolution::ReplaceSortOrder {
            fields: vec![SortFieldSpec {
                column: IdentifierMatch::insensitive("id"),
                transform: Transform::Identity,
                direction: SortDirection::Asc,
                null_order: NullOrder::NullsFirst,
            }],
        },
        2_800,
    )
    .unwrap();
    assert_eq!(table.json()["default-sort-order-id"], 1);

    // Cannot drop `ts` while active partition field uses it, or `id` while sort order uses it.
    assert!(
        apply_evolution(
            &table,
            &TableEvolution::DropColumn {
                name: IdentifierMatch::insensitive("ts"),
                if_exists: false,
            },
            2_900,
        )
        .is_err()
    );
    assert!(
        apply_evolution(
            &table,
            &TableEvolution::DropColumn {
                name: IdentifierMatch::insensitive("id"),
                if_exists: false,
            },
            2_900,
        )
        .is_err()
    );

    // Drop partition field, then dropping `ts` succeeds.
    let (table, _) = apply_evolution(
        &table,
        &TableEvolution::DropPartitionField {
            name: IdentifierMatch::insensitive("ts_day"),
        },
        3_000,
    )
    .unwrap();
    let (table, changed) = apply_evolution(
        &table,
        &TableEvolution::DropColumn {
            name: IdentifierMatch::insensitive("ts"),
            if_exists: false,
        },
        3_100,
    )
    .unwrap();
    assert!(changed);
    assert!(
        table.fields().iter().all(|f| f.name != "ts"),
        "ts should be dropped from active schema"
    );
}

#[test]
fn clone_metadata_plan_and_entry_guards_preserve_v3_invariants() {
    let mut src = base_v3_table();
    let (evolved, _) = apply_evolution(
        &src,
        &TableEvolution::AddPartitionField {
            column: IdentifierMatch::insensitive("ts"),
            transform: Transform::Day,
            name: None,
        },
        2_000,
    )
    .unwrap();
    src = evolved;

    let default_spec = select_active_default_spec_id(&src, src.schema_id(), &[1]).unwrap();
    assert_eq!(default_spec, 1);
    let used = required_spec_ids(default_spec, [0, 1]);
    let plan = build_cloned_metadata_plan(&CloneMetadataPlanInput {
        src_meta: &src,
        active_schema_id: src.schema_id(),
        active_default_spec_id: default_spec,
        used_spec_ids: &used,
        existing_dst: None,
        dst_location: "s3://lake/orders_clone".into(),
        new_table_uuid: "11111111-2222-3333-4444-555555555555".into(),
        now_ms: 3_000,
        properties: BTreeMap::new(),
    })
    .unwrap();
    assert_eq!(plan.metadata.format(), 3);
    assert_eq!(plan.spec_id_remap.get(&1), Some(&1));

    // v3 rejects legacy Parquet position deletes.
    let legacy_pos_del = CloneEntry {
        file_path: "s3://lake/orders/data/del.parquet".into(),
        content_offset: None,
        content: 1,
        is_puffin_dv: false,
        spec_id: 1,
        status: 1,
        effective_sequence_number: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
    };
    assert!(
        prepare_cloned_entries(
            &[legacy_pos_del],
            &plan.spec_id_remap,
            &PrevDestinationState::default(),
            99,
            1,
            true,
        )
        .is_err()
    );

    // Replace clone preserves EXISTING allocation for live file & rejects dropped data file.
    let shared_data = CloneEntry {
        file_path: "s3://lake/orders/data/f1.parquet".into(),
        content_offset: None,
        content: 0,
        is_puffin_dv: false,
        spec_id: 1,
        status: 1,
        effective_sequence_number: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: Some(42),
    };
    let mut prev = PrevDestinationState::default();
    prev.live_by_key
        .insert((shared_data.file_path.clone(), None), shared_data.clone());
    prev.dropped_data_paths
        .insert("s3://lake/orders/data/dropped.parquet".into());

    let prepared =
        prepare_cloned_entries(&[shared_data], &plan.spec_id_remap, &prev, 100, 2, true).unwrap();
    assert_eq!(prepared[0].status, 0);
    assert_eq!(prepared[0].first_row_id, Some(42));

    let dropped_reintro = CloneEntry {
        file_path: "s3://lake/orders/data/dropped.parquet".into(),
        content_offset: None,
        content: 0,
        is_puffin_dv: false,
        spec_id: 1,
        status: 1,
        effective_sequence_number: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
    };
    assert!(
        prepare_cloned_entries(&[dropped_reintro], &plan.spec_id_remap, &prev, 100, 2, true)
            .is_err()
    );
}
