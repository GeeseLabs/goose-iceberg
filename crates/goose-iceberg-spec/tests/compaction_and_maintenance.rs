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

use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::NullOrder;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::SortDirection;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::compaction::CompactionInputFile;
use goose_iceberg_spec::compaction::CompactionPlanConfig;
use goose_iceberg_spec::compaction::CompactionStrategy;
use goose_iceberg_spec::compaction::DeleteInventoryItem;
use goose_iceberg_spec::compaction::DeleteScope;
use goose_iceberg_spec::compaction::RebaseDataFile;
use goose_iceberg_spec::compaction::plan_compaction_groups;
use goose_iceberg_spec::compaction::plan_delete_rewrite_groups;
use goose_iceberg_spec::compaction::surviving_compaction_inputs;
use goose_iceberg_spec::compaction::validate_compaction_rebase_chain;
use goose_iceberg_spec::encode_bound;
use goose_iceberg_spec::evolution::IdentifierMatch;
use goose_iceberg_spec::evolution::SortFieldSpec;
use goose_iceberg_spec::evolution::TableEvolution;
use goose_iceberg_spec::evolution::apply_evolution;
use goose_iceberg_spec::health::SMALL_DATA_FILE_BYTES;
use goose_iceberg_spec::health::compute_physical_health;
use goose_iceberg_spec::health::delete_row_ratio_micros;
use goose_iceberg_spec::maintenance::OrphanCandidate;
use goose_iceberg_spec::maintenance::plan_expire_snapshots;
use goose_iceberg_spec::maintenance::plan_orphan_gc;
use goose_iceberg_spec::maintenance::validate_maintain_commit_operation;
use goose_iceberg_spec::maintenance::validate_snapshot_gc_transition;
use goose_iceberg_spec::maintenance::validate_v3_manifest_row_id_ranges;
use goose_iceberg_spec::manifest::ColumnStats;
use goose_iceberg_spec::refs::RefUpdate;
use goose_iceberg_spec::refs::apply_ref_update;
use goose_iceberg_spec::transform::Transform;

const TABLE_UUID: &str = "a865af03-c178-4d48-87b3-97a230841462";

fn sorted_v3_table() -> TableMetadata {
    let base = TableMetadata::new(
        3,
        TABLE_UUID,
        "s3://lake/events",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "ts", "long", false),
            Field::new(3, "region", "string", false),
        ],
    )
    .unwrap();
    let (sorted, _) = apply_evolution(
        &base,
        &TableEvolution::ReplaceSortOrder {
            fields: vec![SortFieldSpec {
                column: IdentifierMatch::insensitive("id"),
                transform: Transform::Identity,
                direction: SortDirection::Asc,
                null_order: NullOrder::NullsFirst,
            }],
        },
        1_100,
    )
    .unwrap();
    sorted
}

fn make_entry(path: &str, size: u64, count: u64, lo: Option<i64>, hi: Option<i64>) -> Entry {
    let mut lower_bounds = BTreeMap::new();
    let mut upper_bounds = BTreeMap::new();
    if let Some(v) = lo {
        lower_bounds.insert(1, encode_bound(&Literal::Long(v)).unwrap());
    }
    if let Some(v) = hi {
        upper_bounds.insert(1, encode_bound(&Literal::Long(v)).unwrap());
    }
    Entry {
        path: path.into(),
        spec_id: 0,
        partition: BTreeMap::new(),
        count,
        size,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        first_row: Some(0),
        pre_upgrade: false,
        content: 0,
        reference: None,
        offset: None,
        length: None,
        equality_ids: Vec::new(),
        stats: ColumnStats {
            lower_bounds,
            upper_bounds,
            ..Default::default()
        },
        file_format: None,
    }
}

fn make_snap(id: i64, parent: Option<i64>, seq: u64, ts_ms: i64, rows: (u64, u64)) -> Snapshot {
    let mut summary = Summary::new();
    summary.insert("operation".into(), "append".into());
    Snapshot {
        snapshot_id: id,
        parent_snapshot_id: parent,
        sequence_number: seq,
        timestamp_ms: ts_ms,
        manifest_list: format!("s3://lake/events/metadata/snap-{id}.avro"),
        summary,
        schema_id: Some(0),
        first_row_id: Some(rows.0),
        added_rows: Some(rows.1),
    }
}

#[test]
fn physical_health_watermarks_compute_small_files_dvs_ratio_and_unclustered_bytes() {
    let table = sorted_v3_table();
    let f1 = make_entry("f1.parquet", 10 << 20, 1000, Some(1), Some(100));
    let f2 = make_entry("f2.parquet", 80 << 20, 2000, Some(50), Some(150)); // overlaps f1
    let f3 = make_entry("f3.parquet", 90 << 20, 3000, Some(200), Some(300)); // disjoint
    let mut dv = make_entry("dv.puffin", 4096, 600, None, None);
    dv.content = 1;
    dv.offset = Some(4);
    dv.file_format = Some("PUFFIN".into());

    let health = compute_physical_health(&table, &[&f1, &f2, &f3], &[&dv]);
    assert_eq!(health.small_data_files, 1);
    assert_eq!(health.puffin_dv_files, 1);
    assert_eq!(
        health.delete_row_ratio_micros,
        delete_row_ratio_micros(6000, 600)
    );
    assert_eq!(health.delete_row_ratio_string(), "0.100000");
    // f1 (10 MiB) and f2 (80 MiB) overlap; f3 (90 MiB) is cleanly disjoint.
    assert_eq!(health.unclustered_bytes, (10 << 20) + (80 << 20));
    assert_eq!(SMALL_DATA_FILE_BYTES, 64 << 20);
}

#[test]
fn compaction_planning_supports_ffd_binpack_clustering_zorder_and_delete_rewrites() {
    let table = sorted_v3_table();
    let mk_input = |path: &str, size: u64, lo: i64, hi: i64, del_rows: u64| CompactionInputFile {
        file_path: path.into(),
        spec_id: 0,
        partition: BTreeMap::new(),
        file_size_bytes: size,
        record_count: 100,
        has_applicable_deletes: del_rows > 0,
        applicable_delete_rows: del_rows,
        lower_bounds: BTreeMap::from([(1, encode_bound(&Literal::Long(lo)).unwrap())]),
        upper_bounds: BTreeMap::from([(1, encode_bound(&Literal::Long(hi)).unwrap())]),
    };

    // 1. FFD binpack packs 3 small files and skips 1 large healthy file.
    let files = vec![
        mk_input("a.parquet", 20 << 20, 1, 10, 0),
        mk_input("b.parquet", 30 << 20, 11, 20, 0),
        mk_input("c.parquet", 40 << 20, 21, 30, 0),
        mk_input("big.parquet", 100 << 20, 31, 40, 0),
    ];
    let binpack_cfg = CompactionPlanConfig {
        strategy: CompactionStrategy::Binpack,
        ..Default::default()
    };
    let (order, groups) = plan_compaction_groups(&table, &binpack_cfg, &files).unwrap();
    assert_eq!(order.strategy, CompactionStrategy::Binpack);
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].input_file_paths.len(), 3);
    assert_eq!(groups[0].input_bytes, 90 << 20);

    // 2. Auto cluster skips non-overlapping healthy files and selects overlapping pair.
    let clustered_files = vec![
        mk_input("clean.parquet", 100 << 20, 1, 100, 0),
        mk_input("ov1.parquet", 100 << 20, 200, 350, 0),
        mk_input("ov2.parquet", 100 << 20, 300, 400, 0),
    ];
    let auto_cfg = CompactionPlanConfig::default();
    let (order, groups) = plan_compaction_groups(&table, &auto_cfg, &clustered_files).unwrap();
    assert_eq!(order.strategy, CompactionStrategy::Cluster);
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].input_file_paths,
        vec!["ov1.parquet", "ov2.parquet"]
    );

    // 3. ZOrder rejects > 4 clustering keys.
    let bad_zorder = CompactionPlanConfig {
        strategy: CompactionStrategy::ZOrder,
        cluster_by: vec!["a".into(), "b".into(), "c".into(), "d".into(), "e".into()],
        ..Default::default()
    };
    assert!(plan_compaction_groups(&table, &bad_zorder, &files).is_err());

    // 4. Delete rewrite planning selects only files meeting min_delete_rows.
    let del_files = vec![
        mk_input("d1.parquet", 80 << 20, 1, 10, 5),
        mk_input("d2.parquet", 80 << 20, 11, 20, 50),
        mk_input("no_deletes.parquet", 80 << 20, 21, 30, 0),
    ];
    let del_groups = plan_delete_rewrite_groups(&del_files, 128 << 20, 10);
    assert_eq!(del_groups.len(), 1);
    assert_eq!(del_groups[0].input_file_paths, vec!["d2.parquet"]);
}

#[test]
fn compaction_rebase_detects_schema_change_and_delete_inventory_mutations() {
    let mut table = sorted_v3_table();
    let s1 = make_snap(1, None, 1, 1_000, (0, 10));
    table = table.with_snapshot(&s1).unwrap();
    let s2 = make_snap(2, Some(1), 2, 2_000, (10, 10));
    table = table.with_snapshot(&s2).unwrap();

    validate_compaction_rebase_chain(&table, TABLE_UUID, 0, 1).unwrap();
    assert!(
        validate_compaction_rebase_chain(&table, "00000000-0000-0000-0000-000000000000", 0, 1)
            .unwrap_err()
            .is_conflict()
    );
    assert!(
        validate_compaction_rebase_chain(&table, TABLE_UUID, 99, 1)
            .unwrap_err()
            .is_conflict()
    );

    let f1 = RebaseDataFile {
        file_key: "f1".into(),
        spec_id: 0,
        partition: BTreeMap::new(),
        effective_sequence_number: 1,
    };
    let f2 = RebaseDataFile {
        file_key: "f2".into(),
        spec_id: 0,
        partition: BTreeMap::new(),
        effective_sequence_number: 1,
    };
    let new_dv_on_f1 = DeleteInventoryItem {
        scope: DeleteScope::File("f1".into()),
        file_key: "dv1.puffin".into(),
        content_offset: Some(4),
        content_size_in_bytes: Some(64),
        effective_sequence_number: 2,
    };
    let surviving =
        surviving_compaction_inputs(&[f1.clone(), f2.clone()], &[], &[f1, f2], &[new_dv_on_f1]);
    assert!(!surviving.contains("f1"));
    assert!(surviving.contains("f2"));
}

#[test]
fn expire_snapshots_orphan_gc_and_maintain_guard_invariants() {
    let mut table = sorted_v3_table();
    let s1 = make_snap(1, None, 1, 1_000, (0, 10));
    table = table.with_snapshot(&s1).unwrap();
    let s2 = make_snap(2, Some(1), 2, 2_000, (10, 10));
    table = table.with_snapshot(&s2).unwrap();
    let s3 = make_snap(3, Some(2), 3, 3_000, (20, 10));
    table = table.with_snapshot(&s3).unwrap();
    let s4 = make_snap(4, Some(3), 4, 4_000, (30, 10));
    table = table.with_snapshot(&s4).unwrap();

    // Tag s1 so expiration must retain s1 + s4 (retain_last=1, older_than=3_500) and expire s2, s3.
    let (table, _) = apply_ref_update(
        &table,
        &RefUpdate::CreateTag {
            name: "release-1".into(),
            snapshot_id: 1,
            max_ref_age_ms: None,
            replace: false,
        },
        4_100,
    )
    .unwrap();

    let plan = plan_expire_snapshots(&table, 1, Some(3_500), 5_000).unwrap();
    assert_eq!(plan.kept_snapshot_ids, BTreeSet::from([1, 4]));
    assert_eq!(plan.expired_snapshot_ids, BTreeSet::from([2, 3]));
    assert!(plan.next_metadata.snapshots().contains_key(&1));
    assert!(plan.next_metadata.snapshots().contains_key(&4));
    assert!(!plan.next_metadata.snapshots().contains_key(&2));

    // Orphan GC protects live files, recent/grace-boundary/clock-skew/unknown-mtime files,
    // external paths, traversal segments, directory markers, and catalog control files.
    let candidates = vec![
        OrphanCandidate {
            uri: "s3://lake/events/data/live.parquet".into(),
            canonical_key: "s3://lake/events/data/live.parquet".into(),
            size_bytes: 100,
            last_modified_ms: Some(1_000),
        },
        OrphanCandidate {
            uri: "s3://lake/events/data/recent.parquet".into(),
            canonical_key: "s3://lake/events/data/recent.parquet".into(),
            size_bytes: 200,
            last_modified_ms: Some(4_500),
        },
        OrphanCandidate {
            uri: "s3://lake/events/data/at_grace_boundary.parquet".into(),
            canonical_key: "s3://lake/events/data/at_grace_boundary.parquet".into(),
            size_bytes: 250,
            last_modified_ms: Some(4_000),
        },
        OrphanCandidate {
            uri: "s3://lake/events/data/unknown_mtime.parquet".into(),
            canonical_key: "s3://lake/events/data/unknown_mtime.parquet".into(),
            size_bytes: 300,
            last_modified_ms: None,
        },
        OrphanCandidate {
            uri: "s3://lake/events/metadata/.commit.lock".into(),
            canonical_key: "s3://lake/events/metadata/.commit.lock".into(),
            size_bytes: 16,
            last_modified_ms: Some(1_000),
        },
        OrphanCandidate {
            uri: "s3://lake/events/metadata/version-hint.text".into(),
            canonical_key: "s3://lake/events/metadata/version-hint.text".into(),
            size_bytes: 16,
            last_modified_ms: Some(1_000),
        },
        OrphanCandidate {
            uri: "s3://lake/other_table/data/foreign.parquet".into(),
            canonical_key: "s3://lake/other_table/data/foreign.parquet".into(),
            size_bytes: 999,
            last_modified_ms: Some(1_000),
        },
        OrphanCandidate {
            uri: "s3://lake/events/data/../escape.parquet".into(),
            canonical_key: "s3://lake/events/data/../escape.parquet".into(),
            size_bytes: 999,
            last_modified_ms: Some(1_000),
        },
        OrphanCandidate {
            uri: "s3://lake/events/data/".into(),
            canonical_key: "s3://lake/events/data/".into(),
            size_bytes: 0,
            last_modified_ms: Some(1_000),
        },
        OrphanCandidate {
            uri: "s3://lake/events/data/stale_orphan.parquet".into(),
            canonical_key: "s3://lake/events/data/stale_orphan.parquet".into(),
            size_bytes: 400,
            last_modified_ms: Some(1_000),
        },
    ];
    let live = BTreeSet::from(["s3://lake/events/data/live.parquet".to_owned()]);
    let gc = plan_orphan_gc("s3://lake/events", &candidates, &live, 5_000, 1_000).unwrap();
    assert_eq!(
        gc.orphan_uris,
        vec!["s3://lake/events/data/stale_orphan.parquet"]
    );
    assert_eq!(gc.total_reclaimed_bytes, 400);

    // Maintain guards: replace-only, v3 row-ID ranges, and GC transition disjoint file check.
    validate_maintain_commit_operation("replace").unwrap();
    assert!(validate_maintain_commit_operation("overwrite").is_err());

    validate_v3_manifest_row_id_ranges(&[(Some(100), 20), (Some(120), 30)], 100, 150).unwrap();
    assert!(
        validate_v3_manifest_row_id_ranges(&[(Some(100), 25), (Some(120), 10)], 100, 150).is_err()
    );
    assert!(validate_v3_manifest_row_id_ranges(&[(Some(90), 20)], 100, 150).is_err());

    let kept_files = BTreeSet::from(["a.parquet"]);
    let bad_delete = BTreeSet::from(["a.parquet"]);
    assert!(
        validate_snapshot_gc_transition(&table, &plan.next_metadata, &kept_files, &bad_delete)
            .is_err()
    );
}
