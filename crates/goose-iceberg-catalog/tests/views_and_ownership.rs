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

#[cfg(feature = "local")]
#[macro_use]
#[path = "common/view_fence.rs"]
mod view_fence;

use std::collections::BTreeMap;

use anyhow::Result;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_write;
use goose_iceberg_catalog::governance;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::TableMetadata;
use serde_json::json;

#[test]
fn check_managed_write_matrix() -> Result<()> {
    // Unmanaged table (property absent or empty/whitespace) allows every origin.
    for props in [
        BTreeMap::new(),
        BTreeMap::from([(MANAGED_BY_PROPERTY.to_owned(), String::new())]),
        BTreeMap::from([(MANAGED_BY_PROPERTY.to_owned(), "   ".to_owned())]),
    ] {
        for origin in [
            WriteOrigin::Adhoc,
            WriteOrigin::managed(MANAGED_BY_POSTBERG),
            WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
            WriteOrigin::Override,
        ] {
            check_managed_write("analytics.unmanaged", &props, &origin)?;
        }
    }

    // Postberg-managed table blocks Adhoc and GooseFlow, allows Postberg and Override.
    let postberg_props = BTreeMap::from([(
        MANAGED_BY_PROPERTY.to_owned(),
        MANAGED_BY_POSTBERG.to_owned(),
    )]);
    let adhoc_err =
        check_managed_write("app.users", &postberg_props, &WriteOrigin::Adhoc).unwrap_err();
    assert_eq!(
        adhoc_err,
        CatalogError::OwnershipConflict {
            table: "app.users".to_owned(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        }
    );
    let msg = adhoc_err.to_string();
    assert!(msg.contains("app.users"), "{msg}");
    assert!(msg.contains(MANAGED_BY_POSTBERG), "{msg}");
    assert!(msg.contains(MANAGED_BY_PROPERTY), "{msg}");
    assert!(msg.contains("adhoc"), "{msg}");

    let wrong_mgr_err = check_managed_write(
        "app.users",
        &postberg_props,
        &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
    )
    .unwrap_err();
    assert_eq!(
        wrong_mgr_err,
        CatalogError::OwnershipConflict {
            table: "app.users".to_owned(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: MANAGED_BY_GOOSEFLOW.to_owned(),
        }
    );

    check_managed_write(
        "app.users",
        &postberg_props,
        &WriteOrigin::managed(MANAGED_BY_POSTBERG),
    )?;
    check_managed_write("app.users", &postberg_props, &WriteOrigin::Override)?;

    // Governance helpers enforce the same ownership fence on compaction and maintenance.
    let mut raw = TableMetadata::new(
        3,
        "12345678-1234-4234-8234-1234567890ab",
        "s3://lake/app/users",
        0,
        &[Field::new(1, "id", "long", true)],
    )?
    .json()
    .clone();
    raw["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
    let table = TableMetadata::validate(raw)?;

    let err = governance::validate_compaction_with_origin(
        "app.users",
        &table,
        false,
        &WriteOrigin::Adhoc,
    )
    .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<CatalogError>(),
        Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
            if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
    ));

    let err = governance::validate_maintenance_write(
        "app.users",
        &table,
        &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
    )
    .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<CatalogError>(),
        Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
            if managed_by == MANAGED_BY_POSTBERG && writer == MANAGED_BY_GOOSEFLOW
    ));

    governance::validate_compaction_with_origin(
        "app.users",
        &table,
        false,
        &WriteOrigin::managed(MANAGED_BY_POSTBERG),
    )?;
    governance::validate_maintenance_write("app.users", &table, &WriteOrigin::Override)?;
    Ok(())
}

#[cfg(feature = "local")]
mod local_tests {
    use std::collections::BTreeMap;

    use anyhow::Result;
    use goose_iceberg_catalog::Catalog;
    use goose_iceberg_catalog::CatalogError;
    use goose_iceberg_catalog::CommitOptions;
    use goose_iceberg_catalog::CommitOutcome;
    use goose_iceberg_catalog::CommitRequirement;
    use goose_iceberg_catalog::CreateViewRequest;
    use goose_iceberg_catalog::LocalCatalog;
    use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
    use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
    use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
    use goose_iceberg_catalog::Namespace;
    use goose_iceberg_catalog::ObjectIO;
    use goose_iceberg_catalog::ReplaceViewRequest;
    use goose_iceberg_catalog::TableIdent;
    use goose_iceberg_catalog::ViewCatalog;
    use goose_iceberg_catalog::WriteOrigin;
    use goose_iceberg_catalog::commit;
    use goose_iceberg_catalog::commit_with_options;
    use goose_iceberg_catalog::update;
    use goose_iceberg_catalog::update_with_options;
    use goose_iceberg_spec::Entry;
    use goose_iceberg_spec::Field;
    use goose_iceberg_spec::Schema;
    use goose_iceberg_spec::Snapshot;
    use goose_iceberg_spec::TableMetadata;
    use goose_iceberg_spec::ViewRepresentation;
    use goose_iceberg_spec::manifest;
    use serde_json::json;

    fn sample_schema(schema_id: i32) -> Schema {
        Schema::new(
            schema_id,
            vec![
                Field::new(1, "id", "long", true),
                Field::new(2, "name", "string", false),
            ],
        )
    }

    fn stage_snapshot(
        io: &LocalCatalog,
        prior: &TableMetadata,
        snapshot_id: i64,
        operation: &str,
    ) -> goose_iceberg_catalog::Result<TableMetadata> {
        let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
        let base = format!("{}/metadata/snap-{snapshot_id}", io.location());
        let mut snap = Snapshot {
            snapshot_id,
            parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 1_700_000_000_000 + snapshot_id,
            manifest_list: format!("{base}.list"),
            summary: BTreeMap::from([("operation".to_owned(), operation.to_owned())]),
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        };
        let entry = Entry {
            path: format!("{}/data/file-{snapshot_id}.parquet", io.location()),
            size: 128,
            snapshot: snapshot_id,
            count: 5,
            sequence: seq,
            file_sequence: seq,
            ..Entry::default()
        };
        let (m, bytes) = manifest::encode_manifest(
            prior,
            &snap,
            format!("{base}.avro"),
            &[entry],
            &[],
            [3; 16],
        )?;
        io.put(&m.manifest_path, &bytes)?;
        let mut list = [m];
        manifest::allocate_list(prior, &mut snap, &mut list)?;
        io.put(
            &snap.manifest_list,
            &manifest::encode_list(&snap, &list, [4; 16])?,
        )?;
        Ok(prior.with_snapshot(&snap)?)
    }

    #[test]
    fn managed_view_writes_and_ambiguous_pointers() -> Result<()> {
        use goose_iceberg_catalog::CatalogObjectKind;
        let dir = tempfile::tempdir()?;
        let catalog = LocalCatalog::new(dir.path())?;
        let id = TableIdent::new(Namespace::single("analytics")?, "daily")?;
        check_view_fence!(catalog, id, sample_schema(0));
        let pointers = dir.path().join("_catalog/tables/analytics");
        std::fs::create_dir_all(&pointers)?;
        std::fs::write(pointers.join("daily.json"), b"{}")?;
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
    fn local_view_crud_cas_and_table_view_collision_both_directions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let warehouse = LocalCatalog::new(dir.path())?;
        let ns = Namespace::new(["analytics", "v1"])?;
        let view_id = TableIdent::new(ns.clone(), "active.users")?;

        assert!(warehouse.list_views(&ns)?.is_empty());
        assert!(!warehouse.view_exists(&view_id)?);

        let create_req = CreateViewRequest::new(
            sample_schema(0),
            vec![ViewRepresentation::goose_sql(
                "SELECT id, name FROM users WHERE active = true",
            )],
            vec!["analytics".into(), "v1".into()],
            1_700_000_000_000,
        )
        .with_properties(BTreeMap::from([("comment".into(), "active users".into())]));

        let created = warehouse.create_view(&view_id, create_req.clone())?;
        assert_eq!(created.metadata.current_version_id, 1);
        assert!(warehouse.view_exists(&view_id)?);
        assert!(
            dir.path()
                .join("_catalog/views/analytics/v1/active%2Eusers.json")
                .is_file()
        );

        // Duplicate create fails with AlreadyExists.
        assert_eq!(
            warehouse
                .create_view(&view_id, create_req)
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(&CatalogError::AlreadyExists(view_id.to_string()))
        );

        // Direction 1: creating a local table at the same identifier as an existing view fails.
        let colliding_table_cat = warehouse.table_catalog(&view_id)?;
        let table_meta = TableMetadata::new(
            3,
            "11111111-1111-4111-8111-111111111111",
            colliding_table_cat.location(),
            10,
            &[Field::new(1, "id", "long", true)],
        )?;
        let err = commit(&colliding_table_cat, CommitRequirement::Create, &table_meta).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CatalogError>(),
            Some(&CatalogError::AlreadyExists(view_id.to_string()))
        );
        assert!(colliding_table_cat.load()?.is_none());

        // Direction 2: creating a view at the same identifier as an existing local table fails.
        let tbl_id = TableIdent::new(ns.clone(), "orders")?;
        let tbl_cat = warehouse.table_catalog(&tbl_id)?;
        let orders_meta = TableMetadata::new(
            3,
            "22222222-2222-4222-8222-222222222222",
            tbl_cat.location(),
            10,
            &[Field::new(1, "id", "long", true)],
        )?;
        assert_eq!(
            commit(&tbl_cat, CommitRequirement::Create, &orders_meta)?,
            CommitOutcome::Published("1".into())
        );
        let view_collision = warehouse
            .create_view(
                &tbl_id,
                CreateViewRequest::new(
                    sample_schema(0),
                    vec![ViewRepresentation::goose_sql("SELECT 1 AS id, 'a' AS name")],
                    vec!["analytics".into(), "v1".into()],
                    1_700_000_000_100,
                ),
            )
            .unwrap_err();
        assert_eq!(
            view_collision.downcast_ref::<CatalogError>(),
            Some(&CatalogError::AlreadyExists(tbl_id.to_string()))
        );

        // Replace view preserves history and enforces expected_etag CAS.
        let v1_etag = created.etag.clone().unwrap();
        let replaced = warehouse.replace_view(
            &view_id,
            ReplaceViewRequest::new(
                sample_schema(0),
                vec![ViewRepresentation::goose_sql(
                    "SELECT id, name FROM users WHERE active = true AND deleted_at IS NULL",
                )],
                vec!["analytics".into(), "v1".into()],
                1_700_000_002_000,
            )
            .with_expected_etag(&v1_etag),
        )?;
        assert_eq!(replaced.metadata.current_version_id, 2);
        assert_eq!(replaced.metadata.versions.len(), 2);
        assert_ne!(replaced.etag, created.etag);

        let stale_err = warehouse
            .replace_view(
                &view_id,
                ReplaceViewRequest::new(
                    sample_schema(0),
                    vec![ViewRepresentation::goose_sql("SELECT 0 AS id, '' AS name")],
                    vec!["analytics".into(), "v1".into()],
                    1_700_000_003_000,
                )
                .with_expected_etag(&v1_etag),
            )
            .unwrap_err();
        assert!(matches!(
            stale_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::CommitConflict { resource, .. }) if resource == &view_id.to_string()
        ));

        // List & drop via ViewCatalog trait.
        let view_cat: &dyn ViewCatalog = &warehouse;
        assert_eq!(view_cat.list_views(&ns)?, vec![view_id.clone()]);
        assert_eq!(view_cat.load_view(&view_id)?.metadata, replaced.metadata);

        view_cat.drop_view(&view_id)?;
        assert!(view_cat.list_views(&ns)?.is_empty());
        assert_eq!(
            view_cat
                .drop_view(&view_id)
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(&CatalogError::NotFound(view_id.to_string()))
        );
        assert_eq!(
            view_cat
                .load_view(&view_id)
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(&CatalogError::NotFound(view_id.to_string()))
        );
        Ok(())
    }

    #[test]
    fn local_catalog_commit_and_update_enforce_managed_by_fence() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = LocalCatalog::new(dir.path())?;

        // Provisioning a Postberg-managed table via Adhoc create is rejected.
        let mut raw = TableMetadata::new(
            3,
            "33333333-3333-4333-8333-333333333333",
            catalog.location(),
            0,
            &[Field::new(1, "id", "long", true)],
        )?
        .json()
        .clone();
        raw["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
        let initial = TableMetadata::validate(raw)?;
        let adhoc_create_err = commit(&catalog, CommitRequirement::Create, &initial).unwrap_err();
        assert!(matches!(
            adhoc_create_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
                if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ));
        assert!(catalog.load()?.is_none());

        // Owning manager (postberg) succeeds in creating the managed table.
        assert_eq!(
            commit_with_options(
                &catalog,
                CommitRequirement::Create,
                &initial,
                &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG)),
            )?,
            CommitOutcome::Published("1".into())
        );

        // Ad-hoc append, replace/OPTIMIZE, and property-stripping commits are all blocked.
        let append_v2 = stage_snapshot(&catalog, &initial, 1, "append")?;
        let replace_v2 = stage_snapshot(&catalog, &initial, 2, "replace")?;
        let mut stripped = append_v2.json().clone();
        stripped["properties"]
            .as_object_mut()
            .unwrap()
            .remove(MANAGED_BY_PROPERTY);
        let stripped_v2 = TableMetadata::validate(stripped)?;

        for proposal in [&append_v2, &replace_v2, &stripped_v2] {
            let err = commit(&catalog, CommitRequirement::Version("1"), proposal).unwrap_err();
            assert!(matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
                    if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
            ));
        }

        // Ad-hoc update fails fast before invoking the builder closure.
        let mut builder_called = false;
        let err = update(&catalog, 2, |_| {
            builder_called = true;
            Ok(append_v2.clone())
        })
        .unwrap_err();
        assert!(!builder_called);
        assert!(matches!(
            err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
                if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ));

        // Mismatched manager (gooseflow) is blocked on replace/compaction commit.
        let wrong_mgr = commit_with_options(
            &catalog,
            CommitRequirement::Version("1"),
            &replace_v2,
            &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW)),
        )
        .unwrap_err();
        assert!(matches!(
            wrong_mgr.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
                if managed_by == MANAGED_BY_POSTBERG && writer == MANAGED_BY_GOOSEFLOW
        ));

        // Owning manager (postberg) succeeds on append commit.
        assert_eq!(
            commit_with_options(
                &catalog,
                CommitRequirement::Version("1"),
                &append_v2,
                &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG)),
            )?,
            CommitOutcome::Published("2".into())
        );

        // Explicit operator override succeeds via update_with_options (e.g. emergency
        // compaction/expiration).
        let outcome = update_with_options(
            &catalog,
            1,
            &CommitOptions::new().with_write_origin(WriteOrigin::Override),
            |prior| stage_snapshot(&catalog, prior.unwrap(), 3, "replace"),
        )?;
        assert_eq!(outcome, CommitOutcome::Published("3".into()));

        // Owning manager (postberg) can relinquish ownership by removing goose.managed_by;
        // once unmanaged, Adhoc commits succeed again, while Adhoc cannot re-stamp
        // goose.managed_by onto an unmanaged table.
        let (_, v3_bytes) = catalog.load()?.unwrap();
        let v3_meta = TableMetadata::parse(&v3_bytes)?;
        let mut relinquished = v3_meta.json().clone();
        relinquished["properties"]
            .as_object_mut()
            .unwrap()
            .remove(MANAGED_BY_PROPERTY);
        let relinquished_v4 = TableMetadata::validate(relinquished)?;
        assert_eq!(
            commit_with_options(
                &catalog,
                CommitRequirement::Version("3"),
                &relinquished_v4,
                &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG)),
            )?,
            CommitOutcome::Published("4".into())
        );

        // Adhoc cannot stamp goose.managed_by onto the now-unmanaged table.
        let mut stamped = relinquished_v4.json().clone();
        stamped["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
        let stamped_v5 = TableMetadata::validate(stamped)?;
        let stamp_err = commit(&catalog, CommitRequirement::Version("4"), &stamped_v5).unwrap_err();
        assert!(matches!(
            stamp_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
                if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ));

        // Mismatched manager cannot stamp another owner onto an unmanaged table.
        let wrong_stamp_err = commit_with_options(
            &catalog,
            CommitRequirement::Version("4"),
            &stamped_v5,
            &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW)),
        )
        .unwrap_err();
        assert!(matches!(
            wrong_stamp_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { managed_by, writer, .. })
                if managed_by == MANAGED_BY_POSTBERG && writer == MANAGED_BY_GOOSEFLOW
        ));

        // Adhoc can commit unmanaged updates normally, and postberg can re-claim it.
        let adhoc_v5 = stage_snapshot(&catalog, &relinquished_v4, 4, "append")?;
        assert_eq!(
            commit(&catalog, CommitRequirement::Version("4"), &adhoc_v5)?,
            CommitOutcome::Published("5".into())
        );
        let mut reclaimed = adhoc_v5.json().clone();
        reclaimed["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
        let reclaimed_v6 = TableMetadata::validate(reclaimed)?;
        assert_eq!(
            commit_with_options(
                &catalog,
                CommitRequirement::Version("5"),
                &reclaimed_v6,
                &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG)),
            )?,
            CommitOutcome::Published("6".into())
        );
        Ok(())
    }

    #[test]
    fn local_view_create_does_not_traverse_outside_warehouse_on_special_identifiers() -> Result<()>
    {
        let outer = tempfile::tempdir()?;
        let outside_table_dir = outer.path().join("outside_table");
        let outside_cat = LocalCatalog::new(&outside_table_dir)?;
        let outside_meta = TableMetadata::new(
            3,
            "44444444-4444-4444-8444-444444444444",
            outside_cat.location(),
            10,
            &[Field::new(1, "id", "long", true)],
        )?;
        assert_eq!(
            commit(&outside_cat, CommitRequirement::Create, &outside_meta)?,
            CommitOutcome::Published("1".into())
        );

        let warehouse_dir = outer.path().join("warehouse");
        let warehouse = LocalCatalog::new(&warehouse_dir)?;
        let traversal_ns = Namespace::new([".."])?;
        let traversal_id = TableIdent::new(traversal_ns, "outside_table")?;

        // Must NOT treat `outer/outside_table` as a colliding table in `warehouse`.
        let created = warehouse.create_view(
            &traversal_id,
            CreateViewRequest::new(
                sample_schema(0),
                vec![ViewRepresentation::goose_sql("SELECT 1 AS id, 'x' AS name")],
                vec!["..".into()],
                1_700_000_000_000,
            ),
        )?;
        assert_eq!(created.metadata.current_version_id, 1);
        assert!(warehouse.view_exists(&traversal_id)?);
        Ok(())
    }
}

#[test]
fn catalog_reexports_canonical_snapshot_summary_keys() {
    assert_eq!(
        goose_iceberg_catalog::SUMMARY_SMALL_DATA_FILES,
        "goose.small_data_files"
    );
    assert_eq!(
        goose_iceberg_catalog::SUMMARY_PUFFIN_DV_FILES,
        "goose.puffin_dv_files"
    );
    assert_eq!(
        goose_iceberg_catalog::SUMMARY_DELETE_ROW_RATIO,
        "goose.delete_row_ratio"
    );
    assert_eq!(
        goose_iceberg_catalog::SUMMARY_UNCLUSTERED_BYTES,
        "goose.unclustered_bytes"
    );
    assert_eq!(
        goose_iceberg_catalog::SUMMARY_IDEMPOTENCY_KEY,
        "goose.idempotency_key"
    );
    assert_eq!(goose_iceberg_catalog::HEALTH_SUMMARY_KEYS.len(), 4);
}
