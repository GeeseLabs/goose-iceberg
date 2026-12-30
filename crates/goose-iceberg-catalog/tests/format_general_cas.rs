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
use std::sync::Barrier;
use std::sync::Mutex;

use anyhow::Result;
use goose_iceberg_catalog::CATALOG_META_ENGINE;
use goose_iceberg_catalog::CATALOG_META_FORMAT_VERSION;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::CatalogMeta;
use goose_iceberg_catalog::CatalogObjectKind;
use goose_iceberg_catalog::CatalogTableEntry;
use goose_iceberg_catalog::CatalogTablePointer;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::CommitOutcome;
use goose_iceberg_catalog::CommitRequirement;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::GenericTablePointer;
use goose_iceberg_catalog::ICEBERG_TABLE_FORMAT;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::Namespace;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::TableIdent;
use goose_iceberg_catalog::TablePointer;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::commit;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewRepresentation;
use serde_json::json;

const WAREHOUSE: &str = "s3://lake/warehouse";

type StoreHook = Box<dyn FnOnce(&MemCasStore, &str) + Send>;

#[derive(Default)]
struct MemState {
    objects: BTreeMap<String, (String, Vec<u8>)>,
    next_etag: u64,
    after_put_if_not_exists: Option<(String, StoreHook)>,
    before_delete_if_match: Option<(String, StoreHook)>,
}

#[derive(Default)]
struct MemCasStore {
    state: Mutex<MemState>,
}

impl MemCasStore {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn force_put(&self, path: &str, bytes: &[u8]) {
        let mut guard = self.state.lock().unwrap();
        guard.next_etag += 1;
        let etag = format!("\"etag-{}\"", guard.next_etag);
        guard
            .objects
            .insert(path.to_owned(), (etag, bytes.to_vec()));
    }

    fn on_after_put_if_not_exists(&self, suffix: impl Into<String>, hook: StoreHook) {
        self.state.lock().unwrap().after_put_if_not_exists = Some((suffix.into(), hook));
    }

    fn on_before_delete_if_match(&self, suffix: impl Into<String>, hook: StoreHook) {
        self.state.lock().unwrap().before_delete_if_match = Some((suffix.into(), hook));
    }
}

impl ObjectIO for MemCasStore {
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

impl CasObjectStore for MemCasStore {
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
                return Ok(ConditionalWrite::PreconditionFailed);
            }
            guard.next_etag += 1;
            let etag = format!("\"etag-{}\"", guard.next_etag);
            guard
                .objects
                .insert(path.to_owned(), (etag.clone(), bytes.to_vec()));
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
                Ok(ConditionalWrite::Written { etag })
            }
            _ => Ok(ConditionalWrite::PreconditionFailed),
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
            _ => Ok(ConditionalWrite::PreconditionFailed),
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

fn empty_iceberg_metadata(location: &str, uuid: &str) -> Result<TableMetadata> {
    Ok(TableMetadata::new(
        3,
        uuid,
        location,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )?)
}

fn sample_view_request(ns: &[&str]) -> CreateViewRequest {
    CreateViewRequest::new(
        Schema::new(0, vec![Field::new(1, "id", "long", true)]),
        vec![ViewRepresentation::goose_sql("SELECT 1 AS id")],
        ns.iter().map(|s| (*s).to_owned()).collect(),
        1_700_000_000_000,
    )
}

#[test]
fn s3_cas_catalog_meta_self_describing_and_unsupported_version_rejection() -> Result<()> {
    let meta_key = format!("{WAREHOUSE}/_catalog/catalog_meta.json");

    // 1. Fresh warehouse starts without catalog_meta.json; creating a namespace writes it
    //    idempotently.
    let store = MemCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    assert_eq!(catalog.load_catalog_meta()?, None);

    let ns = Namespace::single("analytics")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;
    let expected_meta = CatalogMeta {
        engine: CATALOG_META_ENGINE.to_owned(),
        format_version: CATALOG_META_FORMAT_VERSION,
    };
    assert_eq!(catalog.load_catalog_meta()?, Some(expected_meta.clone()));
    let raw_meta: serde_json::Value = serde_json::from_slice(&store.get(&meta_key)?)?;
    assert_eq!(
        raw_meta,
        json!({"engine": "goose-cas-catalog", "format_version": 1})
    );

    // Subsequent namespace, generic table, Iceberg table, handle create, and view creations accept
    // existing format_version == 1 cleanly without mutating catalog_meta.json's ETag.
    let meta_etag_before = store.get_with_etag(&meta_key)?.unwrap().etag;
    catalog.create_namespace(&Namespace::single("staging")?, BTreeMap::new())?;
    let parquet_id = TableIdent::new(ns.clone(), "raw_events")?;
    catalog.create_generic_table(
        &parquet_id,
        &GenericTablePointer::new(
            "parquet",
            "11111111-1111-4111-8111-111111111111",
            format!("{WAREHOUSE}/analytics/raw_events"),
            BTreeMap::new(),
        )?,
    )?;
    let ice_id = TableIdent::new(ns.clone(), "curated_events")?;
    let ice_loc = catalog.default_table_location(&ice_id)?;
    catalog.create_table(
        &ice_id,
        &empty_iceberg_metadata(&ice_loc, "22222222-2222-4222-8222-222222222222")?,
    )?;
    let handle_id = TableIdent::new(ns.clone(), "handle_events")?;
    let handle_loc = catalog.default_table_location(&handle_id)?;
    let handle = catalog.table_handle(handle_id, &handle_loc)?;
    assert!(matches!(
        commit(
            &handle,
            CommitRequirement::Create,
            &empty_iceberg_metadata(&handle_loc, "33333333-3333-4333-8333-333333333333")?,
        )?,
        CommitOutcome::Published(_)
    ));
    let view_id = TableIdent::new(ns.clone(), "v_events")?;
    catalog.create_view(&view_id, sample_view_request(&["analytics"]))?;
    assert_eq!(
        store.get_with_etag(&meta_key)?.unwrap().etag,
        meta_etag_before
    );

    // 2. Concurrent ensure_catalog_meta race across 8 threads on an empty warehouse converges.
    let race_store = MemCasStore::new();
    let race_cat = S3CasCatalog::new(WAREHOUSE, race_store)?;
    let barrier = Barrier::new(8);
    std::thread::scope(|s| -> Result<()> {
        let mut threads = Vec::new();
        for _ in 0..8 {
            let cat = race_cat.clone();
            let b = &barrier;
            threads.push(s.spawn(move || {
                b.wait();
                cat.ensure_catalog_meta()
            }));
        }
        for t in threads {
            assert_eq!(t.join().unwrap()?, expected_meta);
        }
        Ok(())
    })?;

    // 3. Unsupported format_version (99, 2), invalid version 0, empty engine, and malformed JSON
    //    are all rejected closed across every mutating and generic entry entrypoint.
    let bad_payloads = [
        (
            r#"{"engine":"goose-cas-catalog","format_version":99}"#,
            "unsupported catalog format version 99",
        ),
        (
            r#"{"format_version":99}"#,
            "unsupported catalog format version 99",
        ),
        (
            r#"{"engine":"goose-cas-catalog","format_version":2}"#,
            "unsupported catalog format version 2",
        ),
        (
            r#"{"engine":"goose-cas-catalog","format_version":0}"#,
            "invalid catalog format version 0",
        ),
        (
            r#"{"engine":"   ","format_version":1}"#,
            "engine cannot be empty",
        ),
        (r#"not-json"#, "invalid catalog_meta.json"),
    ];

    for (payload, expected_substr) in bad_payloads {
        store.force_put(&meta_key, payload.as_bytes());

        for err in [
            catalog.load_catalog_meta().unwrap_err(),
            catalog.ensure_catalog_meta().unwrap_err(),
            catalog
                .create_namespace(&Namespace::single("blocked_ns")?, BTreeMap::new())
                .unwrap_err(),
            catalog
                .create_generic_table(
                    &TableIdent::new(ns.clone(), "blocked_generic")?,
                    &GenericTablePointer::new(
                        "goose",
                        "44444444-4444-4444-8444-444444444444",
                        format!("{WAREHOUSE}/analytics/blocked.goose"),
                        BTreeMap::new(),
                    )?,
                )
                .unwrap_err(),
            catalog
                .create_table(
                    &TableIdent::new(ns.clone(), "blocked_iceberg")?,
                    &empty_iceberg_metadata(
                        &format!("{WAREHOUSE}/analytics/blocked_iceberg"),
                        "55555555-5555-4555-8555-555555555555",
                    )?,
                )
                .unwrap_err(),
            catalog
                .create_view(
                    &TableIdent::new(ns.clone(), "blocked_view")?,
                    sample_view_request(&["analytics"]),
                )
                .unwrap_err(),
            catalog.load_table_entry(&parquet_id).unwrap_err(),
            catalog.list_table_entries(&ns).unwrap_err(),
            catalog.load_generic_table(&parquet_id).unwrap_err(),
            catalog
                .update_generic_table_properties(
                    &parquet_id,
                    None,
                    BTreeMap::from([("k".into(), "v".into())]),
                    &[],
                )
                .unwrap_err(),
            catalog.drop_generic_table(&parquet_id, false).unwrap_err(),
        ] {
            let msg = format!("{err:#}");
            assert!(
                matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::CorruptPointer { .. })
                ),
                "expected CorruptPointer for {payload}, got: {msg}"
            );
            assert!(
                msg.contains(expected_substr),
                "expected '{expected_substr}' in '{msg}'"
            );
        }
        assert!(
            store
                .list_prefix(&format!("{WAREHOUSE}/analytics/blocked_iceberg/"))?
                .is_empty(),
            "rejected create_table must not stage orphan metadata files"
        );
    }

    Ok(())
}

#[test]
fn legacy_v1_iceberg_pointer_without_format_field_roundtrips_without_migration() -> Result<()> {
    let store = MemCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("legacy_ns")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let ident = TableIdent::new(ns.clone(), "orders_v1")?;
    let table_loc = format!("{WAREHOUSE}/legacy_ns/orders_v1");
    let uuid = "aaaaaaaa-1111-4111-8111-111111111111";
    let v1_meta = empty_iceberg_metadata(&table_loc, uuid)?;
    let meta_loc = format!("{table_loc}/metadata/v00001-{uuid}.metadata.json");
    store.put(&meta_loc, &v1_meta.to_bytes()?)?;

    // Write a legacy v1 pointer JSON WITHOUT the `format` field directly to `_catalog/tables/`.
    let legacy_json = json!({
        "format_version": 1,
        "table_uuid": uuid,
        "metadata_version": 1,
        "metadata_location": meta_loc,
    });
    let pointer_path = format!("{WAREHOUSE}/_catalog/tables/legacy_ns/orders_v1.json");
    let raw_legacy_bytes = serde_json::to_vec(&legacy_json)?;
    assert!(!String::from_utf8_lossy(&raw_legacy_bytes).contains("\"format\""));
    store.put_if_not_exists(&pointer_path, &raw_legacy_bytes)?;

    // Direct struct deserialization defaults `format` to "iceberg".
    let direct_parsed: TablePointer = serde_json::from_slice(&raw_legacy_bytes)?;
    assert_eq!(direct_parsed.format, ICEBERG_TABLE_FORMAT);

    // `load_table`, `load_table_pointer`, `load_table_entry`, and `list_table_entries` all work.
    let loaded = catalog.load_table(&ident)?;
    assert_eq!(loaded.pointer.format, "iceberg");
    assert_eq!(loaded.pointer.metadata_version, 1);

    let (_, ptr) = catalog.load_table_pointer(&ident)?;
    assert_eq!(ptr, CatalogTablePointer::Iceberg(loaded.pointer.clone()));
    assert!(ptr.is_iceberg());

    let entry = catalog.load_table_entry(&ident)?;
    assert!(matches!(entry, CatalogTableEntry::Iceberg(_)));
    assert!(entry.is_iceberg());
    assert_eq!(entry.format(), "iceberg");
    assert_eq!(entry.table_uuid(), uuid);
    assert_eq!(entry.location()?, table_loc);
    assert_eq!(catalog.list_table_entries(&ns)?.len(), 1);

    // Generic-only operations reject an Iceberg pointer cleanly without corrupting it.
    assert!(
        catalog
            .load_generic_table(&ident)
            .unwrap_err()
            .to_string()
            .contains("iceberg")
    );
    assert!(catalog.drop_generic_table(&ident, false).is_err());

    // Subsequent Iceberg commit upgrades the pointer cleanly to metadata_version 2 with
    // `"format": "iceberg"`.
    let mut v2_json = loaded.metadata.json().clone();
    v2_json["properties"]["migrated"] = json!("false");
    let v2_meta = TableMetadata::validate(v2_json)?;
    let committed = catalog.commit_table(&ident, &loaded.etag, &v2_meta)?;
    assert_eq!(committed.pointer.format, "iceberg");
    assert_eq!(committed.pointer.metadata_version, 2);
    let persisted: serde_json::Value = serde_json::from_slice(&store.get(&pointer_path)?)?;
    assert_eq!(persisted["format"], "iceberg");

    Ok(())
}

#[test]
fn s3_cas_generic_formats_crud_if_match_conflicts_and_mixed_listing() -> Result<()> {
    let store = MemCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("lakehouse")?;
    let ns2 = Namespace::single("archive")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;
    catalog.create_namespace(&ns2, BTreeMap::new())?;

    // Register one Iceberg table plus 7 non-Iceberg formats (built-ins + custom plugin).
    let ice_id = TableIdent::new(ns.clone(), "t_iceberg")?;
    let ice_loc = catalog.default_table_location(&ice_id)?;
    catalog.create_table(
        &ice_id,
        &empty_iceberg_metadata(&ice_loc, "10000000-0000-4000-8000-000000000000")?,
    )?;

    let formats = [
        "parquet",
        "goose",
        "csv",
        "jsonl",
        "tsv",
        "avro",
        "vortex_plugin",
    ];
    for (idx, fmt) in formats.iter().enumerate() {
        let ident = TableIdent::new(ns.clone(), format!("t_{fmt}"))?;
        let loc = format!("{WAREHOUSE}/lakehouse/t_{fmt}");
        let ptr = GenericTablePointer::new(
            *fmt,
            format!("20000000-0000-4000-8000-{idx:012}"),
            &loc,
            BTreeMap::from([("codec".into(), (*fmt).into())]),
        )?;
        let created = catalog.create_generic_table(&ident, &ptr)?;
        assert_eq!(created.pointer.format, *fmt);
        assert_eq!(created.pointer.location, loc);
        assert_eq!(
            catalog.resolve_object(&ident)?,
            Some(CatalogObjectKind::Table)
        );
    }

    // `list_table_entries` returns all 8 tables in lexical TableIdent order.
    let entries = catalog.list_table_entries(&ns)?;
    assert_eq!(entries.len(), 8);
    let summary: Vec<(&str, &str)> = entries
        .iter()
        .map(|e| (e.ident().name.as_str(), e.format()))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("t_avro", "avro"),
            ("t_csv", "csv"),
            ("t_goose", "goose"),
            ("t_iceberg", "iceberg"),
            ("t_jsonl", "jsonl"),
            ("t_parquet", "parquet"),
            ("t_tsv", "tsv"),
            ("t_vortex_plugin", "vortex_plugin"),
        ]
    );

    // Calling Iceberg `load_table` on a generic table fails with a clear format message.
    let parquet_id = TableIdent::new(ns.clone(), "t_parquet")?;
    let load_ice_err = catalog.load_table(&parquet_id).unwrap_err();
    assert!(
        load_ice_err.to_string().contains("parquet"),
        "{load_ice_err:#}"
    );

    // Duplicate create_generic_table (against generic or Iceberg) fails with TableAlreadyExists.
    let dup_ptr = GenericTablePointer::with_generated_uuid(
        "parquet",
        format!("{WAREHOUSE}/lakehouse/dup"),
        BTreeMap::new(),
    )?;
    for existing in [&parquet_id, &ice_id] {
        let err = catalog
            .create_generic_table(existing, &dup_ptr)
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3CasError>(),
            Some(&S3CasError::TableAlreadyExists(existing.clone()))
        );
    }

    // Replace + If-Match conflict on "parquet" pointer.
    let loaded_pq = catalog.load_generic_table(&parquet_id)?;
    let next_pq = GenericTablePointer::new(
        "parquet",
        &loaded_pq.pointer.table_uuid,
        format!("{WAREHOUSE}/lakehouse/t_parquet_v2/"),
        BTreeMap::from([("compression".into(), "zstd".into())]),
    )?;
    let replaced_pq = catalog.replace_generic_table(&parquet_id, &loaded_pq.etag, &next_pq)?;
    assert_ne!(replaced_pq.etag, loaded_pq.etag);
    assert_eq!(
        replaced_pq.pointer.location,
        format!("{WAREHOUSE}/lakehouse/t_parquet_v2")
    );

    // Stale ETag on replace_generic_table fails with CommitConflict and preserves v2 state.
    let stale_replace = catalog
        .replace_generic_table(&parquet_id, &loaded_pq.etag, &loaded_pq.pointer)
        .unwrap_err();
    assert_eq!(
        stale_replace.downcast_ref::<S3CasError>(),
        Some(&S3CasError::CommitConflict {
            table: parquet_id.clone(),
            expected_etag: Some(loaded_pq.etag.clone()),
        })
    );
    assert_eq!(
        catalog.load_generic_table(&parquet_id)?.pointer.properties["compression"],
        "zstd"
    );

    // Property updates + If-Match conflict on "goose" pointer.
    let goose_id = TableIdent::new(ns.clone(), "t_goose")?;
    let goose_v1 = catalog.load_generic_table(&goose_id)?;
    assert!(
        catalog
            .update_generic_table_properties(
                &goose_id,
                None,
                BTreeMap::from([("codec".into(), "x".into())]),
                &["codec".into()],
            )
            .is_err()
    );
    let prop_upd = catalog.update_generic_table_properties(
        &goose_id,
        Some(&goose_v1.etag),
        BTreeMap::from([
            ("tier".into(), "hot".into()),
            ("owner_team".into(), "core".into()),
        ]),
        &["codec".into(), "nonexistent".into()],
    )?;
    assert_eq!(prop_upd.removed, vec!["codec"]);
    assert_eq!(prop_upd.missing, vec!["nonexistent"]);
    assert_eq!(prop_upd.properties["tier"], "hot");

    // Stale ETag on update_generic_table_properties fails with CommitConflict.
    let stale_prop = catalog
        .update_generic_table_properties(
            &goose_id,
            Some(&goose_v1.etag),
            BTreeMap::from([("tier".into(), "cold".into())]),
            &[],
        )
        .unwrap_err();
    assert_eq!(
        stale_prop.downcast_ref::<S3CasError>(),
        Some(&S3CasError::CommitConflict {
            table: goose_id.clone(),
            expected_etag: Some(goose_v1.etag.clone()),
        })
    );

    // 8 concurrent writers updating distinct keys on "goose" pointer via CAS retry loop -> 0 lost
    // updates.
    let barrier = Barrier::new(8);
    std::thread::scope(|s| -> Result<()> {
        let mut threads = Vec::new();
        for worker in 0..8usize {
            let cat = catalog.clone();
            let id = goose_id.clone();
            let b = &barrier;
            threads.push(s.spawn(move || -> Result<()> {
                b.wait();
                loop {
                    let cur = cat.load_generic_table(&id)?;
                    match cat.update_generic_table_properties(
                        &id,
                        Some(&cur.etag),
                        BTreeMap::from([(format!("worker_{worker}"), "done".into())]),
                        &[],
                    ) {
                        Ok(_) => return Ok(()),
                        Err(err)
                            if matches!(
                                err.downcast_ref::<S3CasError>(),
                                Some(S3CasError::CommitConflict { .. })
                            ) => {}
                        Err(err) => return Err(err.into()),
                    }
                }
            }));
        }
        for t in threads {
            t.join().unwrap()?;
        }
        Ok(())
    })?;
    let after_race = catalog.load_generic_table(&goose_id)?;
    for worker in 0..8usize {
        assert_eq!(
            after_race.pointer.properties[&format!("worker_{worker}")],
            "done"
        );
    }

    // Rename generic table across namespaces and drop with conditional ETag & purge.
    let goose_file = format!("{WAREHOUSE}/lakehouse/t_goose");
    store.put(&goose_file, b"goose-file-payload")?;
    let archived_goose = TableIdent::new(ns2.clone(), "t_goose_archived")?;
    let renamed = catalog.rename_generic_table(&goose_id, &archived_goose)?;
    assert!(!catalog.table_exists(&goose_id)?);
    assert!(catalog.table_exists(&archived_goose)?);

    // Stale ETag on drop_generic_table_if_match fails with CommitConflict and preserves data.
    let drop_conflict = catalog
        .drop_generic_table_if_match(&archived_goose, &goose_v1.etag, true)
        .unwrap_err();
    assert_eq!(
        drop_conflict.downcast_ref::<S3CasError>(),
        Some(&S3CasError::CommitConflict {
            table: archived_goose.clone(),
            expected_etag: Some(goose_v1.etag),
        })
    );
    assert_eq!(store.get(&goose_file)?, b"goose-file-payload");

    // Concurrent update right before delete_if_match aborts drop without purging data.
    {
        let cat_hook = catalog.clone();
        let id_hook = archived_goose.clone();
        store.on_before_delete_if_match(
            "t_goose_archived.json",
            Box::new(move |_, _| {
                cat_hook
                    .update_generic_table_properties(
                        &id_hook,
                        None,
                        BTreeMap::from([("bumped".into(), "1".into())]),
                        &[],
                    )
                    .unwrap();
            }),
        );
    }
    let race_drop_err = catalog
        .drop_generic_table_if_match(&archived_goose, &renamed.etag, true)
        .unwrap_err();
    assert!(matches!(
        race_drop_err.downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { .. })
    ));
    assert_eq!(store.get(&goose_file)?, b"goose-file-payload");

    // Fresh drop with purge deletes both pointer and underlying single-file / prefix objects.
    catalog.drop_generic_table(&archived_goose, true)?;
    assert!(!catalog.table_exists(&archived_goose)?);
    assert!(store.get(&goose_file).is_err());

    // Two-key concurrent view race during create_generic_table rolls back the table pointer.
    let race_view_id = TableIdent::new(ns.clone(), "race_generic_view")?;
    {
        let cat_hook = catalog.clone();
        let id_hook = race_view_id.clone();
        store.on_after_put_if_not_exists(
            "race_generic_view.json",
            Box::new(move |st, _| {
                let view_path =
                    format!("{WAREHOUSE}/_catalog/views/lakehouse/race_generic_view.json");
                let meta = goose_iceberg_spec::ViewMetadata::create(
                    "fa6506c3-7681-40c8-86dc-e36561f83399",
                    cat_hook.default_view_location(&id_hook).unwrap(),
                    Schema::new(0, vec![Field::new(1, "id", "long", true)]),
                    vec![ViewRepresentation::goose_sql("SELECT 1 AS id")],
                    None,
                    vec!["lakehouse".into()],
                    BTreeMap::new(),
                    1_700_000_000_000,
                )
                .unwrap();
                st.put_if_not_exists(&view_path, &meta.to_bytes().unwrap())
                    .unwrap();
            }),
        );
    }
    let view_race_err = catalog
        .create_generic_table(
            &race_view_id,
            &GenericTablePointer::with_generated_uuid(
                "parquet",
                format!("{WAREHOUSE}/lakehouse/race_generic_view"),
                BTreeMap::new(),
            )?,
        )
        .unwrap_err();
    assert_eq!(
        view_race_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(race_view_id.to_string()))
    );
    assert!(!catalog.table_exists(&race_view_id)?);
    assert!(catalog.view_exists(&race_view_id)?);

    Ok(())
}

#[test]
fn s3_cas_generic_table_managed_by_ownership_fence_matrix() -> Result<()> {
    let store = MemCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("managed_ns")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    for (fmt, owner, rival) in [
        ("parquet", MANAGED_BY_POSTBERG, MANAGED_BY_GOOSEFLOW),
        ("goose", MANAGED_BY_GOOSEFLOW, MANAGED_BY_POSTBERG),
    ] {
        let ident = TableIdent::new(ns.clone(), format!("owned_{fmt}"))?;
        let data_obj = format!("{WAREHOUSE}/managed_ns/owned_{fmt}/part-0.{fmt}");
        store.put(&data_obj, b"managed-payload")?;
        let managed_ptr = GenericTablePointer::new(
            fmt,
            UuidHolder::for_name(fmt),
            format!("{WAREHOUSE}/managed_ns/owned_{fmt}"),
            BTreeMap::from([(MANAGED_BY_PROPERTY.to_owned(), owner.to_owned())]),
        )?;

        // 1. Unauthorized creation (Adhoc & rival manager) is blocked before writing pointer.
        for bad_origin in [WriteOrigin::Adhoc, WriteOrigin::managed(rival)] {
            let err = catalog
                .create_generic_table_with_origin(&ident, &managed_ptr, &bad_origin)
                .unwrap_err();
            assert_eq!(
                err.downcast_ref::<CatalogError>(),
                Some(&CatalogError::OwnershipConflict {
                    table: ident.to_string(),
                    managed_by: owner.to_owned(),
                    writer: bad_origin.label().to_owned(),
                })
            );
            assert!(!catalog.table_exists(&ident)?);
        }

        // Owning manager creates the pointer cleanly.
        let created = catalog.create_generic_table_with_origin(
            &ident,
            &managed_ptr,
            &WriteOrigin::managed(owner),
        )?;
        let entry = catalog.load_table_entry(&ident)?;
        assert_eq!(entry.managed_by().as_deref(), Some(owner));

        // 2. Unauthorized replace (including attempting to strip goose.managed_by) is blocked.
        let stripped_ptr = GenericTablePointer::new(
            fmt,
            &created.pointer.table_uuid,
            &created.pointer.location,
            BTreeMap::new(),
        )?;
        for bad_origin in [WriteOrigin::Adhoc, WriteOrigin::managed(rival)] {
            let err = catalog
                .replace_generic_table_with_origin(
                    &ident,
                    &created.etag,
                    &stripped_ptr,
                    &bad_origin,
                )
                .unwrap_err();
            assert!(matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { .. })
            ));
        }

        // 3. Unauthorized property update / removal / rename / drop are all blocked.
        let dst = TableIdent::new(ns.clone(), format!("renamed_{fmt}"))?;
        for bad_origin in [WriteOrigin::Adhoc, WriteOrigin::managed(rival)] {
            assert!(matches!(
                catalog
                    .update_generic_table_properties_with_origin(
                        &ident,
                        Some(&created.etag),
                        BTreeMap::from([("note".into(), "hijack".into())]),
                        &[],
                        &bad_origin,
                    )
                    .unwrap_err()
                    .downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { .. })
            ));
            assert!(matches!(
                catalog
                    .update_generic_table_properties_with_origin(
                        &ident,
                        None,
                        BTreeMap::new(),
                        &[MANAGED_BY_PROPERTY.to_owned()],
                        &bad_origin,
                    )
                    .unwrap_err()
                    .downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { .. })
            ));
            assert!(matches!(
                catalog
                    .rename_generic_table_with_origin(&ident, &dst, &bad_origin)
                    .unwrap_err()
                    .downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { .. })
            ));
            assert!(matches!(
                catalog
                    .drop_generic_table_with_origin(&ident, true, &bad_origin)
                    .unwrap_err()
                    .downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { .. })
            ));
            assert!(matches!(
                catalog
                    .drop_table_with_origin(&ident, true, &bad_origin)
                    .unwrap_err()
                    .downcast_ref::<CatalogError>(),
                Some(CatalogError::OwnershipConflict { .. })
            ));
        }
        assert_eq!(store.get(&data_obj)?, b"managed-payload");

        // 4. Owning manager can update properties, relinquish ownership, and re-claim it; Adhoc
        //    cannot stamp goose.managed_by onto an unmanaged table.
        let upd = catalog.update_generic_table_properties_with_origin(
            &ident,
            Some(&created.etag),
            BTreeMap::from([("checkpoint".into(), "42".into())]),
            &[MANAGED_BY_PROPERTY.to_owned()],
            &WriteOrigin::managed(owner),
        )?;
        assert!(!upd.properties.contains_key(MANAGED_BY_PROPERTY));

        // Now unmanaged: Adhoc can update regular properties, but CANNOT stamp goose.managed_by.
        let stamp_err = catalog
            .update_generic_table_properties(
                &ident,
                Some(&upd.etag),
                BTreeMap::from([(MANAGED_BY_PROPERTY.to_owned(), owner.to_owned())]),
                &[],
            )
            .unwrap_err();
        assert!(matches!(
            stamp_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { .. })
        ));

        let adhoc_ok = catalog.update_generic_table_properties(
            &ident,
            Some(&upd.etag),
            BTreeMap::from([("adhoc_tag".into(), "ok".into())]),
            &[],
        )?;
        let reclaimed = catalog.update_generic_table_properties_with_origin(
            &ident,
            Some(&adhoc_ok.etag),
            BTreeMap::from([(MANAGED_BY_PROPERTY.to_owned(), owner.to_owned())]),
            &[],
            &WriteOrigin::managed(owner),
        )?;
        assert_eq!(reclaimed.properties[MANAGED_BY_PROPERTY], owner);

        // Operator Override can drop & purge the managed generic table (via drop_table_with_options
        // or drop_generic_table_with_options).
        if fmt == "parquet" {
            catalog.drop_generic_table_with_options(
                &ident,
                Some(&reclaimed.etag),
                true,
                &CommitOptions::new().with_write_origin(WriteOrigin::Override),
            )?;
        } else {
            catalog.drop_table_with_options(
                &ident,
                true,
                &CommitOptions::new().with_write_origin(WriteOrigin::managed(owner)),
            )?;
        }
        assert!(!catalog.table_exists(&ident)?);
        assert!(store.get(&data_obj).is_err());
    }

    Ok(())
}

#[test]
fn generic_pointer_validation_and_corrupt_pointer_boundaries() -> Result<()> {
    // Reject invalid programmatic GenericTablePointer inputs.
    for bad_fmt in [
        "",
        "   ",
        " parquet",
        "parquet ",
        "par\0quet",
        "iceberg",
        "ICEBERG",
        "Iceberg",
    ] {
        assert!(
            GenericTablePointer::new(
                bad_fmt,
                "11111111-1111-4111-8111-111111111111",
                "s3://lake/warehouse/ns/t",
                BTreeMap::new(),
            )
            .is_err(),
            "expected error for format {bad_fmt:?}"
        );
    }
    for bad_uuid in ["", "   ", "abc\0def"] {
        assert!(
            GenericTablePointer::new(
                "parquet",
                bad_uuid,
                "s3://lake/warehouse/ns/t",
                BTreeMap::new()
            )
            .is_err()
        );
    }
    for bad_loc in ["", "   ", "s3://", "s3://lake/a\0b"] {
        assert!(
            GenericTablePointer::new(
                "parquet",
                "11111111-1111-4111-8111-111111111111",
                bad_loc,
                BTreeMap::new(),
            )
            .is_err(),
            "expected error for location {bad_loc:?}"
        );
    }

    // Reject corrupt on-store JSON table pointers and overlapping purge roots.
    let store = MemCasStore::new();
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("corrupt_ns")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let bad_pointers = [
        r#"[]"#,
        r#"{"table_uuid":"u","location":"s3://lake/x"}"#,
        r#"{"format_version":2,"format":"parquet","table_uuid":"u","location":"s3://lake/x"}"#,
        r#"{"format_version":1,"format":"","table_uuid":"u","location":"s3://lake/x"}"#,
        r#"{"format_version":1,"format":"ICEBERG","table_uuid":"u","metadata_version":1,"metadata_location":"s3://lake/m"}"#,
        r#"{"format_version":1,"format":"parquet","table_uuid":"","location":"s3://lake/x"}"#,
        r#"{"format_version":1,"format":"parquet","table_uuid":"u","location":""}"#,
        r#"{"format_version":1,"format":"iceberg","table_uuid":"u","metadata_version":0,"metadata_location":"s3://lake/m"}"#,
    ];
    let bad_id = TableIdent::new(ns.clone(), "bad_ptr")?;
    let bad_path = format!("{WAREHOUSE}/_catalog/tables/corrupt_ns/bad_ptr.json");
    for payload in bad_pointers {
        store.force_put(&bad_path, payload.as_bytes());
        let err = catalog.load_table_entry(&bad_id).unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<S3CasError>(),
                Some(S3CasError::CorruptPointer { .. })
            ),
            "expected CorruptPointer for {payload}, got: {err:#}"
        );
    }

    // Refuses to purge a generic table whose location overlaps warehouse root or `_catalog/`.
    for dangerous_loc in [WAREHOUSE, &format!("{WAREHOUSE}/_catalog")] {
        let id = TableIdent::new(
            ns.clone(),
            if dangerous_loc == WAREHOUSE {
                "overlap_wh"
            } else {
                "overlap_cat"
            },
        )?;
        catalog.create_generic_table(
            &id,
            &GenericTablePointer::with_generated_uuid("parquet", dangerous_loc, BTreeMap::new())?,
        )?;
        assert!(
            catalog
                .drop_generic_table(&id, true)
                .unwrap_err()
                .to_string()
                .contains("refusing to purge")
        );
        assert!(catalog.table_exists(&id)?);
    }

    Ok(())
}

struct UuidHolder;
impl UuidHolder {
    fn for_name(name: &str) -> &'static str {
        match name {
            "parquet" => "99999999-1111-4111-8111-111111111111",
            _ => "99999999-2222-4222-8222-222222222222",
        }
    }
}

#[cfg(feature = "local")]
mod local_cas_tests {
    use std::collections::BTreeMap;
    use std::fs;

    use anyhow::Result;
    use goose_iceberg_catalog::CATALOG_META_ENGINE;
    use goose_iceberg_catalog::CATALOG_META_FORMAT_VERSION;
    use goose_iceberg_catalog::Catalog;
    use goose_iceberg_catalog::CatalogError;
    use goose_iceberg_catalog::CatalogMeta;
    use goose_iceberg_catalog::CatalogObjectKind;
    use goose_iceberg_catalog::CommitOutcome;
    use goose_iceberg_catalog::CommitRequirement;
    use goose_iceberg_catalog::GenericTablePointer;
    use goose_iceberg_catalog::LocalCatalog;
    use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
    use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
    use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
    use goose_iceberg_catalog::Namespace;
    use goose_iceberg_catalog::S3CasError;
    use goose_iceberg_catalog::TableIdent;
    use goose_iceberg_catalog::WriteOrigin;
    use goose_iceberg_catalog::commit;
    use goose_iceberg_spec::Field;
    use goose_iceberg_spec::TableMetadata;
    use goose_iceberg_spec::location::duckdb_location;
    use serde_json::json;

    use super::sample_view_request;

    #[test]
    fn local_catalog_meta_generic_tables_legacy_iceberg_and_ownership_fence() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let warehouse = LocalCatalog::new(&root)?;
        assert_eq!(warehouse.load_catalog_meta()?, None);

        // Namespace CRUD writes `_catalog/catalog_meta.json` atomically.
        let ns = Namespace::new(["analytics", "v1"])?;
        assert!(warehouse.create_namespace(&ns, BTreeMap::new()).is_err());
        let parent_ns = Namespace::single("analytics")?;
        warehouse.create_namespace(&parent_ns, BTreeMap::from([("owner".into(), "eng".into())]))?;
        warehouse.create_namespace(&ns, BTreeMap::new())?;

        let meta_file = root.join("_catalog/catalog_meta.json");
        assert!(meta_file.is_file());
        assert_eq!(
            warehouse.load_catalog_meta()?,
            Some(CatalogMeta {
                engine: CATALOG_META_ENGINE.to_owned(),
                format_version: CATALOG_META_FORMAT_VERSION,
            })
        );
        let upd_ns = warehouse.update_namespace_properties(
            &parent_ns,
            BTreeMap::from([("tier".into(), "gold".into())]),
            &["owner".into()],
        )?;
        assert_eq!(upd_ns.removed, vec!["owner"]);
        assert_eq!(warehouse.list_namespaces(None)?, vec![parent_ns.clone()]);
        assert_eq!(
            warehouse.list_namespaces(Some(&parent_ns))?,
            vec![ns.clone()]
        );

        // Directory-backed Iceberg table + legacy v1 Iceberg pointer (without `format`) +
        // managed "parquet" and "goose" pointers in the same namespace.
        let dir_ice_id = TableIdent::new(ns.clone(), "dir_iceberg")?;
        let dir_ice_cat = warehouse.table_catalog(&dir_ice_id)?;
        let dir_ice_meta = TableMetadata::new(
            3,
            "12121212-1212-4212-8212-121212121212",
            dir_ice_cat.location(),
            100,
            &[Field::new(1, "id", "long", true)],
        )?;
        assert_eq!(
            commit(&dir_ice_cat, CommitRequirement::Create, &dir_ice_meta)?,
            CommitOutcome::Published("1".into())
        );

        let legacy_ptr_id = TableIdent::new(ns.clone(), "legacy_ptr_iceberg")?;
        let legacy_tbl_dir = root.join("analytics/v1/legacy_ptr_iceberg-raw");
        let legacy_tbl_cat = LocalCatalog::new(&legacy_tbl_dir)?;
        let legacy_uuid = "23232323-2323-4323-8323-232323232323";
        let legacy_meta = TableMetadata::new(
            3,
            legacy_uuid,
            legacy_tbl_cat.location(),
            100,
            &[Field::new(1, "id", "long", true)],
        )?;
        commit(&legacy_tbl_cat, CommitRequirement::Create, &legacy_meta)?;
        let legacy_meta_uri = format!("{}/metadata/v1.metadata.json", legacy_tbl_cat.location());
        let ptr_dir = root.join("_catalog/tables/analytics/v1");
        fs::create_dir_all(&ptr_dir)?;
        fs::write(
            ptr_dir.join("legacy_ptr_iceberg.json"),
            serde_json::to_vec(&json!({
                "format_version": 1,
                "table_uuid": legacy_uuid,
                "metadata_version": 1,
                "metadata_location": legacy_meta_uri,
            }))?,
        )?;

        // Managed "goose" pointer on LocalCatalog enforces `goose.managed_by` + CAS ETag.
        let goose_id = TableIdent::new(ns.clone(), "state.goose")?;
        let goose_file_path = root.join("analytics/v1/state.goose");
        fs::create_dir_all(goose_file_path.parent().unwrap())?;
        fs::write(&goose_file_path, b"local-goose-db")?;
        let goose_uri = duckdb_location(goose_file_path.to_str().unwrap())?;
        let goose_ptr = GenericTablePointer::new(
            "goose",
            "34343434-3434-4434-8434-343434343434",
            &goose_uri,
            BTreeMap::from([(
                MANAGED_BY_PROPERTY.to_owned(),
                MANAGED_BY_POSTBERG.to_owned(),
            )]),
        )?;

        // Adhoc creation of postberg-managed pointer is rejected.
        assert!(matches!(
            warehouse
                .create_generic_table(&goose_id, &goose_ptr)
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { .. })
        ));
        let created_goose = warehouse.create_generic_table_with_origin(
            &goose_id,
            &goose_ptr,
            &WriteOrigin::managed(MANAGED_BY_POSTBERG),
        )?;
        assert_eq!(
            warehouse.resolve_object(&goose_id)?,
            Some(CatalogObjectKind::Table)
        );

        // Creating a colliding view at `goose_id` fails with AlreadyExists.
        assert_eq!(
            warehouse
                .create_view(&goose_id, sample_view_request(&["analytics", "v1"]))
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(&CatalogError::AlreadyExists(goose_id.to_string()))
        );

        // Verify `load_table_entry` loads both legacy pointer-backed Iceberg and directory-backed
        // Iceberg tables, while `list_table_entries` lists registered `_catalog/tables/` pointers
        // without double-counting physical UUID storage directories (`legacy_ptr_iceberg-raw`).
        assert_eq!(warehouse.load_table_entry(&dir_ice_id)?.format(), "iceberg");
        assert_eq!(
            warehouse.load_table_entry(&legacy_ptr_id)?.format(),
            "iceberg"
        );
        let entries = warehouse.list_table_entries(&ns)?;
        let listed: Vec<(&str, &str)> = entries
            .iter()
            .map(|e| (e.ident().name.as_str(), e.format()))
            .collect();
        assert_eq!(
            listed,
            vec![("legacy_ptr_iceberg", "iceberg"), ("state.goose", "goose"),]
        );

        // Wrong manager & stale ETag checks on LocalCatalog.
        assert!(matches!(
            warehouse
                .update_generic_table_properties_with_origin(
                    &goose_id,
                    Some(&created_goose.etag),
                    BTreeMap::from([("k".into(), "v".into())]),
                    &[],
                    &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
                )
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { .. })
        ));
        let updated_goose = warehouse.update_generic_table_properties_with_origin(
            &goose_id,
            Some(&created_goose.etag),
            BTreeMap::from([("epoch".into(), "7".into())]),
            &[],
            &WriteOrigin::managed(MANAGED_BY_POSTBERG),
        )?;
        assert!(matches!(
            warehouse
                .replace_generic_table_with_origin(
                    &goose_id,
                    &created_goose.etag,
                    &updated_goose.table.pointer,
                    &WriteOrigin::managed(MANAGED_BY_POSTBERG),
                )
                .unwrap_err()
                .downcast_ref::<S3CasError>(),
            Some(S3CasError::CommitConflict { .. })
        ));

        // Non-empty namespace cannot be dropped.
        assert_eq!(
            warehouse
                .drop_namespace(&ns)
                .unwrap_err()
                .downcast_ref::<S3CasError>(),
            Some(&S3CasError::NamespaceNotEmpty(ns.clone()))
        );

        // Rename and authorized drop with purge removes the underlying local `.goose` file.
        let renamed_id = TableIdent::new(ns.clone(), "state_v2.goose")?;
        let renamed_goose = warehouse.rename_generic_table_with_origin(
            &goose_id,
            &renamed_id,
            &WriteOrigin::managed(MANAGED_BY_POSTBERG),
        )?;
        assert!(!warehouse.table_exists(&goose_id)?);
        assert!(matches!(
            warehouse
                .drop_generic_table(&renamed_id, true)
                .unwrap_err()
                .downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict { .. })
        ));
        assert!(goose_file_path.is_file());

        warehouse.drop_generic_table_if_match_with_origin(
            &renamed_id,
            &renamed_goose.etag,
            true,
            &WriteOrigin::managed(MANAGED_BY_POSTBERG),
        )?;
        assert!(!warehouse.table_exists(&renamed_id)?);
        assert!(!goose_file_path.exists());

        // Unsupported `format_version: 99` in local `_catalog/catalog_meta.json` is rejected.
        fs::write(
            &meta_file,
            r#"{"engine": "goose-cas-catalog", "format_version": 99}"#,
        )?;
        for err in [
            warehouse.load_catalog_meta().unwrap_err(),
            warehouse.ensure_catalog_meta().unwrap_err(),
            warehouse
                .create_namespace(&Namespace::single("v99_ns")?, BTreeMap::new())
                .unwrap_err(),
            warehouse
                .create_generic_table(
                    &TableIdent::new(ns.clone(), "v99_tbl")?,
                    &GenericTablePointer::with_generated_uuid(
                        "parquet",
                        warehouse.default_table_location(&dir_ice_id)?,
                        BTreeMap::new(),
                    )?,
                )
                .unwrap_err(),
            warehouse
                .create_view(
                    &TableIdent::new(ns.clone(), "v99_view")?,
                    sample_view_request(&["analytics", "v1"]),
                )
                .unwrap_err(),
            warehouse.list_table_entries(&ns).unwrap_err(),
        ] {
            let msg = format!("{err:#}");
            assert!(
                msg.contains("unsupported catalog format version 99"),
                "unexpected error: {msg}"
            );
        }

        Ok(())
    }
}

#[test]
fn generic_table_pointer_schema_roundtrip_and_negative_bounds() -> Result<()> {
    use goose_iceberg_catalog::GenericColumnSpec;

    // 1. Wire compatibility: `schema: None` omits `"schema"` key; legacy JSON without `"schema"`
    //    decodes to `None`; omitted `"nullable"` defaults to `true`.
    let plain = GenericTablePointer::new(
        "parquet",
        "11111111-1111-4111-8111-111111111111",
        "s3://bucket/wh/ns/pq",
        BTreeMap::new(),
    )?;
    assert_eq!(plain.schema(), None);
    let plain_json = serde_json::to_value(&plain)?;
    assert!(plain_json.get("schema").is_none(), "{plain_json}");
    let decoded_plain: GenericTablePointer = serde_json::from_value(plain_json)?;
    assert_eq!(decoded_plain, plain);

    let cols = vec![
        GenericColumnSpec::new("id", "BIGINT", false),
        GenericColumnSpec::new("ts", "TIMESTAMP", true),
        GenericColumnSpec::new("amount", "DECIMAL(10, 2)", true),
    ];
    let typed = GenericTablePointer::with_generated_uuid(
        "jsonl",
        format!("{WAREHOUSE}/raw/events"),
        BTreeMap::from([("owner".into(), "analytics".into())]),
    )?
    .with_schema(cols.clone());
    typed.validate()?;
    assert_eq!(typed.schema(), Some(cols.as_slice()));

    let raw_default_nullable = serde_json::json!({
        "format_version": 1,
        "format": "csv",
        "table_uuid": "22222222-2222-4222-8222-222222222222",
        "location": "s3://bucket/wh/ns/items",
        "schema": [{"name": "label", "data_type": "VARCHAR"}]
    });
    let decoded_default: GenericTablePointer = serde_json::from_value(raw_default_nullable)?;
    assert_eq!(
        decoded_default.schema(),
        Some([GenericColumnSpec::new("label", "VARCHAR", true)].as_slice())
    );

    // 2. End-to-end persistence across `S3CasCatalog` (and `LocalCatalog` when enabled).
    let store = MemCasStore::new();
    let s3_cat = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("raw")?;
    s3_cat.create_namespace(&ns, BTreeMap::new())?;
    let id = TableIdent::new(ns.clone(), "events")?;
    let created = s3_cat.create_generic_table(&id, &typed)?;
    assert_eq!(created.pointer.schema(), Some(cols.as_slice()));

    let prop_updated = s3_cat.update_generic_table_properties(
        &id,
        Some(&created.etag),
        BTreeMap::from([("tier".into(), "bronze".into())]),
        &[],
    )?;
    assert_eq!(prop_updated.table.pointer.schema(), Some(cols.as_slice()));

    let renamed_id = TableIdent::new(ns.clone(), "events_v2")?;
    let renamed = s3_cat.rename_generic_table(&id, &renamed_id)?;
    assert_eq!(renamed.pointer.schema(), Some(cols.as_slice()));

    let next_cols = vec![
        GenericColumnSpec::new("id", "BIGINT", false),
        GenericColumnSpec::new("flag", "BOOLEAN", false),
    ];
    let replaced_ptr = GenericTablePointer::new(
        "jsonl",
        &renamed.pointer.table_uuid,
        &renamed.pointer.location,
        renamed.pointer.properties.clone(),
    )?
    .with_schema(next_cols.clone());
    let replaced = s3_cat.replace_generic_table(&renamed_id, &renamed.etag, &replaced_ptr)?;
    assert_eq!(replaced.pointer.schema(), Some(next_cols.as_slice()));

    #[cfg(feature = "local")]
    {
        let dir = tempfile::tempdir()?;
        let local_cat = goose_iceberg_catalog::LocalCatalog::new(dir.path())?;
        let local_ptr = GenericTablePointer::with_generated_uuid(
            "csv",
            local_cat.default_table_location(&id)?,
            BTreeMap::new(),
        )?
        .with_schema(cols.clone());
        let local_created = local_cat.create_generic_table(&id, &local_ptr)?;
        assert_eq!(
            local_cat.load_generic_table(&id)?.pointer.schema(),
            Some(cols.as_slice())
        );
        let local_updated = local_cat.update_generic_table_properties(
            &id,
            Some(&local_created.etag),
            BTreeMap::from([("k".into(), "v".into())]),
            &[],
        )?;
        assert_eq!(local_updated.table.pointer.schema(), Some(cols.as_slice()));
    }

    // 3. Negative bounds: empty schema vector or empty/NUL column name or data_type rejected both
    //    programmatically and when reading a corrupted pointer from object storage.
    for bad_schema in [
        vec![],
        vec![GenericColumnSpec::new("", "BIGINT", true)],
        vec![GenericColumnSpec::new("a\0b", "BIGINT", true)],
        vec![GenericColumnSpec::new("id", "   ", true)],
        vec![GenericColumnSpec::new("id", "BIG\0INT", true)],
    ] {
        let bad_ptr = GenericTablePointer::with_generated_uuid(
            "jsonl",
            format!("{WAREHOUSE}/raw/bad"),
            BTreeMap::new(),
        )?
        .with_schema(bad_schema.clone());
        assert!(
            bad_ptr.validate().is_err(),
            "expected invalid schema rejection for {bad_schema:?}"
        );
        assert!(
            s3_cat
                .create_generic_table(&TableIdent::new(ns.clone(), "bad")?, &bad_ptr)
                .is_err()
        );
    }

    store.put(
        &format!("{WAREHOUSE}/_catalog/tables/raw/corrupt_schema.json"),
        format!(
            r#"{{"format_version":1,"format":"jsonl","table_uuid":"u-1","location":"{WAREHOUSE}/raw/c","schema":[]}}"#
        )
        .as_bytes(),
    )?;
    let corrupt_err = s3_cat
        .load_generic_table(&TableIdent::new(ns, "corrupt_schema")?)
        .unwrap_err();
    assert!(
        matches!(
            corrupt_err.downcast_ref::<S3CasError>(),
            Some(S3CasError::CorruptPointer { .. })
        ),
        "unexpected error: {corrupt_err:#}"
    );
    Ok(())
}
