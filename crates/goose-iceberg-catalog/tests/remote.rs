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

#![cfg(any(feature = "rest", feature = "s3-tables"))]
use std::collections::BTreeMap;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::time::Duration;

use anyhow::Result;
use goose_iceberg_catalog::Catalog;
use goose_iceberg_catalog::CommitOutcome;
use goose_iceberg_catalog::CommitRequirement;
use goose_iceberg_catalog::DurabilityUncertain;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::commit;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::TableMetadata;
use serde_json::Value;
use serde_json::json;

const ROOT: &str = "s3://bucket/warehouse";

#[derive(Default)]
struct Store(Mutex<BTreeMap<String, Vec<u8>>>);
impl ObjectIO for Store {
    fn put(&self, path: &str, bytes: &[u8]) -> goose_iceberg_catalog::Result<()> {
        if self
            .0
            .lock()
            .unwrap()
            .entry(path.into())
            .or_insert_with(|| bytes.to_vec())
            != bytes
        {
            return Err(goose_iceberg_catalog::CatalogStoreError::conflict(
                "collision",
            ));
        }
        Ok(())
    }
    fn get(&self, path: &str) -> goose_iceberg_catalog::Result<Vec<u8>> {
        Ok(self.0.lock().unwrap()[path].clone())
    }
}

fn table(ty: &str) -> Result<TableMetadata> {
    Ok(TableMetadata::new(
        2,
        "0f7969e7-8c70-4376-8ec2-ab04945b093e",
        ROOT,
        5,
        &[Field::new(1, "key", ty, true)],
    )?)
}

struct Request {
    line: String,
    headers: BTreeMap<String, String>,
    body: Value,
}

struct Server {
    endpoint: String,
    received: mpsc::Receiver<Request>,
}
impl Server {
    // A zero status simulates a dropped connection *after* receiving the entire body.
    fn start(responses: Vec<(u16, Value)>) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (tx, received) = mpsc::channel();
        std::thread::spawn(move || {
            for (status, response) in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(&stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let mut headers = BTreeMap::new();
                loop {
                    let mut h = String::new();
                    reader.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                    let (key, value) = h.split_once(':').unwrap();
                    headers.insert(key.to_ascii_lowercase(), value.trim().to_string());
                }
                let mut buf = vec![
                    0;
                    headers
                        .get("content-length")
                        .map_or(0, |s| s.parse().unwrap())
                ];
                reader.read_exact(&mut buf).unwrap();
                let body = if buf.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&buf).unwrap()
                };
                tx.send(Request {
                    line: line.trim().to_owned(),
                    headers,
                    body,
                })
                .unwrap();
                if status == 0 {
                    continue;
                }
                let payload = if status == 204 {
                    String::new()
                } else {
                    response.to_string()
                };
                write!(stream,"HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",payload.len()).unwrap();
            }
        });
        Ok(Self { endpoint, received })
    }
    fn next(&self) -> Request {
        self.received.recv_timeout(Duration::from_secs(3)).unwrap()
    }
}

#[cfg(feature = "rest")]
#[test]
fn rest_normalizes_trailing_slashes_on_create_and_load() -> Result<()> {
    use goose_iceberg_catalog::RestCatalog;
    let table = table("long")?;
    let server = Server::start(vec![
        (200, json!({"metadata":table.json()})),
        (200, json!({"metadata-location":"v1"})),
        (
            200,
            json!({"metadata-location":"v1","metadata":table.json()}),
        ),
    ])?;
    let catalog = |location: &str| {
        RestCatalog::new(
            &server.endpoint,
            "",
            &["ns"],
            "t",
            location,
            Arc::new(Store::default()),
        )
    };
    for invalid in ["/", "s3://", "s3:///warehouse"] {
        assert!(catalog(invalid).is_err());
    }
    let catalog = catalog(&format!("{ROOT}/"))?;
    assert_eq!(catalog.location(), ROOT);
    assert!(catalog.same_location(&format!("{ROOT}//"))?);
    assert!(!catalog.same_location(&format!("{ROOT}/other"))?);
    let mut next = table.json().clone();
    next["location"] = json!(format!("{ROOT}/"));
    assert_eq!(
        catalog.compare_and_swap(None, &serde_json::to_vec(&next)?)?,
        "v1"
    );
    assert_eq!(server.next().body["location"], ROOT);
    let create = server.next().body;
    assert!(
        create["updates"]
            .as_array()
            .unwrap()
            .contains(&json!({"action":"set-location","location":ROOT}))
    );
    assert_eq!(catalog.load()?.unwrap().0, "v1");
    Ok(())
}

#[cfg(feature = "rest")]
#[test]
fn rest_transactions() -> Result<()> {
    use goose_iceberg_catalog::RestCatalog;
    use goose_iceberg_catalog::update;
    let t = table("long")?;
    let loaded = json!({"metadata-location":"v1","metadata":t.json()});
    let read = (200, loaded.clone());
    let server = Server::start(vec![
        (404, json!({})),
        (200, json!({"metadata":t.json()})),
        read.clone(),
        read.clone(),
        read.clone(),
        read.clone(),
        (409, json!({})),
        read.clone(),
        read.clone(),
        read.clone(),
        (200, json!({"metadata-location":"v2"})),
        (400, json!({})),
        (503, json!({})),
        (0, json!({})),
        (200, json!({})),
    ])?;
    let catalog = RestCatalog::new(
        &server.endpoint,
        "cat/v 1",
        &["a/b", "x y"],
        "t#?%",
        ROOT,
        Arc::new(Store::default()),
    )?
    .with_bearer_token("test")?
    .with_header("x-example", "abc")?;
    let base = "/v1/cat/v%201/namespaces/a%2Fb%1Fx%20y/tables";
    let url = format!("{base}/t%23%3F%25");
    let next = |verb: &str, path: &str| {
        let r = server.next();
        assert_eq!(r.line, format!("{verb} {path} HTTP/1.1"));
        assert_eq!(r.headers["authorization"], "Bearer test");
        assert_eq!(r.headers["x-example"], "abc");
        r.body
    };
    assert_eq!(
        commit(&catalog, CommitRequirement::Create, &t)?,
        CommitOutcome::Published("v1".into())
    );
    next("GET", &url);
    let stage = next("POST", base);
    assert_eq!(stage["stage-create"], true);
    assert_eq!(stage["name"], "t#?%");
    let create = next("POST", &url);
    assert_eq!(create["requirements"], json!([{"type":"assert-create"}]));
    assert!(
        create["updates"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["action"] == "add-schema")
    );
    let snapshot = goose_iceberg_spec::Snapshot {
        snapshot_id: 42,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 10,
        manifest_list: format!("{ROOT}/metadata/snap-42.avro"),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    catalog.put(
        &snapshot.manifest_list,
        &goose_iceberg_spec::manifest::encode_list(&snapshot, &[], [4; 16])?,
    )?;
    let mut calls = 0;
    let published = update(&catalog, 1, |old| {
        calls += 1;
        let mut meta = old.unwrap().json().clone();
        meta["properties"]["owner"] = json!("alice");
        Ok(TableMetadata::validate(meta)?.with_snapshot(&snapshot)?)
    })?;
    assert_eq!(published, CommitOutcome::Published("v2".into()));
    assert_eq!(calls, 2);
    for _ in 0..2 {
        for _ in 0..3 {
            next("GET", &url);
        }
        let post = next("POST", &url);
        let requirements = post["requirements"].as_array().unwrap();
        for req in [
            json!({"type":"assert-table-uuid","uuid":t.json()["table-uuid"]}),
            json!({"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":null}),
            json!({"type":"assert-current-schema-id","current-schema-id":0}),
            json!({"type":"assert-last-assigned-field-id","last-assigned-field-id":1}),
            json!({"type":"assert-last-assigned-partition-id","last-assigned-partition-id":999}),
        ] {
            assert!(requirements.contains(&req));
        }
        assert_eq!(
            post["updates"],
            json!([
                {"action":"add-snapshot","snapshot":snapshot},
                {"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":42},
                {"action":"set-properties","updates":{"owner":"alice"}}
            ])
        );
    }
    // A failed prepare is definite, even when the server returns a 5xx.
    for _ in 0..2 {
        let e = catalog.compare_and_swap(None, &t.to_bytes()?).unwrap_err();
        assert!(!e.is::<DurabilityUncertain>());
    }
    // Two more failed stage calls (connection loss, invalid staged metadata).
    for _ in 0..2 {
        assert!(catalog.compare_and_swap(None, &t.to_bytes()?).is_err());
    }
    Ok(())
}

#[cfg(feature = "rest")]
#[test]
fn rest_ambiguous_commit_is_never_replayed() -> Result<()> {
    use goose_iceberg_catalog::RestCatalog;
    use goose_iceberg_catalog::update;
    let t = table("long")?;
    let read = (200, json!({"metadata-location":"v1","metadata":t.json()}));
    for (status, uncertain) in [
        (400, false),
        (403, false),
        (408, true),
        (503, true),
        (0, true),
        (200, true),
    ] {
        let server = Server::start(vec![
            read.clone(),
            read.clone(),
            read.clone(),
            (status, json!({})),
        ])?;
        let catalog = RestCatalog::new(
            &server.endpoint,
            "",
            &["ns"],
            "t",
            ROOT,
            Arc::new(Store::default()),
        )?;
        let mut attempts = 0;
        let e = update(&catalog, 3, |_| {
            attempts += 1;
            Ok(t.clone())
        })
        .unwrap_err();
        assert_eq!(e.is::<DurabilityUncertain>(), uncertain, "{e:?}");
        assert_eq!(attempts, 1);
    }
    Ok(())
}

#[cfg(feature = "rest")]
#[test]
fn rest_view_crud_replace_and_error_mapping() -> Result<()> {
    use goose_iceberg_catalog::CatalogError;
    use goose_iceberg_catalog::CreateViewRequest;
    use goose_iceberg_catalog::Namespace;
    use goose_iceberg_catalog::ReplaceViewRequest;
    use goose_iceberg_catalog::RestCatalog;
    use goose_iceberg_catalog::TableIdent;
    use goose_iceberg_catalog::ViewCatalog;
    use goose_iceberg_spec::Schema;
    use goose_iceberg_spec::ViewMetadata;
    use goose_iceberg_spec::ViewRepresentation;

    let ns = Namespace::new(["analytics", "prod"])?;
    let ident = TableIdent::new(ns.clone(), "daily_agg")?;
    let alpha_ident = TableIdent::new(ns.clone(), "alpha_view")?;
    let schema_v1 = Schema::new(
        1,
        vec![
            Field::new(1, "day", "date", false),
            Field::new(2, "cnt", "long", false),
        ],
    );
    let view_v1 = ViewMetadata::create(
        "fa6506c3-7681-40c8-86dc-e36561f83385",
        format!("{ROOT}/analytics/prod/daily_agg"),
        schema_v1.clone(),
        vec![ViewRepresentation::goose_sql(
            "SELECT day, COUNT(*) AS cnt FROM events GROUP BY 1",
        )],
        Some("prod".into()),
        vec!["analytics".into(), "prod".into()],
        BTreeMap::from([("owner".into(), "alice".into())]),
        1_700_000_000_000,
    )?;
    let schema_v2 = Schema::new(
        0,
        vec![
            Field::new(1, "day", "date", false),
            Field::new(2, "cnt", "long", false),
            Field::new(3, "region", "string", false),
        ],
    );
    let view_v2 = view_v1.replace(
        schema_v2.clone(),
        vec![ViewRepresentation::goose_sql(
            "SELECT day, COUNT(*) AS cnt, region FROM events GROUP BY 1, 3",
        )],
        Some("prod".into()),
        vec!["analytics".into(), "prod".into()],
        Some(BTreeMap::from([("tier".into(), "gold".into())])),
        1_700_000_005_000,
    )?;
    assert_eq!(view_v2.current_schema_id()?, 2);
    let view_v3 = view_v2.replace(
        schema_v2.clone(),
        vec![ViewRepresentation::goose_sql(
            "SELECT day, COUNT(*) AS cnt, region FROM events WHERE cnt > 0 GROUP BY 1, 3",
        )],
        Some("prod".into()),
        vec!["analytics".into(), "prod".into()],
        None,
        1_700_000_006_000,
    )?;
    assert_eq!(view_v3.current_schema_id()?, 2);

    let store = Arc::new(Store::default());
    let v1_loc = format!("{ROOT}/analytics/prod/daily_agg/metadata/00001.metadata.json");
    let v2_loc = format!("{ROOT}/analytics/prod/daily_agg/metadata/00002.metadata.json");
    let v3_loc = format!("{ROOT}/analytics/prod/daily_agg/metadata/00003.metadata.json");
    store.put(&v1_loc, &view_v1.to_bytes()?)?;

    use goose_iceberg_catalog::WriteOrigin;
    let mut managed = view_v2.clone();
    managed
        .properties
        .insert("goose.managed_by".into(), "pipeline".into());
    let mut updated = view_v3.clone();
    updated.properties = managed.properties.clone();
    let current = json!({"metadata-location":v2_loc,"metadata":managed});
    let latest = json!({"metadata-location":v3_loc,"metadata":updated});
    let server = Server::start(vec![
        // 1. list_views returns unsorted identifiers; client must sort them.
        (
            200,
            json!({"identifiers": [
                {"namespace": ["analytics", "prod"], "name": "daily_agg"},
                {"namespace": ["analytics", "prod"], "name": "alpha_view"}
            ]}),
        ),
        // 2. create_view success
        (
            200,
            json!({"metadata-location": v1_loc, "metadata": view_v1}),
        ),
        // 3. create_view duplicate -> 409 AlreadyExists
        (409, json!({"error": {"message": "already exists"}})),
        // 4. load_view fallback via metadata-location (metadata omitted)
        (200, json!({"metadata-location": v1_loc})),
        // 5. replace_view with new schema: initial GET + POST commit
        (
            200,
            json!({"metadata-location": v1_loc, "metadata": view_v1}),
        ),
        (
            200,
            json!({"metadata-location": v2_loc, "metadata": view_v2}),
        ),
        // 6. replace_view reusing existing schema: GET + POST commit
        (
            200,
            json!({"metadata-location": v2_loc, "metadata": view_v2}),
        ),
        (
            200,
            json!({"metadata-location": v3_loc, "metadata": view_v3}),
        ),
        // 7. replace_view concurrent conflict: GET + 409 POST
        (
            200,
            json!({"metadata-location": v3_loc, "metadata": view_v3}),
        ),
        (409, json!({"error": {"message": "conflict"}})),
        // 8. drop_view success (204)
        (200, json!({"metadata-location":v3_loc,"metadata":view_v3})),
        (204, json!({})),
        // 9. drop_view missing -> 404 NotFound
        (200, json!({"metadata-location":v3_loc,"metadata":view_v3})),
        (404, json!({})),
        // 10. load_view missing -> 404 NotFound
        (404, json!({})),
        // Ownership denials, authorized replacement, stale deletion, authorized deletion.
        (200, current.clone()),
        (200, current.clone()),
        (200, current.clone()),
        (200, current),
        (200, latest.clone()),
        (200, latest.clone()),
        (200, latest),
        (204, json!({})),
    ])?;

    let catalog = RestCatalog::new(
        &server.endpoint,
        "lake",
        &["analytics", "prod"],
        "placeholder",
        ROOT,
        store,
    )?
    .with_bearer_token("secret")?;

    let views_base = "/v1/lake/namespaces/analytics%1Fprod/views";
    let view_url = format!("{views_base}/daily_agg");

    let view_cat: &dyn ViewCatalog = &catalog;
    assert_eq!(view_cat.list_views(&ns)?, vec![alpha_ident, ident.clone()]);
    let r = server.next();
    assert_eq!(r.line, format!("GET {views_base} HTTP/1.1"));
    assert_eq!(r.headers["authorization"], "Bearer secret");

    let create_req = CreateViewRequest::new(
        schema_v1,
        vec![ViewRepresentation::goose_sql(
            "SELECT day, COUNT(*) AS cnt FROM events GROUP BY 1",
        )],
        vec!["analytics".into(), "prod".into()],
        1_700_000_000_000,
    )
    .with_default_catalog("prod")
    .with_properties(BTreeMap::from([("owner".into(), "alice".into())]));
    let created = view_cat.create_view(&ident, create_req.clone())?;
    assert_eq!(created.metadata, view_v1);
    assert_eq!(created.metadata_location.as_deref(), Some(v1_loc.as_str()));
    let r = server.next();
    assert_eq!(r.line, format!("POST {views_base} HTTP/1.1"));
    assert_eq!(r.body["name"], "daily_agg");
    assert_eq!(r.body["view-version"]["version-id"], 1);
    assert_eq!(
        r.body["view-version"]["representations"][0]["dialect"],
        "goose"
    );

    let dup_err = view_cat.create_view(&ident, create_req).unwrap_err();
    assert_eq!(
        dup_err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::AlreadyExists(ident.to_string()))
    );
    assert_eq!(server.next().line, format!("POST {views_base} HTTP/1.1"));

    let loaded = view_cat.load_view(&ident)?;
    assert_eq!(loaded.metadata, view_v1);
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));

    let replaced = view_cat.replace_view(
        &ident,
        ReplaceViewRequest::new(
            schema_v2.clone(),
            vec![ViewRepresentation::goose_sql(
                "SELECT day, COUNT(*) AS cnt, region FROM events GROUP BY 1, 3",
            )],
            vec!["analytics".into(), "prod".into()],
            1_700_000_005_000,
        )
        .with_default_catalog("prod")
        .with_expected_etag(&v1_loc)
        .with_properties(BTreeMap::from([("tier".into(), "gold".into())])),
    )?;
    assert_eq!(replaced.metadata, view_v2);
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    let post = server.next();
    assert_eq!(post.line, format!("POST {view_url} HTTP/1.1"));
    assert_eq!(
        post.body["requirements"],
        json!([{"type": "assert-view-uuid", "uuid": view_v1.view_uuid}])
    );
    let updates = post.body["updates"].as_array().unwrap();
    let actions: Vec<&str> = updates
        .iter()
        .map(|u| u["action"].as_str().unwrap())
        .collect();
    assert_eq!(
        actions,
        vec![
            "add-schema",
            "add-view-version",
            "set-current-view-version",
            "set-properties",
            "remove-properties",
        ]
    );
    assert_eq!(updates[0]["schema"]["schema-id"], 2);
    assert_eq!(updates[1]["view-version"]["schema-id"], -1);
    assert_eq!(updates[1]["view-version"]["version-id"], 2);
    assert_eq!(updates[2]["view-version-id"], -1);

    // Replacing with a structurally identical schema omits add-schema, keeps the
    // existing schema-id (2) on add-view-version, and still uses -1 for
    // set-current-view-version.
    let replaced_same_schema = view_cat.replace_view(
        &ident,
        ReplaceViewRequest::new(
            schema_v2.clone(),
            vec![ViewRepresentation::goose_sql(
                "SELECT day, COUNT(*) AS cnt, region FROM events WHERE cnt > 0 GROUP BY 1, 3",
            )],
            vec!["analytics".into(), "prod".into()],
            1_700_000_006_000,
        )
        .with_default_catalog("prod"),
    )?;
    assert_eq!(replaced_same_schema.metadata, view_v3);
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    let post_same = server.next();
    assert_eq!(post_same.line, format!("POST {view_url} HTTP/1.1"));
    let same_updates = post_same.body["updates"].as_array().unwrap();
    let same_actions: Vec<&str> = same_updates
        .iter()
        .map(|u| u["action"].as_str().unwrap())
        .collect();
    assert_eq!(
        same_actions,
        vec!["add-view-version", "set-current-view-version"]
    );
    assert_eq!(same_updates[0]["view-version"]["schema-id"], 2);
    assert_eq!(same_updates[0]["view-version"]["version-id"], 3);
    assert_eq!(same_updates[1]["view-version-id"], -1);

    let conflict_err = view_cat
        .replace_view(
            &ident,
            ReplaceViewRequest::new(
                schema_v2.clone(),
                vec![ViewRepresentation::goose_sql("SELECT 1")],
                vec!["analytics".into(), "prod".into()],
                1_700_000_007_000,
            ),
        )
        .unwrap_err();
    assert!(matches!(
        conflict_err.downcast_ref::<CatalogError>(),
        Some(CatalogError::CommitConflict { resource, .. }) if resource == &ident.to_string()
    ));
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    assert_eq!(server.next().line, format!("POST {view_url} HTTP/1.1"));

    view_cat.drop_view(&ident)?;
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    assert_eq!(server.next().line, format!("DELETE {view_url} HTTP/1.1"));

    let drop_missing = view_cat.drop_view(&ident).unwrap_err();
    assert_eq!(
        drop_missing.downcast_ref::<CatalogError>(),
        Some(&CatalogError::NotFound(ident.to_string()))
    );
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    assert_eq!(server.next().line, format!("DELETE {view_url} HTTP/1.1"));

    let load_missing = view_cat.load_view(&ident).unwrap_err();
    assert_eq!(
        load_missing.downcast_ref::<CatalogError>(),
        Some(&CatalogError::NotFound(ident.to_string()))
    );
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    let req = ReplaceViewRequest::new(
        schema_v2,
        vec![ViewRepresentation::goose_sql(
            "SELECT day, COUNT(*) AS cnt, region FROM events GROUP BY 1, 3",
        )],
        vec!["analytics".into(), "prod".into()],
        1_700_000_006_000,
    )
    .with_default_catalog("prod");
    let owner = WriteOrigin::managed("pipeline");
    for err in [
        catalog
            .replace_view_with_origin(&ident, req.clone(), &WriteOrigin::Adhoc)
            .unwrap_err(),
        catalog
            .drop_view_with_origin(&ident, &WriteOrigin::managed("other"))
            .unwrap_err(),
        catalog
            .drop_view_if_match_with_origin(&ident, &v2_loc, &WriteOrigin::Adhoc)
            .unwrap_err(),
    ] {
        assert!(
            matches!(err.downcast_ref::<CatalogError>(),Some(CatalogError::OwnershipConflict{managed_by,..}) if managed_by=="pipeline")
        );
        assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    }
    let replaced = catalog.replace_view_with_origin(&ident, req, &owner)?;
    assert_eq!(replaced.metadata.properties, managed.properties);
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    assert_eq!(server.next().line, format!("POST {view_url} HTTP/1.1"));
    let stale = catalog
        .drop_view_if_match_with_origin(&ident, &v2_loc, &owner)
        .unwrap_err();
    assert!(matches!(
        stale.downcast_ref::<CatalogError>(),
        Some(CatalogError::CommitConflict { .. })
    ));
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    catalog.drop_view_with_origin(&ident, &owner)?;
    assert_eq!(server.next().line, format!("GET {view_url} HTTP/1.1"));
    assert_eq!(server.next().line, format!("DELETE {view_url} HTTP/1.1"));
    Ok(())
}

#[cfg(feature = "rest")]
#[test]
fn rest_commit_create_enforces_managed_by_fence() -> Result<()> {
    use goose_iceberg_catalog::CatalogError;
    use goose_iceberg_catalog::CommitOptions;
    use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
    use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
    use goose_iceberg_catalog::RestCatalog;
    use goose_iceberg_catalog::WriteOrigin;
    use goose_iceberg_catalog::commit_with_options;

    let mut raw = table("long")?.json().clone();
    raw["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
    let managed = TableMetadata::validate(raw)?;

    let server = Server::start(vec![
        // 1. Adhoc create load() -> 404 (rejected before any POST)
        (404, json!({})),
        // 2. Owner create: load() 404 + stage POST + commit POST
        (404, json!({})),
        (200, json!({"metadata": managed.json()})),
        (200, json!({"metadata-location": "v1"})),
    ])?;
    let catalog = RestCatalog::new(
        &server.endpoint,
        "",
        &["ns"],
        "managed_tbl",
        ROOT,
        Arc::new(Store::default()),
    )?;

    let err = commit(&catalog, CommitRequirement::Create, &managed).unwrap_err();
    assert_eq!(
        err.downcast_ref::<CatalogError>(),
        Some(&CatalogError::OwnershipConflict {
            table: "ns.managed_tbl".to_owned(),
            managed_by: MANAGED_BY_POSTBERG.to_owned(),
            writer: "adhoc".to_owned(),
        })
    );
    assert_eq!(
        server.next().line,
        "GET /v1/namespaces/ns/tables/managed_tbl HTTP/1.1"
    );

    assert_eq!(
        commit_with_options(
            &catalog,
            CommitRequirement::Create,
            &managed,
            &CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG)),
        )?,
        CommitOutcome::Published("v1".into())
    );
    assert_eq!(
        server.next().line,
        "GET /v1/namespaces/ns/tables/managed_tbl HTTP/1.1"
    );
    assert_eq!(server.next().line, "POST /v1/namespaces/ns/tables HTTP/1.1");
    assert_eq!(
        server.next().line,
        "POST /v1/namespaces/ns/tables/managed_tbl HTTP/1.1"
    );
    Ok(())
}

#[cfg(feature = "s3-tables")]
#[test]
fn s3_tables_cas_and_maintenance() -> Result<()> {
    use goose_iceberg_catalog::s3_tables::AwsCredentials;
    use goose_iceberg_catalog::s3_tables::S3TablesCatalog;
    use goose_iceberg_catalog::s3_tables::S3TablesConfig;
    use sha2::Digest;
    use sha2::Sha256;
    let store = Arc::new(Store::default());
    let t = table("long")?;
    let bytes = t.to_bytes()?;
    let original = format!("{ROOT}/metadata/old.metadata.json");
    store.put(&original, &bytes)?;
    let path = format!(
        "{ROOT}/metadata/{}.metadata.json",
        hex::encode(Sha256::digest(&bytes))
    );
    let read = (
        200,
        json!({"versionToken":"old","metadataLocation":original,"warehouseLocation":ROOT}),
    );
    let server = Server::start(vec![
        read.clone(),
        (200, json!({"versionToken":"new","metadataLocation":path})),
        read.clone(),
        (409, json!({"__type":"ConflictException"})),
        (204, json!({})),
        (0, json!({})),
        (403, json!({})),
        (500, json!({})),
        read,
        (204, json!({})),
    ])?;
    let config = S3TablesConfig {
        table_bucket_arn: "arn:aws:s3tables:us-east-1:123456789012:bucket/lake".into(),
        namespace: "ns".into(),
        name: "tbl".into(),
        warehouse_location: format!("{ROOT}/"),
        endpoint: Some(server.endpoint.clone()),
        managed_compaction: true,
    };
    let mut catalog = S3TablesCatalog::new(
        config,
        AwsCredentials {
            access_key_id: "EXAMPLE".into(),
            secret_access_key: "secret".into(),
            session_token: Some("session+/=".into()),
        },
        store.clone(),
    )?;
    assert_eq!(catalog.location(), ROOT);
    assert!(catalog.same_location(&format!("{ROOT}//"))?);
    assert!(!catalog.same_location(&format!("{ROOT}/other"))?);
    for expected in [
        CommitOutcome::Published("new".into()),
        CommitOutcome::Conflict,
    ] {
        assert_eq!(
            commit(&catalog, CommitRequirement::Version("old"), &t)?,
            expected
        );
    }
    assert_eq!(store.get(&path)?, bytes);
    catalog.put_table_maintenance_configuration(false)?;
    let fixed = table("fixed[16]")?;
    assert!(
        catalog
            .compare_and_swap(Some("old"), &fixed.to_bytes()?)
            .unwrap_err()
            .to_string()
            .contains("compaction")
    );
    for uncertain in [true, false, true] {
        let e = catalog.compare_and_swap(Some("old"), &bytes).unwrap_err();
        assert_eq!(e.is::<DurabilityUncertain>(), uncertain);
    }
    catalog.put_table_maintenance_configuration(true)?;
    for i in 0..10 {
        let r = server.next();
        let get = matches!(i, 0 | 2 | 8);
        let method = if get { "GET" } else { "PUT" };
        let suffix = if matches!(i, 4 | 9) {
            "maintenance/icebergCompaction"
        } else {
            "metadata-location"
        };
        assert_eq!(
            r.line,
            format!(
                "{method} /tables/arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Flake/ns/tbl/{suffix} HTTP/1.1"
            )
        );
        let date = &r.headers["x-amz-date"];
        assert_eq!(date.len(), 16);
        assert!(date.ends_with('Z') && date.as_bytes()[8] == b'T');
        let signed = if get { "" } else { "content-type;" };
        let prefix = format!(
            "AWS4-HMAC-SHA256 Credential=EXAMPLE/{}/us-east-1/s3tables/aws4_request, SignedHeaders={signed}host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=",
            &date[..8]
        );
        let sig = r.headers["authorization"].strip_prefix(&prefix).unwrap();
        assert!(sig.len() == 64 && sig.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(r.headers["x-amz-security-token"], "session+/=");
        let payload = if get {
            vec![]
        } else {
            serde_json::to_vec(&r.body)?
        };
        assert_eq!(
            r.headers["x-amz-content-sha256"],
            hex::encode(Sha256::digest(payload))
        );
        if !get {
            if matches!(i, 4 | 9) {
                assert_eq!(
                    r.body["value"]["status"],
                    if i == 4 { "disabled" } else { "enabled" }
                );
            } else {
                assert_eq!(
                    r.body,
                    json!({"versionToken":"old","metadataLocation":path})
                );
            }
        }
    }
    Ok(())
}
