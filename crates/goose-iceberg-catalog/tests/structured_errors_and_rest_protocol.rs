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

//! End-to-end verification of zero-`anyhow` structured `CatalogStoreError` propagation across
//! `S3CasCatalog` and transport-agnostic Iceberg REST v1 protocol builders/classifiers.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogStoreError;
use goose_iceberg_catalog::CatalogStoreErrorKind;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::Namespace;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::TableIdent;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::rest_protocol::CreateTableRequest;
use goose_iceberg_catalog::rest_protocol::DEFAULT_OAUTH_EXPIRY_SKEW;
use goose_iceberg_catalog::rest_protocol::OAuthClientCredentials;
use goose_iceberg_catalog::rest_protocol::RestCatalogConfig;
use goose_iceberg_catalog::rest_protocol::RestHttpRequest;
use goose_iceberg_catalog::rest_protocol::RestRoutes;
use goose_iceberg_catalog::rest_protocol::RestTableIdentifier;
use goose_iceberg_catalog::rest_protocol::TableUpdateDiffOptions;
use goose_iceberg_catalog::rest_protocol::build_replace_view_commit;
use goose_iceberg_catalog::rest_protocol::build_table_commit_changes;
use goose_iceberg_catalog::rest_protocol::build_validated_view_draft;
use goose_iceberg_catalog::rest_protocol::classify_publish_error;
use goose_iceberg_catalog::rest_protocol::classify_rest_http_status;
use goose_iceberg_catalog::rest_protocol::config_path;
use goose_iceberg_catalog::rest_protocol::derive_table_prefix;
use goose_iceberg_catalog::rest_protocol::encode_namespace_key;
use goose_iceberg_catalog::rest_protocol::extract_safe_iceberg_error_detail;
use goose_iceberg_catalog::rest_protocol::next_page_path;
use goose_iceberg_catalog::rest_protocol::parse_oauth_token_response;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewRepresentation;
use serde_json::Value;

const WAREHOUSE: &str = "s3://lake/warehouse";
const UUID: &str = "a865af03-c178-4d48-87b3-97a230841462";

#[derive(Default)]
struct FaultState {
    objects: BTreeMap<String, (String, Vec<u8>)>,
    next_etag: u64,
    injected_get: Option<(CatalogStoreErrorKind, u32, String)>,
    injected_put_if_match: Option<(CatalogStoreErrorKind, u32, String)>,
}

#[derive(Default)]
struct ZeroAnyhowCasStore {
    state: Mutex<FaultState>,
}

impl ZeroAnyhowCasStore {
    fn inject_get(&self, kind: CatalogStoreErrorKind, code: u32, msg: &str) {
        self.state.lock().unwrap().injected_get = Some((kind, code, msg.to_owned()));
    }

    fn inject_put_if_match(&self, kind: CatalogStoreErrorKind, code: u32, msg: &str) {
        self.state.lock().unwrap().injected_put_if_match = Some((kind, code, msg.to_owned()));
    }

    fn remove_raw(&self, path: &str) {
        self.state.lock().unwrap().objects.remove(path);
    }

    fn overwrite_raw(&self, path: &str, bytes: &[u8]) {
        let mut guard = self.state.lock().unwrap();
        guard.next_etag += 1;
        let etag = format!("e-{}", guard.next_etag);
        guard
            .objects
            .insert(path.to_owned(), (etag, bytes.to_vec()));
    }
}

impl ObjectIO for ZeroAnyhowCasStore {
    fn get(&self, path: &str) -> goose_iceberg_catalog::Result<Vec<u8>> {
        let mut guard = self.state.lock().unwrap();
        if let Some((kind, code, msg)) = guard.injected_get.take() {
            return Err(CatalogStoreError::with_code(kind, code, msg));
        }
        match guard.objects.get(path) {
            Some((_, bytes)) => Ok(bytes.clone()),
            None => Err(CatalogStoreError::not_found(format!("missing {path}"))),
        }
    }

    fn put(&self, path: &str, bytes: &[u8]) -> goose_iceberg_catalog::Result<()> {
        let mut guard = self.state.lock().unwrap();
        if let Some((_, existing)) = guard.objects.get(path) {
            if existing == bytes {
                return Ok(());
            }
            return Err(CatalogStoreError::conflict("immutable collision"));
        }
        guard.next_etag += 1;
        let etag = format!("e-{}", guard.next_etag);
        guard
            .objects
            .insert(path.to_owned(), (etag, bytes.to_vec()));
        Ok(())
    }
}

impl CasObjectStore for ZeroAnyhowCasStore {
    fn get_with_etag(&self, path: &str) -> goose_iceberg_catalog::Result<Option<VersionedObject>> {
        let mut guard = self.state.lock().unwrap();
        if let Some((kind, code, msg)) = guard.injected_get.take() {
            return Err(CatalogStoreError::with_code(kind, code, msg));
        }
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
        let mut guard = self.state.lock().unwrap();
        if guard.objects.contains_key(path) {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        guard.next_etag += 1;
        let etag = format!("e-{}", guard.next_etag);
        guard
            .objects
            .insert(path.to_owned(), (etag.clone(), bytes.to_vec()));
        Ok(ConditionalWrite::Written { etag })
    }

    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> goose_iceberg_catalog::Result<ConditionalWrite> {
        let mut guard = self.state.lock().unwrap();
        if let Some((kind, code, msg)) = guard.injected_put_if_match.take() {
            return Err(CatalogStoreError::with_code(kind, code, msg));
        }
        match guard.objects.get(path) {
            Some((etag, _)) if etag == expected_etag => {
                guard.next_etag += 1;
                let next = format!("e-{}", guard.next_etag);
                guard
                    .objects
                    .insert(path.to_owned(), (next.clone(), bytes.to_vec()));
                Ok(ConditionalWrite::Written { etag: next })
            }
            _ => Ok(ConditionalWrite::PreconditionFailed),
        }
    }

    fn delete(&self, path: &str) -> goose_iceberg_catalog::Result<()> {
        self.state.lock().unwrap().objects.remove(path);
        Ok(())
    }

    fn delete_if_match(
        &self,
        path: &str,
        expected_etag: &str,
    ) -> goose_iceberg_catalog::Result<ConditionalWrite> {
        let mut guard = self.state.lock().unwrap();
        match guard.objects.get(path) {
            Some((etag, _)) if etag == expected_etag => {
                guard.objects.remove(path);
                Ok(ConditionalWrite::Written {
                    etag: expected_etag.to_owned(),
                })
            }
            _ => Ok(ConditionalWrite::PreconditionFailed),
        }
    }

    fn list_prefix(&self, prefix: &str) -> goose_iceberg_catalog::Result<Vec<String>> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .objects
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}

#[test]
fn structured_store_errors_round_trip_without_anyhow_or_thread_locals()
-> goose_iceberg_catalog::Result<()> {
    let store = Arc::new(ZeroAnyhowCasStore::default());
    let catalog = S3CasCatalog::new(WAREHOUSE, store.clone())?;
    let ns = Namespace::single("analytics")?;
    let ident = TableIdent::new(ns.clone(), "events")?;
    catalog.create_namespace(&ns, BTreeMap::new())?;

    let loc = catalog.default_table_location(&ident)?;
    let meta = TableMetadata::new(
        3,
        UUID,
        &loc,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )?;
    catalog.create_table(&ident, &meta)?;
    let loaded = catalog.load_table(&ident)?;

    // 1. AccessDenied / AuthRequired / QuotaExceeded with custom caller ErrorCode survive both
    //    `load_table` -> `CatalogStoreError` and `commit_table_from_loaded` -> `S3CasError`.
    for (kind, custom_code, msg) in [
        (
            CatalogStoreErrorKind::AccessDenied,
            15u32,
            "blocked by location policy",
        ),
        (
            CatalogStoreErrorKind::AuthRequired,
            7u32,
            "expired STS token",
        ),
        (
            CatalogStoreErrorKind::QuotaExceeded,
            16u32,
            "S3 SlowDown 503",
        ),
    ] {
        store.inject_get(kind, custom_code, msg);
        let err = catalog.load_table(&ident).unwrap_err();
        assert_eq!(err.kind(), kind);
        assert_eq!(err.code(), Some(custom_code));
        assert_eq!(err.message(), msg);

        store.inject_get(kind, custom_code, msg);
        let exists_err = catalog.table_exists(&ident).unwrap_err();
        assert_eq!(exists_err.kind(), kind);
        assert_eq!(exists_err.code(), Some(custom_code));
    }

    // 2. Ambiguous conditional-put failure upgrades to non-retryable `CommitUnknown` and clears the
    //    retryable transport code so callers never blindly replay.
    store.inject_put_if_match(
        CatalogStoreErrorKind::Transport,
        11,
        "connection reset after PUT",
    );
    let cas_err: S3CasError = catalog
        .commit_table_from_loaded(&ident, &loaded, &meta, &CommitOptions::default())
        .unwrap_err();
    assert_eq!(cas_err.kind(), CatalogStoreErrorKind::CommitUnknown);
    assert!(!cas_err.kind().is_retryable());
    let store_err = CatalogStoreError::from(cas_err);
    assert!(store_err.is_uncertain());
    assert_eq!(store_err.code(), None);
    assert_eq!(store_err.kind().http_status(), 500);

    // 3. Corrupt or missing referenced Iceberg metadata on a live table pointer classifies as
    //    `DataCorruption` (`InvalidMetadata` / `MissingMetadata`), distinct from `TableNotFound`.
    store.overwrite_raw(&loaded.pointer.metadata_location, b"{corrupt-json");
    let invalid_meta_err = catalog.load_table(&ident).unwrap_err();
    assert_eq!(
        invalid_meta_err.kind(),
        CatalogStoreErrorKind::DataCorruption
    );
    assert!(matches!(
        invalid_meta_err.as_s3_cas_error(),
        Some(S3CasError::InvalidMetadata { path, .. }) if path == &loaded.pointer.metadata_location
    ));

    store.remove_raw(&loaded.pointer.metadata_location);
    let missing_meta_err = catalog.load_table(&ident).unwrap_err();
    assert_eq!(
        missing_meta_err.kind(),
        CatalogStoreErrorKind::DataCorruption
    );
    assert!(matches!(
        missing_meta_err.as_s3_cas_error(),
        Some(S3CasError::MissingMetadata { metadata_location, .. })
            if metadata_location == &loaded.pointer.metadata_location
    ));

    Ok(())
}

#[test]
fn transport_agnostic_rest_protocol_routes_oauth_diff_and_error_classification()
-> goose_iceberg_catalog::Result<()> {
    // 1. Config prefix discovery, standard vs SigV4 prefix encoding, and pagination loop guard.
    let cfg = RestCatalogConfig {
        defaults: BTreeMap::from([("prefix".into(), "default_wh".into())]),
        overrides: BTreeMap::from([(
            "prefix".into(),
            "arn%3Aaws%3As3tables%3Aus-east-1%3A123%3Abucket/b".into(),
        )]),
    };
    assert_eq!(
        cfg.advertised_prefix(),
        "arn%3Aaws%3As3tables%3Aus-east-1%3A123%3Abucket/b"
    );
    assert_eq!(
        config_path(Some("s3://bucket/wh")),
        "/v1/config?warehouse=s3%3A%2F%2Fbucket%2Fwh"
    );

    let sigv4_routes = RestRoutes::new(&cfg.advertised_prefix(), true);
    let ns_key = encode_namespace_key(&["prod", "sales"])?;
    assert_eq!(
        sigv4_routes.table_path(&ns_key, "orders"),
        "/v1/arn%3Aaws%3As3tables%3Aus-east-1%3A123%3Abucket/b/namespaces/prod%1Fsales/tables/orders"
    );
    assert_eq!(
        sigv4_routes.drop_table_path(&ns_key, "orders", true),
        "/v1/arn%3Aaws%3As3tables%3Aus-east-1%3A123%3Abucket/b/namespaces/prod%1Fsales/tables/orders?purgeRequested=true"
    );
    assert_eq!(
        sigv4_routes.rename_table_path(),
        "/v1/arn%3Aaws%3As3tables%3Aus-east-1%3A123%3Abucket/b/tables/rename"
    );

    let mut seen = BTreeSet::new();
    let p1 = next_page_path("/v1/namespaces?parent=a", &mut seen, Some("tok-1".into()))?;
    assert_eq!(
        p1.as_deref(),
        Some("/v1/namespaces?parent=a&pageToken=tok-1")
    );
    let loop_err =
        next_page_path("/v1/namespaces?parent=a", &mut seen, Some("tok-1".into())).unwrap_err();
    assert_eq!(loop_err.kind(), CatalogStoreErrorKind::DataCorruption);

    assert_eq!(
        derive_table_prefix("s3://lake/ns/tbl/metadata/00001-a.metadata.json").as_deref(),
        Some("s3://lake/ns/tbl")
    );

    // 2. OAuth2 `client_credentials` form encoding and skew-adjusted TTL response parsing.
    let creds = OAuthClientCredentials {
        client_id: "id with space".into(),
        client_secret: "s+1/2".into(),
        scope: Some("PRINCIPAL_ROLE:ALL".into()),
        token_endpoint: None,
        audience: Some("https://catalog.internal".into()),
    };
    let (url, token_req) = creds.build_token_request("https://catalog.example.com/");
    assert_eq!(url, "https://catalog.example.com/v1/oauth/tokens");
    assert_eq!(token_req.method, "POST");
    assert_eq!(
        std::str::from_utf8(token_req.body.as_deref().unwrap()).unwrap(),
        "grant_type=client_credentials&client_id=id%20with%20space&client_secret=s%2B1%2F2&audience=https%3A%2F%2Fcatalog.internal&scope=PRINCIPAL_ROLE%3AALL"
    );
    let parsed_tok = parse_oauth_token_response(
        200,
        br#"{"access_token":"jwt-xyz","expires_in":120}"#,
        DEFAULT_OAUTH_EXPIRY_SKEW,
    )?;
    assert_eq!(parsed_tok.access_token, "jwt-xyz");
    assert_eq!(parsed_tok.effective_ttl, Some(Duration::from_secs(90)));
    assert_eq!(
        parse_oauth_token_response(401, b"{}", DEFAULT_OAUTH_EXPIRY_SKEW)
            .unwrap_err()
            .kind(),
        CatalogStoreErrorKind::AuthRequired
    );
    assert_eq!(
        parse_oauth_token_response(503, b"{}", DEFAULT_OAUTH_EXPIRY_SKEW)
            .unwrap_err()
            .kind(),
        CatalogStoreErrorKind::Transport
    );

    // 3. HTTP status, secret-redacted error detail extraction, and publish ambiguity promotion.
    assert_eq!(
        classify_rest_http_status(409),
        CatalogStoreErrorKind::Conflict
    );
    assert_eq!(
        classify_rest_http_status(419),
        CatalogStoreErrorKind::Expired
    );
    assert_eq!(
        extract_safe_iceberg_error_detail(
            br#"{"error":{"message":"table missing at https://s3.test/b/k?X-Amz-Signature=abc"}}"#
        )
        .as_deref(),
        Some("table missing at https://s3.test/b/k?[redacted]")
    );
    assert_eq!(
        extract_safe_iceberg_error_detail(br#"{"error":{"message":"invalid bearer token xyz"}}"#),
        None
    );

    let conflict = CatalogStoreError::conflict("HTTP 409 requirement failed");
    assert_eq!(
        classify_publish_error(conflict).kind(),
        CatalogStoreErrorKind::Conflict
    );
    let timeout = CatalogStoreError::timeout("HTTP 504 gateway timeout");
    assert_eq!(
        classify_publish_error(timeout).kind(),
        CatalogStoreErrorKind::CommitUnknown
    );

    // 4. Table & View commit requirements/updates diffing + request headers.
    let get_req = RestHttpRequest::get("/v1/namespaces/ns/tables/t", true);
    let hdrs = get_req.headers(Some("tok"));
    assert!(hdrs.contains(&("X-Iceberg-Access-Delegation", "vended-credentials".into())));
    assert!(hdrs.contains(&("Authorization", "Bearer tok".into())));

    let base = TableMetadata::new(
        3,
        UUID,
        "s3://lake/ns/t",
        1_000,
        &[Field::new(1, "id", "long", true)],
    )?;
    let create_req = CreateTableRequest::from_metadata_json("t", base.json(), true, false);
    assert_eq!(
        create_req
            .properties
            .get("format-version")
            .map(String::as_str),
        Some("3")
    );

    let mut snap = Snapshot {
        snapshot_id: 101,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 2_000,
        manifest_list: "s3://lake/ns/t/metadata/snap-101.avro".into(),
        summary: BTreeMap::from([("operation".into(), "append".into())]),
        schema_id: Some(0),
        first_row_id: Some(0),
        added_rows: Some(5),
    };
    let _ = base.reserve(&mut snap, [5])?;
    let evolved = base.with_snapshot(&snap)?;
    let ident = RestTableIdentifier {
        namespace: vec!["ns".into()],
        name: "t".into(),
    };
    let commit = build_table_commit_changes(
        Some(ident.clone()),
        Some(base.json()),
        base.json(),
        &evolved,
        Vec::new(),
        TableUpdateDiffOptions {
            use_last_added_id_sentinel: true,
            strict_immutable_collections: false,
            trim_location_slash: false,
        },
    )?;
    assert!(
        commit
            .requirements
            .iter()
            .any(|r| r["type"] == "assert-table-uuid" && r["uuid"] == UUID)
    );
    assert!(
        commit
            .updates
            .iter()
            .any(|u| u["action"] == "add-snapshot" && u["snapshot"]["snapshot-id"] == 101)
    );

    // View create draft + replace commit with `-1` last-added schema & view-version IDs.
    let v_req = CreateViewRequest::new(
        Schema::new(0, vec![Field::new(1, "id", "long", true)]),
        vec![ViewRepresentation::goose_sql("SELECT 1 AS id")],
        vec!["ns".into()],
        1_000,
    );
    let view = build_validated_view_draft(UUID, "s3://lake/ns/v", &v_req)?;
    let rep_req = ReplaceViewRequest::new(
        Schema::new(
            0,
            vec![
                Field::new(1, "id", "long", true),
                Field::new(2, "name", "string", false),
            ],
        ),
        vec![ViewRepresentation::goose_sql("SELECT 1 AS id, 'a' AS name")],
        vec!["ns".into()],
        2_000,
    )
    .with_expected_etag("s3://lake/ns/v/metadata/v1.metadata.json");
    let (_, view_payload): (_, Value) = build_replace_view_commit(
        &ident,
        &view,
        Some("s3://lake/ns/v/metadata/v1.metadata.json"),
        rep_req,
    )?;
    let updates = view_payload["updates"].as_array().unwrap();
    assert_eq!(updates[0]["action"], "add-schema");
    assert_eq!(updates[1]["action"], "add-view-version");
    assert_eq!(updates[1]["view-version"]["schema-id"], -1);
    assert_eq!(updates[2]["action"], "set-current-view-version");
    assert_eq!(updates[2]["view-version-id"], -1);

    Ok(())
}
