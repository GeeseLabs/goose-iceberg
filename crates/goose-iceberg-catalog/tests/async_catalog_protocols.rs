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
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use goose_iceberg_catalog::AsyncRestAuth;
use goose_iceberg_catalog::AsyncRestClient;
use goose_iceberg_catalog::AsyncS3CasCatalog;
use goose_iceberg_catalog::BoxFuture;
use goose_iceberg_catalog::CatalogObjectKind;
use goose_iceberg_catalog::CatalogStoreError;
use goose_iceberg_catalog::CatalogStoreErrorKind;
use goose_iceberg_catalog::Clock;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::GenericTablePointer;
use goose_iceberg_catalog::HttpIo;
use goose_iceberg_catalog::HttpRequest;
use goose_iceberg_catalog::HttpResponse;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::Namespace;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::RequestSigner;
use goose_iceberg_catalog::Result;
use goose_iceberg_catalog::StorageIo;
use goose_iceberg_catalog::TableIdent;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::rest_protocol::CommitTableRequest;
use goose_iceberg_catalog::rest_protocol::CreateTableRequest;
use goose_iceberg_catalog::rest_protocol::OAuthClientCredentials;
use goose_iceberg_catalog::rest_protocol::RestTableIdentifier;
use goose_iceberg_catalog::rest_protocol::SigV4RejectionKind;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewRepresentation;
use serde_json::json;

/// Minimal single-threaded executor for immediately-ready test futures (zero `tokio` dep).
fn block_on<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = pin!(future);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("test future unexpectedly returned Poll::Pending"),
    }
}

#[derive(Default)]
struct MemStorage {
    objects: Mutex<BTreeMap<String, (String, Vec<u8>)>>,
    seq: AtomicU64,
}

impl MemStorage {
    fn next_etag(&self) -> String {
        format!("etag-{}", self.seq.fetch_add(1, Ordering::Relaxed) + 1)
    }
}

impl StorageIo for MemStorage {
    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let map = self.objects.lock().unwrap();
            map.get(path)
                .map(|(_, b)| b.clone())
                .ok_or_else(|| CatalogStoreError::not_found(format!("missing {path}")))
        })
    }

    fn get_with_etag<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<VersionedObject>>> {
        Box::pin(async move {
            let map = self.objects.lock().unwrap();
            Ok(map.get(path).map(|(etag, bytes)| VersionedObject {
                etag: etag.clone(),
                bytes: bytes.clone(),
            }))
        })
    }

    fn put<'a>(&'a self, path: &'a str, bytes: &'a [u8]) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let etag = self.next_etag();
            self.objects
                .lock()
                .unwrap()
                .insert(path.to_owned(), (etag, bytes.to_vec()));
            Ok(())
        })
    }

    fn put_if_not_exists<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<ConditionalWrite>> {
        Box::pin(async move {
            let mut map = self.objects.lock().unwrap();
            if map.contains_key(path) {
                return Ok(ConditionalWrite::PreconditionFailed);
            }
            let etag = self.next_etag();
            map.insert(path.to_owned(), (etag.clone(), bytes.to_vec()));
            Ok(ConditionalWrite::Written { etag })
        })
    }

    fn put_if_match<'a>(
        &'a self,
        path: &'a str,
        expected_etag: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<ConditionalWrite>> {
        Box::pin(async move {
            let mut map = self.objects.lock().unwrap();
            match map.get(path) {
                Some((cur, _)) if cur == expected_etag => {
                    let etag = self.next_etag();
                    map.insert(path.to_owned(), (etag.clone(), bytes.to_vec()));
                    Ok(ConditionalWrite::Written { etag })
                }
                _ => Ok(ConditionalWrite::PreconditionFailed),
            }
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.objects.lock().unwrap().remove(path);
            Ok(())
        })
    }

    fn delete_if_match<'a>(
        &'a self,
        path: &'a str,
        expected_etag: &'a str,
    ) -> BoxFuture<'a, Result<ConditionalWrite>> {
        Box::pin(async move {
            let mut map = self.objects.lock().unwrap();
            match map.get(path) {
                Some((cur, _)) if cur == expected_etag => {
                    map.remove(path);
                    Ok(ConditionalWrite::Written {
                        etag: expected_etag.to_owned(),
                    })
                }
                _ => Ok(ConditionalWrite::PreconditionFailed),
            }
        })
    }

    fn list_prefix<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let map = self.objects.lock().unwrap();
            Ok(map
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect())
        })
    }
}

#[test]
fn async_s3_cas_orchestrates_namespaces_tables_generic_datasets_and_views() {
    block_on(async {
        let store = Arc::new(MemStorage::default());
        let catalog = AsyncS3CasCatalog::new("s3://lake/warehouse", store).unwrap();

        let ns = Namespace::new(["analytics", "core"]).unwrap();
        catalog.ensure_namespace_path(&ns).await.unwrap();
        let all_ns = catalog.list_all_namespaces().await.unwrap();
        assert_eq!(all_ns.len(), 2);

        // Iceberg table create, load, commit, CAS conflict, ownership fence, and rename.
        let ident = TableIdent::new(ns.clone(), "orders").unwrap();
        let loc = catalog.default_table_location(&ident).unwrap();
        let mut meta = TableMetadata::new(
            2,
            "11111111-2222-3333-4444-555555555555",
            &loc,
            1_000,
            &[Field::new(1, "id", "long", false)],
        )
        .unwrap();
        let mut raw = meta.json().clone();
        raw["properties"] = json!({ MANAGED_BY_PROPERTY: MANAGED_BY_GOOSEFLOW });
        meta = TableMetadata::validate(raw).unwrap();

        // Ad-hoc writer cannot squat goose.managed_by ownership.
        let err = catalog.create_table(&ident, &meta).await.unwrap_err();
        assert_eq!(err.kind(), CatalogStoreErrorKind::AccessDenied);

        let managed = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
        let created = catalog
            .create_table_with_origin(&ident, &meta, &managed)
            .await
            .unwrap();
        assert_eq!(
            catalog.resolve_object(&ident).await.unwrap(),
            Some(CatalogObjectKind::Table)
        );

        // Stale ETag yields conflict; valid ETag commits v2.
        let conflict = catalog
            .commit_table_with_origin(&ident, "stale-etag", &meta, &managed)
            .await
            .unwrap_err();
        assert!(conflict.is_conflict());
        let committed = catalog
            .commit_table_with_origin(&ident, &created.etag, &meta, &managed)
            .await
            .unwrap();
        assert_eq!(committed.pointer.metadata_version, 2);

        // Generic dataset CRUD.
        let gen_ident = TableIdent::new(ns.clone(), "raw_events").unwrap();
        let gen_ptr = GenericTablePointer::with_generated_uuid(
            "parquet",
            "s3://lake/raw/events",
            BTreeMap::new(),
        )
        .unwrap();
        let gen_loaded = catalog
            .create_generic_table_with_origin(&gen_ident, &gen_ptr, &WriteOrigin::Adhoc)
            .await
            .unwrap();
        let updated = catalog
            .update_generic_table_properties_with_origin(
                &gen_ident,
                Some(&gen_loaded.etag),
                BTreeMap::from([("owner".into(), "data-eng".into())]),
                &[],
                &WriteOrigin::Adhoc,
            )
            .await
            .unwrap();
        assert_eq!(
            updated.properties.get("owner").map(String::as_str),
            Some("data-eng")
        );
        assert_eq!(catalog.list_all_tables().await.unwrap().len(), 2);

        // View CRUD and table/view collision rejection.
        let view_schema = Schema::new(0, vec![Field::new(1, "id", "long", false)]);
        let create_view_req = CreateViewRequest::new(
            view_schema.clone(),
            vec![ViewRepresentation::sql("SELECT id FROM orders", "goose")],
            vec!["analytics".into(), "core".into()],
            2_000,
        );
        // Colliding with existing table identifier must fail with AlreadyExists (Conflict).
        let collision = catalog
            .create_view(&ident, create_view_req.clone())
            .await
            .unwrap_err();
        assert!(collision.is_conflict());

        let view_ident = TableIdent::new(ns.clone(), "orders_v").unwrap();
        let view = catalog
            .create_view(&view_ident, create_view_req)
            .await
            .unwrap();
        assert_eq!(
            catalog.resolve_object(&view_ident).await.unwrap(),
            Some(CatalogObjectKind::View)
        );
        let replaced = catalog
            .replace_view(
                &view_ident,
                ReplaceViewRequest::new(
                    view_schema,
                    vec![ViewRepresentation::sql(
                        "SELECT id FROM orders WHERE id > 0",
                        "goose",
                    )],
                    vec!["analytics".into(), "core".into()],
                    3_000,
                )
                .with_expected_etag(view.etag.unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(replaced.metadata.versions.len(), 2);
        assert_eq!(
            catalog.list_all_views().await.unwrap(),
            vec![view_ident.clone()]
        );

        // Rename and drop cleanup.
        let renamed_ident = TableIdent::new(ns.clone(), "orders_v2").unwrap();
        catalog
            .rename_table_with_origin(&ident, &renamed_ident, &managed)
            .await
            .unwrap();
        catalog
            .drop_table_with_origin(&renamed_ident, false, &managed)
            .await
            .unwrap();
        catalog.drop_table(&gen_ident, false).await.unwrap();
        catalog.drop_view(&view_ident).await.unwrap();
        catalog.drop_namespace(&ns).await.unwrap();
    });
}

struct FakeClock(AtomicU64);
impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

type HttpHandler =
    dyn Fn(&str, &str, &[(&str, &str)], Option<&[u8]>) -> Result<HttpResponse> + Send + Sync;

struct MockHttp {
    handler: Box<HttpHandler>,
}

impl HttpIo for MockHttp {
    fn send<'a>(&'a self, request: HttpRequest<'a>) -> BoxFuture<'a, Result<HttpResponse>> {
        let res = (self.handler)(request.method, request.url, request.headers, request.body);
        Box::pin(async move { res })
    }
}

struct MockSigner {
    renewals: AtomicUsize,
}

impl RequestSigner for MockSigner {
    fn service(&self) -> &str {
        "s3tables"
    }

    fn sign<'a>(
        &'a self,
        _method: &'a str,
        _url: &'a str,
        _headers: &'a [(&'a str, &'a str)],
        _body: &'a [u8],
    ) -> BoxFuture<'a, Result<Vec<(String, String)>>> {
        let generation = self.renewals.load(Ordering::Relaxed);
        Box::pin(async move { Ok(vec![("X-Sig-Gen".into(), generation.to_string())]) })
    }

    fn classify_rejection(&self, response: &HttpResponse) -> Option<(String, SigV4RejectionKind)> {
        (response.status == 403 && response.body == b"ExpiredToken").then(|| {
            (
                "ExpiredToken".into(),
                SigV4RejectionKind::ExpiredCredentials,
            )
        })
    }

    fn renew<'a>(&'a self, kind: SigV4RejectionKind) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if kind == SigV4RejectionKind::ExpiredCredentials {
                self.renewals.fetch_add(1, Ordering::Relaxed);
                Ok(true)
            } else {
                Ok(false)
            }
        })
    }
}

#[test]
fn async_rest_oauth_refresh_sigv4_retry_publish_ambiguity_and_diagnostics() {
    block_on(async {
        let token_fetches = Arc::new(AtomicUsize::new(0));
        let token_fetches_clone = Arc::clone(&token_fetches);
        let clock = Arc::new(FakeClock(AtomicU64::new(10_000)));
        let secret = "super-secret-oauth-value-xyz";

        let http = Arc::new(MockHttp {
            handler: Box::new(move |method, url, headers, _body| {
                if url.ends_with("/v1/oauth/tokens") {
                    let n = token_fetches_clone.fetch_add(1, Ordering::Relaxed) + 1;
                    let body = serde_json::to_vec(&json!({
                        "access_token": format!("tok-{n}"),
                        "token_type": "bearer",
                        "expires_in": 60,
                    }))
                    .unwrap();
                    return Ok(HttpResponse {
                        status: 200,
                        headers: Vec::new(),
                        body,
                    });
                }
                let auth = headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                    .map(|(_, v)| *v);
                if url.ends_with("/v1/config?warehouse=wh1") {
                    // Reject tok-1 on second call? No: accept tok-1 for config.
                    if auth == Some("Bearer tok-1") || auth == Some("Bearer tok-2") {
                        return Ok(HttpResponse {
                            status: 200,
                            headers: Vec::new(),
                            body: br#"{"overrides":{"prefix":"p1"}}"#.to_vec(),
                        });
                    }
                }
                if url.ends_with("/v1/p1/namespaces") && method == "GET" {
                    // Force a 401 rotation when presented tok-1, succeed with tok-2 or tok-3.
                    if auth == Some("Bearer tok-1") {
                        return Ok(HttpResponse {
                            status: 401,
                            headers: Vec::new(),
                            body: br#"{"error":{"type":"NotAuthorizedException","message":"expired"}}"#
                                .to_vec(),
                        });
                    }
                    return Ok(HttpResponse {
                        status: 200,
                        headers: Vec::new(),
                        body: br#"{"namespaces":[["sales"]],"next-page-token":"pg2"}"#.to_vec(),
                    });
                }
                if url.ends_with("/v1/p1/namespaces?pageToken=pg2") && method == "GET" {
                    return Ok(HttpResponse {
                        status: 200,
                        headers: Vec::new(),
                        body: br#"{"namespaces":[["finance"]]}"#.to_vec(),
                    });
                }
                if url.ends_with("/v1/p1/namespaces/sales/tables/orders") && method == "POST" {
                    return Ok(HttpResponse {
                        status: 503,
                        headers: Vec::new(),
                        body: br#"{"error":{"message":"backend timeout"}}"#.to_vec(),
                    });
                }
                if url.ends_with("/v1/p1/namespaces/sales/views") && method == "POST" {
                    return Ok(HttpResponse {
                        status: 503,
                        headers: Vec::new(),
                        body: br#"{"error":{"message":"backend timeout"}}"#.to_vec(),
                    });
                }
                Ok(HttpResponse {
                    status: 404,
                    headers: Vec::new(),
                    body: Vec::new(),
                })
            }),
        });

        let client = AsyncRestClient::new("https://catalog.example.com/", http)
            .with_clock(Arc::clone(&clock) as Arc<dyn Clock>)
            .with_warehouse("wh1")
            .with_oauth_client_credentials(OAuthClientCredentials {
                client_id: "cid".into(),
                client_secret: secret.into(),
                scope: Some("catalog".into()),
                token_endpoint: None,
                audience: None,
            });

        // First call fetches tok-1 (expires at 10_000 + (60-30)*1000 = 40_000ms).
        let cfg = client.get_config().await.unwrap();
        assert_eq!(cfg.advertised_prefix(), "p1");
        assert_eq!(token_fetches.load(Ordering::Relaxed), 1);

        // 401 on tok-1 forces single refresh to tok-2 and completes paginated listing.
        let namespaces = client.list_namespaces().await.unwrap();
        assert_eq!(namespaces, vec![vec!["sales"], vec!["finance"]]);
        assert_eq!(token_fetches.load(Ordering::Relaxed), 2);

        // Advancing clock past skew-adjusted expiry (40_000ms) triggers proactive refresh to tok-3.
        clock.0.store(50_000, Ordering::Relaxed);
        let namespaces = client.list_namespaces().await.unwrap();
        assert_eq!(namespaces.len(), 2);
        assert_eq!(token_fetches.load(Ordering::Relaxed), 3);

        // 503 on commit_table and create_view both promote to CommitUnknown (never silently
        // retried).
        let commit_err = client
            .commit_table("sales", "orders", &CommitTableRequest::default())
            .await
            .unwrap_err();
        assert_eq!(commit_err.kind(), CatalogStoreErrorKind::CommitUnknown);
        assert!(!commit_err.to_string().contains(secret));

        let view_err = client
            .create_view(
                "sales",
                "orders_v",
                CreateViewRequest::new(
                    Schema::new(0, vec![Field::new(1, "id", "long", false)]),
                    vec![ViewRepresentation::sql("SELECT 1", "goose")],
                    vec!["sales".into()],
                    1_000,
                ),
            )
            .await
            .unwrap_err();
        assert_eq!(view_err.kind(), CatalogStoreErrorKind::CommitUnknown);

        // SigV4 expired credential triggers single renewal retry.
        let sig_http = Arc::new(MockHttp {
            handler: Box::new(|_method, _url, headers, _body| {
                let sig_gen = headers
                    .iter()
                    .find(|(k, _)| *k == "X-Sig-Gen")
                    .map(|(_, v)| *v);
                if sig_gen == Some("0") {
                    Ok(HttpResponse {
                        status: 403,
                        headers: Vec::new(),
                        body: b"ExpiredToken".to_vec(),
                    })
                } else {
                    Ok(HttpResponse {
                        status: 200,
                        headers: Vec::new(),
                        body: br#"{"namespaces":[["prod"]]}"#.to_vec(),
                    })
                }
            }),
        });
        let signer = Arc::new(MockSigner {
            renewals: AtomicUsize::new(0),
        });
        let sig_client = AsyncRestClient::new("https://s3tables.us-east-1.amazonaws.com", sig_http)
            .with_prefix("arn:aws:s3tables:us-east-1:123456789012:bucket/demo")
            .with_signer(Arc::clone(&signer) as Arc<dyn RequestSigner>);
        assert!(sig_client.is_s3_tables());
        assert_eq!(
            sig_client.list_namespaces().await.unwrap(),
            vec![vec!["prod"]]
        );
        assert_eq!(signer.renewals.load(Ordering::Relaxed), 1);

        // First-run friendly diagnostics for unauthenticated 401 and missing warehouse 404,
        // with zero credential echo.
        let diag_http = Arc::new(MockHttp {
            handler: Box::new(|_method, url, _headers, _body| {
                if url.contains("/v1/config") {
                    Ok(HttpResponse {
                        status: 404,
                        headers: Vec::new(),
                        body: br#"{"error":{"type":"NoSuchWarehouseException","message":"missing wh"}}"#
                            .to_vec(),
                    })
                } else {
                    Ok(HttpResponse {
                        status: 401,
                        headers: Vec::new(),
                        body: br#"{"error":{"type":"NotAuthorizedException","message":"bearer secret-tok rejected"}}"#
                            .to_vec(),
                    })
                }
            }),
        });
        let unauth = AsyncRestClient::new(
            "https://cat.example.com",
            Arc::clone(&diag_http) as Arc<dyn HttpIo>,
        );
        let wh_err = unauth.get_config().await.unwrap_err();
        assert!(wh_err.message().contains("warehouse ="));

        let bearer_secret = "my-top-secret-bearer-token-999";
        let authed = AsyncRestClient::new("https://cat.example.com", diag_http)
            .with_prefix("p")
            .with_auth(AsyncRestAuth::Bearer(bearer_secret.into()));
        let auth_err = authed
            .create_table::<serde_json::Value, BTreeMap<String, String>>(
                "ns",
                &CreateTableRequest::staging_probe("t", None),
            )
            .await
            .unwrap_err();
        assert_eq!(auth_err.kind(), CatalogStoreErrorKind::AuthRequired);
        assert!(auth_err.message().contains("GOOSE_TOKEN"));
        assert!(!auth_err.message().contains(bearer_secret));
        assert!(!auth_err.message().contains("secret-tok"));

        // Invalid RestTableIdentifier / endpoint rejected before network I/O.
        let bad_uri = AsyncRestClient::new(
            "https://cat.example.com?foo=bar",
            Arc::new(MockHttp {
                handler: Box::new(|_, _, _, _| unreachable!()),
            }),
        );
        assert_eq!(
            bad_uri.validate_endpoint().unwrap_err().kind(),
            CatalogStoreErrorKind::InvalidInput
        );
        let _ = RestTableIdentifier {
            namespace: vec!["ns".into()],
            name: "t".into(),
        };
    });
}
