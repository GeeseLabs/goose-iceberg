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

//! Runtime-agnostic async Apache Iceberg REST Catalog v1 client built over [`HttpIo`],
//! supporting static bearer tokens, token files, auto-refreshing OAuth2 `client_credentials`,
//! pluggable SigV4 signing with single-retry renewal, and first-run friendly diagnostics.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use goose_iceberg_spec::ViewMetadata;
use serde::Deserialize;
use uuid::Uuid;

use crate::CreateViewRequest;
use crate::ReplaceViewRequest;
use crate::async_io::Clock;
use crate::async_io::HttpIo;
use crate::async_io::HttpRequest;
use crate::async_io::RequestSigner;
use crate::async_io::SystemClock;
use crate::error::CatalogStoreError;
use crate::error::CatalogStoreErrorKind;
use crate::error::Result;
use crate::rest_protocol::CommitTableRequest;
use crate::rest_protocol::CommitTableResponse;
use crate::rest_protocol::CreateNamespaceRequest;
use crate::rest_protocol::CreateTableRequest;
use crate::rest_protocol::CreateViewPayload;
use crate::rest_protocol::DEFAULT_OAUTH_EXPIRY_SKEW;
use crate::rest_protocol::ListNamespacesResponse;
use crate::rest_protocol::ListTablesResponse;
use crate::rest_protocol::LoadTableResponse;
use crate::rest_protocol::OAuthClientCredentials;
use crate::rest_protocol::RenameTableRequest;
use crate::rest_protocol::RestAuthKind;
use crate::rest_protocol::RestCatalogConfig;
use crate::rest_protocol::RestHttpRequest;
use crate::rest_protocol::RestPage;
use crate::rest_protocol::RestRoutes;
use crate::rest_protocol::RestTableIdentifier;
use crate::rest_protocol::build_replace_view_commit;
use crate::rest_protocol::build_validated_view_draft;
use crate::rest_protocol::classify_publish_error;
use crate::rest_protocol::config_path;
use crate::rest_protocol::decode_json_response;
use crate::rest_protocol::decode_validated_view_response;
use crate::rest_protocol::format_rest_http_error;
use crate::rest_protocol::next_page_path;
use crate::rest_protocol::oauth_token_remediation_hint;
use crate::rest_protocol::parse_oauth_token_response;
use crate::rest_protocol::read_bearer_token_file;
use crate::rest_protocol::split_namespace_key;

/// Authentication strategy for [`AsyncRestClient`]. Secrets are never printed in `Debug`.
#[derive(Clone, Default)]
pub enum AsyncRestAuth {
    #[default]
    None,
    Bearer(String),
    BearerFile(PathBuf),
    OAuth2(OAuthClientCredentials),
    SigV4(Arc<dyn RequestSigner>),
}

impl AsyncRestAuth {
    /// Coarse authentication kind used for first-run remediation hints.
    pub fn kind(&self) -> RestAuthKind {
        match self {
            Self::None => RestAuthKind::None,
            Self::Bearer(_) => RestAuthKind::Bearer,
            Self::BearerFile(_) => RestAuthKind::BearerFile,
            Self::OAuth2(_) => RestAuthKind::OAuth2,
            Self::SigV4(_) => RestAuthKind::SigV4,
        }
    }
}

impl fmt::Debug for AsyncRestAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AsyncRestAuth([redacted])")
    }
}

/// View metadata returned by REST view endpoints paired with its metadata location token.
#[derive(Clone, Debug, PartialEq)]
pub struct AsyncLoadedView {
    pub metadata_location: String,
    pub metadata: ViewMetadata,
}

#[derive(Default)]
struct OAuthTokenState {
    bearer_token: Option<String>,
    expires_at_ms: Option<u64>,
}

impl OAuthTokenState {
    fn needs_refresh(&self, now_ms: u64) -> bool {
        match (&self.bearer_token, self.expires_at_ms) {
            (None, _) => true,
            (Some(_), Some(exp)) => now_ms >= exp,
            (Some(_), None) => false,
        }
    }
}

/// Runtime-agnostic async Apache Iceberg REST Catalog v1 client over [`HttpIo`].
#[derive(Clone)]
pub struct AsyncRestClient {
    base_url: String,
    http: Arc<dyn HttpIo>,
    clock: Arc<dyn Clock>,
    auth: Arc<AsyncRestAuth>,
    prefix: Option<String>,
    warehouse: Option<String>,
    discovered_prefix: Arc<Mutex<Option<String>>>,
    oauth_token: Arc<Mutex<OAuthTokenState>>,
}

impl fmt::Debug for AsyncRestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AsyncRestClient([redacted])")
    }
}

impl AsyncRestClient {
    /// Construct a new unauthenticated client for `base_url` using `http`.
    pub fn new(base_url: impl Into<String>, http: Arc<dyn HttpIo>) -> Self {
        let mut base = base_url.into();
        while base.ends_with('/') {
            base.pop();
        }
        Self {
            base_url: base,
            http,
            clock: Arc::new(SystemClock),
            auth: Arc::new(AsyncRestAuth::None),
            prefix: None,
            warehouse: None,
            discovered_prefix: Arc::new(Mutex::new(None)),
            oauth_token: Arc::new(Mutex::new(OAuthTokenState::default())),
        }
    }

    /// Replace the authentication strategy and clear cached tokens and discovered prefixes.
    pub fn with_auth(mut self, auth: AsyncRestAuth) -> Self {
        self.auth = Arc::new(auth);
        self.oauth_token = Arc::new(Mutex::new(OAuthTokenState::default()));
        self.discovered_prefix = Arc::new(Mutex::new(None));
        self
    }

    /// Authenticate with a static bearer token.
    pub fn with_bearer_token(self, token: impl Into<String>) -> Self {
        self.with_auth(AsyncRestAuth::Bearer(token.into()))
    }

    /// Authenticate with OAuth2 `client_credentials` auto-refresh.
    pub fn with_oauth_client_credentials(self, creds: OAuthClientCredentials) -> Self {
        self.with_auth(AsyncRestAuth::OAuth2(creds))
    }

    /// Authenticate with a custom [`RequestSigner`] (e.g. AWS SigV4).
    pub fn with_signer(self, signer: Arc<dyn RequestSigner>) -> Self {
        self.with_auth(AsyncRestAuth::SigV4(signer))
    }

    /// Configure an explicit catalog route prefix (skipping `/v1/config` discovery).
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Configure the warehouse query parameter sent to `/v1/config`.
    pub fn with_warehouse(mut self, warehouse: impl Into<String>) -> Self {
        self.warehouse = Some(warehouse.into());
        self.discovered_prefix = Arc::new(Mutex::new(None));
        self
    }

    /// Inject a custom [`Clock`] for deterministic OAuth2 token expiration tests.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Return the normalized catalog base URL without trailing slash.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Return `true` when signing for Amazon S3 Tables (`service == "s3tables"`).
    pub fn is_s3_tables(&self) -> bool {
        matches!(self.auth.as_ref(), AsyncRestAuth::SigV4(signer) if signer.service() == "s3tables")
    }

    /// Validate that the configured catalog base URL uses `http://` or `https://` and contains no
    /// query string or fragment.
    pub fn validate_endpoint(&self) -> Result<()> {
        if self.base_url.contains(['?', '#']) {
            return Err(CatalogStoreError::invalid_input(
                "Iceberg REST catalog URI must not contain a query or fragment",
            ));
        }
        let Some((scheme, rest)) = self.base_url.split_once("://") else {
            return Err(CatalogStoreError::invalid_input(
                "Iceberg REST catalog URI must include http:// or https:// scheme",
            ));
        };
        if !matches!(scheme, "http" | "https") || rest.is_empty() || rest.starts_with('/') {
            return Err(CatalogStoreError::invalid_input(
                "Iceberg REST catalog URI must have a valid http/https host",
            ));
        }
        Ok(())
    }

    async fn resolve_bearer_token(
        &self,
        failed_token: Option<&str>,
    ) -> Result<(Option<String>, bool)> {
        let creds = match self.auth.as_ref() {
            AsyncRestAuth::Bearer(token) => return Ok((Some(token.clone()), false)),
            AsyncRestAuth::BearerFile(path) => {
                return Ok((Some(read_bearer_token_file(path)?), false));
            }
            AsyncRestAuth::OAuth2(creds) => creds,
            AsyncRestAuth::None | AsyncRestAuth::SigV4(_) => return Ok((None, false)),
        };

        let now_ms = self.clock.now_ms();
        let needs_fetch = {
            let guard = self
                .oauth_token
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let force_refresh =
                failed_token.is_some() && guard.bearer_token.as_deref() == failed_token;
            if !force_refresh && !guard.needs_refresh(now_ms) {
                return Ok((guard.bearer_token.clone(), true));
            }
            true
        };

        if needs_fetch {
            let (endpoint, req) = creds.build_token_request(&self.base_url);
            let owned = req.headers(None);
            let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let resp = self
                .http
                .send(HttpRequest {
                    method: req.method,
                    url: &endpoint,
                    headers: &headers,
                    body: req.body.as_deref(),
                    idempotent: req.idempotent_read,
                })
                .await?;
            let parsed =
                parse_oauth_token_response(resp.status, &resp.body, DEFAULT_OAUTH_EXPIRY_SKEW)
                    .map_err(|err| {
                        CatalogStoreError::new(
                            err.kind(),
                            format!(
                                "{} {}",
                                err.message(),
                                oauth_token_remediation_hint(resp.status)
                            ),
                        )
                    })?;
            let expires_at_ms = parsed.effective_ttl.map(|ttl| {
                let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
                self.clock.now_ms().saturating_add(ttl_ms)
            });
            let token = parsed.access_token;
            let mut guard = self
                .oauth_token
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.bearer_token = Some(token.clone());
            guard.expires_at_ms = expires_at_ms;
            return Ok((Some(token), true));
        }

        unreachable!("needs_fetch is always true here")
    }

    async fn send(&self, request: RestHttpRequest) -> Result<Vec<u8>> {
        self.validate_endpoint()?;
        let url = RestRoutes::full_url(&self.base_url, &request.path);
        let (mut token, has_oauth) = self.resolve_bearer_token(None).await?;
        let signer = match self.auth.as_ref() {
            AsyncRestAuth::SigV4(s) => Some(s.as_ref()),
            _ => None,
        };

        for attempt in 0..2 {
            let owned = request.headers(token.as_deref());
            let mut headers: Vec<(&str, &str)> =
                owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let signature = match signer {
                Some(s) => {
                    s.sign(
                        request.method,
                        &url,
                        &headers,
                        request.body.as_deref().unwrap_or_default(),
                    )
                    .await?
                }
                None => Vec::new(),
            };
            headers.extend(signature.iter().map(|(k, v)| (k.as_str(), v.as_str())));

            let resp = self
                .http
                .send(HttpRequest {
                    method: request.method,
                    url: &url,
                    headers: &headers,
                    body: request.body.as_deref(),
                    idempotent: request.idempotent_read,
                })
                .await?;

            if resp.status == 401 && has_oauth && attempt == 0 {
                let (fresh, _) = self.resolve_bearer_token(token.as_deref()).await?;
                token = fresh;
                continue;
            }

            let rejected = signer.and_then(|s| s.classify_rejection(&resp));
            if let Some(s) = signer
                && let Some((_, kind)) = rejected
                && attempt == 0
                && s.renew(kind).await?
            {
                continue;
            }

            if !(200..300).contains(&resp.status) {
                let sigv4_ref = rejected
                    .as_ref()
                    .map(|(reason, kind)| (reason.as_str(), *kind));
                return Err(format_rest_http_error(
                    resp.status,
                    &request.path,
                    &resp.body,
                    self.auth.kind(),
                    self.warehouse.as_deref(),
                    sigv4_ref,
                ));
            }
            return Ok(resp.body);
        }

        Err(CatalogStoreError::auth_required(
            "Iceberg REST authentication failed after credential refresh",
        ))
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        access_delegation: bool,
    ) -> Result<T> {
        let body = self
            .send(RestHttpRequest::get(path, access_delegation))
            .await?;
        decode_json_response(&body)
    }

    async fn publish_with<T>(
        &self,
        request: RestHttpRequest,
        decode: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        // Acquire credentials before sending a non-retryable mutation.
        self.resolve_bearer_token(None).await?;
        if let AsyncRestAuth::SigV4(signer) = self.auth.as_ref() {
            signer.prepare().await?;
        }
        let result = self.send(request).await.and_then(|body| decode(&body));
        result.map_err(classify_publish_error)
    }

    async fn publish<T: for<'de> Deserialize<'de>>(&self, request: RestHttpRequest) -> Result<T> {
        self.publish_with(request, decode_json_response).await
    }

    /// Fetch `GET /v1/config` and cache the advertised route prefix when no explicit prefix is
    /// configured.
    pub async fn get_config(&self) -> Result<RestCatalogConfig> {
        let path = config_path(self.warehouse.as_deref());
        let config: RestCatalogConfig = self.get_json(&path, false).await?;
        if self.prefix.is_none() {
            *self
                .discovered_prefix
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(config.advertised_prefix());
        }
        Ok(config)
    }

    async fn routes(&self) -> Result<RestRoutes> {
        let prefix = if let Some(prefix) = &self.prefix {
            prefix.clone()
        } else {
            let cached = self
                .discovered_prefix
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(prefix) = cached {
                prefix
            } else {
                let path = config_path(self.warehouse.as_deref());
                let discovered = match self.get_json::<RestCatalogConfig>(&path, false).await {
                    Ok(config) => config.advertised_prefix(),
                    Err(err) if err.kind() == CatalogStoreErrorKind::NotFound => String::new(),
                    Err(err) => return Err(err),
                };
                *self
                    .discovered_prefix
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(discovered.clone());
                discovered
            }
        };
        let preserve_structured = matches!(self.auth.as_ref(), AsyncRestAuth::SigV4(_));
        Ok(RestRoutes::new(&prefix, preserve_structured))
    }

    async fn list_pages<T: for<'de> Deserialize<'de>, I>(
        &self,
        path: &str,
        items: impl Fn(T) -> Vec<I>,
    ) -> Result<Vec<I>> {
        let mut result = Vec::new();
        let mut seen = BTreeSet::new();
        let mut request = path.to_owned();
        loop {
            let page: RestPage<T> = self.get_json(&request, false).await?;
            result.extend(items(page.items));
            let Some(next) = next_page_path(path, &mut seen, page.next_page_token)? else {
                return Ok(result);
            };
            request = next;
        }
    }

    /// List top-level namespaces across all pages.
    pub async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let routes = self.routes().await?;
        self.list_pages(&routes.namespaces_path(), |page: ListNamespacesResponse| {
            page.namespaces
        })
        .await
    }

    /// List child namespaces directly beneath `parent`.
    pub async fn list_child_namespaces(&self, parent: &str) -> Result<Vec<Vec<String>>> {
        let routes = self.routes().await?;
        self.list_pages(
            &routes.child_namespaces_path(parent),
            |page: ListNamespacesResponse| page.namespaces,
        )
        .await
    }

    /// Create a namespace with optional properties.
    pub async fn create_namespace(
        &self,
        levels: &[String],
        properties: &BTreeMap<String, String>,
    ) -> Result<()> {
        let routes = self.routes().await?;
        let payload = CreateNamespaceRequest {
            namespace: levels.to_vec(),
            properties: properties.clone(),
        };
        self.send(RestHttpRequest::post_json(
            routes.namespaces_path(),
            &payload,
            false,
            false,
        )?)
        .await?;
        Ok(())
    }

    /// Drop an empty namespace.
    pub async fn drop_namespace(&self, namespace: &str) -> Result<()> {
        let routes = self.routes().await?;
        self.send(RestHttpRequest::delete(
            routes.namespace_path(namespace),
            false,
        ))
        .await?;
        Ok(())
    }

    /// List tables in `namespace` across all pages.
    pub async fn list_tables(&self, namespace: &str) -> Result<Vec<RestTableIdentifier>> {
        let routes = self.routes().await?;
        self.list_pages(
            &routes.tables_path(namespace),
            |page: ListTablesResponse| page.identifiers,
        )
        .await
    }

    /// Load table metadata and vended storage credentials (`X-Iceberg-Access-Delegation`).
    pub async fn load_table<G, C>(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<LoadTableResponse<G, C>>
    where
        LoadTableResponse<G, C>: for<'de> Deserialize<'de>,
    {
        let routes = self.routes().await?;
        self.get_json(&routes.table_path(namespace, table), true)
            .await
    }

    /// Create or stage a table. Non-staged creation classifies ambiguous failures as
    /// [`CatalogStoreErrorKind::CommitUnknown`].
    pub async fn create_table<G, C>(
        &self,
        namespace: &str,
        request: &CreateTableRequest,
    ) -> Result<LoadTableResponse<G, C>>
    where
        LoadTableResponse<G, C>: for<'de> Deserialize<'de>,
    {
        let routes = self.routes().await?;
        let http = RestHttpRequest::post_json(
            routes.tables_path(namespace),
            request,
            true,
            !request.stage_create,
        )?;
        if http.is_publication {
            self.publish(http).await
        } else {
            decode_json_response(&self.send(http).await?)
        }
    }

    /// Commit table metadata updates atomically, promoting ambiguous transport/5xx/decode failures
    /// to [`CatalogStoreErrorKind::CommitUnknown`].
    pub async fn commit_table(
        &self,
        namespace: &str,
        table: &str,
        request: &CommitTableRequest,
    ) -> Result<CommitTableResponse> {
        let routes = self.routes().await?;
        let levels: Vec<String> = split_namespace_key(namespace)
            .into_iter()
            .map(str::to_owned)
            .collect();
        let wire = CommitTableRequest {
            identifier: Some(RestTableIdentifier {
                namespace: levels,
                name: table.to_owned(),
            }),
            requirements: request.requirements.clone(),
            updates: request.updates.clone(),
        };
        let http =
            RestHttpRequest::post_json(routes.table_path(namespace, table), &wire, false, true)?;
        self.publish(http).await
    }

    /// Drop a table (`?purgeRequested={purge}`).
    pub async fn drop_table(&self, namespace: &str, table: &str, purge: bool) -> Result<()> {
        let routes = self.routes().await?;
        self.send(RestHttpRequest::delete(
            routes.drop_table_path(namespace, table, purge),
            false,
        ))
        .await?;
        Ok(())
    }

    /// Rename a table.
    pub async fn rename_table(
        &self,
        source: &RestTableIdentifier,
        destination: &RestTableIdentifier,
    ) -> Result<()> {
        let routes = self.routes().await?;
        let payload = RenameTableRequest {
            source: source.clone(),
            destination: destination.clone(),
        };
        self.send(RestHttpRequest::post_json(
            routes.rename_table_path(),
            &payload,
            false,
            false,
        )?)
        .await?;
        Ok(())
    }

    /// List views in `namespace` across all pages.
    pub async fn list_views(&self, namespace: &str) -> Result<Vec<RestTableIdentifier>> {
        let routes = self.routes().await?;
        self.list_pages(&routes.views_path(namespace), |page: ListTablesResponse| {
            page.identifiers
        })
        .await
    }

    /// Load a view and validate its metadata.
    pub async fn load_view(&self, namespace: &str, view: &str) -> Result<AsyncLoadedView> {
        let routes = self.routes().await?;
        let body = self
            .send(RestHttpRequest::get(
                routes.view_path(namespace, view),
                false,
            ))
            .await?;
        let (metadata_location, metadata) = decode_validated_view_response(&body)?;
        Ok(AsyncLoadedView {
            metadata_location,
            metadata,
        })
    }

    /// Create an Iceberg View v1 after local validation.
    pub async fn create_view(
        &self,
        namespace: &str,
        view: &str,
        request: CreateViewRequest,
    ) -> Result<AsyncLoadedView> {
        let routes = self.routes().await?;
        let draft =
            build_validated_view_draft(Uuid::new_v4().to_string(), &self.base_url, &request)?;
        let payload = CreateViewPayload {
            name: view,
            location: request.location.as_deref(),
            schema: &request.schema,
            view_version: draft.current_version()?,
            properties: &request.properties,
        };
        let http = RestHttpRequest::post_json(routes.views_path(namespace), &payload, false, true)?;
        let (metadata_location, metadata) = self
            .publish_with(http, decode_validated_view_response)
            .await?;
        Ok(AsyncLoadedView {
            metadata_location,
            metadata,
        })
    }

    /// Replace an existing Iceberg View v1 with `assert-view-uuid` and optional `expected_etag`.
    pub async fn replace_view(
        &self,
        namespace: &str,
        view: &str,
        request: ReplaceViewRequest,
    ) -> Result<AsyncLoadedView> {
        let current = self.load_view(namespace, view).await?;
        let levels: Vec<String> = split_namespace_key(namespace)
            .into_iter()
            .map(str::to_owned)
            .collect();
        let ident = RestTableIdentifier {
            namespace: levels,
            name: view.to_owned(),
        };
        let (_, payload) = build_replace_view_commit(
            &ident,
            &current.metadata,
            Some(&current.metadata_location),
            request,
        )?;
        let routes = self.routes().await?;
        let http =
            RestHttpRequest::post_json(routes.view_path(namespace, view), &payload, false, true)?;
        let (metadata_location, metadata) = self
            .publish_with(http, decode_validated_view_response)
            .await?;
        Ok(AsyncLoadedView {
            metadata_location,
            metadata,
        })
    }

    /// Drop an Iceberg View v1.
    pub async fn drop_view(&self, namespace: &str, view: &str) -> Result<()> {
        let routes = self.routes().await?;
        self.send(RestHttpRequest::delete(
            routes.view_path(namespace, view),
            false,
        ))
        .await?;
        Ok(())
    }
}
