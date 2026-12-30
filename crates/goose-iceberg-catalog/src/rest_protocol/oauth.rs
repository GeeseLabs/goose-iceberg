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

//! Transport-agnostic OAuth2 `client_credentials` token request & response codecs for Iceberg REST.

use std::fmt;
use std::time::Duration;

use serde::Deserialize;

use super::payloads::RestHttpRequest;
use super::routes::encode_uri_segment;
use crate::error::CatalogStoreError;
use crate::error::CatalogStoreErrorKind;
use crate::error::Result;

/// Default refresh safety margin subtracted from an OAuth2 token's `expires_in` TTL.
pub const DEFAULT_OAUTH_EXPIRY_SKEW: Duration = Duration::from_secs(30);

/// Maximum accepted OAuth2 token lifetime (`365 days`) to prevent `Duration` overflow.
pub const MAX_OAUTH_TTL_SECS: u64 = 365 * 24 * 3600;

/// OAuth2 `client_credentials` configuration for Iceberg REST token acquisition and refresh.
#[derive(Clone, PartialEq, Eq)]
pub struct OAuthClientCredentials {
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
    pub token_endpoint: Option<String>,
    pub audience: Option<String>,
}

impl fmt::Debug for OAuthClientCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OAuthClientCredentials([redacted])")
    }
}

impl OAuthClientCredentials {
    /// Resolve the OAuth2 token URL, defaulting to `{base_url}/v1/oauth/tokens`.
    pub fn resolved_endpoint(&self, base_url: &str) -> String {
        self.token_endpoint
            .clone()
            .unwrap_or_else(|| format!("{}/v1/oauth/tokens", base_url.trim_end_matches('/')))
    }

    /// Encode the `application/x-www-form-urlencoded` body for `grant_type=client_credentials`.
    pub fn encode_form_body(&self) -> String {
        let mut form = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}",
            encode_uri_segment(&self.client_id),
            encode_uri_segment(&self.client_secret)
        );
        if let Some(ref audience) = self.audience {
            form.push_str("&audience=");
            form.push_str(&encode_uri_segment(audience));
        }
        if let Some(ref scope) = self.scope {
            form.push_str("&scope=");
            form.push_str(&encode_uri_segment(scope));
        }
        form
    }

    /// Build a transport-agnostic `(endpoint_url, RestHttpRequest)` for acquiring an OAuth2 token.
    pub fn build_token_request(&self, base_url: &str) -> (String, RestHttpRequest) {
        let endpoint = self.resolved_endpoint(base_url);
        let form = self.encode_form_body().into_bytes();
        let request = RestHttpRequest {
            method: "POST",
            path: endpoint.clone(),
            body: Some(form),
            content_type: Some("application/x-www-form-urlencoded"),
            access_delegation: false,
            idempotent_read: true,
            is_publication: false,
        };
        (endpoint, request)
    }
}

/// Raw JSON response from an Iceberg REST OAuth2 token endpoint.
#[derive(Clone, Deserialize)]
pub struct OAuthTokenResponse {
    pub access_token: String,
    #[serde(default)]
    pub token_type: Option<String>,
    #[serde(default)]
    pub expires_in: Option<u64>,
}

impl fmt::Debug for OAuthTokenResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OAuthTokenResponse([redacted])")
    }
}

/// Validated OAuth2 bearer token paired with its skew-adjusted effective TTL.
#[derive(Clone, PartialEq, Eq)]
pub struct ParsedOAuthToken {
    pub access_token: String,
    pub effective_ttl: Option<Duration>,
}

impl fmt::Debug for ParsedOAuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ParsedOAuthToken([redacted])")
    }
}

/// Classify and parse an HTTP response from an Iceberg REST OAuth2 token endpoint.
///
/// Maps HTTP `400 | 401 | 403` and malformed JSON responses to
/// [`CatalogStoreErrorKind::AuthRequired`] and other non-2xx statuses to
/// [`CatalogStoreErrorKind::Transport`].
pub fn parse_oauth_token_response(
    status: u16,
    body: &[u8],
    expiry_skew: Duration,
) -> Result<ParsedOAuthToken> {
    if !(200..300).contains(&status) {
        let kind = match status {
            400 | 401 | 403 => CatalogStoreErrorKind::AuthRequired,
            408 | 504 => CatalogStoreErrorKind::Timeout,
            429 => CatalogStoreErrorKind::QuotaExceeded,
            _ => CatalogStoreErrorKind::Transport,
        };
        return Err(CatalogStoreError::new(
            kind,
            format!("Iceberg REST OAuth2 token request returned HTTP {status}"),
        ));
    }
    let parsed: OAuthTokenResponse = serde_json::from_slice(body).map_err(|_| {
        CatalogStoreError::auth_required("Invalid Iceberg REST OAuth2 token response")
    })?;
    if parsed.access_token.trim().is_empty() {
        return Err(CatalogStoreError::auth_required(
            "Invalid Iceberg REST OAuth2 token response",
        ));
    }
    let effective_ttl = parsed.expires_in.map(|secs| {
        let ttl = Duration::from_secs(secs.min(MAX_OAUTH_TTL_SECS));
        ttl.saturating_sub(expiry_skew)
    });
    Ok(ParsedOAuthToken {
        access_token: parsed.access_token,
        effective_ttl,
    })
}
