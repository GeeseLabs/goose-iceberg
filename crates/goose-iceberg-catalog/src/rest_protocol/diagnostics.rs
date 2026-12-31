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

//! First-run friendly diagnostics and error formatting for Apache Iceberg REST catalogs.
//!
//! Never echoes credential material (tokens, secrets, signed headers, or query strings).

use std::io::Read;
use std::path::Path;

use serde_json::Value;

use crate::error::CatalogStoreError;
use crate::error::CatalogStoreErrorKind;
use crate::error::Result;
use crate::rest_protocol::diff::classify_rest_http_status;
use crate::rest_protocol::diff::extract_safe_iceberg_error_detail;

/// Authentication mode configured for an Iceberg REST catalog (used for tailored remediation
/// hints without carrying any secret values).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestAuthKind {
    None,
    Bearer,
    BearerFile,
    OAuth2,
    SigV4,
}

/// Classification of an AWS SigV4 HTTP rejection response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SigV4RejectionKind {
    /// Temporary or rotated AWS credentials expired and may succeed after renewal.
    ExpiredCredentials,
    /// Client/server clock skew rejected the signature; retrying with refreshed timestamp may
    /// succeed.
    ClockSkew,
    /// Definitive authorization denial; retrying will not succeed.
    Final,
}

/// Extract the plain alphanumeric Iceberg REST `{"error": {"type": "..."}}` exception name,
/// dropping empty, oversized (`> 128` bytes), or non-alphanumeric values.
pub fn extract_iceberg_error_type(body: &[u8]) -> Option<String> {
    let json = serde_json::from_slice::<Value>(body).ok()?;
    let name = json.get("error")?.get("type")?.as_str()?;
    (!name.is_empty() && name.len() <= 128 && name.bytes().all(|b| b.is_ascii_alphanumeric()))
        .then(|| name.to_owned())
}

/// First-run remediation hint for Iceberg REST OAuth2 token endpoint failures.
pub const fn oauth_token_remediation_hint(status: u16) -> &'static str {
    if matches!(status, 400 | 401 | 403) {
        "Hint: verify [auth.<name>] (`type = \"oauth2\"`) `token_url`, `client_id`, `client_secret`, `scope`, and `audience` in Goosefile.toml."
    } else {
        "Hint: verify `token_url` in [auth.<name>] (`type = \"oauth2\"`) and catalog `uri` under [catalogs.<name>] in Goosefile.toml."
    }
}

/// Single authoritative first-run remediation hint for Iceberg REST catalog HTTP errors.
///
/// Names exact configuration keys and environment variables and never echoes credential values.
pub fn rest_remediation_hint(
    status: u16,
    path: &str,
    auth: RestAuthKind,
    warehouse: Option<&str>,
    error_type: Option<&str>,
) -> Option<&'static str> {
    if matches!(status, 401 | 403)
        || matches!(
            error_type,
            Some("NotAuthorizedException" | "ForbiddenException")
        )
    {
        return Some(match auth {
            RestAuthKind::None => {
                "Hint: catalog rejected an unauthenticated request. Configure [auth.<name>] (`type = \"bearer\"` with `token`, `type = \"oauth2\"` with `client_id`/`client_secret`/`token_url`, or `type = \"aws_chain\"` with `sigv4_service`/`sigv4_region`) and set `auth = \"<name>\"` under [catalogs.<name>] in Goosefile.toml."
            }
            RestAuthKind::Bearer | RestAuthKind::BearerFile => {
                "Hint: verify the bearer credential in [auth.<name>] (`token` or `token_file`, for example via `{ env = \"GOOSE_TOKEN\" }`) and confirm it has access to this catalog and warehouse."
            }
            RestAuthKind::OAuth2 => {
                "Hint: verify [auth.<name>] (`type = \"oauth2\"`) `client_id`, `client_secret`, `token_url`, `scope`, and `audience` in Goosefile.toml, and confirm permissions on this warehouse."
            }
            RestAuthKind::SigV4 => {
                "Hint: verify AWS credentials (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION or IAM role) and [catalogs.<name>] `sigv4_region` / `sigv4_service` permissions."
            }
        });
    }
    let normalized_path = path.trim_start_matches('/');
    let is_config_endpoint =
        normalized_path == "v1/config" || normalized_path.starts_with("v1/config?");
    let is_warehouse_error = matches!(
        error_type,
        Some("NoSuchWarehouseException" | "NoSuchCatalogException")
    );
    if is_warehouse_error || (is_config_endpoint && matches!(status, 400 | 404)) {
        return Some(if warehouse.is_none() {
            "Hint: this Iceberg REST catalog may require a warehouse identifier; set `warehouse = \"<name-or-uri>\"` and verify `uri` under [catalogs.<name>] in Goosefile.toml."
        } else {
            "Hint: verify `warehouse`, `uri`, and optional `prefix` under [catalogs.<name>] in Goosefile.toml match a warehouse registered on the Iceberg REST server."
        });
    }
    None
}

/// Format a non-2xx Iceberg REST HTTP response into a structured [`CatalogStoreError`] with
/// first-run remediation hints and strict zero-secret-echo semantics.
///
/// Safe server error details are included ONLY when the request was unauthenticated
/// (`auth == RestAuthKind::None`), keeping authenticated error responses free of reflected tokens
/// or signed payloads.
pub fn format_rest_http_error(
    status: u16,
    path: &str,
    body: &[u8],
    auth: RestAuthKind,
    warehouse: Option<&str>,
    sigv4_rejection: Option<(&str, SigV4RejectionKind)>,
) -> CatalogStoreError {
    let kind = match status {
        _ if sigv4_rejection.is_some_and(|(_, r)| r != SigV4RejectionKind::Final) => {
            CatalogStoreErrorKind::AuthRequired
        }
        // Unsupported catalog operations are definite rejections.
        405 | 501 => CatalogStoreErrorKind::InvalidInput,
        other => classify_rest_http_status(other),
    };
    let mut message = format!("Iceberg REST returned HTTP {status}");
    if let Some((reason, _)) = sigv4_rejection {
        message.push_str(&format!(" ({reason})"));
    }
    if auth == RestAuthKind::None
        && let Some(detail) = extract_safe_iceberg_error_detail(body)
    {
        message.push_str(": ");
        message.push_str(&detail);
    }
    let error_type = extract_iceberg_error_type(body);
    if let Some(hint) = rest_remediation_hint(status, path, auth, warehouse, error_type.as_deref())
    {
        message.push(' ');
        message.push_str(hint);
    }
    CatalogStoreError::new(kind, message)
}

/// Read and validate a bounded (`<= 64 KiB`) bearer token file without ever echoing the file path
/// contents on error.
pub fn read_bearer_token_file(path: &Path) -> Result<String> {
    let file = std::fs::File::open(path).map_err(|_| {
        CatalogStoreError::auth_required(
            "Cannot open catalog token file; check `token_file` in [auth.<name>] (or GOOSE_TOKEN_FILE) and ensure the file is readable",
        )
    })?;
    let mut token = String::new();
    file.take((64 << 10) + 1)
        .read_to_string(&mut token)
        .map_err(|_| {
            CatalogStoreError::auth_required(
                "Cannot read catalog token file; check `token_file` in [auth.<name>] (or GOOSE_TOKEN_FILE)",
            )
        })?;
    if token.len() > 64 << 10 || token.trim().is_empty() {
        return Err(CatalogStoreError::auth_required(
            "Invalid catalog token file; check `token_file` in [auth.<name>] (or GOOSE_TOKEN_FILE) and ensure it contains a non-empty token",
        ));
    }
    Ok(token.trim().to_owned())
}
