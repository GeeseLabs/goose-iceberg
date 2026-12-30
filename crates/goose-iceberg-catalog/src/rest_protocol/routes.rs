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

//! Iceberg REST v1 URL routing, prefix discovery, percent-encoding, and pagination helpers.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::error::CatalogStoreError;
use crate::error::Result;
use crate::error::ensure;

/// Unit-separator byte (`0x1F`) joining multi-level namespace segments in Iceberg REST URLs.
pub const NAMESPACE_SEPARATOR: char = '\u{1f}';

/// Percent-encode every byte outside ASCII alphanumeric and `literal`.
pub fn encode_uri_with_literals(bytes: &[u8], literal: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut result = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || literal.contains(&byte) {
            result.push(byte as char);
        } else {
            result.push('%');
            result.push(HEX[(byte >> 4) as usize] as char);
            result.push(HEX[(byte & 15) as usize] as char);
        }
    }
    result
}

/// Percent-encode a single RFC 3986 unreserved URI segment (preserving `-`, `_`, `.`, `~`).
pub fn encode_uri_segment(segment: &str) -> String {
    encode_uri_with_literals(segment.as_bytes(), b"-_.~")
}

/// Encode a REST catalog prefix advertised by SigV4 services (such as AWS S3 Tables ARNs or
/// multi-segment AWS Glue prefixes), preserving `-_.~/:%` verbatim.
pub fn encode_sigv4_prefix(prefix: &str) -> String {
    encode_uri_with_literals(prefix.as_bytes(), b"-_.~/:%")
}

/// Validate that a raw namespace or table/view identifier segment is legal for Iceberg REST
/// routing (non-empty, not `.` or `..`, and contains no `\u{1f}` unit separator).
pub fn valid_rest_segment(segment: &str) -> bool {
    !matches!(segment, "" | "." | "..") && !segment.contains(NAMESPACE_SEPARATOR)
}

/// Join multi-level namespace segments with [`NAMESPACE_SEPARATOR`] (`\u{1f}`).
pub fn encode_namespace_key<S: AsRef<str>>(levels: &[S]) -> Result<String> {
    ensure!(!levels.is_empty(), "invalid REST namespace identifier");
    let mut parts = Vec::with_capacity(levels.len());
    for level in levels {
        let s = level.as_ref();
        ensure!(valid_rest_segment(s), "invalid REST namespace identifier");
        parts.push(s);
    }
    Ok(parts.join("\u{1f}"))
}

/// Split a `\u{1f}`-joined namespace key back into its hierarchy levels.
pub fn split_namespace_key(namespace: &str) -> Vec<&str> {
    namespace.split(NAMESPACE_SEPARATOR).collect()
}

/// Response payload of `GET /v1/config`.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestCatalogConfig {
    #[serde(default)]
    pub defaults: BTreeMap<String, String>,
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
}

impl fmt::Debug for RestCatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RestCatalogConfig([redacted])")
    }
}

impl RestCatalogConfig {
    /// Effective route prefix advertised by the catalog (`overrides["prefix"]` takes precedence
    /// over `defaults["prefix"]`).
    pub fn advertised_prefix(&self) -> String {
        self.overrides
            .get("prefix")
            .or_else(|| self.defaults.get("prefix"))
            .cloned()
            .unwrap_or_default()
    }
}

/// Build the relative `GET /v1/config` request path, appending `?warehouse=...` when provided.
pub fn config_path(warehouse: Option<&str>) -> String {
    match warehouse {
        Some(w) => format!("/v1/config?warehouse={}", encode_uri_segment(w)),
        None => "/v1/config".to_owned(),
    }
}

/// Pure URL path router for an Apache Iceberg REST v1 catalog prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestRoutes {
    root: String,
}

impl RestRoutes {
    /// Construct routes for a single-segment catalog `prefix` (percent-encoded as one URI segment,
    /// or `preserve_structured_prefix = true` for SigV4 S3 Tables / Glue prefixes, or
    /// `split_slash_segments = true` when callers supply slash-delimited raw segments).
    pub fn new(prefix: &str, preserve_structured_prefix: bool) -> Self {
        let root = if prefix.is_empty() {
            "/v1".to_owned()
        } else if preserve_structured_prefix {
            format!("/v1/{}", encode_sigv4_prefix(prefix))
        } else {
            format!("/v1/{}", encode_uri_segment(prefix))
        };
        Self { root }
    }

    /// Construct routes from a slash-delimited multi-segment prefix, validating each segment.
    pub fn from_slash_prefix(prefix: &str) -> Result<Self> {
        let mut root = "/v1".to_owned();
        for part in prefix
            .trim_matches('/')
            .split('/')
            .filter(|p| !p.is_empty())
        {
            ensure!(valid_rest_segment(part), "invalid prefix");
            root.push('/');
            root.push_str(&encode_uri_segment(part));
        }
        Ok(Self { root })
    }

    /// Relative root prefix (`/v1` or `/v1/{encoded_prefix}`).
    pub fn root(&self) -> &str {
        &self.root
    }

    /// Full URL against `base_url` (with trailing slashes stripped from `base_url`).
    pub fn full_url(base_url: &str, relative_path: &str) -> String {
        format!("{}{relative_path}", base_url.trim_end_matches('/'))
    }

    /// `GET` / `POST` `/v1/{prefix}/namespaces`.
    pub fn namespaces_path(&self) -> String {
        format!("{}/namespaces", self.root)
    }

    /// `GET /v1/{prefix}/namespaces?parent={parent}`.
    pub fn child_namespaces_path(&self, parent: &str) -> String {
        format!(
            "{}/namespaces?parent={}",
            self.root,
            encode_uri_segment(parent)
        )
    }

    /// `GET` / `DELETE` `/v1/{prefix}/namespaces/{namespace}`.
    pub fn namespace_path(&self, namespace: &str) -> String {
        format!("{}/namespaces/{}", self.root, encode_uri_segment(namespace))
    }

    /// `GET` / `POST` `/v1/{prefix}/namespaces/{namespace}/tables`.
    pub fn tables_path(&self, namespace: &str) -> String {
        format!("{}/tables", self.namespace_path(namespace))
    }

    /// `GET` / `POST` `/v1/{prefix}/namespaces/{namespace}/tables/{table}`.
    pub fn table_path(&self, namespace: &str, table: &str) -> String {
        format!(
            "{}/{}",
            self.tables_path(namespace),
            encode_uri_segment(table)
        )
    }

    /// `DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}?purgeRequested={purge}`.
    pub fn drop_table_path(&self, namespace: &str, table: &str, purge: bool) -> String {
        format!(
            "{}?purgeRequested={purge}",
            self.table_path(namespace, table)
        )
    }

    /// `POST /v1/{prefix}/tables/rename`.
    pub fn rename_table_path(&self) -> String {
        format!("{}/tables/rename", self.root)
    }

    /// `GET` / `POST` `/v1/{prefix}/namespaces/{namespace}/views`.
    pub fn views_path(&self, namespace: &str) -> String {
        format!("{}/views", self.namespace_path(namespace))
    }

    /// `GET` / `POST` / `DELETE` `/v1/{prefix}/namespaces/{namespace}/views/{view}`.
    pub fn view_path(&self, namespace: &str, view: &str) -> String {
        format!(
            "{}/{}",
            self.views_path(namespace),
            encode_uri_segment(view)
        )
    }
}

/// Compute the next paginated request path from `next_page_token`, failing closed with
/// [`CatalogStoreError::data_corruption`] if the server repeats an already-visited page token.
pub fn next_page_path(
    base_path: &str,
    seen_tokens: &mut BTreeSet<String>,
    next_page_token: Option<String>,
) -> Result<Option<String>> {
    let Some(token) = next_page_token.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let separator = if base_path.contains('?') { '&' } else { '?' };
    let path = format!(
        "{base_path}{separator}pageToken={}",
        encode_uri_segment(&token)
    );
    if !seen_tokens.insert(token) {
        return Err(CatalogStoreError::data_corruption(
            "Iceberg REST repeated a page token",
        ));
    }
    Ok(Some(path))
}

/// Derive the table root prefix from a metadata file location (`.../metadata/v1.metadata.json` ->
/// `...`) for scoping vended storage credentials.
pub fn derive_table_prefix(location: &str) -> Option<String> {
    let is_remote = location
        .split_once("://")
        .is_some_and(|(scheme, _)| !scheme.eq_ignore_ascii_case("file"));
    if is_remote {
        let trimmed = location.trim_end_matches('/');
        if let Some((parent, _file)) = trimmed.rsplit_once('/') {
            if let Some((table_root, last)) = parent.rsplit_once('/')
                && last == "metadata"
            {
                return Some(table_root.to_owned());
            }
            return Some(parent.to_owned());
        }
        return Some(trimmed.to_owned());
    }
    let trimmed = location.trim_end_matches(['/', '\\']);
    let (parent, _) = trimmed.rsplit_once(['/', '\\'])?;
    let (table_root, last) = parent.rsplit_once(['/', '\\'])?;
    (last == "metadata").then(|| table_root.to_owned())
}
