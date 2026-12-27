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

//! Single-source-of-truth `Goosefile.toml` workspace specification and client
//! `goose.toml` connection config shared across `GooseDB`, `GooseFlow`, and `Postberg`.
//!
//! Parsing and rendering never materialize credentials. Disk Goosefiles are strictly TOML
//! (`Goosefile.toml`, `*.toml`, or extensionless `Goosefile`); in-memory programmatic or
//! wire callers may pass TOML or a JSON object `{...}` to [`parse_embedded_or_wire`].
//!
//! ```
//! use goose_iceberg_workspace::CatalogSpec;
//! use goose_iceberg_workspace::WorkspaceFormat;
//! use goose_iceberg_workspace::parse_str;
//! use goose_iceberg_workspace::to_string;
//!
//! let spec = parse_str(
//!     r#"
//! version = 1
//!
//! [defaults]
//! catalog = "lake"
//! read_only = true
//!
//! [limits]
//! timeout = "30s"
//! max_scan = "2 GiB"
//!
//! [catalogs.lake]
//! type = "iceberg"
//! uri = "s3://warehouse/lake"
//! "#,
//!     WorkspaceFormat::Toml,
//! )?;
//! assert_eq!(spec.limits.timeout_ms, Some(30_000));
//! assert_eq!(spec.limits.max_scan_bytes, Some(2 << 30));
//! assert!(matches!(spec.catalogs["lake"], CatalogSpec::Iceberg { .. }));
//! let rendered = to_string(&spec, WorkspaceFormat::Toml)?;
//! assert_eq!(parse_str(&rendered, WorkspaceFormat::Toml)?, spec);
//! # Ok::<(), goose_iceberg_workspace::WorkspaceError>(())
//! ```

pub mod client_config;
pub mod codec;
pub mod composition;
pub mod diff;
pub mod error;
pub mod redact;
pub mod units;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

pub use self::client_config::ClientConfig;
pub use self::client_config::ClientConnection;
pub use self::client_config::ClientDefaultsSection;
pub use self::client_config::ClientSection;
pub use self::client_config::default_client_config_path;
pub use self::client_config::find_existing_client_config_path;
pub use self::client_config::load_default_client_config;
pub use self::client_config::non_empty_env;
pub use self::client_config::non_empty_env_with;
pub use self::client_config::resolve_connect_env;
pub use self::client_config::resolve_connect_env_with;
pub use self::codec::WorkspaceFormat;
pub use self::codec::parse_embedded_or_wire;
pub use self::codec::parse_str;
pub use self::codec::to_string;
pub use self::composition::ComposeOptions;
pub use self::composition::DISCOVERY_FILENAMES;
pub use self::composition::MAX_GOOSEFILE_BYTES;
pub use self::composition::MAX_INCLUDE_DEPTH;
pub use self::composition::ProfileOverlay;
pub use self::composition::ResourcePatch;
pub use self::composition::discover_in_dir;
pub use self::composition::discover_in_dir_with_check;
pub use self::composition::load_from_path;
pub use self::composition::load_from_path_with_reader;
pub use self::composition::load_with_hooks;
pub use self::composition::load_with_sources;
pub use self::composition::parse_embedded_with_base_dir;
pub use self::diff::Change;
pub use self::diff::ChangeKind;
pub use self::diff::WorkspaceDiff;
pub use self::diff::diff;
pub use self::error::ErrorKind;
pub use self::error::Result;
pub use self::error::WorkspaceError;
pub use self::redact::redact_uri;
pub use self::redact::redact_uri_in_text;
pub use self::units::ByteSizeParseError;
pub use self::units::DurationParseError;
pub use self::units::DurationSpec;
pub use self::units::parse_byte_size;

const MAX_SAMPLE_SCALE_FACTOR: f64 = 1_000.0;

/// Authoritative `Goosefile.toml` workspace specification (version 1).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceSpec {
    #[serde(
        default = "codec::default_version",
        deserialize_with = "codec::version"
    )]
    pub version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include: Vec<PathBuf>,
    #[serde(default)]
    pub defaults: WorkspaceDefaults,
    #[serde(default)]
    pub limits: WorkspaceLimits,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub auth: BTreeMap<String, AuthSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub catalogs: BTreeMap<String, CatalogSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, TableSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub views: BTreeMap<String, ViewSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<String, ProfileOverlay>,
    /// Auth block names referenced exclusively by inactive `[profiles.*]` overlays
    /// after `resolve_profile` completes; skipped during routine session compilation.
    #[serde(skip)]
    dormant_auth: BTreeSet<String>,
}

impl PartialEq for WorkspaceSpec {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.include == other.include
            && self.defaults == other.defaults
            && self.limits == other.limits
            && self.auth == other.auth
            && self.catalogs == other.catalogs
            && self.tables == other.tables
            && self.views == other.views
            && self.profiles == other.profiles
    }
}

impl Default for WorkspaceSpec {
    fn default() -> Self {
        Self {
            version: 1,
            include: Vec::new(),
            defaults: WorkspaceDefaults::default(),
            limits: WorkspaceLimits::default(),
            auth: BTreeMap::new(),
            catalogs: BTreeMap::new(),
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
            profiles: BTreeMap::new(),
            dormant_auth: BTreeSet::new(),
        }
    }
}

/// `[defaults]` section of `Goosefile.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkspaceDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
}

/// `[limits]` section of `Goosefile.toml` (and per-catalog / per-table overrides).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkspaceLimits {
    #[serde(
        rename = "timeout",
        deserialize_with = "codec::duration_ms",
        serialize_with = "codec::serialize_duration_ms",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout_ms: Option<u64>,
    #[serde(
        rename = "max_scan",
        deserialize_with = "codec::byte_size",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_scan_bytes: Option<u64>,
}

impl WorkspaceLimits {
    /// Validate that any configured limits are strictly positive.
    pub fn validate(&self) -> Result<()> {
        if self.timeout_ms == Some(0) || self.max_scan_bytes == Some(0) {
            return Err(WorkspaceError::invalid(
                "Workspace and source limits must be positive",
            ));
        }
        Ok(())
    }
}

/// Secret reference used inside `[auth.*]` blocks.
///
/// [`fmt::Debug`] always redacts [`SecretValue::Literal`] to `Literal(***)`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretValue {
    Env(String),
    File(PathBuf),
    Literal(String),
}

impl SecretValue {
    /// Returns `true` when resolving this secret reads host environment variables or files.
    pub const fn is_host_bound(&self) -> bool {
        matches!(self, Self::Env(_) | Self::File(_))
    }

    /// Resolve this secret value using `std::env` and `std::fs`.
    ///
    /// Trailing `\r` and `\n` line endings are trimmed from [`SecretValue::File`].
    pub fn resolve(&self, auth_name: &str) -> Result<String> {
        self.resolve_with(
            auth_name,
            |key| std::env::var(key).ok(),
            |path| {
                std::fs::read_to_string(path).map_err(|_| {
                    WorkspaceError::auth_required(format!(
                        "Cannot read workspace credential file '{}' for [auth.{auth_name}]",
                        path.display()
                    ))
                })
            },
        )
    }

    /// Resolve this secret value using caller-provided environment and file readers.
    pub fn resolve_with<E, F>(&self, auth_name: &str, lookup_env: E, read_file: F) -> Result<String>
    where
        E: FnOnce(&str) -> Option<String>,
        F: FnOnce(&Path) -> Result<String>,
    {
        match self {
            Self::Literal(value) => Ok(value.clone()),
            Self::Env(key) => lookup_env(key).ok_or_else(|| {
                WorkspaceError::auth_required(format!(
                    "Missing workspace environment variable '{key}' for [auth.{auth_name}]"
                ))
            }),
            Self::File(path) => read_file(path)
                .map(|value| value.trim_end_matches(['\r', '\n']).to_owned())
                .map_err(|_| {
                    WorkspaceError::auth_required(format!(
                        "Cannot read workspace credential file '{}' for [auth.{auth_name}]",
                        path.display()
                    ))
                }),
        }
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(key) => f.debug_tuple("Env").field(key).finish(),
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Literal(_) => f.write_str("Literal(***)"),
        }
    }
}

/// Authentication provider declaration under `[auth.<name>]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthSpec {
    S3 {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        internal: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        url_style: Option<String>,
        access_key_id: SecretValue,
        secret_access_key: SecretValue,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_token: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    AwsChain {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        internal: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    OidcSts {
        role_arn: String,
        region: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        sts_endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        role_session_name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_policy: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Gcs {
        #[serde(skip_serializing_if = "Option::is_none")]
        credential_file: Option<PathBuf>,
        #[serde(skip_serializing_if = "Option::is_none")]
        token: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Azure {
        account_name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sas_token: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        access_key: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Bearer {
        token: SecretValue,
    },
    #[serde(rename = "oauth2")]
    OAuth2 {
        token_url: String,
        client_id: SecretValue,
        client_secret: SecretValue,
        #[serde(skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Passthrough {
        #[serde(skip_serializing_if = "Option::is_none")]
        token_exchange_uri: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
}

impl AuthSpec {
    /// Canonical wire `type` tag for this auth provider.
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::S3 { .. } => "s3",
            Self::AwsChain { .. } => "aws_chain",
            Self::OidcSts { .. } => "oidc_sts",
            Self::Gcs { .. } => "gcs",
            Self::Azure { .. } => "azure",
            Self::Bearer { .. } => "bearer",
            Self::OAuth2 { .. } => "oauth2",
            Self::Passthrough { .. } => "passthrough",
        }
    }

    /// Returns the optional scope URI or OAuth scope attached to this auth block.
    pub fn scope(&self) -> Option<&str> {
        match self {
            Self::S3 { scope, .. }
            | Self::AwsChain { scope, .. }
            | Self::OidcSts { scope, .. }
            | Self::Gcs { scope, .. }
            | Self::Azure { scope, .. }
            | Self::OAuth2 { scope, .. }
            | Self::Passthrough { scope, .. } => scope.as_deref(),
            Self::Bearer { .. } => None,
        }
    }

    /// Returns `true` when this auth block declares a `scope`.
    pub fn has_scope(&self) -> bool {
        self.scope().is_some()
    }

    /// Returns `true` for AWS credential providers (`s3`, `aws_chain`, `oidc_sts`).
    pub const fn is_aws(&self) -> bool {
        matches!(
            self,
            Self::S3 { .. } | Self::AwsChain { .. } | Self::OidcSts { .. }
        )
    }

    /// Returns `true` when any field embeds a plaintext [`SecretValue::Literal`].
    pub fn contains_literal(&self) -> bool {
        self.secrets()
            .into_iter()
            .flatten()
            .any(|s| matches!(s, SecretValue::Literal(_)))
    }

    /// Returns `true` when this auth block reads host env vars, files, or ambient credentials.
    pub fn is_host_bound(&self) -> bool {
        match self {
            Self::S3 { internal: true, .. }
            | Self::AwsChain { .. }
            | Self::Gcs {
                credential_file: Some(_),
                ..
            } => true,
            _ => self
                .secrets()
                .into_iter()
                .flatten()
                .any(SecretValue::is_host_bound),
        }
    }

    /// Returns all [`SecretValue`] slots contained in this auth block.
    pub fn secrets(&self) -> [Option<&SecretValue>; 3] {
        match self {
            Self::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                ..
            } => [
                Some(access_key_id),
                Some(secret_access_key),
                session_token.as_ref(),
            ],
            Self::OAuth2 {
                client_id,
                client_secret,
                ..
            } => [Some(client_id), Some(client_secret), None],
            Self::Gcs { token, .. } => [token.as_ref(), None, None],
            Self::Azure {
                sas_token,
                access_key,
                ..
            } => [sas_token.as_ref(), access_key.as_ref(), None],
            Self::Bearer { token } => [Some(token), None, None],
            Self::AwsChain { .. } | Self::OidcSts { .. } | Self::Passthrough { .. } => [None; 3],
        }
    }
}

/// Built-in synthetic sample dataset identifier for `[catalogs.<name>] type = "sample"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SampleDataset {
    Tpch,
    Telemetry,
    Market,
}

impl SampleDataset {
    /// All supported sample datasets.
    pub const ALL: [Self; 3] = [Self::Tpch, Self::Telemetry, Self::Market];

    /// Canonical lowercase name of this sample dataset.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tpch => "tpch",
            Self::Telemetry => "telemetry",
            Self::Market => "market",
        }
    }
}

impl fmt::Display for SampleDataset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SampleDataset {
    type Err = WorkspaceError;

    fn from_str(dataset: &str) -> std::result::Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|candidate| dataset.eq_ignore_ascii_case(candidate.as_str()))
            .ok_or_else(|| WorkspaceError::invalid("Unknown sample dataset"))
    }
}

fn read_only_default() -> bool {
    true
}

fn hive_partitioning_default() -> bool {
    true
}

/// Catalog declaration under `[catalogs.<name>]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum CatalogSpec {
    IcebergRest {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        warehouse: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        /// AWS region that signs requests. Defaults to the region in the endpoint's host name,
        /// then to the region of `auth`.
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_region: Option<String>,
        /// AWS service that signs requests, such as `s3tables` or `glue`. Defaults to the
        /// service in the endpoint's host name, then to `execute-api`.
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_service: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    #[serde(alias = "cas", alias = "iceberg-s3", alias = "iceberg_s3")]
    Iceberg {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Directory {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Sample {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        dataset: SampleDataset,
        #[serde(skip_serializing_if = "Option::is_none")]
        sf: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seed: Option<u64>,
    },
    Remote {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        endpoint: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
    },
}

impl CatalogSpec {
    /// Canonical wire `type` tag for this catalog.
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::IcebergRest { .. } => "iceberg_rest",
            Self::Iceberg { .. } => "iceberg",
            Self::Directory { .. } => "directory",
            Self::Sample { .. } => "sample",
            Self::Remote { .. } => "remote",
        }
    }

    /// Returns `true` when writes to this catalog are disallowed.
    pub const fn is_read_only(&self) -> bool {
        match self {
            Self::IcebergRest { read_only, .. }
            | Self::Iceberg { read_only, .. }
            | Self::Directory { read_only, .. }
            | Self::Remote { read_only, .. } => *read_only,
            Self::Sample { .. } => true,
        }
    }

    /// Returns the referenced `[auth.<name>]` block, filtering out the sentinel `"none"`.
    pub fn auth(&self) -> Option<&str> {
        match self {
            Self::IcebergRest { auth, .. }
            | Self::Iceberg { auth, .. }
            | Self::Directory { auth, .. }
            | Self::Remote { auth, .. } => auth.as_deref().filter(|name| *name != "none"),
            Self::Sample { .. } => None,
        }
    }

    /// Returns the catalog warehouse/directory/REST URI when applicable.
    pub fn uri(&self) -> Option<&str> {
        match self {
            Self::IcebergRest { uri, .. }
            | Self::Iceberg { uri, .. }
            | Self::Directory { uri, .. } => Some(uri.as_str()),
            Self::Sample { .. } | Self::Remote { .. } => None,
        }
    }

    /// Returns `(endpoint_without_trailing_slash, auth)` for [`CatalogSpec::Remote`].
    pub fn remote_target(&self) -> Option<(&str, Option<&str>)> {
        match self {
            Self::Remote { endpoint, auth, .. } => Some((
                endpoint.trim_end_matches('/'),
                auth.as_deref().filter(|name| *name != "none"),
            )),
            _ => None,
        }
    }
}

/// Either a single value or a list of values (used for `[tables.<name>].uri`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}

impl<T> AsRef<[T]> for OneOrMany<T> {
    fn as_ref(&self) -> &[T] {
        match self {
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(items) => items,
        }
    }
}

/// External table declaration under `[tables.<name>]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSpec {
    pub uri: OneOrMany<String>,
    #[serde(default, deserialize_with = "codec::table_format")]
    pub format: TableFormatSpec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    #[serde(default = "read_only_default")]
    pub read_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<WorkspaceLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl TableSpec {
    /// Returns the referenced `[auth.<name>]` block, filtering out the sentinel `"none"`.
    pub fn auth(&self) -> Option<&str> {
        self.auth.as_deref().filter(|name| *name != "none")
    }
}

/// Table format declaration for `[tables.<name>].format`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum TableFormatSpec {
    #[default]
    Auto,
    Parquet {
        #[serde(default = "hive_partitioning_default")]
        hive_partitioning: bool,
    },
    Csv {
        #[serde(skip_serializing_if = "Option::is_none")]
        delimiter: Option<char>,
        #[serde(skip_serializing_if = "Option::is_none")]
        header: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    },
    Tsv {
        #[serde(skip_serializing_if = "Option::is_none")]
        header: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    },
    Jsonl {
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    },
    Avro,
    Iceberg {
        #[serde(skip_serializing_if = "Option::is_none")]
        snapshot_id: Option<i64>,
    },
    Goose,
    Plugin {
        driver: String,
        #[serde(default)]
        options: BTreeMap<String, Value>,
    },
}

/// Inline session view declaration under `[views.<name>]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewSpec {
    pub sql: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Client-side projection forwarded to a remote coordinator.
/// Host credentials, local mounts, and unrelated catalogs are never forwarded.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteRoute {
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    pub workspace: WorkspaceSpec,
}

fn redact_auth_literals(section: &mut Value) {
    if let Some(entries) = section.get_mut("auth").and_then(Value::as_object_mut) {
        for fields in entries.values_mut().filter_map(Value::as_object_mut) {
            for literal in fields.values_mut().filter_map(|v| v.get_mut("literal")) {
                *literal = Value::String("***".into());
            }
        }
    }
}

impl WorkspaceSpec {
    /// Parse an in-memory TOML or JSON object `{...}` Goosefile payload.
    pub fn parse(text: &str) -> Result<Self> {
        parse_embedded_or_wire(text)
    }

    /// Return a copy with every [`SecretValue::Literal`] replaced by `"***"`,
    /// including credentials declared inside `[profiles.*]`.
    pub fn redacted(&self) -> Self {
        let mut value = json!(self);
        redact_auth_literals(&mut value);
        if let Some(profiles) = value.get_mut("profiles").and_then(Value::as_object_mut) {
            for profile in profiles.values_mut() {
                redact_auth_literals(profile);
            }
        }
        let mut out: Self =
            serde_json::from_value(value).expect("redaction preserves workspace shape");
        out.dormant_auth = self.dormant_auth.clone();
        out
    }

    /// Auth block names referenced exclusively by inactive `[profiles.*]` overlays
    /// after [`WorkspaceSpec::resolve_profile`].
    pub fn dormant_auth(&self) -> &BTreeSet<String> {
        &self.dormant_auth
    }

    pub(crate) fn set_dormant_auth(&mut self, dormant: BTreeSet<String>) {
        self.dormant_auth = dormant;
    }

    /// Returns `true` when `[auth.<name>]` should be materialized for this resolved workspace.
    ///
    /// Auth blocks reserved exclusively for inactive `[profiles.*]` overlays stay dormant
    /// so local execution does not require unselected profile credentials, while explicitly
    /// referenced, scoped, and ambient auth blocks remain active.
    pub fn is_auth_active(&self, name: &str, auth: &AuthSpec) -> bool {
        auth.has_scope()
            || self.catalogs.values().any(|c| c.auth() == Some(name))
            || self.tables.values().any(|t| t.auth() == Some(name))
            || !self.dormant_auth.contains(name)
    }

    /// Downgrade all catalogs, tables, and defaults to `read_only = true` for untrusted
    /// auto-discovered workspaces.
    pub fn downgrade_untrusted_writes(&mut self) {
        self.defaults.read_only = Some(true);
        for catalog in self.catalogs.values_mut() {
            match catalog {
                CatalogSpec::Iceberg { read_only, .. }
                | CatalogSpec::Directory { read_only, .. }
                | CatalogSpec::IcebergRest { read_only, .. }
                | CatalogSpec::Remote { read_only, .. } => {
                    *read_only = true;
                }
                CatalogSpec::Sample { .. } => {}
            }
        }
        for table in self.tables.values_mut() {
            table.read_only = true;
        }
    }

    /// Project the safe client-side subset of this workspace forwarded to a remote coordinator.
    pub fn remote_route(&self, endpoint: &str, auth: Option<&str>) -> RemoteRoute {
        let endpoint = endpoint.trim_end_matches('/');
        let auth = auth.filter(|name| *name != "none");
        let mut workspace = WorkspaceSpec {
            limits: self.limits.clone(),
            ..WorkspaceSpec::default()
        };
        if let Some(db) = &self.defaults.catalog
            && self
                .catalogs
                .get(db.split('.').next().unwrap_or_default())
                .and_then(CatalogSpec::remote_target)
                == Some((endpoint, auth))
        {
            workspace.defaults.catalog = Some(db.clone());
        }
        workspace.defaults.read_only = self.defaults.read_only;
        RemoteRoute {
            endpoint: endpoint.to_owned(),
            auth: auth.map(str::to_owned),
            workspace,
        }
    }

    /// Machine-readable placement JSON matching GooseDB `EXPLAIN PLACEMENT`.
    pub fn placement_json(route: Option<&RemoteRoute>) -> String {
        route.map_or_else(
            || r#"{"endpoint":null}"#.to_owned(),
            |r| serde_json::to_string(r).expect("route fields are JSON values"),
        )
    }

    /// Validate pure structural invariants of a composed workspace without touching
    /// the filesystem, environment variables, or network.
    pub fn validate_structure(&self) -> Result<()> {
        if self.version != 1 {
            return Err(WorkspaceError::invalid("Expected Goosefile version 1"));
        }
        if !self.include.is_empty() {
            return Err(WorkspaceError::invalid(
                "Resolve Goosefile includes with load_from_path before validation",
            ));
        }
        if self
            .auth
            .keys()
            .chain(self.catalogs.keys())
            .chain(self.tables.keys())
            .chain(self.views.keys())
            .chain(self.profiles.keys())
            .chain(&self.defaults.catalog)
            .any(|name| name.trim().is_empty())
        {
            return Err(WorkspaceError::invalid("Empty workspace name"));
        }
        let mut relations = BTreeSet::new();
        for name in self.tables.keys().chain(self.views.keys()) {
            if !relations.insert(name.to_ascii_lowercase()) {
                return Err(WorkspaceError::invalid(format!(
                    "Invalid or conflicting workspace relation '{name}'. Tables and views must have distinct names"
                )));
            }
        }
        self.limits.validate()?;
        for auth in self.auth.values() {
            for secret in auth.secrets().into_iter().flatten() {
                match secret {
                    SecretValue::Env(key) if key.trim().is_empty() => {
                        return Err(WorkspaceError::invalid("Empty environment variable name"));
                    }
                    SecretValue::File(path) if path.as_os_str().is_empty() => {
                        return Err(WorkspaceError::invalid("Empty secret file path"));
                    }
                    _ => {}
                }
            }
        }
        let check_auth_ref = |auth: Option<&str>| -> Result<()> {
            if let Some(name) = auth
                && !self.auth.contains_key(name)
            {
                return Err(WorkspaceError::invalid(format!(
                    "Undefined auth reference '{name}'"
                )));
            }
            Ok(())
        };
        for (name, catalog) in &self.catalogs {
            match catalog {
                CatalogSpec::Sample { sf, .. } => {
                    if let Some(sf) = sf
                        && !(0.0..=MAX_SAMPLE_SCALE_FACTOR).contains(sf)
                    {
                        return Err(WorkspaceError::invalid(
                            "Sample scale factor must be finite and between 0 and 1000",
                        ));
                    }
                }
                CatalogSpec::Remote { endpoint, .. } => {
                    if endpoint.trim().is_empty() {
                        return Err(WorkspaceError::invalid("Empty remote catalog endpoint"));
                    }
                    let auth_name = catalog.auth();
                    check_auth_ref(auth_name)?;
                    if let Some(auth_name) = auth_name
                        && let Some(auth_spec) = self.auth.get(auth_name)
                        && !matches!(auth_spec, AuthSpec::Bearer { .. } | AuthSpec::OAuth2 { .. })
                    {
                        return Err(WorkspaceError::invalid(format!(
                            "Remote catalog auth '{auth_name}' must use type 'bearer' or 'oauth2'"
                        )));
                    }
                }
                CatalogSpec::IcebergRest {
                    uri,
                    sigv4_region,
                    sigv4_service,
                    limits,
                    ..
                } => {
                    if uri.trim().is_empty() {
                        return Err(WorkspaceError::invalid("Empty resource URI"));
                    }
                    let auth_name = catalog.auth();
                    check_auth_ref(auth_name)?;
                    let has_sigv4 = sigv4_region.as_deref().is_some_and(|s| !s.is_empty())
                        || sigv4_service.as_deref().is_some_and(|s| !s.is_empty());
                    if sigv4_region.as_deref().is_some_and(|s| s.trim().is_empty())
                        || sigv4_service
                            .as_deref()
                            .is_some_and(|s| s.trim().is_empty())
                    {
                        return Err(WorkspaceError::invalid(format!(
                            "SigV4 region and service on catalog '{name}' cannot be empty"
                        )));
                    }
                    let identity = auth_name.and_then(|key| self.auth.get(key));
                    if has_sigv4 && !identity.is_some_and(AuthSpec::is_aws) {
                        return Err(WorkspaceError::invalid(format!(
                            "SigV4 signing of catalog '{name}' requires auth of type 's3', 'aws_chain' or 'oidc_sts'"
                        )));
                    }
                    if let Some(limits) = limits {
                        limits.validate()?;
                    }
                }
                CatalogSpec::Iceberg { uri, limits, .. }
                | CatalogSpec::Directory { uri, limits, .. } => {
                    if uri.trim().is_empty() {
                        return Err(WorkspaceError::invalid("Empty resource URI"));
                    }
                    check_auth_ref(catalog.auth())?;
                    if let Some(limits) = limits {
                        limits.validate()?;
                    }
                }
            }
        }
        for table in self.tables.values() {
            if let TableFormatSpec::Plugin { driver, .. } = &table.format
                && driver.trim().is_empty()
            {
                return Err(WorkspaceError::invalid("Empty plugin driver name"));
            }
            check_auth_ref(table.auth())?;
            if let Some(limits) = &table.limits {
                limits.validate()?;
            }
            if table.uri.as_ref().is_empty() {
                return Err(WorkspaceError::invalid("Empty table URI list"));
            }
            for uri in table.uri.as_ref() {
                if uri.trim().is_empty() {
                    return Err(WorkspaceError::invalid("Empty resource URI"));
                }
            }
        }
        Ok(())
    }
}
