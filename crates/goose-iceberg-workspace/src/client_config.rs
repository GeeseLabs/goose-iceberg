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

//! Shared client connection configuration (`~/.config/goose/goose.toml` with
//! `~/.config/goose/config.toml` fallback) and environment variable helpers.
//!
//! Server-only sections (`[execution]`, `[server]`, `[auth]`, and legacy
//! `[repl]`, `[output]`, `[cache]`, `[pool]`, `[access]`) are ignored cleanly
//! so `goose`, `gooseflow`, and `postberg` can share one user `goose.toml`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use crate::codec::parse_checked_toml;
use crate::composition::MAX_GOOSEFILE_BYTES;
use crate::composition::read_file_limited;
use crate::error::Result;
use crate::error::WorkspaceError;
use crate::redact::redact_uri;

/// Primary environment variable selecting a coordinator URL, `flock://`, or named connection.
pub const ENV_GOOSE_CONNECT: &str = "GOOSE_CONNECT";

/// Legacy environment variable for specifying a coordinator HTTP(S) endpoint.
pub const ENV_GOOSE_ENDPOINT: &str = "GOOSE_ENDPOINT";

/// Legacy environment variable for selecting a named connection.
pub const ENV_GOOSE_CONNECTION: &str = "GOOSE_CONNECTION";

/// Environment variable selecting a `Goosefile.toml` `[profiles.<name>]` overlay.
pub const ENV_GOOSE_PROFILE: &str = "GOOSE_PROFILE";

/// Environment variable pointing to a `Goosefile.toml` path or URI.
pub const ENV_GOOSE_WORKSPACE: &str = "GOOSE_WORKSPACE";

/// Environment variable pointing directly to a `goose.toml` / `config.toml` file.
pub const ENV_GOOSE_CONFIG: &str = "GOOSE_CONFIG";

/// Environment variable supplying an inline bearer token.
pub const ENV_GOOSE_TOKEN: &str = "GOOSE_TOKEN";

/// Environment variable pointing to a bearer token file.
pub const ENV_GOOSE_TOKEN_FILE: &str = "GOOSE_TOKEN_FILE";

/// Primary user config filename under `~/.config/goose/`.
pub const GOOSE_CONFIG_FILENAME: &str = "goose.toml";

/// Legacy fallback user config filename under `~/.config/goose/`.
pub const LEGACY_CONFIG_FILENAME: &str = "config.toml";

/// Read environment variable `key`, returning `None` if unset, non-UTF-8, empty,
/// or whitespace-only.
///
/// Ensures empty container env entries such as `GOOSE_PROFILE=""` or
/// `GOOSE_WORKSPACE=""` are treated as unset rather than crashing profile or
/// workspace resolution.
pub fn non_empty_env(key: &str) -> Option<String> {
    non_empty_env_with(key, |k| std::env::var(k).ok())
}

/// Pure testable variant of [`non_empty_env`] accepting an injected lookup closure.
pub fn non_empty_env_with(key: &str, lookup: impl Fn(&str) -> Option<String>) -> Option<String> {
    lookup(key).filter(|value| !value.trim().is_empty())
}

/// Resolve the client connection target from environment variables, checking
/// `GOOSE_CONNECT` first and falling back to legacy `GOOSE_ENDPOINT`.
pub fn resolve_connect_env() -> Option<String> {
    resolve_connect_env_with(|k| std::env::var(k).ok())
}

/// Pure testable variant of [`resolve_connect_env`] accepting an injected lookup closure.
pub fn resolve_connect_env_with(lookup: impl Fn(&str) -> Option<String>) -> Option<String> {
    non_empty_env_with(ENV_GOOSE_CONNECT, &lookup)
        .or_else(|| non_empty_env_with(ENV_GOOSE_ENDPOINT, &lookup))
}

/// `[client]` section extracted from `goose.toml` (or legacy `config.toml`).
///
/// Unknown UI/REPL keys (`format`, `ascii`, `timing`, `max_rows`, etc.) are ignored
/// so any client tool can read the same `goose.toml` as `goose`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientSection {
    /// Default connection target (`http(s)://...`, `flock://...`, or named `[connection.<name>]`).
    /// Accepts legacy alias `connection`.
    #[serde(alias = "connection", skip_serializing_if = "Option::is_none")]
    pub connect: Option<String>,
    /// Optional default workspace path or URI.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    /// Optional default catalog name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
}

/// Legacy `[defaults]` section (`connection` / `connect`) supported for backward
/// compatibility with pre-`goose.toml` client configs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientDefaultsSection {
    #[serde(alias = "connection", skip_serializing_if = "Option::is_none")]
    pub connect: Option<String>,
}

/// Named coordinator connection declared under `[connection.<name>]`
/// (or legacy `[connections.<name>]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConnection {
    /// Base HTTP(S) URL of the coordinator (`endpoint`, accepting legacy alias `url`).
    #[serde(alias = "url")]
    pub endpoint: String,
    /// Optional path to a bearer token file (anchored relative to the config file's directory).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
    /// Optional environment variable holding the bearer token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// Optional inline bearer token (redacted in `Debug`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_token: Option<String>,
    /// Optional client request timeout in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl fmt::Debug for ClientConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConnection")
            .field("endpoint", &redact_uri(&self.endpoint))
            .field("token_file", &self.token_file)
            .field("token_env", &self.token_env)
            .field("bearer_token", &self.bearer_token.as_ref().map(|_| "***"))
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// Client connection subset of `~/.config/goose/goose.toml` (or legacy `config.toml`).
///
/// Server-only sections (`[execution]`, `[server]`, `[auth]`, etc.) are silently ignored.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientConfig {
    /// `[client]` settings (primary `goose.toml` section).
    pub client: ClientSection,
    /// Legacy `[defaults]` settings (`connection` fallback).
    pub defaults: ClientDefaultsSection,
    /// Named connections under `[connection.<name>]` (primary `goose.toml` table).
    pub connection: BTreeMap<String, ClientConnection>,
    /// Legacy plural named connections under `[connections.<name>]`.
    pub connections: BTreeMap<String, ClientConnection>,
}

impl ClientConfig {
    /// Parse a `goose.toml` (or legacy `config.toml`) document, rejecting duplicate
    /// keys and invalid connection entries while ignoring server-only sections.
    pub fn parse_str(src: &str) -> Result<Self> {
        Self::parse_with_path(src, None)
    }

    fn parse_with_path(src: &str, path: Option<&Path>) -> Result<Self> {
        let value = parse_checked_toml(src, path)?;
        let spec: Self = serde_json::from_value(value).map_err(|err| {
            let file_ctx = path
                .map(|p| format!(" in '{}'", p.display()))
                .unwrap_or_default();
            let raw = err.to_string();
            let reason = if raw.starts_with("unknown field")
                || raw.starts_with("missing field")
                || raw.starts_with("duplicate field")
            {
                raw.as_str()
            } else {
                "invalid field type or structure"
            };
            WorkspaceError::invalid(format!("Invalid client config{file_ctx}: {reason}"))
        })?;
        spec.validate()?;
        Ok(spec)
    }

    /// Load a `goose.toml` / `config.toml` file from disk via `std::fs`, anchoring
    /// relative `token_file` paths against the config file's parent directory.
    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self> {
        Self::load_from_path_with_reader(path, read_file_limited)
    }

    /// Load a `goose.toml` / `config.toml` file using a custom `read_file` callback,
    /// anchoring relative `token_file` paths against the config file's parent directory.
    pub fn load_from_path_with_reader<F>(path: impl AsRef<Path>, mut read_file: F) -> Result<Self>
    where
        F: FnMut(&Path) -> Result<String>,
    {
        let path = path.as_ref();
        let src = read_file(path)?;
        if src.len() > MAX_GOOSEFILE_BYTES {
            return Err(WorkspaceError::invalid("Client config exceeds 8 MiB"));
        }
        let mut cfg = Self::parse_with_path(&src, Some(path))?;
        let base_dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        cfg.anchor_paths(base_dir);
        Ok(cfg)
    }

    /// Anchor relative `token_file` paths in all named connections against `base_dir`,
    /// expanding leading `~/` paths against the current user's home directory.
    pub fn anchor_paths(&mut self, base_dir: &Path) {
        let home = user_home_dir_with(&|k| std::env::var(k).ok());
        self.anchor_paths_with_home(base_dir, home.as_deref());
    }

    /// Anchor relative `token_file` paths against `base_dir` using an explicit `home`
    /// directory for leading `~` expansion.
    ///
    /// - Leading `~` / `~/...` expands against `home` when provided, or is left untouched when
    ///   `home` is `None` (never prefixed with `base_dir`).
    /// - Absolute paths are left untouched.
    /// - Other relative paths are joined onto `base_dir`.
    pub fn anchor_paths_with_home(&mut self, base_dir: &Path, home: Option<&Path>) {
        for conn in self
            .connection
            .values_mut()
            .chain(self.connections.values_mut())
        {
            if let Some(ref mut token_file) = conn.token_file {
                if let Ok(tail) = token_file.strip_prefix("~") {
                    if let Some(home_dir) = home {
                        *token_file = home_dir.join(tail);
                    }
                } else if token_file.is_relative() {
                    *token_file = base_dir.join(&*token_file);
                }
            }
        }
    }

    /// Validate connection invariants without reading token files or env vars.
    pub fn validate(&self) -> Result<()> {
        for name in self.connections.keys() {
            if self.connection.contains_key(name) {
                return Err(WorkspaceError::invalid(format!(
                    "Duplicate connection '{name}' declared in both [connection.{name}] and [connections.{name}]"
                )));
            }
        }
        for (name, conn) in self.connection.iter().chain(self.connections.iter()) {
            if name.trim().is_empty() {
                return Err(WorkspaceError::invalid("Empty connection name"));
            }
            if conn.endpoint.trim().is_empty() {
                return Err(WorkspaceError::invalid(format!(
                    "Connection '{name}' has an empty endpoint"
                )));
            }
            let auth_count = usize::from(conn.token_file.is_some())
                + usize::from(conn.token_env.is_some())
                + usize::from(conn.bearer_token.is_some());
            if auth_count > 1 {
                return Err(WorkspaceError::invalid(format!(
                    "Connection '{name}' specifies multiple credential sources; set at most one of token_file, token_env, or bearer_token"
                )));
            }
            if let Some(env_var) = &conn.token_env
                && env_var.trim().is_empty()
            {
                return Err(WorkspaceError::invalid(format!(
                    "Connection '{name}' has an empty token_env"
                )));
            }
            if let Some(tok) = &conn.bearer_token
                && tok.trim().is_empty()
            {
                return Err(WorkspaceError::invalid(format!(
                    "Connection '{name}' has an empty bearer_token"
                )));
            }
            if let Some(path) = &conn.token_file
                && path.as_os_str().is_empty()
            {
                return Err(WorkspaceError::invalid(format!(
                    "Connection '{name}' has an empty token_file"
                )));
            }
            if conn.timeout_ms == Some(0) {
                return Err(WorkspaceError::invalid(format!(
                    "Connection '{name}' has invalid timeout_ms = 0; must be > 0"
                )));
            }
        }
        Ok(())
    }

    /// Return the default connection target from `[client].connect` (or alias `connection`),
    /// falling back to legacy `[defaults].connect` / `[defaults].connection`.
    pub fn default_connect(&self) -> Option<&str> {
        self.client
            .connect
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.defaults
                    .connect
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
    }

    /// Look up a named connection in `[connection.<name>]`, falling back to
    /// legacy `[connections.<name>]`.
    pub fn connection(&self, name: &str) -> Option<&ClientConnection> {
        self.connection
            .get(name)
            .or_else(|| self.connections.get(name))
    }

    /// Return all declared connection names in deterministic sorted order.
    pub fn connection_names(&self) -> Vec<&str> {
        let mut names: BTreeSet<&str> = self.connection.keys().map(String::as_str).collect();
        names.extend(self.connections.keys().map(String::as_str));
        names.into_iter().collect()
    }
}

fn user_home_dir_with(lookup: &impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let home = if cfg!(windows) {
        non_empty_env_with("USERPROFILE", lookup).or_else(|| non_empty_env_with("HOME", lookup))
    } else {
        non_empty_env_with("HOME", lookup)
    };
    home.map(PathBuf::from)
}

fn user_goose_config_dir_with(lookup: &impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if let Some(xdg) = non_empty_env_with("XDG_CONFIG_HOME", lookup) {
        let path = PathBuf::from(&xdg);
        if path.is_absolute() {
            return Some(path.join("goose"));
        }
    }
    user_home_dir_with(lookup).map(|h| h.join(".config").join("goose"))
}

/// Resolve the user client config path using:
/// 1. `explicit` path if provided,
/// 2. `GOOSE_CONFIG` env var if non-empty,
/// 3. `<config_dir>/goose/goose.toml` if it exists,
/// 4. `<config_dir>/goose/config.toml` if `goose.toml` does not exist and `config.toml` does,
/// 5. `<config_dir>/goose/goose.toml` otherwise.
///
/// `<config_dir>` is `$XDG_CONFIG_HOME` (when absolute) or `$HOME/.config`.
pub fn resolve_client_config_path_with(
    explicit: Option<&Path>,
    env_lookup: impl Fn(&str) -> Option<String>,
    path_exists: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    if let Some(path) = explicit {
        return Some(path.to_path_buf());
    }
    if let Some(cfg) = non_empty_env_with(ENV_GOOSE_CONFIG, &env_lookup) {
        return Some(PathBuf::from(cfg));
    }
    let dir = user_goose_config_dir_with(&env_lookup)?;
    let primary = dir.join(GOOSE_CONFIG_FILENAME);
    if path_exists(&primary) {
        return Some(primary);
    }
    let legacy = dir.join(LEGACY_CONFIG_FILENAME);
    if path_exists(&legacy) {
        return Some(legacy);
    }
    Some(primary)
}

/// Like [`resolve_client_config_path_with`], returning `Some(path)` only when an
/// existing config file is found (checking `goose.toml` before falling back to
/// `config.toml`).
pub fn find_existing_client_config_path_with(
    explicit: Option<&Path>,
    env_lookup: impl Fn(&str) -> Option<String>,
    path_exists: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    let candidate = resolve_client_config_path_with(explicit, env_lookup, &path_exists)?;
    path_exists(&candidate).then_some(candidate)
}

/// Return the default client config path for the current process environment,
/// preferring `~/.config/goose/goose.toml` and falling back to
/// `~/.config/goose/config.toml` when only the legacy file exists.
pub fn default_client_config_path() -> Option<PathBuf> {
    resolve_client_config_path_with(None, |k| std::env::var(k).ok(), Path::is_file)
}

/// Find an existing user client config file (`goose.toml`, falling back to `config.toml`).
pub fn find_existing_client_config_path() -> Option<PathBuf> {
    find_existing_client_config_path_with(None, |k| std::env::var(k).ok(), Path::is_file)
}

/// Locate and load the default client config file (`goose.toml` or fallback `config.toml`)
/// if present on disk.
pub fn load_default_client_config() -> Result<Option<(PathBuf, ClientConfig)>> {
    let Some(path) = find_existing_client_config_path() else {
        return Ok(None);
    };
    let config = ClientConfig::load_from_path(&path)?;
    Ok(Some((path, config)))
}
