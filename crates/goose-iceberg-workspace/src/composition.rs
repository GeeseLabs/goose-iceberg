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

//! Recursive `include` composition, relative-path anchoring, profile overlays,
//! and directory discovery (`Goosefile.toml` / extensionless `Goosefile`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::fs::File;
use std::io::Read as _;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Map;
use serde_json::Value;

use crate::WorkspaceDefaults;
use crate::WorkspaceLimits;
use crate::WorkspaceSpec;
use crate::codec;
use crate::codec::WorkspaceFormat;
use crate::error::Result;
use crate::error::WorkspaceError;

/// Maximum recursion depth for `include` chains.
pub const MAX_INCLUDE_DEPTH: usize = 64;

/// Maximum byte size accepted for a single Goosefile document (8 MiB).
pub const MAX_GOOSEFILE_BYTES: usize = 8 << 20;

/// Canonical filenames discovered by [`discover_in_dir`].
pub const DISCOVERY_FILENAMES: [&str; 2] = ["Goosefile.toml", "Goosefile"];

/// A partial resource override inside `[profiles.<name>.*]`.
///
/// Supports removing an inherited entry with `remove = true` (or JSON `null`) and
/// clearing an inherited `auth` reference with `auth = "none"`. Its final shape is
/// validated against the target resource type after shallow merge.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Option<Map<String, Value>>")]
pub struct ResourcePatch(pub Map<String, Value>);

impl ResourcePatch {
    /// Returns `true` when this patch deletes the target resource (`remove = true`).
    pub fn is_removal(&self) -> bool {
        self.0.get("remove").and_then(Value::as_bool) == Some(true)
    }

    /// Borrow the underlying map of patched fields.
    pub fn fields(&self) -> &Map<String, Value> {
        &self.0
    }
}

impl TryFrom<Option<Map<String, Value>>> for ResourcePatch {
    type Error = WorkspaceError;

    fn try_from(fields: Option<Map<String, Value>>) -> std::result::Result<Self, Self::Error> {
        let fields =
            fields.unwrap_or_else(|| Map::from_iter([("remove".into(), Value::Bool(true))]));
        if fields.contains_key("remove") && (fields.len() != 1 || fields["remove"] != true) {
            return Err(WorkspaceError::invalid(
                "Removal requires only remove = true",
            ));
        }
        Ok(Self(fields))
    }
}

impl fmt::Debug for ResourcePatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourcePatch")
            .field("fields", &self.0.keys())
            .finish()
    }
}

/// Named profile overlay under `[profiles.<name>]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawProfileOverlay")]
pub struct ProfileOverlay {
    pub defaults: WorkspaceDefaults,
    pub limits: WorkspaceLimits,
    pub auth: BTreeMap<String, ResourcePatch>,
    pub catalogs: BTreeMap<String, ResourcePatch>,
    pub tables: BTreeMap<String, ResourcePatch>,
    pub views: BTreeMap<String, ResourcePatch>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawProfileOverlay {
    defaults: WorkspaceDefaults,
    limits: WorkspaceLimits,
    auth: BTreeMap<String, ResourcePatch>,
    catalogs: BTreeMap<String, ResourcePatch>,
    tables: BTreeMap<String, ResourcePatch>,
    views: BTreeMap<String, ResourcePatch>,
}

impl TryFrom<RawProfileOverlay> for ProfileOverlay {
    type Error = WorkspaceError;

    fn try_from(raw: RawProfileOverlay) -> std::result::Result<Self, Self::Error> {
        validate_section_patches("auth", &raw.auth)?;
        validate_section_patches("catalogs", &raw.catalogs)?;
        validate_section_patches("tables", &raw.tables)?;
        validate_section_patches("views", &raw.views)?;
        Ok(Self {
            defaults: raw.defaults,
            limits: raw.limits,
            auth: raw.auth,
            catalogs: raw.catalogs,
            tables: raw.tables,
            views: raw.views,
        })
    }
}

fn validate_section_patches(
    section: &str,
    patches: &BTreeMap<String, ResourcePatch>,
) -> std::result::Result<(), WorkspaceError> {
    for ResourcePatch(fields) in patches.values() {
        if fields.contains_key("remove") {
            continue;
        }
        let allowed: &[&str] = match section {
            "auth" => match fields.get("type").and_then(Value::as_str) {
                Some("s3") => &[
                    "type",
                    "region",
                    "endpoint",
                    "internal",
                    "url_style",
                    "access_key_id",
                    "secret_access_key",
                    "session_token",
                    "scope",
                ],
                Some("aws_chain") => {
                    &["type", "internal", "profile", "region", "endpoint", "scope"]
                }
                Some("oidc_sts") => &[
                    "type",
                    "role_arn",
                    "region",
                    "sts_endpoint",
                    "role_session_name",
                    "session_policy",
                    "scope",
                ],
                Some("gcs") => &["type", "credential_file", "token", "scope"],
                Some("azure") => &[
                    "type",
                    "account_name",
                    "endpoint",
                    "sas_token",
                    "access_key",
                    "scope",
                ],
                Some("bearer") => &["type", "token"],
                Some("oauth2") => &[
                    "type",
                    "token_url",
                    "client_id",
                    "client_secret",
                    "audience",
                    "scope",
                ],
                Some("passthrough") => &["type", "token_exchange_uri", "audience", "scope"],
                Some(_) => {
                    return Err(WorkspaceError::invalid(
                        "unknown field in auth profile patch",
                    ));
                }
                None => &[
                    "region",
                    "endpoint",
                    "internal",
                    "url_style",
                    "access_key_id",
                    "secret_access_key",
                    "session_token",
                    "scope",
                    "profile",
                    "role_arn",
                    "sts_endpoint",
                    "role_session_name",
                    "session_policy",
                    "credential_file",
                    "token",
                    "account_name",
                    "sas_token",
                    "access_key",
                    "token_url",
                    "client_id",
                    "client_secret",
                    "audience",
                    "token_exchange_uri",
                ],
            },
            "catalogs" => match fields.get("type").and_then(Value::as_str) {
                Some("iceberg_rest") => &[
                    "type",
                    "uri",
                    "warehouse",
                    "prefix",
                    "auth",
                    "sigv4_region",
                    "sigv4_service",
                    "read_only",
                    "limits",
                ],
                Some("remote") => &["type", "endpoint", "auth", "read_only"],
                Some("cas" | "iceberg" | "iceberg-s3" | "iceberg_s3" | "directory") => {
                    &["type", "uri", "auth", "read_only", "limits"]
                }
                Some("sample") => &["type", "dataset", "sf", "seed"],
                Some(_) => {
                    return Err(WorkspaceError::invalid(
                        "unknown field in catalog profile patch",
                    ));
                }
                None => &[
                    "endpoint",
                    "uri",
                    "warehouse",
                    "prefix",
                    "auth",
                    "sigv4_region",
                    "sigv4_service",
                    "read_only",
                    "limits",
                    "dataset",
                    "sf",
                    "seed",
                ],
            },
            "tables" => &[
                "uri",
                "format",
                "auth",
                "read_only",
                "limits",
                "description",
            ],
            "views" => &["sql", "description"],
            _ => &[],
        };
        for key in fields.keys() {
            if section == "catalogs" && key == "description" {
                continue;
            }
            if !allowed.contains(&key.as_str()) {
                return Err(WorkspaceError::invalid(format!(
                    "unknown field `{key}` in profile {section} patch"
                )));
            }
        }
    }
    Ok(())
}

impl WorkspaceDefaults {
    fn overlay(&mut self, other: Self) {
        self.catalog = other.catalog.or(self.catalog.take());
        self.read_only = other.read_only.or(self.read_only);
    }
}

impl WorkspaceLimits {
    fn overlay(&mut self, other: Self) {
        self.timeout_ms = other.timeout_ms.or(self.timeout_ms);
        self.max_scan_bytes = other.max_scan_bytes.or(self.max_scan_bytes);
    }
}

fn patch<T: Serialize + DeserializeOwned>(
    profile: &str,
    section: &str,
    resources: &mut BTreeMap<String, T>,
    changes: BTreeMap<String, ResourcePatch>,
    allow_auth_clear: fn(&Map<String, Value>) -> bool,
) -> Result<()> {
    for (name, ResourcePatch(mut fields)) in changes {
        if section == "catalogs"
            && matches!(
                fields.get("type").and_then(Value::as_str),
                Some("cas" | "iceberg_s3" | "iceberg-s3")
            )
        {
            fields.insert("type".into(), Value::String("iceberg".into()));
        }
        if name.trim().is_empty() {
            return Err(WorkspaceError::invalid("Empty profile resource name"));
        }
        let previous = resources.remove(&name);
        if fields.contains_key("remove") {
            continue;
        }
        let mut base = Map::new();
        if let Some(resource) = previous {
            let value = serde_json::to_value(resource)
                .map_err(|_| WorkspaceError::invalid("Invalid workspace resource"))?;
            if let Value::Object(object) = value
                && (!fields.contains_key("type") || fields.get("type") == object.get("type"))
            {
                base = object;
            }
        }
        base.extend(fields);
        if allow_auth_clear(&base) && base.get("auth").is_some_and(|auth| auth == "none") {
            base.remove("auth");
        }
        let resource =
            codec::decode_at(Value::Object(base), &["profiles", profile, section, &name])?;
        resources.insert(name, resource);
    }
    Ok(())
}

fn merge<T>(
    section: &str,
    target: &mut BTreeMap<String, T>,
    mut source: BTreeMap<String, T>,
) -> Result<()> {
    if let Some(key) = source.keys().find(|k| target.contains_key(*k)) {
        return Err(WorkspaceError::invalid(format!(
            "Duplicate {section}.{key} in Goosefile composition"
        )));
    }
    target.append(&mut source);
    Ok(())
}

impl WorkspaceSpec {
    fn merge(&mut self, other: Self) -> Result<()> {
        self.defaults.overlay(other.defaults);
        self.limits.overlay(other.limits);
        merge("auth", &mut self.auth, other.auth)?;
        merge("catalogs", &mut self.catalogs, other.catalogs)?;
        merge("tables", &mut self.tables, other.tables)?;
        merge("views", &mut self.views, other.views)?;
        merge("profiles", &mut self.profiles, other.profiles)
    }

    /// Consume the profile declarations and return the active workspace.
    ///
    /// Auth blocks referenced exclusively by inactive `[profiles.*]` overlays are
    /// recorded as dormant (see [`WorkspaceSpec::dormant_auth`] and
    /// [`WorkspaceSpec::is_auth_active`]).
    pub fn resolve_profile(mut self, profile: Option<&str>) -> Result<Self> {
        let mut profiles = std::mem::take(&mut self.profiles);
        if profiles.keys().any(|k| k.trim().is_empty()) {
            return Err(WorkspaceError::invalid("Empty profile name"));
        }
        if let Some(name) = profile {
            let overlay = profiles.remove(name).ok_or_else(|| {
                WorkspaceError::invalid(format!("Unknown workspace profile '{name}'"))
            })?;
            self.defaults.overlay(overlay.defaults);
            self.limits.overlay(overlay.limits);
            patch(name, "auth", &mut self.auth, overlay.auth, |_| false)?;
            patch(
                name,
                "catalogs",
                &mut self.catalogs,
                overlay.catalogs,
                |obj| obj.get("type").and_then(Value::as_str) != Some("sample"),
            )?;
            patch(name, "tables", &mut self.tables, overlay.tables, |_| true)?;
            patch(name, "views", &mut self.views, overlay.views, |_| false)?;
        }
        let mut inactive_refs = BTreeSet::new();
        for overlay in profiles.values() {
            for patch in overlay.catalogs.values().chain(overlay.tables.values()) {
                if let Some(auth_name) = patch.0.get("auth").and_then(Value::as_str)
                    && !auth_name.eq_ignore_ascii_case("none")
                {
                    inactive_refs.insert(auth_name.to_owned());
                }
            }
        }
        let dormant = self
            .auth
            .iter()
            .filter_map(|(name, auth)| {
                let active_ref = auth.has_scope()
                    || self.catalogs.values().any(|c| c.auth() == Some(name))
                    || self.tables.values().any(|t| t.auth() == Some(name));
                (!active_ref && inactive_refs.contains(name)).then(|| name.clone())
            })
            .collect();
        self.set_dormant_auth(dormant);
        Ok(self)
    }
}

/// Anchor relative file paths and URIs declared in `section` against `dir`.
///
/// Remote URIs (`scheme://...`), `job:` references, absolute paths, and empty
/// strings are left untouched. When `reject_parent_dir` is true, any relative
/// path containing `..` is rejected with [`crate::ErrorKind::AccessDenied`].
pub(crate) fn anchor_section(
    section: &mut Value,
    dir: &Path,
    reject_parent_dir: bool,
) -> Result<()> {
    let join = |value: &mut Value, uri: bool| -> Result<()> {
        if let Value::String(s) = value
            && !s.trim().is_empty()
            && !(uri && s.contains("://"))
            && !(uri && s.starts_with("job:"))
            && Path::new(s).is_relative()
        {
            if reject_parent_dir
                && Path::new(&*s)
                    .components()
                    .any(|part| part == Component::ParentDir)
            {
                return Err(WorkspaceError::access_denied(
                    "Project paths must stay inside the project root",
                ));
            }
            *s = dir
                .join(&*s)
                .into_os_string()
                .into_string()
                .map_err(|_| WorkspaceError::invalid("Workspace path must be UTF-8"))?;
        }
        Ok(())
    };
    for key in ["tables", "catalogs"] {
        if let Some(entries) = section.get_mut(key).and_then(Value::as_object_mut) {
            for uri in entries.values_mut().filter_map(|v| v.get_mut("uri")) {
                if let Value::Array(items) = uri {
                    for item in items {
                        join(item, true)?;
                    }
                } else {
                    join(uri, true)?;
                }
            }
        }
    }
    if let Some(entries) = section.get_mut("auth").and_then(Value::as_object_mut) {
        for fields in entries.values_mut().filter_map(Value::as_object_mut) {
            if let Some(path) = fields.get_mut("credential_file") {
                join(path, false)?;
            }
            for file in fields.values_mut().filter_map(|v| v.get_mut("file")) {
                join(file, false)?;
            }
        }
    }
    Ok(())
}

/// Anchor relative paths in an embedded document (TOML or JSON) against an absolute `base_dir`
/// and decode it as a [`WorkspaceSpec`].
pub fn parse_embedded_with_base_dir(
    src: &str,
    base_dir: &Path,
    reject_parent_dir: bool,
) -> Result<WorkspaceSpec> {
    if !base_dir.is_absolute() {
        return Err(WorkspaceError::invalid(
            "Expected an absolute Goosefile directory",
        ));
    }
    let mut value = codec::document(src, WorkspaceFormat::sniff(src))?;
    codec::infer_catalogs(&mut value);
    anchor_section(&mut value, base_dir, reject_parent_dir)?;
    if let Some(profiles) = value.get_mut("profiles").and_then(Value::as_object_mut) {
        for profile in profiles.values_mut() {
            anchor_section(profile, base_dir, reject_parent_dir)?;
        }
    }
    codec::decode(value)
}

/// Pure lexical path normalization (collapses `.` and `..` without touching the filesystem).
pub(crate) fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                _ => out.push(comp),
            },
            other => out.push(other),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

/// Read a Goosefile from disk via `std::fs`, enforcing [`MAX_GOOSEFILE_BYTES`] and UTF-8.
pub fn read_file_limited(path: &Path) -> Result<String> {
    let file = File::open(path).map_err(|err| {
        WorkspaceError::io(format!("Cannot read Goosefile '{}': {err}", path.display()))
    })?;
    let mut bytes = Vec::new();
    file.take(MAX_GOOSEFILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| {
            WorkspaceError::io(format!("Cannot read Goosefile '{}': {err}", path.display()))
        })?;
    if bytes.len() > MAX_GOOSEFILE_BYTES {
        return Err(WorkspaceError::invalid("Goosefile exceeds 8 MiB"));
    }
    String::from_utf8(bytes).map_err(|_| WorkspaceError::invalid("Goosefile must be UTF-8"))
}

/// Field origins use JSON pointers so names containing dots remain unambiguous.
/// Keeps only field names and file locations, never credential values.
#[derive(Default)]
struct Origins<'a> {
    profile: Option<&'a str>,
    base: BTreeMap<String, String>,
    overrides: BTreeMap<String, String>,
}

fn visit_fields(value: &Value, prefix: &str, visit: &mut impl FnMut(&str)) {
    if let Some(fields) = value.as_object() {
        for (key, child) in fields {
            if prefix.is_empty() && matches!(key.as_str(), "profiles" | "include") {
                continue;
            }
            let key = key.replace('~', "~0").replace('/', "~1");
            visit_fields(child, &format!("{prefix}/{key}"), visit);
        }
    } else if !value.is_null() {
        visit(prefix);
    }
}

impl Origins<'_> {
    fn record(&mut self, document: &Value, path: &Path) {
        let file = path.display().to_string();
        visit_fields(document, "", &mut |key| {
            self.base.insert(key.to_owned(), file.clone());
        });
        if let Some(name) = self.profile
            && let Some(patch) = document.get("profiles").and_then(|p| p.get(name))
        {
            visit_fields(patch, "", &mut |key| {
                self.overrides
                    .insert(key.to_owned(), format!("{file} (profile {name})"));
            });
        }
    }

    fn effective(mut self, spec: &WorkspaceSpec) -> BTreeMap<String, String> {
        self.base.append(&mut self.overrides);
        let mut fields = BTreeMap::new();
        visit_fields(&serde_json::json!(spec.redacted()), "", &mut |key| {
            let origin = self.base.remove(key).unwrap_or_else(|| {
                if key.starts_with("/catalogs/") && key.ends_with("/type") {
                    "inferred from uri".into()
                } else {
                    "default".into()
                }
            });
            fields.insert(key.to_owned(), origin);
        });
        fields
    }
}

/// Policy knobs controlling recursive `include` composition in [`load_with_hooks`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComposeOptions {
    /// Reject `..` segments in relative paths anchored from the workspace.
    pub reject_parent_dir: bool,
    /// Allow `include = [...]` directives; set `false` for untrusted remote workspaces.
    pub allow_includes: bool,
    /// Run [`WorkspaceSpec::validate_structure`] after profile resolution.
    pub validate: bool,
}

impl Default for ComposeOptions {
    fn default() -> Self {
        Self {
            reject_parent_dir: false,
            allow_includes: true,
            validate: true,
        }
    }
}

struct ComposeCtx<'a, R, P, C> {
    options: ComposeOptions,
    read_file: &'a mut R,
    resolve_path: &'a mut P,
    check_document: &'a mut C,
}

fn compose<R, P, C>(
    path: &Path,
    ctx: &mut ComposeCtx<'_, R, P, C>,
    active: &mut BTreeSet<PathBuf>,
    result: &mut WorkspaceSpec,
    mut origins: Option<&mut Origins<'_>>,
) -> Result<()>
where
    R: FnMut(&Path) -> Result<String>,
    P: FnMut(&Path) -> Result<PathBuf>,
    C: FnMut(&Path) -> Result<()>,
{
    (ctx.check_document)(path)?;
    let format = WorkspaceFormat::from_path(path)?;
    let resolved = (ctx.resolve_path)(path)?;
    if !active.insert(resolved.clone()) {
        return Err(WorkspaceError::invalid(format!(
            "Goosefile include cycle at {}",
            path.display()
        )));
    }
    if active.len() > MAX_INCLUDE_DEPTH {
        return Err(WorkspaceError::invalid(format!(
            "Goosefile include depth exceeds {MAX_INCLUDE_DEPTH}"
        )));
    }
    let dir = resolved
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let src = (ctx.read_file)(path)?;
    if src.len() > MAX_GOOSEFILE_BYTES {
        return Err(WorkspaceError::invalid("Goosefile exceeds 8 MiB"));
    }
    let mut document = codec::document_with_path(&src, format, Some(path))?;
    // Defer recording until after includes so the parent wins.
    let mut local = origins.as_ref().map(|o| Origins {
        profile: o.profile,
        ..Default::default()
    });
    if let Some(fields) = &mut local {
        fields.record(&document, &resolved);
    }
    codec::infer_catalogs(&mut document);
    anchor_section(&mut document, dir, ctx.options.reject_parent_dir)?;
    if let Some(profiles) = document.get_mut("profiles").and_then(Value::as_object_mut) {
        for profile in profiles.values_mut() {
            anchor_section(profile, dir, ctx.options.reject_parent_dir)?;
        }
    }
    let mut spec: WorkspaceSpec = codec::decode(document)?;
    for include in std::mem::take(&mut spec.include) {
        if !ctx.options.allow_includes {
            return Err(WorkspaceError::access_denied(
                "Remote workspaces cannot include host files",
            ));
        }
        compose(
            &dir.join(include),
            ctx,
            active,
            result,
            origins.as_deref_mut(),
        )?;
    }
    if let (Some(origins), Some(mut local)) = (origins, local) {
        origins.base.append(&mut local.base);
        origins.overrides.append(&mut local.overrides);
    }
    active.remove(&resolved);
    result.merge(spec)
}

fn canonicalize_fs_path(path: &Path) -> Result<PathBuf> {
    std::fs::canonicalize(path).map_err(|err| {
        WorkspaceError::io(format!(
            "Cannot resolve Goosefile '{}': {err}",
            path.display()
        ))
    })
}

/// Load a `Goosefile.toml` (or extensionless TOML `Goosefile`) from disk using `std::fs`,
/// recursively composing `include` directives, resolving the selected `profile`, and
/// validating workspace structure.
///
/// Includes are visited in order. Later defaults and limits take precedence, then the
/// declaring document, then the selected profile.
pub fn load_from_path(path: impl AsRef<Path>, profile: Option<&str>) -> Result<WorkspaceSpec> {
    let mut read_file = read_file_limited;
    let mut resolve_path = canonicalize_fs_path;
    let mut check_document = |_p: &Path| Ok(());
    let (spec, _) = load_with_hooks(
        path.as_ref(),
        profile,
        ComposeOptions::default(),
        false,
        &mut read_file,
        &mut resolve_path,
        &mut check_document,
    )?;
    Ok(spec)
}

/// Load a `Goosefile.toml` from disk along with redacted JSON-pointer field origins.
pub fn load_with_sources(
    path: impl AsRef<Path>,
    profile: Option<&str>,
) -> Result<(WorkspaceSpec, BTreeMap<String, String>)> {
    let mut read_file = read_file_limited;
    let mut resolve_path = canonicalize_fs_path;
    let mut check_document = |_p: &Path| Ok(());
    load_with_hooks(
        path.as_ref(),
        profile,
        ComposeOptions::default(),
        true,
        &mut read_file,
        &mut resolve_path,
        &mut check_document,
    )
}

/// Load and compose a Goosefile using a caller-supplied `read_file` callback instead of `std::fs`.
///
/// Uses pure lexical path normalization for cycle detection and relative-path anchoring so
/// sandboxed runtimes (such as GooseDB's `GlobalContext`) and hermetic tests never touch
/// the host filesystem directly.
pub fn load_from_path_with_reader<F>(
    path: impl AsRef<Path>,
    profile: Option<&str>,
    mut read_file: F,
) -> Result<WorkspaceSpec>
where
    F: FnMut(&Path) -> Result<String>,
{
    let mut resolve_path = |p: &Path| Ok(normalize_lexical_path(p));
    let mut check_document = |_p: &Path| Ok(());
    let (spec, _) = load_with_hooks(
        path.as_ref(),
        profile,
        ComposeOptions::default(),
        false,
        &mut read_file,
        &mut resolve_path,
        &mut check_document,
    )?;
    Ok(spec)
}

/// Load and compose a Goosefile with full host-sandbox hooks (`read_file`, `resolve_path`,
/// `check_document`, [`ComposeOptions`], and optional JSON-pointer field origin tracking).
pub fn load_with_hooks<R, P, C>(
    path: &Path,
    profile: Option<&str>,
    options: ComposeOptions,
    record_origins: bool,
    read_file: &mut R,
    resolve_path: &mut P,
    check_document: &mut C,
) -> Result<(WorkspaceSpec, BTreeMap<String, String>)>
where
    R: FnMut(&Path) -> Result<String>,
    P: FnMut(&Path) -> Result<PathBuf>,
    C: FnMut(&Path) -> Result<()>,
{
    let mut spec = WorkspaceSpec::default();
    let mut origins = record_origins.then(|| Origins {
        profile,
        ..Default::default()
    });
    let mut ctx = ComposeCtx {
        options,
        read_file,
        resolve_path,
        check_document,
    };
    compose(
        path,
        &mut ctx,
        &mut BTreeSet::new(),
        &mut spec,
        origins.as_mut(),
    )?;
    let spec = spec.resolve_profile(profile)?;
    if options.validate {
        spec.validate_structure()?;
    }
    let fields = origins.map_or_else(BTreeMap::new, |o| o.effective(&spec));
    Ok((spec, fields))
}

/// Discover a Goosefile in `dir`, matching ONLY `Goosefile.toml` or extensionless `Goosefile`.
///
/// Non-TOML files (`Goosefile.yaml`, `Goosefile.yml`, `Goosefile.json`) and directories are
/// ignored. Returns an error if both `Goosefile.toml` and `Goosefile` exist simultaneously.
pub fn discover_in_dir(dir: impl AsRef<Path>) -> Result<Option<PathBuf>> {
    discover_in_dir_with_check(dir, |path| match std::fs::metadata(path) {
        Ok(meta) => Ok(meta.is_file()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(WorkspaceError::io(format!(
            "Cannot inspect '{}': {err}",
            path.display()
        ))),
    })
}

/// Discover a Goosefile in `dir` using a caller-supplied regular-file check callback so
/// sandboxed runtimes can enforce host-file policies.
pub fn discover_in_dir_with_check<F>(
    dir: impl AsRef<Path>,
    mut is_regular_file: F,
) -> Result<Option<PathBuf>>
where
    F: FnMut(&Path) -> Result<bool>,
{
    let mut found: Option<PathBuf> = None;
    for file in DISCOVERY_FILENAMES {
        let path = dir.as_ref().join(file);
        if is_regular_file(&path)? {
            if let Some(ref first) = found {
                return Err(WorkspaceError::invalid(format!(
                    "Multiple Goosefiles found: {} and {}",
                    first.display(),
                    path.display()
                )));
            }
            found = Some(path);
        }
    }
    Ok(found)
}
