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

//! Typed catalog errors and table ownership fence (`goose.managed_by`).
//!
//! Managed tables record their owning component in the `goose.managed_by` table
//! property (for example `postberg` or `gooseflow`). All mutating table
//! commits—append, overwrite, delete, replace/compaction, and snapshot
//! expiration—must pass [`check_managed_write`] so ad-hoc writers or mismatched
//! engines cannot corrupt manager-maintained row positions or watermark chains.

use std::collections::BTreeMap;
use std::fmt;

use goose_iceberg_spec::TableMetadata;

/// Canonical Iceberg table property key recording the owning GeeseLabs manager.
pub const MANAGED_BY_PROPERTY: &str = "goose.managed_by";

/// Known [`MANAGED_BY_PROPERTY`] owner value for Postberg-managed tables.
pub const MANAGED_BY_POSTBERG: &str = "postberg";

/// Known [`MANAGED_BY_PROPERTY`] owner value for GooseFlow-managed tables.
pub const MANAGED_BY_GOOSEFLOW: &str = "gooseflow";

/// Identity of the writer attempting a mutating table commit or maintenance action.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WriteOrigin {
    /// Unmanaged / ad-hoc SQL or direct catalog writer.
    #[default]
    Adhoc,
    /// Authenticated managed writer identifying itself by component name
    /// (for example [`MANAGED_BY_POSTBERG`] or [`MANAGED_BY_GOOSEFLOW`]).
    Managed(String),
    /// Explicit operator escape hatch (`allow_managed_override`) for recovery.
    Override,
}

impl WriteOrigin {
    /// Construct a [`WriteOrigin::Managed`] origin for `owner`.
    pub fn managed(owner: impl Into<String>) -> Self {
        Self::Managed(owner.into())
    }

    /// Human-readable writer identifier used in diagnostics and error messages.
    pub fn label(&self) -> &str {
        match self {
            Self::Adhoc => "adhoc",
            Self::Managed(owner) => owner.as_str(),
            Self::Override => "override",
        }
    }
}

/// Typed catalog-level errors shared across table, view, and ownership operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// Target table or view already exists in the namespace.
    AlreadyExists(String),
    /// Both table and view pointers exist for this name.
    AmbiguousIdentifier(String),
    /// Target table, view, or namespace was not found.
    NotFound(String),
    /// Optimistic concurrency check failed due to a concurrent catalog update.
    CommitConflict { resource: String, detail: String },
    /// A writer attempted to mutate a table owned by a different manager.
    OwnershipConflict {
        table: String,
        managed_by: String,
        writer: String,
    },
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AmbiguousIdentifier(name) => write!(
                f,
                "catalog object '{name}' exists as both a table and a view"
            ),
            Self::AlreadyExists(resource) => write!(f, "catalog object already exists: {resource}"),
            Self::NotFound(resource) => write!(f, "catalog object not found: {resource}"),
            Self::CommitConflict { resource, detail } => {
                write!(f, "commit conflict on {resource}: {detail}")
            }
            Self::OwnershipConflict {
                table,
                managed_by,
                writer,
            } => write!(
                f,
                "ownership conflict on table '{table}': table is managed by '{managed_by}' \
                 ({MANAGED_BY_PROPERTY}={managed_by}), rejecting write from '{writer}'; \
                 ad-hoc writes, compactions, and snapshot expirations are blocked to protect \
                 manager-maintained row positions and watermark chains"
            ),
        }
    }
}

impl std::error::Error for CatalogError {}

/// Options controlling table publication behavior such as [`WriteOrigin`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommitOptions {
    pub write_origin: WriteOrigin,
}

impl CommitOptions {
    /// Create default commit options (`WriteOrigin::Adhoc`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the [`WriteOrigin`] used for ownership-fence enforcement.
    pub fn with_write_origin(mut self, origin: WriteOrigin) -> Self {
        self.write_origin = origin;
        self
    }
}

/// Extract string table properties from validated [`TableMetadata`].
pub fn table_properties(table: &TableMetadata) -> BTreeMap<String, String> {
    table
        .json()
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
        .collect()
}

/// Enforce the `goose.managed_by` table ownership fence for a mutating operation.
///
/// - Unmanaged tables (property absent or empty/whitespace-only) allow any writer.
/// - [`WriteOrigin::Override`] always succeeds.
/// - [`WriteOrigin::Managed`] succeeds if and only if its owner matches the recorded
///   `goose.managed_by` owner.
/// - All other origins (including [`WriteOrigin::Adhoc`] and mismatched managers) fail closed with
///   [`CatalogError::OwnershipConflict`].
pub fn check_managed_write(
    table_name: &str,
    properties: &BTreeMap<String, String>,
    origin: &WriteOrigin,
) -> Result<(), CatalogError> {
    let Some(owner) = properties
        .get(MANAGED_BY_PROPERTY)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return Ok(());
    };
    match origin {
        WriteOrigin::Override => Ok(()),
        WriteOrigin::Managed(writer) if writer == owner => Ok(()),
        WriteOrigin::Adhoc | WriteOrigin::Managed(_) => Err(CatalogError::OwnershipConflict {
            table: table_name.to_owned(),
            managed_by: owner.to_owned(),
            writer: origin.label().to_owned(),
        }),
    }
}

/// Enforce [`check_managed_write`] directly against a validated [`TableMetadata`].
pub fn check_managed_table_write(
    table_name: &str,
    table: &TableMetadata,
    origin: &WriteOrigin,
) -> Result<(), CatalogError> {
    let properties = table_properties(table);
    check_managed_write(table_name, &properties, origin)
}
