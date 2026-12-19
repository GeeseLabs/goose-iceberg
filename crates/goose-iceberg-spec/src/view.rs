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

//! Pure sans-IO Apache Iceberg View Spec v1 metadata model, validation, and
//! version-evolution helpers.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use serde::Deserialize;
use serde::Serialize;

use crate::Schema;

/// Apache Iceberg View specification format version supported by this crate.
pub const VIEW_FORMAT_VERSION: u32 = 1;

/// Default SQL dialect identifier used when emitting Goose SQL view definitions.
pub const DEFAULT_SQL_DIALECT: &str = "goose";

/// A view definition representation stored inside a [`ViewVersion`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ViewRepresentation {
    /// SQL query text tagged with its originating dialect.
    Sql { sql: String, dialect: String },
}

impl ViewRepresentation {
    /// Construct a SQL representation with an explicit dialect name.
    pub fn sql(sql: impl Into<String>, dialect: impl Into<String>) -> Self {
        Self::Sql {
            sql: sql.into(),
            dialect: dialect.into(),
        }
    }

    /// Construct a SQL representation using [`DEFAULT_SQL_DIALECT`].
    pub fn goose_sql(sql: impl Into<String>) -> Self {
        Self::sql(sql, DEFAULT_SQL_DIALECT)
    }
}

/// An immutable version of an Apache Iceberg view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ViewVersion {
    pub version_id: i64,
    pub timestamp_ms: i64,
    pub schema_id: i32,
    pub summary: BTreeMap<String, String>,
    pub representations: Vec<ViewRepresentation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_catalog: Option<String>,
    #[serde(default)]
    pub default_namespace: Vec<String>,
}

/// Timestamped entry in the view's version history log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ViewVersionLogEntry {
    pub timestamp_ms: i64,
    pub version_id: i64,
}

/// Apache Iceberg View Spec v1 metadata document.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ViewMetadata {
    pub view_uuid: String,
    pub format_version: u32,
    pub location: String,
    pub current_version_id: i64,
    pub schemas: Vec<Schema>,
    pub versions: Vec<ViewVersion>,
    pub version_log: Vec<ViewVersionLogEntry>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

impl ViewMetadata {
    /// Parse and validate an Iceberg View Spec v1 JSON document.
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let metadata: Self = serde_json::from_slice(bytes)?;
        metadata.validate()?;
        Ok(metadata)
    }

    /// Serialize this view metadata to JSON bytes after validating invariants.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        Ok(serde_json::to_vec(self)?)
    }

    /// Create a brand-new Iceberg View Spec v1 metadata document at version `1`.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the required Apache Iceberg View Spec v1 fields directly"
    )]
    pub fn create(
        view_uuid: impl Into<String>,
        location: impl Into<String>,
        schema: Schema,
        representations: Vec<ViewRepresentation>,
        default_catalog: Option<String>,
        default_namespace: Vec<String>,
        properties: BTreeMap<String, String>,
        timestamp_ms: i64,
    ) -> Result<Self> {
        let schema_id = schema.schema_id;
        let version = ViewVersion {
            version_id: 1,
            timestamp_ms,
            schema_id,
            summary: BTreeMap::from([("operation".to_owned(), "create".to_owned())]),
            representations,
            default_catalog,
            default_namespace,
        };
        let metadata = Self {
            view_uuid: view_uuid.into(),
            format_version: VIEW_FORMAT_VERSION,
            location: location.into(),
            current_version_id: 1,
            schemas: vec![schema],
            versions: vec![version],
            version_log: vec![ViewVersionLogEntry {
                timestamp_ms,
                version_id: 1,
            }],
            properties,
        };
        metadata.validate()?;
        Ok(metadata)
    }

    /// Produce a new [`ViewMetadata`] by appending version `max(version_id) + 1`,
    /// preserving all prior versions, version log entries, and historical schemas.
    ///
    /// If `schema` matches an existing schema structurally, that schema ID is
    /// reused; otherwise a new schema entry is appended (allocating
    /// `max(schema_id) + 1` when `schema.schema_id` is already occupied by a
    /// different schema).
    pub fn replace(
        &self,
        mut schema: Schema,
        representations: Vec<ViewRepresentation>,
        default_catalog: Option<String>,
        default_namespace: Vec<String>,
        properties: Option<BTreeMap<String, String>>,
        timestamp_ms: i64,
    ) -> Result<Self> {
        self.validate()?;
        schema.validate()?;

        let mut next = self.clone();
        let next_version_id = next
            .versions
            .iter()
            .map(|v| v.version_id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .context("view version-id overflow")?;

        let schema_id =
            if let Some(existing) = next.schemas.iter().find(|s| s.same_structure(&schema)) {
                existing.schema_id
            } else {
                if next.schemas.iter().any(|s| s.schema_id == schema.schema_id) {
                    let next_schema_id = next
                        .schemas
                        .iter()
                        .map(|s| s.schema_id)
                        .max()
                        .unwrap_or(-1)
                        .checked_add(1)
                        .context("view schema-id overflow")?;
                    schema.schema_id = next_schema_id;
                }
                let assigned = schema.schema_id;
                next.schemas.push(schema);
                assigned
            };

        next.versions.push(ViewVersion {
            version_id: next_version_id,
            timestamp_ms,
            schema_id,
            summary: BTreeMap::from([("operation".to_owned(), "replace".to_owned())]),
            representations,
            default_catalog,
            default_namespace,
        });
        next.version_log.push(ViewVersionLogEntry {
            timestamp_ms,
            version_id: next_version_id,
        });
        next.current_version_id = next_version_id;
        if let Some(props) = properties {
            next.properties = props;
        }
        next.validate()?;
        Ok(next)
    }

    /// Validate all Apache Iceberg View Spec v1 structural invariants.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.format_version == VIEW_FORMAT_VERSION,
            "unsupported view format-version {}, expected {}",
            self.format_version,
            VIEW_FORMAT_VERSION
        );
        uuid::Uuid::parse_str(&self.view_uuid).context("invalid view-uuid")?;
        ensure!(!self.location.is_empty(), "view location cannot be empty");
        ensure!(
            !self.schemas.is_empty(),
            "view must contain at least one schema"
        );

        let mut schema_ids = BTreeSet::new();
        for schema in &self.schemas {
            schema.validate()?;
            ensure!(
                schema_ids.insert(schema.schema_id),
                "duplicate view schema-id {}",
                schema.schema_id
            );
        }

        ensure!(
            !self.versions.is_empty(),
            "view must contain at least one version"
        );
        let mut version_ids = BTreeSet::new();
        for version in &self.versions {
            ensure!(
                version.version_id > 0,
                "view version-id must be positive, got {}",
                version.version_id
            );
            ensure!(
                version_ids.insert(version.version_id),
                "duplicate view version-id {}",
                version.version_id
            );
            ensure!(
                version.timestamp_ms >= 0,
                "view version {} has negative timestamp-ms",
                version.version_id
            );
            ensure!(
                schema_ids.contains(&version.schema_id),
                "view version {} references unknown schema-id {}",
                version.version_id,
                version.schema_id
            );
            ensure!(
                !version.representations.is_empty(),
                "view version {} must have at least one representation",
                version.version_id
            );
            let mut dialects = BTreeSet::new();
            for repr in &version.representations {
                match repr {
                    ViewRepresentation::Sql { sql, dialect } => {
                        ensure!(
                            !sql.is_empty(),
                            "view version {} contains empty SQL representation",
                            version.version_id
                        );
                        ensure!(
                            !dialect.is_empty(),
                            "view version {} contains empty SQL dialect",
                            version.version_id
                        );
                        ensure!(
                            dialects.insert(dialect.to_ascii_lowercase()),
                            "view version {} contains duplicate SQL dialect '{dialect}'",
                            version.version_id
                        );
                    }
                }
            }
        }

        ensure!(
            version_ids.contains(&self.current_version_id),
            "unknown current-version-id {}",
            self.current_version_id
        );
        ensure!(
            !self.version_log.is_empty(),
            "view version-log cannot be empty"
        );
        for entry in &self.version_log {
            ensure!(
                entry.version_id > 0 && entry.timestamp_ms >= 0,
                "invalid version-log entry (version-id={}, timestamp-ms={})",
                entry.version_id,
                entry.timestamp_ms
            );
        }
        Ok(())
    }

    /// Validate that `self` is a legal state transition from `prior`.
    pub fn validate_transition(&self, prior: &Self) -> Result<()> {
        self.validate()?;
        ensure!(
            self.view_uuid == prior.view_uuid,
            "view-uuid changed from {} to {}",
            prior.view_uuid,
            self.view_uuid
        );
        ensure!(
            self.location.trim_end_matches('/') == prior.location.trim_end_matches('/'),
            "view location changed from {} to {}",
            prior.location,
            self.location
        );
        let prior_schemas: BTreeMap<i32, &Schema> =
            prior.schemas.iter().map(|s| (s.schema_id, s)).collect();
        for schema in &self.schemas {
            if let Some(old) = prior_schemas.get(&schema.schema_id) {
                ensure!(
                    *old == schema,
                    "mutated immutable view schema-id {}",
                    schema.schema_id
                );
            }
        }
        let prior_versions: BTreeMap<i64, &ViewVersion> =
            prior.versions.iter().map(|v| (v.version_id, v)).collect();
        for version in &self.versions {
            if let Some(old) = prior_versions.get(&version.version_id) {
                ensure!(
                    *old == version,
                    "mutated immutable view version-id {}",
                    version.version_id
                );
            }
        }
        Ok(())
    }

    /// Look up the active [`ViewVersion`] identified by `current_version_id`.
    pub fn current_version(&self) -> Result<&ViewVersion> {
        self.version_by_id(self.current_version_id)
            .with_context(|| format!("unknown current-version-id {}", self.current_version_id))
    }

    /// Return the `schema-id` referenced by the current view version.
    pub fn current_schema_id(&self) -> Result<i32> {
        Ok(self.current_version()?.schema_id)
    }

    /// Return the [`Schema`] referenced by the current view version.
    pub fn current_schema(&self) -> Result<&Schema> {
        let schema_id = self.current_schema_id()?;
        self.schema_by_id(schema_id)
            .with_context(|| format!("unknown schema-id {schema_id}"))
    }

    /// Look up a schema by its `schema_id`.
    pub fn schema_by_id(&self, schema_id: i32) -> Option<&Schema> {
        self.schemas.iter().find(|s| s.schema_id == schema_id)
    }

    /// Look up a view version by its `version_id`.
    pub fn version_by_id(&self, version_id: i64) -> Option<&ViewVersion> {
        self.versions.iter().find(|v| v.version_id == version_id)
    }

    /// Return the SQL definition for `dialect` (case-insensitive) from the
    /// current view version, if present.
    pub fn sql_for_dialect(&self, dialect: &str) -> Option<&str> {
        let version = self.current_version().ok()?;
        version.representations.iter().find_map(|repr| match repr {
            ViewRepresentation::Sql {
                sql,
                dialect: repr_dialect,
            } if repr_dialect.eq_ignore_ascii_case(dialect) => Some(sql.as_str()),
            ViewRepresentation::Sql { .. } => None,
        })
    }
}
