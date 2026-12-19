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

//! Table maintenance and ownership preconditions, independent of AWS clients.
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::fixed_width;

use crate::WriteOrigin;
use crate::check_managed_table_write;

pub fn validate_compaction(table: &TableMetadata, managed: bool) -> Result<()> {
    if managed {
        for schema in table.json()["schemas"].as_array().unwrap() {
            for f in schema["fields"].as_array().unwrap() {
                ensure!(
                    fixed_width(f["type"].as_str().unwrap()).is_none(),
                    "managed compaction cannot rewrite fixed fields"
                );
            }
        }
    }
    Ok(())
}

/// Enforce both the `goose.managed_by` ownership fence and compaction schema
/// preconditions before running table compaction / file-rewrite (`OPTIMIZE`).
pub fn validate_compaction_with_origin(
    table_name: &str,
    table: &TableMetadata,
    managed_service_compaction: bool,
    origin: &WriteOrigin,
) -> Result<()> {
    check_managed_table_write(table_name, table, origin)?;
    validate_compaction(table, managed_service_compaction)
}

/// Enforce the `goose.managed_by` ownership fence before executing mutating
/// maintenance actions such as snapshot expiration or orphan rewrite commits.
pub fn validate_maintenance_write(
    table_name: &str,
    table: &TableMetadata,
    origin: &WriteOrigin,
) -> Result<()> {
    check_managed_table_write(table_name, table, origin)?;
    Ok(())
}

/// At the expiration boundary a snapshot may already be gone.
pub fn validate_retention(
    retention_ms: u64,
    oldest_required_age_ms: u64,
    headroom_ms: u64,
) -> Result<()> {
    let horizon = oldest_required_age_ms
        .checked_add(headroom_ms)
        .context("retention horizon overflow")?;
    ensure!(
        retention_ms > horizon,
        "insufficient snapshot retention headroom"
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Maintenance {
    Disabled,
    Enabled,
    Running,
    Unknown,
}
pub fn require_quiescence(compaction: Maintenance, expiration: Maintenance) -> Result<()> {
    ensure!(
        compaction == Maintenance::Disabled && expiration == Maintenance::Disabled,
        "maintenance is not confirmed disabled"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixed_and_headroom() -> Result<()> {
        for format in [2, 3] {
            let table = TableMetadata::new(
                format,
                "6f60799c-b802-4ead-9d91-d322e4d6c094",
                "s3://a/b",
                0,
                &[goose_iceberg_spec::Field::new(
                    1,
                    "value",
                    "fixed[16]",
                    true,
                )],
            )?;
            validate_compaction(&table, false)?;
            assert!(validate_compaction(&table, true).is_err());
        }
        validate_retention(101, 90, 10)?;
        assert!(validate_retention(100, 90, 10).is_err());
        assert!(validate_retention(u64::MAX, u64::MAX, 1).is_err());
        assert!(require_quiescence(Maintenance::Disabled, Maintenance::Unknown).is_err());
        Ok(())
    }
}
