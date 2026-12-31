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

//! Single-source-of-truth physical compaction health watermarks emitted into Apache Iceberg
//! `Snapshot.summary` (`goose.small_data_files`, `goose.puffin_dv_files`,
//! `goose.delete_row_ratio`, `goose.unclustered_bytes`).
//!
//! Maintenance planners evaluate compaction debt directly from `metadata.json` without reading
//! manifests.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde_json::Value;

use crate::Entry;
use crate::Field;
use crate::Literal;
use crate::SUMMARY_DELETE_ROW_RATIO;
use crate::SUMMARY_PUFFIN_DV_FILES;
use crate::SUMMARY_SMALL_DATA_FILES;
use crate::SUMMARY_UNCLUSTERED_BYTES;
use crate::Schema;
use crate::Summary;
use crate::TableMetadata;
use crate::decode_bound;

/// Data files strictly smaller than 64 MiB count toward `goose.small_data_files`.
pub const SMALL_DATA_FILE_BYTES: u64 = 64 << 20;

const RATIO_SCALE: u128 = 1_000_000;

/// Deterministic physical table-health watermarks written to every Iceberg `Snapshot.summary`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PhysicalHealthWatermarks {
    pub small_data_files: u64,
    pub puffin_dv_files: u64,
    /// Deleted-row ratio scaled by `1_000_000` (`0..=1_000_000`), half-up rounded.
    pub delete_row_ratio_micros: u32,
    pub unclustered_bytes: u64,
}

impl PhysicalHealthWatermarks {
    /// Format `delete_row_ratio_micros` as a fixed 6-decimal ratio (`0.000000`..=`1.000000`).
    pub fn delete_row_ratio_string(&self) -> String {
        let clamped = self.delete_row_ratio_micros.min(RATIO_SCALE as u32);
        format!("{}.{:06}", clamped / 1_000_000, clamped % 1_000_000)
    }

    /// Write all four canonical `goose.*` health watermarks into an Iceberg snapshot summary.
    pub fn write_to_summary(&self, summary: &mut Summary) {
        summary.insert(
            SUMMARY_SMALL_DATA_FILES.to_owned(),
            self.small_data_files.to_string(),
        );
        summary.insert(
            SUMMARY_PUFFIN_DV_FILES.to_owned(),
            self.puffin_dv_files.to_string(),
        );
        summary.insert(
            SUMMARY_DELETE_ROW_RATIO.to_owned(),
            self.delete_row_ratio_string(),
        );
        summary.insert(
            SUMMARY_UNCLUSTERED_BYTES.to_owned(),
            self.unclustered_bytes.to_string(),
        );
    }
}

/// Compute half-up rounded deleted-row ratio scaled by `1_000_000` (`0..=1_000_000`).
pub fn delete_row_ratio_micros(total_records: u64, deleted_rows: u64) -> u32 {
    if total_records == 0 || deleted_rows == 0 {
        return 0;
    }
    let total = u128::from(total_records);
    let deleted = u128::from(deleted_rows.min(total_records));
    let scaled = deleted
        .saturating_mul(RATIO_SCALE)
        .saturating_add(total / 2)
        / total;
    u32::try_from(scaled.min(RATIO_SCALE)).unwrap_or(RATIO_SCALE as u32)
}

/// Return `true` when `entry` is an Iceberg v3 Puffin deletion vector entry.
pub fn is_puffin_dv_entry(entry: &Entry) -> bool {
    entry.content == 1
        && (entry
            .file_format
            .as_deref()
            .is_some_and(|f| f.eq_ignore_ascii_case("PUFFIN"))
            || entry.offset.is_some())
}

/// Return `true` when `meta` declares a non-empty identity default sort order.
pub fn has_default_identity_sort_order(meta: &TableMetadata) -> bool {
    !default_identity_sort_fields(meta).is_empty()
}

pub(crate) fn default_identity_sort_fields(meta: &TableMetadata) -> Vec<(Field, bool, bool)> {
    let raw = meta.json();
    let Some(id) = raw
        .get("default-sort-order-id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0)
    else {
        return Vec::new();
    };
    let Some(fields) = raw
        .get("sort-orders")
        .and_then(Value::as_array)
        .and_then(|orders| orders.iter().find(|o| o["order-id"] == id))
        .and_then(|o| o["fields"].as_array())
    else {
        return Vec::new();
    };
    let Ok(schema) = serde_json::from_value::<Schema>(meta.schema().clone()) else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    for key in fields.iter().filter(|key| key["transform"] == "identity") {
        if let Some(field) = schema
            .fields
            .iter()
            .find(|f| key["source-id"].as_i64() == Some(i64::from(f.id)))
        {
            keys.push((
                field.clone(),
                key["direction"] == "desc",
                key["null-order"] == "nulls-last",
            ));
        }
    }
    keys
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Endpoint {
    Asc(Literal),
    Desc(Reverse<Literal>),
}

/// Compute bytes of live data files that are unclustered with respect to `meta`'s default sort
/// order (files missing valid sort-key bounds or overlapping another file's sort-key interval
/// within the same partition). Returns `0` for tables without an identity default sort order.
pub fn compute_unclustered_bytes(meta: &TableMetadata, data: &[&Entry]) -> u64 {
    let keys = default_identity_sort_fields(meta);
    if keys.is_empty() || data.is_empty() {
        return 0;
    }

    type PartitionKey<'a> = (i32, &'a BTreeMap<String, Literal>);
    let mut by_partition: BTreeMap<PartitionKey<'_>, Vec<&Entry>> = BTreeMap::new();
    for &entry in data {
        by_partition
            .entry((entry.spec_id, &entry.partition))
            .or_default()
            .push(entry);
    }

    let mut unclustered_bytes = 0u64;
    for entries in by_partition.into_values() {
        let mut bounded: Vec<(Vec<Endpoint>, Vec<Endpoint>, u64)> = Vec::new();
        for entry in entries {
            let size = entry.size;
            let bounds = keys
                .iter()
                .map(|(field, desc, _)| {
                    let ty = field.ty.as_primitive()?;
                    let lo = decode_bound(entry.stats.lower_bounds.get(&field.id)?, ty)?;
                    let hi = decode_bound(entry.stats.upper_bounds.get(&field.id)?, ty)?;
                    if lo > hi {
                        return None;
                    }
                    if *desc {
                        Some((Endpoint::Desc(Reverse(hi)), Endpoint::Desc(Reverse(lo))))
                    } else {
                        Some((Endpoint::Asc(lo), Endpoint::Asc(hi)))
                    }
                })
                .collect::<Option<Vec<_>>>()
                .map(|pairs| pairs.into_iter().unzip::<_, _, Vec<_>, Vec<_>>());
            match bounds {
                Some((lo, hi)) => bounded.push((lo, hi, size)),
                None => unclustered_bytes = unclustered_bytes.saturating_add(size),
            }
        }

        bounded.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut overlapped = vec![false; bounded.len()];
        let mut max_end: Option<(&[Endpoint], usize)> = None;
        for (idx, (lo, hi, _)) in bounded.iter().enumerate() {
            if let Some((prev_max, prev_idx)) = max_end
                && prev_max >= lo.as_slice()
            {
                overlapped[idx] = true;
                overlapped[prev_idx] = true;
            }
            if max_end.is_none_or(|(prev_max, _)| hi.as_slice() > prev_max) {
                max_end = Some((hi.as_slice(), idx));
            }
        }
        for (idx, &(_, _, size)) in bounded.iter().enumerate() {
            if overlapped[idx] {
                unclustered_bytes = unclustered_bytes.saturating_add(size);
            }
        }
    }
    unclustered_bytes
}

/// Compute all four canonical physical health watermarks from live snapshot data and delete
/// [`Entry`] slices.
pub fn compute_physical_health(
    meta: &TableMetadata,
    data: &[&Entry],
    deletes: &[&Entry],
) -> PhysicalHealthWatermarks {
    let mut small_data_files = 0u64;
    let mut total_records = 0u64;
    for &entry in data {
        if entry.size < SMALL_DATA_FILE_BYTES {
            small_data_files = small_data_files.saturating_add(1);
        }
        total_records = total_records.saturating_add(entry.count);
    }

    let mut puffin_paths = BTreeSet::<&str>::new();
    let mut deleted_rows = 0u64;
    for &entry in deletes {
        if is_puffin_dv_entry(entry) {
            puffin_paths.insert(entry.path.as_str());
        }
        if matches!(entry.content, 1 | 2) {
            deleted_rows = deleted_rows.saturating_add(entry.count);
        }
    }

    PhysicalHealthWatermarks {
        small_data_files,
        puffin_dv_files: u64::try_from(puffin_paths.len()).unwrap_or(u64::MAX),
        delete_row_ratio_micros: delete_row_ratio_micros(total_records, deleted_rows),
        unclustered_bytes: compute_unclustered_bytes(meta, data),
    }
}
