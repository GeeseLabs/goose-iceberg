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

//! Sans-IO Apache Iceberg compaction planning (FFD bin-packing, linear/Z-order/Hilbert interval
//! clustering, position-delete rewrite selection) and concurrent `rewrite_files` rebase validation.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use crate::Field;
use crate::Literal;
use crate::Schema;
use crate::TableMetadata;
use crate::decode_bound;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::health::default_identity_sort_fields;

/// Physical compaction data layout strategy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum CompactionStrategy {
    /// Use `Cluster` when sort/cluster keys exist (explicit or table default sort order), else
    /// fall back to `Binpack`.
    #[default]
    Auto,
    /// Size-only First-Fit Decreasing (FFD) bin-packing within each partition.
    Binpack,
    /// Linear range clustering along sort/cluster keys.
    Cluster,
    /// Multi-dimensional Z-order (Morton) clustering (1..=4 keys).
    ZOrder,
    /// Multi-dimensional Hilbert space-filling curve clustering (1..=4 keys).
    Hilbert,
}

/// Resolved compaction strategy and ordered clustering columns with `(descending, nulls_last)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionOrder {
    pub strategy: CompactionStrategy,
    pub columns: Vec<String>,
    pub directions: Vec<(bool, bool)>,
}

/// Planning thresholds and strategy options for [`plan_compaction_groups`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionPlanConfig {
    pub target_file_size_bytes: u64,
    pub min_file_size_bytes: u64,
    pub max_file_size_bytes: Option<u64>,
    pub max_group_bytes: Option<u64>,
    pub min_input_files: usize,
    pub rewrite_files_with_deletes: bool,
    pub force_rewrite_all: bool,
    pub strategy: CompactionStrategy,
    pub cluster_by: Vec<String>,
    pub sort_by: Vec<String>,
}

impl Default for CompactionPlanConfig {
    fn default() -> Self {
        Self {
            target_file_size_bytes: 128 << 20,
            min_file_size_bytes: 64 << 20,
            max_file_size_bytes: None,
            max_group_bytes: None,
            min_input_files: 2,
            rewrite_files_with_deletes: true,
            force_rewrite_all: false,
            strategy: CompactionStrategy::Auto,
            cluster_by: Vec::new(),
            sort_by: Vec::new(),
        }
    }
}

/// Live data file candidate supplied to [`plan_compaction_groups`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionInputFile {
    pub file_path: String,
    pub spec_id: i32,
    pub partition: BTreeMap<String, Literal>,
    pub file_size_bytes: u64,
    pub record_count: u64,
    pub has_applicable_deletes: bool,
    pub applicable_delete_rows: u64,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

/// Planned partition-pure compaction group ready for worker rewrite execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionGroup {
    pub group_id: usize,
    pub partition_spec_id: i32,
    pub partition_values: BTreeMap<String, Literal>,
    pub input_file_paths: Vec<String>,
    pub input_bytes: u64,
    pub input_rows: u64,
    pub has_deletes: bool,
}

/// Resolve the effective [`CompactionOrder`] from explicit `config` and `meta`'s default sort
/// order.
pub fn resolve_compaction_order(
    meta: &TableMetadata,
    config: &CompactionPlanConfig,
) -> Result<CompactionOrder> {
    let mut strategy = config.strategy;
    let mut columns = config.cluster_by.clone();
    if !config.sort_by.is_empty() {
        if !columns.is_empty() {
            bail!(
                SpecErrorKind::InvalidMetadata,
                "Specify either CLUSTER BY or SORT_BY"
            );
        }
        columns.clone_from(&config.sort_by);
    }
    let mut directions = Vec::new();
    if strategy == CompactionStrategy::Binpack {
        columns.clear();
    } else if columns.is_empty() {
        for (field, desc, nulls_last) in default_identity_sort_fields(meta) {
            columns.push(field.name);
            directions.push((desc, nulls_last));
        }
    }
    if strategy == CompactionStrategy::Auto {
        strategy = if columns.is_empty() {
            CompactionStrategy::Binpack
        } else {
            CompactionStrategy::Cluster
        };
    }
    if (strategy != CompactionStrategy::Binpack && columns.is_empty())
        || (matches!(
            strategy,
            CompactionStrategy::ZOrder | CompactionStrategy::Hilbert
        ) && columns.len() > 4)
    {
        bail!(
            SpecErrorKind::InvalidMetadata,
            "Clustering needs keys (1 to 4 for ZORDER or HILBERT)"
        );
    }
    Ok(CompactionOrder {
        strategy,
        columns,
        directions,
    })
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Endpoint {
    Asc(Literal),
    Desc(Reverse<Literal>),
}

/// Plan partition-pure FFD bin-packed or clustered compaction groups over live snapshot data files.
///
/// Returned groups are sorted largest `input_bytes` first to minimize straggler tail latency.
pub fn plan_compaction_groups(
    meta: &TableMetadata,
    config: &CompactionPlanConfig,
    files: &[CompactionInputFile],
) -> Result<(CompactionOrder, Vec<CompactionGroup>)> {
    let order = resolve_compaction_order(meta, config)?;
    let schema: Schema = serde_json::from_value(meta.schema().clone())?;
    let mut keys: Vec<&Field> = Vec::with_capacity(order.columns.len());
    for name in &order.columns {
        let field = schema
            .fields
            .iter()
            .find(|f| f.name == *name)
            .ok_or_else(|| {
                SpecError::schema(format!(
                    "Compaction sort column '{name}' does not exist in table schema"
                ))
            })?;
        keys.push(field);
    }

    let target_bytes = config.target_file_size_bytes.max(1);
    type PartitionKey<'a> = (i32, &'a BTreeMap<String, Literal>);
    let mut by_partition: BTreeMap<PartitionKey<'_>, Vec<&CompactionInputFile>> = BTreeMap::new();
    for file in files {
        by_partition
            .entry((file.spec_id, &file.partition))
            .or_default()
            .push(file);
    }

    let mut groups = Vec::new();
    let mut next_group_id = 0usize;
    for ((spec_id, part_values), items) in by_partition {
        if !keys.is_empty() {
            for bin in cluster_bins(items, &keys, config, &order) {
                let mut group = CompactionGroup {
                    group_id: next_group_id,
                    partition_spec_id: spec_id,
                    partition_values: part_values.clone(),
                    input_file_paths: Vec::with_capacity(bin.len()),
                    input_bytes: 0,
                    input_rows: 0,
                    has_deletes: false,
                };
                for item in bin {
                    group.input_file_paths.push(item.file_path.clone());
                    group.input_rows = group.input_rows.saturating_add(item.record_count);
                    group.input_bytes = group.input_bytes.saturating_add(item.file_size_bytes);
                    group.has_deletes |= item.has_applicable_deletes;
                }
                groups.push(group);
                next_group_id += 1;
            }
            continue;
        }

        let mut candidates: Vec<&CompactionInputFile> = items
            .into_iter()
            .filter(|item| {
                config.force_rewrite_all
                    || (config.rewrite_files_with_deletes && item.has_applicable_deletes)
                    || item.file_size_bytes < config.min_file_size_bytes
            })
            .collect();
        if candidates.is_empty() {
            continue;
        }
        let any_has_deletes = candidates.iter().any(|c| c.has_applicable_deletes);
        if !config.force_rewrite_all
            && !any_has_deletes
            && candidates.len() < config.min_input_files.max(2)
        {
            continue;
        }

        candidates.sort_by(|a, b| {
            b.file_size_bytes
                .cmp(&a.file_size_bytes)
                .then_with(|| a.file_path.cmp(&b.file_path))
        });

        struct Bin {
            paths: Vec<String>,
            bytes: u64,
            rows: u64,
            has_deletes: bool,
        }
        let mut bins: Vec<Bin> = Vec::new();
        for item in candidates {
            if let Some(bin) = bins
                .iter_mut()
                .find(|b| b.bytes.saturating_add(item.file_size_bytes) <= target_bytes)
            {
                bin.paths.push(item.file_path.clone());
                bin.bytes = bin.bytes.saturating_add(item.file_size_bytes);
                bin.rows = bin.rows.saturating_add(item.record_count);
                bin.has_deletes |= item.has_applicable_deletes;
            } else {
                bins.push(Bin {
                    paths: vec![item.file_path.clone()],
                    bytes: item.file_size_bytes,
                    rows: item.record_count,
                    has_deletes: item.has_applicable_deletes,
                });
            }
        }

        for bin in bins {
            if !config.force_rewrite_all && !bin.has_deletes && bin.paths.len() < 2 {
                continue;
            }
            groups.push(CompactionGroup {
                group_id: next_group_id,
                partition_spec_id: spec_id,
                partition_values: part_values.clone(),
                input_file_paths: bin.paths,
                input_bytes: bin.bytes,
                input_rows: bin.rows,
                has_deletes: bin.has_deletes,
            });
            next_group_id += 1;
        }
    }

    groups.sort_by_key(|group| Reverse(group.input_bytes));
    for (id, group) in groups.iter_mut().enumerate() {
        group.group_id = id;
    }
    Ok((order, groups))
}

/// Plan dedicated position-delete / Puffin-DV rewrite groups, selecting only files whose
/// applicable delete count meets `min_delete_rows` (or all files with deletes when `0`).
pub fn plan_delete_rewrite_groups(
    files: &[CompactionInputFile],
    target_file_size_bytes: u64,
    min_delete_rows: u64,
) -> Vec<CompactionGroup> {
    let target_bytes = target_file_size_bytes.max(1);
    type PartitionKey<'a> = (i32, &'a BTreeMap<String, Literal>);
    let mut by_partition: BTreeMap<PartitionKey<'_>, Vec<&CompactionInputFile>> = BTreeMap::new();
    for file in files {
        if file.has_applicable_deletes && file.applicable_delete_rows >= min_delete_rows {
            by_partition
                .entry((file.spec_id, &file.partition))
                .or_default()
                .push(file);
        }
    }
    let mut groups = Vec::new();
    for ((spec_id, part_values), mut items) in by_partition {
        items.sort_by(|a, b| {
            b.file_size_bytes
                .cmp(&a.file_size_bytes)
                .then_with(|| a.file_path.cmp(&b.file_path))
        });
        let mut bins: Vec<CompactionGroup> = Vec::new();
        for item in items {
            if let Some(bin) = bins
                .iter_mut()
                .find(|b| b.input_bytes.saturating_add(item.file_size_bytes) <= target_bytes)
            {
                bin.input_file_paths.push(item.file_path.clone());
                bin.input_bytes = bin.input_bytes.saturating_add(item.file_size_bytes);
                bin.input_rows = bin.input_rows.saturating_add(item.record_count);
            } else {
                bins.push(CompactionGroup {
                    group_id: 0,
                    partition_spec_id: spec_id,
                    partition_values: part_values.clone(),
                    input_file_paths: vec![item.file_path.clone()],
                    input_bytes: item.file_size_bytes,
                    input_rows: item.record_count,
                    has_deletes: true,
                });
            }
        }
        groups.extend(bins);
    }
    groups.sort_by_key(|group| Reverse(group.input_bytes));
    for (id, group) in groups.iter_mut().enumerate() {
        group.group_id = id;
    }
    groups
}

fn cluster_bins<'a>(
    items: Vec<&'a CompactionInputFile>,
    keys: &[&Field],
    config: &CompactionPlanConfig,
    order: &CompactionOrder,
) -> Vec<Vec<&'a CompactionInputFile>> {
    let mut files: Vec<_> = items
        .into_iter()
        .map(|item| {
            let bounds = keys
                .iter()
                .enumerate()
                .map(|(k, field)| {
                    let ty = field.ty.as_primitive()?;
                    let lo = decode_bound(item.lower_bounds.get(&field.id)?, ty)?;
                    let hi = decode_bound(item.upper_bounds.get(&field.id)?, ty)?;
                    if lo > hi {
                        return None;
                    }
                    if order.directions.get(k).is_some_and(|d| d.0) {
                        Some((Endpoint::Desc(Reverse(hi)), Endpoint::Desc(Reverse(lo))))
                    } else {
                        Some((Endpoint::Asc(lo), Endpoint::Asc(hi)))
                    }
                })
                .collect::<Option<Vec<_>>>()
                .map(|pairs| pairs.into_iter().unzip::<_, _, Vec<_>, Vec<_>>());
            (bounds, item)
        })
        .collect();
    files.sort_by(|(a, x), (b, y)| a.cmp(b).then_with(|| x.file_path.cmp(&y.file_path)));

    let n = files.len();
    let mut degree = vec![0usize; n];
    let mut cuts = vec![0isize; n + 1];
    let mut ends: Vec<_> = files
        .iter()
        .filter_map(|(r, _)| r.as_ref().map(|(_, hi)| hi))
        .collect();
    ends.sort_unstable();
    for (i, (range, _)) in files.iter().enumerate() {
        if order.strategy == CompactionStrategy::Cluster {
            let before = range
                .as_ref()
                .map_or(0, |(lo, _)| ends.partition_point(|hi| *hi < lo));
            let through = range.as_ref().map_or(n, |(_, hi)| {
                files.partition_point(|(r, _)| r.as_ref().is_none_or(|(lo, _)| lo <= hi))
            });
            degree[i] = through.saturating_sub(before).saturating_sub(1);
            cuts[i] = (i as isize) - (before as isize);
        } else {
            for (j, (other, _)) in files.iter().enumerate().skip(i + 1) {
                if let (Some((lo, hi)), Some((a, b))) = (range, other) {
                    if a[0] > hi[0] {
                        break;
                    }
                    if (0..keys.len()).any(|k| a[k] > hi[k] || b[k] < lo[k]) {
                        continue;
                    }
                }
                degree[i] += 1;
                degree[j] += 1;
                cuts[i + 1] += 1;
                cuts[j + 1] -= 1;
            }
        }
    }
    if order.strategy != CompactionStrategy::Cluster {
        for i in 1..n {
            cuts[i] += cuts[i - 1];
        }
    }
    let max = config
        .max_file_size_bytes
        .unwrap_or_else(|| config.target_file_size_bytes.saturating_mul(2));
    let cap = config
        .max_group_bytes
        .unwrap_or_else(|| config.target_file_size_bytes.saturating_mul(8));
    let mut bins = Vec::new();
    let mut pending: VecDeque<(usize, u64, &'a CompactionInputFile)> = VecDeque::new();
    let mut minima: VecDeque<usize> = VecDeque::new();
    let mut bytes = 0u64;
    for (i, (_, item)) in files.into_iter().enumerate() {
        let size = item.file_size_bytes;
        if !config.force_rewrite_all
            && !item.has_applicable_deletes
            && (config.min_file_size_bytes..=max).contains(&size)
            && degree[i] == 0
        {
            continue;
        }
        while minima.back().is_some_and(|&j| cuts[j] >= cuts[i]) {
            minima.pop_back();
        }
        minima.push_back(i);
        while !pending.is_empty() && bytes.saturating_add(size) > cap {
            let cut = minima.pop_front().unwrap();
            let mut bin = Vec::new();
            while pending.front().is_some_and(|&(j, _, _)| j < cut) {
                let (_, len, input) = pending.pop_front().unwrap();
                bytes -= len;
                bin.push(input);
            }
            if !bin.is_empty() {
                bins.push(bin);
            }
        }
        if pending.is_empty() {
            minima.clear();
        }
        pending.push_back((i, size, item));
        bytes += size;
    }
    if !pending.is_empty() {
        bins.push(pending.into_iter().map(|(_, _, item)| item).collect());
    }
    bins
}

/// Scope of a delete file in compaction rebase inventory comparison.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DeleteScope {
    Global,
    Spec(i32),
    Partition {
        spec_id: i32,
        partition: BTreeMap<String, Literal>,
    },
    File(String),
}

/// Fingerprint of a single delete file (or Puffin DV blob) used to detect any delete-set change
/// affecting a compacted input file between planning and commit.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeleteInventoryItem {
    pub scope: DeleteScope,
    pub file_key: String,
    pub content_offset: Option<u64>,
    pub content_size_in_bytes: Option<u64>,
    pub effective_sequence_number: u64,
}

/// Data file identity and sequence metadata used during compaction rebase validation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebaseDataFile {
    pub file_key: String,
    pub spec_id: i32,
    pub partition: BTreeMap<String, Literal>,
    pub effective_sequence_number: u64,
}

/// Validate that `metadata` has not replaced the table, evolved its schema, or diverged from
/// `base_snapshot_id` along its ancestor chain before committing a `replace` compaction.
pub fn validate_compaction_rebase_chain(
    metadata: &TableMetadata,
    base_table_uuid: &str,
    base_schema_id: i32,
    base_snapshot_id: i64,
) -> Result<()> {
    let conflict = |reason: &str| {
        SpecError::conflict(format!(
            "Iceberg compaction conflict: {reason} since snapshot {base_snapshot_id} (retry compaction)"
        ))
    };
    if metadata.json()["table-uuid"].as_str() != Some(base_table_uuid) {
        return Err(conflict("the table was replaced"));
    }
    if metadata.schema_id() != base_schema_id {
        return Err(conflict("the table schema changed"));
    }
    let Some(current) = metadata.current() else {
        return Err(conflict("the table has no current snapshot"));
    };
    let snapshots = metadata.snapshots();
    let mut visited = BTreeSet::new();
    let mut cursor = Some(current.snapshot_id);
    while let Some(snap_id) = cursor {
        if !visited.insert(snap_id) {
            return Err(conflict("cyclic snapshot lineage"));
        }
        let Some(snap) = snapshots.get(&snap_id) else {
            return Err(conflict("an ancestor snapshot expired"));
        };
        if snap_id == base_snapshot_id {
            return Ok(());
        }
        if snap.schema_id.is_some_and(|sid| sid != base_schema_id) {
            return Err(conflict("the table schema changed"));
        }
        cursor = snap.parent_snapshot_id;
    }
    let reason = if snapshots.contains_key(&base_snapshot_id) {
        "the planned snapshot is not an ancestor of the current snapshot"
    } else {
        "the planned snapshot expired"
    };
    Err(conflict(reason))
}

/// Return the set of planned data file keys that survived unchanged (same sequence number AND
/// identical applicable delete inventory) from `planned_data`/`planned_deletes` to
/// `head_data`/`head_deletes`.
///
/// Any compaction group whose inputs are all in the returned set can safely commit in a concurrent
/// `rewrite_files` `replace` commit; groups with missing or delete-mutated inputs must be dropped
/// and retried.
pub fn surviving_compaction_inputs(
    planned_data: &[RebaseDataFile],
    planned_deletes: &[DeleteInventoryItem],
    head_data: &[RebaseDataFile],
    head_deletes: &[DeleteInventoryItem],
) -> BTreeSet<String> {
    let planned_by_key: BTreeMap<&str, &RebaseDataFile> = planned_data
        .iter()
        .map(|d| (d.file_key.as_str(), d))
        .collect();

    let changed_scopes: BTreeSet<&DeleteScope> = {
        let planned_set: BTreeSet<&DeleteInventoryItem> = planned_deletes.iter().collect();
        let head_set: BTreeSet<&DeleteInventoryItem> = head_deletes.iter().collect();
        planned_set
            .symmetric_difference(&head_set)
            .map(|item| &item.scope)
            .collect()
    };
    if changed_scopes.contains(&DeleteScope::Global) {
        return BTreeSet::new();
    }

    let mut surviving = BTreeSet::new();
    for data in head_data {
        let Some(orig) = planned_by_key.get(data.file_key.as_str()) else {
            continue;
        };
        if orig.effective_sequence_number != data.effective_sequence_number
            || orig.spec_id != data.spec_id
            || orig.partition != data.partition
        {
            continue;
        }
        let spec_changed = changed_scopes.contains(&DeleteScope::Spec(data.spec_id));
        let part_changed = changed_scopes.contains(&DeleteScope::Partition {
            spec_id: data.spec_id,
            partition: data.partition.clone(),
        });
        let file_changed = changed_scopes.contains(&DeleteScope::File(data.file_key.clone()));
        if !spec_changed && !part_changed && !file_changed {
            surviving.insert(data.file_key.clone());
        }
    }
    surviving
}
