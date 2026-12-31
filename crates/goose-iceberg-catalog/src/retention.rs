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

//! Read-only expiration planning. Publish the expiration by CAS, recheck
//! reachability against the published head and fence concurrent readers and
//! writers before deleting anything. A grace interval alone is not a lease.
use std::collections::BTreeSet;

use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::location::object_key;
use goose_iceberg_spec::maintenance::OrphanCandidate;
use goose_iceberg_spec::maintenance::SnapshotRetentionPolicy;
use goose_iceberg_spec::maintenance::canonical_table_root;
use goose_iceberg_spec::maintenance::compute_retained_snapshots;
use goose_iceberg_spec::maintenance::plan_orphan_gc;
use goose_iceberg_spec::manifest::ManifestCache;

use crate::Lists;
use crate::ObjectIO;
use crate::error::CatalogStoreError;
use crate::error::Context;
use crate::error::Result;
use crate::fetch;

#[derive(Clone, Copy, Debug)]
pub struct RetentionPolicy {
    pub min_snapshots_to_keep: u64,
    pub max_snapshot_age_ms: u64,
}

#[derive(Debug)]
pub struct RetentionPlan {
    retained: BTreeSet<i64>,
    reachable: BTreeSet<String>,
    root: String,
    now_ms: i64,
}

impl RetentionPlan {
    pub fn retained_snapshots(&self) -> &BTreeSet<i64> {
        &self.retained
    }
    /// Canonical object keys, including the supplied head and metadata log.
    pub fn reachable_objects(&self) -> &BTreeSet<String> {
        &self.reachable
    }

    /// Filter an inventory of (absolute location, modification time in ms).
    /// Never return control files or paths outside the table. At the grace
    /// boundary or in the presence of clock skew, keep the object.
    pub fn orphan_candidates<'a>(
        &self,
        inventory: impl IntoIterator<Item = (&'a str, i64)>,
        grace_ms: u64,
    ) -> Result<BTreeSet<String>> {
        let mut candidates = Vec::new();
        for (location, modified) in inventory {
            let key = object_key(location)?;
            candidates.push(OrphanCandidate {
                uri: key.clone(),
                canonical_key: key,
                size_bytes: 0,
                last_modified_ms: Some(modified),
            });
        }
        let plan = plan_orphan_gc(
            &self.root,
            &candidates,
            &self.reachable,
            self.now_ms,
            grace_ms,
        )?;
        Ok(plan.orphan_keys)
    }
}

impl RetentionPolicy {
    /// Keep every ref tip. Branch policies override the defaults on that
    /// branch's ancestry. Tags pin a single snapshot. Recent unreferenced
    /// snapshots (e.g. staged writes) receive the table-wide age window.
    pub fn retained_snapshots(&self, table: &TableMetadata, now_ms: i64) -> Result<BTreeSet<i64>> {
        let policy = SnapshotRetentionPolicy::for_catalog(
            self.min_snapshots_to_keep,
            self.max_snapshot_age_ms,
        );
        Ok(compute_retained_snapshots(table, policy, now_ms)?)
    }

    /// The current metadata file's own path is not recorded in its JSON.
    /// Supply the exact location from the catalog, not its opaque CAS token.
    pub fn plan(
        &self,
        table: &TableMetadata,
        io: &dyn ObjectIO,
        metadata_location: &str,
        now_ms: i64,
    ) -> Result<RetentionPlan> {
        let retained = self.retained_snapshots(table, now_ms)?;
        let mut reachable = BTreeSet::new();
        let mut mark = |path: &str| -> Result<()> {
            io.validate_object_path(path)?;
            reachable.insert(object_key(path)?);
            Ok(())
        };
        mark(metadata_location)?;
        let meta = table.json();
        for (array, key) in [
            ("metadata-log", "metadata-file"),
            ("statistics", "statistics-path"),
            ("partition-statistics", "statistics-path"),
        ] {
            if let Some(list) = meta.get(array) {
                for item in list.as_array().context("invalid metadata file list")? {
                    mark(item[key].as_str().context("missing metadata file path")?)?;
                }
            }
        }
        // Even an expiring snapshot must be readable. Never turn a partial
        // traversal into a candidate set. The shared decoder excludes DELETED entries.
        let mut lists = Lists::default();
        lists.load(io, table.snapshots().values())?;
        let objects = fetch(
            io,
            table
                .snapshots()
                .values()
                .flat_map(|s| lists.get(s))
                .map(|m| m.manifest_path.as_str()),
        )?;
        let mut cache = ManifestCache::new(table);
        for s in table.snapshots().values() {
            let manifests = lists.get(s);
            let decoded = cache.decode(s, manifests, |path| {
                let (key, bytes) = objects
                    .get_key_value(&io.object_key(path)?)
                    .context("missing manifest")?;
                Ok::<_, CatalogStoreError>((key, bytes))
            })?;
            let keep = retained.contains(&s.snapshot_id);
            if keep {
                mark(&s.manifest_list)?;
                for m in manifests {
                    mark(&m.manifest_path)?;
                }
            }
            for file in decoded.entries {
                for path in std::iter::once(&file.path).chain(file.reference.as_ref()) {
                    if keep {
                        mark(path)?;
                    } else {
                        io.validate_object_path(path)?;
                    }
                }
            }
        }
        let root = canonical_table_root(meta["location"].as_str().unwrap())?;
        Ok(RetentionPlan {
            retained,
            reachable,
            root,
            now_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_iceberg_spec::Field;
    use serde_json::json;

    use super::*;

    #[test]
    fn refs_pin_branch_ancestry_tags_and_current() -> Result<()> {
        let table = TableMetadata::new(
            2,
            "0f7969e7-8c70-4376-8ec2-ab04945b093e",
            "s3://lake/t",
            0,
            &[Field::new(1, "key", "long", true)],
        )?;
        let mut m = table.json().clone();
        m["snapshots"] = json!(
            (1..=8)
                .map(|id| json!({
                    "snapshot-id":id,"sequence-number":id,"timestamp-ms":id,
                    "parent-snapshot-id":match id {1=>None,6=>Some(2),_=>Some(id-1)},
                    "summary":{"operation":"append"},"manifest-list":format!("list-{id}")
                }))
                .collect::<Vec<_>>()
        );
        m["last-sequence-number"] = json!(8);
        m["current-snapshot-id"] = json!(5);
        m["refs"] = json!({
            "main":{"type":"branch","snapshot-id":5},
            "dev":{"type":"branch","snapshot-id":7,"min-snapshots-to-keep":3},
            "release":{"type":"tag","snapshot-id":1,"max-ref-age-ms":1}
        });
        let t = TableMetadata::validate(m.clone())?;
        let policy = RetentionPolicy {
            min_snapshots_to_keep: 2,
            max_snapshot_age_ms: 2,
        };
        assert_eq!(
            policy.retained_snapshots(&t, 10)?,
            [1, 2, 4, 5, 6, 7, 8].into()
        );
        assert_eq!(
            policy.retained_snapshots(&t, 100)?,
            [1, 2, 4, 5, 6, 7].into()
        );
        m["refs"]["main"]["max-snapshot-age-ms"] = json!(97);
        assert_eq!(
            policy.retained_snapshots(&TableMetadata::validate(m.clone())?, 100)?,
            [1, 2, 3, 4, 5, 6, 7].into()
        );
        m.as_object_mut().unwrap().remove("refs");
        assert_eq!(
            policy.retained_snapshots(&TableMetadata::validate(m)?, 100)?,
            [4, 5].into()
        );
        Ok(())
    }
}
