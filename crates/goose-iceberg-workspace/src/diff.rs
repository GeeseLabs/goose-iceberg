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

//! Secret-safe structural diffing for [`WorkspaceSpec`].

use std::collections::BTreeSet;
use std::fmt;

use serde_json::Value;
use serde_json::json;

use crate::WorkspaceSpec;

/// Type of change between two [`WorkspaceSpec`] entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    Added,
    Modified,
    Removed,
}

/// Single entry difference between two [`WorkspaceSpec`] documents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub kind: ChangeKind,
    pub section: &'static str,
    pub name: String,
}

/// Secret-safe structural diff between two [`WorkspaceSpec`] documents.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkspaceDiff {
    pub changes: Vec<Change>,
}

impl fmt::Display for WorkspaceDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for change in &self.changes {
            let prefix = match change.kind {
                ChangeKind::Added => '+',
                ChangeKind::Modified => '~',
                ChangeKind::Removed => '-',
            };
            writeln!(
                f,
                "{prefix} {}.{}",
                change.section,
                change.name.escape_default()
            )?;
        }
        Ok(())
    }
}

/// Compare two workspaces by actual values without exposing credential values in the diff.
pub fn diff(old: &WorkspaceSpec, new: &WorkspaceSpec) -> WorkspaceDiff {
    let (old_val, new_val) = (json!(old), json!(new));
    let mut changes = Vec::new();
    let include_len = old.include.len().max(new.include.len());
    for idx in 0..include_len {
        let kind = match (old.include.get(idx), new.include.get(idx)) {
            (None, Some(_)) => ChangeKind::Added,
            (Some(_), None) => ChangeKind::Removed,
            (Some(a), Some(b)) if a != b => ChangeKind::Modified,
            _ => continue,
        };
        changes.push(Change {
            kind,
            section: "include",
            name: idx.to_string(),
        });
    }
    for section in [
        "defaults", "limits", "auth", "catalogs", "tables", "views", "profiles",
    ] {
        let keys = [&old_val[section], &new_val[section]]
            .into_iter()
            .filter_map(Value::as_object)
            .flat_map(|map| map.keys())
            .collect::<BTreeSet<_>>();
        for name in keys {
            let kind = match (old_val[section].get(name), new_val[section].get(name)) {
                (None, Some(_)) => ChangeKind::Added,
                (Some(_), None) => ChangeKind::Removed,
                (Some(a), Some(b)) if a != b => ChangeKind::Modified,
                _ => continue,
            };
            changes.push(Change {
                kind,
                section,
                name: name.clone(),
            });
        }
    }
    WorkspaceDiff { changes }
}
