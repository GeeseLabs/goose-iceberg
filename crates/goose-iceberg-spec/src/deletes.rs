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

//! Apply sequence, partition and target constraints before reading row masks.
use std::collections::BTreeSet;

use crate::Entry;
use crate::Field;
use crate::TableMetadata;
use crate::error::Result;
use crate::error::SpecErrorKind;
use crate::error::ensure;
use crate::location::object_key;
use crate::puffin::Roaring64Bitmap;

pub fn equality_fields(table: &TableMetadata, ids: &[i32]) -> Result<Vec<Field>> {
    let mut seen = BTreeSet::new();
    ensure!(
        !ids.is_empty(),
        SpecErrorKind::InvalidDelete,
        "empty equality IDs"
    );
    ids.iter()
        .map(|id| {
            let f = table.historical_field(*id)?;
            ensure!(
                seen.insert(id)
                    && f.ty.as_primitive().is_some_and(|ty| !matches!(
                        ty,
                        "double" | "float" | "unknown" | "variant"
                    )),
                SpecErrorKind::InvalidDelete,
                "invalid equality ID"
            );
            Ok(f.clone())
        })
        .collect()
}

pub fn applies(data: &Entry, delete: &Entry) -> Result<bool> {
    ensure!(
        data.content == 0 && matches!(delete.content, 1 | 2),
        SpecErrorKind::InvalidDelete,
        "expected data and delete"
    );
    let same = data.spec_id == delete.spec_id && data.partition == delete.partition;
    if delete.content == 2 {
        return Ok(data.sequence < delete.sequence && (same || delete.partition.is_empty()));
    }
    if let Some(path) = &delete.reference
        && object_key(path)? != object_key(&data.path)?
    {
        return Ok(false);
    }
    Ok(same && data.sequence <= delete.sequence)
}

/// One file's delete plan. Equality keys still apply when a DV supersedes positions.
pub fn plan<'a>(
    data: &Entry,
    deletes: impl IntoIterator<Item = &'a Entry>,
) -> Result<Vec<&'a Entry>> {
    let mut matches = Vec::new();
    let mut vector = false;
    for d in deletes {
        if !applies(data, d)? {
            continue;
        }
        if d.offset.is_some() {
            ensure!(
                !vector && d.content == 1 && d.reference.is_some(),
                SpecErrorKind::InvalidDelete,
                "invalid or duplicate deletion vector"
            );
            vector = true;
        }
        matches.push(d);
    }
    if vector {
        matches.retain(|d| d.content == 2 || d.offset.is_some())
    }
    Ok(matches)
}

pub fn add_position(mask: &mut Roaring64Bitmap, pos: i64, rows: u64) -> Result<()> {
    let p = u64::try_from(pos)?;
    ensure!(
        p < rows,
        SpecErrorKind::InvalidDelete,
        "position outside file"
    );
    mask.insert(p);
    Ok(())
}
