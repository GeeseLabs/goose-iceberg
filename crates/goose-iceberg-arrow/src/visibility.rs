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

//! Assemble per-file visibility in two passes so a DV wins in any manifest order.
use std::collections::HashSet;

use arrow_row::RowConverter;
use arrow_row::SortField;
use arrow_select::filter::filter_record_batch;
use goose_iceberg_spec::PATH_ID;
use goose_iceberg_spec::POS_ID;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::deletes;
use goose_iceberg_spec::location::object_key;
use goose_iceberg_spec::puffin::Roaring64Bitmap;
use goose_iceberg_spec::puffin::VectorIndex;
use goose_iceberg_spec::puffin::Vectors;

use super::*;

fn position_fields() -> [Field; 2] {
    [
        Field::new(PATH_ID, "file_path", "string", true),
        Field::new(POS_ID, "pos", "long", true),
    ]
}
pub fn position_deletes(vectors: &Vectors) -> Result<Vec<u8>> {
    let mut paths = Vec::new();
    let mut positions = Vec::new();
    for (path, mask) in vectors {
        ensure!(!path.is_empty(), "empty data path");
        for pos in mask {
            paths.push(path.as_str());
            positions.push(i64::try_from(pos)?);
        }
    }
    write_parquet(&RecordBatch::try_new(
        arrow_schema(&position_fields())?,
        vec![
            Arc::new(StringArray::from(paths)),
            Arc::new(Int64Array::from(positions)),
        ],
    )?)
}

pub fn read_positions(bytes: Bytes, delete: &Entry) -> Result<Vectors> {
    ensure!(
        delete.content == 1 && delete.offset.is_none() && delete.length.is_none(),
        "expected a position delete file"
    );
    let mut out = Vectors::new();
    let reference = delete.reference.as_deref().map(object_key).transpose()?;
    for batch in read_parquet(bytes, delete, &position_fields())? {
        let paths = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("invalid path")?;
        let positions = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("invalid position")?;
        for i in 0..batch.num_rows() {
            let path = object_key(paths.value(i))?;
            ensure!(
                reference.as_ref().is_none_or(|r| *r == path),
                "wrong delete target"
            );
            out.entry(paths.value(i).to_owned())
                .or_default()
                .insert(positions.value(i).try_into()?);
        }
    }
    Ok(out)
}

struct Equality<'a> {
    delete: &'a Entry,
    fields: Vec<Field>,
    converter: RowConverter,
    keys: HashSet<Vec<u8>>,
}
impl<'a> Equality<'a> {
    fn new(table: &TableMetadata, delete: &'a Entry, bytes: Bytes) -> Result<Self> {
        let fields = deletes::equality_fields(table, &delete.equality_ids)?;
        let converter = RowConverter::new(
            arrow_schema(&fields)?
                .fields()
                .iter()
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )?;
        let mut keys = HashSet::new();
        for batch in read_parquet(bytes, delete, &fields)? {
            for row in converter.convert_columns(batch.columns())?.iter() {
                keys.insert(row.as_ref().to_vec());
            }
        }
        Ok(Self {
            delete,
            fields,
            converter,
            keys,
        })
    }
    fn apply(&self, file: &Entry, bytes: Bytes, mask: &mut Roaring64Bitmap) -> Result<()> {
        if !deletes::applies(file, self.delete)? {
            return Ok(());
        }
        let mut pos = 0;
        for batch in read_parquet(bytes, file, &self.fields)? {
            for row in self.converter.convert_columns(batch.columns())?.iter() {
                if self.keys.contains(row.as_ref()) {
                    mask.insert(pos);
                }
                pos += 1;
            }
        }
        Ok(())
    }
}

/// Read each live object once. Pass a projection including lineage_fields()
/// when materializing a v3 rewrite to preserve physical IDs across compaction.
pub fn scan(
    table: &TableMetadata,
    entries: &[Entry],
    fields: &[Field],
    mut get: impl FnMut(&str) -> Result<Bytes>,
) -> Result<Vec<RecordBatch>> {
    let mut data = BTreeMap::new();
    let mut groups = BTreeMap::<String, Vec<&Entry>>::new();
    let mut masks = Vectors::new();
    let mut vectors = BTreeSet::new();
    let mut equalities = Vec::new();
    for e in entries {
        let key = object_key(&e.path)?;
        if e.content == 0 {
            ensure!(data.insert(key.clone(), e).is_none(), "duplicate data file");
            masks.insert(key, Roaring64Bitmap::new());
        } else {
            groups.entry(key).or_default().push(e)
        }
    }
    for (key, group) in &groups {
        ensure!(!data.contains_key(key), "mixed object roles");
        let first = group[0];
        if group.iter().all(|e| e.offset.is_none()) {
            ensure!(group.len() == 1, "duplicate delete file");
            continue;
        }
        ensure!(table.format() == 3, "DV requires v3");
        let bytes = get(&first.path)?;
        let index = VectorIndex::new(&bytes)?;
        for d in group {
            ensure!(
                d.content == 1 && bytes.len() as u64 == d.size,
                "invalid Puffin descriptor"
            );
            let reference = d.reference.as_deref().context("missing DV reference")?;
            let path = object_key(reference)?;
            let file = data.get(&path).context("missing DV target")?;
            ensure!(
                deletes::applies(file, d)? && vectors.insert(path.clone()),
                "duplicate, stale or mismatched DV"
            );
            let mask = index.get(
                reference,
                d.offset.context("missing offset")?,
                d.length.context("missing length")?,
                d.count,
            )?;
            ensure!(mask.max().is_none_or(|n| n < file.count), "DV outside file");
            masks.insert(path, mask);
        }
    }
    for group in groups.values() {
        let d = group[0];
        if d.offset.is_some() {
            continue;
        }
        let bytes = get(&d.path)?;
        match d.content {
            1 => {
                for (path, mask) in read_positions(bytes, d)? {
                    let key = object_key(&path)?;
                    if let Some(file) = data.get(&key)
                        && !vectors.contains(&key)
                        && deletes::applies(file, d)?
                    {
                        ensure!(
                            mask.max().is_none_or(|n| n < file.count),
                            "position outside file"
                        );
                        *masks.get_mut(&key).unwrap() |= mask;
                    }
                }
            }
            2 => equalities.push(Equality::new(table, d, bytes)?),
            _ => bail!("unknown content"),
        }
    }
    let mut output = Vec::new();
    for (key, file) in data {
        let bytes = get(&file.path)?;
        let mask = masks.get_mut(&key).unwrap();
        for equality in &equalities {
            equality.apply(file, bytes.clone(), mask)?
        }
        let batches = read_parquet(bytes, file, fields)?;
        if mask.is_empty() {
            output.extend(batches);
            continue;
        }
        let mut pos = 0;
        for batch in batches {
            let end = pos + batch.num_rows() as u64;
            let keep = BooleanArray::from_iter((pos..end).map(|p| Some(!mask.contains(p))));
            output.push(filter_record_batch(&batch, &keep)?);
            pos = end;
        }
    }
    Ok(output)
}
