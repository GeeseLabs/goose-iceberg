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

// Derived from GooseFlow (Copyright 2026 GooseFlow Developers, Apache-2.0).
// Adapted for GooseFlow from postberg-iceberg (Copyright 2026 Postberg Developers, Apache-2.0).
use std::collections::BTreeMap;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
pub use roaring::RoaringTreemap as Roaring64Bitmap;
use serde::Deserialize;
use serde::Serialize;
pub type Vectors = BTreeMap<String, Roaring64Bitmap>;
const MAGIC: &[u8; 4] = b"PFA1";
const DV_MAGIC: [u8; 4] = 0xD1D33964u32.to_be_bytes();

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Blob {
    #[serde(rename = "type")]
    kind: String,
    #[serde(
        default,
        alias = "codec",
        alias = "compression",
        skip_serializing_if = "Option::is_none"
    )]
    compression_codec: Option<String>,
    fields: Vec<i32>,
    snapshot_id: i64,
    sequence_number: i64,
    pub offset: usize,
    pub length: usize,
    pub properties: BTreeMap<String, String>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Footer {
    blobs: Vec<Blob>,
}

pub fn write_puffin(vectors: &Vectors) -> Result<Vec<u8>> {
    let mut data = MAGIC.to_vec();
    let mut blobs = Vec::new();
    for (path, dv) in vectors {
        ensure!(
            !path.is_empty() && dv.max().is_none_or(|p| p <= i64::MAX as u64),
            "invalid reference or position"
        );
        let offset = data.len();
        let len = u32::try_from(4 + dv.serialized_size())?;
        data.extend(len.to_be_bytes());
        data.extend(DV_MAGIC);
        dv.serialize_into(&mut data)?;
        data.extend(crc32fast::hash(&data[offset + 4..]).to_be_bytes());
        blobs.push(Blob {
            kind: "deletion-vector-v1".into(),
            compression_codec: None,
            fields: vec![crate::POS_ID],
            snapshot_id: -1,
            sequence_number: -1,
            offset,
            length: data.len() - offset,
            properties: [
                ("referenced-data-file".into(), path.clone()),
                ("cardinality".into(), dv.len().to_string()),
            ]
            .into(),
        });
    }
    data.extend(MAGIC);
    let json = serde_json::to_vec(&Footer { blobs })?;
    data.extend(&json);
    data.extend(u32::try_from(json.len())?.to_le_bytes());
    data.extend([0; 4]);
    data.extend(MAGIC);
    Ok(data)
}
/// Validated directory entry, with an absolute blob offset.
pub type BlobMetadata = Blob;

/// Parse the final 12 bytes. Fetch the returned range (including the footer
/// magic) and pass it and the flags to [`parse_footer_payload`].
pub fn parse_footer_tail(tail: &[u8], file_len: u64) -> Result<(std::ops::Range<u64>, u32)> {
    ensure!(tail.len() == 12 && tail.ends_with(MAGIC), "bad Puffin tail");
    let size = u32::from_le_bytes(tail[..4].try_into()?);
    let flags = u32::from_le_bytes(tail[4..8].try_into()?);
    ensure!(flags == 0, "unsupported Puffin flags");
    let start = footer_start(u64::from(size) + 4, file_len)?;
    Ok((start..file_len - 12, flags))
}

fn footer_start(len: u64, file_len: u64) -> Result<u64> {
    file_len
        .checked_sub(12)
        .and_then(|end| end.checked_sub(len))
        .filter(|start| *start >= 4)
        .context("invalid footer length")
}

pub fn puffin_blobs(bytes: &[u8]) -> Result<Vec<Blob>> {
    ensure!(
        bytes.len() >= 20 && bytes.starts_with(MAGIC),
        "bad Puffin envelope"
    );
    let len = bytes.len() as u64;
    let (range, flags) = parse_footer_tail(&bytes[bytes.len() - 12..], len)?;
    parse_footer_payload(&bytes[range.start as usize..range.end as usize], flags, len)
}

/// Validate the uncompressed footer and directory without reading blob data.
pub fn parse_footer_payload(
    footer_with_head_magic: &[u8],
    flags: u32,
    file_len: u64,
) -> Result<Vec<BlobMetadata>> {
    ensure!(flags == 0, "unsupported Puffin flags");
    let payload = footer_with_head_magic
        .strip_prefix(MAGIC)
        .context("bad footer magic")?;
    let start = footer_start(u64::from(u32::try_from(payload.len())?) + 4, file_len)?;
    let footer: Footer = serde_json::from_slice(payload)?;
    let mut targets = std::collections::BTreeSet::new();
    let mut end = 4;
    for blob in &footer.blobs {
        ensure!(
            blob.kind == "deletion-vector-v1"
                && blob.fields == [crate::POS_ID]
                && blob.snapshot_id == -1
                && blob.sequence_number == -1
                && blob.compression_codec.is_none()
                && blob
                    .properties
                    .get("referenced-data-file")
                    .is_some_and(|p| !p.is_empty() && targets.insert(p))
                && !blob.properties.contains_key("compression-codec")
                && blob
                    .properties
                    .get("cardinality")
                    .is_some_and(|v| v.parse::<u64>().is_ok_and(|n| n.to_string() == *v))
                && blob.length >= 20
                && blob.offset >= end
                && blob
                    .offset
                    .checked_add(blob.length)
                    .is_some_and(|n| n as u64 <= start),
            "bad blob bounds or type"
        );
        end = blob.offset + blob.length;
    }
    Ok(footer.blobs)
}
pub fn read_vector(b: &[u8]) -> Result<Roaring64Bitmap> {
    ensure!(
        b.len() >= 20
            && b[4..8] == DV_MAGIC
            && u32::from_be_bytes(b[..4].try_into()?) as usize == b.len() - 8,
        "bad DV envelope"
    );
    let end = b.len() - 4;
    ensure!(
        crc32fast::hash(&b[4..end]).to_be_bytes() == b[end..],
        "bad DV CRC32"
    );
    let mut bitmap = &b[8..end];
    // RoaringTreemap's standard decoder accepts duplicate or unordered high
    // keys, silently replacing an earlier container. Reject them here.
    let mut buckets = Vec::new();
    let mut previous = None;
    let count = u64::from_le_bytes(bitmap[..8].try_into()?);
    bitmap = &bitmap[8..];
    for _ in 0..count {
        let (key, rest) = bitmap.split_at_checked(4).context("missing Roaring key")?;
        let key = u32::from_le_bytes(key.try_into()?);
        ensure!(
            key <= i32::MAX as u32 && previous.is_none_or(|p| p < key),
            "invalid Roaring key"
        );
        previous = Some(key);
        bitmap = rest;
        let bucket = roaring::RoaringBitmap::deserialize_from(&mut bitmap)?;
        buckets.push((key, bucket));
    }
    let dv = Roaring64Bitmap::from_bitmaps(buckets);
    ensure!(
        bitmap.is_empty() && dv.max().is_none_or(|p| p <= i64::MAX as u64),
        "invalid Roaring64 payload"
    );
    Ok(dv)
}
pub fn checked_vector(
    bytes: &[u8],
    path: &str,
    offset: u64,
    length: u64,
    count: u64,
) -> Result<Roaring64Bitmap> {
    VectorIndex::new(bytes)?.get(path, offset, length, count)
}

pub struct VectorIndex<'a> {
    bytes: &'a [u8],
    blobs: BTreeMap<u64, Blob>,
}
impl<'a> VectorIndex<'a> {
    pub fn new(bytes: &'a [u8]) -> Result<Self> {
        let blobs = puffin_blobs(bytes)?
            .into_iter()
            .map(|b| (b.offset as u64, b))
            .collect();
        Ok(Self { bytes, blobs })
    }
    pub fn get(&self, path: &str, offset: u64, length: u64, count: u64) -> Result<Roaring64Bitmap> {
        let blob = self.blobs.get(&offset).context("unknown DV offset")?;
        ensure!(
            blob.length as u64 == length
                && blob.properties["referenced-data-file"] == path
                && blob.properties["cardinality"] == count.to_string(),
            "DV descriptor mismatch"
        );
        let dv = read_vector(&self.bytes[blob.offset..blob.offset + blob.length])?;
        ensure!(dv.len() == count, "DV cardinality mismatch");
        Ok(dv)
    }
}
