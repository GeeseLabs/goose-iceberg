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
use std::collections::BTreeSet;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;

pub use roaring::RoaringTreemap as Roaring64Bitmap;
use serde::Deserialize;
use serde::Serialize;

use crate::error::Context;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::ensure;

pub type Vectors = BTreeMap<String, Roaring64Bitmap>;

/// 4-byte Apache Iceberg Puffin v1 magic header/footer prefix (`"PFA1"`).
pub const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";
/// 4-byte big-endian Apache Iceberg v3 `deletion-vector-v1` magic (`0xD1D33964`).
pub const DV_MAGIC: [u8; 4] = 0xD1D33964u32.to_be_bytes();
/// Smallest valid Puffin v1 container byte length (4-byte header + 4-byte footer magic + 12-byte
/// tail).
pub const MIN_PUFFIN_FILE_SIZE: u64 = 20;
/// Default upper bound (`256 MiB`) for a single `deletion-vector-v1` blob read into memory.
pub const MAX_DV_BLOB_BYTES: usize = 256 * 1024 * 1024;
/// Default upper bound (`64 MiB`) for an uncompressed Puffin footer payload read into memory.
pub const DEFAULT_MAX_FOOTER_BYTES: u64 = 64 * 1024 * 1024;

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

/// Descriptor for a single `deletion-vector-v1` blob written inside an Iceberg v3 Puffin file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenDeletionVector {
    pub referenced_data_file: String,
    pub content_offset: i64,
    pub content_size_in_bytes: i64,
    pub cardinality: u64,
}

/// Validated byte range `[offset, end)` (`size = end - offset`) of a Puffin deletion-vector blob.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidatedDvRange {
    pub offset: u64,
    pub size: usize,
    pub end: u64,
}

fn append_dv_blob(data: &mut Vec<u8>, path: &str, dv: &Roaring64Bitmap) -> Result<Blob> {
    ensure!(
        !path.is_empty() && dv.max().is_none_or(|p| p <= i64::MAX as u64),
        SpecErrorKind::InvalidPuffin,
        "invalid reference or position"
    );
    let offset = data.len();
    let len = u32::try_from(4 + dv.serialized_size())
        .map_err(|_| SpecError::puffin("deletion vector payload exceeds u32"))?;
    data.extend(len.to_be_bytes());
    data.extend(DV_MAGIC);
    dv.serialize_into(&mut *data)?;
    data.extend(crc32fast::hash(&data[offset + 4..]).to_be_bytes());
    Ok(Blob {
        kind: "deletion-vector-v1".into(),
        compression_codec: None,
        fields: vec![crate::POS_ID],
        snapshot_id: -1,
        sequence_number: -1,
        offset,
        length: data.len() - offset,
        properties: [
            ("referenced-data-file".into(), path.to_owned()),
            ("cardinality".into(), dv.len().to_string()),
        ]
        .into(),
    })
}

fn finish_puffin_container(mut data: Vec<u8>, blobs: Vec<Blob>) -> Result<Vec<u8>> {
    data.extend(PUFFIN_MAGIC);
    let json =
        serde_json::to_vec(&Footer { blobs }).map_err(|e| SpecError::puffin(e.to_string()))?;
    data.extend(&json);
    let json_len =
        u32::try_from(json.len()).map_err(|_| SpecError::puffin("Puffin footer exceeds u32"))?;
    data.extend(json_len.to_le_bytes());
    data.extend([0; 4]);
    data.extend(PUFFIN_MAGIC);
    Ok(data)
}

/// Encode a single `deletion-vector-v1` binary blob (`[be32 len][0xD1D33964][Roaring64][be32
/// crc32]`) without wrapping it in a Puffin container.
pub fn write_vector(dv: &Roaring64Bitmap) -> Result<Vec<u8>> {
    ensure!(
        dv.max().is_none_or(|p| p <= i64::MAX as u64),
        SpecErrorKind::InvalidPuffin,
        "deletion vector row positions must fit in a non-negative i64"
    );
    let mut out = Vec::with_capacity(12 + dv.serialized_size());
    let len = u32::try_from(4 + dv.serialized_size())
        .map_err(|_| SpecError::puffin("deletion vector payload exceeds u32"))?;
    out.extend(len.to_be_bytes());
    out.extend(DV_MAGIC);
    dv.serialize_into(&mut out)?;
    out.extend(crc32fast::hash(&out[4..]).to_be_bytes());
    Ok(out)
}

/// Encode 64-bit row positions directly into a standalone `deletion-vector-v1` binary blob.
pub fn encode_vector_positions(positions: &[u64]) -> Result<Vec<u8>> {
    let bitmap: Roaring64Bitmap = positions.iter().copied().collect();
    write_vector(&bitmap)
}

pub fn write_puffin(vectors: &Vectors) -> Result<Vec<u8>> {
    Ok(write_puffin_with_descriptors(vectors)?.0)
}

/// Encode a [`Vectors`] map into a Puffin v1 container and return its bytes paired with each
/// blob's [`WrittenDeletionVector`] descriptor in a single pass.
pub fn write_puffin_with_descriptors(
    vectors: &Vectors,
) -> Result<(Vec<u8>, Vec<WrittenDeletionVector>)> {
    let mut data = PUFFIN_MAGIC.to_vec();
    let mut blobs = Vec::with_capacity(vectors.len());
    let mut written = Vec::with_capacity(vectors.len());
    for (path, dv) in vectors {
        let blob = append_dv_blob(&mut data, path, dv)?;
        let content_offset = i64::try_from(blob.offset)
            .map_err(|_| SpecError::puffin("Puffin DV offset exceeds i64"))?;
        let content_size_in_bytes = i64::try_from(blob.length)
            .map_err(|_| SpecError::puffin("Puffin DV length exceeds i64"))?;
        written.push(WrittenDeletionVector {
            referenced_data_file: path.clone(),
            content_offset,
            content_size_in_bytes,
            cardinality: dv.len(),
        });
        blobs.push(blob);
    }
    Ok((finish_puffin_container(data, blobs)?, written))
}

/// Encode ordered `(referenced_data_file, deleted_row_positions)` pairs into a spec-compliant
/// Puffin v1 container in caller order, skipping empty position slices and rejecting duplicate
/// non-empty data file references or positions exceeding `i64::MAX`.
pub fn encode_deletion_vectors<'a, I, S, P>(
    deletes_by_file: I,
) -> Result<(Vec<u8>, Vec<WrittenDeletionVector>)>
where
    I: IntoIterator<Item = (S, P)>,
    S: AsRef<str>,
    P: AsRef<[u64]> + 'a,
{
    let mut seen = BTreeSet::new();
    let mut data = PUFFIN_MAGIC.to_vec();
    let mut blobs = Vec::new();
    let mut written = Vec::new();

    for (reference, positions) in deletes_by_file {
        let reference = reference.as_ref();
        let positions = positions.as_ref();
        if positions.is_empty() {
            continue;
        }
        ensure!(
            !reference.is_empty(),
            SpecErrorKind::InvalidPuffin,
            "Deletion vector referenced-data-file cannot be empty"
        );
        ensure!(
            seen.insert(reference.to_owned()),
            SpecErrorKind::InvalidPuffin,
            "More than one deletion vector references the same data file"
        );
        if positions.iter().any(|&pos| pos > i64::MAX as u64) {
            return Err(SpecError::puffin(
                "Deletion vector row positions must fit in a non-negative i64",
            ));
        }
        let bitmap: Roaring64Bitmap = positions.iter().copied().collect();
        let cardinality = bitmap.len();
        let blob = append_dv_blob(&mut data, reference, &bitmap)?;
        let content_offset = i64::try_from(blob.offset)
            .map_err(|_| SpecError::puffin("Puffin DV offset exceeds i64"))?;
        let content_size_in_bytes = i64::try_from(blob.length)
            .map_err(|_| SpecError::puffin("Puffin DV length exceeds i64"))?;
        written.push(WrittenDeletionVector {
            referenced_data_file: reference.to_owned(),
            content_offset,
            content_size_in_bytes,
            cardinality,
        });
        blobs.push(blob);
    }

    Ok((finish_puffin_container(data, blobs)?, written))
}

/// Validated directory entry, with an absolute blob offset.
pub type BlobMetadata = Blob;

/// Parse the final 12 bytes. Fetch the returned range (including the footer
/// magic) and pass it and the flags to [`parse_footer_payload`].
pub fn parse_footer_tail(tail: &[u8], file_len: u64) -> Result<(std::ops::Range<u64>, u32)> {
    ensure!(
        tail.len() == 12 && tail.ends_with(PUFFIN_MAGIC),
        SpecErrorKind::InvalidPuffin,
        "bad Puffin tail"
    );
    let size = u32::from_le_bytes(tail[..4].try_into()?);
    let flags = u32::from_le_bytes(tail[4..8].try_into()?);
    ensure!(
        flags == 0,
        SpecErrorKind::InvalidPuffin,
        "unsupported Puffin flags"
    );
    let start = footer_start(u64::from(size) + 4, file_len)?;
    Ok((start..file_len - 12, flags))
}

/// Like [`parse_footer_tail`], additionally enforcing an upper bound `max_footer_bytes` on the
/// uncompressed footer JSON payload size before allocating a buffer to fetch it.
pub fn parse_footer_tail_bounded(
    tail: &[u8],
    file_len: u64,
    max_footer_bytes: u64,
) -> Result<(std::ops::Range<u64>, u32)> {
    let (range, flags) = parse_footer_tail(tail, file_len)?;
    let payload_bytes = (range.end - range.start).saturating_sub(4);
    ensure!(
        payload_bytes <= max_footer_bytes,
        SpecErrorKind::InvalidPuffin,
        "Puffin footer size {payload_bytes} exceeds limit {max_footer_bytes}"
    );
    Ok((range, flags))
}

fn footer_start(len: u64, file_len: u64) -> Result<u64> {
    file_len
        .checked_sub(12)
        .and_then(|end| end.checked_sub(len))
        .filter(|start| *start >= 4)
        .ok_or_else(|| SpecError::puffin("invalid footer length"))
}

/// Validate `(content_offset, content_size_in_bytes)` against [`MAX_DV_BLOB_BYTES`].
pub fn validate_dv_bounds(
    content_offset: i64,
    content_size_in_bytes: i64,
) -> Result<ValidatedDvRange> {
    validate_dv_bounds_with_limit(content_offset, content_size_in_bytes, MAX_DV_BLOB_BYTES)
}

/// Validate `(content_offset, content_size_in_bytes)` against a caller-chosen `max_blob_bytes`
/// allocation limit.
pub fn validate_dv_bounds_with_limit(
    content_offset: i64,
    content_size_in_bytes: i64,
    max_blob_bytes: usize,
) -> Result<ValidatedDvRange> {
    let offset = u64::try_from(content_offset)
        .ok()
        .filter(|&start| start >= 4)
        .ok_or_else(|| SpecError::puffin("Invalid Puffin DV offset"))?;
    let size = usize::try_from(content_size_in_bytes)
        .ok()
        .filter(|&size| (1..=max_blob_bytes).contains(&size))
        .ok_or_else(|| SpecError::puffin("Invalid Puffin DV size"))?;
    let end = offset
        .checked_add(size as u64)
        .ok_or_else(|| SpecError::puffin("Puffin DV range overflow"))?;
    Ok(ValidatedDvRange { offset, size, end })
}

/// Validate the final 12-byte Puffin tail and confirm that a deletion-vector blob ending at
/// `blob_end` does not extend into the Puffin footer section, returning `footer_start`.
pub fn validate_file_tail_for_blob(tail: &[u8], file_len: u64, blob_end: u64) -> Result<u64> {
    let (footer_range, _) = parse_footer_tail(tail, file_len)?;
    ensure!(
        blob_end <= footer_range.start,
        SpecErrorKind::InvalidPuffin,
        "Puffin DV extends past the blob section"
    );
    Ok(footer_range.start)
}

/// Extract a validated `deletion-vector-v1` blob slice from an in-memory Puffin file buffer
/// (checking file envelope magic, tail, footer prefix magic, and blob bounds).
pub fn extract_dv_blob_from_puffin(
    file_bytes: &[u8],
    content_offset: i64,
    content_size_in_bytes: i64,
) -> Result<&[u8]> {
    let bounds = validate_dv_bounds(content_offset, content_size_in_bytes)?;
    let file_len = file_bytes.len() as u64;
    ensure!(
        file_len >= MIN_PUFFIN_FILE_SIZE,
        SpecErrorKind::InvalidPuffin,
        "Truncated Puffin file"
    );
    ensure!(
        file_bytes.starts_with(PUFFIN_MAGIC),
        SpecErrorKind::InvalidPuffin,
        "Invalid Puffin file magic"
    );
    let footer_start =
        validate_file_tail_for_blob(&file_bytes[file_bytes.len() - 12..], file_len, bounds.end)?
            as usize;
    ensure!(
        file_bytes
            .get(footer_start..footer_start + 4)
            .is_some_and(|m| m == PUFFIN_MAGIC),
        SpecErrorKind::InvalidPuffin,
        "Invalid Puffin footer prefix"
    );
    let start = bounds.offset as usize;
    file_bytes
        .get(start..start + bounds.size)
        .ok_or_else(|| SpecError::puffin("Truncated Puffin DV blob"))
}

/// Read and decode an Iceberg v3 `deletion-vector-v1` blob from any seekable reader with OOM-safe
/// bounded buffer reservation (`Vec::try_reserve_exact`).
pub fn read_dv_from_reader<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> Result<Roaring64Bitmap> {
    let bounds = validate_dv_bounds(content_offset, content_size_in_bytes)?;
    ensure!(
        file_len >= MIN_PUFFIN_FILE_SIZE,
        SpecErrorKind::InvalidPuffin,
        "Truncated Puffin file"
    );
    reader.seek(SeekFrom::Start(0))?;
    let mut magic = [0u8; 4];
    reader.read_exact(&mut magic)?;
    ensure!(
        &magic == PUFFIN_MAGIC,
        SpecErrorKind::InvalidPuffin,
        "Invalid Puffin file magic"
    );
    let mut tail = [0u8; 12];
    reader.seek(SeekFrom::Start(file_len - 12))?;
    reader.read_exact(&mut tail)?;
    let footer_start = validate_file_tail_for_blob(&tail, file_len, bounds.end)?;
    reader.seek(SeekFrom::Start(footer_start))?;
    reader.read_exact(&mut magic)?;
    ensure!(
        &magic == PUFFIN_MAGIC,
        SpecErrorKind::InvalidPuffin,
        "Invalid Puffin footer prefix"
    );
    reader.seek(SeekFrom::Start(bounds.offset))?;
    let mut blob = Vec::new();
    blob.try_reserve_exact(bounds.size)
        .map_err(|e| SpecError::puffin(format!("Could not allocate Puffin DV buffer: {e}")))?;
    reader
        .take(bounds.size as u64)
        .read_to_end(&mut blob)
        .map_err(|e| SpecError::puffin(format!("Puffin DV read failed: {e}")))?;
    ensure!(
        blob.len() == bounds.size,
        SpecErrorKind::InvalidPuffin,
        "Truncated Puffin DV blob"
    );
    read_vector(&blob)
}

pub fn puffin_blobs(bytes: &[u8]) -> Result<Vec<Blob>> {
    ensure!(
        bytes.len() as u64 >= MIN_PUFFIN_FILE_SIZE && bytes.starts_with(PUFFIN_MAGIC),
        SpecErrorKind::InvalidPuffin,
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
    ensure!(
        flags == 0,
        SpecErrorKind::InvalidPuffin,
        "unsupported Puffin flags"
    );
    let payload = footer_with_head_magic
        .strip_prefix(PUFFIN_MAGIC)
        .ok_or_else(|| SpecError::puffin("bad footer magic"))?;
    let payload_len =
        u32::try_from(payload.len()).map_err(|_| SpecError::puffin("footer length overflow"))?;
    let start = footer_start(u64::from(payload_len) + 4, file_len)?;
    let footer: Footer =
        serde_json::from_slice(payload).map_err(|e| SpecError::puffin(e.to_string()))?;
    let mut targets = BTreeSet::new();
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
            SpecErrorKind::InvalidPuffin,
            "bad blob bounds or type"
        );
        end = blob.offset + blob.length;
    }
    Ok(footer.blobs)
}

pub fn read_vector(b: &[u8]) -> Result<Roaring64Bitmap> {
    ensure!(
        b.len() >= 20
            && b.len() <= MAX_DV_BLOB_BYTES
            && b[4..8] == DV_MAGIC
            && u32::from_be_bytes(b[..4].try_into()?) as usize == b.len() - 8,
        SpecErrorKind::InvalidPuffin,
        "bad DV envelope"
    );
    let end = b.len() - 4;
    ensure!(
        crc32fast::hash(&b[4..end]).to_be_bytes() == b[end..],
        SpecErrorKind::InvalidPuffin,
        "bad DV CRC32"
    );
    let mut bitmap = &b[8..end];
    // RoaringTreemap's standard decoder accepts duplicate or unordered high
    // keys, silently replacing an earlier container. Reject them here.
    let count = u64::from_le_bytes(bitmap[..8].try_into()?);
    bitmap = &bitmap[8..];
    // Each serialized 32-bit Roaring container requires at least 4 bytes for the high key plus
    // 8 bytes for the cookie/count header (12 bytes minimum).
    ensure!(
        count <= (bitmap.len() / 12) as u64,
        SpecErrorKind::InvalidPuffin,
        "Roaring64 bucket count exceeds remaining payload bytes"
    );
    let mut buckets = Vec::with_capacity(count as usize);
    let mut previous = None;
    for _ in 0..count {
        let (key, rest) = bitmap
            .split_at_checked(4)
            .ok_or_else(|| SpecError::puffin("missing Roaring key"))?;
        let key = u32::from_le_bytes(key.try_into()?);
        ensure!(
            key <= i32::MAX as u32 && previous.is_none_or(|p| p < key),
            SpecErrorKind::InvalidPuffin,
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
        SpecErrorKind::InvalidPuffin,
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
        let blob = self
            .blobs
            .get(&offset)
            .context("unknown DV offset")
            .map_err(|e| e.with_kind(SpecErrorKind::InvalidPuffin))?;
        ensure!(
            blob.length as u64 == length
                && blob.properties["referenced-data-file"] == path
                && blob.properties["cardinality"] == count.to_string(),
            SpecErrorKind::InvalidPuffin,
            "DV descriptor mismatch"
        );
        let dv = read_vector(&self.bytes[blob.offset..blob.offset + blob.length])?;
        ensure!(
            dv.len() == count,
            SpecErrorKind::InvalidPuffin,
            "DV cardinality mismatch"
        );
        Ok(dv)
    }
}
