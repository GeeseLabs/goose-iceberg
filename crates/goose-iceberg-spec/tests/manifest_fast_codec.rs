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

use anyhow::Result;
use apache_avro::Codec;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest::*;

#[test]
fn deflate_blocks_round_trip_and_reject_oversized_output() -> Result<()> {
    let table = TableMetadata::new(
        3,
        "75571def-3975-4f2e-aa05-6c6c2c553372",
        "s3://lake/t",
        0,
        &[Field::new(1, "id", "long", true)],
    )?;
    let mut snap = Snapshot {
        snapshot_id: 1,
        sequence_number: 1,
        parent_snapshot_id: None,
        timestamp_ms: 1,
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
        summary: [("operation".into(), "append".into())].into(),
        manifest_list: "list".into(),
    };
    let mut entries: Vec<_> = (0..4097)
        .map(|i| Entry {
            path: format!("s3://lake/t/data/{i}"),
            size: 64,
            count: 1,
            snapshot: 1,
            sequence: 1,
            file_sequence: 1,
            ..Entry::default()
        })
        .collect();
    entries[4096]
        .stats
        .lower_bounds
        .insert(1, 42i64.to_le_bytes().into());
    let marker = *b"manifest-block!!";
    let (mut m, bytes) = encode_manifest(&table, &snap, "m".into(), &entries, &[], marker)?;
    assert!(bytes.windows(7).any(|b| b == b"deflate"));
    let markers: Vec<_> = bytes
        .windows(16)
        .enumerate()
        .filter_map(|(i, b)| (b == marker).then_some(i))
        .collect();
    assert_eq!(markers.len(), 3);
    let (_, raw) = raw::decode_manifest(&bytes)?;
    assert_eq!(raw.len(), 4097);
    for (row, entry) in raw.iter().zip(&entries) {
        assert_eq!(row.data_file.file_path, entry.path);
    }
    m.key_metadata = Some(vec![1, 2, 3]);
    let mut list = [m];
    allocate_list(&table, &mut snap, &mut list)?;
    let list_bytes = encode_list(&snap, &list, [2; 16])?;
    assert_eq!(decode_list(&snap, &list_bytes)?, list);
    let mut malformed = bytes[..markers[0] + 16].to_vec();
    let decoded = decode_with_writers(&table, &snap, &list_bytes, &[("m".into(), bytes)].into())?;
    for (i, entry) in entries.iter_mut().enumerate() {
        entry.first_row = Some(i as u64);
    }
    assert_eq!(decoded.entries, entries);

    let mut oversized = vec![0; (64 << 20) + 1];
    Codec::Deflate(Default::default()).compress(&mut oversized)?;
    malformed.push(2);
    let mut len = oversized.len() << 1;
    while len >= 128 {
        malformed.push(len as u8 | 128);
        len >>= 7;
    }
    malformed.push(len as u8);
    malformed.extend(oversized);
    malformed.extend(marker);
    let error = raw::decode_manifest(&malformed).unwrap_err().to_string();
    assert!(
        error.contains("67108864") || error.contains("64 MiB"),
        "{error}"
    );
    Ok(())
}

#[test]
fn raw_deflate_handles_empty_and_multi_block_manifests() -> Result<()> {
    let empty_bytes = raw::encode_manifest(&[], &[], 3, &[("content", "data".into())])?;
    let (header, decoded) = raw::decode_manifest(&empty_bytes)?;
    assert!(decoded.is_empty());
    assert_eq!(
        header.metadata.get("avro.codec").map(Vec::as_slice),
        Some(b"deflate".as_slice())
    );
    let avro_reader = apache_avro::Reader::new(&empty_bytes[..])?;
    assert_eq!(avro_reader.count(), 0);

    let entries: Vec<_> = (0..4097)
        .map(|i| raw::RawManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: Some(i),
            data_file: raw::RawDataFile {
                content: 0,
                file_path: format!("s3://lake/t/data/{i}.parquet"),
                file_format: "PARQUET".into(),
                record_count: 1,
                file_size_in_bytes: 64,
                ..raw::RawDataFile::default()
            },
        })
        .collect();
    let multi_bytes = raw::encode_manifest(&entries, &[], 3, &[("content", "data".into())])?;
    let (_, decoded_multi) = raw::decode_manifest(&multi_bytes)?;
    assert_eq!(decoded_multi.len(), 4097);
    assert_eq!(
        decoded_multi[0].data_file.file_path,
        "s3://lake/t/data/0.parquet"
    );
    assert_eq!(
        decoded_multi[4096].data_file.file_path,
        "s3://lake/t/data/4096.parquet"
    );
    let avro_reader = apache_avro::Reader::new(&multi_bytes[..])?;
    assert_eq!(avro_reader.count(), 4097);
    Ok(())
}
