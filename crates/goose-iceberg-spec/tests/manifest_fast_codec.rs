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

/// G-Cliff-1 counterexample:
/// `encode_list` previously rejected any manifest list whose uncompressed body exceeded 16 MiB
/// (`list.0.len() <= 16 << 20`). Chunked Deflate encoding (4,096 records / 8 MiB per block) must
/// encode and decode > 16 MiB uncompressed manifest lists cleanly.
#[test]
fn encode_list_chunked_deflate_exceeds_16_mib_uncompressed() -> Result<()> {
    let snap = Snapshot {
        snapshot_id: 1,
        sequence_number: 1,
        parent_snapshot_id: None,
        timestamp_ms: 1,
        schema_id: Some(0),
        first_row_id: Some(0),
        added_rows: Some(10_000),
        summary: [("operation".into(), "append".into())].into(),
        manifest_list: "s3://lake/t/metadata/list-big.avro".into(),
    };
    let pad = "x".repeat(2000);
    // 10,000 manifests × ~2 KiB path ≈ 20 MiB uncompressed (> 16 MiB old hard cap) and > 4,096
    // records (spans >= 3 Deflate blocks).
    let manifests: Vec<ManifestFile> = (0..10_000u64)
        .map(|i| ManifestFile {
            manifest_path: format!("s3://lake/t/metadata/{pad}/m-{i:06}.avro"),
            manifest_length: 1024,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: 1,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            first_row_id: Some(i),
            partitions: None,
            key_metadata: None,
        })
        .collect();
    let marker = *b"list-chunked-ok!";
    let bytes = encode_list(&snap, &manifests, marker)?;
    assert!(bytes.windows(7).any(|w| w == b"deflate"));
    let markers = bytes.windows(16).filter(|w| *w == marker).count();
    assert!(
        markers >= 4,
        "expected >= 3 data blocks + header sync marker, got {markers}"
    );

    let decoded = decode_list(&snap, &bytes)?;
    assert_eq!(decoded.len(), manifests.len());
    assert_eq!(decoded[0], manifests[0]);
    assert_eq!(decoded[9_999], manifests[9_999]);

    let raw_decoded = raw::decode_manifest_list(&bytes)?;
    assert_eq!(raw_decoded.len(), manifests.len());
    assert_eq!(
        raw_decoded[9_999].manifest_path,
        manifests[9_999].manifest_path
    );
    assert_eq!(
        apache_avro::Reader::new(&bytes[..])?.count(),
        manifests.len()
    );

    // Empty manifest list emits 0 data blocks and round-trips through all 3 decoders.
    let empty_snap = Snapshot {
        added_rows: Some(0),
        ..snap.clone()
    };
    let empty_bytes = encode_list(&empty_snap, &[], marker)?;
    assert_eq!(empty_bytes.windows(16).filter(|w| *w == marker).count(), 1);
    assert!(decode_list(&empty_snap, &empty_bytes)?.is_empty());
    assert!(raw::decode_manifest_list(&empty_bytes)?.is_empty());
    assert_eq!(apache_avro::Reader::new(&empty_bytes[..])?.count(), 0);

    // Exact 4,096 record-count boundary (short paths, total well under 8 MiB) produces exactly
    // 1 data block (+ 1 header marker = 2 markers, no empty trailing block), including optional
    // `partitions` and `key_metadata`, plus CRC32.
    let mut boundary: Vec<ManifestFile> = (0..4096u64)
        .map(|i| ManifestFile {
            manifest_path: format!("s3://lake/t/metadata/m-{i:06}.avro"),
            ..manifests[i as usize].clone()
        })
        .collect();
    boundary[0].partitions = Some(vec![PartitionFieldSummary {
        contains_null: false,
        contains_nan: Some(false),
        lower_bound: Some(vec![1]),
        upper_bound: Some(vec![2]),
    }]);
    boundary[4095].key_metadata = Some(vec![0xAB, 0xCD]);
    let mut b_snap = Snapshot {
        added_rows: Some(4096),
        ..snap
    };
    let b_bytes = encode_list(&b_snap, &boundary, marker)?;
    assert_eq!(
        b_bytes.windows(16).filter(|w| *w == marker).count(),
        2,
        "exact 4,096 boundary must emit exactly 1 data block with no empty trailing block"
    );
    b_snap.summary.insert(
        "gooseflow.manifest-crc32".into(),
        crc32fast::hash(&b_bytes).to_string(),
    );
    assert_eq!(encode_list(&b_snap, &boundary, marker)?, b_bytes);
    assert_eq!(decode_list(&b_snap, &b_bytes)?, boundary);
    Ok(())
}
