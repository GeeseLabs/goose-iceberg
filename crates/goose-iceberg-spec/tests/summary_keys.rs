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

use std::collections::BTreeSet;

use goose_iceberg_spec::Field;
use goose_iceberg_spec::HEALTH_SUMMARY_KEYS;
use goose_iceberg_spec::IcebergType;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;
use goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY;
use goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
use goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
use goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::decode_bound;
use goose_iceberg_spec::deletes::equality_fields;
use goose_iceberg_spec::summary;
use goose_iceberg_spec::transform::Transform;
use serde_json::json;

#[test]
fn canonical_snapshot_summary_keys_match_contract() {
    assert_eq!(SUMMARY_SMALL_DATA_FILES, "goose.small_data_files");
    assert_eq!(SUMMARY_PUFFIN_DV_FILES, "goose.puffin_dv_files");
    assert_eq!(SUMMARY_DELETE_ROW_RATIO, "goose.delete_row_ratio");
    assert_eq!(SUMMARY_UNCLUSTERED_BYTES, "goose.unclustered_bytes");
    assert_eq!(SUMMARY_IDEMPOTENCY_KEY, "goose.idempotency_key");

    assert_eq!(summary::SMALL_DATA_FILES, SUMMARY_SMALL_DATA_FILES);
    assert_eq!(summary::PUFFIN_DV_FILES, SUMMARY_PUFFIN_DV_FILES);
    assert_eq!(summary::DELETE_ROW_RATIO, SUMMARY_DELETE_ROW_RATIO);
    assert_eq!(summary::UNCLUSTERED_BYTES, SUMMARY_UNCLUSTERED_BYTES);
    assert_eq!(summary::IDEMPOTENCY_KEY, SUMMARY_IDEMPOTENCY_KEY);

    assert_eq!(
        HEALTH_SUMMARY_KEYS,
        [
            "goose.small_data_files",
            "goose.puffin_dv_files",
            "goose.delete_row_ratio",
            "goose.unclustered_bytes",
        ]
    );
    assert_eq!(summary::ALL_KEYS.len(), 5);
    let unique: BTreeSet<&str> = summary::ALL_KEYS.into_iter().collect();
    assert_eq!(unique.len(), 5);
    assert!(unique.contains(SUMMARY_IDEMPOTENCY_KEY));
}

#[test]
fn iceberg_v3_variant_type_validation_and_exclusions() -> anyhow::Result<()> {
    let table = TableMetadata::new(
        3,
        "a865af03-c178-4d48-87b3-97a230841462",
        "s3://lake/events",
        0,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "payload", "variant", false),
            Field::new(3, "required_payload", "variant", true),
        ],
    )?;
    let parsed = TableMetadata::parse(&table.to_bytes()?)?;
    assert_eq!(parsed.historical_field(2)?.ty, "variant");
    assert_eq!(
        parsed.historical_field(2)?.default_literal()?,
        Literal::Null
    );

    // Non-null defaults on variant are rejected cleanly (not as invalid decimal).
    let mut bad_default = Field::new(2, "payload", "variant", false);
    bad_default.initial_default = json!({"k": 1});
    let err = bad_default.default_literal().unwrap_err();
    assert!(err.to_string().contains("variant"), "{err}");

    // Variant cannot be an identifier field.
    let mut schema = Schema::new(
        0,
        vec![
            Field::new(1, "id", "long", true),
            Field::new(2, "payload", "variant", true),
        ],
    );
    schema.identifier_field_ids = vec![1];
    schema.validate()?;
    schema.identifier_field_ids = vec![2];
    assert!(schema.validate().is_err());

    // Variant is excluded from all partition transforms.
    let variant_ty = IcebergType::from("variant");
    for transform in [
        Transform::Identity,
        Transform::Void,
        Transform::Bucket(16),
        Transform::Truncate(8),
        Transform::Year,
        Transform::Month,
        Transform::Day,
        Transform::Hour,
    ] {
        assert!(
            !transform.supports(&variant_ty),
            "variant must not support {transform:?}"
        );
    }

    // Variant is excluded from equality-delete keys and manifest bounds.
    assert!(equality_fields(&parsed, &[1]).is_ok());
    assert!(equality_fields(&parsed, &[2]).is_err());
    assert_eq!(decode_bound(b"abc", "variant"), None);
    Ok(())
}
