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

use std::collections::BTreeMap;

use anyhow::Result;
use goose_iceberg_spec::DEFAULT_SQL_DIALECT;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::VIEW_FORMAT_VERSION;
use goose_iceberg_spec::ViewMetadata;
use goose_iceberg_spec::ViewRepresentation;
use goose_iceberg_spec::ViewVersion;
use goose_iceberg_spec::ViewVersionLogEntry;
use serde_json::Value;

const VIEW_UUID: &str = "fa6506c3-7681-40c8-86dc-e36561f83385";

fn sample_schema(schema_id: i32) -> Schema {
    Schema::new(
        schema_id,
        vec![
            Field::new(1, "event_count", "int", false),
            Field::new(2, "event_date", "date", false),
        ],
    )
}

#[test]
fn view_spec_v1_json_roundtrip_and_wire_schema() -> Result<()> {
    let view = ViewMetadata::create(
        VIEW_UUID,
        "s3://bucket/warehouse/analytics/event_agg",
        sample_schema(0),
        vec![
            ViewRepresentation::goose_sql(
                "SELECT COUNT(1) AS event_count, CAST(event_ts AS DATE) AS event_date FROM events GROUP BY 2",
            ),
            ViewRepresentation::sql(
                "SELECT COUNT(*) AS event_count, DATE(event_ts) AS event_date FROM events GROUP BY 2",
                "trino",
            ),
        ],
        Some("prod".into()),
        vec!["analytics".into()],
        BTreeMap::from([("comment".into(), "Daily event counts".into())]),
        1_700_000_000_000,
    )?;

    assert_eq!(view.format_version, VIEW_FORMAT_VERSION);
    assert_eq!(view.current_version_id, 1);
    assert_eq!(view.current_schema_id()?, 0);
    assert_eq!(view.current_schema()?.fields.len(), 2);
    assert_eq!(
        view.sql_for_dialect(DEFAULT_SQL_DIALECT),
        Some(
            "SELECT COUNT(1) AS event_count, CAST(event_ts AS DATE) AS event_date FROM events GROUP BY 2"
        )
    );
    assert_eq!(
        view.sql_for_dialect("TRINO"),
        Some("SELECT COUNT(*) AS event_count, DATE(event_ts) AS event_date FROM events GROUP BY 2")
    );
    assert_eq!(view.sql_for_dialect("spark"), None);

    let bytes = view.to_bytes()?;
    let json_val: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(json_val["view-uuid"], VIEW_UUID);
    assert_eq!(json_val["format-version"], 1);
    assert_eq!(
        json_val["location"],
        "s3://bucket/warehouse/analytics/event_agg"
    );
    assert_eq!(json_val["current-version-id"], 1);
    assert_eq!(json_val["versions"][0]["version-id"], 1);
    assert_eq!(json_val["versions"][0]["schema-id"], 0);
    assert_eq!(json_val["versions"][0]["summary"]["operation"], "create");
    assert_eq!(json_val["versions"][0]["representations"][0]["type"], "sql");
    assert_eq!(
        json_val["versions"][0]["representations"][0]["dialect"],
        "goose"
    );
    assert_eq!(json_val["versions"][0]["default-catalog"], "prod");
    assert_eq!(
        json_val["versions"][0]["default-namespace"],
        serde_json::json!(["analytics"])
    );
    assert_eq!(json_val["version-log"][0]["version-id"], 1);
    assert_eq!(json_val["schemas"][0]["type"], "struct");
    assert_eq!(json_val["schemas"][0]["schema-id"], 0);

    let parsed = ViewMetadata::parse(&bytes)?;
    assert_eq!(parsed, view);
    Ok(())
}

#[test]
fn standard_iceberg_view_v1_fixture_deserializes_natively() -> Result<()> {
    let fixture = r#"{
        "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
        "format-version": 1,
        "location": "s3://bucket/warehouse/default/event_agg",
        "current-version-id": 1,
        "properties": {
            "comment": "Daily event counts"
        },
        "versions": [
            {
                "version-id": 1,
                "timestamp-ms": 1573518431292,
                "schema-id": 1,
                "summary": {
                    "engine-name": "spark",
                    "engine-version": "3.5.0"
                },
                "representations": [
                    {
                        "type": "sql",
                        "sql": "SELECT COUNT(1), CAST(event_ts AS DATE) FROM events GROUP BY 2",
                        "dialect": "spark"
                    }
                ],
                "default-namespace": ["default"]
            }
        ],
        "version-log": [
            {
                "timestamp-ms": 1573518431292,
                "version-id": 1
            }
        ],
        "schemas": [
            {
                "schema-id": 1,
                "type": "struct",
                "fields": [
                    {
                        "id": 1,
                        "name": "event_count",
                        "required": false,
                        "type": "int",
                        "doc": "Count of events"
                    },
                    {
                        "id": 2,
                        "name": "event_date",
                        "required": false,
                        "type": "date"
                    }
                ]
            }
        ]
    }"#;

    let parsed = ViewMetadata::parse(fixture.as_bytes())?;
    assert_eq!(parsed.view_uuid, VIEW_UUID);
    assert_eq!(parsed.format_version, 1);
    assert_eq!(parsed.current_version_id, 1);
    assert_eq!(parsed.current_schema_id()?, 1);
    assert_eq!(parsed.current_version()?.default_catalog, None);
    assert_eq!(parsed.current_version()?.default_namespace, vec!["default"]);
    assert_eq!(
        parsed.sql_for_dialect("spark"),
        Some("SELECT COUNT(1), CAST(event_ts AS DATE) FROM events GROUP BY 2")
    );

    // Replacing a view whose existing schema-id is 1 with a structurally new
    // schema carrying caller schema-id 0 must always allocate max(schema-id)+1 = 2,
    // never keep the caller's arbitrary 0.
    let evolved = Schema::new(
        0,
        vec![
            Field::new(1, "event_count", "long", false),
            Field::new(2, "event_date", "date", false),
            Field::new(3, "region", "string", false),
        ],
    );
    let replaced = parsed.replace(
        evolved,
        vec![ViewRepresentation::goose_sql(
            "SELECT COUNT(1) AS event_count, CAST(event_ts AS DATE) AS event_date, region FROM events GROUP BY 2, 3",
        )],
        None,
        vec!["default".into()],
        None,
        1_700_000_000_000,
    )?;
    replaced.validate_transition(&parsed)?;
    assert_eq!(replaced.current_version_id, 2);
    assert_eq!(replaced.current_schema_id()?, 2);
    assert_eq!(replaced.current_version()?.schema_id, 2);
    assert_eq!(replaced.schemas.len(), 2);
    assert!(replaced.schema_by_id(1).is_some());
    assert!(replaced.schema_by_id(2).is_some());
    assert!(replaced.schema_by_id(0).is_none());
    Ok(())
}

#[test]
fn replace_preserves_version_history_and_evolves_schemas_cleanly() -> Result<()> {
    let v1 = ViewMetadata::create(
        VIEW_UUID,
        "s3://bucket/warehouse/analytics/v",
        sample_schema(0),
        vec![ViewRepresentation::goose_sql(
            "SELECT 1 AS event_count, DATE '2026-01-01' AS event_date",
        )],
        None,
        vec!["analytics".into()],
        BTreeMap::from([("owner".into(), "alice".into())]),
        100,
    )?;

    // Replace with structurally identical schema reuses schema-id 0 and preserves properties.
    let v2 = v1.replace(
        sample_schema(99),
        vec![ViewRepresentation::goose_sql(
            "SELECT 2 AS event_count, DATE '2026-01-02' AS event_date",
        )],
        Some("prod".into()),
        vec!["analytics".into()],
        None,
        200,
    )?;
    v2.validate_transition(&v1)?;
    assert_eq!(v2.current_version_id, 2);
    assert_eq!(v2.current_schema_id()?, 0);
    assert_eq!(v2.schemas.len(), 1);
    assert_eq!(v2.versions.len(), 2);
    assert_eq!(v2.version_log.len(), 2);
    assert_eq!(v2.versions[0].version_id, 1);
    assert_eq!(v2.versions[1].version_id, 2);
    assert_eq!(v2.versions[1].summary["operation"], "replace");
    assert_eq!(v2.properties["owner"], "alice");

    // Replace with evolved schema using colliding schema-id 0 allocates schema-id 1 and preserves
    // schema 0.
    let evolved_schema = Schema::new(
        0,
        vec![
            Field::new(1, "event_count", "long", false),
            Field::new(2, "event_date", "date", false),
            Field::new(3, "region", "string", false),
        ],
    );
    let v3 = v2.replace(
        evolved_schema,
        vec![ViewRepresentation::goose_sql(
            "SELECT 3 AS event_count, DATE '2026-01-03' AS event_date, 'us' AS region",
        )],
        Some("prod".into()),
        vec!["analytics".into()],
        Some(BTreeMap::from([("owner".into(), "bob".into())])),
        300,
    )?;
    v3.validate_transition(&v2)?;
    assert_eq!(v3.current_version_id, 3);
    assert_eq!(v3.current_schema_id()?, 1);
    assert_eq!(v3.schemas.len(), 2);
    assert_eq!(v3.schema_by_id(0).unwrap().fields.len(), 2);
    assert_eq!(v3.schema_by_id(1).unwrap().fields.len(), 3);
    assert_eq!(v3.versions.len(), 3);
    assert_eq!(
        v3.version_log,
        vec![
            ViewVersionLogEntry {
                timestamp_ms: 100,
                version_id: 1,
            },
            ViewVersionLogEntry {
                timestamp_ms: 200,
                version_id: 2,
            },
            ViewVersionLogEntry {
                timestamp_ms: 300,
                version_id: 3,
            },
        ]
    );
    assert_eq!(v3.properties["owner"], "bob");
    assert_eq!(
        v3.version_by_id(1).unwrap().representations[0],
        ViewRepresentation::goose_sql("SELECT 1 AS event_count, DATE '2026-01-01' AS event_date")
    );
    Ok(())
}

#[test]
fn view_validation_rejects_malformed_metadata_and_illegal_transitions() -> Result<()> {
    let valid = ViewMetadata::create(
        VIEW_UUID,
        "s3://bucket/warehouse/ns/v",
        sample_schema(0),
        vec![ViewRepresentation::goose_sql("SELECT 1")],
        None,
        vec!["ns".into()],
        BTreeMap::new(),
        10,
    )?;

    // Invalid format-version.
    let mut bad_format = valid.clone();
    bad_format.format_version = 2;
    assert!(bad_format.validate().is_err());

    // Invalid UUID.
    let mut bad_uuid = valid.clone();
    bad_uuid.view_uuid = "not-a-uuid".into();
    assert!(bad_uuid.validate().is_err());

    // Empty location.
    let mut bad_loc = valid.clone();
    bad_loc.location.clear();
    assert!(bad_loc.validate().is_err());

    // Unknown current-version-id.
    let mut missing_current = valid.clone();
    missing_current.current_version_id = 42;
    assert!(missing_current.validate().is_err());

    // Unknown schema-id on version.
    let mut missing_schema = valid.clone();
    missing_schema.versions[0].schema_id = 7;
    assert!(missing_schema.validate().is_err());

    // Duplicate SQL dialect (case-insensitive) within a version.
    let mut dup_dialect = valid.clone();
    dup_dialect.versions[0]
        .representations
        .push(ViewRepresentation::sql("SELECT 2", "GOOSE"));
    assert!(dup_dialect.validate().is_err());

    // Empty SQL representation.
    let mut empty_sql = valid.clone();
    empty_sql.versions[0].representations = vec![ViewRepresentation::goose_sql("")];
    assert!(empty_sql.validate().is_err());

    // Empty version-log.
    let mut empty_log = valid.clone();
    empty_log.version_log.clear();
    assert!(empty_log.validate().is_err());

    // Illegal transitions: mutated UUID, mutated location, mutated prior version.
    let mut uuid_changed = valid.clone();
    uuid_changed.view_uuid = "11111111-1111-4111-8111-111111111111".into();
    assert!(uuid_changed.validate_transition(&valid).is_err());

    let mut loc_changed = valid.clone();
    loc_changed.location = "s3://bucket/warehouse/ns/other".into();
    assert!(loc_changed.validate_transition(&valid).is_err());

    let mut mutated_version = valid.clone();
    mutated_version.versions[0] = ViewVersion {
        representations: vec![ViewRepresentation::goose_sql("SELECT 999")],
        ..mutated_version.versions[0].clone()
    };
    assert!(mutated_version.validate_transition(&valid).is_err());
    Ok(())
}
