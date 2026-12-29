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
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_workspace::AuthSpec;
use goose_iceberg_workspace::CatalogSpec;
use goose_iceberg_workspace::ChangeKind;
use goose_iceberg_workspace::ComposeOptions;
use goose_iceberg_workspace::DurationSpec;
use goose_iceberg_workspace::ErrorKind;
use goose_iceberg_workspace::MAX_GOOSEFILE_BYTES;
use goose_iceberg_workspace::MAX_INCLUDE_DEPTH;
use goose_iceberg_workspace::OneOrMany;
use goose_iceberg_workspace::SampleDataset;
use goose_iceberg_workspace::SecretValue;
use goose_iceberg_workspace::TableFormatSpec;
use goose_iceberg_workspace::WorkspaceError;
use goose_iceberg_workspace::WorkspaceFormat;
use goose_iceberg_workspace::WorkspaceSpec;
use goose_iceberg_workspace::diff;
use goose_iceberg_workspace::discover_in_dir;
use goose_iceberg_workspace::discover_in_dir_with_check;
use goose_iceberg_workspace::load_from_path;
use goose_iceberg_workspace::load_from_path_with_reader;
use goose_iceberg_workspace::load_with_hooks;
use goose_iceberg_workspace::load_with_sources;
use goose_iceberg_workspace::parse_byte_size;
use goose_iceberg_workspace::parse_embedded_or_wire;
use goose_iceberg_workspace::parse_embedded_with_base_dir;
use goose_iceberg_workspace::parse_str;
use goose_iceberg_workspace::to_string;
use tempfile::tempdir;

const FULL_WORKSPACE_TOML: &str = r#"version = 1

[defaults]
catalog = "lake"
read_only = true

[limits]
max_scan = "50 GiB"
timeout = "1000ms"

[auth.store]
type = "s3"
internal = true
region = "us-east-1"
endpoint = "http://minio:9000"
url_style = "path"
access_key_id = { env = "ID" }
secret_access_key = { file = "keys/secret" }
session_token = { literal = "private-token" }
scope = "s3://bucket/"

[auth.ambient]
type = "aws_chain"
internal = true
profile = "demo"
region = "us-west-2"

[auth.role]
type = "oidc_sts"
role_arn = "arn:aws:iam::123456789012:role/goose"
region = "us-east-1"

[auth.google]
type = "gcs"
credential_file = "keys/creds.json"

[auth.blob]
type = "azure"
account_name = "acct"
sas_token = { literal = "private-sas" }

[auth.api]
type = "bearer"
token = { literal = "private-bearer" }

[auth.oauth]
type = "oauth2"
client_id = { literal = "private-id" }
client_secret = { env = "SECRET" }
token_url = "https://id.example/token"
audience = "lakehouse"
scope = "catalog:read"

[auth.pass]
type = "passthrough"
token_exchange_uri = "https://id.example/exchange"

[catalogs.lake]
type = "iceberg_rest"
uri = "https://lake.example"
warehouse = "wh"
prefix = "prod"
auth = "ambient"
sigv4_region = "us-west-2"
sigv4_service = "s3tables"
limits = { max_scan = "512 MiB", timeout = "30s" }

[catalogs.raw]
type = "iceberg-s3"
uri = "s3://warehouse/raw"
auth = "store"
read_only = true

[catalogs.curated]
type = "iceberg_s3"
uri = "s3://warehouse/curated"
auth = "store"
read_only = false

[catalogs.general]
type = "cas"
uri = "s3://warehouse/general"
auth = "store"
read_only = false
limits = { max_scan = "1 GiB", timeout = "15s" }

[catalogs.local]
type = "directory"
uri = "data"

[catalogs.inferred_dir]
uri = "local_dir"

[catalogs.demo]
type = "sample"
dataset = "market"
sf = 0.5
seed = 22

[catalogs.coord]
type = "remote"
endpoint = "https://coord.example/"
auth = "api"
read_only = false

[tables.events]
uri = ["a.csv", "b.csv"]
format = { type = "csv", delimiter = ",", header = false, compression = "gzip" }
description = "true"

[tables.parts]
uri = "s3://bucket/*"
auth = "store"
format = { type = "parquet", hive_partitioning = true }

[tables.texts]
uri = "data.tsv"
format = "tsv"

[tables.lines]
uri = "data.jsonl"
format = "jsonl"

[tables.rows]
uri = "records"
format = "avro"

[tables.snapshots]
uri = "log"
format = { type = "iceberg", snapshot_id = 12 }

[tables.db]
uri = "b.goose"
format = "goose"

[tables.custom]
uri = "some"
format = { type = "plugin", driver = "test", options = { nested = { k = "v" } } }

[views.report]
sql = '''
SELECT *
FROM events
WHERE kind = 'click'
'''
description = "example view"

[profiles.dev.auth.api]
token = { literal = "private-profile" }

[profiles.dev.views.report]
remove = true
"#;

#[test]
fn full_schema_round_trips_toml_and_json() {
    let spec = parse_str(FULL_WORKSPACE_TOML, WorkspaceFormat::Toml).unwrap();
    spec.validate_structure().unwrap();
    assert_eq!(spec.version, 1);
    assert_eq!(spec.defaults.catalog.as_deref(), Some("lake"));
    assert_eq!(spec.defaults.read_only, Some(true));
    assert_eq!(spec.limits.timeout_ms, Some(1_000));
    assert_eq!(spec.limits.max_scan_bytes, Some(50u64 << 30));
    assert_eq!(spec.auth.len(), 8);
    assert!(matches!(
        spec.auth["store"],
        AuthSpec::S3 {
            internal: true,
            url_style: Some(_),
            ..
        }
    ));
    assert!(matches!(
        spec.auth["ambient"],
        AuthSpec::AwsChain { internal: true, .. }
    ));
    assert!(matches!(
        spec.catalogs["raw"],
        CatalogSpec::Iceberg {
            read_only: true,
            ..
        }
    ));
    assert!(matches!(
        spec.catalogs["curated"],
        CatalogSpec::Iceberg {
            read_only: false,
            ..
        }
    ));
    assert!(matches!(
        spec.catalogs["general"],
        CatalogSpec::Iceberg {
            read_only: false,
            ..
        }
    ));
    assert!(matches!(
        spec.catalogs["inferred_dir"],
        CatalogSpec::Directory { .. }
    ));
    assert_eq!(
        spec.catalogs["coord"].remote_target(),
        Some(("https://coord.example", Some("api")))
    );
    assert!(matches!(
        spec.catalogs["demo"],
        CatalogSpec::Sample {
            dataset: SampleDataset::Market,
            sf: Some(0.5),
            seed: Some(22),
            ..
        }
    ));
    assert!(matches!(spec.tables["events"].uri, OneOrMany::Many(_)));
    assert!(matches!(
        spec.tables["events"].format,
        TableFormatSpec::Csv {
            delimiter: Some(','),
            header: Some(false),
            ..
        }
    ));

    for format in [WorkspaceFormat::Toml, WorkspaceFormat::Json] {
        let rendered = to_string(&spec, format).unwrap();
        let reparsed = parse_str(&rendered, format).unwrap();
        assert_eq!(reparsed, spec, "round-trip mismatch for {format:?}");
        assert_eq!(parse_embedded_or_wire(&rendered).unwrap(), spec);
    }

    let toml_out = to_string(&spec, WorkspaceFormat::Toml).unwrap();
    assert!(
        toml_out.contains("sql = '''\nSELECT *\nFROM events\nWHERE kind = 'click'\n'''"),
        "expected multiline literal SQL string in:\n{toml_out}"
    );
}

#[test]
fn disk_format_is_strictly_toml_while_wire_accepts_toml_or_json() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    assert_eq!(discover_in_dir(root).unwrap(), None);

    for bad_name in [
        "Goosefile.yaml",
        "Goosefile.yml",
        "Goosefile.json",
        "workspace.txt",
    ] {
        let path = root.join(bad_name);
        fs::write(&path, r#"{"version": 1}"#).unwrap();
        let err = WorkspaceFormat::from_path(&path).unwrap_err();
        assert!(
            err.message().contains("Goosefile.toml"),
            "{bad_name}: {err}"
        );
        let err = load_from_path(&path, None).unwrap_err();
        assert!(
            err.message().contains("Goosefile.toml"),
            "{bad_name}: {err}"
        );
    }
    assert_eq!(discover_in_dir(root).unwrap(), None);

    // Extensionless `Goosefile` is always TOML on disk.
    let bare = root.join("Goosefile");
    assert_eq!(
        WorkspaceFormat::from_path(&bare).unwrap(),
        WorkspaceFormat::Toml
    );
    assert_eq!(
        WorkspaceFormat::from_path(root.join("CUSTOM.TOML")).unwrap(),
        WorkspaceFormat::Toml
    );

    fs::write(&bare, "# comment\nversion = 1\n").unwrap();
    assert_eq!(discover_in_dir(root).unwrap().unwrap(), bare);
    assert_eq!(load_from_path(&bare, None).unwrap().version, 1);

    for non_toml in ["version: 1\n", r#"{"version": 1}"#] {
        fs::write(&bare, non_toml).unwrap();
        assert!(
            load_from_path(&bare, None).is_err(),
            "extensionless Goosefile must reject non-TOML: {non_toml}"
        );
    }

    // Both Goosefile and Goosefile.toml simultaneously fail discovery.
    let toml_file = root.join("Goosefile.toml");
    fs::write(&toml_file, "version = 1\n").unwrap();
    let err = discover_in_dir(root).unwrap_err();
    assert!(err.message().contains("Multiple Goosefiles"), "{err}");

    fs::remove_file(&bare).unwrap();
    assert_eq!(discover_in_dir(root).unwrap().unwrap(), toml_file);

    // A directory named `Goosefile` is ignored by discovery.
    fs::remove_file(&toml_file).unwrap();
    fs::create_dir(&bare).unwrap();
    assert_eq!(discover_in_dir(root).unwrap(), None);

    // Custom check callback integrates cleanly.
    let custom = discover_in_dir_with_check(Path::new("/virtual"), |p| {
        Ok(p == Path::new("/virtual/Goosefile.toml"))
    })
    .unwrap();
    assert_eq!(custom, Some(PathBuf::from("/virtual/Goosefile.toml")));

    // In-memory `parse_embedded_or_wire` accepts both TOML and JSON `{...}` (with optional BOM).
    let json_wire = "\u{feff}  {\"version\": 1, \"defaults\": {\"read_only\": false}, \"limits\": {\"timeout\": \"5s\", \"max_scan\": \"2 GiB\"}}";
    let parsed_json = parse_embedded_or_wire(json_wire).unwrap();
    assert_eq!(parsed_json.defaults.read_only, Some(false));
    assert_eq!(parsed_json.limits.timeout_ms, Some(5_000));
    assert_eq!(parsed_json.limits.max_scan_bytes, Some(2u64 << 30));

    let toml_wire = "version = 1\n[defaults]\nread_only = false\n";
    let parsed_toml = parse_embedded_or_wire(toml_wire).unwrap();
    assert_eq!(parsed_toml.defaults.read_only, Some(false));
}

#[test]
fn rejects_removed_pre_1112_fields_and_unknown_fields() {
    let invalid_cases = [
        (
            "defaults.timezone",
            "version = 1\n[defaults]\ntimezone = \"UTC\"\n",
        ),
        (
            "defaults.stage_execution_mode",
            "version = 1\n[defaults]\nstage_execution_mode = \"auto\"\n",
        ),
        (
            "limits.max_inflight_reads",
            "version = 1\n[limits]\nmax_inflight_reads = 4\n",
        ),
        (
            "limits.max_cell_input_rows",
            "version = 1\n[limits]\nmax_cell_input_rows = 100\n",
        ),
        (
            "limits.max_cell_input",
            "version = 1\n[limits]\nmax_cell_input = \"128 MiB\"\n",
        ),
        (
            "limits.max_recursion_depth",
            "version = 1\n[limits]\nmax_recursion_depth = 10\n",
        ),
        (
            "profile limits.max_inflight_reads",
            "version = 1\n[profiles.dev.limits]\nmax_inflight_reads = 2\n",
        ),
        (
            "profile defaults.timezone",
            "version = 1\n[profiles.dev.defaults]\ntimezone = \"UTC\"\n",
        ),
        (
            "catalog access control",
            "version = 1\n[catalogs.c]\ntype = \"iceberg\"\nuri = \"s3://b/p\"\nallow_roles = [\"analyst\"]\n",
        ),
        (
            "gooseflow private field",
            "version = 1\n[defaults]\nuse = \"lake\"\n",
        ),
        ("unsupported version", "version = 2\n"),
    ];
    for (label, doc) in invalid_cases {
        let err = parse_str(doc, WorkspaceFormat::Toml).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidConfig, "{label}: {err}");
        if label == "catalog access control" {
            assert!(
                err.message().contains("goose.toml"),
                "expected goose.toml hint, got: {err}"
            );
        }
    }
}

#[test]
fn rejects_duplicate_keys_and_non_finite_floats() {
    let dup_toml = "version = 1\n[defaults]\ncatalog = \"a\"\ncatalog = \"b\"\n";
    let err = parse_str(dup_toml, WorkspaceFormat::Toml).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidConfig);

    let dup_json = r#"{"version": 1, "defaults": {"catalog": "a", "catalog": "b"}}"#;
    let err = parse_str(dup_json, WorkspaceFormat::Json).unwrap_err();
    assert!(err.message().contains("duplicate field"), "{err}");

    for bad_float in ["nan", "inf", "-inf"] {
        let doc = format!(
            "version = 1\n[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = {bad_float}\n"
        );
        let err = parse_str(&doc, WorkspaceFormat::Toml).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidConfig, "{bad_float}: {err}");
    }
}

#[test]
fn secrets_are_redacted_in_debug_redacted_copy_and_parse_errors() {
    let secret = "super-sensitive-token-XYZ-987654";
    let sv = SecretValue::Literal(secret.to_owned());
    assert_eq!(format!("{sv:?}"), "Literal(***)");
    assert!(!format!("{sv:?}").contains(secret));

    let doc = format!(
        r#"version = 1
[auth.api]
type = "bearer"
token = {{ literal = "{secret}" }}

[profiles.prod.auth.api]
token = {{ literal = "{secret}-prod" }}
"#
    );
    let spec = parse_str(&doc, WorkspaceFormat::Toml).unwrap();
    let red = spec.redacted();
    let rendered_red = to_string(&red, WorkspaceFormat::Json).unwrap();
    assert!(!rendered_red.contains(secret), "{rendered_red}");
    assert!(rendered_red.contains("***"), "{rendered_red}");

    // Malformed TOML containing a literal secret must NOT echo the secret in the error.
    let bad_toml = format!(
        "version = 1\n[auth.api]\ntype = \"bearer\"\ntoken = {{ literal = \"{secret}\" broken }}\n"
    );
    let err = parse_str(&bad_toml, WorkspaceFormat::Toml).unwrap_err();
    assert!(!err.message().contains(secret), "secret leaked: {err}");
    assert!(err.message().contains("[redacted]"), "{err}");

    // Type-mismatch decode error on a secret field must NOT echo the secret value.
    let bad_type_toml =
        format!("version = 1\n[auth.api]\ntype = \"bearer\"\ntoken = \"{secret}\"\n");
    let err = parse_str(&bad_type_toml, WorkspaceFormat::Toml).unwrap_err();
    assert!(!err.message().contains(secret), "secret leaked: {err}");
    assert!(err.message().contains("auth"), "{err}");

    // Malformed JSON containing a literal secret must NOT echo the secret.
    let bad_json = format!(
        r#"{{"version": 1, "auth": {{"api": {{"type": "bearer", "token": {{"literal": "{secret}"}} }}}}, }}"#
    );
    let err = parse_str(&bad_json, WorkspaceFormat::Json).unwrap_err();
    assert!(!err.message().contains(secret), "secret leaked: {err}");

    // URI credentials in a syntax error line must be scrubbed.
    let bad_uri_toml = "version = 1\n[catalogs.c]\nuri = \"https://user:topsecret@host.example/db?sig=abc\" broken\n";
    let err = parse_str(bad_uri_toml, WorkspaceFormat::Toml).unwrap_err();
    assert!(!err.message().contains("topsecret"), "{err}");
    assert!(!err.message().contains("sig=abc"), "{err}");
}

#[test]
fn view_sql_multiline_literal_round_trip_matrix() {
    let cases = [
        (
            "simple_multiline",
            "SELECT *\nFROM events\nWHERE x = 'ok'",
            true,
        ),
        ("leading_newline", "\nSELECT 1\nFROM t", true),
        ("trailing_newline", "SELECT 1\nFROM t\n", true),
        (
            "backslashes_and_quotes",
            "SELECT 'a\\b', \"col\"\nFROM t",
            true,
        ),
        ("tabs_and_unicode", "SELECT\t'鹅'\nFROM\t数据", true),
        (
            "trailing_single_quote",
            "SELECT *\nFROM t\nWHERE a = 'x'",
            true,
        ),
        (
            "trailing_double_single_quote",
            "SELECT *\nFROM t\nWHERE a = ''",
            true,
        ),
        (
            "embedded_triple_quote",
            "SELECT '''quoted'''\nFROM t",
            false,
        ),
        ("crlf_line_endings", "SELECT 1\r\nFROM t", false),
        ("single_line", "SELECT 1 FROM t", false),
        ("control_char", "SELECT '\u{0007}'\nFROM t", false),
        (
            "sentinel_collision",
            "SELECT '__GOOSE_VIEW_SQL_LITERAL_0__'\nFROM t",
            true,
        ),
    ];

    for (name, sql, expect_literal) in cases {
        let mut spec = WorkspaceSpec::default();
        spec.views.insert(
            "v".into(),
            goose_iceberg_workspace::ViewSpec {
                sql: sql.to_owned(),
                description: None,
            },
        );
        let rendered = to_string(&spec, WorkspaceFormat::Toml).unwrap();
        assert_eq!(
            rendered.contains("sql = '''\n"),
            expect_literal,
            "case {name}: unexpected literal mode in:\n{rendered}"
        );
        let reparsed = parse_str(&rendered, WorkspaceFormat::Toml)
            .unwrap_or_else(|e| panic!("case {name} failed to reparse:\n{rendered}\nerr: {e}"));
        assert_eq!(
            reparsed.views["v"].sql, sql,
            "case {name} lost SQL fidelity"
        );
    }

    // Profile views also use '''...''' multiline literal strings and round-trip cleanly.
    let profile_toml = r#"version = 1
[profiles.dev.views.summary]
sql = '''
SELECT id
FROM raw.events
'''
"#;
    let spec = parse_str(profile_toml, WorkspaceFormat::Toml).unwrap();
    let rendered = to_string(&spec, WorkspaceFormat::Toml).unwrap();
    assert!(
        rendered.contains("'''\nSELECT id\nFROM raw.events\n'''"),
        "{rendered}"
    );
    assert_eq!(parse_str(&rendered, WorkspaceFormat::Toml).unwrap(), spec);
}

#[test]
fn recursive_includes_anchor_paths_profiles_remove_auth_none_and_dormant_auth() {
    let dir = tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let sub = root.join("config");
    fs::create_dir(&sub).unwrap();

    fs::write(
        sub.join("base.toml"),
        r#"version = 1

[defaults]
catalog = "local"
read_only = true

[limits]
max_scan = "10 GiB"

[auth.api]
type = "bearer"
token = { file = "api.key" }

[auth.g]
type = "gcs"
credential_file = "account.json"

[auth.prod_only]
type = "bearer"
token = { env = "PROD_ONLY_TOKEN" }

[catalogs.local]
type = "directory"
uri = "data"
auth = "api"

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://lake/base"
auth = "api"

[tables.t]
uri = ["one.csv", "s3://bucket/two.csv", "job:latest"]
auth = "api"

[views.v]
sql = "SELECT 1"

[profiles.dev.tables.t]
auth = "none"

[profiles.dev.tables.x]
uri = "added.parquet"

[profiles.dev.catalogs.local]
auth = "none"

[profiles.dev.catalogs.lake]
type = "iceberg_s3"
auth = "none"
read_only = false

[profiles.dev.views.v]
remove = true

[profiles.dev.auth.api]
remove = true

[profiles.dev.limits]
timeout = "10ms"
"#,
    )
    .unwrap();

    let main_file = root.join("Goosefile.toml");
    fs::write(
        &main_file,
        r#"version = 1
include = ["config/base.toml"]

[defaults]
catalog = "a"

[catalogs.a]
type = "sample"
dataset = "tpch"

[tables.main]
uri = "data.csv"
auth = "g"

[profiles.prod.auth.api]
token = { file = "override.key" }

[profiles.prod.catalogs.lake]
auth = "prod_only"
"#,
    )
    .unwrap();

    // Load with profile = "dev": removes view `v` and auth `api`, clears auth with "none",
    // anchors relative paths against declaring file's directory, marks `prod_only` dormant.
    let (dev, origins) = load_with_sources(&main_file, Some("dev")).unwrap();
    assert_eq!(dev.defaults.catalog.as_deref(), Some("a"));
    assert_eq!(dev.defaults.read_only, Some(true));
    assert_eq!(dev.limits.max_scan_bytes, Some(10u64 << 30));
    assert_eq!(dev.limits.timeout_ms, Some(10));
    assert!(!dev.auth.contains_key("api"));
    assert!(!dev.views.contains_key("v"));
    assert_eq!(dev.catalogs["local"].auth(), None);
    assert_eq!(dev.catalogs["lake"].auth(), None);
    assert!(!dev.catalogs["lake"].is_read_only());
    assert_eq!(dev.tables["t"].auth(), None);

    // Anchored paths: `config/base.toml` entries anchor to `sub`, `Goosefile.toml` entries to
    // `root`.
    assert_eq!(
        dev.catalogs["local"].uri(),
        Some(sub.join("data").to_str().unwrap())
    );
    assert_eq!(
        dev.tables["t"].uri.as_ref(),
        &[
            sub.join("one.csv").to_string_lossy().into_owned(),
            "s3://bucket/two.csv".to_owned(),
            "job:latest".to_owned(),
        ]
    );
    assert_eq!(
        dev.tables["x"].uri.as_ref(),
        &[sub.join("added.parquet").to_string_lossy().into_owned()]
    );
    assert_eq!(
        dev.tables["main"].uri.as_ref(),
        &[root.join("data.csv").to_string_lossy().into_owned()]
    );
    assert_eq!(
        dev.auth["g"],
        AuthSpec::Gcs {
            credential_file: Some(sub.join("account.json")),
            token: None,
            scope: None,
        }
    );

    // `prod_only` is referenced exclusively by inactive `[profiles.prod]`, so it is dormant.
    assert!(dev.dormant_auth().contains("prod_only"));
    assert!(!dev.is_auth_active("prod_only", &dev.auth["prod_only"]));
    assert!(dev.is_auth_active("g", &dev.auth["g"]));
    assert!(origins["/limits/timeout"].contains("profile dev"));

    // Load with profile = "prod": `prod_only` is active, `api` token file is anchored to `root`.
    let prod = load_from_path(&main_file, Some("prod")).unwrap();
    assert!(!prod.dormant_auth().contains("prod_only"));
    assert!(prod.is_auth_active("prod_only", &prod.auth["prod_only"]));
    assert_eq!(
        prod.auth["api"],
        AuthSpec::Bearer {
            token: SecretValue::File(root.join("override.key")),
        }
    );

    // Unknown profile fails cleanly.
    let err = load_from_path(&main_file, Some("staging")).unwrap_err();
    assert!(
        err.message()
            .contains("Unknown workspace profile 'staging'"),
        "{err}"
    );
    let err = load_from_path(&main_file, Some("")).unwrap_err();
    assert!(
        err.message().contains("Unknown workspace profile ''"),
        "{err}"
    );
}

#[test]
fn custom_reader_composes_purely_in_memory_and_detects_cycles_and_depth_cap() {
    let mut files = BTreeMap::new();
    files.insert(
        PathBuf::from("/virt/Goosefile.toml"),
        "version = 1\ninclude = [\"sub/base.toml\"]\n[defaults]\ncatalog = \"c\"\n".to_owned(),
    );
    files.insert(
        PathBuf::from("/virt/sub/base.toml"),
        "version = 1\n[catalogs.c]\ntype = \"directory\"\nuri = \"warehouse\"\n".to_owned(),
    );

    let spec = load_from_path_with_reader(Path::new("/virt/Goosefile.toml"), None, |p| {
        let key = p.to_path_buf();
        files
            .get(&key)
            .cloned()
            .ok_or_else(|| WorkspaceError::io(format!("missing {}", p.display())))
    })
    .unwrap();
    assert_eq!(spec.catalogs["c"].uri(), Some("/virt/sub/warehouse"));

    // Cycle via `../Goosefile.toml` detected purely in-memory.
    let mut cyclic = BTreeMap::new();
    cyclic.insert(
        PathBuf::from("/virt/Goosefile.toml"),
        "version = 1\ninclude = [\"sub/b.toml\"]\n".to_owned(),
    );
    cyclic.insert(
        PathBuf::from("/virt/sub/b.toml"),
        "version = 1\ninclude = [\"../Goosefile.toml\"]\n".to_owned(),
    );
    let err = load_from_path_with_reader(Path::new("/virt/Goosefile.toml"), None, |p| {
        // Normalize `..` for the lookup map just like an OS VFS would.
        let mut norm = PathBuf::new();
        for c in p.components() {
            match c {
                std::path::Component::ParentDir => {
                    norm.pop();
                }
                std::path::Component::CurDir => {}
                other => norm.push(other),
            }
        }
        cyclic
            .get(&norm)
            .cloned()
            .ok_or_else(|| WorkspaceError::io(format!("missing {}", p.display())))
    })
    .unwrap_err();
    assert!(err.message().contains("include cycle"), "{err}");

    // Depth cap: 64 files total is allowed, 65 exceeds MAX_INCLUDE_DEPTH.
    let build_chain = |len: usize| -> BTreeMap<PathBuf, String> {
        let mut map = BTreeMap::new();
        for i in 0..len {
            let body = if i + 1 < len {
                format!("version = 1\ninclude = [\"f{}.toml\"]\n", i + 1)
            } else {
                "version = 1\n".to_owned()
            };
            map.insert(PathBuf::from(format!("/chain/f{i}.toml")), body);
        }
        map
    };

    let ok_chain = build_chain(MAX_INCLUDE_DEPTH);
    assert!(
        load_from_path_with_reader(Path::new("/chain/f0.toml"), None, |p| {
            ok_chain
                .get(p)
                .cloned()
                .ok_or_else(|| WorkspaceError::io("missing"))
        })
        .is_ok()
    );

    let too_deep = build_chain(MAX_INCLUDE_DEPTH + 1);
    let err = load_from_path_with_reader(Path::new("/chain/f0.toml"), None, |p| {
        too_deep
            .get(p)
            .cloned()
            .ok_or_else(|| WorkspaceError::io("missing"))
    })
    .unwrap_err();
    assert!(err.message().contains("depth exceeds 64"), "{err}");

    // Oversized document rejected.
    let huge = " ".repeat(MAX_GOOSEFILE_BYTES + 1);
    let err =
        load_from_path_with_reader(Path::new("/big/Goosefile.toml"), None, |_| Ok(huge.clone()))
            .unwrap_err();
    assert!(err.message().contains("8 MiB"), "{err}");
}

#[cfg(unix)]
#[test]
fn disk_loader_detects_symlink_include_cycle() {
    use std::os::unix::fs::symlink;

    let dir = tempdir().unwrap();
    let root = dir.path();
    let a = root.join("Goosefile.toml");
    let link = root.join("alias.toml");
    fs::write(&a, "version = 1\ninclude = [\"alias.toml\"]\n").unwrap();
    symlink(&a, &link).unwrap();

    let err = load_from_path(&a, None).unwrap_err();
    assert!(err.message().contains("include cycle"), "{err}");
}

#[test]
fn duplicate_composition_keys_and_hooks_policies_fail_closed() {
    let mut files = BTreeMap::new();
    files.insert(
        PathBuf::from("/dup/Goosefile.toml"),
        "version = 1\ninclude = [\"child.toml\"]\n[catalogs.same]\ntype = \"sample\"\ndataset = \"tpch\"\n"
            .to_owned(),
    );
    files.insert(
        PathBuf::from("/dup/child.toml"),
        "version = 1\n[catalogs.same]\ntype = \"sample\"\ndataset = \"market\"\n".to_owned(),
    );
    let err = load_from_path_with_reader(Path::new("/dup/Goosefile.toml"), None, |p| {
        files
            .get(p)
            .cloned()
            .ok_or_else(|| WorkspaceError::io("missing"))
    })
    .unwrap_err();
    assert!(err.message().contains("Duplicate catalogs.same"), "{err}");

    // Remote/untrusted hook options block includes and parent-dir traversal.
    let mut read_inc = |_: &Path| Ok("version = 1\ninclude = [\"a.toml\"]\n".to_owned());
    let mut resolve = |p: &Path| Ok(p.to_path_buf());
    let mut check = |_: &Path| Ok(());
    let err = load_with_hooks(
        Path::new("/u/Goosefile.toml"),
        None,
        ComposeOptions {
            allow_includes: false,
            ..ComposeOptions::default()
        },
        false,
        &mut read_inc,
        &mut resolve,
        &mut check,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AccessDenied);

    let err = parse_embedded_with_base_dir(
        "version = 1\n[tables.t]\nuri = \"../escape.csv\"\n",
        Path::new("/project/root"),
        true,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AccessDenied);
}

#[test]
fn negative_structural_validation_and_patch_guards() {
    let invalid_patches = [
        "version = 1\n[profiles.dev.views.v]\nremove = false\n",
        "version = 1\n[profiles.dev.views.v]\nremove = true\nsql = \"SELECT 1\"\n",
        "version = 1\n[profiles.dev.catalogs.c]\nunknown_key = 1\n",
    ];
    for doc in invalid_patches {
        assert!(parse_str(doc, WorkspaceFormat::Toml).is_err(), "{doc}");
    }

    let invalid_specs = [
        // Undefined auth ref
        "version = 1\n[catalogs.c]\ntype = \"iceberg\"\nuri = \"s3://b/p\"\nauth = \"missing\"\n",
        // Zero timeout
        "version = 1\n[limits]\ntimeout = \"0s\"\n",
        // Zero max_scan
        "version = 1\n[limits]\nmax_scan = 0\n",
        // Remote catalog with s3 auth (must be bearer or oauth2)
        "version = 1\n[auth.s]\ntype = \"aws_chain\"\n[catalogs.r]\ntype = \"remote\"\nendpoint = \"https://h\"\nauth = \"s\"\n",
        // IcebergRest with sigv4_region but bearer auth
        "version = 1\n[auth.b]\ntype = \"bearer\"\ntoken = { env = \"T\" }\n[catalogs.r]\ntype = \"iceberg_rest\"\nuri = \"https://h\"\nauth = \"b\"\nsigv4_region = \"us-east-1\"\n",
        // Case-insensitive table/view collision
        "version = 1\n[tables.Orders]\nuri = \"a.csv\"\n[views.orders]\nsql = \"SELECT 1\"\n",
        // Empty env secret name
        "version = 1\n[auth.b]\ntype = \"bearer\"\ntoken = { env = \"  \" }\n",
        // Empty table URI list
        "version = 1\n[tables.t]\nuri = []\n",
        // Sample scale factor out of bounds
        "version = 1\n[catalogs.d]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 1001.0\n",
        // Unresolved include passed directly to validate_structure
        "version = 1\ninclude = [\"a.toml\"]\n",
    ];
    for doc in invalid_specs {
        let spec = parse_str(doc, WorkspaceFormat::Toml).unwrap();
        assert!(
            spec.validate_structure().is_err(),
            "expected structural validation error for:\n{doc}"
        );
    }
}

#[test]
fn byte_size_and_duration_parsers_cover_boundaries_and_overflows() {
    assert_eq!(parse_byte_size("0").unwrap(), 0);
    assert_eq!(parse_byte_size("1_024").unwrap(), 1024);
    assert_eq!(parse_byte_size("2 GiB").unwrap(), 2u64 << 30);
    assert_eq!(parse_byte_size("1.5 KiB").unwrap(), 1536);
    assert_eq!(parse_byte_size("500 MB").unwrap(), 500_000_000);
    assert_eq!(parse_byte_size("18446744073709551615").unwrap(), u64::MAX);
    // Max u64 round-trips through TOML by stringifying max_scan > i64::MAX.
    let huge_scan = format!("version = 1\n[limits]\nmax_scan = \"{}\"\n", u64::MAX);
    let spec = parse_str(&huge_scan, WorkspaceFormat::Toml).unwrap();
    assert_eq!(spec.limits.max_scan_bytes, Some(u64::MAX));
    let rendered = to_string(&spec, WorkspaceFormat::Toml).unwrap();
    assert_eq!(
        parse_str(&rendered, WorkspaceFormat::Toml)
            .unwrap()
            .limits
            .max_scan_bytes,
        Some(u64::MAX)
    );

    for bad in ["", "-1", "16 EiB", "1.2.3 KiB", "10 XB", "abc"] {
        assert!(parse_byte_size(bad).is_err(), "expected error for {bad:?}");
    }

    assert_eq!(
        DurationSpec::parse_str("500ms").unwrap().checked_millis(),
        Some(500)
    );
    assert_eq!(DurationSpec::parse_str("30s").unwrap().as_secs(), 30);
    assert_eq!(DurationSpec::parse_str("5m").unwrap().as_secs(), 300);
    assert_eq!(DurationSpec::parse_str("2h").unwrap().as_secs(), 7_200);
    assert_eq!(DurationSpec::parse_str("1d").unwrap().as_secs(), 86_400);
    assert_eq!(DurationSpec::parse_secs("45").unwrap().as_secs(), 45);
    assert_eq!(
        DurationSpec::parse_millis("250").unwrap().checked_millis(),
        Some(250)
    );

    for bad in ["", "30", "-5s", "10w", "9999999999999999999d"] {
        assert!(
            DurationSpec::parse_str(bad).is_err(),
            "expected error for {bad:?}"
        );
    }
}

#[test]
fn diff_remote_route_and_untrusted_downgrade_behave_consistently() {
    let mut old = parse_str(
        r#"version = 1
[defaults]
catalog = "coord.main"
read_only = false

[limits]
timeout = "30s"

[auth.api]
type = "bearer"
token = { literal = "secret-a" }

[catalogs.coord]
type = "remote"
endpoint = "https://coord.example/"
auth = "api"
read_only = false

[catalogs.local]
type = "directory"
uri = "/tmp/local"
read_only = false
"#,
        WorkspaceFormat::Toml,
    )
    .unwrap();

    let route = old.remote_route("https://coord.example", Some("api"));
    assert_eq!(route.endpoint, "https://coord.example");
    assert_eq!(route.auth.as_deref(), Some("api"));
    assert_eq!(
        route.workspace.defaults.catalog.as_deref(),
        Some("coord.main")
    );
    assert!(route.workspace.auth.is_empty());
    assert!(route.workspace.catalogs.is_empty());
    assert_eq!(WorkspaceSpec::placement_json(None), r#"{"endpoint":null}"#);

    let mut new = old.clone();
    new.auth.insert(
        "api".into(),
        AuthSpec::Bearer {
            token: SecretValue::Literal("secret-b".into()),
        },
    );
    let delta = diff(&old, &new);
    assert_eq!(delta.changes.len(), 1);
    assert_eq!(delta.changes[0].kind, ChangeKind::Modified);
    assert_eq!(delta.changes[0].section, "auth");
    assert_eq!(delta.changes[0].name, "api");
    let rendered = delta.to_string();
    assert!(!rendered.contains("secret-a") && !rendered.contains("secret-b"));

    old.downgrade_untrusted_writes();
    assert_eq!(old.defaults.read_only, Some(true));
    assert!(old.catalogs["local"].is_read_only());
    assert!(old.catalogs["coord"].is_read_only());
}

#[test]
fn deterministic_property_roundtrip_sql_sizes_and_secret_redaction() {
    // Simple deterministic LCG generator (zero extra dev-dependencies).
    let mut state: u64 = 0x5EED_C0DE_2026_1227;
    let mut next_u64 = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state
    };

    let sql_fragments = [
        "SELECT 1",
        "\nFROM raw.orders",
        "\nWHERE note = 'it''s fine'",
        "\n  AND raw_path = 'C:\\data\\file'",
        "\n  AND tag = \"quoted\"",
        "\n  AND triple = '''oops'''",
        "\r\nLIMIT 10",
        "\n-- comment with 'quote'",
        "'",
        "''",
    ];
    let size_units: &[(&str, u64)] = &[
        ("B", 1),
        ("KB", 1_000),
        ("KiB", 1 << 10),
        ("MB", 1_000_000),
        ("MiB", 1 << 20),
        ("GB", 1_000_000_000),
        ("GiB", 1 << 30),
    ];
    let dur_units: &[(&str, u64)] = &[
        ("ms", 1),
        ("s", 1_000),
        ("m", 60_000),
        ("h", 3_600_000),
        ("d", 86_400_000),
    ];

    for case in 0..64 {
        let mut spec = WorkspaceSpec::default();
        let (s_unit, s_mult) = size_units[(next_u64() as usize) % size_units.len()];
        let s_count = (next_u64() % 1_000) + 1;
        let expected_bytes = s_count * s_mult;
        assert_eq!(
            parse_byte_size(&format!("{s_count} {s_unit}")).unwrap(),
            expected_bytes
        );
        spec.limits.max_scan_bytes = Some(expected_bytes);

        let (d_unit, d_mult) = dur_units[(next_u64() as usize) % dur_units.len()];
        let d_count = (next_u64() % 500) + 1;
        let expected_ms = d_count * d_mult;
        assert_eq!(
            DurationSpec::parse_str(&format!("{d_count}{d_unit}"))
                .unwrap()
                .checked_millis(),
            Some(expected_ms)
        );
        spec.limits.timeout_ms = Some(expected_ms);

        let secret = format!("tok-prop-{case}-{:x}", next_u64());
        spec.auth.insert(
            "api".into(),
            AuthSpec::Bearer {
                token: SecretValue::Literal(secret.clone()),
            },
        );
        spec.catalogs.insert(
            "lake".into(),
            CatalogSpec::Iceberg {
                description: Some(format!("case {case}")),
                uri: format!("s3://bucket/case-{case}"),
                auth: Some("api".into()),
                read_only: (next_u64() & 1) == 0,
                limits: None,
            },
        );

        let mut sql = String::new();
        let pieces = ((next_u64() as usize) % 4) + 1;
        for _ in 0..pieces {
            sql.push_str(sql_fragments[(next_u64() as usize) % sql_fragments.len()]);
        }
        spec.views.insert(
            format!("v_{case}"),
            goose_iceberg_workspace::ViewSpec {
                sql,
                description: None,
            },
        );

        spec.validate_structure().unwrap();
        let toml_text = to_string(&spec, WorkspaceFormat::Toml).unwrap();
        let json_text = to_string(&spec, WorkspaceFormat::Json).unwrap();
        assert_eq!(parse_str(&toml_text, WorkspaceFormat::Toml).unwrap(), spec);
        assert_eq!(parse_str(&json_text, WorkspaceFormat::Json).unwrap(), spec);
        assert_eq!(parse_embedded_or_wire(&toml_text).unwrap(), spec);
        assert_eq!(parse_embedded_or_wire(&json_text).unwrap(), spec);

        let redacted_toml = to_string(&spec.redacted(), WorkspaceFormat::Toml).unwrap();
        assert!(
            !redacted_toml.contains(&secret),
            "case {case} leaked secret"
        );
        assert!(
            !format!("{spec:?}").contains(&secret),
            "case {case} Debug leaked secret"
        );
    }
}

#[test]
fn cas_catalog_type_alias_profiles_and_negative_validation() {
    let doc = r#"version = 1

[defaults]
catalog = "lake"

[auth.s3_creds]
type = "aws_chain"
region = "us-east-1"

[catalogs.lake]
type = "cas"
description = "Format-general CAS catalog"
uri = "s3://warehouse/lake"
auth = "s3_creds"
read_only = true
limits = { timeout = "20s", max_scan = "4 GiB" }

[catalogs.ice]
type = "iceberg"
uri = "s3://warehouse/ice"
auth = "s3_creds"
read_only = true

[profiles.write.catalogs.lake]
type = "cas"
read_only = false
auth = "none"

[profiles.write.catalogs.ice]
type = "cas"
read_only = false
"#;

    let parsed = parse_str(doc, WorkspaceFormat::Toml).unwrap();
    assert!(matches!(
        &parsed.catalogs["lake"],
        CatalogSpec::Iceberg {
            description: Some(desc),
            uri,
            auth: Some(auth),
            read_only: true,
            ..
        } if desc == "Format-general CAS catalog" && uri == "s3://warehouse/lake" && auth == "s3_creds"
    ));

    // JSON wire payload with `"type": "cas"` also decodes cleanly.
    let json_doc =
        r#"{"version":1,"catalogs":{"c":{"type":"cas","uri":"s3://wh/c","read_only":false}}}"#;
    let from_json = parse_embedded_or_wire(json_doc).unwrap();
    from_json.validate_structure().unwrap();
    assert!(matches!(
        from_json.catalogs["c"],
        CatalogSpec::Iceberg {
            read_only: false,
            ..
        }
    ));

    // Profile resolution preserves inherited `uri` when patching `type = "cas"` across both `cas`
    // and `iceberg` base catalogs, and clears `auth = "none"`.
    let mut resolved = parsed.resolve_profile(Some("write")).unwrap();
    resolved.validate_structure().unwrap();
    assert_eq!(resolved.catalogs["lake"].uri(), Some("s3://warehouse/lake"));
    assert_eq!(resolved.catalogs["lake"].auth(), None);
    assert!(!resolved.catalogs["lake"].is_read_only());
    assert_eq!(resolved.catalogs["ice"].uri(), Some("s3://warehouse/ice"));
    assert!(!resolved.catalogs["ice"].is_read_only());

    // Untrusted workspace downgrade forces read_only = true.
    resolved.downgrade_untrusted_writes();
    assert!(resolved.catalogs["lake"].is_read_only());
    assert!(resolved.catalogs["ice"].is_read_only());

    // Negative structural checks on `type = "cas"` catalogs and profile patches.
    assert!(
        parse_str(
            "version = 1\n[catalogs.c]\ntype = \"cas\"\nuri = \"s3://b/p\"\nunknown_field = true\n",
            WorkspaceFormat::Toml,
        )
        .is_err()
    );
    assert!(
        parse_str(
            "version = 1\n[profiles.dev.catalogs.c]\ntype = \"cas\"\nsigv4_region = \"us-east-1\"\n",
            WorkspaceFormat::Toml,
        )
        .is_err()
    );
    for bad_struct in [
        "version = 1\n[catalogs.c]\ntype = \"cas\"\nuri = \"   \"\n",
        "version = 1\n[catalogs.c]\ntype = \"cas\"\nuri = \"s3://b/p\"\nauth = \"missing\"\n",
        "version = 1\n[catalogs.c]\ntype = \"cas\"\nuri = \"s3://b/p\"\nlimits = { timeout = \"0s\" }\n",
    ] {
        let s = parse_str(bad_struct, WorkspaceFormat::Toml).unwrap();
        assert!(s.validate_structure().is_err(), "{bad_struct}");
    }
}

#[test]
fn auth_and_catalog_type_errors_pinpoint_entry_and_field_without_leaking_secrets() {
    let secret = "TOP_SECRET_MUST_NEVER_APPEAR_IN_DIAGNOSTIC";
    for (toml_doc, expected_path) in [
        (
            "version = 1\n[auth.s3_creds]\ntype = \"aws_chain\"\nscope = [\"s3://bucket\"]\n"
                .to_owned(),
            "at auth.s3_creds.scope:",
        ),
        (
            format!(
                "version = 1\n[auth.prod_s3]\ntype = \"s3\"\naccess_key_id = {{ literal = \"{secret}\" }}\nsecret_access_key = \"{secret}\"\n"
            ),
            "at auth.prod_s3.secret_access_key:",
        ),
        (
            "version = 1\n[auth.bad_kind]\ntype = \"kerberos\"\n".to_owned(),
            "at auth.bad_kind.type:",
        ),
        (
            "version = 1\n[auth.missing_key]\ntype = \"s3\"\naccess_key_id = { env = \"K\" }\n"
                .to_owned(),
            "at auth.missing_key.secret_access_key:",
        ),
        (
            "version = 1\n[catalogs.ext]\ntype = \"unknown\"\nuri = \"s3://b/p\"\n".to_owned(),
            "at catalogs.ext.type:",
        ),
        (
            "version = 1\n[catalogs.lake]\ntype = \"cas\"\nuri = [\"s3://b/p\"]\n".to_owned(),
            "at catalogs.lake.uri:",
        ),
    ] {
        let err = parse_str(&toml_doc, WorkspaceFormat::Toml).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(expected_path),
            "expected '{expected_path}' in '{msg}'"
        );
        assert!(!msg.contains(secret), "diagnostic leaked secret: {msg}");
    }

    // Profile overlay merge also reports `profiles.<profile>.auth.<name>.<field>`.
    let profile_doc = r#"version = 1
[auth.s3_creds]
type = "aws_chain"

[profiles.prod.auth.s3_creds]
scope = ["s3://prod-bucket"]
"#;
    let err = parse_str(profile_doc, WorkspaceFormat::Toml)
        .unwrap()
        .resolve_profile(Some("prod"))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("at profiles.prod.auth.s3_creds.scope:"),
        "unexpected profile error: {err}"
    );
}
