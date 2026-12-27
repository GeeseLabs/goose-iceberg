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
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_workspace::ClientConfig;
use goose_iceberg_workspace::ErrorKind;
use goose_iceberg_workspace::WorkspaceError;
use goose_iceberg_workspace::client_config::ENV_GOOSE_CONFIG;
use goose_iceberg_workspace::client_config::ENV_GOOSE_CONNECT;
use goose_iceberg_workspace::client_config::ENV_GOOSE_ENDPOINT;
use goose_iceberg_workspace::client_config::ENV_GOOSE_PROFILE;
use goose_iceberg_workspace::client_config::ENV_GOOSE_WORKSPACE;
use goose_iceberg_workspace::client_config::find_existing_client_config_path_with;
use goose_iceberg_workspace::client_config::resolve_client_config_path_with;
use goose_iceberg_workspace::non_empty_env;
use goose_iceberg_workspace::non_empty_env_with;
use goose_iceberg_workspace::resolve_connect_env_with;
use tempfile::tempdir;

#[test]
fn parses_full_five_section_goose_toml_ignoring_server_sections() {
    let goose_toml = r#"
[client]
connect = "prod"
workspace = "/srv/Goosefile.toml"
catalog = "curated"
format = "markdown"
ascii = true
timing = true
max_rows = 200
history_file = "~/.goose_history"

[connection.prod]
endpoint = "https://coord.example:8443"
token_file = "tokens/prod.tok"

[connection.staging]
url = "https://staging.example:8443"
token_env = "STAGING_TOKEN"
timeout_ms = 15000

[execution]
threads = 8
memory_limit = "4 GiB"
scratch_dir = "/tmp/goose-scratch"
timeout = "60s"
max_scan = "100 GiB"
stage_execution_mode = "auto"

[server]
http = "0.0.0.0:8080"
pg_port = 5432
auto_compact = true
drain_timeout = "30s"
idle_exit = "300s"

[auth]
default_deny = true
token_file = "/etc/goose/admin.tok"

[auth.catalogs.curated]
allow_roles = ["analyst"]
write_roles = ["gooseflow"]
"#;

    let cfg = ClientConfig::parse_str(goose_toml).unwrap();
    assert_eq!(cfg.default_connect(), Some("prod"));
    assert_eq!(cfg.client.workspace.as_deref(), Some("/srv/Goosefile.toml"));
    assert_eq!(cfg.client.catalog.as_deref(), Some("curated"));
    assert_eq!(cfg.connection_names(), vec!["prod", "staging"]);

    let prod = cfg.connection("prod").unwrap();
    assert_eq!(prod.endpoint, "https://coord.example:8443");
    assert_eq!(
        prod.token_file.as_deref(),
        Some(Path::new("tokens/prod.tok"))
    );
    assert_eq!(prod.token_env, None);

    let staging = cfg.connection("staging").unwrap();
    assert_eq!(staging.endpoint, "https://staging.example:8443");
    assert_eq!(staging.token_env.as_deref(), Some("STAGING_TOKEN"));
    assert_eq!(staging.timeout_ms, Some(15_000));
}

#[test]
fn supports_legacy_config_toml_aliases_and_anchors_relative_token_file() {
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    fs::write(
        &cfg_path,
        r#"
[client]
connection = "legacy_prod"

[connections.legacy_prod]
url = "http://127.0.0.1:8080"
token_file = "secrets/bearer.txt"

[repl]
history_size = 500

[output]
timing = true

[cache]
cache_disk = "1 GiB"

[pool]
scale_out_threshold = "512 MiB"

[access]
default_deny = false
"#,
    )
    .unwrap();

    let cfg = ClientConfig::load_from_path(&cfg_path).unwrap();
    assert_eq!(cfg.default_connect(), Some("legacy_prod"));
    let conn = cfg.connection("legacy_prod").unwrap();
    assert_eq!(conn.endpoint, "http://127.0.0.1:8080");
    assert_eq!(
        conn.token_file.as_deref(),
        Some(dir.path().join("secrets/bearer.txt").as_path())
    );

    // `[defaults].connection` fallback works when `[client].connect` is unset.
    let defaults_only = ClientConfig::parse_str(
        r#"
[defaults]
connection = "fallback"

[connection.fallback]
endpoint = "https://fallback.example"
"#,
    )
    .unwrap();
    assert_eq!(defaults_only.default_connect(), Some("fallback"));

    // Custom reader works without touching `std::fs`.
    let custom = ClientConfig::load_from_path_with_reader(
        Path::new("/home/alice/.config/goose/goose.toml"),
        |_| {
            Ok(r#"
[client]
connect = "dev"
[connection.dev]
endpoint = "http://localhost:8080"
token_file = "dev.tok"
"#
            .to_owned())
        },
    )
    .unwrap();
    assert_eq!(
        custom.connection("dev").unwrap().token_file.as_deref(),
        Some(Path::new("/home/alice/.config/goose/dev.tok"))
    );
}

#[test]
fn anchor_paths_expands_tilde_without_prepending_base_dir() {
    let raw = r#"
[connection.tilde]
endpoint = "https://prod.example"
token_file = "~/.config/goose/prod.tok"

[connection.rel]
endpoint = "https://staging.example"
token_file = "tokens/prod.tok"

[connection.abs]
endpoint = "https://corp.example"
token_file = "/etc/goose/corp.tok"
"#;

    let mut with_home = ClientConfig::parse_str(raw).unwrap();
    with_home.anchor_paths_with_home(Path::new("/srv/config"), Some(Path::new("/home/alice")));
    assert_eq!(
        with_home.connection("tilde").unwrap().token_file.as_deref(),
        Some(Path::new("/home/alice/.config/goose/prod.tok"))
    );
    assert_eq!(
        with_home.connection("rel").unwrap().token_file.as_deref(),
        Some(Path::new("/srv/config/tokens/prod.tok"))
    );
    assert_eq!(
        with_home.connection("abs").unwrap().token_file.as_deref(),
        Some(Path::new("/etc/goose/corp.tok"))
    );

    // When home is unavailable, leading `~` stays untouched and is never joined onto `base_dir`.
    let mut without_home = ClientConfig::parse_str(raw).unwrap();
    without_home.anchor_paths_with_home(Path::new("/srv/config"), None);
    assert_eq!(
        without_home
            .connection("tilde")
            .unwrap()
            .token_file
            .as_deref(),
        Some(Path::new("~/.config/goose/prod.tok"))
    );
    assert_eq!(
        without_home
            .connection("rel")
            .unwrap()
            .token_file
            .as_deref(),
        Some(Path::new("/srv/config/tokens/prod.tok"))
    );
    assert_eq!(
        without_home
            .connection("abs")
            .unwrap()
            .token_file
            .as_deref(),
        Some(Path::new("/etc/goose/corp.tok"))
    );

    // Loading from disk with `~/` never corrupts the path with `<base_dir>/~/...`.
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("goose.toml");
    fs::write(&cfg_path, raw).unwrap();
    let loaded = ClientConfig::load_from_path(&cfg_path).unwrap();
    let tilde_path = loaded
        .connection("tilde")
        .unwrap()
        .token_file
        .as_ref()
        .unwrap();
    assert!(
        !tilde_path.starts_with(dir.path()),
        "tilde token_file must not be prefixed with base_dir: {}",
        tilde_path.display()
    );
    assert!(
        tilde_path.ends_with(Path::new(".config/goose/prod.tok")),
        "unexpected expanded path: {}",
        tilde_path.display()
    );
}

#[test]
fn discovers_goose_toml_first_with_config_toml_fallback() {
    let make_env = |pairs: &[(&str, &str)]| {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |k: &str| map.get(k).cloned()
    };

    let home_goose = PathBuf::from("/home/u/.config/goose/goose.toml");
    let home_legacy = PathBuf::from("/home/u/.config/goose/config.toml");

    // 1. Both exist -> prefers goose.toml.
    let both: BTreeSet<PathBuf> = [home_goose.clone(), home_legacy.clone()].into();
    let resolved = resolve_client_config_path_with(None, make_env(&[("HOME", "/home/u")]), |p| {
        both.contains(p)
    });
    assert_eq!(resolved, Some(home_goose.clone()));

    // 2. Only legacy config.toml exists -> falls back to config.toml.
    let legacy_only: BTreeSet<PathBuf> = [home_legacy.clone()].into();
    let resolved = resolve_client_config_path_with(None, make_env(&[("HOME", "/home/u")]), |p| {
        legacy_only.contains(p)
    });
    assert_eq!(resolved, Some(home_legacy.clone()));
    assert_eq!(
        find_existing_client_config_path_with(None, make_env(&[("HOME", "/home/u")]), |p| {
            legacy_only.contains(p)
        },),
        Some(home_legacy)
    );

    // 3. Neither exists -> resolve returns primary goose.toml; find_existing returns None.
    let resolved =
        resolve_client_config_path_with(None, make_env(&[("HOME", "/home/u")]), |_| false);
    assert_eq!(resolved, Some(home_goose));
    assert_eq!(
        find_existing_client_config_path_with(None, make_env(&[("HOME", "/home/u")]), |_| false,),
        None
    );

    // 4. Absolute XDG_CONFIG_HOME overrides HOME; relative XDG_CONFIG_HOME is ignored.
    let xdg_goose = PathBuf::from("/etc/xdg/goose/goose.toml");
    assert_eq!(
        resolve_client_config_path_with(
            None,
            make_env(&[("XDG_CONFIG_HOME", "/etc/xdg"), ("HOME", "/home/u")]),
            |p| p == xdg_goose,
        ),
        Some(xdg_goose)
    );
    assert_eq!(
        resolve_client_config_path_with(
            None,
            make_env(&[("XDG_CONFIG_HOME", "relative/xdg"), ("HOME", "/home/u")]),
            |_| false,
        ),
        Some(PathBuf::from("/home/u/.config/goose/goose.toml"))
    );

    // 5. GOOSE_CONFIG overrides XDG/HOME, and explicit path overrides GOOSE_CONFIG.
    assert_eq!(
        resolve_client_config_path_with(
            None,
            make_env(&[
                (ENV_GOOSE_CONFIG, "/custom/goose.toml"),
                ("HOME", "/home/u")
            ]),
            |_| false,
        ),
        Some(PathBuf::from("/custom/goose.toml"))
    );
    assert_eq!(
        resolve_client_config_path_with(
            Some(Path::new("/cli/override.toml")),
            make_env(&[(ENV_GOOSE_CONFIG, "/custom/goose.toml")]),
            |_| false,
        ),
        Some(PathBuf::from("/cli/override.toml"))
    );
    // Empty GOOSE_CONFIG="" falls through cleanly.
    assert_eq!(
        resolve_client_config_path_with(
            None,
            make_env(&[(ENV_GOOSE_CONFIG, "   "), ("HOME", "/home/u")]),
            |_| false,
        ),
        Some(PathBuf::from("/home/u/.config/goose/goose.toml"))
    );
}

#[test]
fn non_empty_env_and_resolve_connect_env_handle_empty_and_legacy_values() {
    let make_env = |pairs: &[(&str, &str)]| {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |k: &str| map.get(k).cloned()
    };

    // Unset process env returns None safely.
    assert_eq!(non_empty_env("GOOSE_WORKSPACE_UNSET_TEST_VAR_991827"), None);

    // Empty / whitespace-only GOOSE_PROFILE and GOOSE_WORKSPACE become None.
    let empty_env = make_env(&[(ENV_GOOSE_PROFILE, ""), (ENV_GOOSE_WORKSPACE, "  \t\n ")]);
    assert_eq!(non_empty_env_with(ENV_GOOSE_PROFILE, &empty_env), None);
    assert_eq!(non_empty_env_with(ENV_GOOSE_WORKSPACE, &empty_env), None);

    let set_env = make_env(&[
        (ENV_GOOSE_PROFILE, "prod"),
        (ENV_GOOSE_WORKSPACE, "/w/Goosefile.toml"),
    ]);
    assert_eq!(
        non_empty_env_with(ENV_GOOSE_PROFILE, &set_env).as_deref(),
        Some("prod")
    );
    assert_eq!(
        non_empty_env_with(ENV_GOOSE_WORKSPACE, &set_env).as_deref(),
        Some("/w/Goosefile.toml")
    );

    // GOOSE_CONNECT takes precedence over GOOSE_ENDPOINT.
    let both = make_env(&[
        (ENV_GOOSE_CONNECT, "https://connect.example"),
        (ENV_GOOSE_ENDPOINT, "https://legacy.example"),
    ]);
    assert_eq!(
        resolve_connect_env_with(&both).as_deref(),
        Some("https://connect.example")
    );

    // Empty GOOSE_CONNECT falls back to GOOSE_ENDPOINT.
    let fallback = make_env(&[
        (ENV_GOOSE_CONNECT, "   "),
        (ENV_GOOSE_ENDPOINT, "https://legacy.example"),
    ]);
    assert_eq!(
        resolve_connect_env_with(&fallback).as_deref(),
        Some("https://legacy.example")
    );

    // Both empty/unset -> None.
    let neither = make_env(&[(ENV_GOOSE_CONNECT, ""), (ENV_GOOSE_ENDPOINT, "\t")]);
    assert_eq!(resolve_connect_env_with(&neither), None);
}

#[test]
fn rejects_invalid_client_configs_and_redacts_secrets() {
    let cases = [
        // Duplicate connection across singular and plural sections
        r#"
[connection.prod]
endpoint = "https://a"
[connections.prod]
url = "https://b"
"#,
        // Both endpoint and url on same connection
        r#"
[connection.prod]
endpoint = "https://a"
url = "https://b"
"#,
        // Both connect and connection in [client]
        r#"
[client]
connect = "a"
connection = "b"
"#,
        // Empty endpoint
        r#"
[connection.prod]
endpoint = "   "
"#,
        // Multiple credential sources
        r#"
[connection.prod]
endpoint = "https://a"
token_file = "a.tok"
token_env = "A_TOK"
"#,
        // Zero timeout
        r#"
[connection.prod]
endpoint = "https://a"
timeout_ms = 0
"#,
        // Unknown field inside [connection.<name>]
        r#"
[connection.prod]
endpoint = "https://a"
bogus = true
"#,
        // Empty token_env
        r#"
[connection.prod]
endpoint = "https://a"
token_env = " "
"#,
    ];

    for bad in cases {
        let err = ClientConfig::parse_str(bad).unwrap_err();
        assert_eq!(
            err.kind(),
            ErrorKind::InvalidConfig,
            "case:\n{bad}\nerr: {err}"
        );
    }

    // Debug redacts bearer_token and URI password/query.
    let secret = "inline-secret-token-999";
    let cfg = ClientConfig::parse_str(&format!(
        r#"
[connection.prod]
endpoint = "https://alice:hunter2@coord.example:8443/v1?token=leak"
bearer_token = "{secret}"
"#
    ))
    .unwrap();
    let dbg = format!("{:?}", cfg.connection("prod").unwrap());
    assert!(!dbg.contains(secret), "{dbg}");
    assert!(!dbg.contains("hunter2"), "{dbg}");
    assert!(!dbg.contains("token=leak"), "{dbg}");
    assert!(dbg.contains("***"), "{dbg}");

    // Parse error on malformed client config redacts bearer_token line.
    let bad_toml = format!(
        "[connection.prod]\nendpoint = \"https://a\"\nbearer_token = \"{secret}\" broken\n"
    );
    let err = ClientConfig::parse_str(&bad_toml).unwrap_err();
    assert!(!err.message().contains(secret), "{err}");
    assert!(err.message().contains("[redacted]"), "{err}");

    // Reader IO error propagates cleanly.
    let err = ClientConfig::load_from_path_with_reader(Path::new("/nope/goose.toml"), |_| {
        Err(WorkspaceError::io("disk read failed"))
    })
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Io);
}
