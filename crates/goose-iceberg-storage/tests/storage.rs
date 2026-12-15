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

use std::fs;

use anyhow::Result;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_spec::location::file_uri;
use goose_iceberg_storage::MemoryObjectIO;
use goose_iceberg_storage::OpendalObjectIO;
use goose_iceberg_storage::StorageOps;

fn exercise(store: &dyn StorageOps, root: &str) -> Result<()> {
    let path = format!("{root}/data/name%20here");
    assert!(!store.exists(&path)?);
    assert!(store.put_if_absent(&path, b"abc")?);
    assert!(!store.put_if_absent(&path, b"abc")?);
    store.put(&path, b"abc")?;
    assert!(store.put(&path, b"xyz").is_err());
    assert_eq!(store.get(&path)?, b"abc");
    assert_eq!(store.head_len(&path)?, 3);
    store.put(&format!("{root}/database/file"), b"")?;
    assert_eq!(
        store.list_prefix(&format!("{root}/data/"))?,
        [path.as_str()]
    );
    assert_eq!(
        store.list_prefix(&format!("{root}/data/na"))?,
        [path.as_str()]
    );
    assert_eq!(store.list_prefix("")?.len(), 2);
    store.delete(&path)?;
    assert!(!store.exists(&path)?);
    assert!(store.get(&path).is_err());
    assert!(store.put(&format!("{root}/../outside"), b"x").is_err());
    let race = format!("{root}/data/race");
    std::thread::scope(|s| {
        let a = s.spawn(|| store.put(&race, b"first"));
        let b = s.spawn(|| store.put(&race, b"second"));
        assert_ne!(a.join().unwrap().is_ok(), b.join().unwrap().is_ok());
    });
    Ok(())
}

#[test]
fn memory_and_nested_runtime() -> Result<()> {
    let store = MemoryObjectIO::memory("s3://lake/table")?;
    exercise(&store, "s3://lake/table")?;
    let a = "s3://lake/table/a//b";
    let b = "s3://lake/table/a/b";
    store.put(a, b"A")?;
    store.put(b, b"B")?;
    assert_eq!(store.list_prefix("s3://lake/table/a/")?, [a, b]);
    assert_eq!(store.get(a)?, b"A");
    store.delete(a)?;
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            assert_eq!(store.get(b)?, b"B");
            Ok(())
        })
}

#[test]
fn local() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?.join("table #100%");
    let uri = file_uri(root.to_str().unwrap())?;
    let store = OpendalObjectIO::fs(&root)?;
    exercise(&store, &uri)?;
    store.put(&format!("{uri}/a%20%2520"), b"x")?;
    assert_eq!(std::fs::read(root.join("a %20"))?, b"x");
    assert!(store.get(&format!("{uri}/%2E%2E/x")).is_err());
    assert!(store.delete("s3://other/key").is_err());
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path(), root.join("link"))?;
        assert!(store.put(&format!("{uri}/link/out"), b"").is_err());
    }
    Ok(())
}

#[test]
fn local_delete_protects_catalog_controls_and_directories() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let uri = file_uri(root.to_str().unwrap())?;
    let store = OpendalObjectIO::fs(&root)?;
    fs::create_dir(root.join("metadata"))?;
    for key in ["metadata/.commit.lock", "metadata/version-hint.text"] {
        fs::write(root.join(key), b"control")?;
        assert!(store.delete(&format!("{uri}/{key}")).is_err());
        assert!(
            store
                .delete(&format!("{uri}/{}", key.to_ascii_uppercase()))
                .is_err()
        );
        assert_eq!(fs::read(root.join(key))?, b"control");
    }
    fs::create_dir(root.join("data"))?;
    assert!(store.delete(&format!("{uri}/data")).is_err());
    assert!(root.join("data").is_dir());

    let expired = "metadata/v1.metadata.json";
    fs::write(root.join(expired), b"expired")?;
    store.delete(&format!("{uri}/{expired}"))?;
    assert!(!root.join(expired).exists());
    store.delete(&format!("{uri}/{expired}"))?;
    Ok(())
}

#[test]
fn local_listing_missing_and_empty_roots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?.join("table");
    let uri = file_uri(root.to_str().unwrap())?;
    let store = OpendalObjectIO::fs(&root)?;
    let data = format!("{uri}/data/");
    assert!(store.list_prefix("")?.is_empty());
    assert!(store.list_prefix(&data)?.is_empty());
    // OpenDAL creates the root at construction. It can disappear before the first write.
    fs::remove_dir(&root)?;
    assert!(store.list_prefix("")?.is_empty());
    assert!(store.list_prefix(&data)?.is_empty());
    assert!(!root.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn local_listing_rejects_root_replaced_by_symlink() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("table");
    let store = OpendalObjectIO::fs(&root)?;
    let outside = dir.path().join("outside");
    fs::create_dir(&outside)?;
    fs::write(outside.join("other"), b"external")?;
    fs::remove_dir(&root)?;
    std::os::unix::fs::symlink(outside, root)?;
    assert!(store.list_prefix("").is_err());
    Ok(())
}

#[test]
fn s3_keys() -> Result<()> {
    let builder = || {
        opendal::services::S3::default()
            .region("us-east-1")
            .disable_config_load()
            .disable_ec2_metadata()
    };
    let store = OpendalObjectIO::s3("s3://lake/table", builder())?;
    assert_eq!(
        store.key("s3://lake/table/data/a//b.parquet")?,
        "table/data/a//b.parquet"
    );
    assert_eq!(store.key("s3://lake/table/%2F")?, "table/%2F");
    for path in [
        "s3://lake/table2/a",
        "s3://other/table/a",
        "s3://lake/table/a/../b",
        "file:///table/a",
        "https://lake/table/a",
    ] {
        assert!(store.key(path).is_err());
    }
    for root in ["s3:///table", "s3://lake/../x", "file:///table"] {
        assert!(OpendalObjectIO::s3(root, builder()).is_err());
    }
    Ok(())
}

#[test]
fn s3_conditional_put_retries_conflicts_and_preserves_the_wire_key() -> Result<()> {
    use std::io::BufRead;
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;
    let server = TcpListener::bind("127.0.0.1:0")?;
    let builder = opendal::services::S3::default()
        .region("us-east-1")
        .endpoint(&format!("http://{}", server.local_addr()?))
        .disable_config_load()
        .disable_ec2_metadata()
        .access_key_id("test")
        .secret_access_key("secret");
    let store = OpendalObjectIO::s3("s3://lake/table", builder)?;
    let handle = std::thread::spawn(move || -> Result<()> {
        let conflict = (
            "PUT",
            409,
            "<Error><Code>ConditionalRequestConflict</Code></Error>",
        );
        let exists = ("PUT", 412, "<Error><Code>PreconditionFailed</Code></Error>");
        for (verb, status, body) in [
            conflict,
            ("PUT", 200, ""),
            conflict,
            exists,
            ("GET", 200, "one"),
            ("PUT", 409, "<Error><Code>OperationAborted</Code></Error>"),
            exists,
            ("GET", 200, "two"),
            // A fourth conflict must reach the caller. Only a new call can succeed.
            conflict,
            conflict,
            conflict,
            conflict,
            ("PUT", 200, ""),
        ] {
            let (mut stream, _) = server.accept()?;
            let mut reader = BufReader::new(&stream);
            let mut line = String::new();
            reader.read_line(&mut line)?;
            assert_eq!(
                line.trim(),
                format!("{verb} /lake/table/data/a//b.parquet HTTP/1.1")
            );
            let mut headers = Vec::new();
            loop {
                let mut h = String::new();
                reader.read_line(&mut h)?;
                if h.trim().is_empty() {
                    break;
                }
                headers.push(h.trim().to_ascii_lowercase());
            }
            if verb == "PUT" {
                assert!(headers.iter().any(|h| h == "if-none-match: *"));
                let mut bytes = [0; 3];
                reader.read_exact(&mut bytes)?;
                assert_eq!(&bytes, b"one");
            }
            write!(
                stream,
                "HTTP/1.1 {status} Mock\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )?;
        }
        Ok(())
    });
    let path = "s3://lake/table/data/a//b.parquet";
    assert!(store.put_if_absent(path, b"one")?);
    assert!(!store.put_if_absent(path, b"one")?);
    let collision = store.put(path, b"one").unwrap_err();
    assert!(
        collision
            .to_string()
            .contains("immutable object already exists")
    );
    let exhausted = store.put_if_absent(path, b"one").unwrap_err();
    assert_eq!(
        exhausted.downcast_ref::<opendal::Error>().unwrap().kind(),
        opendal::ErrorKind::Conflict
    );
    assert!(store.put_if_absent(path, b"one")?);
    handle.join().unwrap()
}
