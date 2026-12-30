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
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use anyhow::Result;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use goose_iceberg_storage::MemoryObjectIO;
use goose_iceberg_storage::OpendalObjectIO;
use goose_iceberg_storage::S3Builder;

#[derive(Default)]
struct MockS3State {
    objects: BTreeMap<String, (String, Vec<u8>)>,
    next_etag: u64,
}

struct MockS3Server {
    addr: SocketAddr,
    state: Arc<Mutex<MockS3State>>,
    shutdown: Arc<AtomicBool>,
    saw_if_none_match: Arc<AtomicU64>,
    saw_if_match: Arc<AtomicU64>,
    precondition_failures: Arc<AtomicU64>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl MockS3Server {
    fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(MockS3State::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let saw_if_none_match = Arc::new(AtomicU64::new(0));
        let saw_if_match = Arc::new(AtomicU64::new(0));
        let precondition_failures = Arc::new(AtomicU64::new(0));

        let s_state = state.clone();
        let s_shutdown = shutdown.clone();
        let s_inm = saw_if_none_match.clone();
        let s_im = saw_if_match.clone();
        let s_pf = precondition_failures.clone();

        let join = std::thread::spawn(move || {
            for incoming in listener.incoming() {
                if s_shutdown.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = incoming else {
                    continue;
                };
                let state = s_state.clone();
                let inm = s_inm.clone();
                let im = s_im.clone();
                let pf = s_pf.clone();
                std::thread::spawn(move || {
                    let _ = handle_connection(stream, &state, &inm, &im, &pf);
                });
            }
        });

        Ok(Self {
            addr,
            state,
            shutdown,
            saw_if_none_match,
            saw_if_match,
            precondition_failures,
            join: Some(join),
        })
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn count_metadata_files(&self, key_prefix: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .objects
            .keys()
            .filter(|k| k.starts_with(key_prefix) && k.ends_with(".metadata.json"))
            .count()
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_owned())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn xml_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn handle_connection(
    mut stream: TcpStream,
    state: &Mutex<MockS3State>,
    saw_if_none_match: &AtomicU64,
    saw_if_match: &AtomicU64,
    precondition_failures: &AtomicU64,
) -> Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(());
    }
    let mut parts = request_line.split_whitespace();
    let Some(method) = parts.next() else {
        return Ok(());
    };
    let Some(target) = parts.next() else {
        return Ok(());
    };

    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body)?;
    }

    let (raw_path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let path_without_slash = raw_path.strip_prefix('/').unwrap_or(raw_path);
    let (bucket, raw_key) = path_without_slash
        .split_once('/')
        .unwrap_or((path_without_slash, ""));
    let key = percent_decode(raw_key);

    match method {
        "GET" if raw_query.contains("list-type=2") => {
            let mut prefix = String::new();
            for pair in raw_query.split('&') {
                if let Some(val) = pair.strip_prefix("prefix=") {
                    prefix = percent_decode(val);
                }
            }
            let guard = state.lock().unwrap();
            let mut xml = String::from(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            );
            xml.push_str(&format!("<Name>{}</Name>", xml_escape(bucket)));
            xml.push_str(&format!("<Prefix>{}</Prefix>", xml_escape(&prefix)));
            xml.push_str("<IsTruncated>false</IsTruncated>");
            for (k, (etag, bytes)) in &guard.objects {
                if k.starts_with(&prefix) {
                    xml.push_str("<Contents>");
                    xml.push_str(&format!("<Key>{}</Key>", xml_escape(k)));
                    xml.push_str("<LastModified>2026-12-17T00:00:00.000Z</LastModified>");
                    xml.push_str(&format!("<ETag>{}</ETag>", xml_escape(etag)));
                    xml.push_str(&format!("<Size>{}</Size>", bytes.len()));
                    xml.push_str("</Contents>");
                }
            }
            xml.push_str("</ListBucketResult>");
            write_response(&mut stream, 200, &[], xml.as_bytes())?;
        }
        "GET" | "HEAD" => {
            let guard = state.lock().unwrap();
            if let Some((etag, bytes)) = guard.objects.get(&key) {
                let extra = [("ETag", etag.as_str())];
                if method == "HEAD" {
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        bytes.len()
                    )?;
                } else {
                    write_response(&mut stream, 200, &extra, bytes)?;
                }
            } else {
                let err = b"<Error><Code>NoSuchKey</Code></Error>";
                write_response(&mut stream, 404, &[], err)?;
            }
        }
        "PUT" => {
            let if_none_match = headers.get("if-none-match").map(String::as_str);
            let if_match = headers.get("if-match").map(String::as_str);
            let mut guard = state.lock().unwrap();
            if if_none_match == Some("*") {
                saw_if_none_match.fetch_add(1, Ordering::Relaxed);
                if guard.objects.contains_key(&key) {
                    precondition_failures.fetch_add(1, Ordering::Relaxed);
                    let err = b"<Error><Code>PreconditionFailed</Code></Error>";
                    write_response(&mut stream, 412, &[], err)?;
                    return Ok(());
                }
            }
            if let Some(expected) = if_match {
                saw_if_match.fetch_add(1, Ordering::Relaxed);
                let matched = guard
                    .objects
                    .get(&key)
                    .is_some_and(|(current_etag, _)| current_etag == expected);
                if !matched {
                    precondition_failures.fetch_add(1, Ordering::Relaxed);
                    let err = b"<Error><Code>PreconditionFailed</Code></Error>";
                    write_response(&mut stream, 412, &[], err)?;
                    return Ok(());
                }
            }
            guard.next_etag += 1;
            let etag = format!("\"s3-etag-{}\"", guard.next_etag);
            guard.objects.insert(key, (etag.clone(), body));
            write_response(&mut stream, 200, &[("ETag", etag.as_str())], b"")?;
        }
        "DELETE" => {
            state.lock().unwrap().objects.remove(&key);
            write_response(&mut stream, 204, &[], b"")?;
        }
        "POST" if raw_query.contains("delete") => {
            let xml_body = String::from_utf8_lossy(&body);
            let mut guard = state.lock().unwrap();
            let mut rest = xml_body.as_ref();
            while let Some(start) = rest.find("<Key>") {
                let after = &rest[start + 5..];
                let Some(end) = after.find("</Key>") else {
                    break;
                };
                let del_key = after[..end]
                    .replace("&amp;", "&")
                    .replace("&lt;", "<")
                    .replace("&gt;", ">")
                    .replace("&quot;", "\"")
                    .replace("&apos;", "'");
                guard.objects.remove(&del_key);
                rest = &after[end + 6..];
            }
            let resp =
                b"<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></DeleteResult>";
            write_response(&mut stream, 200, &[], resp)?;
        }
        _ => {
            write_response(&mut stream, 405, &[], b"Method Not Allowed")?;
        }
    }
    Ok(())
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<()> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        404 => "Not Found",
        405 => "Method Not Allowed",
        412 => "Precondition Failed",
        _ => "Status",
    };
    write!(stream, "HTTP/1.1 {status} {reason}\r\n")?;
    for (k, v) in headers {
        write!(stream, "{k}: {v}\r\n")?;
    }
    write!(
        stream,
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

fn append_snapshot(
    io: &dyn ObjectIO,
    prior: &TableMetadata,
    snapshot_id: i64,
    attempt: usize,
    worker: usize,
) -> goose_iceberg_catalog::Result<TableMetadata> {
    let location = prior.json()["location"].as_str().unwrap();
    let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
    let base = format!("{location}/metadata/snap-{snapshot_id}-{attempt}");
    let mut snap = Snapshot {
        snapshot_id,
        parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 1_700_000_000_000 + snapshot_id,
        manifest_list: format!("{base}.list"),
        summary: BTreeMap::from([
            ("operation".into(), "append".into()),
            ("wire.worker".into(), worker.to_string()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let data = Entry {
        path: format!("{location}/data/part-{snapshot_id}-{attempt}.parquet"),
        size: 32,
        snapshot: snapshot_id,
        count: 5,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };
    let (m, manifest_bytes) =
        manifest::encode_manifest(prior, &snap, format!("{base}.avro"), &[data], &[], [3; 16])?;
    io.put(&m.manifest_path, &manifest_bytes)?;
    let mut list = [m];
    manifest::allocate_list(prior, &mut snap, &mut list)?;
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [5; 16])?,
    )?;
    Ok(prior.with_snapshot(&snap)?)
}

#[test]
fn opendal_s3_cas_end_to_end_and_eight_concurrent_writers() -> Result<()> {
    let server = MockS3Server::start()?;
    let warehouse = "s3://lake/warehouse";
    let builder = S3Builder::default()
        .region("us-east-1")
        .endpoint(&server.endpoint())
        .disable_config_load()
        .disable_ec2_metadata()
        .access_key_id("test")
        .secret_access_key("secret");
    let io = Arc::new(OpendalObjectIO::s3(warehouse, builder)?);
    let catalog = S3CasCatalog::new(warehouse, io.clone())?;

    let ns = Namespace::single("prod.v1")?;
    let sub_ns = Namespace::new(["prod.v1", "events"])?;
    catalog.create_namespace(&ns, BTreeMap::from([("owner".into(), "team".into())]))?;
    catalog.create_namespace(&sub_ns, BTreeMap::new())?;
    assert_eq!(catalog.list_namespaces(None)?, vec![ns.clone()]);
    assert_eq!(catalog.list_namespaces(Some(&ns))?, vec![sub_ns.clone()]);

    catalog.update_namespace_properties(&ns, BTreeMap::from([("tier".into(), "1".into())]), &[])?;
    assert_eq!(catalog.load_namespace_properties(&ns)?["tier"], "1");

    let ident = TableIdent::new(sub_ns.clone(), "clicks.raw")?;
    let loc = catalog.default_table_location(&ident)?;
    let initial = TableMetadata::new(
        3,
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        &loc,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )?;
    let created = catalog.create_table(&ident, &initial)?;
    assert_eq!(catalog.list_tables(&sub_ns)?, vec![ident.clone()]);

    // Duplicate create and stale commit must trigger real HTTP 412 PreconditionFailed and clean
    // orphans.
    assert_eq!(
        catalog
            .create_table(&ident, &initial)
            .unwrap_err()
            .downcast_ref::<S3CasError>(),
        Some(&S3CasError::TableAlreadyExists(ident.clone()))
    );
    let first_snap = append_snapshot(io.as_ref(), &created.metadata, 9001, 0, 99)?;
    let stale_err = catalog
        .commit_table(&ident, "\"stale-etag\"", &first_snap)
        .unwrap_err();
    assert!(matches!(
        stale_err.downcast_ref::<S3CasError>(),
        Some(S3CasError::CommitConflict { .. })
    ));

    const WRITERS: usize = 8;
    const COMMITS_PER_WRITER: usize = 2;
    let barrier = Barrier::new(WRITERS);

    std::thread::scope(|s| -> Result<()> {
        let mut threads = Vec::with_capacity(WRITERS);
        for worker in 0..WRITERS {
            let catalog = catalog.clone();
            let ident = ident.clone();
            let io = io.clone();
            let barrier = &barrier;
            threads.push(s.spawn(move || -> Result<()> {
                barrier.wait();
                for step in 0..COMMITS_PER_WRITER {
                    let snapshot_id = (worker as i64) * 100 + (step as i64) + 1;
                    let mut attempt = 0usize;
                    loop {
                        let loaded = catalog.load_table(&ident)?;
                        let next = append_snapshot(
                            io.as_ref(),
                            &loaded.metadata,
                            snapshot_id,
                            attempt,
                            worker,
                        )?;
                        match catalog.commit_table(&ident, &loaded.etag, &next) {
                            Ok(_) => break,
                            Err(err)
                                if matches!(
                                    err.downcast_ref::<S3CasError>(),
                                    Some(S3CasError::CommitConflict { .. })
                                ) =>
                            {
                                attempt += 1;
                                assert!(attempt < 256, "exceeded retry budget over mock S3");
                            }
                            Err(err) => return Err(err.into()),
                        }
                    }
                }
                Ok(())
            }));
        }
        for t in threads {
            t.join().expect("wire writer panicked")?;
        }
        Ok(())
    })?;

    let final_table = catalog.load_table(&ident)?;
    let expected_commits = (WRITERS * COMMITS_PER_WRITER) as u64;
    assert_eq!(final_table.pointer.metadata_version, 1 + expected_commits);
    assert_eq!(
        final_table.metadata.snapshots().len(),
        WRITERS * COMMITS_PER_WRITER
    );

    let mut seqs = BTreeSet::new();
    for worker in 0..WRITERS {
        for step in 0..COMMITS_PER_WRITER {
            let snapshot_id = (worker as i64) * 100 + (step as i64) + 1;
            let snap = final_table.metadata.snapshots().get(&snapshot_id).unwrap();
            assert_eq!(snap.summary["wire.worker"], worker.to_string());
            seqs.insert(snap.sequence_number);
        }
    }
    assert_eq!(
        seqs.into_iter().collect::<Vec<_>>(),
        (1..=expected_commits).collect::<Vec<_>>()
    );

    // Wire-level verification: conditional headers and 412 conflicts were observed,
    // and zero orphan metadata JSONs remain.
    assert!(server.saw_if_none_match.load(Ordering::Relaxed) > 0);
    assert!(server.saw_if_match.load(Ordering::Relaxed) >= expected_commits);
    assert!(server.precondition_failures.load(Ordering::Relaxed) >= 1);
    let key_prefix = format!("{}/metadata/v", loc.strip_prefix("s3://lake/").unwrap());
    assert_eq!(
        server.count_metadata_files(&key_prefix),
        (1 + expected_commits) as usize
    );

    // Also verify the per-table Catalog trait handle works over the real HTTP S3 wire.
    let handle = catalog.open_table_handle(ident.clone())?;
    let mut handle_attempt = 0usize;
    let outcome = goose_iceberg_catalog::update(&handle, 16, |prior| {
        let prior = prior.expect("table must exist");
        let next = append_snapshot(&handle, prior, 8888, handle_attempt, 88)?;
        handle_attempt += 1;
        Ok(next)
    })?;
    assert!(matches!(
        outcome,
        goose_iceberg_catalog::CommitOutcome::Published(_)
    ));
    let expected_total_commits = expected_commits + 1;
    assert_eq!(
        server.count_metadata_files(&key_prefix),
        (1 + expected_total_commits) as usize
    );

    // Rename, drop with purge, and drop namespaces cleanly over HTTP S3.
    let renamed_ident = TableIdent::new(sub_ns.clone(), "clicks_archived")?;
    let renamed = catalog.rename_table(&ident, &renamed_ident)?;
    assert_eq!(renamed.pointer.metadata_version, 1 + expected_total_commits);
    assert!(!catalog.table_exists(&ident)?);
    assert!(catalog.table_exists(&renamed_ident)?);

    catalog.drop_table(&renamed_ident, true)?;
    assert_eq!(server.count_metadata_files(&key_prefix), 0);
    catalog.drop_namespace(&sub_ns)?;
    catalog.drop_namespace(&ns)?;
    assert!(catalog.list_namespaces(None)?.is_empty());
    Ok(())
}

#[test]
fn opendal_s3_cas_rejects_backends_without_if_match() -> Result<()> {
    let mem = MemoryObjectIO::memory("memory://lake/warehouse")?;
    assert!(
        mem.put_if_match("memory://lake/warehouse/a", "\"etag-1\"", b"x")
            .is_err()
    );

    let dir = tempfile::tempdir()?;
    let fs_io = OpendalObjectIO::fs(dir.path())?;
    let root =
        goose_iceberg_spec::location::file_uri(dir.path().canonicalize()?.to_str().unwrap())?;
    assert!(fs_io.get_with_etag(&format!("{root}/a")).is_err());
    assert!(fs_io.put_if_not_exists(&format!("{root}/a"), b"x").is_err());
    assert!(
        fs_io
            .put_if_match(&format!("{root}/a"), "\"etag-1\"", b"x")
            .is_err()
    );
    Ok(())
}
