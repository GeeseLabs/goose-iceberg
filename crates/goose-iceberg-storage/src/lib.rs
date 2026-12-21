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

//! Synchronous, table-scoped immutable storage. Pass absolute locations to all
//! operations. Remote keys are opaque, including percent signs and repeated slashes.
use std::path::Path;
use std::sync::LazyLock;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::Catalog;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::LocalCatalog;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_spec::location::file_uri;
use goose_iceberg_spec::location::object_key;
use opendal::ErrorKind;
use opendal::Operator;
use opendal::options;
use opendal::raw::OpWrite;
use opendal::raw::Service;
use opendal::raw::oio::Delete;
use opendal::raw::oio::List;
use opendal::raw::oio::Read;
use opendal::raw::oio::ReadStream;
use opendal::raw::oio::Write;
use opendal::services;
pub use opendal::services::S3 as S3Builder;
use tokio::runtime::Builder;
use tokio::runtime::Handle;
use tokio::runtime::Runtime;

mod cpu;

pub trait StorageOps: ObjectIO {
    fn exists(&self, path: &str) -> Result<bool>;
    fn head_len(&self, path: &str) -> Result<u64>;
    /// Absolute locations sorted lexically. An empty prefix lists the whole root.
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;
    fn delete(&self, path: &str) -> Result<()>;
    /// True for a new object, false for an identical retry, error for a collision.
    fn put_if_absent(&self, path: &str, bytes: &[u8]) -> Result<bool>;
}

// One shared driver, independent of the engine's executor. Do not nest
// block_on even when called from a current-thread runtime.
fn wait<T: Send>(task: impl Future<Output = Result<T>> + Send) -> Result<T> {
    static RT: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
        Builder::new_multi_thread()
            .worker_threads(cpu::workers())
            .enable_all()
            .build()
    });
    let rt = RT.as_ref().context("storage runtime")?;
    if Handle::try_current().is_ok() {
        std::thread::scope(|s| {
            s.spawn(|| rt.block_on(task))
                .join()
                .map_err(|_| anyhow::anyhow!("storage worker panicked"))?
        })
    } else {
        rt.block_on(task)
    }
}

pub struct OpendalObjectIO {
    op: Operator,
    // For remote stores keep the prefix in the key, never in OpenDAL's normalized root.
    authority: String,
    prefix: String,
    local: Option<LocalCatalog>,
}

/// The same implementation backed by an isolated OpenDAL memory service.
pub type MemoryObjectIO = OpendalObjectIO;

fn validate_key(key: &str) -> Result<()> {
    ensure!(
        !key.starts_with('/')
            && !key.contains('\0')
            && !key.split('/').any(|s| matches!(s, "." | "..")),
        "invalid object key"
    );
    Ok(())
}

impl OpendalObjectIO {
    /// Create a fresh hermetic memory store scoped to a memory:// or s3:// URI.
    pub fn memory(root: &str) -> Result<Self> {
        Self::remote(root, None)
    }

    /// The caller supplies region, endpoint and credentials via the S3 builder.
    /// Bucket and prefix are determined solely by the table URI.
    pub fn s3(root: &str, builder: S3Builder) -> Result<Self> {
        Self::remote(root, Some(builder))
    }

    fn remote(root: &str, s3: Option<services::S3>) -> Result<Self> {
        let (scheme, rest) = root.split_once("://").context("expected bucket URI")?;
        ensure!(
            scheme == "s3" || (scheme == "memory" && s3.is_none()),
            "wrong scheme"
        );
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        ensure!(
            !bucket.is_empty()
                && bucket
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
                && !matches!(bucket, "." | ".."),
            "invalid bucket"
        );
        validate_key(prefix)?;
        let op = if let Some(builder) = s3 {
            opendal::install_default();
            Operator::new(builder.bucket(bucket).root("/"))?
        } else {
            Operator::new(services::Memory::default())?
        };
        Ok(Self {
            op,
            authority: format!("{scheme}://{bucket}/"),
            prefix: prefix.strip_suffix('/').unwrap_or(prefix).into(),
            local: None,
        })
    }

    pub fn fs(root: impl AsRef<Path>) -> Result<Self> {
        let local = LocalCatalog::new(root)?;
        let path = object_key(local.location())?;
        let op = Operator::new(services::Fs::default().root(&path))?;
        Ok(Self {
            op,
            authority: format!("{}/", path.trim_end_matches('/')),
            prefix: String::new(),
            local: Some(local),
        })
    }

    fn resolve(&self, path: &str, listing: bool) -> Result<String> {
        if listing && path.is_empty() {
            return Ok(if self.prefix.is_empty() {
                String::new()
            } else {
                format!("{}/", self.prefix)
            });
        }
        let full = object_key(path)?;
        if let Some(local) = &self.local {
            local.validate_object_path(&full)?;
        }
        let root = self.authority.trim_end_matches('/');
        let key = if listing && full == root {
            ""
        } else {
            full.strip_prefix(&self.authority)
                .context("wrong storage root")?
        };
        validate_key(key)?;
        if !self.prefix.is_empty() {
            if listing && key == self.prefix {
                return Ok(format!("{key}/"));
            }
            ensure!(
                key.strip_prefix(&self.prefix)
                    .is_some_and(|p| p.starts_with('/')),
                "outside table prefix"
            );
        }
        ensure!(
            listing || (!key.is_empty() && !key.ends_with('/') && !path.ends_with('/')),
            "expected object"
        );
        let mut out = key.to_owned();
        if listing && !out.is_empty() && path.ends_with('/') && !out.ends_with('/') {
            out.push('/');
        }
        Ok(out)
    }

    pub fn key(&self, path: &str) -> Result<String> {
        self.resolve(path, false)
    }

    fn stat(&self, path: &str) -> Result<Option<u64>> {
        let key = self.key(path)?;
        wait(async {
            match self
                .op
                .service()
                .stat(self.op.context(), &key, Default::default())
                .await
            {
                Ok(r) => {
                    let meta = r.into_metadata();
                    ensure!(meta.is_file(), "expected a file");
                    Ok(Some(meta.content_length()))
                }
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }

    // FsLister trims whitespace. Walk native names so escaped file URIs round-trip.
    fn list_local(&self, local: &LocalCatalog, prefix: &str) -> Result<Vec<String>> {
        local.validate_object_path(&self.authority)?;
        let root = Path::new(&self.authority);
        let mut dirs = vec![root.to_path_buf()];
        let mut result = Vec::new();
        while let Some(dir) = dirs.pop() {
            let entries = match std::fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                let entry = entry?;
                let path = entry.path();
                let key = path.strip_prefix(root)?.to_str().context("non-UTF8 path")?;
                let kind = entry.file_type()?;
                if kind.is_dir()
                    && (key.starts_with(prefix) || prefix.starts_with(&format!("{key}/")))
                {
                    dirs.push(path);
                } else if key.starts_with(prefix) {
                    ensure!(kind.is_file(), "unsupported filesystem entry");
                    result.push(file_uri(path.to_str().context("non-UTF8 path")?)?);
                }
            }
        }
        Ok(result)
    }
}

// Operator methods normalize keys. Use the underlying service for every
// operation, including the verification read after a conditional write.
impl ObjectIO for OpendalObjectIO {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        self.key(path).map(drop)
    }

    fn get(&self, path: &str) -> Result<Vec<u8>> {
        let key = self.key(path)?;
        wait(async {
            let reader = self
                .op
                .service()
                .read(self.op.context(), &key, Default::default())?;
            let (_, mut stream) = reader.open(Default::default()).await?;
            Ok(stream.read_all().await?.to_vec())
        })
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.put_if_absent(path, bytes).map(drop)
    }
}

impl StorageOps for OpendalObjectIO {
    fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.stat(path)?.is_some())
    }
    fn head_len(&self, path: &str) -> Result<u64> {
        self.stat(path)?.context("missing object")
    }
    fn delete(&self, path: &str) -> Result<()> {
        let key = self.key(path)?;
        if self.local.is_some() {
            ensure!(
                !key.eq_ignore_ascii_case("metadata/.commit.lock")
                    && !key.eq_ignore_ascii_case("metadata/version-hint.text"),
                "catalog-owned path"
            );
            // OpenDAL also deletes empty directories. Unlink only files in one operation.
            return match std::fs::remove_file(Path::new(&self.authority).join(&key)) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e.into()),
            };
        }
        wait(async {
            let mut d = self.op.service().delete(self.op.context())?;
            d.delete(&key, Default::default()).await?;
            d.close().await?;
            Ok(())
        })
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let key = self.resolve(prefix, true)?;
        let mut paths = if let Some(local) = &self.local {
            self.list_local(local, &key)?
        } else {
            wait(async {
                let opts = options::ListOptions {
                    recursive: true,
                    ..Default::default()
                };
                let mut lister = self.op.service().list(
                    self.op.context(),
                    if key.is_empty() { "/" } else { &key },
                    opts.into(),
                )?;
                let mut paths = Vec::new();
                while let Some(entry) = lister.next().await? {
                    if !entry.mode().is_dir() && entry.path().starts_with(&key) {
                        let path = format!("{}{}", self.authority, entry.path());
                        self.validate_object_path(&path)?;
                        paths.push(path);
                    }
                }
                Ok(paths)
            })?
        };
        paths.sort();
        Ok(paths)
    }
    fn put_if_absent(&self, path: &str, bytes: &[u8]) -> Result<bool> {
        let key = self.key(path)?;
        if let Some(local) = &self.local {
            return local.put_if_absent(path, bytes);
        }
        let cap = self.op.info().capability();
        ensure!(
            cap.write_with_if_not_exists,
            "conditional writes unavailable"
        );
        let opts = options::WriteOptions {
            if_not_exists: true,
            ..Default::default()
        };
        let (args, _) = OpWrite::from_options(&cap, opts)?;
        let created = wait(async {
            let body = opendal::Buffer::from(bytes.to_vec());
            let attempt = async || {
                let mut writer = self
                    .op
                    .service()
                    .write(self.op.context(), &key, args.clone())?;
                writer.write(body.clone()).await?;
                writer.close().await
            };
            // A concurrent S3 PUT may still be in flight. Retry conditionally
            // before reading back an object that might not yet be visible.
            let mut result = attempt().await;
            for delay_ms in [10, 20, 40] {
                if !matches!(&result, Err(e) if e.kind() == ErrorKind::Conflict && e.is_temporary())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                result = attempt().await;
            }
            match result {
                Ok(_) => Ok(true),
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists
                    ) =>
                {
                    Ok(false)
                }
                Err(e) => Err(e.into()),
            }
        })?;
        if !created {
            ensure!(self.get(path)? == bytes, "immutable object already exists");
        }
        Ok(created)
    }
}

impl CasObjectStore for OpendalObjectIO {
    fn get_with_etag(&self, path: &str) -> Result<Option<VersionedObject>> {
        let key = self.key(path)?;
        ensure!(
            self.local.is_none(),
            "conditional ETag reads require an object store backend"
        );
        wait(async {
            let reader = self
                .op
                .service()
                .read(self.op.context(), &key, Default::default())?;
            match reader.open(Default::default()).await {
                Ok((rp, mut stream)) => {
                    let etag = rp
                        .metadata()
                        .and_then(|m| m.etag())
                        .context("object store response missing ETag")?
                        .to_owned();
                    ensure!(
                        !etag.is_empty(),
                        "object store response returned empty ETag"
                    );
                    let bytes = stream.read_all().await?.to_vec();
                    Ok(Some(VersionedObject { etag, bytes }))
                }
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }

    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> Result<ConditionalWrite> {
        let key = self.key(path)?;
        ensure!(
            self.local.is_none(),
            "conditional ETag writes require an object store backend"
        );
        let cap = self.op.info().capability();
        ensure!(
            cap.write_with_if_not_exists,
            "conditional If-None-Match writes unavailable"
        );
        let opts = options::WriteOptions {
            if_not_exists: true,
            ..Default::default()
        };
        let (args, _) = OpWrite::from_options(&cap, opts)?;
        wait(async {
            let body = opendal::Buffer::from(bytes.to_vec());
            let mut writer = self.op.service().write(self.op.context(), &key, args)?;
            writer.write(body).await?;
            match writer.close().await {
                Ok(meta) => {
                    let etag = meta
                        .etag()
                        .context("conditional write response missing ETag")?
                        .to_owned();
                    ensure!(!etag.is_empty(), "conditional write returned empty ETag");
                    Ok(ConditionalWrite::Written { etag })
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConditionNotMatch
                            | ErrorKind::AlreadyExists
                            | ErrorKind::Conflict
                    ) =>
                {
                    Ok(ConditionalWrite::PreconditionFailed)
                }
                Err(e) => Err(e.into()),
            }
        })
    }

    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> Result<ConditionalWrite> {
        ensure!(!expected_etag.is_empty(), "expected ETag cannot be empty");
        let key = self.key(path)?;
        ensure!(
            self.local.is_none(),
            "conditional ETag writes require an object store backend"
        );
        let cap = self.op.info().capability();
        ensure!(
            cap.write_with_if_match,
            "conditional If-Match writes unavailable"
        );
        let opts = options::WriteOptions {
            if_match: Some(expected_etag.to_owned()),
            ..Default::default()
        };
        let (args, _) = OpWrite::from_options(&cap, opts)?;
        wait(async {
            let body = opendal::Buffer::from(bytes.to_vec());
            let mut writer = self.op.service().write(self.op.context(), &key, args)?;
            writer.write(body).await?;
            match writer.close().await {
                Ok(meta) => {
                    let etag = meta
                        .etag()
                        .context("conditional write response missing ETag")?
                        .to_owned();
                    ensure!(!etag.is_empty(), "conditional write returned empty ETag");
                    Ok(ConditionalWrite::Written { etag })
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConditionNotMatch | ErrorKind::Conflict | ErrorKind::NotFound
                    ) =>
                {
                    Ok(ConditionalWrite::PreconditionFailed)
                }
                Err(e) => Err(e.into()),
            }
        })
    }

    fn delete(&self, path: &str) -> Result<()> {
        StorageOps::delete(self, path)
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        StorageOps::list_prefix(self, prefix)
    }
}

#[cfg(test)]
#[test]
fn remote_identity_is_lexical() -> Result<()> {
    let io = MemoryObjectIO::memory("memory://bucket/a//b")?;
    assert_eq!(io.key("memory://bucket/a//b/ x//y ")?, "a//b/ x//y ");
    for path in [
        "memory://bucket/a/b/x",
        "memory://bucket/a//b/./x",
        "memory://bucket/a//b/../x",
        "memory://bucket/a//b/",
        "memory://bucket/a//b",
    ] {
        assert!(io.key(path).is_err());
    }
    Ok(())
}
