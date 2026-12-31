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

//! Runtime-agnostic narrow async I/O traits (`StorageIo`, `HttpIo`, `RequestSigner`, `Clock`)
//! with zero hard dependency on `tokio`, `reqwest`, or `opendal`.

use std::future::Future;
use std::pin::Pin;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use crate::error::Result;
use crate::rest_protocol::SigV4RejectionKind;
use crate::s3_cas::ConditionalWrite;
use crate::s3_cas::VersionedObject;

/// Heap-allocated, `Send` future returned by narrow async I/O traits so trait objects
/// (`Arc<dyn StorageIo>`, `Arc<dyn HttpIo>`) work across any async runtime without coupling to
/// `tokio`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Narrow async conditional object-store interface backing [`crate::AsyncS3CasCatalog`].
///
/// Implementations may wrap OpenDAL, AWS SDK, GCS, Azure Blob, local filesystems, or in-memory
/// test doubles without locking catalog orchestration to any single storage crate.
pub trait StorageIo: Send + Sync {
    /// Validate storage-specific path constraints without performing I/O.
    fn validate_object_path(&self, _path: &str) -> Result<()> {
        Ok(())
    }

    /// Read the full byte payload at `path`.
    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Vec<u8>>>;

    /// Read an object together with its current concurrency token (ETag), or `Ok(None)` if
    /// missing.
    fn get_with_etag<'a>(&'a self, path: &'a str)
    -> BoxFuture<'a, Result<Option<VersionedObject>>>;

    /// Return whether an object exists at `path`.
    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(self.get_with_etag(path).await?.is_some()) })
    }

    /// Unconditionally write `bytes` to `path` (only for immutable content-addressed or UUID
    /// objects).
    fn put<'a>(&'a self, path: &'a str, bytes: &'a [u8]) -> BoxFuture<'a, Result<()>>;

    /// Atomically create `path` only if it does not already exist (`If-None-Match: *`).
    fn put_if_not_exists<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<ConditionalWrite>>;

    /// Atomically replace `path` only if its current ETag matches `expected_etag`
    /// (`If-Match: <expected_etag>`).
    fn put_if_match<'a>(
        &'a self,
        path: &'a str,
        expected_etag: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<ConditionalWrite>>;

    /// Best-effort unconditional deletion of `path` (must succeed if already absent).
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Best-effort batch deletion of multiple object paths.
    fn delete_many<'a>(&'a self, keys: &'a [String]) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for key in keys {
                self.delete(key).await?;
            }
            Ok(())
        })
    }

    /// Atomically delete `path` only if its current ETag matches `expected_etag`.
    fn delete_if_match<'a>(
        &'a self,
        path: &'a str,
        expected_etag: &'a str,
    ) -> BoxFuture<'a, Result<ConditionalWrite>>;

    /// List absolute object locations under `prefix`, sorted lexically.
    fn list_prefix<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>>>;
}

/// Outbound HTTP request passed to [`HttpIo::send`].
#[derive(Clone, Copy, Debug)]
pub struct HttpRequest<'a> {
    pub method: &'a str,
    pub url: &'a str,
    pub headers: &'a [(&'a str, &'a str)],
    pub body: Option<&'a [u8]>,
    /// `true` for idempotent reads and token fetches where transport retries are safe; `false`
    /// for mutating requests where retrying could duplicate a commit.
    pub idempotent: bool,
}

/// Inbound HTTP response returned by [`HttpIo::send`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Narrow async HTTP transport interface backing [`crate::AsyncRestClient`].
pub trait HttpIo: Send + Sync {
    /// Execute a single HTTP request and return its status, response headers, and body bytes.
    fn send<'a>(&'a self, request: HttpRequest<'a>) -> BoxFuture<'a, Result<HttpResponse>>;
}

/// Pluggable async request signer (e.g. AWS SigV4 for S3 Tables or Glue REST catalogs) with
/// rejection classification and credential renewal.
pub trait RequestSigner: Send + Sync {
    /// Service name signed for (e.g. `"s3tables"` or `"glue"`).
    fn service(&self) -> &str;

    /// Ensure credentials are available before sending a mutating publication request.
    fn prepare<'a>(&'a self) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Compute signature headers to attach to the outbound request.
    fn sign<'a>(
        &'a self,
        method: &'a str,
        url: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: &'a [u8],
    ) -> BoxFuture<'a, Result<Vec<(String, String)>>>;

    /// Inspect a non-2xx HTTP response and return `Some((reason, kind))` when the server rejected
    /// the request signature or credentials.
    fn classify_rejection(&self, _response: &HttpResponse) -> Option<(String, SigV4RejectionKind)> {
        None
    }

    /// Attempt to renew credentials or adjust clock skew after a retryable rejection.
    /// Returns `Ok(true)` if renewed and the caller should retry once.
    fn renew<'a>(&'a self, _rejection: SigV4RejectionKind) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { Ok(false) })
    }
}

/// Wall-clock millisecond source used for deterministic OAuth2 token expiration checks without
/// coupling to `std::time::Instant` or a specific async runtime.
pub trait Clock: Send + Sync {
    /// Current time in milliseconds since Unix epoch.
    fn now_ms(&self) -> u64;
}

/// Default [`Clock`] backed by [`SystemTime::now`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}
