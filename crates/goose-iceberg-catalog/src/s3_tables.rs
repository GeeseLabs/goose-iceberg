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

//! AWS S3 Tables control plane for an existing table bucket and table.
//! Data-plane credentials and storage are supplied separately by the caller.
// SigV4 adapted from Postberg (Copyright 2026 Postberg Developers, Apache-2.0).
use std::sync::Arc;

use goose_iceberg_spec::TableMetadata;
use hmac::Hmac;
use hmac::KeyInit;
use hmac::Mac;
use reqwest::Method;
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::blocking::Request;
use reqwest::blocking::Response;
use reqwest::header::AUTHORIZATION;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HOST;
use reqwest::header::HeaderValue;
use serde_json::Value;
use serde_json::json;
use sha2::Digest;
use sha2::Sha256;
use time::OffsetDateTime;
use time::macros::format_description;

use crate::Catalog;
use crate::DurabilityUncertain;
use crate::ObjectIO;
use crate::error::Context;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::governance;
use crate::http;

pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

pub struct S3TablesConfig {
    pub table_bucket_arn: String,
    pub namespace: String,
    pub name: String,
    pub warehouse_location: String,
    pub endpoint: Option<String>,
    /// Set false only with a verified exclusion of managed compaction.
    pub managed_compaction: bool,
}

pub struct S3TablesCatalog {
    client: Client,
    base: String,
    region: String,
    credentials: AwsCredentials,
    location: String,
    io: Arc<dyn ObjectIO>,
    managed: bool,
}

fn mac(key: &[u8], text: &str) -> [u8; 32] {
    let mut h = Hmac::<Sha256>::new_from_slice(key).expect("arbitrary HMAC key");
    h.update(text.as_bytes());
    h.finalize().into_bytes().into()
}

fn sign(req: &mut Request, credentials: &AwsCredentials, region: &str, now: &str) -> Result<()> {
    let date = &now[..8];
    let scope = format!("{date}/{region}/s3tables/aws4_request");
    let payload = match req.body() {
        Some(b) => b.as_bytes().context("streaming body")?,
        None => &[],
    };
    let digest = hex::encode(Sha256::digest(payload));
    let url = req.url();
    ensure!(url.query().is_none(), "unexpected query");
    // S3 Tables is a non-S3 SigV4 service. Escape the already encoded ARN again.
    let uri = url
        .path()
        .split('/')
        .map(http::encode)
        .collect::<Vec<_>>()
        .join("/");
    let mut host = url.host_str().context("missing host")?.to_string();
    if let Some(port) = url.port() {
        host.push_str(&format!(":{port}"));
    }
    let method = req.method().clone();
    let headers = req.headers_mut();
    headers.insert(HOST, host.parse()?);
    headers.insert("x-amz-date", now.parse()?);
    headers.insert("x-amz-content-sha256", digest.parse()?);
    if let Some(token) = &credentials.session_token {
        let mut value = HeaderValue::from_str(token)?;
        value.set_sensitive(true);
        headers.insert("x-amz-security-token", value);
    }
    let mut names: Vec<_> = headers.keys().map(|k| k.as_str()).collect();
    names.sort_unstable();
    let signed = names.join(";");
    let mut canonical = String::new();
    for name in names {
        let value = headers[name]
            .to_str()?
            .split_ascii_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        canonical.push_str(&format!("{name}:{value}\n"));
    }
    let request = format!("{method}\n{uri}\n\n{canonical}\n{signed}\n{digest}");
    let hash = hex::encode(Sha256::digest(request));
    let key = mac(
        format!("AWS4{}", credentials.secret_access_key).as_bytes(),
        date,
    );
    let key = mac(&key, region);
    let key = mac(&key, "s3tables");
    let key = mac(&key, "aws4_request");
    let signature = hex::encode(mac(
        &key,
        &format!("AWS4-HMAC-SHA256\n{now}\n{scope}\n{hash}"),
    ));
    let mut auth = HeaderValue::from_str(&format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
        credentials.access_key_id
    ))?;
    auth.set_sensitive(true);
    headers.insert(AUTHORIZATION, auth);
    Ok(())
}

impl S3TablesCatalog {
    pub fn new(
        config: S3TablesConfig,
        credentials: AwsCredentials,
        io: Arc<dyn ObjectIO>,
    ) -> Result<Self> {
        let arn = &config.table_bucket_arn;
        let parts: Vec<_> = arn.split(':').collect();
        let ["arn", partition, "s3tables", region, account, resource] = parts.as_slice() else {
            bail!("invalid table bucket ARN")
        };
        let bucket = resource
            .strip_prefix("bucket/")
            .context("expected bucket ARN")?;
        let valid = |s: &str, extra: &[u8]| {
            s.bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || extra.contains(&c))
        };
        ensure!(
            partition.starts_with("aws")
                && valid(partition, b"-")
                && !region.is_empty()
                && valid(region, b"-")
                && account.len() == 12
                && account.bytes().all(|b| b.is_ascii_digit())
                && (3..=63).contains(&bucket.len())
                && valid(bucket, b"-_"),
            "invalid table bucket ARN"
        );
        for name in [&config.namespace, &config.name] {
            ensure!(
                (1..=255).contains(&name.len()) && valid(name, b"_"),
                "invalid table identifier"
            );
        }
        ensure!(
            !credentials.access_key_id.is_empty()
                && !credentials.secret_access_key.is_empty()
                && credentials
                    .session_token
                    .as_ref()
                    .is_none_or(|s| !s.is_empty()),
            "invalid credentials"
        );
        let endpoint = config
            .endpoint
            .unwrap_or_else(|| format!("https://s3tables.{region}.amazonaws.com"));
        let base = format!(
            "{}/tables/{}/{}/{}",
            endpoint.trim_end_matches('/'),
            http::encode(arn),
            config.namespace,
            config.name
        );
        let location = config.warehouse_location;
        ensure!(
            location
                .strip_prefix("s3://")
                .is_some_and(|p| !p.is_empty() && !p.starts_with('/')),
            "expected S3 warehouse"
        );
        Ok(Self {
            client: http::client(&endpoint)?,
            base,
            region: region.to_string(),
            credentials,
            location: location.trim_end_matches('/').into(),
            io,
            managed: config.managed_compaction,
        })
    }

    fn request(&self, path: &str, body: Option<Value>) -> Result<Response> {
        let url = format!("{}/{path}", self.base);
        let publish = body.is_some();
        let mut req = match body {
            None => self.client.request(Method::GET, url),
            Some(v) => self
                .client
                .put(url)
                .header(CONTENT_TYPE, "application/json")
                .body(serde_json::to_vec(&v)?),
        }
        .build()?;
        let now = OffsetDateTime::now_utc().format(format_description!(
            "[year][month][day]T[hour][minute][second]Z"
        ))?;
        sign(&mut req, &self.credentials, &self.region, &now)?;
        http::send(&self.client, req, publish)
    }

    /// Retrieve the opaque token and immutable metadata URI for this warehouse.
    pub fn metadata_location(&self) -> Result<Option<(String, String)>> {
        let response = self.request("metadata-location", None)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let v = http::json(response)?;
        let path = http::field(&v, "metadataLocation")?;
        ensure!(
            self.same_location(http::field(&v, "warehouseLocation")?)?
                && path.starts_with(&format!("{}/", self.location)),
            "unexpected warehouse"
        );
        self.validate_object_path(path)?;
        Ok(Some((http::field(&v, "versionToken")?.into(), path.into())))
    }

    /// Change managed compaction for this table. A disable request alone is
    /// not proof of quiescence. Keep guarding writes until a verified cutover.
    pub fn put_table_maintenance_configuration(&mut self, enabled: bool) -> Result<()> {
        if enabled {
            let (_, bytes) = self.load()?.context("missing table")?;
            governance::validate_compaction(&TableMetadata::parse(&bytes)?, true)?;
            self.managed = true;
        }
        let status = if enabled { "enabled" } else { "disabled" };
        self.request(
            "maintenance/icebergCompaction",
            Some(json!({"value":{"status":status}})),
        )?;
        Ok(())
    }
}

impl ObjectIO for S3TablesCatalog {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        self.io.validate_object_path(path)
    }
    fn get(&self, path: &str) -> Result<Vec<u8>> {
        self.io.get(path)
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.io.put(path, bytes)
    }
}

impl Catalog for S3TablesCatalog {
    fn location(&self) -> &str {
        &self.location
    }
    fn same_location(&self, other: &str) -> Result<bool> {
        Ok(self.location == other.trim_end_matches('/'))
    }
    fn load(&self) -> Result<Option<(String, Vec<u8>)>> {
        let Some((version, path)) = self.metadata_location()? else {
            return Ok(None);
        };
        let bytes = self.get(&path)?;
        let table = TableMetadata::parse(&bytes)?;
        ensure!(
            self.same_location(http::field(table.json(), "location")?)?,
            "wrong table location"
        );
        governance::validate_compaction(&table, self.managed)?;
        Ok(Some((version, bytes)))
    }
    fn compare_and_swap(&self, expected: Option<&str>, metadata: &[u8]) -> Result<String> {
        let token = expected
            .filter(|v| !v.is_empty())
            .context("S3 Tables requires an existing table and versionToken")?;
        let table = TableMetadata::parse(metadata)?;
        ensure!(
            self.same_location(http::field(table.json(), "location")?)?,
            "wrong table location"
        );
        governance::validate_compaction(&table, self.managed)?;
        let path = format!(
            "{}/metadata/{}.metadata.json",
            self.location,
            hex::encode(Sha256::digest(metadata))
        );
        self.put(&path, metadata)?;
        let response = self.request(
            "metadata-location",
            Some(json!({"versionToken":token,"metadataLocation":path})),
        )?;
        let v = http::json(response).context(DurabilityUncertain)?;
        ensure!(v["metadataLocation"] == path, DurabilityUncertain);
        Ok(http::field(&v, "versionToken")
            .context(DurabilityUncertain)?
            .into())
    }
}

#[cfg(test)]
#[test]
fn static_credentials_known_signature() -> anyhow::Result<()> {
    let mut r = Request::new(
        Method::GET,
        "https://example.org:8443/tables/arn%3Aaws%2Fbucket/ns/t/metadata-location".parse()?,
    );
    sign(
        &mut r,
        &AwsCredentials {
            access_key_id: "example".into(),
            secret_access_key: "secret".into(),
            session_token: None,
        },
        "us-east-1",
        "20260102T030405Z",
    )?;
    // Independently generated with Python hashlib/hmac.
    assert_eq!(
        r.headers()[AUTHORIZATION],
        "AWS4-HMAC-SHA256 Credential=example/20260102/us-east-1/s3tables/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=cc47fa1ad14dd0f42401b458335f658d67e44760fb8af9aa5d1c0462582654ce"
    );
    Ok(())
}
