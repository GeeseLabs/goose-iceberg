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

//! Common transport for synchronous catalog adapters. Never replay a mutation.
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::Url;
use reqwest::blocking::Client;
use reqwest::blocking::Request;
use reqwest::blocking::Response;
use serde_json::Value;

use crate::Conflict;
use crate::DurabilityUncertain;
use crate::error::CatalogStoreError;
use crate::error::Context;
use crate::error::Result;
use crate::error::ensure;
use crate::rest_protocol::classify_rest_http_status;
use crate::rest_protocol::encode_uri_segment;

pub fn encode(s: &str) -> String {
    encode_uri_segment(s)
}

pub fn client(endpoint: &str) -> Result<Client> {
    let url = Url::parse(endpoint).map_err(|e| CatalogStoreError::invalid_input(e.to_string()))?;
    ensure!(
        url.host().is_some()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none()
            && (url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost")))),
        "expected HTTPS or a loopback endpoint"
    );
    Ok(Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(30))
        .build()?)
}

pub fn field<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("missing {key}"))
}

pub fn send(client: &Client, request: Request, publication: bool) -> Result<Response> {
    let response = match client.execute(request) {
        Err(e) if publication && !e.is_connect() && !e.is_builder() => {
            return Err(e).context(DurabilityUncertain);
        }
        result => result?,
    };
    let status = response.status();
    if status == StatusCode::CONFLICT {
        return Err(Conflict.into());
    }
    if publication
        && (status.is_server_error()
            || matches!(status, StatusCode::REQUEST_TIMEOUT | StatusCode::ACCEPTED))
    {
        return Err(
            CatalogStoreError::transport(format!("catalog returned {status}")).into_uncertain(),
        );
    }
    if !status.is_success() && (publication || status != StatusCode::NOT_FOUND) {
        return Err(CatalogStoreError::new(
            classify_rest_http_status(status.as_u16()),
            format!("catalog rejected request: {status}"),
        ));
    }
    Ok(response)
}

#[cfg(feature = "rest")]
pub fn send_view(client: &Client, request: Request, publication: bool) -> Result<Response> {
    let response = match client.execute(request) {
        Err(e) if publication && !e.is_connect() && !e.is_builder() => {
            return Err(e).context(DurabilityUncertain);
        }
        result => result?,
    };
    let status = response.status();
    if status == StatusCode::CONFLICT {
        return Err(Conflict.into());
    }
    if status == StatusCode::NOT_FOUND {
        return Ok(response);
    }
    if publication
        && (status.is_server_error()
            || matches!(status, StatusCode::REQUEST_TIMEOUT | StatusCode::ACCEPTED))
    {
        return Err(
            CatalogStoreError::transport(format!("catalog returned {status}")).into_uncertain(),
        );
    }
    if !status.is_success() {
        return Err(CatalogStoreError::new(
            classify_rest_http_status(status.as_u16()),
            format!("catalog rejected request: {status}"),
        ));
    }
    Ok(response)
}

pub fn json(response: Response) -> Result<Value> {
    let status = response.status();
    if !status.is_success() {
        return Err(CatalogStoreError::new(
            classify_rest_http_status(status.as_u16()),
            format!("catalog returned {status}"),
        ));
    }
    Ok(serde_json::from_slice(&response.bytes()?)?)
}
