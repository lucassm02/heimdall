//! Bounded REST connector. Destinations and headers are fixed by an authorized template.
use crate::api::auth::{ApiAuth, FixedHeaders};
use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::watch;
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpEndpoint {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub base_path: String,
    /// How calls are signed; absent on connections from before 1.1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<ApiAuth>,
    /// Sent with every call. Not secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: FixedHeaders,
}

impl HttpEndpoint {
    pub fn valid(&self) -> bool {
        matches!(self.scheme.as_str(), "http" | "https")
            && crate::valid_host(&self.host)
            && self.port != 0
            && crate::api::auth::valid_path(&self.base_path)
            && self.signing().valid_for_web()
            && crate::api::auth::valid_headers(&self.headers)
    }

    /// Before 1.1 every connection sent its secret as a bearer token.
    pub fn signing(&self) -> ApiAuth {
        self.auth.clone().unwrap_or(ApiAuth::Bearer)
    }

    pub fn url(&self, path: &str) -> Option<reqwest::Url> {
        if !self.valid() || !safe_path(path) {
            return None;
        }
        let host = crate::bracket(&self.host);
        reqwest::Url::parse(&format!(
            "{}://{}:{}{}{}",
            self.scheme,
            host,
            self.port,
            self.base_path.trim_end_matches('/'),
            path
        ))
        .ok()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpMethod {
    Get,
    Post,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpEffect {
    Read,
    ExternalWrite,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpParameter {
    pub name: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpTemplate {
    pub method: HttpMethod,
    pub path: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub parameters: Vec<HttpParameter>,
    pub response_fields: Vec<String>,
    pub max_request_bytes: usize,
    pub max_response_bytes: usize,
    pub timeout_ms: u64,
    pub effect: HttpEffect,
    #[serde(default)]
    pub send_idempotency_key: bool,
}

impl HttpTemplate {
    pub fn valid(&self) -> bool {
        safe_path(&self.path)
            && matches!(
                (self.method, self.effect),
                (HttpMethod::Get, HttpEffect::Read) | (HttpMethod::Post, HttpEffect::ExternalWrite)
            )
            && (256..=65_536).contains(&self.max_request_bytes)
            && (512..=1_048_576).contains(&self.max_response_bytes)
            && (100..=30_000).contains(&self.timeout_ms)
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|param| {
                safe_name(&param.name)
                    && matches!(param.kind.as_str(), "integer" | "text" | "boolean")
                    && param
                        .max_length
                        .is_none_or(|length| (1..=4096).contains(&length))
            })
            && self.parameters.iter().enumerate().all(|(index, param)| {
                self.parameters[..index]
                    .iter()
                    .all(|earlier| earlier.name != param.name)
            })
            && !self.response_fields.is_empty()
            && self.response_fields.len() <= 20
            && self.response_fields.iter().all(|field| safe_name(field))
            && self.headers.len() <= 8
            && self.headers.iter().all(|(name, value)| {
                name.starts_with("x-")
                    && name.len() <= 64
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte == b'-')
                    && value.len() <= 256
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_graphic() || byte == b' ')
            })
    }

    pub fn accepts(&self, values: &Value) -> bool {
        let Some(map) = values.as_object() else {
            return false;
        };
        map.len() == self.parameters.len()
            && self.parameters.iter().all(|param| {
                let Some(value) = map.get(&param.name) else {
                    return false;
                };
                match param.kind.as_str() {
                    "integer" => value.as_i64().is_some(),
                    "boolean" => value.is_boolean(),
                    "text" => value
                        .as_str()
                        .is_some_and(|text| text.len() <= param.max_length.unwrap_or(4096)),
                    _ => false,
                }
            })
    }
}

fn safe_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn safe_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 512
        && !path.contains("..")
        && !path.contains("//")
        && !path.chars().any(|ch| matches!(ch, '?' | '#' | '%' | '\\'))
        && path.split('/').all(|segment| segment != ".")
        && path
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.'))
}

pub struct HttpJob {
    pub endpoint: HttpEndpoint,
    pub template: HttpTemplate,
    pub parameters: Value,
    pub bearer: Zeroizing<String>,
    pub idempotency_key: String,
    pub result_policy: ResultPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpFailure {
    Rejected,
    Failed,
    CancelledLocal,
    OutcomeUnknown,
    ConfirmedWithoutResult,
}

pub struct HttpResult {
    pub status: u16,
    pub safe_row: Value,
    pub response_bytes: usize,
}

pub async fn execute(
    job: HttpJob,
    mut cancel: watch::Receiver<bool>,
) -> Result<HttpResult, HttpFailure> {
    if !job.endpoint.valid()
        || !job.template.valid()
        || !job.template.accepts(&job.parameters)
        || !job.result_policy.valid()
        || job.idempotency_key.len() > 128
        || job
            .idempotency_key
            .bytes()
            .any(|byte| !byte.is_ascii_alphanumeric() && !matches!(byte, b'-' | b'_'))
    {
        return Err(HttpFailure::Rejected);
    }
    let mut url = job
        .endpoint
        .url(&job.template.path)
        .ok_or(HttpFailure::Rejected)?;
    if job.template.method == HttpMethod::Get {
        for parameter in &job.template.parameters {
            let value = &job.parameters[&parameter.name];
            let text = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            url.query_pairs_mut().append_pair(&parameter.name, &text);
        }
    }
    if url.as_str().len() > job.template.max_request_bytes {
        return Err(HttpFailure::Rejected);
    }
    let signature = crate::api::auth::sign_template(
        &job.endpoint.signing(),
        &job.endpoint.headers,
        &job.bearer,
    )
    .await
    .ok_or(HttpFailure::Rejected)?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_millis(job.template.timeout_ms))
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|_| HttpFailure::Rejected)?;
    let mut request = match job.template.method {
        HttpMethod::Get => client.get(url),
        HttpMethod::Post => client.post(url),
    }
    .header("accept", "application/json");
    for (name, value) in &signature {
        request = request.header(name, value);
    }
    for (name, value) in &job.template.headers {
        request = request.header(name, value);
    }
    if job.template.method == HttpMethod::Post {
        let body = serde_json::to_vec(&job.parameters).map_err(|_| HttpFailure::Rejected)?;
        if body.len() > job.template.max_request_bytes {
            return Err(HttpFailure::Rejected);
        }
        request = request
            .header("content-type", "application/json")
            .body(body);
        if job.template.send_idempotency_key {
            request = request.header("idempotency-key", job.idempotency_key);
        }
    }
    if *cancel.borrow() {
        return Err(HttpFailure::CancelledLocal);
    }
    let sent = tokio::select! {
        response = request.send() => response,
        changed = cancel.changed() => {
            let _ = changed;
            return Err(if job.template.effect == HttpEffect::ExternalWrite { HttpFailure::OutcomeUnknown } else { HttpFailure::CancelledLocal });
        }
    };
    let response = sent.map_err(|error| {
        if job.template.effect == HttpEffect::ExternalWrite && !error.is_connect() {
            HttpFailure::OutcomeUnknown
        } else {
            HttpFailure::Failed
        }
    })?;
    if response.status().is_redirection() {
        return Err(if job.template.effect == HttpEffect::ExternalWrite {
            HttpFailure::OutcomeUnknown
        } else {
            HttpFailure::Rejected
        });
    }
    let status = response.status().as_u16();
    if !response.status().is_success() {
        return Err(if job.template.effect == HttpEffect::ExternalWrite {
            HttpFailure::OutcomeUnknown
        } else {
            HttpFailure::Failed
        });
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    loop {
        let next = tokio::select! {
            item = stream.next() => item,
            changed = cancel.changed() => {
                let _ = changed;
                return Err(if job.template.effect == HttpEffect::ExternalWrite { HttpFailure::OutcomeUnknown } else { HttpFailure::CancelledLocal });
            }
        };
        match next {
            Some(Ok(chunk)) if bytes.len() + chunk.len() <= job.template.max_response_bytes => {
                bytes.extend_from_slice(&chunk)
            }
            Some(Ok(_)) => {
                return Err(if job.template.effect == HttpEffect::ExternalWrite {
                    HttpFailure::ConfirmedWithoutResult
                } else {
                    HttpFailure::Rejected
                })
            }
            Some(Err(_)) => {
                return Err(if job.template.effect == HttpEffect::ExternalWrite {
                    HttpFailure::OutcomeUnknown
                } else {
                    HttpFailure::Failed
                })
            }
            None => break,
        }
    }
    let row: Value = serde_json::from_slice(&bytes).map_err(|_| {
        if job.template.effect == HttpEffect::ExternalWrite {
            HttpFailure::ConfirmedWithoutResult
        } else {
            HttpFailure::Rejected
        }
    })?;
    let safe_row = job
        .result_policy
        .inspect(&row, &job.template.response_fields, &BTreeMap::new())
        .map_err(|_| {
            if job.template.effect == HttpEffect::ExternalWrite {
                HttpFailure::ConfirmedWithoutResult
            } else {
                HttpFailure::Rejected
            }
        })?;
    if serde_json::to_vec(&safe_row)
        .map_err(|_| HttpFailure::Rejected)?
        .len()
        + 2
        > MAX_BATCH_BYTES
    {
        return Err(if job.template.effect == HttpEffect::ExternalWrite {
            HttpFailure::ConfirmedWithoutResult
        } else {
            HttpFailure::Rejected
        });
    }
    Ok(HttpResult {
        status,
        safe_row,
        response_bytes: bytes.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn server(
        response: &'static str,
        delay: Duration,
    ) -> (u16, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = vec![0; 4096];
            let count = stream.read(&mut bytes).await.unwrap();
            let request = String::from_utf8_lossy(&bytes[..count]).to_string();
            tokio::time::sleep(delay).await;
            let _ = stream.write_all(response.as_bytes()).await;
            request
        });
        (port, task)
    }

    fn job(port: u16, method: HttpMethod) -> HttpJob {
        HttpJob {
            endpoint: HttpEndpoint {
                scheme: "http".into(),
                host: "127.0.0.1".into(),
                port,
                base_path: "/api".into(),
                auth: None,
                headers: None,
            },
            template: HttpTemplate {
                method,
                path: "/orders".into(),
                headers: BTreeMap::new(),
                parameters: vec![HttpParameter {
                    name: "id".into(),
                    kind: "integer".into(),
                    max_length: None,
                }],
                response_fields: vec!["status".into()],
                max_request_bytes: 1024,
                max_response_bytes: 1024,
                timeout_ms: 500,
                effect: if method == HttpMethod::Get {
                    HttpEffect::Read
                } else {
                    HttpEffect::ExternalWrite
                },
                send_idempotency_key: method == HttpMethod::Post,
            },
            parameters: serde_json::json!({"id":7}),
            bearer: Zeroizing::new("private-token".into()),
            idempotency_key: "same-request".into(),
            result_policy: ResultPolicy::default(),
        }
    }

    #[tokio::test]
    async fn permitted_read_is_inspected_and_write_sends_idempotency_key() {
        let response = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 15\r\n\r\n{\"status\":\"ok\"}";
        let (port, request) = server(response, Duration::ZERO).await;
        let (_sender, cancel) = watch::channel(false);
        let result = execute(job(port, HttpMethod::Get), cancel).await.unwrap();
        assert_eq!(result.safe_row, serde_json::json!({"status":"ok"}));
        let wire = request.await.unwrap();
        assert!(wire.starts_with("GET /api/orders?id=7 HTTP/1.1"));
        assert!(wire
            .to_ascii_lowercase()
            .contains("authorization: bearer private-token"));

        let (port, request) = server(response, Duration::ZERO).await;
        let (_sender, cancel) = watch::channel(false);
        assert!(execute(job(port, HttpMethod::Post), cancel).await.is_ok());
        let wire = request.await.unwrap();
        assert!(wire.starts_with("POST /api/orders HTTP/1.1"));
        assert!(wire
            .to_ascii_lowercase()
            .contains("idempotency-key: same-request"));
    }

    #[tokio::test]
    async fn redirect_is_blocked_and_write_timeout_is_unknown() {
        let redirect =
            "HTTP/1.1 302 Found\r\nlocation: http://127.0.0.1:1/steal\r\ncontent-length: 0\r\n\r\n";
        let (port, request) = server(redirect, Duration::ZERO).await;
        let (_sender, cancel) = watch::channel(false);
        assert!(matches!(
            execute(job(port, HttpMethod::Get), cancel).await,
            Err(HttpFailure::Rejected)
        ));
        request.await.unwrap();

        let response = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 15\r\n\r\n{\"status\":\"ok\"}";
        let (port, request) = server(response, Duration::from_millis(800)).await;
        let (_sender, cancel) = watch::channel(false);
        assert!(matches!(
            execute(job(port, HttpMethod::Post), cancel).await,
            Err(HttpFailure::OutcomeUnknown)
        ));
        let wire = request.await.unwrap();
        assert!(wire.starts_with("POST "));
    }

    #[tokio::test]
    async fn unexpected_fields_and_oversized_write_results_are_not_delivered() {
        let response = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\n\r\n{\"status\":\"ok\",\"secret\":\"x\"}";
        let (port, request) = server(response, Duration::ZERO).await;
        let (_sender, cancel) = watch::channel(false);
        assert!(matches!(
            execute(job(port, HttpMethod::Get), cancel).await,
            Err(HttpFailure::Rejected)
        ));
        request.await.unwrap();
        let (port, request) = server(response, Duration::ZERO).await;
        let (_sender, cancel) = watch::channel(false);
        assert!(matches!(
            execute(job(port, HttpMethod::Post), cancel).await,
            Err(HttpFailure::ConfirmedWithoutResult)
        ));
        request.await.unwrap();
        let body = format!("{{\"status\":\"{}\"}}", "x".repeat(1500));
        let response = Box::leak(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len()).into_boxed_str());
        let (port, request) = server(response, Duration::ZERO).await;
        let (_sender, cancel) = watch::channel(false);
        assert!(matches!(
            execute(job(port, HttpMethod::Post), cancel).await,
            Err(HttpFailure::ConfirmedWithoutResult)
        ));
        request.await.unwrap();
    }

    #[test]
    fn rejects_scope_escape_and_unclassified_headers() {
        let endpoint = HttpEndpoint {
            scheme: "http".into(),
            host: "127.0.0.1".into(),
            port: 80,
            base_path: "/api".into(),
            auth: None,
            headers: None,
        };
        assert!(endpoint.url("/orders").is_some());
        assert!(endpoint.url("/../admin").is_none());
        assert!(endpoint.url("/%2e%2e/admin").is_none());
        assert!(endpoint.url("//metadata").is_none());
        let mut template = job(80, HttpMethod::Get).template;
        template
            .headers
            .insert("authorization".into(), "override".into());
        assert!(!template.valid());
    }
}
