//! Fixed-shape GraphQL query operations over a pinned HTTP endpoint.
use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout_at, Duration, Instant},
};
use zeroize::Zeroizing;

const MAX_RESPONSE_BYTES: usize = 1_048_576;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphQlEndpoint {
    pub host: String,
    pub port: u16,
    pub path: String,
    pub bearer: bool,
    /// HTTPS instead of HTTP; absent means HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub https: Option<bool>,
}

impl GraphQlEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && self.path.starts_with('/')
            && self.path.len() <= 256
            && !self.path.contains("//")
            && !self.path.contains("..")
            && self
                .path
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'/' | b'_' | b'-'))
    }

    fn url(&self) -> Option<reqwest::Url> {
        if !self.valid() {
            return None;
        }
        let host = crate::bracket(&self.host);
        reqwest::Url::parse(&format!(
            "{}://{host}:{}{}",
            crate::scheme(self.https),
            self.port,
            self.path
        ))
        .ok()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphQlArgument {
    pub name: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphQlField {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphQlTemplate {
    pub root_field: String,
    pub limit_argument: String,
    pub arguments: Vec<GraphQlArgument>,
    pub fields: Vec<GraphQlField>,
    pub limit: u32,
    pub timeout_ms: u64,
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && !value.starts_with("__")
}

impl GraphQlTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.root_field)
            && identifier(&self.limit_argument)
            && !self.fields.is_empty()
            && self.fields.len() <= 20
            && self.fields.iter().all(|field| {
                identifier(&field.name)
                    && matches!(field.kind.as_str(), "integer" | "real" | "text" | "boolean")
            })
            && self
                .fields
                .iter()
                .map(|field| &field.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.fields.len()
            && self.arguments.len() <= 16
            && self.arguments.iter().all(|arg| {
                identifier(&arg.name)
                    && arg.name != self.limit_argument
                    && matches!(arg.kind.as_str(), "integer" | "text" | "boolean")
                    && arg.max_length.is_none_or(|n| (1..=4096).contains(&n))
            })
            && self
                .arguments
                .iter()
                .map(|arg| &arg.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.arguments.len()
            && (1..=1000).contains(&self.limit)
            && (100..=10_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, input: &Value) -> bool {
        let Some(input) = input.as_object() else {
            return false;
        };
        input.len() == self.arguments.len()
            && self.arguments.iter().all(|arg| {
                let Some(value) = input.get(&arg.name) else {
                    return false;
                };
                match arg.kind.as_str() {
                    "integer" => value.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
                    "boolean" => value.is_boolean(),
                    "text" => value
                        .as_str()
                        .is_some_and(|s| s.len() <= arg.max_length.unwrap_or(4096)),
                    _ => false,
                }
            })
    }

    pub fn field_names(&self) -> Vec<String> {
        self.fields.iter().map(|field| field.name.clone()).collect()
    }

    fn query(&self) -> Option<String> {
        if !self.valid() {
            return None;
        }
        let declarations = self
            .arguments
            .iter()
            .map(|arg| {
                let kind = match arg.kind.as_str() {
                    "integer" => "Int",
                    "boolean" => "Boolean",
                    _ => "String",
                };
                format!("${}:{}!", arg.name, kind)
            })
            .collect::<Vec<_>>()
            .join(",");
        let bindings = self
            .arguments
            .iter()
            .map(|arg| format!("{}:${}", arg.name, arg.name))
            .chain(std::iter::once(format!(
                "{}:{}",
                self.limit_argument, self.limit
            )))
            .collect::<Vec<_>>()
            .join(",");
        let projection = self.field_names().join(" ");
        let variables = if declarations.is_empty() {
            String::new()
        } else {
            format!("({declarations})")
        };
        Some(format!(
            "query Heimdall{variables}{{{}({bindings}){{{projection}}}}}",
            self.root_field
        ))
    }
}

fn safe_row(
    row: &Value,
    template: &GraphQlTemplate,
    policy: &ResultPolicy,
) -> Result<Value, ReadOutcome> {
    let row = row.as_object().ok_or(ReadOutcome::Failed)?;
    if row.len() != template.fields.len() {
        return Err(ReadOutcome::Failed);
    }
    let mut typed = Map::new();
    for field in &template.fields {
        let value = row.get(&field.name).ok_or(ReadOutcome::Failed)?;
        let safe = match field.kind.as_str() {
            "integer" if value.as_i64().is_some() => value.clone(),
            "real" if value.as_f64().is_some_and(f64::is_finite) => value.clone(),
            "boolean" if value.is_boolean() => value.clone(),
            "text" if value.as_str().is_some_and(|s| s.len() <= MAX_CELL_BYTES) => value.clone(),
            _ if value.is_null() => Value::Null,
            _ => return Err(ReadOutcome::Failed),
        };
        typed.insert(field.name.clone(), safe);
    }
    policy
        .inspect(
            &Value::Object(typed),
            &template.field_names(),
            &Default::default(),
        )
        .map_err(|_| ReadOutcome::Failed)
}

pub struct GraphQlJob {
    pub endpoint: GraphQlEndpoint,
    pub bearer: Zeroizing<String>,
    pub template: GraphQlTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn test_connection(endpoint: GraphQlEndpoint, bearer: Zeroizing<String>) -> bool {
    let Some(url) = endpoint.url() else {
        return false;
    };
    if endpoint.bearer && (bearer.is_empty() || bearer.len() > 4096) {
        return false;
    }
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(5))
        .build()
    else {
        return false;
    };
    let mut request = client
        .post(url)
        .json(&json!({"query":"query HeimdallProbe{__typename}","operationName":"HeimdallProbe"}));
    if endpoint.bearer {
        request = request.bearer_auth(bearer.as_str());
    }
    let Ok(response) = request.send().await else {
        return false;
    };
    if !response.status().is_success() {
        return false;
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else {
            return false;
        };
        if bytes.len() + chunk.len() > 4096 {
            return false;
        }
        bytes.extend_from_slice(&chunk);
    }
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return false;
    };
    value.get("errors").is_none()
        && value
            .pointer("/data/__typename")
            .and_then(Value::as_str)
            .is_some()
}

pub async fn execute(
    job: GraphQlJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.endpoint.valid()
        || !job.template.valid()
        || !job.template.accepts(&job.parameters)
        || !job.result_policy.valid()
        || (job.endpoint.bearer && (job.bearer.is_empty() || job.bearer.len() > 4096))
    {
        return Err(ReadOutcome::Failed);
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let url = job.endpoint.url().ok_or(ReadOutcome::Failed)?;
    let query = job.template.query().ok_or(ReadOutcome::Failed)?;
    let body = json!({"query":query,"operationName":"Heimdall","variables":job.parameters});
    let bytes = serde_json::to_vec(&body).map_err(|_| ReadOutcome::Failed)?;
    if bytes.len() > 65_536 {
        return Err(ReadOutcome::Failed);
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_millis(job.template.timeout_ms))
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|_| ReadOutcome::Failed)?;
    let mut request = client
        .post(url)
        .header(
            "accept",
            "application/graphql-response+json, application/json",
        )
        .header("content-type", "application/json")
        .body(bytes);
    if job.endpoint.bearer {
        request = request.bearer_auth(job.bearer.as_str());
    }
    let response = tokio::select! {
        result = timeout_at(cutoff, request.send()) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
        changed = cancel.changed() => { let _ = changed; return Err(ReadOutcome::CancelledLocal); }
    };
    if !response.status().is_success() {
        return Err(ReadOutcome::Failed);
    }
    let media_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !media_type.starts_with("application/graphql-response+json")
        && !media_type.starts_with("application/json")
    {
        return Err(ReadOutcome::Failed);
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    loop {
        let item = tokio::select! {
            item = timeout_at(cutoff, stream.next()) => item.map_err(|_| ReadOutcome::Failed)?,
            changed = cancel.changed() => { let _ = changed; return Err(ReadOutcome::CancelledLocal); }
        };
        match item {
            Some(Ok(chunk)) if bytes.len() + chunk.len() <= MAX_RESPONSE_BYTES => {
                bytes.extend_from_slice(&chunk)
            }
            Some(_) => return Err(ReadOutcome::Failed),
            None => break,
        }
    }
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| ReadOutcome::Failed)?;
    let envelope = value.as_object().ok_or(ReadOutcome::Failed)?;
    if envelope.contains_key("errors")
        || envelope
            .keys()
            .any(|key| key != "data" && key != "extensions")
    {
        return Err(ReadOutcome::Failed);
    }
    let data = envelope
        .get("data")
        .and_then(Value::as_object)
        .ok_or(ReadOutcome::Failed)?;
    if data.len() != 1 {
        return Err(ReadOutcome::Failed);
    }
    let rows = data
        .get(&job.template.root_field)
        .and_then(Value::as_array)
        .ok_or(ReadOutcome::Failed)?;
    if rows.len() > job.template.limit as usize {
        return Err(ReadOutcome::Failed);
    }
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    for row in rows {
        let safe = safe_row(row, &job.template, &job.result_policy)?;
        let size = serde_json::to_vec(&safe)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if size + 2 > MAX_BATCH_BYTES || total_bytes + size + 1 > MAX_RESULT_BYTES {
            return Err(ReadOutcome::Failed);
        }
        if batch_bytes + size + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            timeout_at(cutoff, batches.send(std::mem::take(&mut batch)))
                .await
                .map_err(|_| ReadOutcome::Failed)?
                .map_err(|_| ReadOutcome::Failed)?;
            batch_bytes = 2;
        }
        batch.push(safe);
        batch_bytes += size + 1;
        total_bytes += size + 1;
    }
    if !batch.is_empty() {
        timeout_at(cutoff, batches.send(batch))
            .await
            .map_err(|_| ReadOutcome::Failed)?
            .map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(rows.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    fn template() -> GraphQlTemplate {
        GraphQlTemplate {
            root_field: "orders".into(),
            limit_argument: "limit".into(),
            arguments: vec![GraphQlArgument {
                name: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            fields: vec![
                GraphQlField {
                    name: "status".into(),
                    kind: "text".into(),
                },
                GraphQlField {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            limit: 10,
            timeout_ms: 1000,
        }
    }

    #[test]
    fn only_fixed_read_query_is_generated() {
        let template = template();
        assert_eq!(template.query().as_deref(), Some("query Heimdall($customer_id:Int!){orders(customer_id:$customer_id,limit:10){status paid}}"));
        assert!(template.accepts(&json!({"customer_id":7})));
        let mut unsafe_template = template;
        unsafe_template.root_field = "__schema".into();
        assert!(!unsafe_template.valid());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_GRAPHQL_PORT and the GraphQL fixture"]
    async fn real_graphql_query_masks_and_rejects_errors() {
        let port: u16 = std::env::var("HEIMDALL_TEST_GRAPHQL_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = GraphQlEndpoint {
            https: None,
            host: "127.0.0.1".into(),
            port,
            path: "/graphql".into(),
            bearer: true,
        };
        assert!(
            test_connection(
                endpoint.clone(),
                Zeroizing::new("heimdall-graphql-token".into())
            )
            .await
        );
        assert!(!test_connection(endpoint.clone(), Zeroizing::new("wrong-token".into())).await);
        let deadline = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 10
        };
        let make_job = |token: &str, customer_id: i64, policy: ResultPolicy| GraphQlJob {
            endpoint: endpoint.clone(),
            bearer: Zeroizing::new(token.into()),
            template: template(),
            parameters: json!({"customer_id":customer_id}),
            result_policy: policy,
            deadline_epoch: deadline(),
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                make_job("heimdall-graphql-token", 7, ResultPolicy::default()),
                cancel,
                batch_tx
            )
            .await,
            Ok(2)
        );
        let rows = batch_rx.recv().await.unwrap();
        assert_eq!(rows[0], json!({"status":"paid","paid":true}));
        assert_eq!(rows[1], json!({"status":"pending","paid":false}));

        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["status".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["paid".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                make_job("heimdall-graphql-token", 7, policy),
                cancel,
                batch_tx
            )
            .await,
            Ok(2)
        );
        assert_eq!(batch_rx.recv().await.unwrap()[0]["status"], "***");

        for (token, customer_id) in [
            ("wrong-token", 7),
            ("heimdall-graphql-token", 88),
            ("heimdall-graphql-token", 9),
        ] {
            let (_cancel_tx, cancel) = watch::channel(false);
            let (batch_tx, mut batch_rx) = mpsc::channel(2);
            assert_eq!(
                execute(
                    make_job(token, customer_id, ResultPolicy::default()),
                    cancel,
                    batch_tx
                )
                .await,
                Err(ReadOutcome::Failed)
            );
            assert!(batch_rx.try_recv().is_err());
        }
        let (cancel_tx, cancel) = watch::channel(true);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job("heimdall-graphql-token", 7, ResultPolicy::default()),
                cancel,
                batch_tx
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );
        drop(cancel_tx);
    }
}
