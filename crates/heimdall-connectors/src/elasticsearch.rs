//! Bounded search and terms aggregation on one explicit Elasticsearch index.
use futures_util::StreamExt;
use heimdall_domain::{
    inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES},
    ReadOutcome,
};
use reqwest::{redirect::Policy, Client};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{mpsc, watch},
    time::timeout,
};
use zeroize::Zeroizing;

const MAX_RESPONSE_BYTES: usize = 1_048_576;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElasticsearchEndpoint {
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub username: Option<String>,
    /// HTTPS instead of HTTP; absent means HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub https: Option<bool>,
}

impl ElasticsearchEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && self
                .username
                .as_ref()
                .is_none_or(|name| !name.is_empty() && name.len() <= 128)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElasticsearchField {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElasticsearchFilter {
    pub name: String,
    pub field: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElasticsearchTerms {
    pub field: String,
    pub key_field: String,
    pub count_field: String,
    pub size: u8,
    pub shard_size: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElasticsearchTemplate {
    pub index: String,
    pub fields: Vec<ElasticsearchField>,
    pub parameters: Vec<ElasticsearchFilter>,
    pub from: u32,
    pub size: u32,
    pub timeout_ms: u64,
    #[serde(default)]
    pub terms: Option<ElasticsearchTerms>,
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
fn index_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.as_bytes()[0].is_ascii_lowercase()
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}
fn scalar_kind(value: &str) -> bool {
    matches!(value, "integer" | "real" | "text" | "boolean")
}

impl ElasticsearchTemplate {
    pub fn valid(&self) -> bool {
        index_name(&self.index)
            && !self.fields.is_empty()
            && self.fields.len() <= 20
            && self
                .fields
                .iter()
                .all(|field| identifier(&field.name) && scalar_kind(&field.kind))
            && self
                .fields
                .iter()
                .map(|field| &field.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.fields.len()
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|filter| {
                identifier(&filter.name)
                    && identifier(&filter.field)
                    && scalar_kind(&filter.kind)
                    && filter.max_length.is_none_or(|n| (1..=4096).contains(&n))
            })
            && self
                .parameters
                .iter()
                .map(|filter| &filter.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.parameters.len()
            && self
                .parameters
                .iter()
                .map(|filter| &filter.field)
                .collect::<BTreeSet<_>>()
                .len()
                == self.parameters.len()
            && self.from <= 900
            && (1..=100).contains(&self.size)
            && self.from + self.size <= 1000
            && (100..=10_000).contains(&self.timeout_ms)
            && self.terms.as_ref().is_none_or(|terms| {
                identifier(&terms.field)
                    && identifier(&terms.key_field)
                    && identifier(&terms.count_field)
                    && terms.key_field != terms.count_field
                    && (1..=20).contains(&terms.size)
                    && terms.shard_size >= terms.size
                    && terms.shard_size <= 100
                    && self.from == 0
                    && self.fields.len() == 2
                    && self.fields[0].name == terms.key_field
                    && self.fields[1].name == terms.count_field
                    && self.fields[1].kind == "integer"
            })
    }

    pub fn accepts(&self, input: &Value) -> bool {
        let Some(object) = input.as_object() else {
            return false;
        };
        object.len() == self.parameters.len()
            && self.parameters.iter().all(|filter| {
                let Some(value) = object.get(&filter.name) else {
                    return false;
                };
                match filter.kind.as_str() {
                    "integer" => value.as_i64().is_some(),
                    "real" => value.as_f64().is_some_and(f64::is_finite),
                    "boolean" => value.is_boolean(),
                    "text" => value
                        .as_str()
                        .is_some_and(|s| s.len() <= filter.max_length.unwrap_or(4096)),
                    _ => false,
                }
            })
    }

    pub fn field_names(&self) -> Vec<String> {
        self.fields.iter().map(|field| field.name.clone()).collect()
    }
    pub fn row_limit(&self) -> usize {
        self.terms
            .as_ref()
            .map_or(self.size as usize, |terms| terms.size as usize)
    }
}

fn query_body(template: &ElasticsearchTemplate, parameters: &Value) -> Option<Value> {
    if !template.valid() || !template.accepts(parameters) {
        return None;
    }
    let filters: Vec<Value> = template
        .parameters
        .iter()
        .map(|filter| json!({"term": {filter.field.clone(): parameters[&filter.name]}}))
        .collect();
    let query = if filters.is_empty() {
        json!({"match_all":{}})
    } else {
        json!({"bool":{"filter":filters}})
    };
    let mut body = json!({"query":query,"track_total_hits":false,"timeout":format!("{}ms",template.timeout_ms),"terminate_after":10_000});
    if let Some(terms) = &template.terms {
        body["size"] = json!(0);
        body["aggs"] = json!({"groups":{"terms":{"field":terms.field,"size":terms.size,"shard_size":terms.shard_size,"show_term_doc_count_error":true}}});
    } else {
        body["from"] = json!(template.from);
        body["size"] = json!(template.size);
        body["_source"] = json!(template.field_names());
    }
    Some(body)
}

fn scalar(value: &Value, kind: &str) -> Result<Value, ReadOutcome> {
    match kind {
        "integer" if value.as_i64().is_some() => Ok(value.clone()),
        "real" if value.as_f64().is_some_and(f64::is_finite) => Ok(value.clone()),
        "boolean" if value.is_boolean() => Ok(value.clone()),
        "text" if value.as_str().is_some_and(|s| s.len() <= MAX_CELL_BYTES) => Ok(value.clone()),
        _ if value.is_null() => Ok(Value::Null),
        _ => Err(ReadOutcome::Failed),
    }
}

fn inspect_response(
    response: &Value,
    template: &ElasticsearchTemplate,
    policy: &ResultPolicy,
) -> Result<Vec<Value>, ReadOutcome> {
    if response.get("timed_out") != Some(&Value::Bool(false))
        || response.get("terminated_early") == Some(&Value::Bool(true))
        || response.pointer("/_shards/failed").and_then(Value::as_u64) != Some(0)
    {
        return Err(ReadOutcome::Failed);
    }
    let objects = if template.terms.is_some() {
        response
            .pointer("/aggregations/groups/buckets")
            .and_then(Value::as_array)
            .ok_or(ReadOutcome::Failed)?
    } else {
        response
            .pointer("/hits/hits")
            .and_then(Value::as_array)
            .ok_or(ReadOutcome::Failed)?
    };
    if objects.len() > template.row_limit() {
        return Err(ReadOutcome::Failed);
    }
    let mut rows = Vec::new();
    for object in objects {
        let source = if let Some(terms) = &template.terms {
            let key = object.get("key").ok_or(ReadOutcome::Failed)?;
            let count = object.get("doc_count").ok_or(ReadOutcome::Failed)?;
            let mut map = Map::new();
            map.insert(terms.key_field.clone(), key.clone());
            map.insert(terms.count_field.clone(), count.clone());
            Value::Object(map)
        } else {
            object.get("_source").cloned().ok_or(ReadOutcome::Failed)?
        };
        let source = source.as_object().ok_or(ReadOutcome::Failed)?;
        if source.len() != template.fields.len() {
            return Err(ReadOutcome::Failed);
        }
        let mut typed = Map::new();
        for field in &template.fields {
            typed.insert(
                field.name.clone(),
                scalar(
                    source.get(&field.name).ok_or(ReadOutcome::Failed)?,
                    &field.kind,
                )?,
            );
        }
        rows.push(
            policy
                .inspect(
                    &Value::Object(typed),
                    &template.field_names(),
                    &Default::default(),
                )
                .map_err(|_| ReadOutcome::Failed)?,
        );
    }
    Ok(rows)
}

pub struct ElasticsearchJob {
    pub endpoint: ElasticsearchEndpoint,
    pub password: Zeroizing<String>,
    pub template: ElasticsearchTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

async fn fetch(job: &ElasticsearchJob) -> Result<Vec<Value>, ReadOutcome> {
    let duration = Duration::from_millis(job.template.timeout_ms);
    let client = Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(duration)
        .build()
        .map_err(|_| ReadOutcome::Failed)?;
    let host = crate::bracket(&job.endpoint.host);
    let url = format!(
        "{}://{host}:{}/{}/_search",
        crate::scheme(job.endpoint.https),
        job.endpoint.port,
        job.template.index
    );
    let body = query_body(&job.template, &job.parameters).ok_or(ReadOutcome::Failed)?;
    let mut request = client.post(url).json(&body);
    if let Some(username) = &job.endpoint.username {
        request = request.basic_auth(username, Some(job.password.as_str()));
    }
    let response = request.send().await.map_err(|_| ReadOutcome::Failed)?;
    if !response.status().is_success() {
        return Err(ReadOutcome::Failed);
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| ReadOutcome::Failed)?;
        if bytes.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(ReadOutcome::Failed);
        }
        bytes.extend_from_slice(&chunk);
    }
    let response: Value = serde_json::from_slice(&bytes).map_err(|_| ReadOutcome::Failed)?;
    inspect_response(&response, &job.template, &job.result_policy)
}

pub async fn execute(
    job: ElasticsearchJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.endpoint.valid()
        || !job.template.valid()
        || !job.template.accepts(&job.parameters)
        || !job.result_policy.valid()
    {
        return Err(ReadOutcome::Failed);
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now || (job.endpoint.username.is_some() && job.password.is_empty()) {
        return Err(ReadOutcome::Failed);
    }
    let duration = Duration::from_millis(job.template.timeout_ms)
        .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let safe = tokio::select! { biased;
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
        result = timeout(duration, fetch(&job)) => result.map_err(|_| ReadOutcome::Failed)??,
    };
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let count = safe.len();
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    for row in safe {
        let row_bytes = serde_json::to_vec(&row)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if row_bytes + 2 > MAX_BATCH_BYTES || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES {
            return Err(ReadOutcome::Failed);
        }
        if batch_bytes + row_bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            batches
                .send(std::mem::take(&mut batch))
                .await
                .map_err(|_| ReadOutcome::Failed)?;
            batch_bytes = 2;
        }
        batch_bytes += row_bytes + 1;
        total_bytes += row_bytes + 1;
        batch.push(row);
    }
    if !batch.is_empty() {
        batches.send(batch).await.map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template() -> ElasticsearchTemplate {
        ElasticsearchTemplate {
            index: "orders-test".into(),
            fields: vec![
                ElasticsearchField {
                    name: "status".into(),
                    kind: "text".into(),
                },
                ElasticsearchField {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            parameters: vec![ElasticsearchFilter {
                name: "customer_id".into(),
                field: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            from: 0,
            size: 10,
            timeout_ms: 1000,
            terms: None,
        }
    }

    #[test]
    fn rejects_index_wildcards_deep_pages_and_costly_aggregations() {
        let mut value = template();
        assert!(value.valid());
        assert_eq!(
            query_body(&value, &json!({"customer_id":7})).unwrap()["_source"],
            json!(["status", "paid"])
        );
        value.index = "orders*".into();
        assert!(!value.valid());
        value.index = "orders-test".into();
        value.from = 1000;
        assert!(!value.valid());
        value.from = 0;
        value.fields = vec![
            ElasticsearchField {
                name: "status".into(),
                kind: "text".into(),
            },
            ElasticsearchField {
                name: "count".into(),
                kind: "integer".into(),
            },
        ];
        value.terms = Some(ElasticsearchTerms {
            field: "status".into(),
            key_field: "status".into(),
            count_field: "count".into(),
            size: 21,
            shard_size: 21,
        });
        assert!(!value.valid());
        value.terms.as_mut().unwrap().size = 2;
        assert!(value.valid());
        let body = query_body(&value, &json!({"customer_id":7})).unwrap();
        assert_eq!(body["size"], 0);
        assert_eq!(body["aggs"]["groups"]["terms"]["shard_size"], 21);
    }

    #[test]
    fn rejects_partial_shards_and_unexpected_fields() {
        let value = template();
        let response = json!({"timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_source":{"status":"open","paid":true}}]}});
        assert_eq!(
            inspect_response(&response, &value, &ResultPolicy::default()).unwrap(),
            vec![json!({"status":"open","paid":true})]
        );
        let mut broken = response.clone();
        broken["_shards"]["failed"] = json!(1);
        assert!(inspect_response(&broken, &value, &ResultPolicy::default()).is_err());
        let mut broken = response.clone();
        broken["hits"]["hits"][0]["_source"]["secret"] = json!("x");
        assert!(inspect_response(&broken, &value, &ResultPolicy::default()).is_err());
        let mut broken = response;
        broken["hits"]["hits"][0]["_source"]["status"] = json!("x".repeat(100000));
        assert!(inspect_response(&broken, &value, &ResultPolicy::default()).is_err());
    }

    #[tokio::test]
    async fn slow_search_times_out_without_safe_rows() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
        let mut template = template();
        template.timeout_ms = 100;
        let make_job = || ElasticsearchJob {
            endpoint: ElasticsearchEndpoint {
                https: None,
                host: "127.0.0.1".into(),
                port,
                username: None,
            },
            password: Zeroizing::new("local-test".into()),
            template: template.clone(),
            parameters: json!({"customer_id":7}),
            result_policy: ResultPolicy::default(),
            deadline_epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 5,
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, mut receiver) = mpsc::channel(1);
        assert_eq!(
            execute(make_job(), cancel, sender).await,
            Err(ReadOutcome::Failed)
        );
        assert!(receiver.recv().await.is_none());
        server.abort();
        let (cancel_tx, cancel) = watch::channel(false);
        cancel_tx.send(true).unwrap();
        let (sender, _receiver) = mpsc::channel(1);
        assert_eq!(
            execute(make_job(), cancel, sender).await,
            Err(ReadOutcome::CancelledLocal)
        );
    }

    async fn real_search_conformance(port_env: &str) {
        let Ok(port) = std::env::var(port_env) else {
            return;
        };
        let port: u16 = port.parse().unwrap();
        let endpoint = ElasticsearchEndpoint {
            https: None,
            host: "127.0.0.1".into(),
            port,
            username: None,
        };
        let make_job = |endpoint: ElasticsearchEndpoint,
                        template: ElasticsearchTemplate,
                        input: Value| ElasticsearchJob {
            endpoint,
            password: Zeroizing::new("local-test".into()),
            template,
            parameters: input,
            result_policy: ResultPolicy::default(),
            deadline_epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 10,
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, mut receiver) = mpsc::channel(2);
        assert_eq!(
            execute(
                make_job(endpoint.clone(), template(), json!({"customer_id":7})),
                cancel,
                sender
            )
            .await,
            Ok(2)
        );
        let rows = receiver.recv().await.unwrap();
        assert!(rows.contains(&json!({"status":"open","paid":false})));
        assert!(rows.contains(&json!({"status":"paid","paid":true})));

        let mut page = template();
        page.from = 1;
        page.size = 1;
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, mut receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(endpoint.clone(), page, json!({"customer_id":7})),
                cancel,
                sender
            )
            .await,
            Ok(1)
        );
        assert_eq!(receiver.recv().await.unwrap().len(), 1);

        let mut aggregate = template();
        aggregate.fields = vec![
            ElasticsearchField {
                name: "status".into(),
                kind: "text".into(),
            },
            ElasticsearchField {
                name: "count".into(),
                kind: "integer".into(),
            },
        ];
        aggregate.terms = Some(ElasticsearchTerms {
            field: "status".into(),
            key_field: "status".into(),
            count_field: "count".into(),
            size: 2,
            shard_size: 2,
        });
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, mut receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(endpoint.clone(), aggregate, json!({"customer_id":7})),
                cancel,
                sender
            )
            .await,
            Ok(2)
        );
        let rows = receiver.recv().await.unwrap();
        assert!(rows.contains(&json!({"status":"open","count":1})));
        assert!(rows.contains(&json!({"status":"paid","count":1})));

        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, _receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(endpoint.clone(), template(), json!({"customer_id":99})),
                cancel,
                sender
            )
            .await,
            Err(ReadOutcome::Failed)
        );
        let mut closed = endpoint;
        closed.port = 1;
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, _receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(closed, template(), json!({"customer_id":7})),
                cancel,
                sender
            )
            .await,
            Err(ReadOutcome::Failed)
        );
    }

    #[tokio::test]
    #[ignore = "requires real Elasticsearch and HEIMDALL_TEST_ELASTICSEARCH_PORT"]
    async fn real_elasticsearch_enforces_projection_pagination_and_aggregation() {
        real_search_conformance("HEIMDALL_TEST_ELASTICSEARCH_PORT").await;
    }

    #[tokio::test]
    #[ignore = "requires real OpenSearch and HEIMDALL_TEST_OPENSEARCH_PORT"]
    async fn real_opensearch_enforces_projection_pagination_and_aggregation() {
        real_search_conformance("HEIMDALL_TEST_OPENSEARCH_PORT").await;
    }
}
