//! Bounded MongoDB reads assembled from a typed operation, never arbitrary MQL.
use futures_util::TryStreamExt;
use heimdall_domain::{
    inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES},
    ReadOutcome,
};
use mongodb::{
    bson::{doc, Bson, Document},
    Client,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::BTreeSet,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, watch};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoEndpoint {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    /// The database that holds the user; absent means `database` (often `admin` in practice).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_source: Option<String>,
    /// Replica set name; when set, the driver discovers the members instead of
    /// talking only to `host`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_set: Option<String>,
    /// TLS with the system's trusted roots (Atlas and most managed services need it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<bool>,
}

impl MongoEndpoint {
    /// The database commands run in; a multi-database connection (none set) uses `admin`,
    /// where listDatabases and the other server-wide commands live.
    pub fn database_or_admin(&self) -> &str {
        if self.database.is_empty() {
            "admin"
        } else {
            &self.database
        }
    }

    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && (self.database.is_empty() || identifier(&self.database))
            && !self.username.is_empty()
            && self.username.len() <= 128
            && self.auth_source.as_deref().is_none_or(identifier)
            && self.replica_set.as_deref().is_none_or(|set| {
                !set.is_empty()
                    && set.len() <= 128
                    && set
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            })
    }

    /// Driver options shared by operations and free-form commands.
    pub(crate) async fn client_options(
        &self,
        password: &str,
    ) -> mongodb::error::Result<mongodb::options::ClientOptions> {
        use mongodb::options::{ClientOptions, Credential, Tls, TlsOptions};
        let address = format!("{}:{}", crate::bracket(&self.host), self.port);
        let mut options = match &self.replica_set {
            Some(set) => {
                ClientOptions::parse(format!("mongodb://{address}/?replicaSet={set}")).await?
            }
            None => {
                ClientOptions::parse(format!("mongodb://{address}/?directConnection=true")).await?
            }
        };
        options.credential = Some(
            Credential::builder()
                .username(self.username.clone())
                .password(password.to_owned())
                .source(
                    self.auth_source
                        .clone()
                        .unwrap_or_else(|| self.database_or_admin().to_owned()),
                )
                .build(),
        );
        if self.tls == Some(true) {
            options.tls = Some(Tls::Enabled(TlsOptions::default()));
        }
        options.app_name = Some("heimdall-worker".into());
        Ok(options)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoField {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoFilter {
    pub name: String,
    pub field: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

/// The only aggregation plan is $match, $limit, $group, $project, $limit.
/// The first limit bounds the number of input documents being counted.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoCountBy {
    pub source_field: String,
    pub count_field: String,
    pub scan_limit: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoTemplate {
    pub collection: String,
    pub columns: Vec<MongoField>,
    pub parameters: Vec<MongoFilter>,
    pub limit: u32,
    pub timeout_ms: u64,
    #[serde(default)]
    pub count_by: Option<MongoCountBy>,
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn scalar_kind(value: &str) -> bool {
    matches!(value, "integer" | "real" | "text" | "boolean")
}

impl MongoTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.collection)
            && !self.collection.starts_with("system_")
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self
                .columns
                .iter()
                .all(|field| identifier(&field.name) && scalar_kind(&field.kind))
            && self
                .columns
                .iter()
                .map(|field| &field.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.columns.len()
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
            && (1..=10_000).contains(&self.limit)
            && (100..=30_000).contains(&self.timeout_ms)
            && self.count_by.as_ref().is_none_or(|count| {
                identifier(&count.source_field)
                    && identifier(&count.count_field)
                    && count.source_field != count.count_field
                    && (1..=10_000).contains(&count.scan_limit)
                    && self.columns.len() == 2
                    && self.columns[0].name == count.source_field
                    && self.columns[1].name == count.count_field
                    && self.columns[1].kind == "integer"
            })
    }

    pub fn accepts(&self, input: &Value) -> bool {
        let Some(input) = input.as_object() else {
            return false;
        };
        input.len() == self.parameters.len()
            && self.parameters.iter().all(|filter| {
                let Some(value) = input.get(&filter.name) else {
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

    pub fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|field| field.name.clone())
            .collect()
    }
}

fn parameter_value(kind: &str, value: &Value) -> Option<Bson> {
    Some(match kind {
        "integer" => Bson::Int64(value.as_i64()?),
        "real" => Bson::Double(value.as_f64()?),
        "boolean" => Bson::Boolean(value.as_bool()?),
        "text" => Bson::String(value.as_str()?.to_owned()),
        _ => return None,
    })
}

fn filter(template: &MongoTemplate, input: &Value) -> Option<Document> {
    if !template.valid() || !template.accepts(input) {
        return None;
    }
    let mut result = Document::new();
    for item in &template.parameters {
        result.insert(
            &item.field,
            parameter_value(&item.kind, &input[&item.name])?,
        );
    }
    Some(result)
}

fn projection(template: &MongoTemplate) -> Document {
    let mut result = doc! { "_id": 0 };
    for field in &template.columns {
        result.insert(&field.name, 1);
    }
    result
}

fn pipeline(template: &MongoTemplate, filters: Document) -> Option<Vec<Document>> {
    let count = template.count_by.as_ref()?;
    let mut project = doc! { "_id": 0 };
    project.insert(&count.source_field, "$_id");
    project.insert(&count.count_field, format!("${}", count.count_field));
    let mut group = doc! { "_id": format!("${}", count.source_field) };
    group.insert(&count.count_field, doc! { "$sum": 1 });
    Some(vec![
        doc! { "$match": filters },
        doc! { "$limit": count.scan_limit as i64 },
        doc! { "$group": group },
        doc! { "$project": project },
        doc! { "$limit": template.limit as i64 },
    ])
}

fn inspect_document(
    document: Document,
    template: &MongoTemplate,
    policy: &ResultPolicy,
) -> Result<Value, ReadOutcome> {
    if document.len() != template.columns.len() {
        return Err(ReadOutcome::Failed);
    }
    let mut row = Map::new();
    for field in &template.columns {
        let bson = document.get(&field.name).ok_or(ReadOutcome::Failed)?;
        let value = match (field.kind.as_str(), bson) {
            (_, Bson::Null) => Value::Null,
            ("integer", Bson::Int32(n)) => Value::from(*n),
            ("integer", Bson::Int64(n)) => Value::from(*n),
            ("real", Bson::Double(n)) => serde_json::Number::from_f64(*n)
                .map(Value::Number)
                .ok_or(ReadOutcome::Failed)?,
            ("boolean", Bson::Boolean(n)) => Value::Bool(*n),
            ("text", Bson::String(s)) if s.len() <= MAX_CELL_BYTES => Value::String(s.clone()),
            _ => return Err(ReadOutcome::Failed),
        };
        row.insert(field.name.clone(), value);
    }
    policy
        .inspect(
            &Value::Object(row),
            &template.column_names(),
            &Default::default(),
        )
        .map_err(|_| ReadOutcome::Failed)
}

pub struct MongoJob {
    pub endpoint: MongoEndpoint,
    pub password: Zeroizing<String>,
    pub template: MongoTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: MongoJob,
    cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.endpoint.valid()
        || job.password.is_empty()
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
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    let max_time = Duration::from_millis(job.template.timeout_ms)
        .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let cutoff = Instant::now() + max_time;
    let mut options = job
        .endpoint
        .client_options(&job.password)
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    options.server_selection_timeout = Some(max_time.min(Duration::from_secs(2)));
    options.connect_timeout = Some(max_time.min(Duration::from_secs(2)));
    let client = Client::with_options(options).map_err(|_| ReadOutcome::Failed)?;
    let collection = client
        .database(job.endpoint.database_or_admin())
        .collection::<Document>(&job.template.collection);
    let filters = filter(&job.template, &job.parameters).ok_or(ReadOutcome::Failed)?;
    let mut cursor = if let Some(stages) = pipeline(&job.template, filters.clone()) {
        collection
            .aggregate(stages)
            .max_time(max_time)
            .allow_disk_use(false)
            .batch_size(1)
            .await
            .map_err(|_| ReadOutcome::Failed)?
    } else {
        collection
            .find(filters)
            .projection(projection(&job.template))
            .limit(job.template.limit as i64)
            .max_time(max_time)
            .batch_size(1)
            .await
            .map_err(|_| ReadOutcome::Failed)?
    };
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut count = 0usize;
    loop {
        if *cancel.borrow() {
            return Err(ReadOutcome::CancelledLocal);
        }
        if Instant::now() >= cutoff {
            return Err(ReadOutcome::Failed);
        }
        // Poll each driver future to completion; the driver warns that dropping
        // a future in tokio::select! may leave its internal state inconsistent.
        let Some(document) = cursor.try_next().await.map_err(|_| ReadOutcome::Failed)? else {
            break;
        };
        let safe = inspect_document(document, &job.template, &job.result_policy)?;
        let row_bytes = serde_json::to_vec(&safe)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if row_bytes + 2 > MAX_BATCH_BYTES
            || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES
            || count >= job.template.limit as usize
        {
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
        count += 1;
        batch.push(safe);
    }
    if !batch.is_empty() {
        batches.send(batch).await.map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_projection_and_aggregation_are_bounded() {
        let mut template = MongoTemplate {
            collection: "orders".into(),
            columns: vec![
                MongoField {
                    name: "status".into(),
                    kind: "text".into(),
                },
                MongoField {
                    name: "total".into(),
                    kind: "integer".into(),
                },
            ],
            parameters: vec![MongoFilter {
                name: "customer".into(),
                field: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            timeout_ms: 1000,
            count_by: Some(MongoCountBy {
                source_field: "status".into(),
                count_field: "total".into(),
                scan_limit: 100,
            }),
        };
        let input = serde_json::json!({"customer":7});
        assert!(template.valid());
        let stages = pipeline(&template, filter(&template, &input).unwrap()).unwrap();
        assert_eq!(stages.len(), 5);
        assert_eq!(stages[1], doc! { "$limit": 100_i64 });
        assert_eq!(stages[4], doc! { "$limit": 10_i64 });
        assert_eq!(
            projection(&template),
            doc! { "_id": 0, "status": 1, "total": 1 }
        );
        template.collection = "system.users".into();
        assert!(!template.valid());
        template.collection = "orders".into();
        template.count_by.as_mut().unwrap().scan_limit = 100_001;
        assert!(!template.valid());
    }

    #[test]
    fn native_types_and_unexpected_fields_fail_closed() {
        let template = MongoTemplate {
            collection: "orders".into(),
            columns: vec![MongoField {
                name: "paid".into(),
                kind: "boolean".into(),
            }],
            parameters: vec![],
            limit: 10,
            timeout_ms: 1000,
            count_by: None,
        };
        let policy = ResultPolicy::default();
        assert_eq!(
            inspect_document(doc! { "paid": true }, &template, &policy).unwrap(),
            serde_json::json!({"paid":true})
        );
        assert!(
            inspect_document(doc! { "paid": true, "secret": "x" }, &template, &policy).is_err()
        );
        assert!(inspect_document(doc! { "paid": "yes" }, &template, &policy).is_err());
        assert!(
            inspect_document(doc! { "paid": "x".repeat(100_000) }, &template, &policy).is_err()
        );
    }

    #[tokio::test]
    async fn unresponsive_mongo_endpoint_respects_the_template_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(400)).await;
        });
        let job = MongoJob {
            endpoint: MongoEndpoint {
                auth_source: None,
                replica_set: None,
                tls: None,
                host: "127.0.0.1".into(),
                port,
                database: "heimdall_test".into(),
                username: "reader".into(),
            },
            password: Zeroizing::new("test".into()),
            template: MongoTemplate {
                collection: "orders".into(),
                columns: vec![MongoField {
                    name: "status".into(),
                    kind: "text".into(),
                }],
                parameters: vec![],
                limit: 1,
                timeout_ms: 100,
                count_by: None,
            },
            parameters: serde_json::json!({}),
            result_policy: ResultPolicy::default(),
            deadline_epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 5,
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, mut receiver) = mpsc::channel(1);
        let start = Instant::now();
        assert_eq!(execute(job, cancel, sender).await, Err(ReadOutcome::Failed));
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(receiver.recv().await.is_none());
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires a real MongoDB and HEIMDALL_TEST_MONGO_PORT"]
    async fn real_mongo_reads_filtered_projection_and_bounded_aggregation() {
        let port: u16 = std::env::var("HEIMDALL_TEST_MONGO_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = MongoEndpoint {
            auth_source: None,
            replica_set: None,
            tls: None,
            host: "127.0.0.1".into(),
            port,
            database: "heimdall_test".into(),
            username: "heimdall_reader".into(),
        };
        let template = MongoTemplate {
            collection: "orders".into(),
            columns: vec![
                MongoField {
                    name: "status".into(),
                    kind: "text".into(),
                },
                MongoField {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            parameters: vec![MongoFilter {
                name: "customer_id".into(),
                field: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            timeout_ms: 5000,
            count_by: None,
        };
        let make_job =
            |endpoint: MongoEndpoint, password: &str, template: MongoTemplate| MongoJob {
                endpoint,
                password: Zeroizing::new(password.to_owned()),
                template,
                parameters: serde_json::json!({"customer_id":7}),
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
                make_job(
                    endpoint.clone(),
                    "HeimdallMongoReader2026",
                    template.clone()
                ),
                cancel,
                sender
            )
            .await,
            Ok(2)
        );
        let rows = receiver.recv().await.unwrap();
        assert_eq!(
            rows,
            vec![
                serde_json::json!({"status":"open","paid":false}),
                serde_json::json!({"status":"paid","paid":true})
            ]
        );

        let mut aggregate = template.clone();
        aggregate.columns = vec![
            MongoField {
                name: "status".into(),
                kind: "text".into(),
            },
            MongoField {
                name: "total".into(),
                kind: "integer".into(),
            },
        ];
        aggregate.count_by = Some(MongoCountBy {
            source_field: "status".into(),
            count_field: "total".into(),
            scan_limit: 10,
        });
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, mut receiver) = mpsc::channel(2);
        assert_eq!(
            execute(
                make_job(endpoint.clone(), "HeimdallMongoReader2026", aggregate),
                cancel,
                sender
            )
            .await,
            Ok(2)
        );
        let rows = receiver.recv().await.unwrap();
        assert!(rows.contains(&serde_json::json!({"status":"open","total":1})));
        assert!(rows.contains(&serde_json::json!({"status":"paid","total":1})));

        let (cancel_tx, cancel) = watch::channel(false);
        cancel_tx.send(true).unwrap();
        let (sender, _receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(
                    endpoint.clone(),
                    "HeimdallMongoReader2026",
                    template.clone()
                ),
                cancel,
                sender
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );

        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, _receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(endpoint.clone(), "wrong", template.clone()),
                cancel,
                sender
            )
            .await,
            Err(ReadOutcome::Failed)
        );
        let mut closed = endpoint.clone();
        closed.port = 1;
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, _receiver) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job(closed, "HeimdallMongoReader2026", template.clone()),
                cancel,
                sender
            )
            .await,
            Err(ReadOutcome::Failed)
        );

        let mut wide = template;
        wide.collection = "wide_orders".into();
        wide.columns = vec![MongoField {
            name: "status".into(),
            kind: "text".into(),
        }];
        wide.parameters.clear();
        let (_cancel_tx, cancel) = watch::channel(false);
        let (sender, _receiver) = mpsc::channel(1);
        let mut job = make_job(endpoint, "HeimdallMongoReader2026", wide);
        job.parameters = serde_json::json!({});
        assert_eq!(execute(job, cancel, sender).await, Err(ReadOutcome::Failed));
    }
}
