//! Bounded SOAP 1.1 document/literal calls with a declared response shape.
use crate::api::auth::{ApiAuth, FixedHeaders};
use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use roxmltree::{Document, Node, ParsingOptions};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout_at, Duration, Instant},
};
use zeroize::Zeroizing;

const SOAP_NS: &str = "http://schemas.xmlsoap.org/soap/envelope/";
const MAX_RESPONSE_BYTES: usize = 1_048_576;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SoapEndpoint {
    pub host: String,
    pub port: u16,
    pub path: String,
    /// Before 1.1: the user of HTTP Basic.
    #[serde(default)]
    pub username: Option<String>,
    /// HTTPS instead of HTTP; absent means HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub https: Option<bool>,
    /// How calls are signed; absent on connections from before 1.1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<ApiAuth>,
    /// Sent with every call. Not secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: FixedHeaders,
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

impl SoapEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && crate::api::auth::valid_path(&self.path)
            && self.signing().valid()
            && crate::api::auth::valid_headers(&self.headers)
    }

    pub fn signing(&self) -> ApiAuth {
        self.auth.clone().unwrap_or_else(|| match &self.username {
            Some(username) => ApiAuth::Basic {
                username: username.clone(),
            },
            None => ApiAuth::None,
        })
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
pub struct SoapParameter {
    pub name: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SoapField {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SoapTemplate {
    pub effect: SoapEffect,
    pub namespace: String,
    pub action: String,
    pub operation: String,
    pub limit_argument: String,
    pub parameters: Vec<SoapParameter>,
    pub fields: Vec<SoapField>,
    pub limit: u32,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SoapEffect {
    Read,
}

fn safe_urn(value: &str) -> bool {
    value.starts_with("urn:")
        && (5..=128).contains(&value.len())
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b':' | b'.' | b'-' | b'_'))
}

impl SoapTemplate {
    pub fn valid(&self) -> bool {
        safe_urn(&self.namespace)
            && safe_urn(&self.action)
            && identifier(&self.operation)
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
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|param| {
                identifier(&param.name)
                    && param.name != self.limit_argument
                    && matches!(param.kind.as_str(), "integer" | "text" | "boolean")
                    && param.max_length.is_none_or(|n| (1..=4096).contains(&n))
            })
            && self
                .parameters
                .iter()
                .map(|param| &param.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.parameters.len()
            && (1..=1000).contains(&self.limit)
            && (100..=10_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, input: &Value) -> bool {
        let Some(map) = input.as_object() else {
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
                        .is_some_and(|s| s.len() <= param.max_length.unwrap_or(4096)),
                    _ => false,
                }
            })
    }

    pub fn field_names(&self) -> Vec<String> {
        self.fields.iter().map(|field| field.name.clone()).collect()
    }

    fn request_xml(&self, parameters: &Value) -> Option<String> {
        if !self.valid() || !self.accepts(parameters) {
            return None;
        }
        let mut xml = format!(
            "<s:Envelope xmlns:s=\"{SOAP_NS}\" xmlns:m=\"{}\"><s:Body><m:{}>",
            self.namespace, self.operation
        );
        for parameter in &self.parameters {
            let value = &parameters[&parameter.name];
            let text = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            xml.push_str(&format!(
                "<m:{}>{}</m:{}>",
                parameter.name,
                escape_xml(&text),
                parameter.name
            ));
        }
        xml.push_str(&format!(
            "<m:{}>{}</m:{}></m:{}></s:Body></s:Envelope>",
            self.limit_argument, self.limit, self.limit_argument, self.operation
        ));
        (xml.len() <= 65_536).then_some(xml)
    }
}

fn escape_xml(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    for c in input.chars() {
        match c {
            '&' => result.push_str("&amp;"),
            '<' => result.push_str("&lt;"),
            '>' => result.push_str("&gt;"),
            '"' => result.push_str("&quot;"),
            '\'' => result.push_str("&apos;"),
            _ => result.push(c),
        }
    }
    result
}

fn element_children<'a, 'input>(node: Node<'a, 'input>) -> Option<Vec<Node<'a, 'input>>> {
    if node.children().any(|child| {
        !child.is_element()
            && !(child.is_text() && child.text().is_some_and(|s| s.trim().is_empty()))
    }) {
        return None;
    }
    Some(node.children().filter(Node::is_element).collect())
}

fn is_named(node: Node<'_, '_>, namespace: &str, name: &str) -> bool {
    node.tag_name().namespace() == Some(namespace) && node.tag_name().name() == name
}

fn parse_rows(
    xml: &str,
    template: &SoapTemplate,
    policy: &ResultPolicy,
) -> Result<Vec<Value>, ReadOutcome> {
    let document = Document::parse_with_options(
        xml,
        ParsingOptions {
            allow_dtd: false,
            nodes_limit: 10_000,
            entity_resolver: None,
        },
    )
    .map_err(|_| ReadOutcome::Failed)?;
    let envelope = document.root_element();
    if !is_named(envelope, SOAP_NS, "Envelope") {
        return Err(ReadOutcome::Failed);
    }
    let children = element_children(envelope).ok_or(ReadOutcome::Failed)?;
    if children.len() != 1 || !is_named(children[0], SOAP_NS, "Body") {
        return Err(ReadOutcome::Failed);
    }
    let body = element_children(children[0]).ok_or(ReadOutcome::Failed)?;
    if body.len() != 1
        || !is_named(
            body[0],
            &template.namespace,
            &format!("{}Response", template.operation),
        )
    {
        return Err(ReadOutcome::Failed);
    }
    let items = element_children(body[0]).ok_or(ReadOutcome::Failed)?;
    if items.len() > template.limit as usize {
        return Err(ReadOutcome::Failed);
    }
    let mut rows = Vec::with_capacity(items.len());
    let field_names = template.field_names();
    for item in items {
        if !is_named(item, &template.namespace, "item") {
            return Err(ReadOutcome::Failed);
        }
        let fields = element_children(item).ok_or(ReadOutcome::Failed)?;
        if fields.len() != template.fields.len() {
            return Err(ReadOutcome::Failed);
        }
        let mut row = Map::new();
        for expected in &template.fields {
            let field = fields
                .iter()
                .find(|node| is_named(**node, &template.namespace, &expected.name))
                .ok_or(ReadOutcome::Failed)?;
            if field.attributes().len() != 0 || field.children().any(|node| !node.is_text()) {
                return Err(ReadOutcome::Failed);
            }
            let text = field
                .children()
                .filter_map(|node| node.text())
                .collect::<String>();
            let value = match expected.kind.as_str() {
                "integer" => Value::from(text.parse::<i64>().map_err(|_| ReadOutcome::Failed)?),
                "real" => {
                    let n = text.parse::<f64>().map_err(|_| ReadOutcome::Failed)?;
                    if !n.is_finite() {
                        return Err(ReadOutcome::Failed);
                    }
                    Value::from(n)
                }
                "boolean" if text == "true" || text == "1" => Value::Bool(true),
                "boolean" if text == "false" || text == "0" => Value::Bool(false),
                "text" if text.len() <= MAX_CELL_BYTES => Value::String(text),
                _ => return Err(ReadOutcome::Failed),
            };
            row.insert(expected.name.clone(), value);
        }
        if row.len() != fields.len() {
            return Err(ReadOutcome::Failed);
        }
        let safe = policy
            .inspect(&Value::Object(row), &field_names, &Default::default())
            .map_err(|_| ReadOutcome::Failed)?;
        rows.push(safe);
    }
    Ok(rows)
}

pub struct SoapJob {
    pub endpoint: SoapEndpoint,
    pub password: Zeroizing<String>,
    pub template: SoapTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: SoapJob,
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
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let url = job.endpoint.url().ok_or(ReadOutcome::Failed)?;
    let body = job
        .template
        .request_xml(&job.parameters)
        .ok_or(ReadOutcome::Failed)?;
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
        .header("content-type", "text/xml; charset=utf-8")
        .header("accept", "text/xml")
        .header("SOAPAction", format!("\"{}\"", job.template.action))
        .body(body);
    let signature = crate::api::auth::sign_template(
        &job.endpoint.signing(),
        &job.endpoint.headers,
        &job.password,
    )
    .await
    .ok_or(ReadOutcome::Failed)?;
    for (name, value) in &signature {
        request = request.header(name, value);
    }
    let response = tokio::select! {
        result = timeout_at(cutoff, request.send()) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
        _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
    };
    if !response.status().is_success()
        || !response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/xml"))
    {
        return Err(ReadOutcome::Failed);
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    loop {
        let item = tokio::select! {
            item = timeout_at(cutoff, stream.next()) => item.map_err(|_| ReadOutcome::OutcomeUnknown)?,
            _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
        };
        match item {
            Some(Ok(chunk)) if bytes.len() + chunk.len() <= MAX_RESPONSE_BYTES => {
                bytes.extend_from_slice(&chunk)
            }
            Some(Err(_)) => return Err(ReadOutcome::OutcomeUnknown),
            Some(Ok(_)) => return Err(ReadOutcome::Failed),
            None => break,
        }
    }
    let xml = std::str::from_utf8(&bytes).map_err(|_| ReadOutcome::Failed)?;
    let rows = parse_rows(xml, &job.template, &job.result_policy)?;
    let count = rows.len();
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    for row in rows {
        let size = serde_json::to_vec(&row)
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
        batch_bytes += size + 1;
        total_bytes += size + 1;
        batch.push(row);
    }
    if !batch.is_empty() {
        timeout_at(cutoff, batches.send(batch))
            .await
            .map_err(|_| ReadOutcome::Failed)?
            .map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};
    use serde_json::json;

    fn orders_template() -> SoapTemplate {
        SoapTemplate {
            effect: SoapEffect::Read,
            namespace: "urn:heimdall:orders".into(),
            action: "urn:heimdall:orders:List".into(),
            operation: "ListOrders".into(),
            limit_argument: "limit".into(),
            parameters: vec![SoapParameter {
                name: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            fields: vec![
                SoapField {
                    name: "status".into(),
                    kind: "text".into(),
                },
                SoapField {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            limit: 10,
            timeout_ms: 5000,
        }
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_SOAP_PORT and the SOAP fixture"]
    async fn real_soap_reads_masks_and_rejects_faults() {
        let port: u16 = std::env::var("HEIMDALL_TEST_SOAP_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = SoapEndpoint {
            https: None,
            host: "127.0.0.1".into(),
            port,
            path: "/soap".into(),
            username: Some("heimdall".into()),
            auth: None,
            headers: None,
        };
        let deadline = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 10
        };
        let make_job = |password: &str, customer_id: i64, policy: ResultPolicy| SoapJob {
            endpoint: endpoint.clone(),
            password: Zeroizing::new(password.into()),
            template: orders_template(),
            parameters: json!({"customer_id":customer_id}),
            result_policy: policy,
            deadline_epoch: deadline(),
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                make_job("soap-test-secret", 7, ResultPolicy::default()),
                cancel,
                batch_tx
            )
            .await,
            Ok(2)
        );
        assert_eq!(
            batch_rx.recv().await.unwrap(),
            vec![
                json!({"status":"paid","paid":true}),
                json!({"status":"pending","paid":false})
            ]
        );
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
            execute(make_job("soap-test-secret", 7, policy), cancel, batch_tx).await,
            Ok(2)
        );
        assert_eq!(batch_rx.recv().await.unwrap()[0]["status"], "***");
        for (password, customer_id) in [
            ("wrong", 7),
            ("soap-test-secret", 88),
            ("soap-test-secret", 9),
        ] {
            let (_cancel_tx, cancel) = watch::channel(false);
            let (batch_tx, mut batch_rx) = mpsc::channel(2);
            assert_eq!(
                execute(
                    make_job(password, customer_id, ResultPolicy::default()),
                    cancel,
                    batch_tx
                )
                .await,
                Err(ReadOutcome::Failed)
            );
            assert!(batch_rx.try_recv().is_err());
        }
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let mut uncertain = make_job("soap-test-secret", 77, ResultPolicy::default());
        uncertain.template.timeout_ms = 200;
        assert_eq!(
            execute(uncertain, cancel, batch_tx).await,
            Err(ReadOutcome::OutcomeUnknown)
        );
        assert!(batch_rx.try_recv().is_err());
        let (_cancel_tx, cancel) = watch::channel(true);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job("soap-test-secret", 7, ResultPolicy::default()),
                cancel,
                batch_tx
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );
    }
    #[test]
    fn xml_shape_and_entities_are_bounded() {
        let template = SoapTemplate {
            effect: SoapEffect::Read,
            namespace: "urn:heimdall:orders".into(),
            action: "urn:heimdall:orders:List".into(),
            operation: "ListOrders".into(),
            limit_argument: "limit".into(),
            parameters: vec![SoapParameter {
                name: "customer_id".into(),
                kind: "text".into(),
                max_length: None,
            }],
            fields: vec![SoapField {
                name: "status".into(),
                kind: "text".into(),
            }],
            limit: 10,
            timeout_ms: 1000,
        };
        let request = template.request_xml(&json!({"customer_id":"7<&"})).unwrap();
        assert!(request.contains("7&lt;&amp;"));
        let valid = "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><m:ListOrdersResponse xmlns:m=\"urn:heimdall:orders\"><m:item><m:status>paid</m:status></m:item></m:ListOrdersResponse></s:Body></s:Envelope>";
        assert_eq!(
            parse_rows(valid, &template, &ResultPolicy::default()).unwrap(),
            vec![json!({"status":"paid"})]
        );
        assert!(parse_rows(
            &format!("<!DOCTYPE foo [<!ENTITY x 'x'>]>{valid}"),
            &template,
            &ResultPolicy::default()
        )
        .is_err());
        assert!(parse_rows(
            &valid.replace("paid", "<m:extra/>"),
            &template,
            &ResultPolicy::default()
        )
        .is_err());
    }
}
