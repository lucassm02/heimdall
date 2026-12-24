//! How an API connection proves who it is. The secret stays in the vault and only leaves for the
//! registered address (or, with OAuth 2.0, for the registered token address).
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

/// Headers every call of a connection carries. Not secret: agents see them.
pub type FixedHeaders = Option<BTreeMap<String, String>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyPlace {
    Header,
    Query,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ApiAuth {
    None,
    Bearer,
    Basic {
        username: String,
    },
    ApiKey {
        name: String,
        #[serde(rename = "in")]
        place: KeyPlace,
        /// Written before the key, as in `Authorization: Token abc`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
    },
    /// Client credentials: a new token for each run.
    #[serde(rename = "oauth2")]
    OAuth2 {
        token_url: String,
        client_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
        /// The client id and secret go in the form instead of in a Basic header.
        #[serde(default)]
        credentials_in_body: bool,
    },
    Aws {
        access_key_id: String,
        region: String,
        service: String,
    },
    /// SOAP only: a UsernameToken in the envelope.
    WsSecurity {
        username: String,
        #[serde(default)]
        digest: bool,
    },
}

/// Headers Heimdall or the HTTP client writes; a command cannot carry its own.
const RESERVED: &[&str] = &[
    "host",
    "authorization",
    "proxy-authorization",
    "connection",
    "content-length",
    "transfer-encoding",
    "te",
    "upgrade",
];

/// A header name as HTTP defines it.
pub(crate) fn header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn plain(text: &str, max: usize) -> bool {
    !text.is_empty() && text.len() <= max && !text.chars().any(char::is_control)
}

fn optional(text: &Option<String>, max: usize) -> bool {
    text.as_deref().is_none_or(|text| plain(text, max))
}

pub(crate) fn valid_headers(headers: &FixedHeaders) -> bool {
    headers.as_ref().is_none_or(|headers| {
        headers.len() <= 20
            && headers.iter().all(|(name, value)| {
                header_name(name)
                    && !RESERVED.contains(&name.to_ascii_lowercase().as_str())
                    && plain(value, 1000)
            })
    })
}

/// A path an operator registers: no query, no way up, nothing a URL reader could rewrite.
pub(crate) fn valid_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 512
        && !path.contains("//")
        && !path.contains("..")
        && path.split('/').all(|segment| segment != ".")
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/-_.~:@+=,;()$!*".contains(&b))
}

impl ApiAuth {
    pub fn valid(&self) -> bool {
        match self {
            Self::None | Self::Bearer => true,
            Self::Basic { username } | Self::WsSecurity { username, .. } => plain(username, 255),
            Self::ApiKey {
                name,
                place,
                prefix,
            } => {
                (match place {
                    KeyPlace::Header => {
                        header_name(name)
                            && (name.eq_ignore_ascii_case("authorization")
                                || !RESERVED.contains(&name.to_ascii_lowercase().as_str()))
                    }
                    KeyPlace::Query => plain(name, 100),
                }) && optional(prefix, 50)
            }
            Self::OAuth2 {
                token_url,
                client_id,
                scope,
                audience,
                ..
            } => {
                token_url.len() <= 1000
                    && reqwest::Url::parse(token_url).is_ok_and(|url| {
                        matches!(url.scheme(), "http" | "https")
                            && url.host_str().is_some()
                            && url.username().is_empty()
                            && url.password().is_none()
                    })
                    && plain(client_id, 255)
                    && optional(scope, 1000)
                    && optional(audience, 500)
            }
            Self::Aws {
                access_key_id,
                region,
                service,
            } => [access_key_id, region, service]
                .into_iter()
                .all(|text| plain(text, 128) && text.bytes().all(|b| b.is_ascii_graphic())),
        }
    }

    /// For the kinds that sign every call with a header or a parameter.
    pub(crate) fn valid_for_web(&self) -> bool {
        self.valid() && !matches!(self, Self::WsSecurity { .. })
    }

    /// Whether the connection needs a secret in the vault.
    pub fn needs_secret(&self) -> bool {
        *self != Self::None
    }

    /// Why a header or a query parameter of the command cannot go, if it is one Heimdall writes.
    pub(crate) fn refuses(&self, headers: &[&str], fixed: &FixedHeaders) -> Option<String> {
        let own = match self {
            Self::ApiKey {
                name,
                place: KeyPlace::Header,
                ..
            } => name.to_ascii_lowercase(),
            _ => String::new(),
        };
        let found = headers.iter().find(|name| {
            let name = name.to_ascii_lowercase();
            RESERVED.contains(&name.as_str())
                || name == own
                || fixed
                    .iter()
                    .flatten()
                    .any(|(fixed, _)| fixed.eq_ignore_ascii_case(&name))
        })?;
        Some(format!(
            "O cabeçalho {found} é preenchido pelo Heimdall, com o que está cadastrado na conexão. Envie o comando sem ele."
        ))
    }
}

/// What a signed call carries.
#[derive(Default)]
pub(crate) struct Signature {
    pub headers: Vec<(String, String)>,
    pub query: Option<(String, String)>,
    /// Every form of the secret that must not come back in an answer.
    pub secrets: Vec<String>,
}

/// Signs a call. AWS and WS-Security depend on the message, so they are handled where it is built.
pub(crate) async fn sign(auth: &ApiAuth, secret: &str) -> Result<Signature, String> {
    if auth.needs_secret() && secret.is_empty() {
        return Err("A conexão está sem a credencial.".into());
    }
    let mut out = Signature::default();
    if auth.needs_secret() {
        out.secrets.push(secret.to_owned());
    }
    match auth {
        ApiAuth::None | ApiAuth::Aws { .. } | ApiAuth::WsSecurity { .. } => {}
        ApiAuth::Bearer => out
            .headers
            .push(("authorization".into(), format!("Bearer {secret}"))),
        ApiAuth::Basic { username } => {
            let value = STANDARD.encode(format!("{username}:{secret}"));
            out.headers
                .push(("authorization".into(), format!("Basic {value}")));
            out.secrets.push(value);
        }
        ApiAuth::ApiKey {
            name,
            place,
            prefix,
        } => {
            let value = match prefix {
                Some(prefix) => format!("{} {secret}", prefix.trim_end()),
                None => secret.to_owned(),
            };
            match place {
                KeyPlace::Header => out.headers.push((name.to_ascii_lowercase(), value)),
                KeyPlace::Query => out.query = Some((name.clone(), value)),
            }
        }
        ApiAuth::OAuth2 { .. } => {
            let token = token(auth, secret).await?;
            out.headers
                .push(("authorization".into(), format!("Bearer {token}")));
            out.secrets.push(token);
        }
    }
    Ok(out)
}

/// The headers of a template operation. `None`: this kind of signing is only for commands, and
/// nothing may be sent.
pub(crate) async fn sign_template(
    auth: &ApiAuth,
    fixed: &FixedHeaders,
    secret: &str,
) -> Option<Vec<(String, String)>> {
    if matches!(auth, ApiAuth::Aws { .. } | ApiAuth::WsSecurity { .. }) {
        return None;
    }
    let signature = sign(auth, secret).await.ok()?;
    if signature.query.is_some() {
        return None;
    }
    let mut headers: Vec<_> = fixed.clone().unwrap_or_default().into_iter().collect();
    headers.extend(signature.headers);
    Some(headers)
}

/// `application/x-www-form-urlencoded`, which keeps `*-._` as they are: some servers compare
/// `grant_type` and the client's id without decoding them.
fn form_pairs(pairs: &[(&str, &str)]) -> String {
    reqwest::Url::parse_with_params("http://x/", pairs)
        .ok()
        .and_then(|url| url.query().map(str::to_owned))
        .unwrap_or_default()
}

/// ponytail: one token per run, since each run has a process of its own; keep it in the gateway
/// if a provider limits how many it issues.
async fn token(auth: &ApiAuth, secret: &str) -> Result<String, String> {
    let kept = SHARED.try_with(|shared| shared.token()).ok().flatten();
    if let Some(token) = kept {
        return Ok(token);
    }
    let (token, seconds) = new_token(auth, secret).await?;
    let _ = SHARED.try_with(|shared| shared.keep(&token, seconds));
    Ok(token)
}

/// The token, and for how many seconds it is good.
async fn new_token(auth: &ApiAuth, secret: &str) -> Result<(String, u64), String> {
    let ApiAuth::OAuth2 {
        token_url,
        client_id,
        scope,
        audience,
        credentials_in_body,
    } = auth
    else {
        return Err("Esta conexão não usa OAuth 2.0.".into());
    };
    let mut form = vec![("grant_type", "client_credentials")];
    form.extend(scope.as_deref().map(|scope| ("scope", scope)));
    form.extend(audience.as_deref().map(|audience| ("audience", audience)));
    if *credentials_in_body {
        form.push(("client_id", client_id));
        form.push(("client_secret", secret));
    }
    let encode = |text: &str| form_pairs(&[("k", text)])[2..].to_owned();
    let body = form_pairs(&form);
    let failed = |why: String| format!("O servidor de token não entregou o acesso: {why}");
    let mut request = client()
        .map_err(|error| failed(net_error(error)))?
        .post(token_url)
        .timeout(Duration::from_secs(15))
        .header("accept", "application/json")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body);
    if !credentials_in_body {
        // RFC 6749, 2.3.1: both are form-encoded before Basic.
        request = request.basic_auth(encode(client_id), Some(encode(secret)));
    }
    let response = request
        .send()
        .await
        .map_err(|error| failed(net_error(error)))?;
    let status = response.status().as_u16();
    let bytes = read(response, 256 * 1024).await.map_err(failed)?;
    let answer: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    match answer["access_token"].as_str() {
        Some(token) if status < 300 && plain(token, 16_384) => Ok((
            token.to_owned(),
            answer["expires_in"].as_u64().unwrap_or(300),
        )),
        _ => {
            // `error` and `error_description` are for people; anything else stays out.
            let detail = ["error", "error_description"]
                .iter()
                .filter_map(|name| answer[*name].as_str())
                .collect::<Vec<_>>()
                .join(": ");
            Err(failed(redact_text(
                &format!("HTTP {status}. {detail}"),
                &[secret.to_owned()],
            )))
        }
    }
}

/// What the calls of one batch have in common, so a thousand of them open one client and ask for
/// one token.
#[derive(Clone)]
pub(crate) struct Shared(std::sync::Arc<SharedState>);

struct SharedState {
    client: Option<reqwest::Client>,
    token: std::sync::Mutex<Option<(String, std::time::Instant)>>,
    sent: std::sync::atomic::AtomicBool,
}

tokio::task_local! {
    pub(crate) static SHARED: Shared;
}

impl Shared {
    pub(crate) fn new() -> Self {
        Self(std::sync::Arc::new(SharedState {
            client: new_client().ok(),
            token: Default::default(),
            sent: Default::default(),
        }))
    }

    fn token(&self) -> Option<String> {
        let kept = self.0.token.lock().ok()?;
        let (token, until) = kept.as_ref()?;
        (std::time::Instant::now() < *until).then(|| token.clone())
    }

    /// Lets go of the token a little early, so no call leaves with one about to expire.
    fn keep(&self, token: &str, seconds: u64) {
        let until =
            std::time::Instant::now() + Duration::from_secs(seconds.min(86_400).saturating_sub(60));
        if let Ok(mut kept) = self.0.token.lock() {
            *kept = Some((token.to_owned(), until));
        }
    }

    pub(crate) fn reset(&self) {
        self.0
            .sent
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the request itself started to leave, after signing and checks.
    pub(crate) fn sent(&self) -> bool {
        self.0.sent.load(std::sync::atomic::Ordering::Relaxed)
    }
}

pub(crate) fn mark_sent() {
    let _ = SHARED.try_with(|shared| {
        shared
            .0
            .sent
            .store(true, std::sync::atomic::Ordering::Relaxed);
    });
}

pub(crate) fn client() -> reqwest::Result<reqwest::Client> {
    match SHARED.try_with(|shared| shared.0.client.clone()) {
        Ok(Some(client)) => Ok(client),
        _ => new_client(),
    }
}

/// The client of every API call: no proxy, and no redirect, which could carry the key elsewhere.
fn new_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .build()
}

pub(crate) async fn read(response: reqwest::Response, max: usize) -> Result<Vec<u8>, String> {
    use futures_util::StreamExt;
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(net_error)?;
        if bytes.len() + chunk.len() > max {
            return Err(format!(
                "A resposta passou de {} MB.",
                max.div_ceil(1 << 20)
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// The cause of a network error, without the address: it may carry the key.
pub(crate) fn net_error(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

const HIDDEN: &str = "[credencial oculta]";

/// Shorter secrets would match ordinary text all over an answer.
const MIN_REDACTED: usize = 6;

/// Hides every form of the secrets. An API that answers with the key changed in some other way
/// still shows it; no filter can know every encoding.
pub(crate) fn redact_text(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_owned();
    for secret in secrets.iter().filter(|s| s.len() >= MIN_REDACTED) {
        let encoded =
            percent_encoding::utf8_percent_encode(secret, percent_encoding::NON_ALPHANUMERIC)
                .to_string();
        // Form encoding keeps `*-._` as they are.
        let form = form_pairs(&[("k", secret)])[2..].to_owned();
        for shape in [secret.clone(), STANDARD.encode(secret), encoded, form] {
            if shape.len() >= MIN_REDACTED && out.contains(&shape) {
                out = out.replace(&shape, HIDDEN);
            }
        }
    }
    out
}

pub(crate) fn redact(value: serde_json::Value, secrets: &[String]) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::String(text) => Value::String(redact_text(&text, secrets)),
        Value::Array(items) => {
            Value::Array(items.into_iter().map(|v| redact(v, secrets)).collect())
        }
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (redact_text(&key, secrets), redact(value, secrets)))
                .collect(),
        ),
        // A numeric key could come back as a number.
        Value::Number(number) if secrets.contains(&number.to_string()) => {
            Value::String(HIDDEN.into())
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn signs_each_way_and_refuses_the_agents_own_credentials() {
        let auth = |value| serde_json::from_value::<ApiAuth>(value).unwrap();
        let key = auth(json!({"type": "api_key", "name": "X-Api-Key", "in": "header"}));
        let signed = sign(&key, "secret-1").await.unwrap();
        assert_eq!(signed.headers, [("x-api-key".into(), "secret-1".into())]);
        assert!(key.refuses(&["x-api-KEY"], &None).is_some());
        assert!(key.refuses(&["Authorization"], &None).is_some());
        assert!(key.refuses(&["accept"], &None).is_none());
        let fixed = Some(BTreeMap::from([("X-Tenant".into(), "7".into())]));
        assert!(key.refuses(&["x-tenant"], &fixed).is_some());
        let token = auth(
            json!({"type": "api_key", "name": "Authorization", "in": "header", "prefix": "Token"}),
        );
        assert!(token.valid());
        let signed = sign(&token, "secret-1").await.unwrap();
        assert_eq!(signed.headers[0].1, "Token secret-1");
        let query = auth(json!({"type": "api_key", "name": "key", "in": "query"}));
        assert_eq!(
            sign(&query, "secret-1").await.unwrap().query,
            Some(("key".into(), "secret-1".into()))
        );
        assert!(sign(&ApiAuth::Bearer, "").await.is_err());
        for bad in [
            json!({"type": "api_key", "name": "Host", "in": "header"}),
            json!({"type": "api_key", "name": "a b", "in": "header"}),
            json!({"type": "basic", "username": "a\r\nb"}),
            json!({"type": "oauth2", "token_url": "file:///etc/passwd", "client_id": "x"}),
            json!({"type": "oauth2", "token_url": "https://u:p@x.com", "client_id": "x"}),
        ] {
            assert!(!auth(bad.clone()).valid(), "{bad}");
        }
        assert!(serde_json::from_value::<ApiAuth>(json!({"type": "bearer2"})).is_err());
    }

    #[test]
    fn the_secret_never_comes_back() {
        let secrets = ["p@ss word/1".to_owned(), "12345678".to_owned()];
        let echo = json!({
            "p@ss word/1": ["x p@ss word/1 y", STANDARD.encode("p@ss word/1")],
            "url": "https://a/?k=p%40ss%20word%2F1&k2=p%40ss+word%2F1",
            "n": 12345678,
            "ok": "word",
        });
        let shown = redact(echo, &secrets).to_string();
        for form in [
            "p@ss",
            "p%40ss",
            "12345678",
            &STANDARD.encode("p@ss word/1"),
        ] {
            assert!(!shown.contains(form), "{form}: {shown}");
        }
        assert!(shown.contains("\"ok\":\"word\""));
    }
}
