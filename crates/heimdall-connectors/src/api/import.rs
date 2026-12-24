//! Reads an API's documentation into a list of calls. Runs in the isolated worker: the document
//! comes from outside, and may be anything.
use super::{
    auth::{client, net_error, read as read_body, sign, ApiAuth, FixedHeaders},
    catalog::{finish, Call},
    graphql_docs, grpc_docs, openapi, postman, wsdl,
};
use crate::{graphql::GraphQlEndpoint, grpc::GrpcEndpoint, http::HttpEndpoint, soap::SoapEndpoint};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::{Duration, Instant};

const MAX_DOCUMENT: usize = 24 * 1024 * 1024;
const MAX_FILES: usize = 60;
/// Where APIs usually keep their documentation.
const USUAL: &[&str] = &[
    "openapi.json",
    "swagger.json",
    "v3/api-docs",
    "swagger/v1/swagger.json",
    "openapi.yaml",
    "api-docs",
    "docs/openapi.json",
    "api/openapi.json",
    "v2/api-docs",
];

/// Where the documentation is: an address, a text, files, or the API itself.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    /// `(name, content)`.
    #[serde(default)]
    pub files: Vec<(String, String)>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Imported {
    pub title: String,
    pub calls: Vec<Call>,
    /// The API's address, when the documentation has it.
    pub address: Option<String>,
    pub auth: Option<Value>,
    /// Only from a pasted cURL, to fill the form.
    pub secret: Option<String>,
    /// gRPC descriptors, in base64.
    pub schema: Option<String>,
    /// The address the documentation was read from.
    pub source: Option<String>,
    pub notes: Vec<String>,
}

/// What the connection knows, for documentation kept behind its own sign-in.
struct Known<'a> {
    base: Option<Url>,
    auth: ApiAuth,
    headers: FixedHeaders,
    secret: &'a str,
}

pub async fn import(
    kind: &str,
    endpoint: Option<Value>,
    secret: &str,
    source: Source,
) -> Result<Imported, String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    tokio::time::timeout_at(deadline, run(kind, endpoint, secret, source, deadline))
        .await
        .map_err(|_| "A leitura da documentação passou de 60 s.".to_owned())?
}

fn parsed<T: serde::de::DeserializeOwned>(endpoint: Option<&Value>) -> Option<T> {
    serde_json::from_value(endpoint?.clone()).ok()
}

async fn run(
    kind: &str,
    endpoint: Option<Value>,
    secret: &str,
    source: Source,
    deadline: Instant,
) -> Result<Imported, String> {
    let endpoint = endpoint.as_ref();
    let origin = |https: Option<bool>, host: &str, port: u16, path: &str| {
        Url::parse(&format!(
            "{}://{}:{port}{path}",
            crate::scheme(https),
            crate::bracket(host)
        ))
        .ok()
    };
    let mut known = Known {
        base: None,
        auth: ApiAuth::None,
        headers: None,
        secret,
    };
    let mut out = match kind {
        "http" => {
            if let Some(e) = parsed::<HttpEndpoint>(endpoint).filter(HttpEndpoint::valid) {
                known.base = origin(Some(e.scheme == "https"), &e.host, e.port, &e.base_path);
                (known.auth, known.headers) = (e.signing(), e.headers);
            }
            http(&known, source).await?
        }
        "soap" => {
            if let Some(e) = parsed::<SoapEndpoint>(endpoint).filter(SoapEndpoint::valid) {
                known.base = origin(e.https, &e.host, e.port, &e.path);
                (known.auth, known.headers) = (e.signing(), e.headers);
            }
            soap(&known, source).await?
        }
        "graphql" => {
            if let Some(e) = parsed::<GraphQlEndpoint>(endpoint).filter(GraphQlEndpoint::valid) {
                known.base = origin(e.https, &e.host, e.port, &e.path);
                (known.auth, known.headers) = (e.signing(), e.headers);
            }
            graphql(&known, source).await?
        }
        "grpc" => {
            let connection = parsed::<GrpcEndpoint>(endpoint).filter(GrpcEndpoint::valid);
            let mut files = source.files;
            if let Some(text) = source.text.filter(|text| !text.trim().is_empty()) {
                files.push(("service.proto".into(), text));
            }
            let (calls, schema, notes) =
                grpc_docs::read(connection.as_ref().map(|e| (e, secret)), &files, deadline).await?;
            Imported {
                calls,
                notes,
                schema: Some(schema),
                ..Default::default()
            }
        }
        _ => return Err("Este tipo de conexão não tem chamadas.".into()),
    };
    out.calls = finish(out.calls, &mut out.notes);
    if out.calls.is_empty() {
        return Err("A documentação não tem nenhuma chamada que o Heimdall consiga fazer.".into());
    }
    out.notes.truncate(20);
    Ok(out)
}

/// One GET. The credential goes only to the connection's own origin, and never through a
/// redirect to another one.
async fn fetch(known: &Known<'_>, url: &Url) -> Result<(Url, String), String> {
    let mut url = url.clone();
    for _ in 0..6 {
        if !matches!(url.scheme(), "http" | "https") {
            return Err("O endereço precisa começar com http:// ou https://.".into());
        }
        let own = known
            .base
            .as_ref()
            .is_some_and(|base| base.origin() == url.origin());
        let mut request = client()
            .map_err(net_error)?
            .get(url.clone())
            .timeout(Duration::from_secs(25))
            .header(
                "accept",
                "application/json, application/yaml, text/xml, */*",
            );
        if own {
            for (name, value) in known.headers.iter().flatten() {
                request = request.header(name, value);
            }
            // Documentation is usually public: a failed sign-in is not a reason to stop here.
            if let Ok(signature) = sign(&known.auth, known.secret).await {
                for (name, value) in &signature.headers {
                    request = request.header(name, value);
                }
            }
        }
        let response = request.send().await.map_err(net_error)?;
        let status = response.status();
        if status.is_redirection() {
            let target = response
                .headers()
                .get("location")
                .and_then(|value| value.to_str().ok())
                .and_then(|target| url.join(target).ok())
                .ok_or("O endereço redireciona sem dizer para onde.")?;
            url = target;
            continue;
        }
        if !status.is_success() {
            return Err(format!("O endereço respondeu HTTP {}.", status.as_u16()));
        }
        let bytes = read_body(response, MAX_DOCUMENT).await?;
        return Ok((url, String::from_utf8_lossy(&bytes).into_owned()));
    }
    Err("O endereço redireciona vezes demais.".into())
}

fn address(text: &str) -> Result<Url, String> {
    let text = text.trim();
    let text = if text.contains("://") {
        text.to_owned()
    } else {
        format!("https://{text}")
    };
    Url::parse(&text).map_err(|_| "O endereço da documentação não é válido.".to_owned())
}

/// The address asked for, or the connection's own.
fn asked(known: &Known<'_>, source: &Source) -> Result<Url, String> {
    match source.url.as_deref().filter(|url| !url.trim().is_empty()) {
        Some(url) => address(url),
        None => known
            .base
            .clone()
            .ok_or_else(|| "Informe o endereço da API ou da documentação.".into()),
    }
}

async fn http(known: &Known<'_>, source: Source) -> Result<Imported, String> {
    let given = source
        .files
        .first()
        .map(|(_, text)| text.clone())
        .or_else(|| source.text.clone())
        .filter(|text| !text.trim().is_empty());
    if let Some(text) = given {
        if source.files.len() > 1 {
            return Err(
                "Envie um arquivo por vez: a documentação OpenAPI ou a coleção do Postman.".into(),
            );
        }
        return match document(&text, known.base.as_ref()) {
            Some(found) => Ok(found),
            None => {
                let mut notes = Vec::new();
                let found = if postman::is_curl(&text) {
                    postman::curl(&text, &mut notes)?
                } else {
                    postman::by_hand(&text)?
                };
                Ok(relative(from_postman(found, notes), known.base.as_ref()))
            }
        };
    }
    let first = asked(known, &source)?;
    let page = fetch(known, &first).await;
    if let Ok((url, text)) = &page {
        if let Some(found) = document(text, Some(url)) {
            return Ok(with_source(found, url));
        }
    }
    // A page for people, or the API's root: look for the document behind it.
    let mut candidates: Vec<Url> = Vec::new();
    let mut add = |url: Option<Url>| {
        if let Some(url) = url.filter(|url| !candidates.contains(url)) {
            candidates.push(url);
        }
    };
    if let Ok((url, text)) = &page {
        for link in links(text) {
            add(url.join(&link).ok());
        }
    }
    let mut folder = first.clone();
    folder.set_query(None);
    if !folder.path().ends_with('/') {
        folder.set_path(&format!("{}/", first.path()));
    }
    for name in USUAL {
        add(folder.join(name).ok());
        add(first.join(&format!("/{name}")).ok());
    }
    let mut index = 0;
    while index < candidates.len().min(30) {
        let url = candidates[index].clone();
        index += 1;
        let Ok((url, text)) = fetch(known, &url).await else {
            continue;
        };
        if let Some(found) = document(&text, Some(&url)) {
            return Ok(with_source(found, &url));
        }
        // Swagger UI keeps the address in a script of its own.
        if url.path().ends_with(".js") {
            for link in links(&text) {
                if let Some(url) = first
                    .join(&link)
                    .ok()
                    .filter(|url| !candidates.contains(url))
                {
                    candidates.insert(index, url);
                }
            }
        }
    }
    Err(match page {
        Err(error) => error,
        Ok(_) => "Não achei a documentação OpenAPI a partir desse endereço. Informe o endereço do arquivo (openapi.json, swagger.json), envie o arquivo ou cole um cURL.".into(),
    })
}

fn with_source(mut found: Imported, url: &Url) -> Imported {
    found.source = Some(url.to_string());
    found
}

/// Quoted addresses in a page that look like an API description.
fn links(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for part in text.split(['"', '\'', '`']) {
        let lower = part.to_ascii_lowercase();
        let path = lower.split('?').next().unwrap_or("");
        let named = ["openapi", "swagger", "api-docs"]
            .iter()
            .any(|word| lower.contains(word));
        let document = [".json", ".yaml", ".yml"]
            .iter()
            .any(|end| path.ends_with(end));
        let good = path.ends_with("swagger-initializer.js")
            || lower.contains("api-docs")
            || (document && (named || path.starts_with("http") || path.starts_with('/')));
        if part.len() < 500
            && !part.contains(char::is_whitespace)
            && good
            && !out.iter().any(|old| old == part)
        {
            out.push(part.to_owned());
        }
        if out.len() >= 12 {
            break;
        }
    }
    out
}

/// An OpenAPI document or a Postman collection, if the text is one.
fn document(text: &str, from: Option<&Url>) -> Option<Imported> {
    let value = openapi::parse(text)?;
    let mut notes = Vec::new();
    if openapi::is_openapi(&value) {
        let api = openapi::read(&value, &mut notes);
        let address = match (&api.server, from) {
            (Some(server), _) if server.contains("://") => Some(server.clone()),
            (Some(server), Some(from)) => from.join(server).ok().map(|url| url.to_string()),
            (None, Some(from)) => from.join("/").ok().map(|url| url.to_string()),
            _ => None,
        };
        return Some(Imported {
            title: api.title,
            calls: api.calls,
            address,
            auth: api.auth,
            notes,
            ..Default::default()
        });
    }
    if postman::is_collection(&value) {
        let found = postman::read(&value, &mut notes);
        return Some(relative(from_postman(found, notes), from));
    }
    None
}

fn from_postman(found: postman::Found, notes: Vec<String>) -> Imported {
    Imported {
        title: found.title,
        calls: found.calls,
        address: found.server,
        auth: found.auth,
        secret: found.secret,
        notes,
        ..Default::default()
    }
}

/// These calls carry the whole path; a connection with a base path adds it again, so it leaves
/// the call when both are the same.
fn relative(mut found: Imported, base: Option<&Url>) -> Imported {
    let Some(base) = base else {
        return found;
    };
    let prefix = base.path().trim_end_matches('/').to_owned();
    if prefix.is_empty() {
        return found;
    }
    for call in &mut found.calls {
        let path = call.template["path"].as_str().unwrap_or("").to_owned();
        if let Some(rest) = path
            .strip_prefix(&prefix)
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
        {
            call.template["path"] = json!(if rest.is_empty() { "/" } else { rest });
        }
    }
    found
}

async fn soap(known: &Known<'_>, source: Source) -> Result<Imported, String> {
    let mut found = Imported::default();
    let mut texts: Vec<String> = source.files.iter().map(|(_, text)| text.clone()).collect();
    texts.extend(source.text.clone().filter(|text| !text.trim().is_empty()));
    let mut queue: Vec<Url> = Vec::new();
    if texts.is_empty() {
        let mut url = asked(known, &source)?;
        let named = url.path().to_ascii_lowercase().ends_with(".wsdl");
        if url.query().is_none() && !named {
            url.set_query(Some("wsdl"));
        }
        let (url, text) = fetch(known, &url).await?;
        if !text.contains("definitions") {
            return Err("O endereço não respondeu com um WSDL.".into());
        }
        queue.extend(
            wsdl::imports(&text)
                .iter()
                .filter_map(|link| url.join(link).ok()),
        );
        found.source = Some(url.to_string());
        texts.push(text);
    } else {
        // Imports by full address are fetched; the others must be among the files.
        for text in &texts {
            queue.extend(
                wsdl::imports(text)
                    .iter()
                    .filter_map(|link| Url::parse(link).ok()),
            );
        }
    }
    let mut seen = std::collections::HashSet::new();
    while let Some(url) = queue.pop() {
        if !seen.insert(url.clone()) || texts.len() >= MAX_FILES {
            continue;
        }
        match fetch(known, &url).await {
            Ok((url, text)) => {
                queue.extend(
                    wsdl::imports(&text)
                        .iter()
                        .filter_map(|link| url.join(link).ok()),
                );
                texts.push(text);
            }
            Err(error) => found
                .notes
                .push(format!("Não deu para ler {}: {error}", url.path())),
        }
    }
    let service = wsdl::read(&texts, &mut found.notes)?;
    found.title = service.title;
    found.calls = service.calls;
    found.address = service.address;
    Ok(found)
}

async fn graphql(known: &Known<'_>, source: Source) -> Result<Imported, String> {
    let text = source
        .files
        .first()
        .map(|(_, text)| text.clone())
        .or(source.text.clone())
        .filter(|text| !text.trim().is_empty());
    if let Some(text) = text {
        let calls = match serde_json::from_str::<Value>(&text) {
            Ok(value) => graphql_docs::from_schema(&value)?,
            Err(_) => vec![graphql_docs::from_query(&text)?],
        };
        return Ok(Imported {
            calls,
            ..Default::default()
        });
    }
    let url = asked(known, &source)?;
    let own = known
        .base
        .as_ref()
        .is_some_and(|base| base.origin() == url.origin());
    let signature = if own {
        sign(&known.auth, known.secret).await?
    } else {
        Default::default()
    };
    let mut target = url.clone();
    if let Some((name, value)) = &signature.query {
        target.query_pairs_mut().append_pair(name, value);
    }
    let mut request = client()
        .map_err(net_error)?
        .post(target)
        .timeout(Duration::from_secs(30))
        .header("accept", "application/json");
    if own {
        for (name, value) in known.headers.iter().flatten() {
            request = request.header(name, value);
        }
        for (name, value) in &signature.headers {
            request = request.header(name, value);
        }
    }
    let response = request
        .json(&json!({"query": graphql_docs::INTROSPECTION}))
        .send()
        .await
        .map_err(net_error)?;
    let status = response.status().as_u16();
    let bytes = read_body(response, MAX_DOCUMENT).await?;
    let answer: Value = serde_json::from_slice(&bytes).map_err(|_| {
        format!("O endereço respondeu HTTP {status}, mas não como uma API GraphQL.")
    })?;
    Ok(Imported {
        calls: graphql_docs::from_schema(&answer)?,
        address: Some(url.to_string()),
        source: Some(url.to_string()),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_document_behind_a_page() {
        let page = "<script src=\"./swagger-initializer.js\"></script><redoc spec-url='/docs/shop.yaml'></redoc><a href=\"/style.css\">";
        assert_eq!(links(page), ["./swagger-initializer.js", "/docs/shop.yaml"]);
        assert_eq!(
            links("url: \"https://petstore.swagger.io/v2/swagger.json\","),
            ["https://petstore.swagger.io/v2/swagger.json"]
        );
    }

    #[tokio::test]
    async fn lines_by_hand_do_not_repeat_the_base_path() {
        let endpoint =
            json!({"scheme": "https", "host": "a.test", "port": 443, "base_path": "/v1"});
        let source = Source {
            text: Some("GET https://a.test/v1/orders\nGET /v10/x".into()),
            ..Default::default()
        };
        let found = import("http", Some(endpoint), "", source).await.unwrap();
        assert_eq!(found.calls[0].template["path"], "/orders");
        assert_eq!(found.calls[1].template["path"], "/v10/x");
    }
}
