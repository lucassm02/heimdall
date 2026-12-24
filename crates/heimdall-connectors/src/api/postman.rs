//! HTTP calls from a Postman collection, from cURL commands, or from lines written by hand.
use super::catalog::{cut, name_from, placeholders, Call, Param, Place};
use serde_json::{json, Map, Value};

/// What an import found besides the calls. `secret` only fills the form; it is never stored.
#[derive(Default)]
pub(crate) struct Found {
    pub title: String,
    pub calls: Vec<Call>,
    pub server: Option<String>,
    pub auth: Option<Value>,
    pub secret: Option<String>,
}

/// Names that usually carry a credential. Their values never enter a call.
fn sensitive(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    [
        "authorization",
        "cookie",
        "token",
        "secret",
        "password",
        "api-key",
        "api_key",
        "apikey",
        "x-key",
        "signature",
        "credential",
    ]
    .iter()
    .any(|word| name.contains(word))
        || name == "key"
}

/// Headers the client writes on its own.
fn automatic(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "host"
            | "content-length"
            | "connection"
            | "user-agent"
            | "accept-encoding"
            | "postman-token"
    )
}

pub(crate) struct Request {
    pub name: String,
    pub title: String,
    pub group: String,
    pub description: String,
    pub method: String,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Body,
}

pub(crate) enum Body {
    None,
    Json(Value),
    Text(String),
    Form(Vec<(String, String)>),
}

fn param(name: &str, place: Place) -> Param {
    Param {
        name: name.to_owned(),
        place,
        required: place == Place::Path,
        schema: json!({"type": "string"}),
        description: String::new(),
        value: None,
    }
}

/// `{status}` stands for the agent's value; anything else is sent unless the agent changes it.
fn given(name: &str, value: &str, place: Place) -> Param {
    let mut param = param(name, place);
    if value.starts_with('{') && value.ends_with('}') {
        param.required = true;
    } else if !value.is_empty() {
        param.value = Some(json!(value));
    }
    param
}

/// The shape of an example body.
fn shape(value: &Value, depth: usize) -> Value {
    match value {
        Value::Object(map) if depth > 0 => json!({
            "type": "object",
            "properties": map.iter().map(|(key, value)| (key.clone(), shape(value, depth - 1))).collect::<Map<_, _>>(),
        }),
        Value::Object(_) => json!({"type": "object"}),
        Value::Array(items) => match items.first() {
            Some(first) => json!({"type": "array", "items": shape(first, depth.saturating_sub(1))}),
            None => json!({"type": "array"}),
        },
        Value::String(_) => json!({"type": "string"}),
        Value::Number(number) => {
            json!({"type": if number.is_f64() { "number" } else { "integer" }})
        }
        Value::Bool(_) => json!({"type": "boolean"}),
        Value::Null => json!({}),
    }
}

impl Request {
    fn call(self, found: &mut Found, notes: &mut Vec<String>) -> Call {
        let mut params: Vec<Param> = placeholders(&self.path)
            .iter()
            .map(|name| param(name, Place::Path))
            .collect();
        let mut dropped = |name: &str, value: &str, place: &str| {
            if found.auth.is_none() && !name.eq_ignore_ascii_case("cookie") {
                let (auth, secret) = credential(name, value, place);
                found.auth = Some(auth);
                found.secret = secret;
            } else if !name.eq_ignore_ascii_case("authorization") {
                notes.push(format!(
                    "O valor de {name} parece uma credencial e não entrou na chamada."
                ));
            }
        };
        for (name, value) in &self.query {
            if sensitive(name) {
                dropped(name, value, "query");
            } else {
                params.push(given(name, value, Place::Query));
            }
        }
        let mut headers = Map::new();
        for (name, value) in &self.headers {
            if automatic(name) {
                continue;
            }
            if sensitive(name) {
                dropped(name, value, "header");
            } else if value.contains('{') {
                params.push(given(name, value, Place::Header));
            } else {
                headers.insert(name.to_ascii_lowercase(), json!(value));
            }
        }
        let mut template = json!({"method": self.method, "path": self.path});
        match self.body {
            Body::None => {}
            Body::Json(example) => {
                headers.remove("content-type");
                let mut body = param("body", Place::Body);
                body.required = true;
                body.schema = shape(&example, 5);
                if example != json!({}) && example.to_string().len() <= 4_000 {
                    body.schema["example"] = example;
                }
                params.push(body);
            }
            Body::Text(example) => {
                let mut body = param("body", Place::Body);
                body.required = true;
                if !example.is_empty() {
                    body.schema["example"] = json!(cut(&example, 2_000));
                }
                params.push(body);
            }
            Body::Form(fields) => {
                headers.remove("content-type");
                template["form"] = json!(true);
                for (name, value) in fields {
                    if sensitive(&name) {
                        notes.push(format!(
                            "O valor de {name} parece uma credencial e não entrou na chamada."
                        ));
                        params.push(param(&name, Place::Field));
                    } else {
                        params.push(given(&name, &value, Place::Field));
                    }
                }
            }
        }
        let mut seen = std::collections::HashSet::new();
        params.retain(|param| seen.insert(param.name.clone()));
        if !headers.is_empty() {
            template["headers"] = Value::Object(headers);
        }
        Call {
            reads: matches!(self.method.as_str(), "GET" | "HEAD" | "OPTIONS"),
            name: if self.name.is_empty() {
                name_from(&format!(
                    "{} {}",
                    self.method.to_ascii_lowercase(),
                    self.path
                ))
            } else {
                name_from(&self.name)
            },
            title: self.title,
            group: self.group,
            description: self.description,
            params,
            template,
        }
    }
}

/// The kind of sign-in a header or parameter shows, and its value.
fn credential(name: &str, value: &str, place: &str) -> (Value, Option<String>) {
    use base64::{engine::general_purpose::STANDARD, Engine};
    // `{{token}}` is Postman's own variable, not a value.
    let secret = |text: &str| (!text.is_empty() && !text.contains('{')).then(|| text.to_owned());
    if name.eq_ignore_ascii_case("authorization") {
        if let Some(rest) = value.strip_prefix("Bearer ") {
            return (json!({"type": "bearer"}), secret(rest.trim()));
        }
        if let Some(rest) = value.strip_prefix("Basic ") {
            let pair = STANDARD
                .decode(rest.trim())
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .unwrap_or_default();
            let (user, password) = pair.split_once(':').unwrap_or((&pair, ""));
            return (json!({"type": "basic", "username": user}), secret(password));
        }
        if let Some((prefix, rest)) = value.split_once(' ') {
            return (
                json!({"type": "api_key", "name": name, "in": place, "prefix": prefix}),
                secret(rest.trim()),
            );
        }
    }
    (
        json!({"type": "api_key", "name": name, "in": place}),
        secret(value),
    )
}

/// `{{name}}` → `{name}`.
fn single(text: &str) -> String {
    text.replace("{{", "{").replace("}}", "}")
}

/// Splits an address in server, path and query.
pub(crate) fn split(url: &str) -> (Option<String>, String, Vec<(String, String)>) {
    let url = url.split('#').next().unwrap_or("");
    let (url, query) = url.split_once('?').unwrap_or((url, ""));
    let (server, path) = match url.find("://") {
        Some(at) => match url[at + 3..].find('/') {
            Some(slash) => (Some(&url[..at + 3 + slash]), &url[at + 3 + slash..]),
            None => (Some(url), "/"),
        },
        None => (None, url),
    };
    let decode = |text: &str| {
        percent_encoding::percent_decode_str(&text.replace('+', " "))
            .decode_utf8_lossy()
            .into_owned()
    };
    let query = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .map(|(name, value)| (decode(name), decode(value)))
        .collect();
    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    (server.map(str::to_owned), path, query)
}

// --- Postman ---------------------------------------------------------------------------------

pub(crate) fn is_collection(document: &Value) -> bool {
    let inner = &document["collection"];
    let document = if inner.is_object() { inner } else { document };
    document["item"].is_array() && document["info"].is_object()
}

pub(crate) fn read(document: &Value, notes: &mut Vec<String>) -> Found {
    let inner = &document["collection"];
    let document = if inner.is_object() { inner } else { document };
    let mut found = Found {
        title: cut(document["info"]["name"].as_str().unwrap_or(""), 100),
        auth: postman_auth(&document["auth"]),
        ..Default::default()
    };
    let variables: Vec<(String, String)> = document["variable"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| Some((item["key"].as_str()?.into(), item["value"].as_str()?.into())))
        .collect();
    let mut stack: Vec<(&Value, String)> = document["item"]
        .as_array()
        .into_iter()
        .flatten()
        .rev()
        .map(|item| (item, String::new()))
        .collect();
    while let Some((item, group)) = stack.pop() {
        let name = item["name"].as_str().unwrap_or("");
        if let Some(items) = item["item"].as_array() {
            let group = if group.is_empty() {
                name.to_owned()
            } else {
                format!("{group} / {name}")
            };
            stack.extend(items.iter().rev().map(|item| (item, group.clone())));
        } else if item["request"].is_object() {
            if let Some(request) = postman_request(item, group, &variables, &mut found, notes) {
                let call = request.call(&mut found, notes);
                found.calls.push(call);
            }
        }
    }
    found
}

fn postman_auth(auth: &Value) -> Option<Value> {
    let value = |kind: &str, key: &str| -> String {
        // An array of pairs in v2.1, an object in v2.0.
        auth[kind]
            .as_array()
            .and_then(|items| items.iter().find(|item| item["key"] == json!(key)))
            .map_or(&auth[kind][key], |item| &item["value"])
            .as_str()
            .filter(|text| !text.contains('{'))
            .unwrap_or("")
            .to_owned()
    };
    Some(match auth["type"].as_str()? {
        "bearer" => json!({"type": "bearer"}),
        "basic" => json!({"type": "basic", "username": value("basic", "username")}),
        "apikey" => json!({
            "type": "api_key",
            "name": value("apikey", "key"),
            "in": if value("apikey", "in") == "query" { "query" } else { "header" },
        }),
        "oauth2" => json!({
            "type": "oauth2",
            "token_url": value("oauth2", "accessTokenUrl"),
            "client_id": value("oauth2", "clientId"),
        }),
        "awsv4" => json!({
            "type": "aws",
            "access_key_id": value("awsv4", "accessKey"),
            "region": value("awsv4", "region"),
            "service": value("awsv4", "service"),
        }),
        _ => return None,
    })
}

fn postman_request(
    item: &Value,
    group: String,
    variables: &[(String, String)],
    found: &mut Found,
    notes: &mut Vec<String>,
) -> Option<Request> {
    let request = &item["request"];
    let raw = request["url"]
        .as_str()
        .or_else(|| request["url"]["raw"].as_str())?;
    // Only the server's variables are filled in; the others become parameters.
    let mut url = raw.to_owned();
    if let Some(rest) = raw.strip_prefix("{{") {
        let (name, rest) = rest.split_once("}}")?;
        let known = variables.iter().find(|(key, _)| key == name);
        url = match known {
            Some((_, value)) => format!("{}{rest}", value.trim_end_matches('/')),
            None => rest.to_owned(),
        };
    }
    let (server, path, query) = split(&url);
    if found.server.is_none() {
        found.server = server.filter(|server| !server.contains('{'));
    }
    // `/orders/:id` is Postman's way of writing a parameter.
    let path = single(&path)
        .split('/')
        .map(|part| match part.strip_prefix(':') {
            Some(name) if !name.is_empty() => format!("{{{name}}}"),
            _ => part.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("/");
    let pairs = |list: &Value| -> Vec<(String, String)> {
        list.as_array()
            .into_iter()
            .flatten()
            .filter(|pair| pair["disabled"] != json!(true))
            .filter_map(|pair| {
                Some((
                    pair["key"].as_str()?.to_owned(),
                    single(pair["value"].as_str().unwrap_or("")),
                ))
            })
            .collect()
    };
    let body = match request["body"]["mode"].as_str() {
        Some("raw") => {
            let raw = request["body"]["raw"].as_str().unwrap_or("");
            match serde_json::from_str::<Value>(raw) {
                Ok(value) if value.is_object() || value.is_array() => Body::Json(value),
                _ if raw.trim_start().starts_with(['{', '[']) => Body::Json(json!({})),
                _ if raw.trim().is_empty() => Body::None,
                _ => Body::Text(raw.to_owned()),
            }
        }
        Some("urlencoded") => Body::Form(pairs(&request["body"]["urlencoded"])),
        Some("graphql") => Body::Json(json!({"query": request["body"]["graphql"]["query"]})),
        Some("formdata" | "file") => {
            notes.push(format!(
                "{} envia arquivos ou formulário multipart e ficou de fora.",
                item["name"].as_str().unwrap_or("Uma chamada")
            ));
            return None;
        }
        _ => Body::None,
    };
    let about = &request["description"];
    let about = about
        .as_str()
        .or_else(|| about["content"].as_str())
        .unwrap_or("");
    let name = item["name"].as_str().unwrap_or("");
    Some(Request {
        name: name.to_owned(),
        title: cut(name, 120),
        group: cut(&group, 80),
        description: cut(about, 600),
        method: request["method"]
            .as_str()
            .unwrap_or("GET")
            .to_ascii_uppercase(),
        path,
        query: query
            .into_iter()
            .map(|(name, value)| (name, single(&value)))
            .collect(),
        headers: pairs(&request["header"]),
        body,
    })
}

// --- cURL and lines by hand --------------------------------------------------------------------

/// Splits a command the way a shell does: quotes, escapes and lines joined with `\`.
fn words(text: &str) -> Vec<Vec<String>> {
    let (mut commands, mut words) = (Vec::new(), Vec::new());
    let mut word: Option<String> = None;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                let ansi = word.as_deref().is_some_and(|word| word.ends_with('$'));
                let into = word.get_or_insert_with(String::new);
                if ansi {
                    into.pop();
                }
                while let Some(c) = chars.next().filter(|c| *c != '\'') {
                    match (ansi && c == '\\').then(|| chars.next()).flatten() {
                        Some('n') => into.push('\n'),
                        Some('t') => into.push('\t'),
                        Some(other) => into.push(other),
                        None => into.push(c),
                    }
                }
            }
            '"' => {
                let into = word.get_or_insert_with(String::new);
                while let Some(c) = chars.next().filter(|c| *c != '"') {
                    match (c, chars.peek()) {
                        ('\\', Some('"' | '\\' | '$' | '`')) => {
                            into.extend(chars.next());
                        }
                        ('\\', Some('\n')) => {
                            chars.next();
                        }
                        _ => into.push(c),
                    }
                }
            }
            // A line that goes on; `^` is what Windows' own terminal uses.
            '\\' | '^' if matches!(chars.peek(), Some('\n' | '\r')) => {
                while chars.next_if(|c| matches!(c, '\n' | '\r')).is_some() {}
                words.extend(word.take());
            }
            '\\' => word.get_or_insert_with(String::new).extend(chars.next()),
            '\n' | ';' => {
                words.extend(word.take());
                if !words.is_empty() {
                    commands.push(std::mem::take(&mut words));
                }
            }
            c if c.is_whitespace() => words.extend(word.take()),
            c => word.get_or_insert_with(String::new).push(c),
        }
    }
    words.extend(word);
    if !words.is_empty() {
        commands.push(words);
    }
    commands
}

pub(crate) fn is_curl(text: &str) -> bool {
    text.lines().any(|line| {
        line.trim_start()
            .trim_start_matches("$ ")
            .starts_with("curl ")
    })
}

pub(crate) fn curl(text: &str, notes: &mut Vec<String>) -> Result<Found, String> {
    let mut found = Found::default();
    for command in words(text) {
        let start = usize::from(command.first().is_some_and(|word| word == "$"));
        if command.get(start).is_none_or(|word| word != "curl") {
            continue;
        }
        if let Some(request) = curl_request(&command[start + 1..], &mut found, notes) {
            let call = request.call(&mut found, notes);
            found.calls.push(call);
        }
    }
    if found.calls.is_empty() {
        return Err("Não achei uma chamada neste cURL. Confira se o endereço está nele.".into());
    }
    Ok(found)
}

fn curl_request(words: &[String], found: &mut Found, notes: &mut Vec<String>) -> Option<Request> {
    let (mut method, mut url) = (None, None);
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut data: Vec<String> = Vec::new();
    let (mut json_body, mut to_query) = (false, false);
    let mut at = 0;
    while at < words.len() {
        let word = words[at].as_str();
        at += 1;
        // `--header=x`, `-XPOST` and `-H x` are all the same.
        let (flag, joined) = match word {
            word if word.starts_with("--") => match word.split_once('=') {
                Some((flag, value)) => (flag, Some(value.to_owned())),
                None => (word, None),
            },
            word if word.starts_with('-')
                && word.len() > 2
                && b"XHdubFoAem".contains(&word.as_bytes()[1]) =>
            {
                (&word[..2], Some(word[2..].to_owned()))
            }
            word => (word, None),
        };
        let mut value = || {
            joined.clone().or_else(|| {
                at += 1;
                words.get(at - 1).cloned()
            })
        };
        match flag {
            "-X" | "--request" => method = value(),
            "--url" => url = value(),
            "-H" | "--header" => {
                if let Some(line) = value() {
                    if let Some((name, value)) = line.split_once(':') {
                        headers.push((name.trim().to_owned(), value.trim().to_owned()));
                    }
                }
            }
            "-d" | "--data" | "--data-raw" | "--data-binary" | "--data-ascii" => {
                data.extend(value());
            }
            "--data-urlencode" => data.extend(value()),
            "--json" => {
                json_body = true;
                data.extend(value());
            }
            "-G" | "--get" => to_query = true,
            "-I" | "--head" => method = Some("HEAD".into()),
            "-u" | "--user" => {
                let pair = value().unwrap_or_default();
                let (user, password) = pair.split_once(':').unwrap_or((&pair, ""));
                found.auth = Some(json!({"type": "basic", "username": user}));
                found.secret = (!password.is_empty()).then(|| password.to_owned());
            }
            "-F" | "--form" => {
                notes.push("Uma chamada com -F (multipart) ficou de fora.".into());
                return None;
            }
            // The ones that take a value Heimdall does not use.
            "-A" | "--user-agent" | "-o" | "--output" | "-e" | "--referer" | "-m"
            | "--max-time" | "--connect-timeout" | "-b" | "--cookie" | "--retry" | "-x"
            | "--proxy" | "-c" | "--cookie-jar" | "--cacert" | "--cert" | "--key" | "-w"
            | "--write-out" => {
                value();
            }
            flag if flag.starts_with('-') => {}
            address => url = Some(address.to_owned()),
        }
    }
    let mut url = url?;
    if !url.contains("://") && !url.starts_with('/') {
        url = format!("https://{url}");
    }
    let (server, path, mut query) = split(&single(&url));
    if found.server.is_none() {
        found.server = server;
    }
    let text = data.join("&");
    if to_query {
        query.extend(split(&format!("/?{text}")).2);
        data.clear();
    }
    let content = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
        .map(|(_, value)| value.to_ascii_lowercase());
    let parsed = serde_json::from_str::<Value>(&text)
        .ok()
        .filter(|value| value.is_object() || value.is_array());
    let body = if data.is_empty() {
        Body::None
    } else if let Some(value) =
        parsed.filter(|_| json_body || content.as_deref().is_none_or(|kind| kind.contains("json")))
    {
        Body::Json(value)
    } else if content
        .as_deref()
        .is_none_or(|kind| kind.contains("urlencoded"))
    {
        Body::Form(split(&format!("/?{text}")).2)
    } else {
        Body::Text(text)
    };
    let method = method
        .unwrap_or_else(|| if data.is_empty() { "GET" } else { "POST" }.into())
        .to_ascii_uppercase();
    Some(Request {
        name: String::new(),
        title: String::new(),
        group: String::new(),
        description: String::new(),
        method,
        path,
        query,
        headers,
        body,
    })
}

const METHODS: &[&str] = &["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"];

/// `GET /orders/{id}?status={status} # Reads one order`, one call per line.
pub(crate) fn by_hand(text: &str) -> Result<Found, String> {
    let mut found = Found::default();
    let mut notes = Vec::new();
    for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let (line, title) = match line.split_once(" #") {
            Some((line, title)) => (line.trim(), title.trim()),
            None => (line, ""),
        };
        let bad = || {
            format!(
                "Não entendi esta linha: {}. Escreva como GET /pedidos/{{id}}?status={{status}}.",
                cut(line, 120)
            )
        };
        let (method, address) = line.split_once(char::is_whitespace).ok_or_else(bad)?;
        let method = method.to_ascii_uppercase();
        let address = address.trim();
        if !METHODS.contains(&method.as_str())
            || !(address.starts_with('/') || address.contains("://"))
            || address.contains(char::is_whitespace)
        {
            return Err(bad());
        }
        let (server, path, query) = split(address);
        if found.server.is_none() {
            found.server = server;
        }
        let body = matches!(method.as_str(), "POST" | "PUT" | "PATCH");
        let mut call = Request {
            name: String::new(),
            title: cut(title, 120),
            group: String::new(),
            description: String::new(),
            method,
            path,
            query,
            headers: Vec::new(),
            body: Body::None,
        }
        .call(&mut found, &mut notes);
        if body {
            let mut param = param("body", Place::Body);
            param.schema = json!({"type": "object"});
            call.params.push(param);
        }
        found.calls.push(call);
    }
    if found.calls.is_empty() {
        return Err("Escreva ao menos uma chamada, como GET /pedidos/{id}.".into());
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::catalog::resolve;

    #[test]
    fn a_collection_becomes_calls_without_its_secrets() {
        let document = json!({"info": {"name": "Shop"}, "variable": [{"key": "base", "value": "https://shop.test/v1/"}],
            "auth": {"type": "apikey", "apikey": [{"key": "key", "value": "X-Shop"}, {"key": "value", "value": "super-secret"}]},
            "item": [{"name": "Orders", "item": [{"name": "Get order", "request": {"method": "GET", "url": {"raw": "{{base}}/orders/:id?expand={{what}}&page=2"},
                "header": [{"key": "Authorization", "value": "Bearer super-secret"}, {"key": "Accept", "value": "a/b"}]}},
                {"name": "Pay", "request": {"method": "POST", "url": "{{base}}/pay", "body": {"mode": "raw", "raw": "{\"value\": 1.5}"}}}]}]});
        assert!(is_collection(&document));
        let found = read(&document, &mut Vec::new());
        assert_eq!(found.server.as_deref(), Some("https://shop.test"));
        assert_eq!(found.auth.as_ref().unwrap()["name"], "X-Shop");
        let call = &found.calls[0];
        assert_eq!(
            (call.name.as_str(), call.group.as_str()),
            ("Get_order", "Orders")
        );
        assert_eq!(
            resolve(
                "http",
                call,
                json!({"id": 1, "what": 1}).as_object().unwrap()
            )
            .unwrap_err(),
            "'what' is not a parameter of Get_order. Parameters: id, expand, page."
        );
        assert_eq!(
            resolve(
                "http",
                call,
                json!({"id": 1, "expand": "x"}).as_object().unwrap()
            )
            .unwrap(),
            json!({"method": "GET", "path": "/v1/orders/1?expand=x&page=2", "headers": {"accept": "a/b"}})
        );
        assert_eq!(
            found.calls[1].params[0].schema["properties"]["value"]["type"],
            "number"
        );
        assert!(!format!("{:?}{:?}", found.calls, found.auth).contains("super-secret"));
    }

    #[test]
    fn curl_becomes_a_call_and_its_key_goes_only_to_the_form() {
        let text = "curl -X POST 'https://api.test/v2/orders?dry=true' \\\n  -H 'X-Api-Key: super-secret' -H \"Content-Type: application/json\" \\\n  --data-raw '{\"id\": 1, \"note\": \"it'\\''s\"}'\n";
        assert!(is_curl(text));
        let found = curl(text, &mut Vec::new()).unwrap();
        assert_eq!(found.server.as_deref(), Some("https://api.test"));
        assert_eq!(found.secret.as_deref(), Some("super-secret"));
        assert_eq!(found.auth.unwrap()["name"], "X-Api-Key");
        let call = &found.calls[0];
        assert_eq!(
            call.template,
            json!({"method": "POST", "path": "/v2/orders"})
        );
        assert_eq!(call.params[1].schema["example"]["note"], "it's");
        assert!(!format!("{call:?}").contains("super-secret"));
        let form = curl(
            "curl -u ana:pw https://a.test/t -d a=1 -d b=x%20y",
            &mut Vec::new(),
        )
        .unwrap();
        assert_eq!(form.auth.unwrap()["username"], "ana");
        let sent = resolve("http", &form.calls[0], &Map::new()).unwrap();
        assert_eq!(sent["body"], "a=1&b=x%20y");
    }

    #[test]
    fn lines_by_hand_become_calls() {
        let found =
            by_hand("GET /orders/{id}?status={status}&limit=10 # Reads one\npost /orders").unwrap();
        assert_eq!(found.calls[0].title, "Reads one");
        assert!(found.calls[0].params[1].required);
        assert_eq!(found.calls[1].params[0].name, "body");
        assert!(
            by_hand("GET orders").is_err() && by_hand("FETCH /x").is_err() && by_hand("").is_err()
        );
    }
}
