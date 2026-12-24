//! Calls from an OpenAPI 3 or Swagger 2 document, in JSON or YAML.
use super::catalog::{cut, name_from, placeholders, Call, Param, Place};
use serde_json::{json, Map, Value};

const METHODS: &[&str] = &["get", "post", "put", "patch", "delete", "head", "options"];
/// Room for the schema of one body, in JSON.
const MAX_SCHEMA: usize = 10_000;

pub(crate) struct Api {
    pub title: String,
    pub calls: Vec<Call>,
    /// As written in the document: it may be relative to the document's own address.
    pub server: Option<String>,
    pub auth: Option<Value>,
}

/// Reads JSON or YAML, whichever it is.
pub(crate) fn parse(text: &str) -> Option<Value> {
    let text = text.trim_start_matches('\u{feff}');
    serde_json::from_str(text)
        .ok()
        .or_else(|| serde_yaml_ng::from_str(text).ok())
}

pub(crate) fn is_openapi(document: &Value) -> bool {
    document["paths"].is_object()
        && (document["openapi"].is_string()
            || !document["swagger"].is_null()
            || document["info"].is_object())
}

struct Reader<'a> {
    root: &'a Value,
}

impl<'a> Reader<'a> {
    /// Follows `$ref` inside the document.
    fn deref(&self, mut value: &'a Value) -> &'a Value {
        for _ in 0..10 {
            let Some(target) = value["$ref"].as_str() else {
                return value;
            };
            match target.strip_prefix('#').and_then(|path| {
                self.root
                    .pointer(&percent_encoding::percent_decode_str(path).decode_utf8_lossy())
            }) {
                Some(found) => value = found,
                None => return value,
            }
        }
        value
    }

    /// The part of a schema an agent needs to fill a value, `depth` levels of it.
    fn schema(&self, value: &'a Value, depth: usize) -> Value {
        let value = self.deref(value);
        let mut out = Map::new();
        for key in [
            "type",
            "format",
            "enum",
            "default",
            "example",
            "minimum",
            "maximum",
            "maxLength",
            "pattern",
        ] {
            let found = &value[key];
            let small = serde_json::to_string(found).is_ok_and(|text| text.len() <= 2_000);
            if !found.is_null() && small {
                out.insert(key.into(), found.clone());
            }
        }
        // OpenAPI 3.1: ["string", "null"].
        if let Some(kinds) = value["type"].as_array() {
            if let Some(kind) = kinds.iter().find(|kind| **kind != json!("null")) {
                out.insert("type".into(), kind.clone());
            }
        }
        if let Some(text) = value["description"]
            .as_str()
            .filter(|text| !text.trim().is_empty())
        {
            out.insert("description".into(), json!(cut(text, 160)));
        }
        if depth == 0 {
            return Value::Object(out);
        }
        let mut properties = Map::new();
        let mut required = Vec::new();
        self.properties(value, depth, &mut properties, &mut required, 0);
        if !properties.is_empty() {
            out.insert("type".into(), json!("object"));
            out.insert("properties".into(), Value::Object(properties));
            required.dedup();
            if !required.is_empty() {
                out.insert("required".into(), json!(required));
            }
        }
        if value["items"].is_object() {
            out.insert("items".into(), self.schema(&value["items"], depth - 1));
        }
        for key in ["oneOf", "anyOf"] {
            if let Some(options) = value[key].as_array() {
                let options: Vec<_> = options
                    .iter()
                    .take(8)
                    .map(|option| self.schema(option, depth - 1))
                    .collect();
                out.insert(key.into(), json!(options));
            }
        }
        Value::Object(out)
    }

    fn properties(
        &self,
        value: &'a Value,
        depth: usize,
        into: &mut Map<String, Value>,
        required: &mut Vec<Value>,
        nested: usize,
    ) {
        for part in value["allOf"].as_array().into_iter().flatten() {
            if nested < 6 {
                self.properties(self.deref(part), depth, into, required, nested + 1);
            }
        }
        for (name, property) in value["properties"].as_object().into_iter().flatten() {
            if self.deref(property)["readOnly"] != json!(true) {
                into.insert(name.clone(), self.schema(property, depth - 1));
            }
        }
        for name in value["required"].as_array().into_iter().flatten() {
            if into.contains_key(name.as_str().unwrap_or("")) {
                required.push(name.clone());
            }
        }
    }

    fn fitted(&self, value: &'a Value) -> Value {
        (0..=5)
            .rev()
            .map(|depth| self.schema(value, depth))
            .find(|schema| schema.to_string().len() <= MAX_SCHEMA)
            .unwrap_or_else(|| json!({"type": "object"}))
    }

    fn param(&self, value: &'a Value, auth: &Option<Value>) -> Option<Param> {
        let value = self.deref(value);
        let name = value["name"].as_str()?.to_owned();
        let place = match value["in"].as_str()? {
            "path" => Place::Path,
            "query" => Place::Query,
            "header" => Place::Header,
            "formData" => Place::Field,
            _ => return None,
        };
        // The standard says these three are ignored; the key is Heimdall's to send.
        let own = matches!(
            name.to_ascii_lowercase().as_str(),
            "accept" | "content-type" | "authorization"
        ) && place == Place::Header;
        let key = auth.as_ref().is_some_and(|auth| {
            auth["name"]
                .as_str()
                .is_some_and(|key| key.eq_ignore_ascii_case(&name))
        });
        if own || key {
            return None;
        }
        Some(Param {
            required: place == Place::Path || value["required"] == json!(true),
            // Swagger 2 writes the type on the parameter itself.
            schema: if value["schema"].is_object() {
                self.schema(&value["schema"], 2)
            } else {
                let mut schema = self.schema(value, 2);
                schema.as_object_mut().map(|map| map.remove("description"));
                schema
            },
            description: cut(value["description"].as_str().unwrap_or(""), 300),
            name,
            place,
            value: None,
        })
    }

    fn auth(&self) -> Option<Value> {
        let schemes = [
            &self.root["components"]["securitySchemes"],
            &self.root["securityDefinitions"],
        ]
        .into_iter()
        .find_map(Value::as_object)?;
        // The one the whole API asks for comes first.
        let global = self.root["security"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
            .flat_map(|item| item.keys())
            .filter_map(|name| schemes.get(name));
        global
            .chain(schemes.values())
            .find_map(|scheme| scheme_auth(self.deref(scheme)))
    }
}

fn scheme_auth(scheme: &Value) -> Option<Value> {
    let text = |key: &str| scheme[key].as_str().unwrap_or("").to_owned();
    match text("type").as_str() {
        "basic" => Some(json!({"type": "basic", "username": ""})),
        "http" => match text("scheme").to_ascii_lowercase().as_str() {
            "basic" => Some(json!({"type": "basic", "username": ""})),
            "bearer" => Some(json!({"type": "bearer"})),
            _ => None,
        },
        "apiKey" if matches!(text("in").as_str(), "header" | "query") => {
            Some(json!({"type": "api_key", "name": text("name"), "in": text("in")}))
        }
        "oauth2" => {
            let flow = &scheme["flows"]["clientCredentials"];
            let url = flow["tokenUrl"].as_str().or_else(|| {
                (scheme["flow"] == json!("application"))
                    .then(|| scheme["tokenUrl"].as_str())
                    .flatten()
            });
            Some(match url {
                Some(url) => json!({"type": "oauth2", "token_url": url, "client_id": ""}),
                // The other flows end in a token somebody pastes.
                None => json!({"type": "bearer"}),
            })
        }
        "openIdConnect" => Some(json!({"type": "bearer"})),
        _ => None,
    }
}

pub(crate) fn read(document: &Value, notes: &mut Vec<String>) -> Api {
    let reader = Reader { root: document };
    let auth = reader.auth();
    let mut calls = Vec::new();
    let mut files = 0;
    for (path, item) in document["paths"].as_object().into_iter().flatten() {
        let item = reader.deref(item);
        for method in METHODS {
            let operation = &item[*method];
            if !operation.is_object() || !path.starts_with('/') {
                continue;
            }
            let mut params: Vec<Param> = Vec::new();
            let mut body = None;
            let mut form = false;
            // The operation's own parameters win over the ones of the path.
            for value in [&operation["parameters"], &item["parameters"]]
                .into_iter()
                .filter_map(Value::as_array)
                .flatten()
            {
                let found = reader.deref(value);
                if found["in"] == json!("body") {
                    body = Some((&found["schema"], found["required"] == json!(true), found));
                } else if let Some(param) = reader.param(value, &auth) {
                    if !params
                        .iter()
                        .any(|old| old.name == param.name && old.place == param.place)
                    {
                        form |= param.place == Place::Field;
                        params.push(param);
                    }
                }
            }
            let mut headers = Map::new();
            let request = reader.deref(&operation["requestBody"]);
            if let Some(content) = request["content"].as_object() {
                let json_type = content.keys().find(|kind| kind.contains("json"));
                let must = request["required"] == json!(true);
                if let Some(kind) = json_type {
                    body = Some((&content[kind]["schema"], must, request));
                    if kind != "application/json" && !kind.contains('*') {
                        headers.insert("content-type".into(), json!(kind));
                    }
                } else if let Some(found) = content.get("application/x-www-form-urlencoded") {
                    form = true;
                    let schema = reader.schema(&found["schema"], 3);
                    for (name, schema) in schema["properties"].as_object().into_iter().flatten() {
                        params.push(Param {
                            required: schema_requires(&found["schema"], &reader, name),
                            name: name.clone(),
                            place: Place::Field,
                            description: String::new(),
                            schema: schema.clone(),
                            value: None,
                        });
                    }
                } else if let Some((kind, found)) = content.iter().next() {
                    if kind.starts_with("multipart/") || kind == "application/octet-stream" {
                        files += 1;
                        continue;
                    }
                    body = Some((&found["schema"], must, request));
                    headers.insert("content-type".into(), json!(kind));
                }
            }
            let consumes = [&operation["consumes"], &document["consumes"]]
                .into_iter()
                .find(|kinds| kinds.is_array());
            if form && consumes.is_some_and(|kinds| kinds == &json!(["multipart/form-data"])) {
                files += 1;
                continue;
            }
            if let Some((schema, required, about)) = body {
                params.push(Param {
                    name: "body".into(),
                    place: Place::Body,
                    required,
                    schema: reader.fitted(schema),
                    description: cut(about["description"].as_str().unwrap_or(""), 300),
                    value: None,
                });
            }
            for name in placeholders(path) {
                if !params
                    .iter()
                    .any(|param| param.name == name && param.place == Place::Path)
                {
                    params.push(Param {
                        name,
                        place: Place::Path,
                        required: true,
                        schema: json!({"type": "string"}),
                        description: String::new(),
                        value: None,
                    });
                }
            }
            same_names(&mut params);
            let mut template = json!({"method": method.to_ascii_uppercase(), "path": path});
            if form {
                template["form"] = json!(true);
            }
            if !headers.is_empty() {
                template["headers"] = Value::Object(headers);
            }
            let summary = operation["summary"].as_str().unwrap_or("");
            let text = operation["description"].as_str().unwrap_or("");
            calls.push(Call {
                name: name_from(
                    operation["operationId"]
                        .as_str()
                        .unwrap_or(&format!("{method} {path}")),
                ),
                title: cut(
                    if summary.is_empty() {
                        text.lines().next().unwrap_or("")
                    } else {
                        summary
                    },
                    120,
                ),
                group: cut(operation["tags"][0].as_str().unwrap_or(""), 80),
                description: cut(text, 600),
                reads: matches!(*method, "get" | "head" | "options"),
                params,
                template,
            });
        }
    }
    if files > 0 {
        notes.push(format!(
            "{files} chamadas enviam arquivos e ficaram de fora."
        ));
    }
    Api {
        title: cut(document["info"]["title"].as_str().unwrap_or(""), 100),
        calls,
        server: server(document),
        auth,
    }
}

/// The agent names a parameter once; when two places use one name, only the first keeps it,
/// path before query before the rest.
fn same_names(params: &mut Vec<Param>) {
    params.sort_by_key(|param| match param.place {
        Place::Path => 0,
        Place::Query => 1,
        Place::Header => 2,
        Place::Body | Place::Field => 3,
    });
    let mut seen = std::collections::HashSet::new();
    params.retain(|param| seen.insert(param.name.clone()));
}

fn schema_requires(schema: &Value, reader: &Reader, name: &str) -> bool {
    reader.root.is_object()
        && reader.deref_owned(schema)["required"]
            .as_array()
            .is_some_and(|names| names.contains(&json!(name)))
}

impl Reader<'_> {
    fn deref_owned(&self, value: &Value) -> Value {
        match value["$ref"]
            .as_str()
            .and_then(|path| path.strip_prefix('#'))
        {
            Some(path) => self.root.pointer(path).cloned().unwrap_or_default(),
            None => value.clone(),
        }
    }
}

fn server(document: &Value) -> Option<String> {
    if let Some(host) = document["host"].as_str() {
        let scheme = document["schemes"]
            .as_array()
            .filter(|all| !all.contains(&json!("https")))
            .and_then(|all| all.first()?.as_str())
            .unwrap_or("https");
        return Some(format!(
            "{scheme}://{host}{}",
            document["basePath"].as_str().unwrap_or("")
        ));
    }
    if let Some(path) = document["basePath"].as_str() {
        return Some(path.to_owned());
    }
    let server = &document["servers"][0];
    let mut url = server["url"].as_str()?.to_owned();
    for (name, variable) in server["variables"].as_object().into_iter().flatten() {
        if let Some(value) = variable["default"].as_str() {
            url = url.replace(&format!("{{{name}}}"), value);
        }
    }
    Some(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_openapi_document_becomes_calls() {
        let yaml = r##"
openapi: 3.0.1
info: {title: Shop}
servers: [{url: "https://{env}.shop.test/v1", variables: {env: {default: api}}}]
security: [{key: []}]
paths:
  /orders/{id}:
    parameters: [{$ref: "#/components/parameters/Id"}]
    get:
      operationId: getOrder
      summary: Reads one order
      tags: [Orders]
      parameters:
        - {name: X-Key, in: header, schema: {type: string}}
        - {name: limit, in: query, schema: {type: integer, maximum: 100}}
  /orders:
    post:
      requestBody:
        required: true
        content: {application/json: {schema: {$ref: "#/components/schemas/Order"}}}
  /files:
    post: {requestBody: {content: {multipart/form-data: {}}}}
components:
  parameters: {Id: {name: id, in: path, required: true, schema: {type: string}}}
  securitySchemes: {other: {type: http, scheme: basic}, key: {type: apiKey, in: header, name: X-Key}}
  schemas:
    Order: {allOf: [{$ref: "#/components/schemas/Base"}, {required: [total], properties: {total: {type: number}}}]}
    Base: {properties: {id: {type: string, readOnly: true}, parent: {$ref: "#/components/schemas/Order"}}}
"##;
        let document = parse(yaml).unwrap();
        assert!(is_openapi(&document));
        let mut notes = Vec::new();
        let api = read(&document, &mut notes);
        assert_eq!(api.server.as_deref(), Some("https://api.shop.test/v1"));
        assert_eq!(
            api.auth,
            Some(json!({"type": "api_key", "name": "X-Key", "in": "header"}))
        );
        assert_eq!((api.calls.len(), notes.len()), (2, 1));
        let find = |name: &str| api.calls.iter().find(|call| call.name == name).unwrap();
        let get = find("getOrder");
        let names: Vec<_> = get.params.iter().map(|param| param.name.as_str()).collect();
        assert_eq!(names, ["id", "limit"]);
        let body = &find("post_orders").params[0];
        assert!(body.required);
        assert_eq!(body.schema["required"], json!(["total"]));
        assert!(body.schema["properties"]["id"].is_null());
        assert_eq!(
            body.schema["properties"]["parent"]["properties"]["total"]["type"],
            "number"
        );
    }

    #[test]
    fn a_swagger_2_document_becomes_calls() {
        let api = read(
            &json!({"swagger": "2.0", "info": {}, "host": "shop.test", "basePath": "/api", "schemes": ["http"],
                "securityDefinitions": {"o": {"type": "oauth2", "flow": "application", "tokenUrl": "https://id.test/t"}},
                "paths": {"/pay": {"post": {"parameters": [{"in": "formData", "name": "value", "type": "number", "required": true}]}}}}),
            &mut Vec::new(),
        );
        assert_eq!(api.server.as_deref(), Some("http://shop.test/api"));
        assert_eq!(api.auth.unwrap()["token_url"], "https://id.test/t");
        assert_eq!(api.calls[0].template["form"], true);
        assert_eq!(api.calls[0].params[0].schema["type"], "number");
    }
}
