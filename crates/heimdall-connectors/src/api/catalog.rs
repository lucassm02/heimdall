//! A call read from an API's documentation: its parameters, and the template that turns them
//! into the command Heimdall sends. What gets approved and run is always the finished command.
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Place {
    Path,
    Query,
    Header,
    /// The whole request body.
    Body,
    /// One field of the form, of the SOAP body, of the gRPC message or of the GraphQL variables.
    Field,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Param {
    pub name: String,
    #[serde(rename = "in")]
    pub place: Place,
    #[serde(default)]
    pub required: bool,
    /// A short JSON schema, for the agent to read.
    #[serde(default)]
    pub schema: Value,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Sent when the agent leaves the parameter out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub name: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub description: String,
    /// Whether the documentation says it only reads.
    #[serde(default)]
    pub reads: bool,
    #[serde(default)]
    pub params: Vec<Param>,
    /// http: `{method, path, headers?, form?}`; graphql: `{query, field}`; grpc: `{method}`;
    /// soap: `{action, version, element, namespace, fields}`.
    pub template: Value,
}

pub const MAX_CALLS: usize = 2_000;
/// One call, as JSON. Longer schemas are cut before they get here.
pub const MAX_CALL_BYTES: usize = 64 * 1024;

/// What RFC 3986 calls unreserved; everything else in a value is percent-encoded.
const VALUE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

fn encode(text: &str) -> String {
    utf8_percent_encode(text, VALUE).to_string()
}

pub fn valid_name(name: &str) -> bool {
    (1..=100).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

/// `Get /orders/{id}` → `get_orders_id`.
pub fn name_from(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '.' {
            out.push(c);
        } else if !out.is_empty() && !out.ends_with('_') {
            out.push('_');
        }
        if out.len() >= 90 {
            break;
        }
    }
    let out = out.trim_matches(['_', '.', '-']).to_owned();
    if out.is_empty() {
        "call".into()
    } else {
        out
    }
}

/// Gives repeated names a number, and drops what does not fit.
pub fn finish(mut calls: Vec<Call>, notes: &mut Vec<String>) -> Vec<Call> {
    let mut seen = std::collections::HashSet::new();
    calls.retain(|call| {
        serde_json::to_vec(call).is_ok_and(|bytes| bytes.len() <= MAX_CALL_BYTES) || {
            notes.push(format!(
                "A chamada {} é grande demais e ficou de fora.",
                call.name
            ));
            false
        }
    });
    if calls.len() > MAX_CALLS {
        notes.push(format!(
            "A documentação tem {} chamadas; entraram as primeiras {MAX_CALLS}.",
            calls.len()
        ));
        calls.truncate(MAX_CALLS);
    }
    for call in &mut calls {
        let base = call.name.clone();
        let mut number = 2;
        while !seen.insert(call.name.clone()) {
            call.name = format!("{base}_{number}");
            number += 1;
        }
    }
    calls
}

pub fn cut(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max - 1).collect();
    out.push('…');
    out
}

/// The placeholders of `/orders/{id}`, in order.
pub fn placeholders(path: &str) -> Vec<String> {
    path.split('{')
        .skip(1)
        .filter_map(|rest| rest.split_once('}').map(|(name, _)| name.to_owned()))
        .filter(|name| !name.is_empty())
        .collect()
}

fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(flag) => Some(flag.to_string()),
        _ => None,
    }
}

/// Messages here go to the agent, which fixes the call and tries again.
fn text_of(param: &Param, value: &Value) -> Result<String, String> {
    if value.get("$var").is_some() {
        return Err(format!(
            "'{}' cannot take a variable: a variable only replaces a whole header or a whole value of a JSON body.",
            param.name
        ));
    }
    scalar(value).ok_or_else(|| format!("'{}' must be a text, a number or true/false.", param.name))
}

fn matches_schema(param: &Param, value: &Value) -> Result<(), String> {
    if value.get("$var").is_some() {
        return Ok(());
    }
    if let Some(allowed) = param.schema["enum"].as_array() {
        let given = scalar(value);
        let many = value.is_array();
        if !many
            && !allowed
                .iter()
                .any(|item| item == value || scalar(item) == given)
        {
            return Err(format!(
                "'{}' must be one of: {}.",
                param.name,
                allowed
                    .iter()
                    .filter_map(scalar)
                    .take(30)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    let good = match param.schema["type"].as_str() {
        // A number in quotes is still a number in a URL or an XML element.
        Some("integer") => {
            value.is_i64()
                || value.is_u64()
                || value
                    .as_str()
                    .is_some_and(|text| text.parse::<i128>().is_ok())
        }
        Some("number") => {
            value.is_number()
                || value
                    .as_str()
                    .is_some_and(|text| text.parse::<f64>().is_ok())
        }
        Some("boolean") => value.is_boolean() || matches!(value.as_str(), Some("true" | "false")),
        Some("object") if param.place != Place::Query => value.is_object(),
        _ => true,
    };
    if good {
        Ok(())
    } else {
        Err(format!(
            "'{}' must be of type {}.",
            param.name,
            param.schema["type"].as_str().unwrap_or("text")
        ))
    }
}

/// The finished command of a call.
pub fn resolve(kind: &str, call: &Call, given: &Map<String, Value>) -> Result<Value, String> {
    if let Some(unknown) = given
        .keys()
        .find(|name| !call.params.iter().any(|param| param.name == **name))
    {
        let known: Vec<_> = call.params.iter().map(|p| p.name.as_str()).collect();
        return Err(format!(
            "'{unknown}' is not a parameter of {}. Parameters: {}.",
            call.name,
            if known.is_empty() {
                "none".into()
            } else {
                known.join(", ")
            }
        ));
    }
    let mut values: Vec<(&Param, &Value)> = Vec::new();
    for param in &call.params {
        match given
            .get(&param.name)
            .filter(|value| !value.is_null())
            .or(param.value.as_ref())
        {
            Some(value) => {
                matches_schema(param, value)?;
                values.push((param, value));
            }
            None if param.required => {
                return Err(format!("'{}' is required by {}.", param.name, call.name))
            }
            None => {}
        }
    }
    let fields = || {
        values
            .iter()
            .filter(|(param, _)| param.place == Place::Field)
            .map(|(param, value)| (param.name.clone(), (*value).clone()))
            .collect::<Map<_, _>>()
    };
    let template = &call.template;
    match kind {
        "http" => http(call, &values),
        "graphql" => Ok(json!({"query": template["query"], "variables": fields()})),
        "grpc" => Ok(json!({"method": template["method"], "message": fields()})),
        "soap" => {
            let version = template["version"].as_str().unwrap_or("1.1");
            let mut command = json!({
                "envelope": super::wsdl::envelope(template, &fields())?,
                "version": version,
                "response": "json",
            });
            // Quoted, as SOAP 1.1 asks; an empty action is `""`.
            command["action"] = json!(format!("\"{}\"", template["action"].as_str().unwrap_or("")));
            Ok(command)
        }
        _ => Err("This kind of connection has no calls.".into()),
    }
}

fn http(call: &Call, values: &[(&Param, &Value)]) -> Result<Value, String> {
    let template = &call.template;
    let mut path = template["path"].as_str().unwrap_or("/").to_owned();
    let mut query: Vec<String> = Vec::new();
    let mut headers = template["headers"].as_object().cloned().unwrap_or_default();
    let mut form: Vec<String> = Vec::new();
    let mut body = None;
    for (param, value) in values {
        match param.place {
            Place::Path => {
                let text = text_of(param, value)?;
                // An empty or a dot segment would call another address.
                if matches!(text.as_str(), "" | "." | "..") {
                    return Err(format!("'{}' cannot be empty, '.' or '..'.", param.name));
                }
                path = path.replace(&format!("{{{}}}", param.name), &encode(&text));
            }
            Place::Query | Place::Field => {
                let into = if param.place == Place::Query {
                    &mut query
                } else {
                    &mut form
                };
                let name = encode(&param.name);
                match value {
                    Value::Array(items) => {
                        for item in items {
                            into.push(format!("{name}={}", encode(&text_of(param, item)?)));
                        }
                    }
                    Value::Object(map) if !map.contains_key("$var") => {
                        for (key, item) in map {
                            into.push(format!(
                                "{name}{}={}",
                                encode(&format!("[{key}]")),
                                encode(&text_of(param, item)?)
                            ));
                        }
                    }
                    value => into.push(format!("{name}={}", encode(&text_of(param, value)?))),
                }
            }
            Place::Header => {
                if value.get("$var").is_none() {
                    let text = text_of(param, value)?;
                    if text.chars().any(char::is_control) {
                        return Err(format!("'{}' cannot have line breaks.", param.name));
                    }
                }
                headers.insert(param.name.to_ascii_lowercase(), (*value).clone());
            }
            Place::Body => body = Some((*value).clone()),
        }
    }
    if let Some(missing) = placeholders(&path).first() {
        return Err(format!("'{missing}' is required by {}.", call.name));
    }
    if !query.is_empty() {
        path = format!(
            "{path}{}{}",
            if path.contains('?') { '&' } else { '?' },
            query.join("&")
        );
    }
    if template["form"] == json!(true) {
        headers.insert(
            "content-type".into(),
            json!("application/x-www-form-urlencoded"),
        );
        body = Some(json!(form.join("&")));
    }
    let mut command = json!({"method": template["method"], "path": path});
    if let Some(body) = body {
        command["body"] = body;
    }
    if !headers.is_empty() {
        command["headers"] = Value::Object(headers);
    }
    Ok(command)
}

/// Whether a command written by hand reaches the same place as this call, whatever its
/// parameters. Used to keep a blocked call blocked; doubt counts as yes.
pub fn covers(kind: &str, call: &Call, command: &Value) -> bool {
    let template = &call.template;
    let text = |value: &Value| value.as_str().unwrap_or("").to_owned();
    match kind {
        "http" => {
            let method = text(&command["method"]);
            let method = if method.is_empty() { "GET" } else { &method };
            if !method.eq_ignore_ascii_case(&text(&template["method"])) {
                return false;
            }
            let segments = |path: &str| -> Vec<String> {
                path.split(['?', '#'])
                    .next()
                    .unwrap_or("")
                    .split('/')
                    // `;x=1` after a name is ignored by many servers.
                    .map(|part| part.split(';').next().unwrap_or(""))
                    .filter(|part| !matches!(*part, "" | "."))
                    .map(str::to_owned)
                    .collect()
            };
            let (asked, own) = (
                segments(&text(&command["path"])),
                segments(&text(&template["path"])),
            );
            asked.len() == own.len()
                && asked.iter().zip(&own).all(|(asked, own)| {
                    own.contains('{')
                        || percent_encoding::percent_decode_str(asked)
                            .decode_utf8_lossy()
                            .eq_ignore_ascii_case(own)
                })
        }
        "grpc" => text(&command["method"]) == text(&template["method"]),
        "graphql" => has_word(&text(&command["query"]), &text(&template["field"])),
        "soap" => {
            let action = text(&template["action"]);
            has_word(&text(&command["envelope"]), &text(&template["element"]))
                || (!action.is_empty() && text(&command["action"]).trim_matches('"') == action)
        }
        _ => false,
    }
}

/// `word` as a whole name inside `text`.
pub(crate) fn has_word(text: &str, word: &str) -> bool {
    let part = |c: char| c.is_alphanumeric() || c == '_';
    !word.is_empty()
        && text.match_indices(word).any(|(at, _)| {
            !text[..at].chars().next_back().is_some_and(part)
                && !text[at + word.len()..].chars().next().is_some_and(part)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(template: Value, params: Value) -> Call {
        Call {
            name: "x".into(),
            title: String::new(),
            group: String::new(),
            description: String::new(),
            reads: true,
            params: serde_json::from_value(params).unwrap(),
            template,
        }
    }

    #[test]
    fn a_value_never_changes_which_address_is_called() {
        let get = call(
            json!({"method": "GET", "path": "/orders/{id}"}),
            json!([
                {"name": "id", "in": "path", "required": true},
                {"name": "q", "in": "query"},
                {"name": "tag", "in": "query"},
                {"name": "limit", "in": "query", "schema": {"type": "integer"}, "value": 10},
            ]),
        );
        let run = |params: Value| resolve("http", &get, params.as_object().unwrap());
        assert_eq!(
            run(json!({"id": "a/../b?x=1#y", "q": "João & co", "tag": ["a", 2]})).unwrap()["path"],
            "/orders/a%2F..%2Fb%3Fx%3D1%23y?q=Jo%C3%A3o%20%26%20co&tag=a&tag=2&limit=10"
        );
        for bad in [
            json!({}),
            json!({"id": ".."}),
            json!({"id": ""}),
            json!({"id": {"$var": "X"}}),
            json!({"id": 1, "limit": "many"}),
            json!({"id": 1, "other": 1}),
        ] {
            assert!(run(bad.clone()).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_blocked_call_is_recognized_in_a_command_written_by_hand() {
        let delete = call(
            json!({"method": "DELETE", "path": "/orders/{id}"}),
            json!([]),
        );
        for path in [
            "/orders/7",
            "/orders/7?x=1",
            "/Orders/7",
            "//orders//7",
            "/%6frders/7",
            "/orders;a=1/7",
            "/./orders/7/",
        ] {
            assert!(
                covers("http", &delete, &json!({"method": "delete", "path": path})),
                "{path}"
            );
        }
        assert!(!covers(
            "http",
            &delete,
            &json!({"method": "GET", "path": "/orders/7"})
        ));
        assert!(!covers(
            "http",
            &delete,
            &json!({"method": "DELETE", "path": "/orders/7/items"})
        ));
        let mutation = call(json!({"query": "", "field": "deleteOrder"}), json!([]));
        assert!(covers(
            "graphql",
            &mutation,
            &json!({"query": "mutation{x:deleteOrder(id:1){id}}"})
        ));
        assert!(!covers(
            "graphql",
            &mutation,
            &json!({"query": "{deleteOrders{id}}"})
        ));
    }
}
