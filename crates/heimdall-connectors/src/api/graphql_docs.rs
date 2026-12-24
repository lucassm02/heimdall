//! GraphQL calls from the API's own schema (introspection) or from a query somebody wrote.
use super::catalog::{cut, name_from, Call, Param, Place};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

pub(crate) const INTROSPECTION: &str = "query HeimdallSchema{__schema{queryType{name}mutationType{name}types{kind name description fields(includeDeprecated:false){name description args{name description defaultValue type{...T}}type{...T}}inputFields{name description defaultValue type{...T}}enumValues(includeDeprecated:false){name}}}}fragment T on __Type{kind name ofType{kind name ofType{kind name ofType{kind name ofType{kind name ofType{kind name}}}}}}";

/// Levels of objects a ready-made query reads below the result.
const DEPTH: usize = 1;
/// Nesting of a query, counting the levels of a page.
const MAX_STEPS: usize = 6;
const MAX_FIELDS: usize = 60;

struct Schema<'a> {
    types: HashMap<&'a str, &'a Value>,
}

/// `[ID!]!`, the way a query declares it.
fn type_text(kind: &Value) -> String {
    match kind["kind"].as_str() {
        Some("NON_NULL") => format!("{}!", type_text(&kind["ofType"])),
        Some("LIST") => format!("[{}]", type_text(&kind["ofType"])),
        _ => kind["name"].as_str().unwrap_or("String").to_owned(),
    }
}

fn named(kind: &Value) -> &Value {
    match kind["kind"].as_str() {
        Some("NON_NULL" | "LIST") => named(&kind["ofType"]),
        _ => kind,
    }
}

fn required(input: &Value) -> bool {
    input["type"]["kind"] == json!("NON_NULL") && input["defaultValue"].is_null()
}

impl Schema<'_> {
    fn schema(&self, kind: &Value, depth: usize) -> Value {
        match kind["kind"].as_str() {
            Some("NON_NULL") => self.schema(&kind["ofType"], depth),
            Some("LIST") => json!({"type": "array", "items": self.schema(&kind["ofType"], depth)}),
            Some("ENUM") => {
                let values: Vec<_> = self
                    .types
                    .get(kind["name"].as_str().unwrap_or(""))
                    .and_then(|found| found["enumValues"].as_array())
                    .into_iter()
                    .flatten()
                    .take(100)
                    .map(|value| value["name"].clone())
                    .collect();
                json!({"type": "string", "enum": values})
            }
            Some("INPUT_OBJECT") => {
                let fields = self
                    .types
                    .get(kind["name"].as_str().unwrap_or(""))
                    .and_then(|found| found["inputFields"].as_array())
                    .filter(|_| depth > 0);
                let Some(fields) = fields else {
                    return json!({"type": "object", "description": kind["name"]});
                };
                json!({
                    "type": "object",
                    "properties": fields
                        .iter()
                        .map(|field| (
                            field["name"].as_str().unwrap_or("").to_owned(),
                            self.schema(&field["type"], depth - 1),
                        ))
                        .collect::<Map<_, _>>(),
                    "required": fields.iter().filter(|field| required(field)).map(|field| field["name"].clone()).collect::<Vec<_>>(),
                })
            }
            _ => scalar(kind["name"].as_str().unwrap_or("String")),
        }
    }

    /// The fields a call asks for when nobody chose: scalars, and one level of objects.
    fn selection(&self, kind: &Value, depth: usize, steps: usize) -> Option<String> {
        let kind = named(kind);
        match kind["kind"].as_str() {
            Some("SCALAR" | "ENUM") => return Some(String::new()),
            Some("UNION") => return Some("{__typename}".into()),
            _ => {}
        }
        let fields = self.types.get(kind["name"].as_str()?)?["fields"].as_array()?;
        let mut out = Vec::new();
        for field in fields {
            let name = field["name"].as_str().unwrap_or("");
            if field["args"]
                .as_array()
                .is_some_and(|args| args.iter().any(required))
            {
                continue;
            }
            // Lists in pages: what matters is inside them, so they cost no level.
            let paging = matches!(name, "edges" | "node" | "nodes" | "pageInfo");
            let scalar = matches!(
                named(&field["type"])["kind"].as_str(),
                Some("SCALAR" | "ENUM")
            );
            let left = if paging {
                depth
            } else {
                depth.saturating_sub(1)
            };
            let deep = steps == 0 || (depth == 0 && !paging);
            if out.len() >= MAX_FIELDS || (!scalar && deep) {
                continue;
            }
            if name == "edges" && fields.iter().any(|field| field["name"] == json!("nodes")) {
                continue;
            }
            if let Some(inner) = self.selection(&field["type"], left, steps.saturating_sub(1)) {
                out.push(format!("{name}{inner}"));
            }
        }
        if out.is_empty() {
            out.push("__typename".into());
        }
        Some(format!("{{{}}}", out.join(" ")))
    }
}

fn scalar(name: &str) -> Value {
    match name {
        "Int" => json!({"type": "integer"}),
        "Float" => json!({"type": "number"}),
        "Boolean" => json!({"type": "boolean"}),
        "String" | "ID" => json!({"type": "string"}),
        // JSON, DateTime, Decimal: only the API knows what they take.
        other => json!({"description": other}),
    }
}

/// Every query and mutation of an introspection answer.
pub(crate) fn from_schema(answer: &Value) -> Result<Vec<Call>, String> {
    let schema = [&answer["data"]["__schema"], &answer["__schema"]]
        .into_iter()
        .find(|schema| schema.is_object())
        .ok_or_else(|| match answer["errors"][0]["message"].as_str() {
            Some(message) => format!("A API não entregou o esquema: {}", cut(message, 300)),
            None => "A API não entregou o esquema.".into(),
        })?;
    let all = Schema {
        types: schema["types"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|kind| Some((kind["name"].as_str()?, kind)))
            .collect(),
    };
    let mut calls = Vec::new();
    for (root, verb) in [("queryType", "query"), ("mutationType", "mutation")] {
        let Some(root) = schema[root]["name"]
            .as_str()
            .and_then(|name| all.types.get(name))
        else {
            continue;
        };
        for field in root["fields"].as_array().into_iter().flatten() {
            let name = field["name"].as_str().unwrap_or("");
            let empty = Vec::new();
            let args = field["args"].as_array().unwrap_or(&empty);
            let list = |shape: &dyn Fn(&str, &Value) -> String| {
                let items: Vec<_> = args
                    .iter()
                    .map(|arg| shape(arg["name"].as_str().unwrap_or(""), &arg["type"]))
                    .collect();
                if items.is_empty() {
                    String::new()
                } else {
                    format!("({})", items.join(","))
                }
            };
            // An argument with a default is optional, even when its type says it is not.
            let declared = list(&|name, kind| {
                let text = type_text(kind);
                let optional = args
                    .iter()
                    .any(|arg| arg["name"] == json!(name) && !required(arg));
                let text = if optional {
                    text.trim_end_matches('!').to_owned()
                } else {
                    text
                };
                format!("${name}:{text}")
            });
            let passed = list(&|name, _| format!("{name}:${name}"));
            // The deepest selection that stays readable.
            let Some(selection) = (0..=DEPTH)
                .rev()
                .filter_map(|depth| all.selection(&field["type"], depth, MAX_STEPS))
                .find(|text| text.len() <= 6_000)
            else {
                continue;
            };
            let doc = field["description"].as_str().unwrap_or("");
            calls.push(Call {
                name: name_from(name),
                title: cut(doc.lines().next().unwrap_or(""), 120),
                group: verb.into(),
                description: cut(doc, 500),
                reads: verb == "query",
                params: args
                    .iter()
                    .map(|arg| Param {
                        name: arg["name"].as_str().unwrap_or("").to_owned(),
                        place: Place::Field,
                        required: required(arg),
                        schema: all.schema(&arg["type"], 3),
                        description: cut(arg["description"].as_str().unwrap_or(""), 300),
                        value: None,
                    })
                    .collect(),
                template: json!({
                    "query": format!("{verb}{declared}{{{name}{passed}{selection}}}"),
                    "field": name,
                }),
            });
        }
    }
    if calls.is_empty() {
        return Err("O esquema não tem nenhuma chamada.".into());
    }
    Ok(calls)
}

/// One call from a query written by hand: its variables become the parameters.
pub(crate) fn from_query(text: &str) -> Result<Call, String> {
    let clean: String = text
        .lines()
        .map(|line| line.split('#').next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n");
    let clean = clean.trim();
    let bad = || {
        "Cole uma consulta GraphQL, como query GetOrder($id: ID!) { order(id: $id) { id } }."
            .to_owned()
    };
    let open = clean.find('{').ok_or_else(bad)?;
    let mutation = clean.starts_with("mutation");
    if !(clean.starts_with("query") || mutation || open == 0) {
        return Err(bad());
    }
    // `{` can also open a default value inside the variables' parentheses.
    let (head, variables, body) = match clean.find('(').filter(|at| *at < open) {
        None => (&clean[..open], "", &clean[open..]),
        Some(at) => {
            let end = closing(clean, at).ok_or_else(bad)?;
            let rest = &clean[end + 1..];
            (
                &clean[..at],
                &clean[at + 1..end],
                &rest[rest.find('{').ok_or_else(bad)?..],
            )
        }
    };
    let word = |text: &str| -> String {
        text.trim_start()
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect()
    };
    // `alias: field` calls the field.
    let first = word(&body[1..]);
    let after = body[1..].trim_start()[first.len()..].trim_start();
    let field = match after.strip_prefix(':') {
        Some(rest) => word(rest),
        None => first,
    };
    if field.is_empty() {
        return Err(bad());
    }
    let params = variables
        .split('$')
        .skip(1)
        .filter_map(|item| {
            let (name, rest) = item.split_once(':')?;
            let (kind, default) = match rest.split_once('=') {
                Some((kind, default)) => (kind, Some(default)),
                None => (rest, None),
            };
            let kind = kind.trim().trim_end_matches(',').trim();
            let plain = kind.trim_matches(['[', ']', '!']);
            Some(Param {
                name: name.trim().to_owned(),
                place: Place::Field,
                required: kind.ends_with('!') && default.is_none(),
                schema: if kind.starts_with('[') {
                    json!({"type": "array", "items": scalar(plain)})
                } else {
                    scalar(plain)
                },
                description: String::new(),
                value: None,
            })
        })
        .collect();
    let name = head
        .trim_start_matches("query")
        .trim_start_matches("mutation")
        .trim();
    Ok(Call {
        name: name_from(if name.is_empty() { &field } else { name }),
        title: String::new(),
        group: if mutation { "mutation" } else { "query" }.into(),
        description: String::new(),
        reads: !mutation,
        params,
        template: json!({"query": text.trim(), "field": field}),
    })
}

fn closing(text: &str, open: usize) -> Option<usize> {
    let mut depth = 0;
    let mut quoted = false;
    for (at, c) in text[open..].char_indices() {
        match c {
            '"' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => {
                depth -= 1;
                if depth == 0 {
                    return Some(open + at);
                }
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_becomes_ready_queries() {
        let text = json!({"kind": "SCALAR", "name": "String"});
        let object = |name: &str| json!({"kind": "OBJECT", "name": name});
        let list = |of: Value| json!({"kind": "LIST", "ofType": of});
        let answer = json!({"data": {"__schema": {"queryType": {"name": "Q"}, "mutationType": null, "types": [
            {"kind": "OBJECT", "name": "Q", "fields": [{"name": "orders", "description": "Lists orders.\nMore.", "type": object("Page"), "args": [
                {"name": "first", "type": {"kind": "NON_NULL", "ofType": {"kind": "SCALAR", "name": "Int"}}, "defaultValue": "10"},
                {"name": "status", "type": {"kind": "NON_NULL", "ofType": {"kind": "ENUM", "name": "Status"}}, "defaultValue": null},
            ]}]},
            {"kind": "ENUM", "name": "Status", "enumValues": [{"name": "PAID"}]},
            {"kind": "OBJECT", "name": "Page", "fields": [{"name": "edges", "args": [], "type": list(object("Edge"))}]},
            {"kind": "OBJECT", "name": "Edge", "fields": [{"name": "node", "args": [], "type": object("Order")}]},
            {"kind": "OBJECT", "name": "Order", "fields": [
                {"name": "id", "args": [], "type": text},
                {"name": "page", "args": [], "type": object("Page")},
                {"name": "secret", "args": [{"name": "k", "type": {"kind": "NON_NULL", "ofType": text}, "defaultValue": null}], "type": text},
            ]},
        ]}}});
        let calls = from_schema(&answer).unwrap();
        let query = calls[0].template["query"].as_str().unwrap();
        assert!(query.starts_with("query($first:Int,$status:Status!){orders(first:$first,status:$status){edges{node{id "), "{query}");
        assert!(!query.contains("secret"));
        assert_eq!(calls[0].params[1].schema["enum"], json!(["PAID"]));
        assert!(!calls[0].params[0].required && calls[0].params[1].required);
        assert!(from_schema(&json!({"errors": [{"message": "disabled"}]}))
            .unwrap_err()
            .contains("disabled"));
    }

    #[test]
    fn a_query_by_hand_becomes_a_call() {
        let call = from_query(
            "# note\nquery GetOrder($id: ID!, $n: [Int!] = [1, 2]) { o: order(id: $id) { id } }",
        )
        .unwrap();
        assert_eq!(call.name, "GetOrder");
        assert_eq!(call.template["field"], "order");
        assert!(call.params[0].required && !call.params[1].required);
        assert_eq!(from_query("{ me { id } }").unwrap().name, "me");
        assert!(!from_query("mutation { pay { id } }").unwrap().reads);
        assert!(from_query("hello").is_err());
    }
}
