//! SOAP: calls read from a WSDL, the envelope of each one, its answer in JSON, and the
//! WS-Security user name token.
use super::catalog::{cut, name_from, Call, Param, Place};
use base64::{engine::general_purpose::STANDARD, Engine};
use roxmltree::{Document, Node};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

const SOAP11: &str = "http://schemas.xmlsoap.org/soap/envelope/";
const SOAP12: &str = "http://www.w3.org/2003/05/soap-envelope";
const XSD: &str = "http://www.w3.org/2001/XMLSchema";
const WSDL: &str = "http://schemas.xmlsoap.org/wsdl/";
const BIND11: &str = "http://schemas.xmlsoap.org/wsdl/soap/";
const BIND12: &str = "http://schemas.xmlsoap.org/wsdl/soap12/";
const WSSE: &str =
    "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd";
const WSU: &str =
    "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd";
const TOKEN: &str =
    "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0";
/// Deeper elements are left out of a call; a type that contains itself stops here too.
const MAX_DEPTH: usize = 6;

pub(crate) fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            // Kept as written; a parser would turn a bare one into a line feed.
            '\r' => out.push_str("&#13;"),
            c => out.push(c),
        }
    }
    out
}

/// The envelope of a call. `template.fields` holds the elements in the order the schema asks.
pub fn envelope(template: &Value, given: &Map<String, Value>) -> Result<String, String> {
    let ns = match template["version"].as_str() {
        Some("1.2") => SOAP12,
        _ => SOAP11,
    };
    let mut body = String::new();
    write(
        &mut body,
        &json!({"name": template["element"], "ns": template["namespace"], "fields": template["fields"]}),
        &Value::Object(given.clone()),
        "",
    )?;
    Ok(format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><soap:Envelope xmlns:soap=\"{ns}\"><soap:Body>{body}</soap:Body></soap:Envelope>"
    ))
}

/// One element. The default namespace changes only where the schema says so.
fn write(out: &mut String, field: &Value, value: &Value, outer: &str) -> Result<(), String> {
    let name = field["name"].as_str().unwrap_or("");
    let ns = field["ns"].as_str().unwrap_or("");
    if value.get("$var").is_some() {
        return Err(format!(
            "'{name}' cannot take a variable: the SOAP envelope is built before variables are read."
        ));
    }
    if let Value::Array(items) = value {
        for item in items {
            write(out, field, item, outer)?;
        }
        return Ok(());
    }
    out.push('<');
    out.push_str(name);
    if ns != outer {
        out.push_str(&format!(" xmlns=\"{}\"", escape(ns)));
    }
    let empty = Vec::new();
    let fields = field["fields"].as_array().unwrap_or(&empty);
    let text = |value: &Value| match value {
        Value::String(text) => Ok(escape(text)),
        Value::Number(number) => Ok(number.to_string()),
        Value::Bool(flag) => Ok(flag.to_string()),
        _ => Err(format!("'{name}' must be a text, a number or true/false.")),
    };
    if fields.is_empty() {
        out.push('>');
        if !value.is_null() && !value.as_object().is_some_and(Map::is_empty) {
            out.push_str(&text(value)?);
        }
    } else {
        let Some(map) = value.as_object() else {
            return Err(format!("'{name}' must be an object."));
        };
        let known = |key: &String| fields.iter().any(|field| field["name"] == json!(key));
        if let Some(unknown) = map.keys().find(|key| !known(key)) {
            return Err(format!("'{name}' has no field '{unknown}'."));
        }
        let chosen = |attribute: bool| {
            fields
                .iter()
                .filter(move |field| (field["attribute"] == json!(true)) == attribute)
                .filter_map(|field| Some((field, map.get(field["name"].as_str()?)?)))
                .filter(|(_, value)| !value.is_null())
        };
        for (field, value) in chosen(true) {
            out.push_str(&format!(
                " {}=\"{}\"",
                field["name"].as_str().unwrap_or(""),
                text(value)?
            ));
        }
        out.push('>');
        for (field, value) in chosen(false) {
            if field["name"] == json!("$text") {
                out.push_str(&text(value)?);
            } else {
                write(out, field, value, ns)?;
            }
        }
    }
    out.push_str(&format!("</{name}>"));
    Ok(())
}

/// The content of the SOAP body as JSON: elements by name, repeated ones as lists, attributes
/// with `@`. `None` when it is not a SOAP answer.
pub fn body_as_json(xml: &str) -> Option<Value> {
    let document = Document::parse(xml).ok()?;
    let body = document
        .root_element()
        .children()
        .find(|node| node.tag_name().name() == "Body")?;
    Some(node_json(body, 0))
}

fn node_json(node: Node, depth: usize) -> Value {
    let mut map = Map::new();
    for attribute in node.attributes() {
        if attribute.name() == "nil" && matches!(attribute.value(), "true" | "1") {
            return Value::Null;
        }
        if attribute.namespace().is_none() {
            map.insert(format!("@{}", attribute.name()), json!(attribute.value()));
        }
    }
    let mut elements = node.children().filter(Node::is_element).peekable();
    if elements.peek().is_none() || depth > 60 {
        let text: String = node
            .descendants()
            .filter(Node::is_text)
            .filter_map(|node| node.text())
            .collect();
        if map.is_empty() {
            return Value::String(text);
        }
        map.insert("$text".into(), Value::String(text));
        return Value::Object(map);
    }
    for child in elements {
        let value = node_json(child, depth + 1);
        match map.get_mut(child.tag_name().name()) {
            None => {
                map.insert(child.tag_name().name().to_owned(), value);
            }
            Some(Value::Array(items)) => items.push(value),
            Some(first) => *first = json!([first.take(), value]),
        }
    }
    Value::Object(map)
}

/// Puts the user name token in the envelope's header.
pub(crate) fn with_username_token(
    envelope: &str,
    username: &str,
    password: &str,
    digest: bool,
) -> Result<String, String> {
    use ring::rand::SecureRandom;
    let mut nonce = [0_u8; 16];
    ring::rand::SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| "Sem números aleatórios neste computador.".to_owned())?;
    let created = crate::command::now_utc();
    insert_token(envelope, username, password, digest, &nonce, &created)
}

fn insert_token(
    envelope: &str,
    username: &str,
    password: &str,
    digest: bool,
    nonce: &[u8],
    created: &str,
) -> Result<String, String> {
    let document =
        Document::parse(envelope).map_err(|error| format!("O envelope não é XML: {error}"))?;
    let root = document.root_element();
    let ns = root.tag_name().namespace().unwrap_or("");
    if root.tag_name().name() != "Envelope" || !matches!(ns, SOAP11 | SOAP12) {
        return Err("O envelope precisa começar com soap:Envelope.".into());
    }
    if document
        .descendants()
        .any(|node| node.tag_name().name() == "Security")
    {
        return Err("O bloco Security é preenchido pelo Heimdall, com o usuário da conexão. Envie o envelope sem ele.".into());
    }
    let (kind, secret) = if digest {
        let mut bytes = nonce.to_vec();
        bytes.extend_from_slice(created.as_bytes());
        bytes.extend_from_slice(password.as_bytes());
        // SHA-1 is what the standard asks for here.
        let hash = ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, &bytes);
        ("PasswordDigest", STANDARD.encode(hash))
    } else {
        ("PasswordText", escape(password))
    };
    let token = format!(
        "<wsse:Security xmlns:wsse=\"{WSSE}\" xmlns:wsu=\"{WSU}\" xmlns:env=\"{ns}\" env:mustUnderstand=\"1\"><wsse:UsernameToken><wsse:Username>{}</wsse:Username><wsse:Password Type=\"{TOKEN}#{kind}\">{secret}</wsse:Password><wsse:Nonce EncodingType=\"http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary\">{}</wsse:Nonce><wsu:Created>{created}</wsu:Created></wsse:UsernameToken></wsse:Security>",
        escape(username),
        STANDARD.encode(nonce)
    );
    let child = |name: &str| {
        root.children()
            .find(|node| node.is_element() && node.tag_name().name() == name)
    };
    let body = child("Body").ok_or("O envelope está sem soap:Body.")?;
    let (at, until, text) = match child("Header") {
        None => (
            body.range().start,
            body.range().start,
            format!("<h:Header xmlns:h=\"{ns}\">{token}</h:Header>"),
        ),
        Some(header) => match header.first_child() {
            Some(first) => (first.range().start, first.range().start, token),
            None => (
                header.range().start,
                header.range().end,
                format!("<h:Header xmlns:h=\"{ns}\">{token}</h:Header>"),
            ),
        },
    };
    Ok(format!("{}{text}{}", &envelope[..at], &envelope[until..]))
}

// --- WSDL ------------------------------------------------------------------------------------

/// `(address or file name, text)` of the files a WSDL or schema asks for.
pub(crate) fn imports(xml: &str) -> Vec<String> {
    let Ok(document) = Document::parse(xml) else {
        return Vec::new();
    };
    document
        .descendants()
        .filter(|node| matches!(node.tag_name().name(), "import" | "include"))
        .filter_map(|node| {
            node.attribute("location")
                .or_else(|| node.attribute("schemaLocation"))
        })
        .map(str::to_owned)
        .collect()
}

type Name = (String, String);

/// Every named definition of every file, by namespace and name.
#[derive(Default)]
struct Schemas<'a> {
    elements: HashMap<Name, Node<'a, 'a>>,
    types: HashMap<Name, Node<'a, 'a>>,
    messages: HashMap<Name, Node<'a, 'a>>,
    ports: HashMap<Name, Node<'a, 'a>>,
}

fn qname(node: Node, text: &str) -> Name {
    let (prefix, name) = match text.split_once(':') {
        Some((prefix, name)) => (Some(prefix), name),
        None => (None, text),
    };
    (
        node.lookup_namespace_uri(prefix).unwrap_or("").to_owned(),
        name.to_owned(),
    )
}

fn schema_of<'a>(node: Node<'a, 'a>) -> Option<Node<'a, 'a>> {
    node.ancestors().find(|up| up.has_tag_name((XSD, "schema")))
}

fn child<'a>(node: Node<'a, 'a>, name: &str) -> Option<Node<'a, 'a>> {
    node.children()
        .find(|item| item.is_element() && item.tag_name().name() == name)
}

fn documentation(node: Node) -> String {
    let text = node
        .children()
        .filter(|item| matches!(item.tag_name().name(), "documentation" | "annotation"))
        .flat_map(|item| item.descendants())
        .filter(|item| item.is_text())
        .filter_map(|item| item.text())
        .collect::<Vec<_>>()
        .join(" ");
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) struct Service {
    pub calls: Vec<Call>,
    pub address: Option<String>,
    pub title: String,
}

pub(crate) fn read(files: &[String], notes: &mut Vec<String>) -> Result<Service, String> {
    let documents = files
        .iter()
        .map(|text| Document::parse(text).map_err(|error| format!("O WSDL não é XML: {error}")))
        .collect::<Result<Vec<_>, _>>()?;
    let mut all = Schemas::default();
    for document in &documents {
        for node in document.descendants().filter(Node::is_element) {
            let Some(name) = node.attribute("name") else {
                continue;
            };
            let Some(parent) = node.parent() else {
                continue;
            };
            let key = |ns: Option<&str>| (ns.unwrap_or("").to_owned(), name.to_owned());
            if parent.has_tag_name((XSD, "schema")) {
                let key = key(parent.attribute("targetNamespace"));
                match node.tag_name().name() {
                    "element" => all.elements.insert(key, node),
                    "complexType" | "simpleType" => all.types.insert(key, node),
                    _ => None,
                };
            } else if parent.has_tag_name((WSDL, "definitions")) {
                let key = key(parent.attribute("targetNamespace"));
                match node.tag_name().name() {
                    "message" => all.messages.insert(key, node),
                    "portType" => all.ports.insert(key, node),
                    _ => None,
                };
            }
        }
    }
    let mut service = Service {
        calls: Vec::new(),
        address: None,
        title: String::new(),
    };
    let bindings: Vec<(Node, &str)> = documents
        .iter()
        .flat_map(|document| document.descendants())
        .filter(|node| node.has_tag_name((WSDL, "binding")))
        .filter_map(|node| {
            let own = child(node, "binding")?;
            match own.tag_name().namespace()? {
                BIND11 => Some((node, "1.1")),
                BIND12 => Some((node, "1.2")),
                _ => None,
            }
        })
        .collect();
    // The same service in 1.1 and 1.2 is one list of calls; 1.1 is the most accepted.
    let version = if bindings.iter().any(|(_, version)| *version == "1.1") {
        "1.1"
    } else {
        "1.2"
    };
    for (binding, _) in bindings.iter().filter(|(_, found)| *found == version) {
        let own = child(*binding, "binding");
        let rpc_binding = own.and_then(|node| node.attribute("style")) == Some("rpc");
        let port = binding
            .attribute("type")
            .and_then(|name| all.ports.get(&qname(*binding, name)));
        let ports = documents
            .iter()
            .flat_map(|document| document.descendants())
            .filter(|node| node.has_tag_name((WSDL, "port")));
        let name = binding.attribute("name").unwrap_or("");
        let mut group = name.to_owned();
        for node in ports {
            if node.attribute("binding").map(|text| qname(node, text).1) == Some(name.to_owned()) {
                if let Some(parent) = node.parent().and_then(|up| up.attribute("name")) {
                    group = parent.to_owned();
                    if service.title.is_empty() {
                        service.title = parent.to_owned();
                    }
                }
                let address = child(node, "address").and_then(|node| node.attribute("location"));
                if service.address.is_none() {
                    service.address = address.map(str::to_owned);
                }
            }
        }
        for operation in binding
            .children()
            .filter(|node| node.has_tag_name((WSDL, "operation")))
        {
            let name = operation.attribute("name").unwrap_or("");
            let settings = child(operation, "operation");
            let action = settings.and_then(|node| node.attribute("soapAction"));
            let rpc = settings
                .and_then(|node| node.attribute("style"))
                .map_or(rpc_binding, |style| style == "rpc");
            let described = port.and_then(|port| {
                port.children()
                    .find(|node| node.attribute("name") == Some(name) && node.is_element())
            });
            let message = described
                .and_then(|node| child(node, "input"))
                .and_then(|node| Some(qname(node, node.attribute("message")?)))
                .and_then(|name| all.messages.get(&name));
            let parts: Vec<Node> = message
                .iter()
                .flat_map(|node| node.children())
                .filter(|node| node.tag_name().name() == "part")
                .collect();
            let (element, namespace, fields) = if rpc {
                let namespace = child(operation, "input")
                    .and_then(|node| child(node, "body"))
                    .and_then(|node| node.attribute("namespace"))
                    .unwrap_or("");
                let fields = parts
                    .iter()
                    .map(|part| {
                        let mut field =
                            json!({"name": part.attribute("name"), "ns": "", "required": true});
                        if let Some(kind) = part.attribute("type") {
                            all.describe_type(&qname(*part, kind), &mut field, 1);
                        }
                        field
                    })
                    .collect::<Vec<_>>();
                (name.to_owned(), namespace.to_owned(), json!(fields))
            } else {
                let Some(key) = parts
                    .first()
                    .and_then(|part| Some(qname(*part, part.attribute("element")?)))
                else {
                    notes.push(format!(
                        "A chamada {name} não descreve o corpo e ficou de fora."
                    ));
                    continue;
                };
                let mut field = json!({});
                if let Some(node) = all.elements.get(&key) {
                    all.describe_element(*node, &mut field, 0);
                } else {
                    notes.push(format!("Faltou o esquema de {}, usado em {name}.", key.1));
                }
                (key.1, key.0, field["fields"].take())
            };
            let fields = if fields.is_array() { fields } else { json!([]) };
            let params = fields
                .as_array()
                .into_iter()
                .flatten()
                .map(|field| Param {
                    name: field["name"].as_str().unwrap_or("").to_owned(),
                    place: Place::Field,
                    required: field["required"] == json!(true),
                    schema: json_schema(field),
                    description: field["doc"].as_str().unwrap_or("").to_owned(),
                    value: None,
                })
                .collect();
            let doc = described.map(documentation).unwrap_or_default();
            let lower = name.to_ascii_lowercase();
            service.calls.push(Call {
                name: name_from(name),
                title: cut(doc.split(". ").next().unwrap_or(""), 120),
                group: group.clone(),
                description: cut(&doc, 500),
                reads: [
                    "get", "list", "find", "search", "read", "consult", "obter", "buscar", "listar",
                ]
                .iter()
                .any(|verb| lower.starts_with(verb)),
                params,
                template: json!({
                    "action": action.unwrap_or(""),
                    "version": version,
                    "element": element,
                    "namespace": namespace,
                    "fields": bare(fields),
                }),
            });
        }
    }
    if service.calls.is_empty() {
        return Err("O WSDL não tem nenhuma chamada SOAP.".into());
    }
    Ok(service)
}

/// The fields as the template keeps them: only what writing the envelope needs.
fn bare(fields: Value) -> Value {
    match fields {
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|mut field| {
                    let inner = bare(field["fields"].take());
                    let map = field
                        .as_object_mut()
                        .map(std::mem::take)
                        .unwrap_or_default();
                    let mut map: Map<_, _> = map
                        .into_iter()
                        .filter(|(key, _)| matches!(key.as_str(), "name" | "ns" | "attribute"))
                        .collect();
                    if inner.is_array() {
                        map.insert("fields".into(), inner);
                    }
                    Value::Object(map)
                })
                .collect(),
        ),
        other => other,
    }
}

fn json_schema(field: &Value) -> Value {
    let one = match field["fields"].as_array() {
        Some(fields) if !fields.is_empty() => {
            let required: Vec<_> = fields
                .iter()
                .filter(|field| field["required"] == json!(true))
                .map(|field| field["name"].clone())
                .collect();
            json!({
                "type": "object",
                "properties": fields
                    .iter()
                    .map(|field| (field["name"].as_str().unwrap_or("").to_owned(), json_schema(field)))
                    .collect::<Map<_, _>>(),
                "required": required,
            })
        }
        _ => {
            let mut one = json!({"type": field["type"].as_str().unwrap_or("string")});
            for key in ["enum", "format"] {
                if !field[key].is_null() {
                    one[key] = field[key].clone();
                }
            }
            one
        }
    };
    if field["many"] == json!(true) {
        json!({"type": "array", "items": one})
    } else {
        one
    }
}

impl<'a> Schemas<'a> {
    /// Fills `field` with what an element holds.
    fn describe_element(&self, node: Node<'a, 'a>, field: &mut Value, depth: usize) {
        if let Some(kind) = node.attribute("type") {
            self.describe_type(&qname(node, kind), field, depth);
        } else if let Some(kind) = child(node, "complexType").or_else(|| child(node, "simpleType"))
        {
            self.describe(kind, field, depth);
        }
    }

    fn describe_type(&self, name: &Name, field: &mut Value, depth: usize) {
        if name.0 == XSD {
            field["type"] = json!(match name.1.as_str() {
                "boolean" => "boolean",
                "decimal" | "double" | "float" => "number",
                "int" | "integer" | "long" | "short" | "byte" | "unsignedInt" | "unsignedLong"
                | "unsignedShort" | "unsignedByte" | "positiveInteger" | "nonNegativeInteger"
                | "negativeInteger" | "nonPositiveInteger" => "integer",
                _ => "string",
            });
            match name.1.as_str() {
                "date" => field["format"] = json!("date"),
                "dateTime" => field["format"] = json!("date-time"),
                "base64Binary" => field["format"] = json!("base64"),
                _ => {}
            }
        } else if let Some(node) = self.types.get(name) {
            self.describe(*node, field, depth);
        }
    }

    fn describe(&self, kind: Node<'a, 'a>, field: &mut Value, depth: usize) {
        if depth >= MAX_DEPTH {
            return;
        }
        if kind.tag_name().name() == "simpleType" {
            if let Some(rule) = child(kind, "restriction") {
                if let Some(base) = rule.attribute("base") {
                    self.describe_type(&qname(rule, base), field, depth + 1);
                }
                let values: Vec<_> = rule
                    .children()
                    .filter(|node| node.tag_name().name() == "enumeration")
                    .filter_map(|node| node.attribute("value"))
                    .take(100)
                    .collect();
                if !values.is_empty() {
                    field["enum"] = json!(values);
                }
            }
            return;
        }
        let mut fields = Vec::new();
        self.content(kind, &mut fields, field, depth, true);
        if !fields.is_empty() {
            field["fields"] = json!(fields);
        }
    }

    /// The elements and attributes of a complex type, in the order they must be written.
    fn content(
        &self,
        node: Node<'a, 'a>,
        fields: &mut Vec<Value>,
        owner: &mut Value,
        depth: usize,
        required: bool,
    ) {
        for item in node.children().filter(Node::is_element) {
            match item.tag_name().name() {
                "sequence" | "all" | "complexContent" => {
                    self.content(item, fields, owner, depth, required);
                }
                // One of them goes; which one is up to whoever calls.
                "choice" => self.content(item, fields, owner, depth, false),
                "extension" => {
                    if let Some(base) = item.attribute("base").map(|base| qname(item, base)) {
                        if let Some(base) = self.types.get(&base).filter(|_| depth < MAX_DEPTH) {
                            self.content(*base, fields, owner, depth + 1, required);
                        }
                    }
                    self.content(item, fields, owner, depth, required);
                }
                "simpleContent" => {
                    let mut text = json!({"name": "$text", "required": true});
                    if let Some(rule) = child(item, "extension") {
                        if let Some(base) = rule.attribute("base") {
                            self.describe_type(&qname(rule, base), &mut text, depth + 1);
                        }
                        self.content(rule, fields, owner, depth, required);
                    }
                    if fields.is_empty() {
                        // No attributes: the element is just its text.
                        owner["type"] = text["type"].clone();
                    } else {
                        fields.push(text);
                    }
                }
                "attribute" => {
                    if let Some(name) = item.attribute("name") {
                        let mut field = json!({
                            "name": name,
                            "attribute": true,
                            "required": item.attribute("use") == Some("required"),
                        });
                        self.describe_element(item, &mut field, depth + 1);
                        fields.push(field);
                    }
                }
                "element" => {
                    let target = item
                        .attribute("ref")
                        .and_then(|name| self.elements.get(&qname(item, name)))
                        .copied()
                        .unwrap_or(item);
                    let Some(name) = target.attribute("name") else {
                        continue;
                    };
                    let schema = schema_of(target);
                    let top = target.parent() == schema;
                    let qualified = top
                        || target.attribute("form").or_else(|| {
                            schema.and_then(|node| node.attribute("elementFormDefault"))
                        }) == Some("qualified");
                    let ns = schema
                        .filter(|_| qualified)
                        .and_then(|node| node.attribute("targetNamespace"))
                        .unwrap_or("");
                    let mut field = json!({
                        "name": name,
                        "ns": ns,
                        "required": required && item.attribute("minOccurs") != Some("0"),
                        "many": item.attribute("maxOccurs").is_some_and(|max| max != "1" && max != "0"),
                    });
                    let doc = documentation(item);
                    if !doc.is_empty() {
                        field["doc"] = json!(cut(&doc, 300));
                    }
                    self.describe_element(target, &mut field, depth + 1);
                    fields.push(field);
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::catalog::resolve;

    const SERVICE: &str = r#"<w:definitions xmlns:w="http://schemas.xmlsoap.org/wsdl/" xmlns:s="http://schemas.xmlsoap.org/wsdl/soap/" xmlns:x="http://www.w3.org/2001/XMLSchema" xmlns:t="urn:shop" targetNamespace="urn:shop">
<w:types><x:schema targetNamespace="urn:shop" elementFormDefault="qualified">
<x:element name="GetOrder"><x:complexType><x:sequence>
<x:element name="id" type="x:int"/><x:element name="note" type="x:string" minOccurs="0"/>
<x:element name="item" type="t:Item" minOccurs="0" maxOccurs="unbounded"/></x:sequence></x:complexType></x:element>
<x:complexType name="Item"><x:sequence><x:element name="sku" type="t:Sku"/><x:element name="parent" type="t:Item" minOccurs="0"/></x:sequence><x:attribute name="lang"/></x:complexType>
<x:simpleType name="Sku"><x:restriction base="x:string"><x:enumeration value="A"/><x:enumeration value="B"/></x:restriction></x:simpleType>
</x:schema></w:types>
<w:message name="In"><w:part name="parameters" element="t:GetOrder"/></w:message>
<w:portType name="P"><w:operation name="GetOrder"><w:documentation>Reads one order.</w:documentation><w:input message="t:In"/></w:operation></w:portType>
<w:binding name="B" type="t:P"><s:binding style="document"/><w:operation name="GetOrder"><s:operation soapAction="urn:shop/GetOrder"/></w:operation></w:binding>
<w:service name="Shop"><w:port name="Q" binding="t:B"><s:address location="http://shop.test/soap"/></w:port></w:service></w:definitions>"#;

    #[test]
    fn a_wsdl_becomes_calls_and_a_call_an_envelope() {
        let service = read(&[SERVICE.to_owned()], &mut Vec::new()).unwrap();
        assert_eq!(service.address.as_deref(), Some("http://shop.test/soap"));
        let call = &service.calls[0];
        assert_eq!(
            (call.name.as_str(), call.group.as_str()),
            ("GetOrder", "Shop")
        );
        assert_eq!(
            call.params[2].schema["items"]["properties"]["sku"]["enum"],
            json!(["A", "B"])
        );
        let run = |params: Value| resolve("soap", call, params.as_object().unwrap());
        let command = run(json!({"item": [{"sku": "A", "lang": "pt"}, {"sku": "B"}], "id": 7, "note": "a<b & \"c\""})).unwrap();
        assert_eq!(command["action"], "\"urn:shop/GetOrder\"");
        let xml = command["envelope"].as_str().unwrap();
        assert!(xml.contains("<GetOrder xmlns=\"urn:shop\"><id>7</id><note>a&lt;b &amp; &quot;c&quot;</note><item lang=\"pt\"><sku>A</sku></item><item><sku>B</sku></item></GetOrder>"), "{xml}");
        assert!(run(json!({"note": "x"})).is_err());
        assert!(run(json!({"id": 1, "item": {"other": 1}})).is_err());
        assert_eq!(
            body_as_json("<e:Envelope xmlns:e='x'><e:Body><r><a>1</a><b k='v'>2</b><a>3</a></r></e:Body></e:Envelope>"),
            Some(json!({"r": {"a": ["1", "3"], "b": {"@k": "v", "$text": "2"}}}))
        );
    }

    #[test]
    fn the_user_token_goes_in_the_header() {
        // The example of the UsernameToken profile.
        let nonce = STANDARD.decode("WScqanjCEAC4mQoBE07sAQ==").unwrap();
        let body = "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body/></s:Envelope>";
        let xml = insert_token(
            body,
            "bo<b",
            "taadtaadpstcsm",
            true,
            &nonce,
            "2003-07-16T01:24:32Z",
        )
        .unwrap();
        let hash = ring::digest::digest(
            &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
            &[nonce.as_slice(), b"2003-07-16T01:24:32Z", b"taadtaadpstcsm"].concat(),
        );
        assert!(xml.contains(&STANDARD.encode(hash)));
        assert!(!xml.contains("taadtaadpstcsm") && xml.contains("bo&lt;b"));
        for with_header in [
            body.replace("<s:Body/>", "<s:Header/><s:Body/>"),
            body.replace("<s:Body/>", "<s:Header><a/></s:Header><s:Body/>"),
        ] {
            let xml = insert_token(&with_header, "u", "p&w", false, &nonce, "x").unwrap();
            let document = Document::parse(&xml).unwrap();
            let header = document.root_element().first_element_child().unwrap();
            assert_eq!(header.tag_name().name(), "Header");
            assert_eq!(
                header.first_element_child().unwrap().tag_name().name(),
                "Security"
            );
        }
        assert!(insert_token(&xml, "u", "p", false, &nonce, "x").is_err());
        assert!(insert_token("<a/>", "u", "p", false, &nonce, "x").is_err());
    }
}
