//! gRPC messages in JSON, with descriptors from the server's reflection or from `.proto` files.
use super::catalog::{cut, Call, Param, Place};
use crate::{
    api::auth::{sign, Signature},
    grpc::GrpcEndpoint,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use prost_reflect::{
    prost::Message, prost_types::FileDescriptorProto, Cardinality, DescriptorPool, DynamicMessage,
    FieldDescriptor, Kind, MessageDescriptor, MethodDescriptor, SerializeOptions,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};
use tokio::time::{Duration, Instant};

const MAX_MESSAGE: usize = 8 * 1024 * 1024;
const MAX_FILES: usize = 1_000;
/// The descriptors kept with a connection, before base64.
const MAX_SCHEMA: usize = 4 * 1024 * 1024;

/// One open channel, with every call signed.
pub(crate) struct Session {
    channel: tonic::transport::Channel,
    signature: Signature,
    fixed: Vec<(String, String)>,
}

impl Session {
    pub async fn open(
        endpoint: &GrpcEndpoint,
        secret: &str,
        deadline: Instant,
    ) -> Result<Self, String> {
        let uri = endpoint.uri().ok_or("Conexão inválida.")?;
        let signature = sign(&endpoint.signing(), secret).await?;
        let target = tonic::transport::Endpoint::from_shared(uri)
            .map_err(|error| error.to_string())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(deadline.saturating_duration_since(Instant::now()));
        let channel = endpoint.channel(target).await.map_err(chain)?;
        Ok(Self {
            channel,
            signature,
            fixed: endpoint
                .headers
                .clone()
                .unwrap_or_default()
                .into_iter()
                .collect(),
        })
    }

    pub fn secrets(&self) -> &[String] {
        &self.signature.secrets
    }

    fn sign<T>(
        &self,
        request: &mut tonic::Request<T>,
        extra: &[(String, String)],
    ) -> Result<(), String> {
        for (name, value) in self
            .fixed
            .iter()
            .chain(extra)
            .chain(&self.signature.headers)
        {
            let name: tonic::metadata::AsciiMetadataKey = name
                .to_ascii_lowercase()
                .parse()
                .map_err(|_| format!("O metadado {name} não é válido."))?;
            let value = value
                .parse()
                .map_err(|_| format!("O valor do metadado {name} não é válido."))?;
            request.metadata_mut().insert(name, value);
        }
        Ok(())
    }

    pub async fn unary(
        &mut self,
        method: &str,
        message: Vec<u8>,
        extra: &[(String, String)],
    ) -> Result<Result<Vec<u8>, tonic::Status>, String> {
        let mut client =
            tonic::client::Grpc::new(self.channel.clone()).max_decoding_message_size(MAX_MESSAGE);
        client.ready().await.map_err(chain)?;
        let mut request = tonic::Request::new(message);
        self.sign(&mut request, extra)?;
        let path: tonic::codegen::http::uri::PathAndQuery =
            method.parse().map_err(|_| "Método inválido.".to_owned())?;
        Ok(client
            .unary(request, path, crate::command::RawCodec)
            .await
            .map(tonic::Response::into_inner))
    }

    /// One question to the reflection service, in the version the server speaks.
    async fn reflect(&mut self, question: ReflectionRequest) -> Result<ReflectionResponse, String> {
        let mut last = String::new();
        for version in ["v1", "v1alpha"] {
            let mut client = tonic::client::Grpc::new(self.channel.clone())
                .max_decoding_message_size(MAX_MESSAGE);
            client.ready().await.map_err(chain)?;
            let mut request = tonic::Request::new(futures_util::stream::iter([question.clone()]));
            self.sign(&mut request, &[])?;
            let path: tonic::codegen::http::uri::PathAndQuery =
                format!("/grpc.reflection.{version}.ServerReflection/ServerReflectionInfo")
                    .parse()
                    .map_err(|_| "Método inválido.".to_owned())?;
            let codec = tonic_prost::ProstCodec::<ReflectionRequest, ReflectionResponse>::default();
            let answer = match client.streaming(request, path, codec).await {
                Ok(response) => response.into_inner().message().await,
                Err(status) => Err(status),
            };
            match answer {
                Ok(Some(answer)) => {
                    return match answer.error {
                        Some(error) => Err(format!("O servidor respondeu: {}", error.message)),
                        None => Ok(answer),
                    }
                }
                Ok(None) => last = "resposta vazia".into(),
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    last = "o servidor não oferece reflection".into();
                }
                Err(status) => {
                    return Err(format!(
                        "O servidor recusou a leitura dos métodos ({:?}): {}",
                        status.code(),
                        status.message()
                    ))
                }
            }
        }
        Err(format!(
            "Não deu para ler os métodos: {last}. Importe os arquivos .proto."
        ))
    }

    /// The files that define `symbols`, with everything they import.
    async fn files(&mut self, symbols: &[String]) -> Result<DescriptorPool, String> {
        let mut found: BTreeMap<String, FileDescriptorProto> = BTreeMap::new();
        let mut asked: HashSet<String> = HashSet::new();
        let mut size = 0;
        let mut questions: Vec<ReflectionRequest> = symbols
            .iter()
            .map(|symbol| ReflectionRequest {
                symbol: Some(symbol.clone()),
                ..Default::default()
            })
            .collect();
        while let Some(question) = questions.pop() {
            let answer = self.reflect(question).await?;
            for bytes in answer.files.map(|files| files.files).unwrap_or_default() {
                size += bytes.len();
                if size > MAX_SCHEMA || found.len() >= MAX_FILES {
                    return Err("A descrição dos serviços é grande demais.".into());
                }
                let file = FileDescriptorProto::decode(bytes.as_slice())
                    .map_err(|_| "O servidor enviou uma descrição inválida.".to_owned())?;
                found.insert(file.name().to_owned(), file);
            }
            let missing: Vec<String> = found
                .values()
                .flat_map(|file| &file.dependency)
                .filter(|name| !found.contains_key(*name) && !asked.contains(*name))
                .cloned()
                .collect();
            for name in missing {
                if !asked.insert(name.clone()) {
                    continue;
                }
                // Google's own files are known here; some servers leave them out.
                use protox::file::FileResolver;
                if let Ok(file) = protox::file::GoogleFileResolver::new().open_file(&name) {
                    found.insert(name, file.file_descriptor_proto().clone());
                } else {
                    questions.push(ReflectionRequest {
                        filename: Some(name),
                        ..Default::default()
                    });
                }
            }
        }
        let mut pool = DescriptorPool::new();
        pool.add_file_descriptor_protos(found.into_values())
            .map_err(|error| format!("A descrição dos serviços não fecha: {error}"))?;
        Ok(pool)
    }

    /// For a JSON message on a connection without saved descriptors.
    pub async fn reflected_method(&mut self, path: &str) -> Result<MethodDescriptor, String> {
        let service = path.split('/').nth(1).unwrap_or("").to_owned();
        let pool = self.files(&[service]).await?;
        find(&pool, path)
    }

    async fn reflected(&mut self) -> Result<DescriptorPool, String> {
        let answer = self
            .reflect(ReflectionRequest {
                list_services: Some("*".into()),
                ..Default::default()
            })
            .await?;
        let services: Vec<String> = answer
            .services
            .map(|list| list.services)
            .unwrap_or_default()
            .into_iter()
            .map(|service| service.name)
            .filter(|name| !name.starts_with("grpc."))
            .collect();
        if services.is_empty() {
            return Err("O servidor não publica nenhum serviço.".into());
        }
        self.files(&services).await
    }
}

/// The cause of a transport error; tonic's own text is only "transport error".
fn chain(error: impl std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectionRequest {
    #[prost(string, optional, tag = "3")]
    filename: Option<String>,
    #[prost(string, optional, tag = "4")]
    symbol: Option<String>,
    #[prost(string, optional, tag = "7")]
    list_services: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectionResponse {
    #[prost(message, optional, tag = "4")]
    files: Option<ReflectedFiles>,
    #[prost(message, optional, tag = "6")]
    services: Option<ReflectedServices>,
    #[prost(message, optional, tag = "7")]
    error: Option<ReflectionError>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectedFiles {
    #[prost(bytes = "vec", repeated, tag = "1")]
    files: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectedServices {
    #[prost(message, repeated, tag = "1")]
    services: Vec<ReflectedService>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectedService {
    #[prost(string, tag = "1")]
    name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ReflectionError {
    #[prost(string, tag = "2")]
    message: String,
}

fn find(pool: &DescriptorPool, path: &str) -> Result<MethodDescriptor, String> {
    let mut parts = path.split('/').skip(1);
    let (service, method) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    let found = pool
        .get_service_by_name(service)
        .and_then(|service| service.methods().find(|item| item.name() == method))
        .ok_or_else(|| format!("O método {path} não existe na descrição do serviço."))?;
    if found.is_client_streaming() || found.is_server_streaming() {
        return Err("Só chamadas simples: este método é um fluxo (stream).".into());
    }
    Ok(found)
}

/// A method of the descriptors saved with the connection.
pub(crate) fn method(schema: &str, path: &str) -> Result<MethodDescriptor, String> {
    let bytes = STANDARD
        .decode(schema)
        .map_err(|_| "A descrição salva do serviço está ilegível.".to_owned())?;
    let pool = DescriptorPool::decode(bytes.as_slice())
        .map_err(|_| "A descrição salva do serviço está ilegível.".to_owned())?;
    find(&pool, path)
}

pub(crate) fn encode(input: &MessageDescriptor, message: &Value) -> Result<Vec<u8>, String> {
    DynamicMessage::deserialize(input.clone(), message.clone())
        .map(|message| message.encode_to_vec())
        .map_err(|error| format!("A mensagem não combina com {}: {error}", input.full_name()))
}

pub(crate) fn decode(output: MessageDescriptor, bytes: &[u8]) -> Result<Value, String> {
    let name = output.full_name().to_owned();
    let unreadable = |error: String| format!("A resposta não combina com {name}: {error}");
    let message =
        DynamicMessage::decode(output, bytes).map_err(|error| unreadable(error.to_string()))?;
    message
        .serialize_with_options(
            serde_json::value::Serializer,
            &SerializeOptions::new().skip_default_fields(false),
        )
        .map_err(|error| unreadable(error.to_string()))
}

/// Calls and descriptors from `.proto` files, or from the server when there are none.
pub(crate) async fn read(
    connection: Option<(&GrpcEndpoint, &str)>,
    files: &[(String, String)],
    deadline: Instant,
) -> Result<(Vec<Call>, String, Vec<String>), String> {
    let pool = if files.is_empty() {
        let (endpoint, secret) =
            connection.ok_or("Informe o endereço do servidor ou os arquivos .proto.")?;
        Session::open(endpoint, secret, deadline)
            .await?
            .reflected()
            .await?
    } else {
        compile(files)?
    };
    let mut notes = Vec::new();
    let calls = calls(&pool, &mut notes);
    // Comments were read above; without them the saved copy is a fraction of the size.
    let mut set = prost_reflect::prost_types::FileDescriptorSet::default();
    for file in pool.file_descriptor_protos() {
        let mut file = file.clone();
        file.source_code_info = None;
        set.file.push(file);
    }
    let bytes = set.encode_to_vec();
    if bytes.len() > MAX_SCHEMA {
        return Err("A descrição dos serviços é grande demais.".into());
    }
    Ok((calls, STANDARD.encode(bytes), notes))
}

/// The descriptors of a connection after another import: the new files win, and the ones only the
/// old calls use stay.
pub fn merged(old: Option<&str>, new: &str) -> Result<String, String> {
    let read = |text: &str| {
        STANDARD
            .decode(text)
            .ok()
            .and_then(|bytes| {
                prost_reflect::prost_types::FileDescriptorSet::decode(bytes.as_slice()).ok()
            })
            .ok_or_else(|| "A descrição do serviço está ilegível.".to_owned())
    };
    let mut set = read(new)?;
    let whole = |set: &prost_reflect::prost_types::FileDescriptorSet| {
        DescriptorPool::from_file_descriptor_set(set.clone()).is_ok()
    };
    if !whole(&set) || set.encoded_len() > MAX_SCHEMA {
        return Err("A descrição do serviço não fecha.".into());
    }
    if let Some(old) = old.and_then(|old| read(old).ok()) {
        let mut both = set.clone();
        for file in old.file {
            if !both.file.iter().any(|known| known.name == file.name) {
                both.file.push(file);
            }
        }
        // The same type under another file name: only the new ones make sense.
        if whole(&both) && both.encoded_len() <= MAX_SCHEMA {
            set = both;
        }
    }
    Ok(STANDARD.encode(set.encode_to_vec()))
}

/// Finds an import among the files that were sent, whatever folder it was in.
struct Sent(Vec<(String, String)>);

impl protox::file::FileResolver for Sent {
    fn open_file(&self, name: &str) -> Result<protox::file::File, protox::Error> {
        let ends = |a: &str, b: &str| a == b || a.ends_with(&format!("/{b}"));
        let base = |path: &str| path.rsplit('/').next().unwrap_or(path).to_owned();
        let found = self
            .0
            .iter()
            .find(|(sent, _)| ends(sent, name) || ends(name, sent))
            .or_else(|| self.0.iter().find(|(sent, _)| base(sent) == base(name)))
            .ok_or_else(|| protox::Error::file_not_found(name))?;
        protox::file::File::from_source(name, &found.1)
    }
}

fn compile(files: &[(String, String)]) -> Result<DescriptorPool, String> {
    let mut resolver = protox::file::ChainFileResolver::new();
    resolver.add(protox::file::GoogleFileResolver::new());
    resolver.add(Sent(files.to_vec()));
    let mut compiler = protox::Compiler::with_file_resolver(resolver);
    compiler.include_imports(true).include_source_info(true);
    // A file imported by another is opened under the name of the import; opening it again under
    // its own name would define everything twice.
    let mut imports = Vec::new();
    for (name, text) in files {
        let file = protox::file::File::from_source(name, text)
            .map_err(|error| format!("Não deu para ler {name}: {error}"))?;
        imports.extend(file.file_descriptor_proto().dependency.clone());
    }
    let base = |path: &str| path.rsplit('/').next().unwrap_or(path).to_owned();
    let imported = |name: &str| imports.iter().any(|import| base(import) == base(name));
    let mut opened = false;
    for (name, _) in files {
        if !imported(name) {
            compiler
                .open_file(name)
                .map_err(|error| format!("Não deu para ler {name}: {error}"))?;
            opened = true;
        }
    }
    if !opened {
        return Err("Os arquivos .proto importam uns aos outros em círculo.".into());
    }
    Ok(compiler.descriptor_pool())
}

fn calls(pool: &DescriptorPool, notes: &mut Vec<String>) -> Vec<Call> {
    let mut out = Vec::new();
    let mut streams = 0;
    for service in pool.services() {
        let file = service.parent_file();
        for (index, method) in service.methods().enumerate() {
            if method.is_client_streaming() || method.is_server_streaming() {
                streams += 1;
                continue;
            }
            // 6: service of the file; 2: method of the service.
            let place = [6, service.index() as i32, 2, index as i32];
            let comment = file
                .file_descriptor_proto()
                .source_code_info
                .iter()
                .flat_map(|info| &info.location)
                .find(|location| location.path == place)
                .map(|location| location.leading_comments().trim().to_owned())
                .unwrap_or_default();
            let lower = method.name().to_ascii_lowercase();
            let params = method
                .input()
                .fields()
                .map(|field| Param {
                    name: field.json_name().to_owned(),
                    place: Place::Field,
                    required: field.cardinality() == Cardinality::Required,
                    schema: field_schema(&field, 4),
                    description: String::new(),
                    value: None,
                })
                .collect();
            out.push(Call {
                name: format!("{}.{}", service.name(), method.name()),
                title: cut(comment.lines().next().unwrap_or(""), 120),
                group: service.full_name().to_owned(),
                description: cut(&comment, 500),
                // gRPC does not say it; the name is the only hint, and it only labels the call.
                reads: [
                    "get", "list", "find", "search", "read", "count", "check", "query",
                ]
                .iter()
                .any(|verb| lower.starts_with(verb)),
                params,
                template: json!({"method": format!("/{}/{}", service.full_name(), method.name())}),
            });
        }
    }
    if streams > 0 {
        notes.push(format!(
            "{streams} métodos são fluxos (stream) e ficaram de fora."
        ));
    }
    out
}

fn field_schema(field: &FieldDescriptor, depth: usize) -> Value {
    if field.is_map() {
        return json!({"type": "object", "description": "map"});
    }
    let one = kind_schema(&field.kind(), depth);
    if field.is_list() {
        json!({"type": "array", "items": one})
    } else {
        one
    }
}

fn kind_schema(kind: &Kind, depth: usize) -> Value {
    match kind {
        Kind::Double | Kind::Float => json!({"type": "number"}),
        Kind::Bool => json!({"type": "boolean"}),
        Kind::String => json!({"type": "string"}),
        Kind::Bytes => json!({"type": "string", "format": "base64"}),
        Kind::Enum(values) => json!({
            "enum": values.values().take(100).map(|value| value.name().to_owned()).collect::<Vec<_>>()
        }),
        Kind::Message(message) => match message.full_name() {
            "google.protobuf.Timestamp" => json!({"type": "string", "format": "date-time"}),
            "google.protobuf.Duration" => {
                json!({"type": "string", "description": "seconds, as in 1.5s"})
            }
            // Wrappers and Struct are written as the bare JSON value.
            name if name.starts_with("google.protobuf.") => json!({"description": name}),
            _ if depth == 0 => json!({"type": "object"}),
            _ => json!({
                "type": "object",
                "properties": message
                    .fields()
                    .map(|field| (field.json_name().to_owned(), field_schema(&field, depth - 1)))
                    .collect::<Map<_, _>>(),
            }),
        },
        _ => json!({"type": "integer"}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proto_files_become_calls_and_json_becomes_messages() {
        let files = [
            (
                "orders.proto".to_owned(),
                "syntax = \"proto3\"; package shop.v1; import \"shop/types.proto\"; import \"google/protobuf/timestamp.proto\";
                 service Orders {
                   // Returns one order.
                   rpc GetOrder(GetOrderRequest) returns (shop.v1.Order);
                   rpc Watch(GetOrderRequest) returns (stream shop.v1.Order);
                 }
                 message GetOrderRequest { string order_id = 1; google.protobuf.Timestamp since = 2; }"
                    .to_owned(),
            ),
            (
                "types.proto".to_owned(),
                "syntax = \"proto3\"; package shop.v1; enum Status { UNKNOWN = 0; PAID = 1; }
                 message Order { string id = 1; Status status = 2; repeated int64 items = 3; bool late = 4; }"
                    .to_owned(),
            ),
        ];
        let pool = compile(&files).unwrap();
        let mut notes = Vec::new();
        let calls = calls(&pool, &mut notes);
        assert_eq!(calls.len(), 1);
        assert_eq!(notes.len(), 1);
        assert_eq!(calls[0].name, "Orders.GetOrder");
        assert_eq!(calls[0].title, "Returns one order.");
        assert_eq!(calls[0].template["method"], "/shop.v1.Orders/GetOrder");
        let schema = STANDARD.encode(pool.encode_to_vec());
        let method = method(&schema, "/shop.v1.Orders/GetOrder").unwrap();
        let bytes = encode(&method.input(), &json!({"orderId": "7"})).unwrap();
        assert_eq!(bytes, [0x0a, 1, b'7']);
        assert!(encode(&method.input(), &json!({"other": 1})).is_err());
        let reply = decode(method.output(), &[0x0a, 1, b'7', 0x10, 1, 0x1a, 1, 5]).unwrap();
        assert_eq!(
            reply,
            json!({"id": "7", "status": "PAID", "items": ["5"], "late": false})
        );
    }
}
