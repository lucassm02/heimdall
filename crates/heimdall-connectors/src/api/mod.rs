//! What HTTP, GraphQL, SOAP and gRPC connections share: how a call is signed, and the catalog of
//! calls read from the API's own documentation.
pub mod auth;
pub mod catalog;
pub mod graphql_docs;
pub mod grpc_docs;
pub mod import;
pub mod openapi;
pub mod postman;
pub mod wsdl;
