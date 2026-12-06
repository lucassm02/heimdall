//! Deterministic advisory analysis. Authorization remains in the policy engine.
use crate::operations::ReadTemplate;
use heimdall_connectors::cassandra::CassandraTemplate;
use heimdall_connectors::dynamodb::DynamoTemplate;
use heimdall_connectors::elasticsearch::ElasticsearchTemplate;
use heimdall_connectors::graphql::GraphQlTemplate;
use heimdall_connectors::grpc::GrpcTemplate;
use heimdall_connectors::http::{HttpEffect, HttpTemplate};
use heimdall_connectors::kafka::{KafkaAction, KafkaTemplate};
use heimdall_connectors::key_value::{KeyValueTemplate, Protocol};
use heimdall_connectors::mongo::MongoTemplate;
use heimdall_connectors::mysql::MySqlTemplate;
use heimdall_connectors::oracle::OracleTemplate;
use heimdall_connectors::rabbitmq::{RabbitAction, RabbitTemplate};
use heimdall_connectors::s3::S3Template;
use heimdall_connectors::sftp::SftpTemplate;
use heimdall_connectors::soap::SoapTemplate;
use heimdall_connectors::sql_server::SqlServerTemplate;
use heimdall_connectors::sqlite::SqliteTemplate;
use heimdall_connectors::sqs::{SqsAction, SqsTemplate};
use heimdall_domain::transform::Transform;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct RiskReport {
    pub version: u16,
    pub capacity: &'static str,
    pub scope: &'static str,
    pub effect: &'static str,
    pub level: &'static str,
    pub classified: bool,
    pub reasons: Vec<&'static str>,
    pub limitations: Vec<&'static str>,
}

/// A free-form command can read or change anything the connection's account reaches.
pub fn analyze_command() -> RiskReport {
    RiskReport {
        version: 1,
        capacity: "unbounded",
        scope: "free_command",
        effect: "unknown",
        level: "high",
        classified: false,
        reasons: vec!["free_command"],
        limitations: vec!["command_text_only"],
    }
}

pub fn analyze_kafka(template: &KafkaTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_kafka_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let (capacity, effect, level, reasons) = match template.action {
        KafkaAction::Publish => (
            "publish",
            "remote_write",
            "high",
            vec!["broker_ack_is_not_consumer_processing"],
        ),
        KafkaAction::Consume => (
            "consume",
            "uncommitted_read",
            "medium",
            vec!["offset_is_not_committed"],
        ),
        KafkaAction::ConsumeConfirm => (
            "consume_confirm",
            "offset_commit",
            "high",
            vec!["commit_advances_group_offset"],
        ),
    };
    RiskReport {
        version: 1,
        capacity,
        scope: "fixed_single_partition_topic",
        effect,
        level,
        classified: true,
        reasons,
        limitations: vec![
            "remote_outcome_may_be_uncertain_after_dispatch",
            "commit_applies_to_all_prior_partition_offsets",
        ],
    }
}

pub fn analyze_rabbitmq(template: &RabbitTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_rabbitmq_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let (capacity, effect, level, reasons) = match template.action {
        RabbitAction::Publish => (
            "publish",
            "remote_write",
            "high",
            vec!["broker_confirm_is_not_end_to_end_delivery"],
        ),
        RabbitAction::Consume => (
            "consume",
            "requeued_read",
            "medium",
            vec!["message_is_requeued_after_inspection"],
        ),
        RabbitAction::ConsumeConfirm => (
            "consume_confirm",
            "remote_acknowledgement",
            "high",
            vec!["message_is_acknowledged_after_inspection"],
        ),
    };
    RiskReport {
        version: 1,
        capacity,
        scope: "fixed_queue",
        effect,
        level,
        classified: true,
        reasons,
        limitations: vec![
            "remote_outcome_may_be_uncertain_after_dispatch",
            "consumer_acknowledgement_is_channel_scoped",
        ],
    }
}

pub fn analyze_sqs(template: &SqsTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_sqs_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let (capacity, effect, reasons) = match template.action {
        SqsAction::Publish => (
            "publish",
            "remote_write",
            vec!["queue_message_may_be_delivered_more_than_once"],
        ),
        SqsAction::Consume => (
            "consume",
            "visibility_change",
            vec!["receive_hides_message_temporarily"],
        ),
        SqsAction::Acknowledge => (
            "acknowledge",
            "remote_delete",
            vec!["acknowledgement_removes_message"],
        ),
    };
    RiskReport {
        version: 1,
        capacity,
        scope: "fixed_queue",
        effect,
        level: if template.action == SqsAction::Consume {
            "medium"
        } else {
            "high"
        },
        classified: true,
        reasons,
        limitations: vec![
            "remote_outcome_may_be_uncertain_after_dispatch",
            "standard_queues_offer_at_least_once_delivery",
        ],
    }
}

pub fn analyze_s3(template: &S3Template) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_s3_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "fixed_object_key",
        effect: "remote_read",
        level: if template.max_object_bytes > 16 * 1024 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: vec!["object_content_may_contain_sensitive_data"],
        limitations: vec!["object_contents_are_inspected_after_bounded_download"],
    }
}

pub fn analyze_sftp(template: &SftpTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_sftp_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "fixed_remote_path",
        effect: "remote_read",
        level: if template.max_object_bytes > 16 * 1024 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: vec!["remote_file_may_contain_sensitive_data"],
        limitations: vec!["remote_symlink_state_can_change_after_path_resolution"],
    }
}

pub fn analyze(connector_kind: &str, template: &ReadTemplate) -> RiskReport {
    if connector_kind != "postgres" || !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_connector_or_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let mut reasons = Vec::new();
    let bounded_filter = !template.parameters.is_empty();
    if !bounded_filter {
        reasons.push("no_parameter_filter");
    }
    let large = template.limit > 1000;
    if large {
        reasons.push("large_row_limit");
    }
    if template.max_runtime_seconds > 300 {
        reasons.push("long_runtime_window");
    }
    let aggregate = !matches!(template.transform, Transform::Rows);
    if aggregate {
        reasons.push("database_aggregation");
    }
    let level = if large && !bounded_filter {
        "high"
    } else if large
        || !bounded_filter
        || template.columns.len() > 10
        || template.max_runtime_seconds > 300
    {
        "medium"
    } else {
        "low"
    };
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if bounded_filter { "filtered" } else { "table" },
        effect: "read_only_transaction",
        level,
        classified: true,
        reasons,
        limitations: vec![
            "postgres_planner_cost_and_row_distribution_are_not_predicted",
            "read_only_does_not_guarantee_low_load_or_low_data_sensitivity",
        ],
    }
}

pub fn analyze_http(template: &HttpTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_http_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let write = template.effect == HttpEffect::ExternalWrite;
    RiskReport {
        version: 1,
        capacity: if write { "write" } else { "read" },
        scope: "fixed_http_path",
        effect: if write {
            "external_write"
        } else {
            "remote_read"
        },
        level: if write {
            "high"
        } else if template.max_response_bytes > 65_536 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: if write {
            vec!["remote_side_effect"]
        } else {
            vec!["remote_api_call"]
        },
        limitations: vec![
            "remote_service_idempotency_is_not_verified",
            "remote_cost_and_side_effects_are_not_predicted",
        ],
    }
}

pub fn analyze_sql_server(template: &SqlServerTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_sql_server_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let filtered = !template.parameters.is_empty();
    let large = template.limit > 1000;
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if filtered { "filtered" } else { "table" },
        effect: "remote_read",
        level: if large && !filtered {
            "high"
        } else if large || !filtered {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: if filtered {
            vec!["parameterized_table_read"]
        } else {
            vec!["no_parameter_filter"]
        },
        limitations: vec![
            "sql_server_planner_cost_and_row_distribution_are_not_predicted",
            "read_query_requires_a_database_read_only_login",
        ],
    }
}

pub fn analyze_mysql(template: &MySqlTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_mysql_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let filtered = !template.parameters.is_empty();
    let large = template.limit > 1000;
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if filtered { "filtered" } else { "table" },
        effect: "remote_read",
        level: if large && !filtered {
            "high"
        } else if large || !filtered {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: if filtered {
            vec!["parameterized_table_read"]
        } else {
            vec!["no_parameter_filter"]
        },
        limitations: vec![
            "mysql_mariadb_planner_cost_and_row_distribution_are_not_predicted",
            "offset_pages_are_distinct_snapshots_and_require_a_unique_sort_key",
            "read_query_requires_a_database_read_only_login",
        ],
    }
}

pub fn analyze_oracle(template: &OracleTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_oracle_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let filtered = !template.parameters.is_empty();
    let large = template.limit > 1000;
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if filtered { "filtered" } else { "table" },
        effect: "remote_read",
        level: if large && !filtered {
            "high"
        } else if large || !filtered {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: if filtered {
            vec!["parameterized_table_read"]
        } else {
            vec!["no_parameter_filter"]
        },
        limitations: vec![
            "oracle_planner_cost_and_row_distribution_are_not_predicted",
            "offset_pages_are_distinct_snapshots_and_require_a_unique_sort_key",
            "read_query_requires_a_database_read_only_login",
        ],
    }
}

pub fn analyze_cassandra(template: &CassandraTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_cassandra_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "partition",
        effect: "remote_read",
        level: if template.limit > 1000 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: vec!["prepared_partition_key_read"],
        limitations: vec![
            "cassandra_replication_and_row_distribution_are_not_predicted",
            "quorum_read_does_not_prove_the_age_of_concurrent_writes",
        ],
    }
}

pub fn analyze_dynamodb(template: &DynamoTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_dynamodb_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "partition",
        effect: "remote_read",
        level: if template.limit > 1000 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: vec!["strongly_consistent_partition_query"],
        limitations: vec![
            "dynamodb_consumed_capacity_and_item_distribution_are_not_predicted",
            "strongly_consistent_pages_do_not_form_a_snapshot",
        ],
    }
}

pub fn analyze_sqlite(template: &SqliteTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_sqlite_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let filtered = !template.parameters.is_empty();
    let large = template.limit > 1000;
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if filtered { "filtered" } else { "table" },
        effect: "local_file_read",
        level: if large && !filtered {
            "high"
        } else if large || !filtered {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: if filtered {
            vec!["parameterized_file_read"]
        } else {
            vec!["no_parameter_filter"]
        },
        limitations: vec![
            "sqlite_query_cost_and_row_distribution_are_not_predicted",
            "approved_external_file_must_remain_outside_the_private_data_directory",
        ],
    }
}

pub fn analyze_key_value(template: &KeyValueTemplate, protocol: Protocol) -> RiskReport {
    if !template.valid(protocol) {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_key_value_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "fixed_key_prefix",
        effect: "remote_read",
        level: if template.max_keys > 8 || template.max_value_bytes > 8192 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: vec!["bounded_key_lookup"],
        limitations: vec![
            "local_cancel_does_not_confirm_remote_interruption",
            "key_lookup_cost_and_value_sensitivity_are_not_predicted",
        ],
    }
}

pub fn analyze_elasticsearch(template: &ElasticsearchTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_elasticsearch_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let aggregate = template.terms.is_some();
    let filtered = !template.parameters.is_empty();
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if filtered { "filtered_index" } else { "index" },
        effect: "remote_search",
        level: if aggregate || !filtered || template.from > 500 {
            "high"
        } else {
            "medium"
        },
        classified: true,
        reasons: if aggregate {
            vec!["terms_aggregation"]
        } else if filtered {
            vec!["bounded_index_page"]
        } else {
            vec!["unfiltered_index_search"]
        },
        limitations: vec![
            "query_cost_depends_on_index_and_shards",
            "terms_buckets_may_be_partial",
            "from_size_pagination_has_no_snapshot_consistency",
        ],
    }
}

pub fn analyze_graphql(template: &GraphQlTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_graphql_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "root_field",
        effect: "remote_query",
        level: if template.limit > 100 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: vec!["bounded_generated_query"],
        limitations: vec![
            "resolver_side_effects_and_cost_cannot_be_verified",
            "remote_server_must_enforce_the_requested_limit",
        ],
    }
}

pub fn analyze_soap(template: &SoapTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_soap_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "soap_action",
        effect: "remote_call",
        level: "high",
        classified: true,
        reasons: vec!["declared_soap_action_and_bounded_response"],
        limitations: vec![
            "soap_action_side_effects_cannot_be_verified",
            "remote_service_must_enforce_the_requested_limit",
        ],
    }
}

pub fn analyze_grpc(template: &GrpcTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_grpc_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    RiskReport {
        version: 1,
        capacity: "read",
        scope: "versioned_rpc",
        effect: "remote_call",
        level: "medium",
        classified: true,
        reasons: vec!["versioned_unary_protobuf_read"],
        limitations: vec![
            "rpc_method_side_effects_cannot_be_verified",
            "remote_service_must_enforce_the_requested_limit",
        ],
    }
}

pub fn analyze_mongo(template: &MongoTemplate) -> RiskReport {
    if !template.valid() {
        return RiskReport {
            version: 1,
            capacity: "unknown",
            scope: "unknown",
            effect: "unknown",
            level: "unclassified",
            classified: false,
            reasons: vec!["unsupported_mongo_template"],
            limitations: vec!["unclassified_operations_require_explicit_policy_review"],
        };
    }
    let aggregate = template.count_by.is_some();
    let filtered = !template.parameters.is_empty();
    RiskReport {
        version: 1,
        capacity: "read",
        scope: if filtered { "filtered" } else { "collection" },
        effect: "remote_read",
        level: if aggregate || (template.limit > 1000 && !filtered) {
            "high"
        } else if !filtered || template.limit > 1000 {
            "medium"
        } else {
            "low"
        },
        classified: true,
        reasons: if aggregate {
            vec!["bounded_aggregation"]
        } else if filtered {
            vec!["parameterized_collection_read"]
        } else {
            vec!["no_parameter_filter"]
        },
        limitations: vec![
            "mongo_index_selectivity_and_collection_cost_are_not_predicted",
            "aggregate_count_covers_only_the_declared_scan_limit",
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    #[test]
    fn classifies_scope_without_authorizing() {
        let template = ReadTemplate {
            table: "orders".into(),
            columns: vec!["id".into()],
            aliases: BTreeMap::new(),
            parameters: vec![],
            limit: 10_000,
            max_runtime_seconds: 86_400,
            transform_version: 1,
            transform: Transform::Rows,
        };
        assert_eq!(analyze("postgres", &template).level, "high");
        assert!(!analyze("unknown", &template).classified);
    }
}
