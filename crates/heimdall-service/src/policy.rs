use heimdall_domain::inspector::ResultPolicy;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyClass {
    Preapproved,
    Parameterized,
    Temporary,
    Once,
    Conditional,
    Unknown,
    MandatoryApproval,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicySet {
    pub rules: Vec<PolicyRule>,
    #[serde(default)]
    pub result: ResultPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyRule {
    pub operation_id: String,
    pub revision: Option<i64>,
    pub class: PolicyClass,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    pub valid_until_epoch: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Condition {
    pub parameter: String,
    pub equals: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Authorized,
    AwaitingApproval,
    Denied,
}

impl Decision {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Authorized => "authorized",
            Self::AwaitingApproval => "awaiting_approval",
            Self::Denied => "denied",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Evaluation {
    pub decision: Decision,
    pub reason: &'static str,
    pub valid_until_epoch: Option<i64>,
}

pub fn evaluate(
    policy: &PolicySet,
    operation_id: &str,
    revision: i64,
    parameters: &Value,
    now: i64,
) -> Evaluation {
    let matched: Vec<&PolicyRule> = policy
        .rules
        .iter()
        .filter(|rule| {
            rule.operation_id == operation_id && rule.revision.is_none_or(|value| value == revision)
        })
        .collect();
    if matched
        .iter()
        .any(|rule| rule.class == PolicyClass::Blocked)
    {
        return Evaluation {
            decision: Decision::Denied,
            reason: "blocked",
            valid_until_epoch: None,
        };
    }
    if matched
        .iter()
        .any(|rule| rule.class == PolicyClass::MandatoryApproval)
    {
        return Evaluation {
            decision: Decision::AwaitingApproval,
            reason: "mandatory_approval",
            valid_until_epoch: None,
        };
    }
    if matched.len() > 1 {
        return Evaluation {
            decision: Decision::Denied,
            reason: "ambiguous_rules",
            valid_until_epoch: None,
        };
    }
    let Some(rule) = matched.first() else {
        return Evaluation {
            decision: Decision::AwaitingApproval,
            reason: "unknown",
            valid_until_epoch: None,
        };
    };
    match rule.class {
        PolicyClass::Preapproved | PolicyClass::Parameterized | PolicyClass::Once => Evaluation {
            decision: Decision::Authorized,
            reason: if rule.class == PolicyClass::Once {
                "single_use_allow"
            } else {
                "policy_allow"
            },
            valid_until_epoch: None,
        },
        PolicyClass::Temporary => match rule.valid_until_epoch {
            Some(until) if until > now => Evaluation {
                decision: Decision::Authorized,
                reason: "temporary_allow",
                valid_until_epoch: Some(until),
            },
            _ => Evaluation {
                decision: Decision::Denied,
                reason: "temporary_expired",
                valid_until_epoch: None,
            },
        },
        PolicyClass::Conditional => {
            let passed = !rule.conditions.is_empty()
                && rule.conditions.iter().all(|condition| {
                    parameters.get(&condition.parameter) == Some(&condition.equals)
                });
            Evaluation {
                decision: if passed {
                    Decision::Authorized
                } else {
                    Decision::Denied
                },
                reason: if passed {
                    "condition_met"
                } else {
                    "condition_failed"
                },
                valid_until_epoch: None,
            }
        }
        PolicyClass::Unknown => Evaluation {
            decision: Decision::AwaitingApproval,
            reason: "unknown",
            valid_until_epoch: None,
        },
        PolicyClass::MandatoryApproval | PolicyClass::Blocked => unreachable!(),
    }
}

impl PolicySet {
    pub fn valid(&self) -> bool {
        self.result.valid()
            && self.rules.len() <= 100
            && self.rules.iter().all(|rule| {
                !rule.operation_id.is_empty()
                    && UuidLike::valid(&rule.operation_id)
                    && rule.revision.is_none_or(|value| value > 0)
                    && rule.conditions.len() <= 16
                    && rule.conditions.iter().all(|condition| {
                        !condition.parameter.is_empty()
                            && !condition.equals.is_null()
                            && (condition.equals.is_string()
                                || condition.equals.is_boolean()
                                || condition.equals.is_number())
                    })
                    && match rule.class {
                        PolicyClass::Preapproved
                        | PolicyClass::Parameterized
                        | PolicyClass::Once => {
                            rule.revision.is_some()
                                && rule.conditions.is_empty()
                                && rule.valid_until_epoch.is_none()
                        }
                        PolicyClass::Temporary => {
                            rule.revision.is_some()
                                && rule.valid_until_epoch.is_some()
                                && rule.conditions.is_empty()
                        }
                        PolicyClass::Conditional => {
                            rule.revision.is_some()
                                && !rule.conditions.is_empty()
                                && rule.valid_until_epoch.is_none()
                        }
                        _ => rule.conditions.is_empty() && rule.valid_until_epoch.is_none(),
                    }
            })
            && {
                let mut unique = BTreeSet::new();
                self.rules.iter().all(|rule| {
                    unique.insert((rule.operation_id.as_str(), rule.revision, rule.class as u8))
                })
            }
    }
}

struct UuidLike;
impl UuidLike {
    fn valid(value: &str) -> bool {
        uuid::Uuid::parse_str(value).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn seven_classes_and_collisions() {
        let id = uuid::Uuid::new_v4().to_string();
        let params = serde_json::json!({"tenant": 3});
        let cases = [
            (PolicyClass::Preapproved, Decision::Authorized),
            (PolicyClass::Parameterized, Decision::Authorized),
            (PolicyClass::Temporary, Decision::Authorized),
            (PolicyClass::Once, Decision::Authorized),
            (PolicyClass::Conditional, Decision::Authorized),
            (PolicyClass::Unknown, Decision::AwaitingApproval),
            (PolicyClass::MandatoryApproval, Decision::AwaitingApproval),
            (PolicyClass::Blocked, Decision::Denied),
        ];
        for (class, expected) in cases {
            let rule = PolicyRule {
                operation_id: id.clone(),
                revision: None,
                class,
                conditions: if class == PolicyClass::Conditional {
                    vec![Condition {
                        parameter: "tenant".into(),
                        equals: serde_json::json!(3),
                    }]
                } else {
                    vec![]
                },
                valid_until_epoch: if class == PolicyClass::Temporary {
                    Some(100)
                } else {
                    None
                },
            };
            assert_eq!(
                evaluate(
                    &PolicySet {
                        rules: vec![rule],
                        result: ResultPolicy::default()
                    },
                    &id,
                    1,
                    &params,
                    50
                )
                .decision,
                expected
            );
        }
        let allow = PolicyRule {
            operation_id: id.clone(),
            revision: None,
            class: PolicyClass::Preapproved,
            conditions: vec![],
            valid_until_epoch: None,
        };
        let mut blocked = allow.clone();
        blocked.class = PolicyClass::Blocked;
        assert_eq!(
            evaluate(
                &PolicySet {
                    rules: vec![allow.clone(), blocked],
                    result: ResultPolicy::default(),
                },
                &id,
                1,
                &params,
                50
            )
            .decision,
            Decision::Denied
        );
        let mut approval = allow.clone();
        approval.class = PolicyClass::MandatoryApproval;
        assert_eq!(
            evaluate(
                &PolicySet {
                    rules: vec![allow.clone(), approval],
                    result: ResultPolicy::default(),
                },
                &id,
                1,
                &params,
                50
            )
            .decision,
            Decision::AwaitingApproval
        );
        let mut conditional = allow.clone();
        conditional.class = PolicyClass::Conditional;
        conditional.conditions = vec![Condition {
            parameter: "tenant".into(),
            equals: serde_json::json!(4),
        }];
        assert_eq!(
            evaluate(
                &PolicySet {
                    rules: vec![conditional],
                    result: ResultPolicy::default(),
                },
                &id,
                1,
                &params,
                50
            )
            .decision,
            Decision::Denied
        );
        assert_eq!(
            evaluate(
                &PolicySet {
                    rules: vec![allow.clone(), allow],
                    result: ResultPolicy::default(),
                },
                &id,
                1,
                &params,
                50
            )
            .decision,
            Decision::Denied
        );
        assert_eq!(
            evaluate(
                &PolicySet {
                    rules: vec![],
                    result: ResultPolicy::default()
                },
                &id,
                1,
                &params,
                50
            )
            .decision,
            Decision::AwaitingApproval
        );
        let expired = PolicyRule {
            operation_id: id.clone(),
            revision: Some(1),
            class: PolicyClass::Temporary,
            conditions: vec![],
            valid_until_epoch: Some(50),
        };
        assert_eq!(
            evaluate(
                &PolicySet {
                    rules: vec![expired],
                    result: ResultPolicy::default(),
                },
                &id,
                1,
                &params,
                50
            )
            .decision,
            Decision::Denied
        );
        assert!(!PolicySet {
            rules: vec![PolicyRule {
                operation_id: id,
                revision: None,
                class: PolicyClass::Preapproved,
                conditions: vec![],
                valid_until_epoch: None
            }],
            result: ResultPolicy::default(),
        }
        .valid());
    }
}
