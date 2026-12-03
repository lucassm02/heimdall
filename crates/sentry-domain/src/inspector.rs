//! Fail-closed projection of a database row before it crosses a worker boundary.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_CELL_BYTES: usize = 64 * 1024;
pub const MAX_BATCH_BYTES: usize = 64 * 1024;
pub const MAX_RESULT_BYTES: usize = 1024 * 1024 * 1024;

#[derive(Debug)]
pub struct InspectionError;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResultPolicy {
    /// Empty rules retain the legacy explicit scalar projection. JSON requires explicit paths.
    #[serde(default)]
    pub fields: Vec<FieldRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldRule {
    /// First component is the source column, not its output alias.
    pub path: Vec<String>,
    pub action: FieldAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldAction {
    Allow,
    Mask,
    Remove,
}

impl ResultPolicy {
    pub fn valid(&self) -> bool {
        self.fields.len() <= 128
            && self.fields.iter().all(|rule| {
                !rule.path.is_empty()
                    && rule.path.len() <= 16
                    && rule.path.iter().all(|part| {
                        !part.is_empty()
                            && part.len() <= 128
                            && !part.contains('/')
                            && !part.contains('~')
                    })
            })
            && self.fields.iter().enumerate().all(|(i, rule)| {
                self.fields[..i]
                    .iter()
                    .all(|earlier| earlier.path != rule.path)
            })
    }

    pub fn inspect(
        &self,
        row: &Value,
        columns: &[String],
        aliases: &BTreeMap<String, String>,
    ) -> Result<Value, InspectionError> {
        if !self.valid() || columns.is_empty() {
            return Err(InspectionError);
        }
        let raw = row.as_object().ok_or(InspectionError)?;
        let expected: BTreeSet<&str> = columns
            .iter()
            .map(|source| aliases.get(source).map_or(source.as_str(), String::as_str))
            .collect();
        if expected.len() != columns.len()
            || raw.len() != columns.len()
            || raw.keys().any(|key| !expected.contains(key.as_str()))
        {
            return Err(InspectionError);
        }
        let mut safe = Map::new();
        for source in columns {
            let output = aliases.get(source).unwrap_or(source);
            let value = raw.get(output).ok_or(InspectionError)?;
            let path = vec![source.clone()];
            let projected = self.project(value, &path, 0)?;
            if let Some(projected) = projected {
                safe.insert(output.clone(), projected);
            }
        }
        Ok(Value::Object(safe))
    }

    /// Verify an already projected row at the service boundary. This is idempotent:
    /// applying the policy again must leave every field and value unchanged.
    pub fn validate_safe(
        &self,
        row: &Value,
        columns: &[String],
        aliases: &BTreeMap<String, String>,
    ) -> bool {
        let Some(object) = row.as_object() else {
            return false;
        };
        object.iter().all(|(key, value)| {
            let sources: Vec<_> = columns
                .iter()
                .filter(|source| aliases.get(*source).unwrap_or(*source) == key)
                .collect();
            if sources.len() != 1 {
                return false;
            }
            self.project(value, &[sources[0].to_string()], 0)
                .is_ok_and(|projected| projected.as_ref() == Some(value))
        })
    }

    fn project(
        &self,
        value: &Value,
        path: &[String],
        depth: usize,
    ) -> Result<Option<Value>, InspectionError> {
        if depth > 16 {
            return Err(InspectionError);
        }
        let exact = self.fields.iter().find(|rule| rule.path == path);
        if exact.is_some_and(|rule| rule.action == FieldAction::Remove) {
            return Ok(None);
        }
        // Nulls do not leak the value or the shape of a nested object.
        if value.is_null() {
            return Ok(exact
                .map(|rule| (rule.action != FieldAction::Remove).then_some(Value::Null))
                .unwrap_or_else(|| self.fields.is_empty().then_some(Value::Null)));
        }
        if exact.is_some_and(|rule| rule.action == FieldAction::Mask) {
            return Ok(Some(Value::String("***".into())));
        }
        match value {
            Value::Object(object) => {
                let mut safe = Map::new();
                for (key, nested) in object {
                    let mut nested_path = path.to_vec();
                    nested_path.push(key.clone());
                    if let Some(projected) = self.project(nested, &nested_path, depth + 1)? {
                        safe.insert(key.clone(), projected);
                    }
                }
                Ok((!safe.is_empty()).then_some(Value::Object(safe)))
            }
            Value::Array(_) => Ok(None), // Arrays have ambiguous index provenance.
            Value::String(text) => {
                if text.len() > MAX_CELL_BYTES {
                    return Err(InspectionError);
                }
                Ok((exact.is_some_and(|rule| rule.action == FieldAction::Allow)
                    || (self.fields.is_empty() && depth == 0))
                    .then(|| value.clone()))
            }
            Value::Bool(_) | Value::Number(_) => Ok((exact
                .is_some_and(|rule| rule.action == FieldAction::Allow)
                || (self.fields.is_empty() && depth == 0))
                .then(|| value.clone())),
            Value::Null => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn aliases_json_nulls_and_unexpected_fields_fail_closed() {
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["public_name".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["payload".into(), "safe".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["payload".into(), "secret".into()],
                    action: FieldAction::Remove,
                },
            ],
        };
        let columns = vec!["public_name".into(), "payload".into()];
        let aliases = BTreeMap::from([("public_name".into(), "display".into())]);
        let row = json!({"display":"ok", "payload":{"safe":null,"secret":"SENTINEL","unknown":"SENTINEL"}});
        assert_eq!(
            policy.inspect(&row, &columns, &aliases).unwrap(),
            json!({"display":"ok","payload":{"safe":null}})
        );
        assert!(policy
            .inspect(
                &json!({"display":"ok","payload":{},"surprise":"SENTINEL"}),
                &columns,
                &aliases
            )
            .is_err());
        assert!(policy
            .inspect(
                &json!({"public_name":"SENTINEL","payload":{}}),
                &columns,
                &aliases
            )
            .is_err());
    }

    #[test]
    fn mask_and_cell_limit() {
        let policy = ResultPolicy {
            fields: vec![FieldRule {
                path: vec!["secret".into()],
                action: FieldAction::Mask,
            }],
        };
        let columns = vec!["secret".into()];
        assert_eq!(
            policy
                .inspect(&json!({"secret":"SENTINEL"}), &columns, &BTreeMap::new())
                .unwrap(),
            json!({"secret":"***"})
        );
        assert!(ResultPolicy::default()
            .inspect(
                &json!({"secret":"x".repeat(MAX_CELL_BYTES + 1)}),
                &columns,
                &BTreeMap::new()
            )
            .is_err());
    }
}
