//! Named secrets of a connection and connection settings (tags, restriction).
//!
//! A variable's value lives in the vault like a connection password. Agents and the console
//! only ever see names. A request parameter written as `{"$var": "NAME"}` is stored as that
//! reference and replaced by the value just before the job goes to the worker.

use crate::store::{Principal, Store, StoreError};
use crate::vault::{Vault, KEY_VERSION};
use heimdall_domain::Role;
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Debug, Serialize)]
pub struct VariableView {
    pub name: String,
    pub created_at: String,
}

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

pub fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=64).contains(&bytes.len())
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'_')
}

pub fn valid_tags(tags: &[String]) -> bool {
    tags.len() <= 16
        && tags
            .iter()
            .all(|tag| (1..=32).contains(&tag.chars().count()) && tag.trim() == tag)
}

/// The variable name when `value` is exactly `{"$var": "NAME"}`.
pub fn reference(value: &Value) -> Option<&str> {
    let object = value.as_object()?;
    if object.len() != 1 {
        return None;
    }
    object.get("$var")?.as_str()
}

/// Replace every top-level `{"$var": "NAME"}` parameter with the variable's value (as text).
/// Unknown names are rejected so a typo never reaches the target.
pub(crate) fn resolve(
    db: &rusqlite::Connection,
    vault: &Vault,
    connection_id: &str,
    parameters: &Value,
) -> Result<Value, StoreError> {
    let Some(object) = parameters.as_object() else {
        return Ok(parameters.clone());
    };
    let mut resolved = Value::Object(object.clone());
    substitute(db, vault, connection_id, &mut resolved, 0)?;
    Ok(resolved)
}

/// Replaces every `{"$var": NAME}` inside `value`, at any depth (a free-form command may
/// carry one in a header or a document).
fn substitute(
    db: &rusqlite::Connection,
    vault: &Vault,
    connection_id: &str,
    value: &mut Value,
    depth: usize,
) -> Result<(), StoreError> {
    if depth > 16 {
        return Err(StoreError::Invalid);
    }
    if let Some(name) = reference(value) {
        let row: Option<(String, Vec<u8>, i64)> = db
            .query_row(
                "SELECT s.id,s.encrypted_value,s.key_version FROM connection_variables v JOIN secret_refs s ON s.id=v.secret_ref_id AND s.revoked_at IS NULL WHERE v.connection_id=?1 AND v.name=?2",
                params![connection_id, name],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(internal)?;
        let (secret_id, encrypted, key_version) = row.ok_or(StoreError::Invalid)?;
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let clear = vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let text = String::from_utf8(clear.to_vec()).map_err(|_| StoreError::Unavailable)?;
        *value = Value::String(text);
        return Ok(());
    }
    match value {
        Value::Object(map) => {
            for item in map.values_mut() {
                substitute(db, vault, connection_id, item, depth + 1)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                substitute(db, vault, connection_id, item, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// What an administrator may change on a saved connection; absent fields stay as they are.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionSettings {
    pub tags: Option<Vec<String>>,
    pub restricted: Option<bool>,
    pub notes: Option<String>,
    pub structure_allowed: Option<bool>,
    /// API connections: agents may send only the calls of the list.
    pub calls_only: Option<bool>,
}

/// Longest note, in characters: agents read it on every connection listing.
const MAX_NOTES: usize = 1_000;

impl ConnectionSettings {
    pub fn valid(&self) -> bool {
        self.tags.as_deref().is_none_or(valid_tags)
            && self
                .notes
                .as_deref()
                .is_none_or(|notes| notes.trim().chars().count() <= MAX_NOTES)
    }

    pub fn is_empty(&self) -> bool {
        self.tags.is_none()
            && self.restricted.is_none()
            && self.notes.is_none()
            && self.structure_allowed.is_none()
            && self.calls_only.is_none()
    }
}

impl Store {
    /// Create or replace a variable. Replacing revokes the previous secret.
    pub fn set_variable(
        &self,
        actor: &Principal,
        connection_id: &str,
        name: &str,
        value: String,
    ) -> Result<VariableView, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let value = Zeroizing::new(value);
        if !valid_name(name) || value.is_empty() || value.len() > 4096 {
            return Err(StoreError::Invalid);
        }
        let secret_id = Uuid::new_v4().to_string();
        let encrypted = self
            .vault
            .encrypt(&secret_id, value.as_bytes())
            .map_err(|_| StoreError::Unavailable)?;
        let mut db = self.db.connect().map_err(internal)?;
        // Read-then-write: take the write lock up front, or a concurrent commit fails it with SQLITE_BUSY_SNAPSHOT.
        let tx = db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(internal)?;
        let open: i64 = tx
            .query_row(
                "SELECT count(*) FROM connections WHERE id=?1 AND revoked_at IS NULL",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if open == 0 {
            return Err(StoreError::NotFound);
        }
        tx.execute("UPDATE secret_refs SET revoked_at=CURRENT_TIMESTAMP WHERE id=(SELECT secret_ref_id FROM connection_variables WHERE connection_id=?1 AND name=?2)", params![connection_id, name]).map_err(internal)?;
        tx.execute(
            "INSERT INTO secret_refs(id,encrypted_value,key_version) VALUES (?1,?2,?3)",
            params![secret_id, encrypted, KEY_VERSION],
        )
        .map_err(internal)?;
        tx.execute("INSERT INTO connection_variables(connection_id,name,secret_ref_id) VALUES (?1,?2,?3) ON CONFLICT(connection_id,name) DO UPDATE SET secret_ref_id=excluded.secret_ref_id,created_at=CURRENT_TIMESTAMP", params![connection_id, name, secret_id]).map_err(internal)?;
        connection_event(&tx, &actor.id, connection_id, "connection_variable_set")?;
        let created_at = tx
            .query_row(
                "SELECT created_at FROM connection_variables WHERE connection_id=?1 AND name=?2",
                params![connection_id, name],
                |row| row.get(0),
            )
            .map_err(internal)?;
        tx.commit().map_err(internal)?;
        Ok(VariableView {
            name: name.to_owned(),
            created_at,
        })
    }

    pub fn delete_variable(
        &self,
        actor: &Principal,
        connection_id: &str,
        name: &str,
    ) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db.transaction().map_err(internal)?;
        tx.execute("UPDATE secret_refs SET revoked_at=CURRENT_TIMESTAMP WHERE id=(SELECT secret_ref_id FROM connection_variables WHERE connection_id=?1 AND name=?2)", params![connection_id, name]).map_err(internal)?;
        let removed = tx
            .execute(
                "DELETE FROM connection_variables WHERE connection_id=?1 AND name=?2",
                params![connection_id, name],
            )
            .map_err(internal)?;
        if removed == 0 {
            return Err(StoreError::NotFound);
        }
        connection_event(&tx, &actor.id, connection_id, "connection_variable_deleted")?;
        tx.commit().map_err(internal)
    }

    /// Variable names of a connection the actor may use or approve. Never values.
    pub fn variables(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<Vec<VariableView>, StoreError> {
        self.connection(actor, connection_id)?;
        let db = self.db.connect().map_err(internal)?;
        let mut stmt = db
            .prepare("SELECT name,created_at FROM connection_variables WHERE connection_id=?1 ORDER BY name")
            .map_err(internal)?;
        let rows = stmt
            .query_map([connection_id], |row| {
                Ok(VariableView {
                    name: row.get(0)?,
                    created_at: row.get(1)?,
                })
            })
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        Ok(rows)
    }

    pub fn connection_settings(
        &self,
        actor: &Principal,
        connection_id: &str,
        settings: ConnectionSettings,
    ) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if !settings.valid() {
            return Err(StoreError::Invalid);
        }
        let ConnectionSettings {
            tags,
            restricted,
            notes,
            structure_allowed,
            calls_only,
        } = settings;
        let notes = notes.map(|notes| notes.trim().to_owned());
        let tags_json = tags
            .map(|tags| serde_json::to_string(&tags))
            .transpose()
            .map_err(internal)?;
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db.transaction().map_err(internal)?;
        let changed = tx.execute("UPDATE connections SET tags_json=COALESCE(?2,tags_json),restricted=COALESCE(?3,restricted),notes=COALESCE(?4,notes),structure_allowed=COALESCE(?5,structure_allowed),calls_only=COALESCE(?6,calls_only) WHERE id=?1 AND revoked_at IS NULL", params![connection_id, tags_json, restricted, notes, structure_allowed, calls_only]).map_err(internal)?;
        if changed == 0 {
            return Err(StoreError::NotFound);
        }
        connection_event(&tx, &actor.id, connection_id, "connection_settings_changed")?;
        tx.commit().map_err(internal)
    }

    /// Connections the actor may use, for agents choosing where to send a request.
    pub fn usable_connections(
        &self,
        actor: &Principal,
    ) -> Result<Vec<crate::store::ConnectionRecord>, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let mut stmt = db
            .prepare(
                "SELECT id FROM connections WHERE revoked_at IS NULL ORDER BY name,id LIMIT 200",
            )
            .map_err(internal)?;
        let ids = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        Ok(ids
            .iter()
            .filter_map(|id| self.connection(actor, id).ok())
            .collect())
    }
}

fn connection_event(
    db: &rusqlite::Connection,
    actor_id: &str,
    connection_id: &str,
    kind: &str,
) -> Result<(), StoreError> {
    db.execute(
        "INSERT INTO audit_events(id, correlation_id, actor_id, kind, details_json, connection_id) VALUES (?1, ?2, ?3, ?4, '{}', ?5)",
        params![Uuid::new_v4().to_string(), Uuid::new_v4().to_string(), actor_id, kind, connection_id],
    )
    .map_err(internal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::store::PgEndpoint;
    use heimdall_domain::IdentityKind;
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn variables_expose_names_and_resolve_only_for_the_job() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::initialize(root.path().join("data")).unwrap());
        let vault = Arc::new(Vault::from_key([7; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Store::new(db.clone(), vault.clone());
        let admin_token = store.bootstrap_admin().unwrap();
        let admin = store.authenticate(&admin_token.value).unwrap().unwrap();
        let agent = store
            .create_identity(IdentityKind::Agent, "Codex".into(), vec![Role::Execute])
            .unwrap();
        let agent = store
            .authenticate(&store.issue_token(&agent.id).unwrap().value)
            .unwrap()
            .unwrap();
        let endpoint = PgEndpoint {
            host: "127.0.0.1".into(),
            port: 5432,
            database: "app".into(),
            username: "app".into(),
            ssl_mode: None,
        };
        let connection = store
            .create_connection(&admin, "App (staging)".into(), endpoint, "pw".into())
            .unwrap();
        store
            .connection_settings(
                &admin,
                &connection.id,
                ConnectionSettings {
                    tags: Some(vec!["staging".into()]),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(matches!(
            store.set_variable(&agent, &connection.id, "API_KEY", "s3cr3t".into()),
            Err(StoreError::Forbidden)
        ));
        store
            .set_variable(&admin, &connection.id, "API_KEY", "old".into())
            .unwrap();
        store
            .set_variable(&admin, &connection.id, "API_KEY", "s3cr3t".into())
            .unwrap();

        let listed =
            serde_json::to_string(&store.variables(&agent, &connection.id).unwrap()).unwrap();
        assert!(listed.contains("API_KEY") && !listed.contains("s3cr3t"));
        let usable = store.usable_connections(&agent).unwrap();
        assert_eq!(usable[0].tags, vec!["staging".to_owned()]);

        let sql = db.connect().unwrap();
        let input = json!({"customer_id": 7, "token": {"$var": "API_KEY"}});
        let resolved = resolve(&sql, &vault, &connection.id, &input).unwrap();
        assert_eq!(resolved, json!({"customer_id": 7, "token": "s3cr3t"}));
        assert!(matches!(
            resolve(
                &sql,
                &vault,
                &connection.id,
                &json!({"x": {"$var": "MISSING"}})
            ),
            Err(StoreError::Invalid)
        ));
        store
            .set_variable(&admin, &connection.id, "OTHER", "x".into())
            .unwrap();
        store
            .delete_variable(&admin, &connection.id, "API_KEY")
            .unwrap();
        assert!(resolve(&sql, &vault, &connection.id, &input).is_err());
        // Revoking the connection revokes its remaining variables too.
        store.revoke_connection(&admin, &connection.id).unwrap();
        let other = json!({"x": {"$var": "OTHER"}});
        assert!(resolve(&sql, &vault, &connection.id, &other).is_err());
    }

    #[test]
    fn names_tags_and_references() {
        assert!(
            valid_name("API_KEY")
                && valid_name("_x1")
                && !valid_name("1A")
                && !valid_name("a-b")
                && !valid_name("")
        );
        assert!(
            valid_tags(&["dev".into(), "produção".into()])
                && !valid_tags(&[" dev".into()])
                && !valid_tags(&["".into()])
        );
        assert_eq!(reference(&json!({"$var": "TOKEN"})), Some("TOKEN"));
        assert_eq!(reference(&json!({"$var": "TOKEN", "x": 1})), None);
        assert_eq!(reference(&json!("TOKEN")), None);
    }
}
