//! Password sign-in for the console's single local user.
//!
//! The first operator to set a password owns the console. Signing in returns a 12-hour token
//! for that operator; the vault and every console action stay behind it. Repeated failures
//! lock sign-in for a growing delay and, when the owner opts in, erase Heimdall's data.

use crate::store::{insert_token_for, IssuedToken, Principal, Store, StoreError};
use argon2::password_hash::{
    rand_core::OsRng, PasswordHash, PasswordHasher, PasswordVerifier, SaltString,
};
use argon2::Argon2;
use heimdall_domain::{IdentityKind, Role};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

/// Failed sign-ins allowed before each further attempt waits 1, 2, 4 … up to 60 minutes.
const FREE_ATTEMPTS: i64 = 5;
/// Tables a wipe keeps: schema, vault canary, dispatch switch and the operator identities
/// (the desktop app signs in with the operator token). Every other table is emptied.
const KEPT_TABLES: [&str; 6] = [
    "schema_migrations",
    "vault_metadata",
    "dispatch_control",
    "identities",
    "identity_roles",
    "auth_tokens",
];

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

fn valid_password(password: &str) -> bool {
    (8..=256).contains(&password.chars().count())
}

/// Up to 100 characters that do not spell out the password (ignoring case and spaces).
fn valid_hint(hint: &str, password: &str) -> bool {
    let squash = |text: &str| -> String {
        text.chars()
            .filter(|c| !c.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect()
    };
    hint.chars().count() <= 100 && !squash(hint).contains(&squash(password))
}

fn hash(password: &str) -> Result<String, StoreError> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(internal)
}

fn matches(password: &str, stored: &str) -> bool {
    PasswordHash::new(stored).is_ok_and(|parsed| {
        Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok()
    })
}

/// What the sign-in screen may show before anyone signs in.
#[derive(Debug, Serialize)]
pub struct SignInState {
    pub password_set: bool,
    /// Seconds until sign-in unlocks, while locked.
    pub retry_after: Option<i64>,
    pub failed_attempts: i64,
    /// Consecutive failures that erase all data, when enabled.
    pub wipe_after: Option<i64>,
    /// The owner's reminder. Anyone who reaches the sign-in screen can read it.
    pub hint: Option<String>,
}

impl Store {
    pub fn sign_in_state(&self) -> Result<SignInState, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let row = db
            .query_row(
                "SELECT failed_attempts, wipe_after, CASE WHEN locked_until > datetime('now') THEN CAST((julianday(locked_until) - julianday('now')) * 86400 AS INTEGER) + 1 END, hint FROM console_password WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(internal)?;
        Ok(match row {
            Some((failed_attempts, wipe_after, retry_after, hint)) => SignInState {
                password_set: true,
                retry_after,
                failed_attempts,
                wipe_after,
                hint,
            },
            None => SignInState {
                password_set: false,
                retry_after: None,
                failed_attempts: 0,
                wipe_after: None,
                hint: None,
            },
        })
    }

    /// Set the first password (any administrator) or change it (its owner, with the current
    /// one, to a different one). A change ends every password session, including the caller's.
    /// The optional hint replaces the previous one and must not contain the password.
    pub fn set_password(
        &self,
        actor: &Principal,
        current: Option<String>,
        new: String,
        hint: Option<String>,
    ) -> Result<(), StoreError> {
        let (current, new) = (current.map(Zeroizing::new), Zeroizing::new(new));
        if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let hint = hint
            .map(|hint| hint.trim().to_owned())
            .filter(|hint| !hint.is_empty());
        if !valid_password(&new) || hint.as_deref().is_some_and(|hint| !valid_hint(hint, &new)) {
            return Err(StoreError::Invalid);
        }
        let db = self.db.connect().map_err(internal)?;
        let existing: Option<(String, String)> = db
            .query_row(
                "SELECT identity_id,password_hash FROM console_password WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(internal)?;
        if let Some((owner, stored)) = existing {
            let confirmed = current
                .as_deref()
                .is_some_and(|current| matches(current, &stored));
            if owner != actor.id || !confirmed {
                return Err(StoreError::Forbidden);
            }
            if matches(&new, &stored) {
                return Err(StoreError::Invalid);
            }
        }
        let hashed = hash(&new)?;
        db.execute("INSERT INTO console_password(id,identity_id,password_hash,hint) VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE SET password_hash=excluded.password_hash,hint=excluded.hint,changed_at=CURRENT_TIMESTAMP,failed_attempts=0,locked_until=NULL", params![actor.id, hashed, hint]).map_err(internal)?;
        end_password_sessions(&db)
    }

    /// A 12-hour console token when the password matches; `Forbidden` otherwise and
    /// `RepeatedOperation` while sign-in is locked.
    pub fn login(&self, password: String) -> Result<IssuedToken, StoreError> {
        let password = Zeroizing::new(password);
        let db = self.db.connect().map_err(internal)?;
        // Count the attempt (and lock from the fifth on) before checking it, so parallel
        // guesses cannot outrun the lockout. A correct password clears both below.
        let row: Option<(String, String, i64, Option<i64>)> = db
            .query_row(
                "UPDATE console_password SET failed_attempts = failed_attempts + 1, locked_until = CASE WHEN failed_attempts + 1 >= ?1 THEN datetime('now', '+' || min(1 << min(failed_attempts + 1 - ?1, 6), 60) || ' minutes') END WHERE id = 1 AND (locked_until IS NULL OR locked_until <= datetime('now')) AND identity_id IN (SELECT id FROM identities WHERE revoked_at IS NULL) RETURNING identity_id, password_hash, failed_attempts, wipe_after",
                [FREE_ATTEMPTS],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(internal)?;
        let Some((identity, stored, failed, wipe_after)) = row else {
            let locked: Option<bool> = db
                .query_row(
                    "SELECT locked_until > datetime('now') FROM console_password WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(internal)?
                .flatten();
            return Err(if locked == Some(true) {
                StoreError::RepeatedOperation
            } else {
                StoreError::Forbidden
            });
        };
        if valid_password(&password) && matches(&password, &stored) {
            db.execute(
                "UPDATE console_password SET failed_attempts=0, locked_until=NULL WHERE id=1",
                [],
            )
            .map_err(internal)?;
            let issued = insert_token_for(&db, &identity, "+12 hours")?;
            db.execute("UPDATE auth_tokens SET console=1 WHERE id=?1", [&issued.id])
                .map_err(internal)?;
            return Ok(issued);
        }
        drop(db);
        if wipe_after.is_some_and(|limit| failed >= limit) {
            tracing::warn!(
                failed,
                "console sign-in failures reached the wipe threshold"
            );
            self.wipe()?;
        }
        Err(StoreError::Forbidden)
    }

    /// Revoke the token the caller signed in with.
    pub fn logout(&self, token: &str) -> Result<(), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        db.execute(
            "UPDATE auth_tokens SET revoked_at=CURRENT_TIMESTAMP WHERE token_hash=?1 AND revoked_at IS NULL",
            [Sha256::digest(token.as_bytes()).as_slice()],
        )
        .map_err(internal)?;
        Ok(())
    }

    /// Forget the password and end its sessions so the desktop app asks for a new one (CLI).
    pub fn reset_password(&self) -> Result<(), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        db.execute("DELETE FROM console_password", [])
            .map_err(internal)?;
        end_password_sessions(&db)
    }

    /// Turn the erase-after-failures protection on (5–100 failures) or off, with the password.
    pub fn set_wipe_after(
        &self,
        actor: &Principal,
        password: String,
        wipe_after: Option<i64>,
    ) -> Result<(), StoreError> {
        if wipe_after.is_some_and(|limit| !(5..=100).contains(&limit)) {
            return Err(StoreError::Invalid);
        }
        self.confirm(actor, password)?;
        let db = self.db.connect().map_err(internal)?;
        db.execute(
            "UPDATE console_password SET wipe_after=?1 WHERE id=1",
            [wipe_after],
        )
        .map_err(internal)?;
        Ok(())
    }

    /// Erase everything on the owner's request, after confirming the password.
    pub fn wipe_with_password(
        &self,
        actor: &Principal,
        password: String,
    ) -> Result<(), StoreError> {
        self.confirm(actor, password)?;
        tracing::warn!(actor = %actor.id, "console owner erased all data");
        self.wipe()
    }

    fn confirm(&self, actor: &Principal, password: String) -> Result<(), StoreError> {
        let password = Zeroizing::new(password);
        if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let db = self.db.connect().map_err(internal)?;
        let stored: Option<String> = db
            .query_row(
                "SELECT password_hash FROM console_password WHERE id=1 AND identity_id=?1",
                [&actor.id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        if stored.is_some_and(|stored| matches(&password, &stored)) {
            Ok(())
        } else {
            Err(StoreError::Forbidden)
        }
    }

    /// Back to first launch: delete connections, variables and secrets, operations, requests,
    /// results, audit, access tokens and the password. Only the operator identity and its
    /// desktop token stay, so the desktop app can ask for a new password.
    fn wipe(&self) -> Result<(), StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        // Zero deleted content instead of leaving it in free pages.
        db.execute_batch("PRAGMA secure_delete = ON")
            .map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        tx.execute_batch("PRAGMA defer_foreign_keys = ON")
            .map_err(internal)?;
        let triggers = names(
            &tx,
            "SELECT name, sql FROM sqlite_master WHERE type='trigger'",
        )?;
        let tables = names(
            &tx,
            "SELECT name, '' FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        )?;
        // The append-only triggers would refuse the deletes; they come back unchanged below.
        for (name, _) in &triggers {
            tx.execute_batch(&format!("DROP TRIGGER \"{name}\""))
                .map_err(internal)?;
        }
        for (table, _) in tables
            .iter()
            .filter(|(table, _)| !KEPT_TABLES.contains(&table.as_str()))
        {
            tx.execute_batch(&format!("DELETE FROM \"{table}\""))
                .map_err(internal)?;
        }
        tx.execute_batch(
            "DELETE FROM auth_tokens WHERE console = 1 OR identity_id IN (SELECT id FROM identities WHERE kind = 'agent');
             DELETE FROM identity_roles WHERE identity_id IN (SELECT id FROM identities WHERE kind = 'agent');
             DELETE FROM identities WHERE kind = 'agent';
             UPDATE dispatch_control SET suspended = 0, actor_id = NULL;",
        )
        .map_err(internal)?;
        for (_, sql) in &triggers {
            tx.execute_batch(sql).map_err(internal)?;
        }
        tx.commit().map_err(internal)?;
        // ponytail: best effort; a reader holding the database open can make these wait or fail,
        // and secure_delete has already zeroed the deleted rows.
        let _ = db.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);");
        self.erase_exports();
        Ok(())
    }
}

fn end_password_sessions(db: &rusqlite::Connection) -> Result<(), StoreError> {
    db.execute(
        "UPDATE auth_tokens SET revoked_at=CURRENT_TIMESTAMP WHERE console=1 AND revoked_at IS NULL",
        [],
    )
    .map_err(internal)?;
    Ok(())
}

fn names(db: &rusqlite::Connection, sql: &str) -> Result<Vec<(String, String)>, StoreError> {
    let mut statement = db.prepare(sql).map_err(internal)?;
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(internal)?;
    rows.collect::<Result<_, _>>().map_err(internal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::vault::Vault;
    use std::sync::Arc;

    /// A store, its administrator and the bootstrap (desktop) token.
    fn store() -> (tempfile::TempDir, Store, Principal, String) {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::initialize(root.path().join("data")).unwrap());
        let vault = Arc::new(Vault::from_key([3; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Store::new(db, vault);
        let desktop = store.bootstrap_admin().unwrap().value;
        let admin = store.authenticate(&desktop).unwrap().unwrap();
        (root, store, admin, desktop)
    }

    #[test]
    fn password_sign_in_issues_a_revocable_operator_token() {
        let (_root, store, admin, desktop) = store();
        assert!(!store.sign_in_state().unwrap().password_set);
        assert!(matches!(
            store.login("whatever1".into()),
            Err(StoreError::Forbidden)
        ));
        store
            .set_password(&admin, None, "first-pass".into(), None)
            .unwrap();
        assert!(store.sign_in_state().unwrap().password_set);
        assert!(store.sign_in_state().unwrap().hint.is_none());
        let first = store.login("first-pass".into()).unwrap();
        assert!(matches!(
            store.set_password(
                &admin,
                Some("wrong-pass".into()),
                "second-pass".into(),
                None
            ),
            Err(StoreError::Forbidden)
        ));
        assert!(matches!(
            store.set_password(&admin, Some("first-pass".into()), "first-pass".into(), None),
            Err(StoreError::Invalid)
        ));
        store
            .set_password(
                &admin,
                Some("first-pass".into()),
                "second-pass".into(),
                Some("  segunda  ".into()),
            )
            .unwrap();
        assert_eq!(
            store.sign_in_state().unwrap().hint.as_deref(),
            Some("segunda")
        );
        assert!(matches!(
            store.set_password(
                &admin,
                Some("second-pass".into()),
                "third-pass".into(),
                Some("third-pass".into())
            ),
            Err(StoreError::Invalid)
        ));
        // The change ends password sessions; the bootstrap (desktop) token keeps working.
        assert!(store.authenticate(&first.value).unwrap().is_none());
        assert!(store.authenticate(&desktop).unwrap().is_some());
        assert!(matches!(
            store.login("first-pass".into()),
            Err(StoreError::Forbidden)
        ));
        let issued = store.login("second-pass".into()).unwrap();
        let signed_in = store.authenticate(&issued.value).unwrap().unwrap();
        assert_eq!(signed_in.id, admin.id);
        store.logout(&issued.value).unwrap();
        assert!(store.authenticate(&issued.value).unwrap().is_none());
        store.reset_password().unwrap();
        assert!(!store.sign_in_state().unwrap().password_set);
    }

    #[test]
    fn failures_lock_sign_in_and_can_erase_everything() {
        let (_root, store, admin, desktop) = store();
        store
            .set_password(&admin, None, "right-pass".into(), None)
            .unwrap();
        assert!(matches!(
            store.set_wipe_after(&admin, "right-pass".into(), Some(4)),
            Err(StoreError::Invalid)
        ));
        assert!(matches!(
            store.set_wipe_after(&admin, "wrong-pass".into(), Some(6)),
            Err(StoreError::Forbidden)
        ));
        store
            .set_wipe_after(&admin, "right-pass".into(), Some(6))
            .unwrap();
        for _ in 0..4 {
            assert!(matches!(
                store.login("wrong-pass".into()),
                Err(StoreError::Forbidden)
            ));
        }
        assert!(store.sign_in_state().unwrap().retry_after.is_none());
        // The fifth failure locks; even the right password waits.
        assert!(store.login("wrong-pass".into()).is_err());
        let state = store.sign_in_state().unwrap();
        assert_eq!((state.failed_attempts, state.wipe_after), (5, Some(6)));
        assert!(state
            .retry_after
            .is_some_and(|seconds| seconds > 0 && seconds <= 61));
        assert!(matches!(
            store.login("right-pass".into()),
            Err(StoreError::RepeatedOperation)
        ));
        // Skip the wait, then the sixth failure erases the data.
        let db = store.db.connect().unwrap();
        db.execute("UPDATE console_password SET locked_until=NULL", [])
            .unwrap();
        // Real data to erase: an agent, a connection with its password and a variable,
        // and an append-only audit row.
        store
            .create_identity(IdentityKind::Agent, "Codex".into(), vec![Role::Execute])
            .unwrap();
        let endpoint = crate::store::PgEndpoint {
            host: "127.0.0.1".into(),
            port: 5432,
            database: "app".into(),
            username: "app".into(),
            ssl_mode: None,
        };
        let connection = store
            .create_connection(&admin, "App".into(), endpoint, "pw".into())
            .unwrap();
        store
            .set_variable(&admin, &connection.id, "API_KEY", "s3cret".into())
            .unwrap();
        let count = |sql: &str| -> i64 { db.query_row(sql, [], |row| row.get(0)).unwrap() };
        assert!(count("SELECT count(*) FROM audit_events") > 0);
        assert!(matches!(
            store.login("wrong-pass".into()),
            Err(StoreError::Forbidden)
        ));
        assert!(!store.sign_in_state().unwrap().password_set);
        for table in [
            "connections",
            "secret_refs",
            "connection_variables",
            "audit_events",
            "policies",
        ] {
            assert_eq!(
                count(&format!("SELECT count(*) FROM {table}")),
                0,
                "{table}"
            );
        }
        assert_eq!(
            count("SELECT count(*) FROM identities WHERE kind='agent'"),
            0
        );
        // The operator still authenticates and can start over; triggers are back.
        assert!(store.authenticate(&desktop).unwrap().is_some());
        let triggers: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='trigger'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(triggers > 0);
        store
            .set_password(&admin, None, "fresh-pass".into(), None)
            .unwrap();
        assert!(matches!(
            store.wipe_with_password(&admin, "nope-nope".into()),
            Err(StoreError::Forbidden)
        ));
        store
            .wipe_with_password(&admin, "fresh-pass".into())
            .unwrap();
        assert!(!store.sign_in_state().unwrap().password_set);
    }

    #[test]
    fn hashes_verify_only_the_same_password() {
        let stored = hash("correct horse").unwrap();
        assert!(stored.starts_with("$argon2id$"));
        assert!(matches("correct horse", &stored));
        assert!(!matches("correct horsE", &stored));
        assert!(!matches("correct horse", "not a hash"));
        assert!(valid_password("12345678") && !valid_password("1234567"));
        assert!(valid_hint("Nome do primeiro gato", "Tom-2019!"));
        assert!(!valid_hint("é tom-2019! mesmo", "Tom-2019!"));
        assert!(!valid_hint("To m-20 19!", "Tom-2019!"));
        assert!(!valid_hint(&"x".repeat(101), "Tom-2019!"));
    }
}
