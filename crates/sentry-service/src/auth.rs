//! Password sign-in for the console's single local user.
//!
//! The first operator to set a password owns the console. Signing in returns a 12-hour token
//! for that operator; the vault and every console action stay behind it.

use crate::store::{insert_token_for, IssuedToken, Principal, Store, StoreError};
use argon2::password_hash::{
    rand_core::OsRng, PasswordHash, PasswordHasher, PasswordVerifier, SaltString,
};
use argon2::Argon2;
use rusqlite::{params, OptionalExtension};
use sentry_domain::{IdentityKind, Role};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

fn valid_password(password: &str) -> bool {
    (8..=256).contains(&password.chars().count())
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

impl Store {
    pub fn password_set(&self) -> Result<bool, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let count: i64 = db
            .query_row("SELECT count(*) FROM console_password", [], |row| {
                row.get(0)
            })
            .map_err(internal)?;
        Ok(count > 0)
    }

    /// Set the first password (any administrator) or change it (its owner, with the current one).
    pub fn set_password(
        &self,
        actor: &Principal,
        current: Option<String>,
        new: String,
    ) -> Result<(), StoreError> {
        let (current, new) = (current.map(Zeroizing::new), Zeroizing::new(new));
        if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if !valid_password(&new) {
            return Err(StoreError::Invalid);
        }
        let hashed = hash(&new)?;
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
        }
        db.execute("INSERT INTO console_password(id,identity_id,password_hash) VALUES (1,?1,?2) ON CONFLICT(id) DO UPDATE SET password_hash=excluded.password_hash,changed_at=CURRENT_TIMESTAMP", params![actor.id, hashed]).map_err(internal)?;
        Ok(())
    }

    /// A 12-hour console token when the password matches; `Forbidden` otherwise.
    pub fn login(&self, password: String) -> Result<IssuedToken, StoreError> {
        let password = Zeroizing::new(password);
        let db = self.db.connect().map_err(internal)?;
        let row: Option<(String, String)> = db
            .query_row(
                "SELECT p.identity_id,p.password_hash FROM console_password p JOIN identities i ON i.id=p.identity_id WHERE p.id=1 AND i.revoked_at IS NULL",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(internal)?;
        let (identity, stored) = row.ok_or(StoreError::Forbidden)?;
        if !valid_password(&password) || !matches(&password, &stored) {
            return Err(StoreError::Forbidden);
        }
        insert_token_for(&db, &identity, "+12 hours")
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

    /// Forget the password so the desktop app asks for a new one (CLI recovery).
    pub fn reset_password(&self) -> Result<(), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        db.execute("DELETE FROM console_password", [])
            .map_err(internal)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::vault::Vault;
    use std::sync::Arc;

    #[test]
    fn password_sign_in_issues_a_revocable_operator_token() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::initialize(root.path().join("data")).unwrap());
        let vault = Arc::new(Vault::from_key([3; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Store::new(db, vault);
        let admin = store
            .authenticate(&store.bootstrap_admin().unwrap().value)
            .unwrap()
            .unwrap();
        assert!(!store.password_set().unwrap());
        assert!(matches!(
            store.login("whatever1".into()),
            Err(StoreError::Forbidden)
        ));
        store
            .set_password(&admin, None, "first-pass".into())
            .unwrap();
        assert!(store.password_set().unwrap());
        assert!(matches!(
            store.set_password(&admin, Some("wrong-pass".into()), "second-pass".into()),
            Err(StoreError::Forbidden)
        ));
        store
            .set_password(&admin, Some("first-pass".into()), "second-pass".into())
            .unwrap();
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
        assert!(!store.password_set().unwrap());
    }

    #[test]
    fn hashes_verify_only_the_same_password() {
        let stored = hash("correct horse").unwrap();
        assert!(stored.starts_with("$argon2id$"));
        assert!(matches("correct horse", &stored));
        assert!(!matches("correct horsE", &stored));
        assert!(!matches("correct horse", "not a hash"));
        assert!(valid_password("12345678") && !valid_password("1234567"));
    }
}
