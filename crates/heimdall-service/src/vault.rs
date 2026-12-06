use base64::{engine::general_purpose::STANDARD, Engine};
use chacha20poly1305::{
    aead::{Aead, AeadCore, KeyInit, OsRng, Payload},
    XChaCha20Poly1305, XNonce,
};
use rusqlite::{params, OptionalExtension};
use std::{env, error::Error, fs, path::Path};
use zeroize::Zeroizing;

const CANARY: &[u8] = b"heimdall-vault-v1";
pub const KEY_VERSION: i64 = 1;

pub struct Vault {
    key: Zeroizing<[u8; 32]>,
}

impl Vault {
    pub fn from_env() -> Result<Self, Box<dyn Error + Send + Sync>> {
        let encoded = if let Ok(path) = env::var("HEIMDALL_MASTER_KEY_FILE") {
            let path = Path::new(&path);
            check_key_file(path)?;
            fs::read_to_string(path)?
        } else {
            env::var("HEIMDALL_MASTER_KEY_B64")
                .map_err(|_| "set HEIMDALL_MASTER_KEY_FILE or HEIMDALL_MASTER_KEY_B64")?
        };
        let encoded = Zeroizing::new(encoded);
        let bytes = Zeroizing::new(STANDARD.decode(encoded.trim())?);
        let key: [u8; 32] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| "master key must decode to exactly 32 bytes")?;
        Ok(Self {
            key: Zeroizing::new(key),
        })
    }

    /// Generate a new master key into a private file that must not exist yet.
    pub fn create_key_file(path: &Path) -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut key = Zeroizing::new([0u8; 32]);
        chacha20poly1305::aead::rand_core::RngCore::fill_bytes(&mut OsRng, key.as_mut());
        let encoded = Zeroizing::new(STANDARD.encode(key.as_ref()));
        write_private(path, encoded.as_bytes())?;
        Ok(())
    }

    pub fn from_key(key: [u8; 32]) -> Self {
        Self {
            key: Zeroizing::new(key),
        }
    }

    pub fn encrypt(&self, secret_id: &str, plaintext: &[u8]) -> Result<Vec<u8>, &'static str> {
        let cipher = XChaCha20Poly1305::new((&*self.key).into());
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let encrypted = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad: secret_id.as_bytes(),
                },
            )
            .map_err(|_| "vault encryption failed")?;
        let mut blob = Vec::with_capacity(nonce.len() + encrypted.len());
        blob.extend_from_slice(&nonce);
        blob.extend_from_slice(&encrypted);
        Ok(blob)
    }

    pub fn decrypt(
        &self,
        secret_id: &str,
        blob: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, &'static str> {
        if blob.len() < 24 + 16 {
            return Err("vault ciphertext invalid");
        }
        let cipher = XChaCha20Poly1305::new((&*self.key).into());
        let nonce = XNonce::from_slice(&blob[..24]);
        let plaintext = cipher
            .decrypt(
                nonce,
                Payload {
                    msg: &blob[24..],
                    aad: secret_id.as_bytes(),
                },
            )
            .map_err(|_| "vault decryption failed")?;
        Ok(Zeroizing::new(plaintext))
    }

    pub fn verify_or_initialize(
        &self,
        db: &crate::db::Database,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let connection = db.connect()?;
        let existing: Option<(i64, Vec<u8>)> = connection
            .query_row(
                "SELECT key_version, encrypted_canary FROM vault_metadata WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        match existing {
            Some((KEY_VERSION, blob)) => {
                let cleartext = self
                    .decrypt("vault-canary", &blob)
                    .map_err(|_| "master key does not match the vault")?;
                if cleartext.as_slice() != CANARY {
                    return Err("master key does not match the vault".into());
                }
            }
            Some(_) => return Err("unsupported vault key version".into()),
            None => {
                let blob = self.encrypt("vault-canary", CANARY)?;
                connection.execute(
                    "INSERT INTO vault_metadata(id, key_version, encrypted_canary) VALUES (1, ?1, ?2)",
                    params![KEY_VERSION, blob],
                )?;
            }
        }
        Ok(())
    }
}

/// Create a new file readable only by the current user (mode 0600, or a
/// protected owner-only DACL on Windows) and write `contents` to it.
pub fn write_private(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    let result = (|| {
        #[cfg(windows)]
        crate::winsec::restrict_to_owner(path)?;
        file.write_all(contents)?;
        file.sync_all()
    })();
    if result.is_err() {
        drop(file);
        let _ = fs::remove_file(path);
    }
    result
}

#[cfg(unix)]
fn check_key_file(path: &Path) -> Result<(), Box<dyn Error + Send + Sync>> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err("master key file must be a private regular file (mode 0600)".into());
    }
    Ok(())
}

/// Windows enforces the private DACL instead of only checking a Unix mode.
#[cfg(windows)]
fn check_key_file(path: &Path) -> Result<(), Box<dyn Error + Send + Sync>> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err("master key file must be a regular file".into());
    }
    Ok(crate::winsec::restrict_to_owner(path)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ciphertext_is_bound_to_reference_and_key() {
        let vault = Vault::from_key([7; 32]);
        let secret = b"heimdall-synthetic-secret";
        let blob = vault.encrypt("secret-a", secret).unwrap();
        assert!(!blob.windows(secret.len()).any(|window| window == secret));
        assert_eq!(vault.decrypt("secret-a", &blob).unwrap().as_slice(), secret);
        assert!(vault.decrypt("secret-b", &blob).is_err());
        assert!(Vault::from_key([8; 32]).decrypt("secret-a", &blob).is_err());
    }

    #[test]
    fn wrong_master_key_blocks_existing_vault() {
        let root = tempfile::tempdir().unwrap();
        let db = crate::db::Database::initialize(root.path().join("data")).unwrap();
        Vault::from_key([7; 32]).verify_or_initialize(&db).unwrap();
        assert!(Vault::from_key([8; 32]).verify_or_initialize(&db).is_err());
    }

    #[test]
    fn created_key_file_is_private_and_never_overwritten() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("master.key");
        Vault::create_key_file(&path).unwrap();
        check_key_file(&path).unwrap();
        let bytes = STANDARD
            .decode(fs::read_to_string(&path).unwrap().trim())
            .unwrap();
        assert_eq!(bytes.len(), 32);
        assert!(Vault::create_key_file(&path).is_err());
    }
}
