use rusqlite::{backup::Backup, Connection, OpenFlags};
use std::{
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

pub const SCHEMA_VERSION: u32 = 13;
const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/0001_foundation.sql"),
    include_str!("../migrations/0002_identity_vault.sql"),
    include_str!("../migrations/0003_policy_audit.sql"),
    include_str!("../migrations/0004_worker_execution.sql"),
    include_str!("../migrations/0005_result_inspection.sql"),
    include_str!("../migrations/0006_catalog.sql"),
    include_str!("../migrations/0007_control.sql"),
    include_str!("../migrations/0008_connection_variables.sql"),
    include_str!("../migrations/0009_login_protection.sql"),
    include_str!("../migrations/0010_command_rules.sql"),
    include_str!("../migrations/0011_agent_risk.sql"),
    include_str!("../migrations/0012_patterns_exports.sql"),
    include_str!("../migrations/0013_api_calls.sql"),
];

#[derive(Debug, Clone)]
pub struct Database {
    path: PathBuf,
}

impl Database {
    pub fn initialize(data_dir: PathBuf) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        secure_directory(&data_dir)?;
        let path = data_dir.join("heimdall.db");
        adopt_legacy_database(&data_dir, &path)?;
        secure_file(&path)?;
        let mut connection = Connection::open(&path)?;
        configure_connection(&connection)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        let current: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if current > SCHEMA_VERSION {
            return Err("database schema is newer than this binary".into());
        }
        for (index, sql) in MIGRATIONS.iter().enumerate().skip(current as usize) {
            let version = (index + 1) as u32;
            let transaction = connection.transaction()?;
            transaction.execute_batch(sql)?;
            transaction.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [version],
            )?;
            transaction.pragma_update(None, "user_version", version)?;
            transaction.commit()?;
        }
        Ok(Self { path })
    }

    pub fn check_ready(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let connection = Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version != SCHEMA_VERSION {
            return Err("unexpected database schema version".into());
        }
        let check: String = connection.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
        if check != "ok" {
            return Err("database integrity check failed".into());
        }
        Ok(())
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Write a consistent snapshot while the service may still be reading and writing.
    /// The caller supplies a new destination; partial snapshots are removed on failure.
    pub fn online_backup(
        &self,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(destination)?;
        #[cfg(windows)]
        if let Err(error) = crate::winsec::restrict_to_owner(destination) {
            let _ = fs::remove_file(destination);
            return Err(error.into());
        }
        let result = (|| -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let source = self.connect()?;
            let mut target =
                Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            let backup = Backup::new(&source, &mut target)?;
            backup.run_to_completion(100, Duration::from_millis(10), None)?;
            drop(backup);
            let check: String = target.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
            if check != "ok" {
                return Err("backup integrity check failed".into());
            }
            let version: u32 = target.pragma_query_value(None, "user_version", |row| row.get(0))?;
            if version != SCHEMA_VERSION {
                return Err("backup schema version mismatch".into());
            }
            drop(target);
            // Windows FlushFileBuffers needs a writable handle.
            fs::OpenOptions::new()
                .write(true)
                .open(destination)?
                .sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(destination);
        }
        result
    }

    /// Copy a verified snapshot to a fresh private directory. Never overwrite live data.
    pub fn restore_backup(
        source: &Path,
        data_dir: &Path,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let snapshot = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let check: String = snapshot.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        if check != "ok" {
            return Err("backup integrity check failed".into());
        }
        let version: u32 = snapshot.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > SCHEMA_VERSION || version == 0 {
            return Err("unsupported backup schema version".into());
        }
        drop(snapshot);
        secure_directory(data_dir)?;
        let destination = data_dir.join("heimdall.db");
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&destination)?;
        #[cfg(windows)]
        if let Err(error) = crate::winsec::restrict_to_owner(&destination) {
            drop(file);
            let _ = fs::remove_file(&destination);
            return Err(error.into());
        }
        let result = (|| -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let mut input = fs::File::open(source)?;
            io::copy(&mut input, &mut file)?;
            file.sync_all()?;
            drop(file);
            let database = Self::initialize(data_dir.to_path_buf())?;
            database.check_ready()?;
            // No old worker may resume dispatch from a restored snapshot.
            let connection = database.connect()?;
            connection.execute("UPDATE dispatch_control SET suspended=1,generation=generation+1,changed_at=CURRENT_TIMESTAMP,actor_id=NULL WHERE id=1", [])?;
            Ok(database)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&destination);
        }
        result
    }

    pub fn connect(&self) -> rusqlite::Result<Connection> {
        let connection = Connection::open(&self.path)?;
        configure_connection(&connection)?;
        Ok(connection)
    }
}

fn configure_connection(connection: &Connection) -> rusqlite::Result<()> {
    connection.busy_timeout(Duration::from_secs(1))?;
    connection.pragma_update(None, "foreign_keys", "ON")?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    Ok(())
}

#[cfg(unix)]
pub(crate) fn secure_directory(path: &std::path::Path) -> io::Result<()> {
    use std::os::unix::{fs::DirBuilderExt, fs::PermissionsExt};
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700).create(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_dir()
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "data directory must be a private directory (mode 0700)",
        ));
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn secure_directory(path: &std::path::Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    crate::winsec::restrict_to_owner(path)
}

#[cfg(unix)]
fn secure_file(path: &std::path::Path) -> io::Result<()> {
    use std::os::unix::{fs::OpenOptionsExt, fs::PermissionsExt};
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(path)?;
            if metadata.file_type().is_symlink()
                || !metadata.is_file()
                || metadata.permissions().mode() & 0o077 != 0
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "database file must be private (mode 0600)",
                ));
            }
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(windows)]
fn secure_file(path: &std::path::Path) -> io::Result<()> {
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    crate::winsec::restrict_to_owner(path)
}

/// Installs from before the rename to Heimdall kept their data in `sentry.db`.
/// Move it (with its WAL and shared-memory files) to the new name once.
fn adopt_legacy_database(
    data_dir: &std::path::Path,
    path: &std::path::Path,
) -> std::io::Result<()> {
    let legacy = data_dir.join("sentry.db");
    if path.exists() || !legacy.exists() {
        return Ok(());
    }
    for suffix in ["-wal", "-shm"] {
        let old = data_dir.join(format!("sentry.db{suffix}"));
        if old.exists() {
            fs::rename(&old, data_dir.join(format!("heimdall.db{suffix}")))?;
        }
    }
    fs::rename(&legacy, path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn database_from_before_the_rename_is_kept() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let first = Database::initialize(data.clone()).unwrap();
        drop(first);
        fs::rename(data.join("heimdall.db"), data.join("sentry.db")).unwrap();
        let _ = fs::remove_file(data.join("heimdall.db-wal"));
        let _ = fs::remove_file(data.join("heimdall.db-shm"));
        let reopened = Database::initialize(data.clone()).unwrap();
        reopened.check_ready().unwrap();
        assert!(!data.join("sentry.db").exists());
    }

    #[test]
    fn clean_install_and_restart_keep_schema() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let first = Database::initialize(data.clone()).unwrap();
        first.check_ready().unwrap();
        drop(first);
        let restarted = Database::initialize(data).unwrap();
        restarted.check_ready().unwrap();
        let connection = Connection::open(restarted.path()).unwrap();
        let count: i64 = connection
            .query_row("SELECT count(*) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, i64::from(SCHEMA_VERSION));
    }

    #[test]
    fn online_snapshot_restores_policy_history_and_suspends_dispatch() {
        use crate::{
            store::{PgEndpoint, Store},
            vault::Vault,
        };
        let root = tempfile::tempdir().unwrap();
        let original = Arc::new(Database::initialize(root.path().join("original")).unwrap());
        let vault = Arc::new(Vault::from_key([42; 32]));
        vault.verify_or_initialize(&original).unwrap();
        let store = Store::new(original.clone(), vault.clone());
        let issued = store.bootstrap_admin().unwrap();
        let admin = store.authenticate(&issued.value).unwrap().unwrap();
        let connection = store
            .create_connection(
                &admin,
                "Backup fixture".into(),
                PgEndpoint {
                    host: "127.0.0.1".into(),
                    port: 5432,
                    database: "fixture".into(),
                    username: "reader".into(),
                    ssl_mode: None,
                },
                "synthetic-secret".into(),
            )
            .unwrap();
        let before = original.connect().unwrap();
        let policy_count: i64 = before
            .query_row(
                "SELECT count(*) FROM policies WHERE connection_id=?1",
                [&connection.id],
                |r| r.get(0),
            )
            .unwrap();
        let audit_count: i64 = before
            .query_row("SELECT count(*) FROM audit_events", [], |r| r.get(0))
            .unwrap();
        assert!(policy_count > 0 && audit_count > 0);
        drop(before);
        let snapshot = root.path().join("snapshot.db");
        original.online_backup(&snapshot).unwrap();
        assert!(original.online_backup(&snapshot).is_err());
        let restored = Database::restore_backup(&snapshot, &root.path().join("restored")).unwrap();
        restored.check_ready().unwrap();
        assert!(Vault::from_key([43; 32])
            .verify_or_initialize(&restored)
            .is_err());
        vault.verify_or_initialize(&restored).unwrap();
        let copy = restored.connect().unwrap();
        let restored_policy_count: i64 = copy
            .query_row(
                "SELECT count(*) FROM policies WHERE connection_id=?1",
                [&connection.id],
                |r| r.get(0),
            )
            .unwrap();
        let restored_audit_count: i64 = copy
            .query_row("SELECT count(*) FROM audit_events", [], |r| r.get(0))
            .unwrap();
        let suspended: bool = copy
            .query_row(
                "SELECT suspended FROM dispatch_control WHERE id=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(restored_policy_count, policy_count);
        assert_eq!(restored_audit_count, audit_count);
        assert!(suspended);
        assert!(Database::restore_backup(&snapshot, &root.path().join("restored")).is_err());
    }

    #[test]
    fn upgrades_v2_connections_with_default_policy() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        secure_directory(&data).unwrap();
        let path = data.join("heimdall.db");
        secure_file(&path).unwrap();
        let connection = Connection::open(&path).unwrap();
        configure_connection(&connection).unwrap();
        connection.execute_batch(MIGRATIONS[0]).unwrap();
        connection.execute_batch(MIGRATIONS[1]).unwrap();
        connection
            .execute(
                "INSERT INTO identities(id,kind,display_name) VALUES ('admin','operator','Admin')",
                [],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO secret_refs(id,encrypted_value,key_version) VALUES ('secret',x'00',1)",
                [],
            )
            .unwrap();
        connection.execute("INSERT INTO connections(id,owner_identity_id,kind,endpoint,scope_json,secret_ref_id,name) VALUES ('connection','admin','postgres','{}','{}','secret','Legacy')", []).unwrap();
        connection.pragma_update(None, "user_version", 2).unwrap();
        drop(connection);
        let upgraded = Database::initialize(data).unwrap();
        upgraded.check_ready().unwrap();
        let connection = upgraded.connect().unwrap();
        let count: i64 = connection
            .query_row(
                "SELECT count(*) FROM policies WHERE id='default:connection' AND version=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn upgrades_v5_catalog_without_changing_existing_connections() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        secure_directory(&data).unwrap();
        let path = data.join("heimdall.db");
        secure_file(&path).unwrap();
        let connection = Connection::open(&path).unwrap();
        configure_connection(&connection).unwrap();
        for sql in MIGRATIONS.iter().take(5) {
            connection.execute_batch(sql).unwrap();
        }
        connection.pragma_update(None, "user_version", 5).unwrap();
        drop(connection);
        let upgraded = Database::initialize(data).unwrap();
        upgraded.check_ready().unwrap();
        let db = upgraded.connect().unwrap();
        let version: u32 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let exists: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name='simulation_runs'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(exists, 1);
    }

    #[cfg(unix)]
    #[test]
    fn insecure_directory_blocks_startup() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        fs::create_dir(&data).unwrap();
        fs::set_permissions(&data, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(Database::initialize(data).is_err());
    }
}
