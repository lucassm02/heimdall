use crate::{
    operations::{require_scope, snapshot_valid, ReadTemplate},
    store::{PgEndpoint, Principal, Store, StoreError},
};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use sentry_domain::{ReadOutcome, Role};
use serde::Serialize;
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, Duration};
use uuid::Uuid;
use zeroize::Zeroizing;

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}
fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub struct ReservedJob {
    pub request_id: String,
    pub correlation_id: Uuid,
    pub attempt_id: Uuid,
    pub endpoint: PgEndpoint,
    pub password: Zeroizing<String>,
    pub template: ReadTemplate,
    pub parameters: Value,
    pub deadline_epoch: i64,
}

#[derive(Serialize)]
pub struct ResultData {
    pub id: String,
    pub rows: Vec<Value>,
    pub row_count: usize,
}

#[derive(Serialize)]
pub struct ProgressEvent {
    pub sequence: i64,
    pub id: String,
    pub kind: String,
    pub occurred_at: String,
    pub outcome: Option<String>,
}

fn audit(
    tx: &rusqlite::Connection,
    request_id: &str,
    kind: &str,
    outcome: &str,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO audit_events(id,correlation_id,kind,details_json,connection_id,outcome) SELECT ?1,correlation_id,?2,'{}',connection_id,?3 FROM requests WHERE id=?4",params![Uuid::new_v4().to_string(),kind,outcome,request_id]).map_err(internal)?;
    Ok(())
}

fn audit_execution(
    tx: &rusqlite::Connection,
    attempt: Uuid,
    kind: &str,
    outcome: &str,
    bytes: i64,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO audit_events(id,correlation_id,kind,details_json,connection_id,outcome,volume_bytes,duration_ms) SELECT ?1,r.correlation_id,?2,'{}',r.connection_id,?3,?4,CAST((julianday('now')-julianday(a.started_at))*86400000 AS INTEGER) FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN requests r ON r.id=j.request_id WHERE a.id=?5",params![Uuid::new_v4().to_string(),kind,outcome,bytes,attempt.to_string()]).map_err(internal)?;
    Ok(())
}

impl Store {
    /// Claim and validate inside one short SQLite transaction. No PostgreSQL I/O occurs here.
    pub fn reserve_job(&self, worker_id: &str) -> Result<Option<ReservedJob>, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let candidate: Option<(String, String)> = tx.query_row("SELECT id,request_id FROM jobs WHERE state='ready' AND available_at<=CURRENT_TIMESTAMP ORDER BY available_at,id LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(internal)?;
        let Some((job_id, request_id)) = candidate else {
            return Ok(None);
        };
        if !snapshot_valid(&tx, &self.vault, &request_id)? {
            tx.execute("UPDATE jobs SET state='failed',final_reason='authorization_changed' WHERE id=?1 AND state='ready'",[&job_id]).map_err(internal)?;
            tx.execute(
                "UPDATE requests SET state='failed' WHERE id=?1 AND state='queued'",
                [&request_id],
            )
            .map_err(internal)?;
            audit(&tx, &request_id, "job_rejected", "authorization_changed")?;
            tx.commit().map_err(internal)?;
            return Ok(None);
        }
        let (correlation, endpoint_json, secret_id, encrypted_secret, key_version, definition, encrypted_payload, deadline): (String,String,String,Vec<u8>,i64,String,Vec<u8>,i64) = tx.query_row(
            "SELECT r.correlation_id,c.endpoint,s.id,s.encrypted_value,s.key_version,rev.definition_json,r.protected_payload,r.deadline_epoch FROM requests r JOIN connections c ON c.id=r.connection_id JOIN secret_refs s ON s.id=c.secret_ref_id AND s.revoked_at IS NULL JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision WHERE r.id=?1",[&request_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).map_err(internal)?;
        if key_version != crate::vault::KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: PgEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.is_loopback() {
            tx.execute(
                "UPDATE jobs SET state='failed',final_reason='unsupported_endpoint' WHERE id=?1",
                [&job_id],
            )
            .map_err(internal)?;
            tx.execute(
                "UPDATE requests SET state='failed' WHERE id=?1",
                [&request_id],
            )
            .map_err(internal)?;
            audit(&tx, &request_id, "job_rejected", "unsupported_endpoint")?;
            tx.commit().map_err(internal)?;
            return Ok(None);
        }
        let password = self
            .vault
            .decrypt(&secret_id, &encrypted_secret)
            .map_err(|_| StoreError::Unavailable)?;
        let password = Zeroizing::new(
            String::from_utf8(password.to_vec()).map_err(|_| StoreError::Unavailable)?,
        );
        let parameters = self
            .vault
            .decrypt(&request_id, &encrypted_payload)
            .map_err(|_| StoreError::Unavailable)?;
        let parameters = serde_json::from_slice(&parameters).map_err(internal)?;
        let template = serde_json::from_str(&definition).map_err(internal)?;
        let attempt_id = Uuid::new_v4();
        let until = epoch() + 30;
        let changed = tx.execute("UPDATE jobs SET state='leased',attempt_id=?1,lease_until=datetime('now','+30 seconds') WHERE id=?2 AND state='ready'",params![attempt_id.to_string(),job_id]).map_err(internal)?;
        if changed != 1 {
            return Err(StoreError::Conflict);
        }
        tx.execute(
            "INSERT INTO attempts(id,job_id,worker_id,lease_until_epoch) VALUES (?1,?2,?3,?4)",
            params![attempt_id.to_string(), job_id, worker_id, until],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE requests SET state='executing' WHERE id=?1 AND state='queued'",
            [&request_id],
        )
        .map_err(internal)?;
        audit(&tx, &request_id, "job_reserved", "reserved")?;
        tx.commit().map_err(internal)?;
        Ok(Some(ReservedJob {
            request_id,
            correlation_id: Uuid::parse_str(&correlation).map_err(internal)?,
            attempt_id,
            endpoint,
            password,
            template,
            parameters,
            deadline_epoch: deadline,
        }))
    }

    pub fn mark_dispatched(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let changed = tx.execute("UPDATE attempts SET dispatched_at=CURRENT_TIMESTAMP WHERE id=?1 AND finished_at IS NULL AND dispatched_at IS NULL AND EXISTS(SELECT 1 FROM jobs WHERE attempt_id=?1 AND state='leased' AND request_id=?2)",params![attempt.to_string(),id]).map_err(internal)?;
        if changed == 1 {
            audit(&tx, id, "job_dispatched", "dispatched")?;
        }
        tx.commit().map_err(internal)?;
        Ok(changed == 1)
    }

    pub fn renew_lease(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let changed = tx.execute("UPDATE jobs SET lease_until=datetime('now','+30 seconds') WHERE request_id=?1 AND attempt_id=?2 AND state='leased' AND lease_until>CURRENT_TIMESTAMP",params![id,attempt.to_string()]).map_err(internal)?;
        if changed == 1 {
            tx.execute(
                "UPDATE attempts SET lease_until_epoch=?1 WHERE id=?2",
                params![epoch() + 30, attempt.to_string()],
            )
            .map_err(internal)?;
        }
        tx.commit().map_err(internal)?;
        Ok(changed == 1)
    }

    pub fn cancellation_pending(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let pending: i64 = db.query_row("SELECT count(*) FROM jobs WHERE request_id=?1 AND attempt_id=?2 AND state='leased' AND cancel_requested_at IS NOT NULL",params![id,attempt.to_string()],|r|r.get(0)).map_err(internal)?;
        Ok(pending > 0)
    }

    pub fn cancel_request(&self, actor: &Principal, id: &str) -> Result<(), StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let owner: Option<(String,String,String)> = tx.query_row("SELECT s.agent_id,r.connection_id,r.state FROM requests r JOIN sessions s ON s.id=r.session_id WHERE r.id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
        let Some((agent, connection, state)) = owner else {
            return Err(StoreError::NotFound);
        };
        require_scope(
            &tx,
            actor,
            &connection,
            if actor.id == agent {
                Role::Execute
            } else {
                Role::Approve
            },
        )?;
        if !matches!(state.as_str(), "queued" | "executing") {
            return Err(StoreError::Conflict);
        }
        let changed = tx.execute("UPDATE jobs SET cancel_requested_at=CURRENT_TIMESTAMP WHERE request_id=?1 AND state IN ('ready','leased') AND cancel_requested_at IS NULL",[id]).map_err(internal)?;
        if changed != 1 {
            return Err(StoreError::Conflict);
        }
        audit(&tx, id, "cancellation_requested", "requested")?;
        if state == "queued" {
            tx.execute("UPDATE jobs SET state='cancelled',final_reason='cancelled_before_dispatch' WHERE request_id=?1 AND state='ready'",[id]).map_err(internal)?;
            tx.execute(
                "UPDATE requests SET state='cancelled_confirmed' WHERE id=?1",
                [id],
            )
            .map_err(internal)?;
            audit(&tx, id, "cancelled_confirmed", "not_dispatched")?;
        }
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn finish_attempt(
        &self,
        id: &str,
        attempt: Uuid,
        outcome: ReadOutcome,
        rows: Vec<Value>,
    ) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let current: Option<(String,String)> = tx.query_row("SELECT j.id,r.connection_id FROM jobs j JOIN requests r ON r.id=j.request_id WHERE j.request_id=?1 AND j.attempt_id=?2 AND j.state='leased' AND j.lease_until>CURRENT_TIMESTAMP",params![id,attempt.to_string()],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(internal)?;
        let Some((job_id, connection_id)) = current else {
            return Ok(false);
        };
        let (state, kind) = match outcome {
            ReadOutcome::Completed => ("completed", "completed"),
            ReadOutcome::CancelledConfirmed => ("cancelled_confirmed", "cancelled_confirmed"),
            ReadOutcome::Failed => ("failed", "failed"),
        };
        let mut byte_count = 0_i64;
        if outcome == ReadOutcome::Completed {
            let definition: String = tx.query_row("SELECT rev.definition_json FROM requests r JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision WHERE r.id=?1",[id],|r|r.get(0)).map_err(internal)?;
            let template: ReadTemplate = serde_json::from_str(&definition).map_err(internal)?;
            if rows.len() > template.limit as usize
                || rows.iter().any(|row| {
                    row.as_object().is_none_or(|object| {
                        object.len() != template.columns.len()
                            || object.iter().any(|(key, value)| {
                                !template.columns.contains(key)
                                    || !(value.is_null()
                                        || value.is_boolean()
                                        || value.is_string()
                                        || value.is_number())
                            })
                    })
                })
            {
                return Err(StoreError::Invalid);
            }
            let payload = serde_json::to_vec(&rows).map_err(internal)?;
            if payload.len() > 1_048_576 || rows.len() > 1000 {
                return Err(StoreError::Invalid);
            }
            let encrypted = self
                .vault
                .encrypt(id, &payload)
                .map_err(|_| StoreError::Unavailable)?;
            byte_count = payload.len() as i64;
            tx.execute("INSERT INTO result_metadata(id,connection_id,request_id,summary_json) VALUES (?1,?2,?1,?3)",params![id,connection_id,serde_json::json!({"row_count":rows.len(),"byte_count":payload.len()}).to_string()]).map_err(internal)?;
            tx.execute("INSERT INTO result_payloads(result_id,encrypted_rows,row_count,byte_count) VALUES (?1,?2,?3,?4)",params![id,encrypted,rows.len() as i64,payload.len() as i64]).map_err(internal)?;
        }
        tx.execute(
            "UPDATE jobs SET state=?1,lease_until=NULL,final_reason=?1 WHERE id=?2",
            params![state, job_id],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE attempts SET finished_at=CURRENT_TIMESTAMP,outcome=?1 WHERE id=?2",
            params![state, attempt.to_string()],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE requests SET state=?1 WHERE id=?2",
            params![state, id],
        )
        .map_err(internal)?;
        audit_execution(&tx, attempt, kind, state, byte_count)?;
        tx.commit().map_err(internal)?;
        Ok(true)
    }

    pub fn mark_unknown(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        self.mark_unknown_if(id, attempt, false)
    }

    fn mark_unknown_if(
        &self,
        id: &str,
        attempt: Uuid,
        expired_only: bool,
    ) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let changed = tx.execute("UPDATE jobs SET state='outcome_unknown',final_reason='worker_lost',lease_until=NULL WHERE request_id=?1 AND attempt_id=?2 AND state='leased' AND (?3=0 OR lease_until<=CURRENT_TIMESTAMP)",params![id,attempt.to_string(),expired_only as i64]).map_err(internal)?;
        if changed == 1 {
            tx.execute(
                "UPDATE requests SET state='outcome_unknown' WHERE id=?1",
                [id],
            )
            .map_err(internal)?;
            tx.execute("UPDATE attempts SET finished_at=CURRENT_TIMESTAMP,outcome='outcome_unknown' WHERE id=?1",[attempt.to_string()]).map_err(internal)?;
            audit(&tx, id, "outcome_unknown", "worker_lost")?;
        }
        tx.commit().map_err(internal)?;
        Ok(changed == 1)
    }

    pub fn reconcile_expired(&self) -> Result<usize, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let mut stmt = db.prepare("SELECT request_id,attempt_id FROM jobs WHERE state='leased' AND lease_until<=CURRENT_TIMESTAMP").map_err(internal)?;
        let expired: Vec<(String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(internal)?
            .collect::<Result<_, _>>()
            .map_err(internal)?;
        let mut count = 0;
        for (id, attempt) in expired {
            if self.mark_unknown_if(&id, Uuid::parse_str(&attempt).map_err(internal)?, true)? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// An administrator explicitly resolves an unknown outcome before any new attempt.
    pub fn reconcile_request(
        &self,
        actor: &Principal,
        id: &str,
        retry: bool,
    ) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let connection: String = tx
            .query_row(
                "SELECT connection_id FROM requests WHERE id=?1 AND state='outcome_unknown'",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::Conflict)?;
        require_scope(&tx, actor, &connection, Role::Administer)?;
        if retry {
            tx.execute("UPDATE jobs SET state='ready',available_at=CURRENT_TIMESTAMP,attempt_id=NULL,lease_until=NULL,cancel_requested_at=NULL,final_reason=NULL WHERE request_id=?1 AND state='outcome_unknown'",[id]).map_err(internal)?;
            tx.execute("UPDATE requests SET state='queued' WHERE id=?1", [id])
                .map_err(internal)?;
            audit(&tx, id, "outcome_reconciled", "retry_authorized")?;
        } else {
            tx.execute("UPDATE jobs SET state='failed',final_reason='reconciled_closed' WHERE request_id=?1 AND state='outcome_unknown'",[id]).map_err(internal)?;
            tx.execute("UPDATE requests SET state='failed' WHERE id=?1", [id])
                .map_err(internal)?;
            audit(&tx, id, "outcome_reconciled", "closed")?;
        }
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn result_data(&self, actor: &Principal, id: &str) -> Result<ResultData, StoreError> {
        self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        let encrypted: Vec<u8> = db
            .query_row(
                "SELECT encrypted_rows FROM result_payloads WHERE result_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::NotFound)?;
        let clear = self
            .vault
            .decrypt(id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let rows: Vec<Value> = serde_json::from_slice(&clear).map_err(internal)?;
        Ok(ResultData {
            id: id.into(),
            row_count: rows.len(),
            rows,
        })
    }

    pub fn progress(&self, actor: &Principal, id: &str) -> Result<Vec<ProgressEvent>, StoreError> {
        self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        let mut stmt = db.prepare("SELECT a.rowid,a.id,a.kind,a.occurred_at,a.outcome FROM audit_events a JOIN requests r ON r.correlation_id=a.correlation_id WHERE r.id=?1 ORDER BY a.rowid LIMIT 100").map_err(internal)?;
        let events = stmt
            .query_map([id], |r| {
                Ok(ProgressEvent {
                    sequence: r.get(0)?,
                    id: r.get(1)?,
                    kind: r.get(2)?,
                    occurred_at: r.get(3)?,
                    outcome: r.get(4)?,
                })
            })
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        Ok(events)
    }

    pub fn next_progress(
        &self,
        actor: &Principal,
        id: &str,
        after: i64,
    ) -> Result<Option<ProgressEvent>, StoreError> {
        self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        db.query_row("SELECT a.rowid,a.id,a.kind,a.occurred_at,a.outcome FROM audit_events a JOIN requests r ON r.correlation_id=a.correlation_id WHERE r.id=?1 AND a.rowid>?2 ORDER BY a.rowid LIMIT 1",params![id,after],|r|Ok(ProgressEvent{sequence:r.get(0)?,id:r.get(1)?,kind:r.get(2)?,occurred_at:r.get(3)?,outcome:r.get(4)?})).optional().map_err(internal)
    }
}

pub fn start_dispatchers(store: Arc<Store>, worker_bin: PathBuf) {
    for index in 0..2 {
        let store = store.clone();
        let binary = worker_bin.clone();
        tokio::spawn(async move {
            let worker_id = format!("{}:{index}", Uuid::new_v4());
            loop {
                let claim_store = store.clone();
                let claim_id = worker_id.clone();
                let claim = tokio::task::spawn_blocking(move || {
                    claim_store.reconcile_expired()?;
                    claim_store.reserve_job(&claim_id)
                })
                .await;
                match claim {
                    Ok(Ok(Some(job))) => {
                        let request_id = job.request_id.clone();
                        let attempt = job.attempt_id;
                        let result = crate::worker::run_read(&binary, store.clone(), job).await;
                        if result.is_err() {
                            let failed = store.clone();
                            let _ = tokio::task::spawn_blocking(move || {
                                failed.mark_unknown(&request_id, attempt)
                            })
                            .await;
                        }
                    }
                    Ok(Ok(None)) => sleep(Duration::from_millis(200)).await,
                    _ => sleep(Duration::from_secs(1)).await,
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::Database,
        operations::SubmitInput,
        policy::{PolicyClass, PolicyRule, PolicySet},
        vault::Vault,
    };
    use sentry_domain::{IdentityKind, Role};
    use std::sync::Barrier;

    #[test]
    fn only_one_worker_reserves_and_late_attempt_cannot_finish_retry() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("data");
        let db = Arc::new(Database::initialize(path.clone()).unwrap());
        let vault = Arc::new(Vault::from_key([47; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Arc::new(Store::new(db, vault));
        let admin_token = store.bootstrap_admin().unwrap();
        let admin = store.authenticate(&admin_token.value).unwrap().unwrap();
        let agent_id = store
            .create_identity(IdentityKind::Agent, "Agent".into(), vec![Role::Execute])
            .unwrap()
            .id;
        let agent_token = store.issue_token(&agent_id).unwrap();
        let agent = store.authenticate(&agent_token.value).unwrap().unwrap();
        let connection = store
            .create_connection(
                &admin,
                "Test".into(),
                PgEndpoint {
                    host: "127.0.0.1".into(),
                    port: 5432,
                    database: "test".into(),
                    username: "reader".into(),
                },
                "secret".into(),
            )
            .unwrap();
        store
            .grant(&admin, &connection.id, &agent.id, Role::Execute)
            .unwrap();
        let operation = store
            .create_operation(
                &admin,
                &connection.id,
                "Read",
                ReadTemplate {
                    table: "orders".into(),
                    columns: vec!["id".into()],
                    parameters: vec![],
                    limit: 10,
                },
            )
            .unwrap();
        store
            .set_policy(
                &admin,
                &connection.id,
                PolicySet {
                    rules: vec![PolicyRule {
                        operation_id: operation.id.clone(),
                        revision: Some(1),
                        class: PolicyClass::Preapproved,
                        conditions: vec![],
                        valid_until_epoch: None,
                    }],
                },
            )
            .unwrap();
        let session = store.create_session(&agent).unwrap();
        let request = store
            .submit_request(
                &agent,
                SubmitInput {
                    session_id: session.clone(),
                    connection_id: connection.id.clone(),
                    operation_id: operation.id.clone(),
                    revision: 1,
                    parameters: serde_json::json!({}),
                    purpose: "test".into(),
                    idempotency_key: "one".into(),
                    deadline_epoch: epoch() + 3600,
                },
            )
            .unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let handles: Vec<_> = (0..2)
            .map(|i| {
                let store = store.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store.reserve_job(&format!("worker-{i}")).unwrap()
                })
            })
            .collect();
        barrier.wait();
        let claims: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(claims.iter().filter(|c| c.is_some()).count(), 1);
        let first = claims.into_iter().flatten().next().unwrap();
        assert!(store.mark_unknown(&request.id, first.attempt_id).unwrap());
        assert!(store.reserve_job("worker-3").unwrap().is_none());
        store.reconcile_request(&admin, &request.id, true).unwrap();
        let second = store.reserve_job("worker-3").unwrap().unwrap();
        assert_ne!(first.attempt_id, second.attempt_id);
        assert!(!store
            .finish_attempt(
                &request.id,
                first.attempt_id,
                ReadOutcome::Completed,
                vec![serde_json::json!({"id":99})]
            )
            .unwrap());
        assert!(store
            .finish_attempt(
                &request.id,
                second.attempt_id,
                ReadOutcome::Completed,
                vec![serde_json::json!({"id":1})]
            )
            .unwrap());
        assert_eq!(store.result_data(&agent, &request.id).unwrap().row_count, 1);
        let pending = store
            .submit_request(
                &agent,
                SubmitInput {
                    session_id: session,
                    connection_id: connection.id,
                    operation_id: operation.id,
                    revision: 1,
                    parameters: serde_json::json!({}),
                    purpose: "test".into(),
                    idempotency_key: "pending-on-restart".into(),
                    deadline_epoch: epoch() + 3600,
                },
            )
            .unwrap();
        drop(store);
        let restarted = Arc::new(Database::initialize(path).unwrap());
        restarted.check_ready().unwrap();
        let state: String = restarted
            .connect()
            .unwrap()
            .query_row(
                "SELECT state FROM requests WHERE id=?1",
                [request.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(state, "completed");
        let new_vault = Arc::new(Vault::from_key([47; 32]));
        new_vault.verify_or_initialize(&restarted).unwrap();
        let after_restart = Store::new(restarted, new_vault);
        assert_eq!(
            after_restart
                .reserve_job("after-restart")
                .unwrap()
                .unwrap()
                .request_id,
            pending.id
        );
    }
}
