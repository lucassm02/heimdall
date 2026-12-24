use crate::store::{Principal, Store, StoreError};
use heimdall_domain::{IdentityKind, Role};
use rusqlite::{params, TransactionBehavior};
use serde::Serialize;
use uuid::Uuid;

#[derive(Serialize)]
pub struct DispatchStatus {
    pub suspended: bool,
    pub generation: i64,
    pub cancel_requested: usize,
    pub cancelled_before_dispatch: usize,
}

#[derive(Serialize)]
pub struct BreakerStatus {
    pub connection_id: String,
    pub consecutive_failures: i64,
    pub open_until_epoch: i64,
    pub probe_inflight: bool,
}

impl Store {
    pub fn metrics_report(
        &self,
        actor: &Principal,
    ) -> Result<crate::metrics::MetricsReport, StoreError> {
        require_admin(actor)?;
        Ok(crate::metrics::report(self.db.path()))
    }
    pub fn breaker_status(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<BreakerStatus, StoreError> {
        require_admin(actor)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let exists: i64 = db
            .query_row(
                "SELECT count(*) FROM connections WHERE id=?1",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(|_| StoreError::Internal)?;
        if exists == 0 {
            return Err(StoreError::NotFound);
        }
        let (failures,open_until,probe): (i64,i64,bool) = db.query_row("SELECT COALESCE(consecutive_failures,0),COALESCE(open_until_epoch,0),COALESCE(probe_inflight,0) FROM connections c LEFT JOIN connection_breakers b ON b.connection_id=c.id WHERE c.id=?1",[connection_id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).map_err(|_| StoreError::Internal)?;
        Ok(BreakerStatus {
            connection_id: connection_id.into(),
            consecutive_failures: failures,
            open_until_epoch: open_until,
            probe_inflight: probe,
        })
    }
    pub fn dispatch_status(&self, actor: &Principal) -> Result<DispatchStatus, StoreError> {
        require_admin(actor)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let (suspended, generation): (bool, i64) = db
            .query_row(
                "SELECT suspended,generation FROM dispatch_control WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|_| StoreError::Internal)?;
        Ok(DispatchStatus {
            suspended,
            generation,
            cancel_requested: 0,
            cancelled_before_dispatch: 0,
        })
    }

    pub fn set_dispatch_suspended(
        &self,
        actor: &Principal,
        suspended: bool,
    ) -> Result<DispatchStatus, StoreError> {
        require_admin(actor)?;
        let mut db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let write_wait = std::time::Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let current: bool = tx
            .query_row(
                "SELECT suspended FROM dispatch_control WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(|_| StoreError::Internal)?;
        if current == suspended {
            return Err(StoreError::Conflict);
        }
        tx.execute(
            "UPDATE dispatch_control SET suspended=?1,generation=generation+1,changed_at=CURRENT_TIMESTAMP,actor_id=?2 WHERE id=1",
            params![suspended, actor.id],
        )
        .map_err(|_| StoreError::Internal)?;
        let mut cancel_requested = 0;
        let mut cancelled_before_dispatch = 0;
        if suspended {
            let jobs: Vec<(String, String)> = {
                let mut statement = tx
                    .prepare("SELECT request_id,state FROM jobs WHERE state IN ('ready','leased') ORDER BY id")
                    .map_err(|_| StoreError::Internal)?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|_| StoreError::Internal)?
                    .collect::<Result<_, _>>()
                    .map_err(|_| StoreError::Internal)?;
                rows
            };
            for (request_id, state) in jobs {
                if state == "ready" {
                    tx.execute("UPDATE jobs SET state='cancelled',cancel_requested_at=CURRENT_TIMESTAMP,final_reason='dispatch_suspended' WHERE request_id=?1 AND state='ready'", [&request_id]).map_err(|_| StoreError::Internal)?;
                    tx.execute("UPDATE requests SET state='cancelled_confirmed' WHERE id=?1 AND state='queued'", [&request_id]).map_err(|_| StoreError::Internal)?;
                    audit_request(
                        &tx,
                        &request_id,
                        "dispatch_suspended",
                        "cancelled_before_dispatch",
                    )?;
                    cancelled_before_dispatch += 1;
                } else {
                    tx.execute("UPDATE jobs SET cancel_requested_at=COALESCE(cancel_requested_at,CURRENT_TIMESTAMP) WHERE request_id=?1 AND state='leased'", [&request_id]).map_err(|_| StoreError::Internal)?;
                    audit_request(
                        &tx,
                        &request_id,
                        "dispatch_suspended",
                        "cancellation_requested",
                    )?;
                    cancel_requested += 1;
                }
            }
        }
        let generation: i64 = tx
            .query_row(
                "SELECT generation FROM dispatch_control WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(|_| StoreError::Internal)?;
        tx.execute("INSERT INTO audit_events(id,correlation_id,actor_id,kind,details_json,outcome) VALUES (?1,?2,?3,?4,'{}',?5)",params![Uuid::new_v4().to_string(),Uuid::new_v4().to_string(),actor.id,if suspended {"dispatch_suspended"} else {"dispatch_resumed"},if suspended {"suspended"} else {"resumed"}]).map_err(|_| StoreError::Internal)?;
        let commit_started = std::time::Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(DispatchStatus {
            suspended,
            generation,
            cancel_requested,
            cancelled_before_dispatch,
        })
    }
}

pub(crate) fn record_breaker_outcome(
    tx: &rusqlite::Connection,
    connection_id: &str,
    success: Option<bool>,
) -> Result<(), StoreError> {
    match success {
        Some(true) => {
            tx.execute("INSERT INTO connection_breakers(connection_id) VALUES (?1) ON CONFLICT(connection_id) DO UPDATE SET consecutive_failures=0,open_until_epoch=0,probe_inflight=0",[connection_id]).map_err(|_|StoreError::Internal)?;
        }
        Some(false) => {
            tx.execute("INSERT INTO connection_breakers(connection_id,consecutive_failures,open_until_epoch) VALUES (?1,1,0) ON CONFLICT(connection_id) DO UPDATE SET consecutive_failures=consecutive_failures+1,open_until_epoch=CASE WHEN consecutive_failures+1>=3 THEN CAST(strftime('%s','now') AS INTEGER)+30 ELSE 0 END,probe_inflight=0",[connection_id]).map_err(|_|StoreError::Internal)?;
        }
        None => {
            tx.execute(
                "UPDATE connection_breakers SET probe_inflight=0 WHERE connection_id=?1",
                [connection_id],
            )
            .map_err(|_| StoreError::Internal)?;
        }
    }
    Ok(())
}

fn require_admin(actor: &Principal) -> Result<(), StoreError> {
    if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
        return Err(StoreError::Forbidden);
    }
    Ok(())
}

fn audit_request(
    tx: &rusqlite::Connection,
    request_id: &str,
    kind: &str,
    outcome: &str,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO audit_events(id,correlation_id,kind,details_json,connection_id,outcome) SELECT ?1,correlation_id,?2,'{}',connection_id,?3 FROM requests WHERE id=?4",params![Uuid::new_v4().to_string(),kind,outcome,request_id]).map_err(|_| StoreError::Internal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::Database,
        operations::{ReadTemplate, SubmitInput},
        policy::{PolicyClass, PolicyRule, PolicySet},
        store::PgEndpoint,
        vault::Vault,
    };
    use heimdall_domain::{transform::TRANSFORM_VERSION, IdentityKind, Role};
    use std::{
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn suspension_cancels_ready_jobs_and_requests_active_cancellation() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::initialize(root.path().join("data")).unwrap());
        let vault = Arc::new(Vault::from_key([65; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Store::new(db, vault);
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
                    ssl_mode: None,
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
                    aliases: Default::default(),
                    parameters: vec![],
                    limit: 10,
                    max_runtime_seconds: 3600,
                    transform_version: TRANSFORM_VERSION,
                    transform: Default::default(),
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
                    result: Default::default(),
                },
            )
            .unwrap();
        let session = store.create_session(&agent).unwrap();
        let submit = |key: &str| {
            store
                .submit_request(
                    &agent,
                    SubmitInput {
                        session_id: session.clone(),
                        connection_id: connection.id.clone(),
                        operation_id: operation.id.clone(),
                        revision: 1,
                        parameters: serde_json::json!({}),
                        purpose: "test".into(),
                        idempotency_key: key.into(),
                        deadline_epoch: SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap()
                            .as_secs() as i64
                            + 3600,
                    },
                )
                .unwrap()
        };
        let first = submit("first");
        let active = store.reserve_job("worker").unwrap().unwrap();
        assert_eq!(active.request_id, first.id);
        let second = submit("second");
        assert!(matches!(
            store.dispatch_status(&agent),
            Err(StoreError::Forbidden)
        ));
        let status = store.set_dispatch_suspended(&admin, true).unwrap();
        assert!(status.suspended);
        assert_eq!(status.cancel_requested, 1);
        assert_eq!(status.cancelled_before_dispatch, 1);
        assert!(store
            .cancellation_pending(&first.id, active.attempt_id)
            .unwrap());
        assert!(!store.mark_dispatched(&first.id, active.attempt_id).unwrap());
        assert!(store.reserve_job("another").unwrap().is_none());
        let second_state: String = store
            .db
            .connect()
            .unwrap()
            .query_row(
                "SELECT state FROM requests WHERE id=?1",
                [&second.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(second_state, "cancelled_confirmed");
        let resumed = store.set_dispatch_suspended(&admin, false).unwrap();
        assert!(!resumed.suspended);
        assert_eq!(resumed.generation, 2);
        assert!(store.reserve_job("after-resume").unwrap().is_none());
        assert!(store
            .mark_unknown(&first.id, active.attempt_id, "worker lost")
            .unwrap());
        let db = store.db.connect().unwrap();
        let first_state: String = db
            .query_row(
                "SELECT state FROM requests WHERE id=?1",
                [&first.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(first_state, "cancelled_confirmed");
        let confirmations: i64 = db.query_row("SELECT count(*) FROM audit_events WHERE correlation_id=?1 AND kind='cancelled_confirmed'",[&first.correlation_id],|row|row.get(0)).unwrap();
        assert_eq!(confirmations, 1);
        for _ in 0..3 {
            record_breaker_outcome(&db, &connection.id, Some(false)).unwrap();
        }
        let breaker = store.breaker_status(&admin, &connection.id).unwrap();
        assert_eq!(breaker.consecutive_failures, 3);
        assert!(breaker.open_until_epoch > 0);
        let third = submit("third");
        assert!(store.reserve_job("while-open").unwrap().is_none());
        db.execute(
            "UPDATE connection_breakers SET open_until_epoch=0 WHERE connection_id=?1",
            [&connection.id],
        )
        .unwrap();
        let probe = store.reserve_job("probe").unwrap().unwrap();
        assert_eq!(probe.request_id, third.id);
        assert!(
            store
                .breaker_status(&admin, &connection.id)
                .unwrap()
                .probe_inflight
        );
        assert!(store
            .finish_attempt(
                &third.id,
                probe.attempt_id,
                heimdall_domain::ReadOutcome::Failed,
                0
            )
            .unwrap());
        let reopened = store.breaker_status(&admin, &connection.id).unwrap();
        assert!(!reopened.probe_inflight);
        assert!(reopened.open_until_epoch > 0);
    }
}
