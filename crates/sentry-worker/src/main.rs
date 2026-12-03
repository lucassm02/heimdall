//! Separate worker process. It accepts only framed commands from the gateway.
use sentry_domain::{ErrorCode, WorkerCommand, WorkerEvent, CONTRACT_VERSION};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut lines = BufReader::new(io::stdin()).lines();
    let mut stdout = io::stdout();
    while let Some(line) = lines.next_line().await? {
        let event = match serde_json::from_str::<WorkerCommand>(&line) {
            Ok(WorkerCommand::Ping {
                contract_version,
                correlation_id,
            }) if contract_version == CONTRACT_VERSION => WorkerEvent::Pong {
                contract_version: CONTRACT_VERSION,
                correlation_id,
            },
            Ok(WorkerCommand::Ping { correlation_id, .. }) => WorkerEvent::Rejected {
                contract_version: CONTRACT_VERSION,
                correlation_id,
                code: ErrorCode::InvalidRequest,
            },
            Ok(WorkerCommand::Execute {
                contract_version,
                request,
            }) => WorkerEvent::Rejected {
                contract_version: CONTRACT_VERSION,
                correlation_id: request.correlation_id,
                code: if contract_version == CONTRACT_VERSION {
                    ErrorCode::Unavailable
                } else {
                    ErrorCode::InvalidRequest
                },
            },
            Err(_) => continue,
        };
        let wire = serde_json::to_vec(&event).map_err(io::Error::other)?;
        stdout.write_all(&wire).await?;
        stdout.write_all(b"\n").await?;
        stdout.flush().await?;
    }
    Ok(())
}
