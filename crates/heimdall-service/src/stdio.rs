//! `heimdall-service mcp-stdio`: MCP over stdin/stdout for agents that cannot reach the gateway
//! over the network, such as Claude Code inside WSL2 in NAT mode. WSL starts this Windows
//! program through interop and talks over pipes; this process forwards each message to the
//! gateway on the Windows loopback, so rules, approvals and history stay in one place.
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const PROTOCOL_VERSION: &str = "2025-11-25";

pub async fn bridge() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // The token never goes on the command line, where other processes could read it.
    let token = std::env::var("HEIMDALL_MCP_TOKEN")
        .map_err(|_| "set HEIMDALL_MCP_TOKEN (from WSL also list it in WSLENV)")?;
    let url =
        std::env::var("HEIMDALL_MCP_URL").unwrap_or_else(|_| "http://127.0.0.1:47821/mcp".into());
    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let id = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|message| message.get("id").cloned());
        let reply = match client
            .post(&url)
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", PROTOCOL_VERSION)
            .body(line)
            .send()
            .await
        {
            Ok(response) => {
                let status = response.status();
                let body = response.bytes().await.unwrap_or_default();
                match serde_json::from_slice::<Value>(&body) {
                    Ok(value) => Some(value),
                    Err(_) if status.is_success() => None,
                    Err(_) => {
                        id.map(|id| error(id, &format!("o Heimdall respondeu HTTP {status}")))
                    }
                }
            }
            Err(failure) => {
                eprintln!("heimdall mcp-stdio: {failure}");
                id.map(|id| error(id, "o Heimdall não está rodando neste computador"))
            }
        };
        // Notifications get no reply; everything else is one JSON line.
        if let Some(reply) = reply {
            let mut bytes = serde_json::to_vec(&reply)?;
            bytes.push(b'\n');
            stdout.write_all(&bytes).await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}

fn error(id: Value, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":message}})
}
