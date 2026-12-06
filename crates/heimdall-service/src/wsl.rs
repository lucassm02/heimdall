//! WSL compatibility, an opt-in switch. When on, the console offers to register Heimdall in
//! Claude Code and Codex inside WSL. The registration uses `heimdall-service mcp-stdio`
//! through WSL interop, so it needs no network between WSL and Windows.
use crate::{
    api::{administrator, ApiError},
    AppState,
};
use axum::{
    extract::State,
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

pub const WSL_FILE: &str = "wsl-compat";

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/control/wsl", get(status).post(set))
        .route("/v1/control/wsl/install", post(install))
}

#[derive(Serialize)]
struct Status {
    enabled: bool,
    /// Installing runs wsl.exe, which exists only on Windows.
    installable: bool,
    /// How WSL reaches this program, for the manual command.
    executable: String,
}

fn flag(state: &AppState) -> std::path::PathBuf {
    let dir = state
        .database
        .path()
        .parent()
        .unwrap_or(std::path::Path::new("."));
    dir.join(WSL_FILE)
}

fn status_of(state: &AppState) -> Status {
    Status {
        enabled: flag(state).exists(),
        installable: cfg!(windows),
        executable: std::env::current_exe()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default(),
    }
}

async fn status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Status>, ApiError> {
    administrator(&state, &headers).await?;
    Ok(Json(status_of(&state)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Choice {
    enabled: bool,
}

async fn set(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(choice): Json<Choice>,
) -> Result<Json<Status>, ApiError> {
    administrator(&state, &headers).await?;
    let file = flag(&state);
    let written = if choice.enabled {
        std::fs::write(&file, b"on\n")
    } else {
        match std::fs::remove_file(&file) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        }
    };
    written.map_err(|_| ApiError::internal())?;
    Ok(Json(status_of(&state)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Install {
    token: String,
}

#[derive(Serialize)]
struct Installed {
    ok: bool,
    output: String,
}

/// Registers the MCP server in the default WSL distribution's Claude Code and Codex.
/// The token reaches WSL through the environment (WSLENV), never the command line.
pub(crate) const SCRIPT: &str = r#"shell=$(getent passwd "$(id -un)" | cut -d: -f7)
[ -x "$shell" ] || shell=/bin/sh
exec "$shell" -lic '
found=0
if command -v claude >/dev/null 2>&1; then
  claude mcp remove --scope user heimdall >/dev/null 2>&1
  if claude mcp add --scope user heimdall -e WSLENV=HEIMDALL_MCP_TOKEN -e HEIMDALL_MCP_TOKEN="$HEIMDALL_MCP_TOKEN" -- "$HEIMDALL_EXE" mcp-stdio >/dev/null; then echo "Claude Code: Heimdall registrado."; else echo "Claude Code: falhou ao registrar."; fi
  found=1
fi
if command -v codex >/dev/null 2>&1; then
  codex mcp remove heimdall >/dev/null 2>&1
  if codex mcp add heimdall --env WSLENV=HEIMDALL_MCP_TOKEN --env HEIMDALL_MCP_TOKEN="$HEIMDALL_MCP_TOKEN" -- "$HEIMDALL_EXE" mcp-stdio >/dev/null; then echo "Codex: Heimdall registrado."; else echo "Codex: falhou ao registrar."; fi
  found=1
fi
[ "$found" = 1 ] || { echo "Não achei claude nem codex no WSL. Instale um deles e tente de novo."; exit 3; }
'"#;

async fn install(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<Install>,
) -> Result<Json<Installed>, ApiError> {
    administrator(&state, &headers).await?;
    if !flag(&state).exists() || !cfg!(windows) {
        return Err(ApiError::conflict());
    }
    // Only a working agent token goes into WSL.
    let token = input.token.trim().to_owned();
    let store = state.store.clone();
    let check = token.clone();
    let agent = tokio::task::spawn_blocking(move || store.authenticate(&check))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(|_| ApiError::internal())?;
    if !agent.is_some_and(|actor| actor.kind == heimdall_domain::IdentityKind::Agent) {
        return Err(ApiError::invalid());
    }
    let executable = std::env::current_exe().map_err(|_| ApiError::internal())?;
    let mut command = tokio::process::Command::new("wsl.exe");
    command
        .args(["-e", "sh", "-c", SCRIPT])
        .env("HEIMDALL_MCP_TOKEN", &token)
        .env("HEIMDALL_EXE", &executable)
        .env("WSLENV", "HEIMDALL_MCP_TOKEN:HEIMDALL_EXE/p")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    let output = tokio::time::timeout(std::time::Duration::from_secs(90), command.output())
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(|_| ApiError::internal())?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
    .replace(&token, "•••");
    Ok(Json(Installed {
        ok: output.status.success(),
        output: text.chars().take(4000).collect(),
    }))
}
