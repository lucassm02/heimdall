# Heimdall operator console

React/Vite serves the browser console at `/console/` through the Rust gateway. The desktop wrapper in `src-tauri` opens that same local page, so closing its window never stops the service or an active worker. The desktop registers no custom commands, plugins or remote capabilities. Both variants require an operator token; approval scope is enforced by the gateway.

## Browser

Run the gateway and build the console from the repository root:

```sh
cd console
npm ci
npm run build
npm run lint
```

Open `http://127.0.0.1:47821/console/`. The default static directory is `console/dist` relative to the service working directory; set `HEIMDALL_CONSOLE_DIR` to an absolute path when starting elsewhere. Docker Compose builds the assets and sets this path automatically. `npm run dev` serves the Vite development page under `/console/` and proxies `/v1` and `/health` to the gateway on port 47821.

The token stays in the current browser session's storage, never in the URL. The console reads scoped connection, operation and request views; source parameters are replaced by protected-name indicators. A completed result preview calls the same inspected `/page` endpoint as an agent. The request drawer follows SSE progress with an `after` sequence cursor, and reloads durable events after reconnecting. In-app and browser notifications for approval and failure are deduplicated by request ID and state.

## Desktop (Windows and Linux)

The desktop app is the self-contained product: it bundles the gateway, the worker and this console, runs the gateway for the current user and stays in the system tray. No WSL or Docker is needed. Install the Windows MSI (it asks for administrator rights once, to install for all users; each user keeps their own data) or the Linux `.deb`/AppImage built by the **Desktop builds** workflow (Actions tab, or the release workflow).

On first launch it creates the vault key and the administrator through the gateway itself (`heimdall-service init-key` and `heimdall-service bootstrap <token-file>`), so both land in new owner-only files: mode `0600` on Linux, a protected DACL for the user and SYSTEM on Windows. Data lives in the per-user `Heimdall` folder (`%LOCALAPPDATA%\Heimdall` on Windows, `~/.local/share/heimdall` on Linux), with `gateway.log` and the webview profile beside it. Versions up to 1.0.0-rc.3 kept it in a folder named after the app id (`dev.heimdall.gateway.console`); the app moves that folder on its first launch. Uninstalling leaves the folder in place, so the vault survives a reinstall; delete it to start over. On first launch the console asks for a password, which then protects the console and the vault; afterwards it opens on the sign-in screen. Closing the window hides it to the tray, and **Sair e parar o gateway** stops both. The tray keeps using the administrator token in `operator.token` to watch for approvals. The operator token is renewed after 30 days, before its 90-day expiry.

The tray polls the gateway every five seconds. Each new request awaiting approval raises a native notification with the agent, operation, connection and the agent's declared purpose; failures raise one too. Parameter values are never put in notifications, because the notification centre keeps history and can show on the lock screen. The tray menu lists pending approvals; choosing one opens the console on that request (`#request=<id>`). Approval itself stays in the console. **Iniciar com o sistema** starts the app minimised at login.

The gateway listens on `127.0.0.1:47821`, so local MCP clients use `http://127.0.0.1:47821/mcp` with an access token created in **Settings → Access tokens**. On Windows the gateway confines each worker in a Job Object (committed-memory cap, 30 s of user CPU, no child processes, terminated with the gateway) in place of Unix `setrlimit`.

For development, stage the two binaries as `src-tauri/binaries/heimdall-{service,worker}-<target-triple>[.exe]` and run `cargo tauri dev` from `console/`. The Linux compile gate needs WebKitGTK 4.1 and the AppIndicator development packages.
