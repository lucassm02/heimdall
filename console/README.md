# Sentry operator console

React/Vite serves the browser console at `/console/` through the Rust gateway. The desktop wrapper in `src-tauri` opens that same local page, so closing its window never stops the service or an active worker. The desktop registers no custom commands, plugins or remote capabilities. Both variants require an operator token; approval scope is enforced by the gateway.

## Browser

Run the gateway and build the console from the repository root:

```sh
cd console
npm ci
npm run build
npm run lint
```

Open `http://127.0.0.1:8080/console/`. The default static directory is `console/dist` relative to the service working directory; set `SENTRY_CONSOLE_DIR` to an absolute path when starting elsewhere. Docker Compose builds the assets and sets this path automatically. `npm run dev` serves the Vite development page under `/console/` and proxies `/v1` and `/health` to the gateway on port 8080.

The token stays in the current browser session's storage, never in the URL. The console reads scoped connection, operation and request views; source parameters are replaced by protected-name indicators. A completed result preview calls the same inspected `/page` endpoint as an agent. The request drawer follows SSE progress with an `after` sequence cursor, and reloads durable events after reconnecting. In-app and browser notifications for approval and failure are deduplicated by request ID and state.

## Desktop

Install [Tauri 2 prerequisites](https://v2.tauri.app/start/prerequisites/) for the target platform, start the gateway with its console assets, then run:

```sh
cargo run --manifest-path console/src-tauri/Cargo.toml
```

The desktop defaults to `http://127.0.0.1:8080/console/`. Its Rust process is only a webview shell; the gateway remains the owner of jobs and persistence. The Linux compile gate is `cargo check --manifest-path console/src-tauri/Cargo.toml --locked` with WebKitGTK 4.1 development packages installed. Application bundles and code signing are part of the release spec.
