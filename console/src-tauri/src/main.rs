#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    // The webview loads the gateway's console. No local commands or plugins are registered.
    tauri::Builder::default()
        .run(tauri::generate_context!())
        .expect("failed to run Sentry console");
}
