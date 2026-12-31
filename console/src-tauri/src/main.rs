#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

//! Desktop shell: runs the bundled gateway for the current user, keeps a tray
//! icon, and raises native notifications for requests that need an operator.
//! The webview loads the gateway's own console; it gets no Tauri IPC. Updates go through the
//! gateway too: it checks and verifies the installer, this app only runs it.

use serde::Deserialize;
use std::{
    collections::HashSet,
    fs,
    hash::{DefaultHasher, Hash, Hasher},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Mutex,
    thread,
    time::{Duration, SystemTime},
};
use tauri::{
    menu::{CheckMenuItem, Menu, MenuItem, PredefinedMenuItem},
    tray::TrayIconBuilder,
    AppHandle, Manager, RunEvent, WebviewUrl, WebviewWindowBuilder, WindowEvent, Wry,
};
use tauri_plugin_autostart::{MacosLauncher, ManagerExt};
use tauri_plugin_notification::NotificationExt;
use tauri_plugin_window_state::{AppHandleExt, StateFlags};

const BIND: &str = "127.0.0.1:47821";
const ORIGIN: &str = "http://127.0.0.1:47821";
const CONSOLE: &str = "http://127.0.0.1:47821/console/";
const POLL: Duration = Duration::from_secs(5);
// Operator tokens expire after 90 days; renew well before that.
const TOKEN_RENEW_AFTER: Duration = Duration::from_secs(30 * 24 * 3600);
const TRAY_ITEMS: usize = 10;
/// What the next start brings back. Not visibility: a window closed to the tray must open again.
const WINDOW_STATE: StateFlags = StateFlags::SIZE
    .union(StateFlags::POSITION)
    .union(StateFlags::MAXIMIZED);

struct Gateway(Mutex<Option<Child>>);

struct Paths {
    root: PathBuf,
    key: PathBuf,
    token: PathBuf,
    operator: PathBuf,
    service: PathBuf,
    worker: PathBuf,
    console: PathBuf,
}

#[derive(Deserialize)]
struct RequestView {
    id: String,
    state: String,
    agent_name: String,
    operation_name: String,
    connection_name: String,
    purpose: String,
}

/// An agent asking to stop being asked about a family of commands.
#[derive(Deserialize)]
struct PatternView {
    id: String,
    state: String,
    agent_name: String,
    connection_name: String,
    reason: String,
}

#[derive(Deserialize)]
struct UpdateView {
    phase: String,
    installer: Option<String>,
    latest: Option<UpdateRelease>,
}

#[derive(Deserialize)]
struct UpdateRelease {
    version: String,
}

#[derive(Deserialize)]
struct IssuedToken {
    token: String,
}

fn main() {
    tauri::Builder::default()
        // Must be first: a second launch only brings the existing window forward.
        .plugin(tauri_plugin_single_instance::init(|app, _, _| {
            show_console(app, None)
        }))
        .plugin(tauri_plugin_notification::init())
        .plugin(
            tauri_plugin_window_state::Builder::new()
                .with_state_flags(WINDOW_STATE)
                .build(),
        )
        .plugin(tauri_plugin_autostart::init(
            MacosLauncher::LaunchAgent,
            Some(vec!["--minimized"]),
        ))
        .manage(Gateway(Mutex::new(None)))
        .setup(|app| {
            build_tray(app.handle())?;
            let handle = app.handle().clone();
            let minimized = std::env::args().any(|arg| arg == "--minimized");
            thread::spawn(move || {
                if let Err(error) = run(&handle, minimized) {
                    notify(&handle, "Heimdall não iniciou", &error, None);
                    set_status(&handle, &format!("Heimdall · erro: {error}"));
                }
            });
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("failed to build Heimdall desktop")
        .run(|app, event| match event {
            // Closing the window keeps the gateway and tray running.
            RunEvent::ExitRequested {
                code: None, api, ..
            } => api.prevent_exit(),
            RunEvent::Exit => {
                if let Some(mut child) = app.state::<Gateway>().0.lock().unwrap().take() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
            _ => {}
        });
}

fn run(app: &AppHandle, minimized: bool) -> Result<(), String> {
    let paths = paths(app)?;
    prepare(&paths)?;
    if !ready() {
        start(app, &paths)?;
    }
    let token = renew_token(&paths)?;
    if !minimized {
        show_console(app, None);
    }
    watch(app, &paths, &token);
    Ok(())
}

fn start(app: &AppHandle, paths: &Paths) -> Result<(), String> {
    let child = command(paths, &[])
        .stdout(log(paths)?)
        .stderr(log(paths)?)
        .spawn()
        .map_err(|e| format!("falha ao iniciar o gateway: {e}"))?;
    *app.state::<Gateway>().0.lock().unwrap() = Some(child);
    wait_ready(app)
}

/// Starts the gateway again when it exited, e.g. after "Reiniciar" in Configurações.
fn revive(app: &AppHandle, paths: &Paths) {
    let exited = app
        .state::<Gateway>()
        .0
        .lock()
        .unwrap()
        .as_mut()
        .is_some_and(|child| matches!(child.try_wait(), Ok(Some(_))));
    if exited && !ready() {
        if let Err(error) = start(app, paths) {
            set_status(app, &format!("Heimdall · erro: {error}"));
        }
    }
}

/// Heimdall's own folder: `%LOCALAPPDATA%\Heimdall` on Windows, `~/.local/share/heimdall`
/// on Linux. Up to 1.0.0-rc.3 the data lived under the app id instead.
fn data_root(app: &AppHandle) -> Result<PathBuf, String> {
    let base = app
        .path()
        .local_data_dir()
        .map_err(|e| format!("diretório de dados indisponível: {e}"))?;
    Ok(base.join(if cfg!(windows) {
        "Heimdall"
    } else {
        "heimdall"
    }))
}

/// Moves the data of an earlier version into `root`, once: the first legacy folder found
/// wins, and nothing happens when `root` already exists.
fn migrate(root: &Path, legacy: &[PathBuf]) -> std::io::Result<()> {
    if root.exists() {
        return Ok(());
    }
    let Some(old) = legacy.iter().find(|dir| dir.is_dir()) else {
        return Ok(());
    };
    if let Some(parent) = root.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::rename(old, root)
}

fn paths(app: &AppHandle) -> Result<Paths, String> {
    let root = data_root(app)?;
    // Folders of earlier versions: the app id (dev.heimdall.gateway.console), and before the
    // rename to Heimdall, dev.sentry.gateway.console.
    let mut legacy: Vec<PathBuf> = app.path().app_local_data_dir().into_iter().collect();
    legacy.extend(
        root.parent()
            .map(|parent| parent.join("dev.sentry.gateway.console")),
    );
    migrate(&root, &legacy).map_err(|e| {
        format!(
            "mover os dados para {}: {e}. Feche o Heimdall (inclusive o gateway antigo) e abra de novo.",
            root.display()
        )
    })?;
    let bin = std::env::current_exe()
        .map_err(|e| e.to_string())?
        .parent()
        .ok_or("diretório do executável indisponível")?
        .to_path_buf();
    let exe = |name: &str| bin.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    let console = app
        .path()
        .resource_dir()
        .map_err(|e| e.to_string())?
        .join("console");
    Ok(Paths {
        key: root.join("master.key"),
        token: root.join("operator.token"),
        operator: root.join("operator.id"),
        service: exe("heimdall-service"),
        worker: exe("heimdall-worker"),
        console,
        root,
    })
}

/// First run: create the vault key and the administrator, each into a new
/// private file written by the gateway itself.
fn prepare(paths: &Paths) -> Result<(), String> {
    fs::create_dir_all(&paths.root).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&paths.root, fs::Permissions::from_mode(0o700))
            .map_err(|e| e.to_string())?;
    }
    if !paths.key.exists() {
        checked(
            command(paths, &["init-key", &arg(&paths.key)]),
            "criar a chave do cofre",
        )?;
    }
    if !paths.token.exists() {
        let output = checked(
            command(paths, &["bootstrap", &arg(&paths.token)]),
            "criar o operador administrador",
        )?;
        // "operator_id=... token_id=..." carries no secret.
        let operator = output
            .split_whitespace()
            .find_map(|field| field.strip_prefix("operator_id="))
            .ok_or("bootstrap sem operator_id")?;
        fs::write(&paths.operator, operator).map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn command(paths: &Paths, args: &[&str]) -> Command {
    let mut command = Command::new(&paths.service);
    command
        .args(args)
        .current_dir(&paths.root)
        .env("HEIMDALL_CONFIG_VERSION", "1")
        .env("HEIMDALL_DATA_DIR", paths.root.join("data"))
        .env("HEIMDALL_MASTER_KEY_FILE", &paths.key)
        .env("HEIMDALL_BIND", BIND)
        .env("HEIMDALL_WORKER_BIN", &paths.worker)
        .env("HEIMDALL_CONSOLE_DIR", &paths.console)
        .env("HEIMDALL_SUPERVISED", "1")
        .stdin(Stdio::null());
    // What this app can install when the gateway finds an update.
    if cfg!(windows) {
        command.env("HEIMDALL_UPDATE_PACKAGE", "msi");
    } else if std::env::var_os("APPIMAGE").is_some() {
        command.env("HEIMDALL_UPDATE_PACKAGE", "appimage");
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    command
}

fn checked(mut command: Command, what: &str) -> Result<String, String> {
    let output = command
        .output()
        .map_err(|e| format!("não foi possível {what}: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "não foi possível {what}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn arg(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn log(paths: &Paths) -> Result<fs::File, String> {
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.root.join("gateway.log"))
        .map_err(|e| e.to_string())
}

fn ready() -> bool {
    ureq::get(format!("{ORIGIN}/health/ready")).call().is_ok()
}

fn wait_ready(app: &AppHandle) -> Result<(), String> {
    for _ in 0..150 {
        if ready() {
            return Ok(());
        }
        if let Some(child) = app.state::<Gateway>().0.lock().unwrap().as_mut() {
            if let Ok(Some(status)) = child.try_wait() {
                return Err(format!("o gateway encerrou ({status}); veja gateway.log"));
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    Err("o gateway não ficou pronto em 15 s; veja gateway.log".into())
}

/// Replace the operator token before it expires. The old token is left to
/// expire so an open console session is not logged out.
fn renew_token(paths: &Paths) -> Result<String, String> {
    let token = fs::read_to_string(&paths.token).map_err(|e| e.to_string())?;
    let token = token.trim().to_owned();
    let age = fs::metadata(&paths.token)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .unwrap_or_default();
    if age < TOKEN_RENEW_AFTER {
        return Ok(token);
    }
    let operator = fs::read_to_string(&paths.operator).map_err(|e| e.to_string())?;
    let issued: IssuedToken =
        ureq::post(format!("{ORIGIN}/v1/identities/{}/tokens", operator.trim()))
            .header("Authorization", format!("Bearer {token}"))
            .send_empty()
            .and_then(|mut response| response.body_mut().read_json())
            .map_err(|e| format!("não foi possível renovar o token do operador: {e}"))?;
    let staged = paths.token.with_extension("new");
    let _ = fs::remove_file(&staged);
    write_private(&staged, issued.token.as_bytes())?;
    fs::rename(&staged, &paths.token).map_err(|e| e.to_string())?;
    Ok(issued.token)
}

fn write_private(path: &Path, contents: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    // On Windows the file inherits the per-user application data DACL.
    let mut file = options.open(path).map_err(|e| e.to_string())?;
    file.write_all(contents).map_err(|e| e.to_string())
}

/// Poll the gateway and notify once per request and state. Only names and the
/// agent's declared purpose are shown: parameter values never reach the
/// notification centre, which keeps history and can appear on the lock screen.
fn watch(app: &AppHandle, paths: &Paths, token: &str) {
    let mut token = token.to_owned();
    let mut seen = HashSet::new();
    let mut shown: Option<String> = None;
    let mut announced: Option<String> = None;
    // Failures already there when the app opens were told before, or are old news.
    let mut starting = true;
    loop {
        revive(app, paths);
        if let Ok(update) = get_json::<UpdateView>(&token, "/v1/updates") {
            let version = update.latest.map(|latest| latest.version);
            if update.phase == "available" && version.is_some() && announced != version {
                notify(
                    app,
                    &format!(
                        "Heimdall {} disponível",
                        version.as_deref().unwrap_or_default()
                    ),
                    "Abra o Heimdall para ver as novidades e atualizar.",
                    None,
                );
                announced = version;
            }
            // The operator confirmed in the console and the gateway checked the file again.
            if update.phase == "installing" {
                if let Some(installer) = update.installer {
                    match run_installer(Path::new(&installer)) {
                        Ok(()) => app.exit(0),
                        Err(error) => notify(app, "A atualização não começou", &error, None),
                    }
                }
            }
        }
        for pattern in fetch_patterns(&token).unwrap_or_default() {
            if pattern.state == "pending" && seen.insert(format!("pattern:{}", pattern.id)) {
                notify(
                    app,
                    &format!("{} pede para rodar sem perguntar", pattern.agent_name),
                    &format!(
                        "Comandos parecidos em {}\nMotivo: {}",
                        pattern.connection_name,
                        clip(&pattern.reason, 180)
                    ),
                    None,
                );
            }
        }
        match (fetch(&token, "awaiting_approval"), fetch(&token, "failed")) {
            (Ok(pending), Ok(failed)) => {
                for request in &pending {
                    if seen.insert(format!("{}:{}", request.id, request.state)) {
                        notify(
                            app,
                            &format!("Aprovação pendente · {}", request.agent_name),
                            &format!(
                                "{} em {}\nFinalidade: {}",
                                request.operation_name,
                                request.connection_name,
                                clip(&request.purpose, 180)
                            ),
                            Some(&request.id),
                        );
                    }
                }
                for request in &failed {
                    if seen.insert(format!("{}:{}", request.id, request.state)) && !starting {
                        notify(
                            app,
                            "Execução falhou",
                            &format!("{} em {}", request.operation_name, request.connection_name),
                            Some(&request.id),
                        );
                    }
                }
                starting = false;
                let key = pending
                    .iter()
                    .map(|r| r.id.as_str())
                    .collect::<Vec<_>>()
                    .join(",");
                if shown.as_ref() != Some(&key) {
                    shown = Some(key);
                    let _ = update_tray(app, &pending);
                }
            }
            (Err(error), _) | (_, Err(error)) => {
                set_status(
                    app,
                    &format!("Heimdall · sem conexão com o gateway ({error})"),
                );
                shown = None;
            }
        }
        // Cheap file check; a network call happens only once the token is due.
        if let Ok(renewed) = renew_token(paths) {
            token = renewed;
        }
        thread::sleep(POLL);
    }
}

fn get_json<T: serde::de::DeserializeOwned>(token: &str, path: &str) -> Result<T, String> {
    ureq::get(format!("{ORIGIN}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .call()
        .and_then(|mut response| response.body_mut().read_json())
        .map_err(|e| e.to_string())
}

/// Starts the verified installer; the caller exits so it can replace the running files.
/// Windows: the MSI upgrades in place and opens Heimdall again (AUTOLAUNCHAPP). Linux: the
/// new AppImage takes the old one's place and starts once this one has closed.
fn run_installer(installer: &Path) -> Result<(), String> {
    if cfg!(windows) {
        Command::new("msiexec")
            .arg("/i")
            .arg(installer)
            .args(["/passive", "AUTOLAUNCHAPP=True"])
            .spawn()
            .map_err(|e| format!("msiexec: {e}"))?;
        return Ok(());
    }
    let current = PathBuf::from(std::env::var_os("APPIMAGE").ok_or("não é um AppImage")?);
    let staged = current.with_extension("new");
    fs::copy(installer, &staged).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&staged, fs::Permissions::from_mode(0o755))
            .map_err(|e| e.to_string())?;
    }
    fs::rename(&staged, &current).map_err(|e| e.to_string())?;
    // Single-instance would hand a launch made now to this process, which is exiting.
    Command::new("sh")
        .args(["-c", "sleep 2; exec \"$0\"", &current.to_string_lossy()])
        .stdin(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn fetch(token: &str, state: &str) -> Result<Vec<RequestView>, String> {
    ureq::get(format!(
        "{ORIGIN}/v1/console/requests?state={state}&limit=50"
    ))
    .header("Authorization", format!("Bearer {token}"))
    .call()
    .and_then(|mut response| response.body_mut().read_json())
    .map_err(|e| e.to_string())
}

fn fetch_patterns(token: &str) -> Result<Vec<PatternView>, String> {
    ureq::get(format!("{ORIGIN}/v1/console/patterns"))
        .header("Authorization", format!("Bearer {token}"))
        .call()
        .and_then(|mut response| response.body_mut().read_json())
        .map_err(|e| e.to_string())
}

fn clip(text: &str, limit: usize) -> String {
    match text.char_indices().nth(limit) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// Clicking the notification opens the console, on `request` when given.
fn notify(app: &AppHandle, title: &str, body: &str, request: Option<&str>) {
    // The plugin ignores clicks on Windows; the toast's own activation event does not.
    #[cfg(windows)]
    {
        let handle = app.clone();
        let request = request.map(str::to_owned);
        let shown = tauri_winrt_notification::Toast::new(&app.config().identifier)
            .title(title)
            .text1(body)
            .on_activated(move |_| {
                show_console(&handle, request.as_deref());
                Ok(())
            })
            .show();
        if shown.is_ok() {
            return;
        }
    }
    #[cfg(not(windows))]
    let _ = request;
    let _ = app.notification().builder().title(title).body(body).show();
}

fn build_tray(app: &AppHandle) -> tauri::Result<()> {
    TrayIconBuilder::with_id("heimdall")
        .icon(app.default_window_icon().cloned().expect("bundle icon"))
        .tooltip("Heimdall · iniciando")
        .menu(&tray_menu(app, &[])?)
        .show_menu_on_left_click(true)
        .on_menu_event(|app, event| match event.id().as_ref() {
            "open" => show_console(app, None),
            "autostart" => {
                let launcher = app.autolaunch();
                let _ = if launcher.is_enabled().unwrap_or(false) {
                    launcher.disable()
                } else {
                    launcher.enable()
                };
            }
            "quit" => app.exit(0),
            id => {
                if let Some(request) = id.strip_prefix("request:") {
                    show_console(app, Some(request));
                }
            }
        })
        .build(app)?;
    Ok(())
}

fn tray_menu(app: &AppHandle, pending: &[RequestView]) -> tauri::Result<Menu<Wry>> {
    let menu = Menu::new(app)?;
    menu.append(&MenuItem::with_id(
        app,
        "open",
        "Abrir console",
        true,
        None::<&str>,
    )?)?;
    menu.append(&PredefinedMenuItem::separator(app)?)?;
    let heading = match pending.len() {
        0 => "Nenhuma aprovação pendente".to_owned(),
        n => format!("Aprovações pendentes ({n})"),
    };
    menu.append(&MenuItem::new(app, heading, false, None::<&str>)?)?;
    for request in pending.iter().take(TRAY_ITEMS) {
        let label = clip(
            &format!(
                "{} · {} · {}",
                request.agent_name, request.operation_name, request.connection_name
            ),
            80,
        );
        menu.append(&MenuItem::with_id(
            app,
            format!("request:{}", request.id),
            label,
            true,
            None::<&str>,
        )?)?;
    }
    menu.append(&PredefinedMenuItem::separator(app)?)?;
    let autostart = app.autolaunch().is_enabled().unwrap_or(false);
    menu.append(&CheckMenuItem::with_id(
        app,
        "autostart",
        "Iniciar com o sistema",
        true,
        autostart,
        None::<&str>,
    )?)?;
    menu.append(&MenuItem::with_id(
        app,
        "quit",
        "Sair e parar o gateway",
        true,
        None::<&str>,
    )?)?;
    Ok(menu)
}

fn update_tray(app: &AppHandle, pending: &[RequestView]) -> tauri::Result<()> {
    let menu = tray_menu(app, pending)?;
    if let Some(tray) = app.tray_by_id("heimdall") {
        tray.set_menu(Some(menu))?;
        tray.set_tooltip(Some(match pending.len() {
            0 => "Heimdall · nenhuma aprovação pendente".to_owned(),
            n => format!("Heimdall · {n} aprovação(ões) pendente(s)"),
        }))?;
    }
    Ok(())
}

fn set_status(app: &AppHandle, text: &str) {
    if let Some(tray) = app.tray_by_id("heimdall") {
        let _ = tray.set_tooltip(Some(text));
    }
}

/// The console address with a stamp of the bundled build. The webview cache outlives an
/// uninstall, so a new stamp keeps an index.html cached by an older version from loading.
fn console_url(app: &AppHandle) -> String {
    let stamp = app
        .path()
        .resource_dir()
        .ok()
        .and_then(|dir| fs::read(dir.join("console").join("index.html")).ok())
        .map(|page| {
            let mut hasher = DefaultHasher::new();
            page.hash(&mut hasher);
            format!("{:016x}", hasher.finish())
        })
        .unwrap_or_default();
    format!("{CONSOLE}?build={stamp}")
}

/// Open (or focus) the console, optionally on one request's drawer.
fn show_console(app: &AppHandle, request: Option<&str>) {
    let url = match request {
        Some(id) => format!("{}#request={id}", console_url(app)),
        None => console_url(app),
    };
    if let Some(window) = app.get_webview_window("main") {
        if request.is_some() {
            if let Ok(url) = url.parse::<tauri::Url>() {
                let _ = window.navigate(url);
            }
        }
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
        return;
    }
    let root = data_root(app).ok();
    let token = root
        .as_ref()
        .and_then(|root| fs::read_to_string(root.join("operator.token")).ok())
        .unwrap_or_default();
    // Sign the console in with the desktop operator token, on the gateway origin only.
    let script = format!(
        "if (location.origin === {origin} && !sessionStorage.getItem('heimdall_operator_token')) \
         sessionStorage.setItem('heimdall_operator_token', {token});",
        origin = serde_json::to_string(ORIGIN).unwrap(),
        token = serde_json::to_string(token.trim()).unwrap(),
    );
    let Ok(url) = url.parse::<tauri::Url>() else {
        return;
    };
    let app = app.clone();
    // Window creation must not block the tray thread.
    let _ = app.clone().run_on_main_thread(move || {
        let mut builder = WebviewWindowBuilder::new(&app, "main", WebviewUrl::External(url));
        // The webview profile lives with the rest of the data, not in a folder named after the app id.
        if let Some(root) = root {
            builder = builder.data_directory(root);
        }
        if let Ok(window) = builder
            .title("Heimdall")
            .inner_size(1380.0, 900.0)
            .min_inner_size(900.0, 650.0)
            // Dark frame and no white flash before the console paints (console --bg).
            .theme(Some(tauri::Theme::Dark))
            .background_color(tauri::window::Color(14, 17, 22, 255))
            .initialization_script(&script)
            .build()
        {
            #[cfg(windows)]
            if let Ok(hwnd) = window.hwnd() {
                paint_title_bar(hwnd.0);
            }
            let hide = window.clone();
            window.on_window_event(move |event| {
                if let WindowEvent::CloseRequested { api, .. } = event {
                    api.prevent_close();
                    // Saved on hide too: a Windows shutdown may never reach the app's exit.
                    let _ = hide.app_handle().save_window_state(WINDOW_STATE);
                    let _ = hide.hide();
                }
            });
        }
    });
}

/// Windows 11: paint the native title bar in the console's rail colors, keeping the system
/// buttons, snap layouts and border resizing. Windows 10 ignores these and stays dark.
#[cfg(windows)]
fn paint_title_bar(hwnd: *mut std::ffi::c_void) {
    use windows_sys::Win32::Graphics::Dwm::{
        DwmSetWindowAttribute, DWMWA_BORDER_COLOR, DWMWA_CAPTION_COLOR, DWMWA_TEXT_COLOR,
    };
    // COLORREF is 0x00BBGGRR: rail #0a0c10, ink #e3e6eb, line #222833.
    for (attribute, color) in [
        (DWMWA_CAPTION_COLOR, 0x0010_0c0a_u32),
        (DWMWA_TEXT_COLOR, 0x00eb_e6e3),
        (DWMWA_BORDER_COLOR, 0x0033_2822),
    ] {
        // SAFETY: a live window handle and a 4-byte COLORREF, as DwmSetWindowAttribute expects.
        unsafe {
            DwmSetWindowAttribute(
                hwnd,
                attribute as u32,
                (&raw const color).cast(),
                size_of::<u32>() as u32,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::migrate;
    use std::fs;

    #[test]
    fn migration_moves_the_first_legacy_folder_once() {
        let base = std::env::temp_dir().join(format!("heimdall-migrate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let (app_id, sentry, root) = (
            base.join("dev.heimdall.gateway.console"),
            base.join("dev.sentry.gateway.console"),
            base.join("Heimdall"),
        );
        fs::create_dir_all(app_id.join("data")).unwrap();
        fs::write(app_id.join("master.key"), b"key").unwrap();
        fs::create_dir_all(&sentry).unwrap();
        let legacy = [app_id.clone(), sentry.clone()];

        migrate(&root, &legacy).unwrap();
        assert_eq!(fs::read(root.join("master.key")).unwrap(), b"key");
        assert!(root.join("data").is_dir());
        assert!(!app_id.exists());
        // Already migrated: the older folder stays where it is.
        migrate(&root, &legacy).unwrap();
        assert!(sentry.is_dir());

        // Fresh install: nothing to move, nothing created.
        let fresh = base.join("fresh");
        migrate(&fresh, &[base.join("missing")]).unwrap();
        assert!(!fresh.exists());
        fs::remove_dir_all(&base).unwrap();
    }
}
