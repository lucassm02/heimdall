//! Update check against the project's GitHub releases. The service checks and, for the desktop
//! app, downloads the installer and checks it against the SHA-256 GitHub publishes for it. The
//! desktop app runs it only after the operator asks (it polls this status). A server install
//! only learns that a new version exists.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::Duration,
};
use tokio::io::AsyncWriteExt;

const REPO: &str = "lucassm02/heimdall";
const CHECK_EVERY: Duration = Duration::from_secs(6 * 3600);
const MAX_INSTALLER: u64 = 512 * 1024 * 1024;

/// This build's version; release builds stamp the exact tag (`1.0.0-rc.5`), since installers
/// carry only `1.0.0`.
pub const VERSION: &str = match option_env!("HEIMDALL_RELEASE") {
    Some(version) if !version.is_empty() => version,
    _ => env!("CARGO_PKG_VERSION"),
};

#[derive(Clone, Serialize, Default)]
pub struct Status {
    pub current: &'static str,
    /// idle, checking, current, available, downloading, ready, installing or error.
    pub phase: &'static str,
    pub latest: Option<Release>,
    pub checked_at: Option<i64>,
    pub progress: Option<u8>,
    pub error: Option<String>,
    /// The desktop app can install it here; elsewhere the operator downloads it.
    pub installable: bool,
    /// The verified installer, for the desktop app (ready and installing).
    pub installer: Option<String>,
    /// Set once after an update: the version this one replaced, and what changed.
    pub updated_from: Option<String>,
    pub installed_notes: Option<String>,
}

#[derive(Clone, Serialize)]
pub struct Release {
    pub version: String,
    pub notes: String,
    pub page: String,
    pub published_at: String,
    #[serde(skip)]
    assets: Vec<Asset>,
}

#[derive(Clone, Deserialize)]
struct Asset {
    name: String,
    size: u64,
    #[serde(default)]
    digest: Option<String>,
    browser_download_url: String,
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    body: Option<String>,
    html_url: String,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    assets: Vec<Asset>,
}

struct State {
    status: Status,
    data_dir: PathBuf,
}

static STATE: OnceLock<Mutex<State>> = OnceLock::new();

fn state() -> &'static Mutex<State> {
    STATE.get_or_init(|| {
        Mutex::new(State {
            status: Status {
                current: VERSION,
                phase: "idle",
                ..Status::default()
            },
            data_dir: PathBuf::new(),
        })
    })
}

fn set(change: impl FnOnce(&mut Status)) {
    change(&mut state().lock().unwrap().status);
}

pub fn status() -> Status {
    state().lock().unwrap().status.clone()
}

/// `msi` or `appimage` when the desktop app started the service and can run that installer.
fn package() -> Option<String> {
    std::env::var("HEIMDALL_UPDATE_PACKAGE")
        .ok()
        .filter(|kind| kind == "msi" || kind == "appimage")
}

/// Starts the periodic check, unless HEIMDALL_UPDATE_CHECK=off.
pub fn start(data_dir: &Path) {
    {
        let mut state = state().lock().unwrap();
        state.data_dir = data_dir.to_owned();
        state.status.installable = package().is_some();
    }
    let previous = remember_version(data_dir);
    if std::env::var("HEIMDALL_UPDATE_CHECK").is_ok_and(|value| value == "off") {
        return;
    }
    tokio::spawn(async move {
        if let Some(previous) = previous {
            let notes = notes_of(VERSION).await.unwrap_or_default();
            set(|status| {
                status.updated_from = Some(previous);
                status.installed_notes = Some(notes);
            });
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
        loop {
            check().await;
            tokio::time::sleep(CHECK_EVERY).await;
        }
    });
}

/// Records this version; returns the one that ran before when it was older.
fn remember_version(data_dir: &Path) -> Option<String> {
    let file = data_dir.join("version");
    let previous = std::fs::read_to_string(&file).ok();
    let _ = std::fs::write(&file, VERSION);
    previous
        .map(|text| text.trim().to_owned())
        .filter(|previous| newer(VERSION, previous))
}

/// The operator read what changed in this version.
pub fn seen() {
    set(|status| {
        status.updated_from = None;
        status.installed_notes = None;
    });
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent(concat!("Heimdall/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default()
}

async fn releases() -> Result<Vec<GitHubRelease>, String> {
    client()
        .get(format!(
            "https://api.github.com/repos/{REPO}/releases?per_page=30"
        ))
        .header("accept", "application/vnd.github+json")
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| error.to_string())?
        .json()
        .await
        .map_err(|error| error.to_string())
}

async fn notes_of(version: &str) -> Option<String> {
    let release: GitHubRelease = client()
        .get(format!(
            "https://api.github.com/repos/{REPO}/releases/tags/v{version}"
        ))
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()?;
    release.body
}

/// Checks GitHub now. Prereleases count only when this build is one (release candidates
/// follow release candidates; stable installs see stable versions).
pub async fn check() {
    if matches!(status().phase, "checking" | "downloading" | "installing") {
        return;
    }
    let before = status();
    set(|status| {
        status.phase = "checking";
        status.error = None;
    });
    let found = releases().await.map(|list| pick(list, VERSION));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64);
    set(|status| {
        status.checked_at = Some(now);
        match found {
            Err(error) => {
                status.phase = if before.phase == "ready" {
                    "ready"
                } else {
                    "error"
                };
                status.error = Some(format!("Não foi possível consultar o GitHub: {error}"));
            }
            Ok(None) => {
                status.phase = "current";
                status.latest = None;
                status.installer = None;
            }
            Ok(Some(release)) => {
                let same = before.latest.as_ref().map(|r| &r.version) == Some(&release.version);
                status.phase = if same && before.phase == "ready" {
                    "ready"
                } else {
                    "available"
                };
                if !same {
                    status.installer = None;
                }
                status.latest = Some(release);
            }
        }
    });
}

fn pick(list: Vec<GitHubRelease>, current: &str) -> Option<Release> {
    let prerelease = current.contains('-');
    list.into_iter()
        .filter(|release| !release.draft)
        .filter_map(|release| {
            let version = release.tag_name.strip_prefix('v')?.to_owned();
            let key = version_key(&version)?;
            (prerelease || !version.contains('-')).then_some((key, version, release))
        })
        .max_by(|a, b| a.0.cmp(&b.0))
        .filter(|(_, version, _)| newer(version, current))
        .map(|(_, version, release)| Release {
            version,
            notes: release.body.unwrap_or_default(),
            page: release.html_url,
            published_at: release.published_at.unwrap_or_default(),
            assets: release.assets,
        })
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Number(u64),
    Text(String),
}

type VersionKey = (u64, u64, u64, bool, Vec<Part>);

/// Semantic-version order: `1.0.0-rc.2` < `1.0.0-rc.10` < `1.0.0` < `1.0.1`.
fn version_key(version: &str) -> Option<VersionKey> {
    let (core, pre) = match version.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (version, None),
    };
    let mut numbers = core.split('.').map(|part| part.parse::<u64>().ok());
    let (major, minor, patch) = (numbers.next()??, numbers.next()??, numbers.next()??);
    if numbers.next().is_some() {
        return None;
    }
    let parts = pre
        .unwrap_or("")
        .split('.')
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse()
                .map(Part::Number)
                .unwrap_or_else(|_| Part::Text(part.to_owned()))
        })
        .collect();
    Some((major, minor, patch, pre.is_none(), parts))
}

pub fn newer(candidate: &str, installed: &str) -> bool {
    match (version_key(candidate), version_key(installed)) {
        (Some(a), Some(b)) => a > b,
        _ => false,
    }
}

/// The installer file of `version` for this package. Installers carry only the core version.
fn asset_name(kind: &str, version: &str, language: &str) -> String {
    let core = version.split('-').next().unwrap_or(version);
    match kind {
        "msi" => format!("Heimdall_{core}_x64_{language}.msi"),
        _ => format!("Heimdall_{core}_amd64.AppImage"),
    }
}

/// Downloads the installer into the data folder and checks size and SHA-256 against GitHub.
pub async fn download(language: &str) -> Result<(), &'static str> {
    let kind = package().ok_or("not installable")?;
    let language = if language == "en-US" {
        "en-US"
    } else {
        "pt-BR"
    };
    let current = status();
    let release = current.latest.clone().ok_or("nothing to download")?;
    if !matches!(current.phase, "available" | "error") {
        return Err("busy");
    }
    let name = asset_name(&kind, &release.version, language);
    let Some(asset) = release
        .assets
        .iter()
        .find(|asset| asset.name == name)
        .cloned()
    else {
        set(|status| {
            status.phase = "error";
            status.error = Some(format!(
                "A versão {} não tem o arquivo {name}.",
                release.version
            ));
        });
        return Err("missing asset");
    };
    set(|status| {
        status.phase = "downloading";
        status.progress = Some(0);
        status.error = None;
    });
    let folder = state().lock().unwrap().data_dir.join("updates");
    tokio::spawn(async move {
        let result = fetch(&asset, &folder).await;
        set(|status| {
            status.progress = None;
            match result {
                Ok(path) => {
                    status.phase = "ready";
                    status.installer = Some(path.to_string_lossy().into_owned());
                }
                Err(error) => {
                    status.phase = "error";
                    status.error = Some(error);
                }
            }
        });
    });
    Ok(())
}

async fn fetch(asset: &Asset, folder: &Path) -> Result<PathBuf, String> {
    let expected = asset
        .digest
        .as_deref()
        .and_then(|digest| digest.strip_prefix("sha256:"))
        .filter(|hex| hex.len() == 64)
        .ok_or("O GitHub não publicou o SHA-256 deste instalador.")?
        .to_ascii_lowercase();
    if asset.size == 0 || asset.size > MAX_INSTALLER {
        return Err("Tamanho do instalador inesperado.".into());
    }
    let _ = tokio::fs::remove_dir_all(folder).await;
    tokio::fs::create_dir_all(folder)
        .await
        .map_err(|error| error.to_string())?;
    let path = folder.join(&asset.name);
    let partial = folder.join(format!("{}.part", asset.name));
    let mut response = client()
        .get(&asset.browser_download_url)
        .timeout(Duration::from_secs(30 * 60))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| format!("Falha ao baixar: {error}"))?;
    let mut file = tokio::fs::File::create(&partial)
        .await
        .map_err(|error| error.to_string())?;
    let mut hash = Sha256::new();
    let mut received = 0_u64;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format!("Falha ao baixar: {error}"))?
    {
        received += chunk.len() as u64;
        if received > asset.size {
            return Err("O download passou do tamanho publicado.".into());
        }
        hash.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|error| error.to_string())?;
        let progress = (received * 100 / asset.size) as u8;
        set(|status| status.progress = Some(progress));
    }
    file.flush().await.map_err(|error| error.to_string())?;
    drop(file);
    if received != asset.size || hex(&hash.finalize()) != expected {
        let _ = tokio::fs::remove_file(&partial).await;
        return Err("O instalador baixado não confere com o SHA-256 publicado no GitHub.".into());
    }
    tokio::fs::rename(&partial, &path)
        .await
        .map_err(|error| error.to_string())?;
    Ok(path)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Checks the downloaded installer again and hands it to the desktop app, which runs it and
/// closes Heimdall.
pub async fn install() -> Result<(), &'static str> {
    let current = status();
    let (Some(path), Some(release)) = (current.installer.clone(), current.latest.clone()) else {
        return Err("nothing to install");
    };
    if current.phase != "ready" {
        return Err("not ready");
    }
    let name = Path::new(&path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_owned();
    let asset = release
        .assets
        .iter()
        .find(|asset| asset.name == name)
        .ok_or("unknown installer")?;
    let expected = asset
        .digest
        .as_deref()
        .and_then(|digest| digest.strip_prefix("sha256:"))
        .unwrap_or_default()
        .to_ascii_lowercase();
    let bytes = tokio::fs::read(&path).await.map_err(|_| "installer gone")?;
    if hex(&Sha256::digest(&bytes)) != expected {
        set(|status| {
            status.phase = "error";
            status.installer = None;
            status.error = Some("O instalador mudou depois do download. Baixe de novo.".into());
        });
        return Err("installer changed");
    }
    set(|status| status.phase = "installing");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn release(tag: &str, draft: bool) -> GitHubRelease {
        GitHubRelease {
            tag_name: tag.into(),
            draft,
            body: Some(format!("notes {tag}")),
            html_url: format!("https://github.com/{REPO}/releases/tag/{tag}"),
            published_at: None,
            assets: Vec::new(),
        }
    }

    #[test]
    fn versions_follow_semantic_order() {
        assert!(newer("1.0.0", "1.0.0-rc.4"));
        assert!(newer("1.0.0-rc.10", "1.0.0-rc.4"));
        assert!(newer("1.0.1", "1.0.0"));
        assert!(newer("1.10.0", "1.9.9"));
        assert!(!newer("1.0.0", "1.0.0"));
        assert!(!newer("1.0.0-rc.5", "1.0.0"));
        assert!(!newer("garbage", "1.0.0"));
    }

    #[test]
    fn stable_installs_skip_prereleases_and_candidates_follow_candidates() {
        let list = || {
            vec![
                release("v1.1.0-rc.1", false),
                release("v1.0.1", false),
                release("v2.0.0", true),
                release("v1.0.0", false),
            ]
        };
        assert_eq!(pick(list(), "1.0.0").unwrap().version, "1.0.1");
        assert_eq!(pick(list(), "1.0.1-rc.2").unwrap().version, "1.1.0-rc.1");
        assert!(pick(list(), "1.0.1").is_none());
    }

    /// Serves `body` once over plain HTTP on loopback.
    fn serve(body: &'static [u8]) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/installer", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 4096]);
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
        });
        url
    }

    #[tokio::test]
    async fn downloads_keep_only_installers_matching_the_published_digest() {
        let folder = std::env::temp_dir().join(format!("heimdall-update-{}", std::process::id()));
        let asset = |url: String, digest: String| Asset {
            name: "Heimdall_9.9.9_x64_pt-BR.msi".into(),
            size: 7,
            digest: Some(digest),
            browser_download_url: url,
        };
        let good = format!("sha256:{}", hex(&Sha256::digest(b"genuine")));
        let path = fetch(&asset(serve(b"genuine"), good.clone()), &folder)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"genuine");
        assert!(fetch(&asset(serve(b"tamper!"), good), &folder)
            .await
            .is_err());
        assert!(!folder.join("Heimdall_9.9.9_x64_pt-BR.msi").exists());
        let _ = std::fs::remove_dir_all(&folder);
    }

    #[test]
    fn installer_names_carry_the_core_version() {
        assert_eq!(
            asset_name("msi", "1.0.0-rc.5", "pt-BR"),
            "Heimdall_1.0.0_x64_pt-BR.msi"
        );
        assert_eq!(
            asset_name("appimage", "1.2.0", ""),
            "Heimdall_1.2.0_amd64.AppImage"
        );
    }
}
