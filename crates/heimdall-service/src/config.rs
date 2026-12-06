use std::{
    env,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    sync::{OnceLock, RwLock},
};

use ipnet::IpNet;
use serde::{Deserialize, Serialize};

pub const CONFIG_VERSION: u32 = 1;

/// Present in the data directory when the operator opened the gateway to other machines.
/// Read once at start, so changing it needs a restart.
pub const NETWORK_FILE: &str = "network-access";

/// The address the service actually listens on, and whether that was left to the operator's
/// setting (a loopback HEIMDALL_BIND) rather than fixed by the deployment (Docker binds 0.0.0.0).
pub static LISTENING: OnceLock<(SocketAddr, bool)> = OnceLock::new();

/// Allowed addresses for network access, stored as the operator typed them.
pub const ALLOWLIST_FILE: &str = "allowed-ips.json";

/// Off by default; when on, only loopback and the listed addresses or ranges reach the gateway.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Allowlist {
    pub enabled: bool,
    pub entries: Vec<String>,
}

static ALLOWLIST: RwLock<(bool, Vec<IpNet>)> = RwLock::new((false, Vec::new()));

/// One address ("192.168.0.10") or range ("172.16.0.0/12"), IPv4 or IPv6.
pub fn parse_entry(entry: &str) -> Option<IpNet> {
    let entry = entry.trim();
    entry
        .parse::<IpNet>()
        .ok()
        .or_else(|| entry.parse::<std::net::IpAddr>().ok().map(IpNet::from))
}

impl Allowlist {
    /// Every entry must parse; an unreadable list never silently opens access.
    pub fn nets(&self) -> Result<Vec<IpNet>, String> {
        if self.entries.len() > 100 {
            return Err("at most 100 allowed addresses".into());
        }
        self.entries
            .iter()
            .map(|entry| parse_entry(entry).ok_or_else(|| format!("invalid address: {entry}")))
            .collect()
    }

    /// Makes this list the one every request is checked against, from now on.
    pub fn apply(&self) -> Result<(), String> {
        let nets = self.nets()?;
        *ALLOWLIST.write().unwrap_or_else(|e| e.into_inner()) = (self.enabled, nets);
        Ok(())
    }

    pub fn load(data_dir: &std::path::Path) -> Result<Self, String> {
        match std::fs::read(data_dir.join(ALLOWLIST_FILE)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|_| format!("{ALLOWLIST_FILE} is not a valid allowlist")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(format!("cannot read {ALLOWLIST_FILE}: {error}")),
        }
    }
}

/// The same computer always gets in, so the operator can never lock the console out.
pub fn allowed(peer: std::net::IpAddr) -> bool {
    let peer = peer.to_canonical();
    if peer.is_loopback() {
        return true;
    }
    let (enabled, nets) = &*ALLOWLIST.read().unwrap_or_else(|e| e.into_inner());
    !enabled || nets.iter().any(|net| net.contains(&peer))
}

/// Opens a loopback bind to every interface when the operator chose network access.
pub fn widen(bind: SocketAddr, network: bool) -> SocketAddr {
    if !network || !bind.ip().is_loopback() {
        return bind;
    }
    let any = if bind.is_ipv4() {
        Ipv4Addr::UNSPECIFIED.into()
    } else {
        Ipv6Addr::UNSPECIFIED.into()
    };
    SocketAddr::new(any, bind.port())
}

#[derive(Debug, Clone)]
pub struct Config {
    pub data_dir: PathBuf,
    pub bind: SocketAddr,
    pub worker_bin: PathBuf,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let version = env::var("HEIMDALL_CONFIG_VERSION")
            .unwrap_or_else(|_| CONFIG_VERSION.to_string())
            .parse::<u32>()
            .map_err(|_| "HEIMDALL_CONFIG_VERSION must be a number")?;
        if version != CONFIG_VERSION {
            return Err(format!("unsupported HEIMDALL_CONFIG_VERSION: {version}"));
        }
        let data_dir = match env::var("HEIMDALL_DATA_DIR") {
            Ok(value) if value.trim().is_empty() => {
                return Err("HEIMDALL_DATA_DIR must not be empty".into())
            }
            Ok(value) => PathBuf::from(value),
            Err(env::VarError::NotPresent) => env::current_dir()
                .map_err(|_| "cannot determine current directory")?
                .join("data"),
            Err(_) => return Err("HEIMDALL_DATA_DIR must be valid UTF-8".into()),
        };
        let bind = env::var("HEIMDALL_BIND")
            .unwrap_or_else(|_| "127.0.0.1:47821".into())
            .parse::<SocketAddr>()
            .map_err(|_| "HEIMDALL_BIND must be a socket address such as 127.0.0.1:47821")?;
        let worker_bin = match env::var("HEIMDALL_WORKER_BIN") {
            Ok(value) if value.trim().is_empty() => {
                return Err("HEIMDALL_WORKER_BIN must not be empty".into())
            }
            Ok(value) => PathBuf::from(value),
            Err(env::VarError::NotPresent) => env::current_exe()
                .map_err(|_| "cannot find service executable")?
                .with_file_name(format!("heimdall-worker{}", env::consts::EXE_SUFFIX)),
            Err(_) => return Err("HEIMDALL_WORKER_BIN must be valid UTF-8".into()),
        };
        Allowlist::load(&data_dir)?.apply()?;
        let configurable = bind.ip().is_loopback();
        let bind = widen(bind, data_dir.join(NETWORK_FILE).exists());
        let _ = LISTENING.set((bind, configurable));
        Ok(Self {
            data_dir,
            bind,
            worker_bin,
        })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn network_access_only_widens_a_loopback_bind() {
        let local = "127.0.0.1:47821".parse().unwrap();
        assert_eq!(super::widen(local, false), local);
        assert_eq!(super::widen(local, true).to_string(), "0.0.0.0:47821");
        assert_eq!(
            super::widen("[::1]:1".parse().unwrap(), true).to_string(),
            "[::]:1"
        );
        let fixed = "10.0.0.2:47821".parse().unwrap();
        assert_eq!(super::widen(fixed, true), fixed);
    }

    #[test]
    fn allowlist_admits_loopback_and_listed_ranges_only_when_enabled() {
        let ip = |text: &str| text.parse::<std::net::IpAddr>().unwrap();
        let list = |enabled, entries: &[&str]| super::Allowlist {
            enabled,
            entries: entries.iter().map(|e| e.to_string()).collect(),
        };
        assert!(list(true, &["10.0.0.0/8", "nope"]).apply().is_err());
        list(false, &["10.0.0.0/8"]).apply().unwrap();
        assert!(super::allowed(ip("192.168.1.9")));
        list(true, &["172.16.0.0/12", "192.168.1.9"])
            .apply()
            .unwrap();
        assert!(super::allowed(ip("172.24.16.5")));
        assert!(super::allowed(ip("192.168.1.9")));
        assert!(super::allowed(ip("::ffff:192.168.1.9")));
        assert!(super::allowed(ip("127.0.0.1")));
        assert!(super::allowed(ip("::1")));
        assert!(!super::allowed(ip("192.168.1.10")));
        list(false, &[]).apply().unwrap();
    }
}
