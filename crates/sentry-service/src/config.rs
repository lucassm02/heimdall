use std::{env, net::SocketAddr, path::PathBuf};

pub const CONFIG_VERSION: u32 = 1;

#[derive(Debug, Clone)]
pub struct Config {
    pub data_dir: PathBuf,
    pub bind: SocketAddr,
    pub worker_bin: PathBuf,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let version = env::var("SENTRY_CONFIG_VERSION")
            .unwrap_or_else(|_| CONFIG_VERSION.to_string())
            .parse::<u32>()
            .map_err(|_| "SENTRY_CONFIG_VERSION must be a number")?;
        if version != CONFIG_VERSION {
            return Err(format!("unsupported SENTRY_CONFIG_VERSION: {version}"));
        }
        let data_dir = match env::var("SENTRY_DATA_DIR") {
            Ok(value) if value.trim().is_empty() => {
                return Err("SENTRY_DATA_DIR must not be empty".into())
            }
            Ok(value) => PathBuf::from(value),
            Err(env::VarError::NotPresent) => env::current_dir()
                .map_err(|_| "cannot determine current directory")?
                .join("data"),
            Err(_) => return Err("SENTRY_DATA_DIR must be valid UTF-8".into()),
        };
        let bind = env::var("SENTRY_BIND")
            .unwrap_or_else(|_| "127.0.0.1:47821".into())
            .parse::<SocketAddr>()
            .map_err(|_| "SENTRY_BIND must be a socket address such as 127.0.0.1:47821")?;
        let worker_bin = match env::var("SENTRY_WORKER_BIN") {
            Ok(value) if value.trim().is_empty() => {
                return Err("SENTRY_WORKER_BIN must not be empty".into())
            }
            Ok(value) => PathBuf::from(value),
            Err(env::VarError::NotPresent) => env::current_exe()
                .map_err(|_| "cannot find service executable")?
                .with_file_name(format!("sentry-worker{}", env::consts::EXE_SUFFIX)),
            Err(_) => return Err("SENTRY_WORKER_BIN must be valid UTF-8".into()),
        };
        Ok(Self {
            data_dir,
            bind,
            worker_bin,
        })
    }
}
