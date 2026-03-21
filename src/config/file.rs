use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

const DEFAULT_SECRET_KEY_ENV: &str = "ANNAS_ARCHIVE_SECRET_KEY";
const DEFAULT_FAST_DOWNLOAD_API_URL: &str = "https://annas-archive.gl/dyn/api/fast_download.json";

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct FileConfig {
    pub state_path: Option<String>,
    pub corpus_store_path: Option<String>,
    pub index_store_path: Option<String>,
    pub download_dir: Option<String>,
    pub secret_key_env: Option<String>,
    pub fast_download_api_url: Option<String>,
}

pub fn load(path: &Path) -> Result<FileConfig> {
    if !path.exists() {
        return Ok(FileConfig::default());
    }

    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let config: FileConfig = serde_yaml::from_str(&content)
        .with_context(|| format!("failed to parse {}", path.display()))?;
    Ok(config)
}

pub fn save(path: &Path, config: &FileConfig) -> Result<()> {
    let serialized = serde_yaml::to_string(config).context("failed to serialize config")?;
    fs::write(path, serialized).with_context(|| format!("failed to write {}", path.display()))?;
    Ok(())
}

pub fn starter() -> Result<FileConfig> {
    let state_path = crate::config::state_dir()?;
    let corpus_store_path = state_path.join("corpora");
    let index_store_path = state_path.join("indexes");
    let download_dir = crate::config::path::xdg_user_dir("DOWNLOAD")?
        .or_else(|| crate::config::path::home_dir().map(|home| home.join("Downloads")))
        .unwrap_or_else(|| Path::new(".").to_path_buf());

    Ok(FileConfig {
        state_path: Some(crate::config::compact_tilde_path(state_path)),
        corpus_store_path: Some(crate::config::compact_tilde_path(corpus_store_path)),
        index_store_path: Some(crate::config::compact_tilde_path(index_store_path)),
        download_dir: Some(crate::config::compact_tilde_path(download_dir)),
        secret_key_env: Some(DEFAULT_SECRET_KEY_ENV.to_string()),
        fast_download_api_url: Some(DEFAULT_FAST_DOWNLOAD_API_URL.to_string()),
    })
}
