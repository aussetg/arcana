use anyhow::Result;
use serde::Serialize;

use crate::config::{Resolved, ResolvedConfig};
use crate::output::report::{REPORT_VERSION, print_json as print_report_json};

pub fn print_text(config: &ResolvedConfig) -> Result<()> {
    println!("config_file: {}", config.config_file.display());
    println!("config_exists: {}", config.config_exists);
    println!(
        "workspace_path: {} [{}]",
        config.workspace_path.value.display(),
        config.workspace_path.source
    );
    println!(
        "download_dir: {} [{}]",
        config.download_dir.value.display(),
        config.download_dir.source
    );
    println!(
        "secret_key_env: {} [{}]",
        config.secret_key_env.value, config.secret_key_env.source
    );
    println!("secret_key_set: {}", config.secret_key_is_set());
    println!(
        "fast_download_api_url: {} [{}]",
        config.fast_download_api_url.value, config.fast_download_api_url.source
    );

    Ok(())
}

pub fn print_json(config: &ResolvedConfig) -> Result<()> {
    print_report_json(&ConfigReport::from(config))
}

pub fn print_json_path(path: &std::path::Path, exists: bool) -> Result<()> {
    print_report_json(&ConfigPathReport {
        report_version: REPORT_VERSION,
        kind: "config_path_report",
        path: path.display().to_string(),
        exists,
    })
}

pub fn print_json_init(path: &std::path::Path, overwritten: bool) -> Result<()> {
    print_report_json(&ConfigInitReport {
        report_version: REPORT_VERSION,
        kind: "config_init_report",
        path: path.display().to_string(),
        created: true,
        overwritten,
    })
}

#[derive(Debug, Serialize)]
struct ConfigReport {
    report_version: u32,
    kind: &'static str,
    config_file: String,
    config_exists: bool,
    values: ConfigValues,
}

#[derive(Debug, Serialize)]
struct ConfigValues {
    workspace_path: ConfigValue<String>,
    download_dir: ConfigValue<String>,
    secret_key_env: ConfigValue<String>,
    secret_key_set: bool,
    fast_download_api_url: ConfigValue<String>,
}

#[derive(Debug, Serialize)]
struct ConfigValue<T> {
    value: T,
    source: crate::config::ValueSource,
}

#[derive(Debug, Serialize)]
struct ConfigPathReport {
    report_version: u32,
    kind: &'static str,
    path: String,
    exists: bool,
}

#[derive(Debug, Serialize)]
struct ConfigInitReport {
    report_version: u32,
    kind: &'static str,
    path: String,
    created: bool,
    overwritten: bool,
}

impl From<&ResolvedConfig> for ConfigReport {
    fn from(config: &ResolvedConfig) -> Self {
        Self {
            report_version: REPORT_VERSION,
            kind: "config_report",
            config_file: config.config_file.display().to_string(),
            config_exists: config.config_exists,
            values: ConfigValues {
                workspace_path: config_path_value(&config.workspace_path),
                download_dir: config_path_value(&config.download_dir),
                secret_key_env: config_string_value(&config.secret_key_env),
                secret_key_set: config.secret_key_is_set(),
                fast_download_api_url: config_string_value(&config.fast_download_api_url),
            },
        }
    }
}

fn config_path_value(value: &Resolved<std::path::PathBuf>) -> ConfigValue<String> {
    ConfigValue {
        value: value.value.display().to_string(),
        source: value.source,
    }
}

fn config_string_value(value: &Resolved<String>) -> ConfigValue<String> {
    ConfigValue {
        value: value.value.clone(),
        source: value.source,
    }
}
