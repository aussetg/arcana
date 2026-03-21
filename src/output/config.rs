use anyhow::Result;
use serde_json::json;

use crate::config::{Resolved, ResolvedConfig};
use crate::output::report::{REPORT_VERSION, print_json as print_report_json};

pub fn print_text(config: &ResolvedConfig) -> Result<()> {
    println!("config_file: {}", config.config_file.display());
    println!("config_exists: {}", config.config_exists);

    print_resolved("state_path", &config.state_path, |path| {
        path.display().to_string()
    });
    print_resolved("corpus_store_path", &config.corpus_store_path, |path| {
        path.display().to_string()
    });
    print_resolved("index_store_path", &config.index_store_path, |path| {
        path.display().to_string()
    });
    print_resolved("download_dir", &config.download_dir, |path| {
        path.display().to_string()
    });
    print_resolved("secret_key_env", &config.secret_key_env, Clone::clone);
    println!("secret_key_set: {}", config.secret_key_is_set());
    print_resolved(
        "fast_download_api_url",
        &config.fast_download_api_url,
        Clone::clone,
    );

    Ok(())
}

pub fn print_json(config: &ResolvedConfig) -> Result<()> {
    print_report_json(&json!({
        "report_version": REPORT_VERSION,
        "kind": "config_report",
        "config_file": config.config_file.display().to_string(),
        "config_exists": config.config_exists,
        "values": {
            "state_path": value_with_source(&config.state_path, |path| path.display().to_string()),
            "corpus_store_path": value_with_source(&config.corpus_store_path, |path| path.display().to_string()),
            "index_store_path": value_with_source(&config.index_store_path, |path| path.display().to_string()),
            "download_dir": value_with_source(&config.download_dir, |path| path.display().to_string()),
            "secret_key_env": value_with_source(&config.secret_key_env, Clone::clone),
            "secret_key_set": config.secret_key_is_set(),
            "fast_download_api_url": value_with_source(&config.fast_download_api_url, Clone::clone),
        },
    }))
}

fn value_with_source<T, U>(value: &Resolved<T>, f: impl FnOnce(&T) -> U) -> serde_json::Value
where
    U: serde::Serialize,
{
    json!({
        "value": f(&value.value),
        "source": value.source,
    })
}

fn print_resolved<T>(name: &str, value: &Resolved<T>, display: impl FnOnce(&T) -> String) {
    println!("{name}: {} [{}]", display(&value.value), value.source);
}
