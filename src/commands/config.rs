use std::fs;

use anyhow::{Result, bail};
use clap::{Args, Subcommand};
use serde_json::json;

#[derive(Debug, Args)]
pub struct ConfigArgs {
    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,

    #[command(subcommand)]
    pub command: Option<ConfigCommand>,
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    Path,
    Init(ConfigInitArgs),
}

#[derive(Debug, Args)]
pub struct ConfigInitArgs {
    #[arg(long, help = "Overwrite an existing config file")]
    pub force: bool,
}

pub fn run(args: ConfigArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("config", json, || run_inner(args))
}

fn run_inner(args: ConfigArgs) -> Result<()> {
    match args.command {
        Some(ConfigCommand::Path) => {
            let path = crate::config::config_file_path()?;
            if args.json {
                crate::output::report::print_json(&json!({
                    "report_version": crate::output::report::REPORT_VERSION,
                    "kind": "config_path_report",
                    "path": path.display().to_string(),
                    "exists": path.exists(),
                }))
            } else {
                println!("{}", path.display());
                Ok(())
            }
        }
        Some(ConfigCommand::Init(init_args)) => run_init(init_args, args.json),
        None => {
            let config = crate::config::resolve()?;
            if args.json {
                crate::output::config::print_json(&config)
            } else {
                crate::output::config::print_text(&config)
            }
        }
    }
}

fn run_init(args: ConfigInitArgs, json: bool) -> Result<()> {
    let path = crate::config::config_file_path()?;
    let overwritten = path.exists();
    if path.exists() && !args.force {
        bail!(
            "config file already exists: {} (pass --force to overwrite)",
            path.display()
        )
    }

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    crate::config::save(&path, &crate::config::starter()?)?;
    if json {
        crate::output::report::print_json(&json!({
            "report_version": crate::output::report::REPORT_VERSION,
            "kind": "config_init_report",
            "path": path.display().to_string(),
            "created": true,
            "overwritten": overwritten,
        }))
    } else {
        println!("wrote config: {}", path.display());
        Ok(())
    }
}
