use anyhow::Result;
use clap::Args;
use serde::Serialize;

use crate::output::report::{REPORT_VERSION, print_json};

#[derive(Debug, Clone, Args)]
pub struct StatusArgs {
    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,
}

pub fn run(args: StatusArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("status", json, || run_inner(json))
}

fn run_inner(json: bool) -> Result<()> {
    let config = crate::config::resolve()?;
    let aa = crate::source::aa::load_live_state(&config)?;

    let report = StatusReport {
        report_version: REPORT_VERSION,
        kind: "status_report",
        state_path: config.state_path().display().to_string(),
        corpus_store_path: config.corpus_store_path().display().to_string(),
        index_store_path: config.index_store_path().display().to_string(),
        aa,
    };

    if json {
        print_json(&report)
    } else {
        print_text(&report);
        Ok(())
    }
}

fn print_text(report: &StatusReport) {
    println!("state_path: {}", report.state_path);
    println!("corpus_store_path: {}", report.corpus_store_path);
    println!("index_store_path: {}", report.index_store_path);

    match &report.aa {
        Some(aa) => {
            println!("aa.ready: true");
            println!("aa.refresh_id: {}", aa.refresh_id);
            println!("aa.refreshed_at: {}", aa.refreshed_at);
            match aa.subset.as_ref() {
                Some(subset) if subset.is_active() => {
                    println!(
                        "aa.subset.languages_any: {}",
                        subset.languages_any.join(", ")
                    );
                    println!(
                        "aa.subset.include_unknown_language: {}",
                        subset.include_unknown_language
                    );
                }
                _ => println!("aa.subset: full"),
            }
            println!("aa.corpus_path: {}", aa.corpus_path);
            println!("aa.index_path: {}", aa.index_path);
            println!("aa.index_built: {}", aa.index_built);
            println!("aa.shard_count: {}", aa.shard_count);
            println!("aa.parsed_document_count: {}", aa.parsed_document_count);
            println!("aa.document_count: {}", aa.document_count);
            println!(
                "aa.filtered_out_document_count: {}",
                aa.filtered_out_document_count
            );
            println!("aa.identifier_count: {}", aa.identifier_count);
        }
        None => println!("aa.ready: false"),
    }
}

#[derive(Debug, Serialize)]
struct StatusReport {
    report_version: u32,
    kind: &'static str,
    state_path: String,
    corpus_store_path: String,
    index_store_path: String,
    aa: Option<crate::source::aa::LiveState>,
}
