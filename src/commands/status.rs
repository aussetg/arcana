use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::Args;
use serde::{Deserialize, Serialize};

use crate::output::report::{REPORT_VERSION, print_json};

#[derive(Debug, Clone, Args)]
pub struct StatusArgs {
    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,
}

pub fn run(args: StatusArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("status", json, || run_inner(args))
}

fn run_inner(args: StatusArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);

    let report = StatusReport {
        report_version: REPORT_VERSION,
        kind: "status_report",
        workspace: workspace.display().to_string(),
        current_corpus: load_current_corpus(&workspace)?,
        current_index: load_current_index(&workspace)?,
    };

    if args.json {
        print_json(&report)
    } else {
        print_text(&report);
        Ok(())
    }
}

fn print_text(report: &StatusReport) {
    println!("workspace: {}", report.workspace);

    if let Some(corpus) = &report.current_corpus {
        println!("current_corpus.generation_id: {}", corpus.generation_id);
        println!("current_corpus.corpus: {}", corpus.corpus);
        println!("current_corpus.path: {}", corpus.path);
    } else {
        println!("current_corpus: (unset)");
    }

    if let Some(index) = &report.current_index {
        println!("current_index.generation_id: {}", index.generation_id);
        println!("current_index.corpus: {}", index.corpus);
        println!("current_index.engine: {}", index.engine);
        println!("current_index.kind: {}", index.kind);
        println!(
            "current_index.built_from_corpus_generation_id: {}",
            index.built_from_corpus_generation_id
        );
        println!("current_index.path: {}", index.path);
    } else {
        println!("current_index: (unset)");
    }
}

fn load_current_corpus(workspace: &Path) -> Result<Option<CurrentCorpus>> {
    let Some(path) = crate::workspace::try_resolve_workspace_current_corpus_dir(workspace) else {
        return Ok(None);
    };

    let manifest = load_corpus_manifest(&path)?;
    Ok(Some(CurrentCorpus {
        generation_id: manifest.generation_id,
        corpus: manifest.corpus,
        path: path.display().to_string(),
    }))
}

fn load_current_index(workspace: &Path) -> Result<Option<CurrentIndex>> {
    let Some(path) = crate::workspace::try_resolve_workspace_current_index_dir(workspace) else {
        return Ok(None);
    };

    let manifest = load_index_manifest(&path)?;
    Ok(Some(CurrentIndex {
        generation_id: manifest.generation_id,
        corpus: manifest.corpus,
        engine: manifest.engine,
        kind: manifest.index_kind,
        built_from_corpus_generation_id: manifest.built_from.corpus_generation_id,
        path: path.display().to_string(),
    }))
}

fn load_corpus_manifest(generation_dir: &Path) -> Result<CorpusManifest> {
    let manifest_path = generation_dir.join("manifest.yaml");
    serde_yaml::from_str(
        &fs::read_to_string(&manifest_path)
            .with_context(|| format!("failed to read {}", manifest_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", manifest_path.display()))
}

fn load_index_manifest(generation_dir: &Path) -> Result<IndexManifest> {
    let manifest_path = generation_dir.join("manifest.yaml");
    serde_yaml::from_str(
        &fs::read_to_string(&manifest_path)
            .with_context(|| format!("failed to read {}", manifest_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", manifest_path.display()))
}

#[derive(Debug, Serialize)]
struct StatusReport {
    report_version: u32,
    kind: &'static str,
    workspace: String,
    current_corpus: Option<CurrentCorpus>,
    current_index: Option<CurrentIndex>,
}

#[derive(Debug, Serialize)]
struct CurrentCorpus {
    generation_id: String,
    corpus: String,
    path: String,
}

#[derive(Debug, Serialize)]
struct CurrentIndex {
    generation_id: String,
    corpus: String,
    engine: String,
    kind: String,
    built_from_corpus_generation_id: String,
    path: String,
}

#[derive(Debug, Deserialize)]
struct CorpusManifest {
    generation_id: String,
    corpus: String,
}

#[derive(Debug, Deserialize)]
struct IndexManifest {
    generation_id: String,
    corpus: String,
    engine: String,
    index_kind: String,
    built_from: BuiltFrom,
}

#[derive(Debug, Deserialize)]
struct BuiltFrom {
    corpus_generation_id: String,
}
