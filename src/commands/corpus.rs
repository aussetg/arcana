use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde::Deserialize;

#[derive(Debug, Args)]
pub struct CorpusArgs {
    #[command(subcommand)]
    command: CorpusCommand,
}

#[derive(Debug, Subcommand)]
enum CorpusCommand {
    List(ListArgs),
    Rm(RmArgs),
    Show(ShowArgs),
    Use(UseArgs),
}

#[derive(Debug, Clone, Args)]
pub struct ListArgs {
    #[arg(
        long,
        help = "Corpus name (defaults to the workspace current corpus family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
pub struct ShowArgs {
    #[arg(value_name = "GENERATION", conflicts_with_all = ["current", "latest"])]
    pub generation: Option<String>,

    #[arg(long, conflicts_with_all = ["generation", "latest"])]
    pub current: bool,

    #[arg(long, conflicts_with_all = ["generation", "current"])]
    pub latest: bool,

    #[arg(
        long,
        help = "Corpus name (defaults to the workspace current corpus family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
pub struct RmArgs {
    #[arg(value_name = "GENERATION", conflicts_with = "latest")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

    #[arg(
        long,
        help = "Corpus name (defaults to the workspace current corpus family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
pub struct UseArgs {
    #[arg(value_name = "GENERATION", conflicts_with = "latest")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

    #[arg(
        long,
        help = "Corpus name (defaults to the workspace current corpus family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

pub fn run(args: CorpusArgs) -> Result<()> {
    match args.command {
        CorpusCommand::List(args) => run_list(args),
        CorpusCommand::Rm(args) => run_rm(args),
        CorpusCommand::Show(args) => run_show(args),
        CorpusCommand::Use(args) => run_use(args),
    }
}

fn run_list(args: ListArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let corpus = resolve_corpus_name(&workspace, args.corpus.as_deref())?;
    let generations_dir = crate::workspace::corpus_generations_dir(&workspace, &corpus);
    let active_path =
        fs::read_link(crate::workspace::corpus_current_path(&workspace, &corpus)).ok();

    if !generations_dir.exists() {
        println!("no corpus generations: {}", generations_dir.display());
        return Ok(());
    }

    let mut generations = Vec::new();
    for entry in fs::read_dir(&generations_dir)
        .with_context(|| format!("failed to read {}", generations_dir.display()))?
    {
        let path = entry?.path();
        if !path.is_dir() {
            continue;
        }
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with('.'))
        {
            continue;
        }

        let manifest = load_manifest(&path)?;
        generations.push((path, manifest));
    }

    generations.sort_by(|left, right| left.1.generation_id.cmp(&right.1.generation_id));

    if generations.is_empty() {
        println!("no corpus generations: {}", generations_dir.display());
        return Ok(());
    }

    for (path, manifest) in generations {
        let active = active_path.as_ref().is_some_and(|current| current == &path);
        let marker = if active { '*' } else { ' ' };
        let size = crate::fsutil::human_size(crate::fsutil::tree_size(&path)?);
        println!(
            "{marker} {} docs={} snapshots={} size={} source={} at={}",
            manifest.generation_id,
            manifest.stats.document_count,
            manifest.snapshots.len(),
            size,
            manifest.source_adapter,
            manifest.generated_at,
        );
    }

    Ok(())
}

fn run_show(args: ShowArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generation_dir = if let Some(generation) = args.generation.as_deref() {
        crate::workspace::resolve_corpus_generation(&workspace, generation)?
    } else if args.current {
        if let Some(corpus) = args.corpus.as_deref() {
            crate::workspace::resolve_family_current_corpus_dir(&workspace, corpus)?
        } else {
            crate::workspace::resolve_workspace_current_corpus_dir(&workspace)?
        }
    } else if args.latest {
        let corpus = resolve_corpus_name(&workspace, args.corpus.as_deref())?;
        resolve_latest_generation_dir(&crate::workspace::corpus_generations_dir(
            &workspace, &corpus,
        ))?
    } else {
        bail!("provide GENERATION, --current, or --latest");
    };

    let manifest = load_manifest(&generation_dir)?;
    validate_corpus_match(args.corpus.as_deref(), &manifest)?;
    let active_path = fs::read_link(crate::workspace::corpus_current_path(
        &workspace,
        &manifest.corpus,
    ))
    .ok();
    let is_active = active_path
        .as_ref()
        .is_some_and(|current| current == &generation_dir);

    println!("generation_id: {}", manifest.generation_id);
    println!("path: {}", generation_dir.display());
    println!("active: {}", is_active);
    println!("corpus: {}", manifest.corpus);
    println!("source_adapter: {}", manifest.source_adapter);
    println!("generated_at: {}", manifest.generated_at);
    println!(
        "disk_usage: {}",
        crate::fsutil::human_size(crate::fsutil::tree_size(&generation_dir)?)
    );
    println!("document_count: {}", manifest.stats.document_count);
    println!("identifier_count: {}", manifest.stats.identifier_count);
    println!("input_record_count: {}", manifest.stats.input_record_count);
    println!(
        "dropped_record_count: {}",
        manifest.stats.dropped_record_count
    );
    println!("warning_count: {}", manifest.stats.warning_count);
    println!("snapshot_count: {}", manifest.snapshots.len());

    for snapshot in manifest.snapshots {
        let snapshot_path = generation_dir.join(&snapshot.path);
        println!(
            "snapshot: {} format={} compression={} documents={} size={}",
            snapshot.path,
            snapshot.format,
            snapshot.compression.unwrap_or_else(|| "none".to_string()),
            snapshot.document_count,
            crate::fsutil::human_size(fs::metadata(&snapshot_path)?.len()),
        );
    }

    Ok(())
}

fn run_rm(args: RmArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generation_dir = resolve_corpus_generation_for_mutation(
        &workspace,
        args.generation.as_deref(),
        args.latest,
        args.corpus.as_deref(),
    )?;
    let manifest = load_manifest(&generation_dir)?;
    validate_corpus_match(args.corpus.as_deref(), &manifest)?;

    let current_path = crate::workspace::corpus_current_path(&workspace, &manifest.corpus);
    if fs::read_link(&current_path)
        .ok()
        .as_ref()
        .is_some_and(|current| current == &generation_dir)
        || crate::workspace::try_resolve_workspace_current_corpus_dir(&workspace)
            .as_ref()
            .is_some_and(|current| current == &generation_dir)
    {
        bail!(
            "refusing to remove active corpus generation: {}",
            generation_dir.display()
        );
    }

    fs::remove_dir_all(&generation_dir)
        .with_context(|| format!("failed to remove {}", generation_dir.display()))?;

    println!(
        "removed corpus generation: {} ({})",
        manifest.generation_id,
        generation_dir.display(),
    );

    Ok(())
}

fn run_use(args: UseArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generation_dir = resolve_corpus_generation_for_mutation(
        &workspace,
        args.generation.as_deref(),
        args.latest,
        args.corpus.as_deref(),
    )?;
    let manifest = load_manifest(&generation_dir)?;
    validate_corpus_match(args.corpus.as_deref(), &manifest)?;

    crate::workspace::set_current_corpus(&workspace, &manifest.corpus, &generation_dir)?;
    let current_path = crate::workspace::corpus_current_path(&workspace, &manifest.corpus);

    println!(
        "active corpus generation: {} -> {}",
        current_path.display(),
        generation_dir.display(),
    );

    Ok(())
}

fn load_manifest(generation_dir: &Path) -> Result<CorpusManifest> {
    let manifest_path = generation_dir.join("manifest.yaml");
    let manifest: CorpusManifest = serde_yaml::from_str(
        &fs::read_to_string(&manifest_path)
            .with_context(|| format!("failed to read {}", manifest_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", manifest_path.display()))?;

    if manifest.manifest_kind != "corpus_generation" {
        bail!(
            "{} is not a corpus generation manifest",
            manifest_path.display()
        );
    }

    Ok(manifest)
}

fn resolve_corpus_generation_for_mutation(
    workspace: &Path,
    generation: Option<&str>,
    latest: bool,
    corpus: Option<&str>,
) -> Result<PathBuf> {
    if let Some(generation) = generation {
        return crate::workspace::resolve_corpus_generation(workspace, generation);
    }
    if latest {
        let corpus = resolve_corpus_name(workspace, corpus)?;
        return resolve_latest_generation_dir(&crate::workspace::corpus_generations_dir(
            workspace, &corpus,
        ));
    }

    bail!("provide GENERATION or --latest")
}

fn validate_corpus_match(expected: Option<&str>, manifest: &CorpusManifest) -> Result<()> {
    if let Some(expected) = expected {
        if expected.trim().is_empty() {
            bail!("--corpus must not be empty");
        }
        if manifest.corpus != expected {
            bail!(
                "generation corpus mismatch: expected '{}', manifest says '{}'",
                expected,
                manifest.corpus
            );
        }
    }

    Ok(())
}

fn resolve_corpus_name(workspace: &Path, corpus: Option<&str>) -> Result<String> {
    if let Some(corpus) = corpus {
        if corpus.trim().is_empty() {
            bail!("--corpus must not be empty");
        }
        return Ok(corpus.to_string());
    }

    let generation_dir = crate::workspace::resolve_workspace_current_corpus_dir(workspace)?;
    let current = crate::workspace::locate_corpus_generation_dir(workspace, &generation_dir)
        .context("workspace current corpus is outside the workspace corpus tree")?;
    Ok(current.corpus)
}

fn resolve_latest_generation_dir(generations_dir: &Path) -> Result<PathBuf> {
    if !generations_dir.exists() {
        bail!("no corpus generations: {}", generations_dir.display());
    }

    let mut generation_dirs = Vec::new();
    for entry in fs::read_dir(generations_dir)
        .with_context(|| format!("failed to read {}", generations_dir.display()))?
    {
        let path = entry?.path();
        if !path.is_dir() {
            continue;
        }
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with('.'))
        {
            continue;
        }

        let manifest = load_manifest(&path)?;
        generation_dirs.push((manifest.generation_id, path));
    }

    generation_dirs.sort_by(|left, right| left.0.cmp(&right.0));
    generation_dirs
        .pop()
        .map(|(_, path)| path)
        .with_context(|| format!("no corpus generations: {}", generations_dir.display()))
}

#[derive(Debug, Clone, Deserialize)]
struct CorpusManifest {
    manifest_kind: String,
    generated_at: String,
    generation_id: String,
    corpus: String,
    source_adapter: String,
    stats: CorpusStats,
    snapshots: Vec<CorpusSnapshot>,
}

#[derive(Debug, Clone, Deserialize)]
struct CorpusStats {
    document_count: usize,
    #[serde(default)]
    identifier_count: usize,
    #[serde(default)]
    input_record_count: usize,
    #[serde(default)]
    dropped_record_count: usize,
    #[serde(default)]
    warning_count: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct CorpusSnapshot {
    path: String,
    format: String,
    compression: Option<String>,
    document_count: usize,
}
