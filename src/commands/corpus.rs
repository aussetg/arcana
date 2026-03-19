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
    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
pub struct ShowArgs {
    #[arg(value_name = "GENERATION")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
pub struct RmArgs {
    #[arg(value_name = "GENERATION")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
pub struct UseArgs {
    #[arg(value_name = "GENERATION")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

    #[arg(long, default_value = "library")]
    pub corpus: String,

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
    if args.corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir = crate::workspace::corpus_generations_dir(&workspace, &args.corpus);
    let active_path = fs::read_link(crate::workspace::corpus_current_path(
        &workspace,
        &args.corpus,
    ))
    .ok();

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
        println!(
            "{marker} {} documents={} snapshots={} source={} generated_at={}",
            manifest.generation_id,
            manifest.stats.document_count,
            manifest.snapshots.len(),
            manifest.source_adapter,
            manifest.generated_at,
        );
    }

    Ok(())
}

fn run_show(args: ShowArgs) -> Result<()> {
    if args.corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir = crate::workspace::corpus_generations_dir(&workspace, &args.corpus);
    let generation_dir = if args.latest {
        resolve_latest_generation_dir(&generations_dir, "corpus")?
    } else {
        let generation = args
            .generation
            .as_deref()
            .context("provide GENERATION or --latest")?;
        resolve_generation_dir(&generations_dir, generation)?
    };
    let manifest = load_manifest(&generation_dir)?;
    let active_path = fs::read_link(crate::workspace::corpus_current_path(
        &workspace,
        &args.corpus,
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
        println!(
            "snapshot: {} format={} compression={} documents={}",
            snapshot.path,
            snapshot.format,
            snapshot.compression.unwrap_or_else(|| "none".to_string()),
            snapshot.document_count,
        );
    }

    Ok(())
}

fn run_rm(args: RmArgs) -> Result<()> {
    if args.corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir = crate::workspace::corpus_generations_dir(&workspace, &args.corpus);
    let generation_dir = if args.latest {
        resolve_latest_generation_dir(&generations_dir, "corpus")?
    } else {
        let generation = args
            .generation
            .as_deref()
            .context("provide GENERATION or --latest")?;
        resolve_generation_dir(&generations_dir, generation)?
    };
    let manifest = load_manifest(&generation_dir)?;

    let current_path = crate::workspace::corpus_current_path(&workspace, &args.corpus);
    if fs::read_link(&current_path)
        .ok()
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
    if args.corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir = crate::workspace::corpus_generations_dir(&workspace, &args.corpus);
    let generation_dir = if args.latest {
        resolve_latest_generation_dir(&generations_dir, "corpus")?
    } else {
        let generation = args
            .generation
            .as_deref()
            .context("provide GENERATION or --latest")?;
        resolve_generation_dir(&generations_dir, generation)?
    };

    let manifest = load_manifest(&generation_dir)?;

    if manifest.corpus != args.corpus {
        bail!(
            "generation corpus mismatch: expected '{}', manifest says '{}'",
            args.corpus,
            manifest.corpus
        );
    }

    fs::create_dir_all(
        generations_dir
            .parent()
            .context("invalid corpus generations path")?,
    )
    .with_context(|| format!("failed to create {}", generations_dir.display()))?;

    let current_path = crate::workspace::corpus_current_path(&workspace, &args.corpus);
    replace_symlink(&generation_dir, &current_path)?;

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

fn resolve_generation_dir(generations_dir: &Path, generation: &str) -> Result<PathBuf> {
    let candidate = Path::new(generation);

    let generation_dir = if candidate.components().count() > 1 || candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        generations_dir.join(generation)
    };

    if !generation_dir.exists() {
        bail!(
            "corpus generation does not exist: {}",
            generation_dir.display()
        );
    }

    if !generation_dir.is_dir() {
        bail!(
            "corpus generation is not a directory: {}",
            generation_dir.display()
        );
    }

    Ok(generation_dir)
}

fn resolve_latest_generation_dir(generations_dir: &Path, label: &str) -> Result<PathBuf> {
    if !generations_dir.exists() {
        bail!("no {label} generations: {}", generations_dir.display());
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
        .with_context(|| format!("no {label} generations: {}", generations_dir.display()))
}

fn replace_symlink(target: &Path, link_path: &Path) -> Result<()> {
    if let Some(parent) = link_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    match fs::symlink_metadata(link_path) {
        Ok(metadata) => {
            if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() {
                fs::remove_dir_all(link_path)
                    .with_context(|| format!("failed to remove {}", link_path.display()))?;
            } else {
                fs::remove_file(link_path)
                    .with_context(|| format!("failed to remove {}", link_path.display()))?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to inspect {}", link_path.display()));
        }
    }

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link_path).with_context(|| {
            format!(
                "failed to create symlink {} -> {}",
                link_path.display(),
                target.display()
            )
        })?;
    }

    #[cfg(not(unix))]
    {
        bail!("corpus activation symlinks are only implemented on unix-like systems");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{ListArgs, RmArgs, ShowArgs, UseArgs, run_list, run_rm, run_show, run_use};

    fn unique_temp_dir(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-corpus-test-{name}-{nonce}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn activates_corpus_generation_with_current_symlink() {
        let workspace = unique_temp_dir("workspace");
        let generation = workspace.join("corpora/library/generations/corp_test");
        fs::create_dir_all(&generation).unwrap();
        fs::write(
            generation.join("manifest.yaml"),
            "manifest_kind: corpus_generation\ngenerated_at: 2026-03-19T12:00:00Z\ngeneration_id: corp_test\ncorpus: library\nsource_adapter: aa\nstats:\n  document_count: 1\n  identifier_count: 0\n  input_record_count: 1\n  dropped_record_count: 0\n  warning_count: 0\nsnapshots:\n  - path: snapshots/part-00000.ndjson\n    format: ndjson\n    compression: null\n    document_count: 1\n",
        )
        .unwrap();

        run_use(UseArgs {
            generation: Some("corp_test".into()),
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
            latest: false,
        })
        .unwrap();

        let current = workspace.join("corpora/library/current");
        let target = fs::read_link(&current).unwrap();
        assert_eq!(target, generation);

        let _ = fs::remove_dir_all(workspace);
    }

    #[test]
    fn lists_and_shows_corpus_generations() {
        let workspace = unique_temp_dir("workspace-list-show");
        let generation = workspace.join("corpora/library/generations/corp_test");
        fs::create_dir_all(&generation).unwrap();
        fs::write(
            generation.join("manifest.yaml"),
            "manifest_kind: corpus_generation\ngenerated_at: 2026-03-19T12:00:00Z\ngeneration_id: corp_test\ncorpus: library\nsource_adapter: aa\nstats:\n  document_count: 2\n  identifier_count: 3\n  input_record_count: 2\n  dropped_record_count: 0\n  warning_count: 0\nsnapshots:\n  - path: snapshots/part-00000.ndjson\n    format: ndjson\n    compression: null\n    document_count: 2\n",
        )
        .unwrap();

        run_use(UseArgs {
            generation: Some("corp_test".into()),
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
            latest: false,
        })
        .unwrap();

        run_list(ListArgs {
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
        })
        .unwrap();

        run_show(ShowArgs {
            generation: Some("corp_test".into()),
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
            latest: false,
        })
        .unwrap();

        run_show(ShowArgs {
            generation: None,
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
            latest: true,
        })
        .unwrap();

        run_use(UseArgs {
            generation: None,
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
            latest: true,
        })
        .unwrap();

        let inactive = workspace.join("corpora/library/generations/corp_old");
        fs::create_dir_all(&inactive).unwrap();
        fs::write(
            inactive.join("manifest.yaml"),
            "manifest_kind: corpus_generation\ngenerated_at: 2026-03-18T12:00:00Z\ngeneration_id: corp_old\ncorpus: library\nsource_adapter: aa\nstats:\n  document_count: 1\n  identifier_count: 0\n  input_record_count: 1\n  dropped_record_count: 0\n  warning_count: 0\nsnapshots:\n  - path: snapshots/part-00000.ndjson\n    format: ndjson\n    compression: null\n    document_count: 1\n",
        )
        .unwrap();

        run_rm(RmArgs {
            generation: Some("corp_old".into()),
            corpus: "library".into(),
            workspace: Some(workspace.clone()),
            latest: false,
        })
        .unwrap();
        assert!(!inactive.exists());

        let _ = fs::remove_dir_all(workspace);
    }
}
