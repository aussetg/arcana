use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

const INDEX_MANIFEST_SCHEMA: &str = "arcana.manifest/index-generation";
const INDEX_SCHEMA_MARKER: &str = "tantivy/document_lexical/v1";
const ANALYZER_MARKER: &str = "tantivy/default";
const RANKING_MARKER: &str = "bm25/default";

#[derive(Debug, Args)]
pub struct IndexArgs {
    #[command(subcommand)]
    command: IndexCommand,
}

#[derive(Debug, Subcommand)]
enum IndexCommand {
    Build(BuildArgs),
    List(ListArgs),
    Rm(RmArgs),
    Show(ShowArgs),
    Use(UseArgs),
}

#[derive(Debug, Clone, Args)]
pub struct BuildArgs {
    #[arg(
        long,
        help = "Expected corpus name; inferred from the source generation when omitted"
    )]
    pub corpus: Option<String>,

    #[arg(long, default_value = "tantivy")]
    pub engine: String,

    #[arg(long, default_value = "document_lexical")]
    pub kind: String,

    #[arg(
        long,
        value_name = "GENERATION",
        help = "Corpus generation id or path (defaults to workspace current corpus)"
    )]
    pub from: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,

    #[arg(long, value_name = "N")]
    pub jobs: Option<usize>,

    #[arg(long, value_name = "N")]
    pub writer_threads: Option<usize>,

    #[arg(long, value_name = "MB", default_value_t = 1024)]
    pub writer_memory_mb: usize,

    #[arg(long = "use")]
    pub use_after_build: bool,
}

#[derive(Debug, Clone, Args)]
pub struct ListArgs {
    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(long, default_value = "tantivy")]
    pub engine: String,

    #[arg(long, default_value = "document_lexical")]
    pub kind: String,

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
        help = "Corpus name (defaults to the workspace current index family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        help = "Index engine (defaults to the workspace current index family)"
    )]
    pub engine: Option<String>,

    #[arg(
        long,
        help = "Index kind (defaults to the workspace current index family)"
    )]
    pub kind: Option<String>,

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
        help = "Corpus name (defaults to the workspace current index family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        help = "Index engine (defaults to the workspace current index family)"
    )]
    pub engine: Option<String>,

    #[arg(
        long,
        help = "Index kind (defaults to the workspace current index family)"
    )]
    pub kind: Option<String>,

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
        help = "Corpus name (defaults to the workspace current index family)"
    )]
    pub corpus: Option<String>,

    #[arg(
        long,
        help = "Index engine (defaults to the workspace current index family)"
    )]
    pub engine: Option<String>,

    #[arg(
        long,
        help = "Index kind (defaults to the workspace current index family)"
    )]
    pub kind: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

pub fn run(args: IndexArgs) -> Result<()> {
    match args.command {
        IndexCommand::Build(args) => run_build(args),
        IndexCommand::List(args) => run_list(args),
        IndexCommand::Rm(args) => run_rm(args),
        IndexCommand::Show(args) => run_show(args),
        IndexCommand::Use(args) => run_use(args),
    }
}

fn run_list(args: ListArgs) -> Result<()> {
    if args.corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }
    validate_index_args(&args.engine, &args.kind)?;

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir =
        crate::workspace::index_generations_dir(&workspace, &args.corpus, &args.engine, &args.kind);
    let active_path = fs::read_link(crate::workspace::index_current_path(
        &workspace,
        &args.corpus,
        &args.engine,
        &args.kind,
    ))
    .ok();

    if !generations_dir.exists() {
        println!("no index generations: {}", generations_dir.display());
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

        let manifest = load_index_manifest(&path)?;
        generations.push((path, manifest));
    }

    generations.sort_by(|left, right| left.1.generation_id.cmp(&right.1.generation_id));

    if generations.is_empty() {
        println!("no index generations: {}", generations_dir.display());
        return Ok(());
    }

    for (path, manifest) in generations {
        let active = active_path.as_ref().is_some_and(|current| current == &path);
        let marker = if active { '*' } else { ' ' };
        let size = crate::fsutil::human_size(crate::fsutil::tree_size(&path)?);
        println!(
            "{marker} {} docs={} snapshots={} size={} built_from={} at={}",
            manifest.generation_id,
            manifest.stats.document_count,
            manifest.stats.snapshot_count,
            size,
            manifest.built_from.corpus_generation_id,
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
        crate::workspace::resolve_index_generation(&workspace, generation)?
    } else if args.current {
        if let Some((corpus, engine, kind)) = explicit_index_family(
            args.corpus.as_deref(),
            args.engine.as_deref(),
            args.kind.as_deref(),
        )? {
            crate::workspace::resolve_family_current_index_dir(&workspace, &corpus, &engine, &kind)?
        } else {
            crate::workspace::resolve_workspace_current_index_dir(&workspace)?
        }
    } else if args.latest {
        let (corpus, engine, kind) = resolve_index_family(
            &workspace,
            args.corpus.as_deref(),
            args.engine.as_deref(),
            args.kind.as_deref(),
        )?;
        resolve_latest_index_generation_dir(&crate::workspace::index_generations_dir(
            &workspace, &corpus, &engine, &kind,
        ))?
    } else {
        bail!("provide GENERATION, --current, or --latest");
    };
    let manifest = load_index_manifest(&generation_dir)?;
    validate_index_match(
        &manifest,
        args.corpus.as_deref(),
        args.engine.as_deref(),
        args.kind.as_deref(),
    )?;
    let active_path = fs::read_link(crate::workspace::index_current_path(
        &workspace,
        &manifest.corpus,
        &manifest.engine,
        &manifest.index_kind,
    ))
    .ok();
    let is_active = active_path
        .as_ref()
        .is_some_and(|current| current == &generation_dir);

    println!("generation_id: {}", manifest.generation_id);
    println!("path: {}", generation_dir.display());
    println!("active: {}", is_active);
    println!("corpus: {}", manifest.corpus);
    println!("engine: {}", manifest.engine);
    println!("index_kind: {}", manifest.index_kind);
    println!("generated_at: {}", manifest.generated_at);
    println!(
        "disk_usage: {}",
        crate::fsutil::human_size(crate::fsutil::tree_size(&generation_dir)?)
    );
    println!(
        "corpus_generation_id: {}",
        manifest.built_from.corpus_generation_id
    );
    println!("source_adapter: {}", manifest.built_from.source_adapter);
    println!(
        "document_schema_marker: {}",
        manifest.built_from.document_schema_marker
    );
    println!(
        "index_schema_marker: {}",
        manifest.index_policy.index_schema_marker
    );
    println!("analyzer_marker: {}", manifest.index_policy.analyzer_marker);
    println!("ranking_marker: {}", manifest.index_policy.ranking_marker);
    println!("document_count: {}", manifest.stats.document_count);
    println!("snapshot_count: {}", manifest.stats.snapshot_count);

    Ok(())
}

fn run_rm(args: RmArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generation_dir = resolve_index_generation_for_mutation(
        &workspace,
        args.generation.as_deref(),
        args.latest,
        args.corpus.as_deref(),
        args.engine.as_deref(),
        args.kind.as_deref(),
    )?;
    let manifest = load_index_manifest(&generation_dir)?;
    validate_index_match(
        &manifest,
        args.corpus.as_deref(),
        args.engine.as_deref(),
        args.kind.as_deref(),
    )?;

    let current_path = crate::workspace::index_current_path(
        &workspace,
        &manifest.corpus,
        &manifest.engine,
        &manifest.index_kind,
    );
    if fs::read_link(&current_path)
        .ok()
        .as_ref()
        .is_some_and(|current| current == &generation_dir)
        || crate::workspace::try_resolve_workspace_current_index_dir(&workspace)
            .as_ref()
            .is_some_and(|current| current == &generation_dir)
    {
        bail!(
            "refusing to remove active index generation: {}",
            generation_dir.display()
        );
    }

    fs::remove_dir_all(&generation_dir)
        .with_context(|| format!("failed to remove {}", generation_dir.display()))?;

    println!(
        "removed index generation: {} ({})",
        manifest.generation_id,
        generation_dir.display(),
    );

    Ok(())
}

fn run_build(args: BuildArgs) -> Result<()> {
    if let Some(corpus) = args.corpus.as_deref()
        && corpus.trim().is_empty()
    {
        bail!("--corpus must not be empty");
    }
    validate_index_args(&args.engine, &args.kind)?;

    if matches!(args.jobs, Some(0)) {
        bail!("--jobs must be greater than zero when provided");
    }
    if matches!(args.writer_threads, Some(0)) {
        bail!("--writer-threads must be greater than zero when provided");
    }
    if args.writer_memory_mb == 0 {
        bail!("--writer-memory-mb must be greater than zero");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let corpus_generation_dir = if let Some(generation) = args.from.as_deref() {
        crate::workspace::resolve_corpus_generation(&workspace, generation)?
    } else {
        crate::workspace::resolve_workspace_current_corpus_dir(&workspace)?
    };

    let corpus_manifest_path = corpus_generation_dir.join("manifest.yaml");
    let corpus_manifest: CorpusManifest = serde_yaml::from_str(
        &fs::read_to_string(&corpus_manifest_path)
            .with_context(|| format!("failed to read {}", corpus_manifest_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", corpus_manifest_path.display()))?;

    if corpus_manifest.manifest_kind != "corpus_generation" {
        bail!(
            "{} is not a corpus generation manifest",
            corpus_manifest_path.display()
        );
    }

    let corpus = args
        .corpus
        .clone()
        .unwrap_or_else(|| corpus_manifest.corpus.clone());
    if corpus_manifest.corpus != corpus {
        bail!(
            "generation corpus mismatch: expected '{}', manifest says '{}'",
            corpus,
            corpus_manifest.corpus
        );
    }

    let snapshot_paths: Vec<PathBuf> = corpus_manifest
        .snapshots
        .iter()
        .map(|entry| corpus_generation_dir.join(&entry.path))
        .collect();
    if snapshot_paths.is_empty() {
        bail!(
            "corpus generation has no snapshots: {}",
            corpus_generation_dir.display()
        );
    }

    let now = OffsetDateTime::now_utc();
    let generated_at = now.format(&Rfc3339)?;
    let generation_stamp = now.format(format_description!(
        "[year][month][day]_[hour][minute][second]"
    ))?;
    let generation_id = format!(
        "idx_{generation_stamp}_{}_{}_{}",
        sanitize_name(&corpus),
        sanitize_name(&args.engine),
        sanitize_name(&args.kind),
    );

    let generations_dir =
        crate::workspace::index_generations_dir(&workspace, &corpus, &args.engine, &args.kind);
    let staging_dir = generations_dir.join(format!(".staging-{generation_id}"));
    let generation_dir = generations_dir.join(&generation_id);
    let index_dir = staging_dir.join("index");

    if generation_dir.exists() || staging_dir.exists() {
        bail!("index generation already exists: {generation_id}");
    }

    fs::create_dir_all(&index_dir)
        .with_context(|| format!("failed to create {}", index_dir.display()))?;

    let snapshot_refs: Vec<&Path> = snapshot_paths.iter().map(PathBuf::as_path).collect();
    let indexed_documents = match (args.engine.as_str(), args.kind.as_str()) {
        ("tantivy", "document_lexical") => crate::index::build_document_lexical_index(
            &index_dir,
            &snapshot_refs,
            crate::index::BuildDocumentLexicalIndexOptions {
                jobs: args.jobs,
                writer_threads: args.writer_threads,
                writer_memory_bytes: args.writer_memory_mb * 1024 * 1024,
            },
        )?,
        _ => bail!(
            "unsupported index build combination: engine='{}' kind='{}'",
            args.engine,
            args.kind
        ),
    };

    let manifest = IndexManifest {
        manifest_kind: "index_generation".to_string(),
        manifest_schema: INDEX_MANIFEST_SCHEMA.to_string(),
        generated_at,
        generation_id: generation_id.clone(),
        corpus: corpus.clone(),
        created_by: CreatedBy {
            arcana_build: env!("CARGO_PKG_VERSION").to_string(),
            command: format!(
                "arcana index build --corpus {} --engine {} --kind {}",
                corpus, args.engine, args.kind
            ),
        },
        engine: args.engine.clone(),
        index_kind: args.kind.clone(),
        built_from: BuiltFrom {
            corpus_generation_id: corpus_manifest.generation_id,
            source_adapter: corpus_manifest.source_adapter,
            document_schema_marker: corpus_manifest.normalization.document_schema_marker,
        },
        index_policy: IndexPolicy {
            index_schema_marker: INDEX_SCHEMA_MARKER.to_string(),
            analyzer_marker: ANALYZER_MARKER.to_string(),
            ranking_marker: RANKING_MARKER.to_string(),
        },
        stats: IndexStats {
            document_count: indexed_documents,
            snapshot_count: snapshot_paths.len(),
        },
    };

    let manifest_path = staging_dir.join("manifest.yaml");
    fs::write(&manifest_path, serde_yaml::to_string(&manifest)?)
        .with_context(|| format!("failed to write {}", manifest_path.display()))?;

    fs::rename(&staging_dir, &generation_dir).with_context(|| {
        format!(
            "failed to publish index generation {} -> {}",
            staging_dir.display(),
            generation_dir.display()
        )
    })?;

    if args.use_after_build {
        crate::workspace::set_current_index(
            &workspace,
            &corpus,
            &args.engine,
            &args.kind,
            &generation_dir,
        )?;
    }

    println!(
        "built index generation: {} (documents: {}, snapshots: {}, active: {})",
        generation_dir.display(),
        manifest.stats.document_count,
        manifest.stats.snapshot_count,
        args.use_after_build,
    );

    Ok(())
}

fn run_use(args: UseArgs) -> Result<()> {
    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generation_dir = resolve_index_generation_for_mutation(
        &workspace,
        args.generation.as_deref(),
        args.latest,
        args.corpus.as_deref(),
        args.engine.as_deref(),
        args.kind.as_deref(),
    )?;

    let manifest = load_index_manifest(&generation_dir)?;
    validate_index_match(
        &manifest,
        args.corpus.as_deref(),
        args.engine.as_deref(),
        args.kind.as_deref(),
    )?;

    crate::workspace::set_current_index(
        &workspace,
        &manifest.corpus,
        &manifest.engine,
        &manifest.index_kind,
        &generation_dir,
    )?;
    let current_path = crate::workspace::index_current_path(
        &workspace,
        &manifest.corpus,
        &manifest.engine,
        &manifest.index_kind,
    );

    println!(
        "active index generation: {} -> {}",
        current_path.display(),
        generation_dir.display(),
    );

    Ok(())
}

fn load_index_manifest(generation_dir: &Path) -> Result<IndexManifest> {
    let manifest_path = generation_dir.join("manifest.yaml");
    let manifest: IndexManifest = serde_yaml::from_str(
        &fs::read_to_string(&manifest_path)
            .with_context(|| format!("failed to read {}", manifest_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", manifest_path.display()))?;

    if manifest.manifest_kind != "index_generation" {
        bail!(
            "{} is not an index generation manifest",
            manifest_path.display()
        );
    }

    Ok(manifest)
}

fn validate_index_args(engine: &str, kind: &str) -> Result<()> {
    if engine.trim().is_empty() {
        bail!("--engine must not be empty");
    }
    if kind.trim().is_empty() {
        bail!("--kind must not be empty");
    }
    Ok(())
}

fn explicit_index_family(
    corpus: Option<&str>,
    engine: Option<&str>,
    kind: Option<&str>,
) -> Result<Option<(String, String, String)>> {
    match (corpus, engine, kind) {
        (Some(corpus), Some(engine), Some(kind)) => {
            if corpus.trim().is_empty() {
                bail!("--corpus must not be empty");
            }
            if engine.trim().is_empty() {
                bail!("--engine must not be empty");
            }
            if kind.trim().is_empty() {
                bail!("--kind must not be empty");
            }
            Ok(Some((
                corpus.to_string(),
                engine.to_string(),
                kind.to_string(),
            )))
        }
        (None, None, None) => Ok(None),
        _ => bail!("provide all of --corpus, --engine, and --kind together"),
    }
}

fn resolve_index_family(
    workspace: &Path,
    corpus: Option<&str>,
    engine: Option<&str>,
    kind: Option<&str>,
) -> Result<(String, String, String)> {
    if let Some(family) = explicit_index_family(corpus, engine, kind)? {
        return Ok(family);
    }

    let generation_dir = crate::workspace::resolve_workspace_current_index_dir(workspace)?;
    let current = crate::workspace::locate_index_generation_dir(workspace, &generation_dir)
        .context("workspace current index is outside the workspace index tree")?;
    Ok((current.corpus, current.engine, current.kind))
}

fn resolve_index_generation_for_mutation(
    workspace: &Path,
    generation: Option<&str>,
    latest: bool,
    corpus: Option<&str>,
    engine: Option<&str>,
    kind: Option<&str>,
) -> Result<PathBuf> {
    if let Some(generation) = generation {
        return crate::workspace::resolve_index_generation(workspace, generation);
    }
    if latest {
        let (corpus, engine, kind) = resolve_index_family(workspace, corpus, engine, kind)?;
        return resolve_latest_index_generation_dir(&crate::workspace::index_generations_dir(
            workspace, &corpus, &engine, &kind,
        ));
    }

    bail!("provide GENERATION or --latest")
}

fn validate_index_match(
    manifest: &IndexManifest,
    expected_corpus: Option<&str>,
    expected_engine: Option<&str>,
    expected_kind: Option<&str>,
) -> Result<()> {
    if let Some(expected_corpus) = expected_corpus {
        if expected_corpus.trim().is_empty() {
            bail!("--corpus must not be empty");
        }
        if manifest.corpus != expected_corpus {
            bail!(
                "index generation corpus mismatch: expected '{}', manifest says '{}'",
                expected_corpus,
                manifest.corpus
            );
        }
    }
    if let Some(expected_engine) = expected_engine {
        if expected_engine.trim().is_empty() {
            bail!("--engine must not be empty");
        }
        if manifest.engine != expected_engine {
            bail!(
                "index generation engine mismatch: expected '{}', manifest says '{}'",
                expected_engine,
                manifest.engine
            );
        }
    }
    if let Some(expected_kind) = expected_kind {
        if expected_kind.trim().is_empty() {
            bail!("--kind must not be empty");
        }
        if manifest.index_kind != expected_kind {
            bail!(
                "index generation kind mismatch: expected '{}', manifest says '{}'",
                expected_kind,
                manifest.index_kind
            );
        }
    }

    Ok(())
}

fn resolve_latest_index_generation_dir(generations_dir: &Path) -> Result<PathBuf> {
    if !generations_dir.exists() {
        bail!("no index generations: {}", generations_dir.display());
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

        let manifest = load_index_manifest(&path)?;
        generation_dirs.push((manifest.generation_id, path));
    }

    generation_dirs.sort_by(|left, right| left.0.cmp(&right.0));
    generation_dirs
        .pop()
        .map(|(_, path)| path)
        .with_context(|| format!("no index generations: {}", generations_dir.display()))
}

fn sanitize_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());

    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }

    out.trim_matches('_').to_string()
}

#[derive(Debug, Clone, Deserialize)]
struct CorpusManifest {
    manifest_kind: String,
    corpus: String,
    generation_id: String,
    source_adapter: String,
    normalization: CorpusNormalization,
    snapshots: Vec<CorpusSnapshot>,
}

#[derive(Debug, Clone, Deserialize)]
struct CorpusNormalization {
    document_schema_marker: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CorpusSnapshot {
    path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IndexManifest {
    manifest_kind: String,
    manifest_schema: String,
    generated_at: String,
    generation_id: String,
    corpus: String,
    created_by: CreatedBy,
    engine: String,
    index_kind: String,
    built_from: BuiltFrom,
    index_policy: IndexPolicy,
    stats: IndexStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CreatedBy {
    arcana_build: String,
    command: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BuiltFrom {
    corpus_generation_id: String,
    source_adapter: String,
    document_schema_marker: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IndexPolicy {
    index_schema_marker: String,
    analyzer_marker: String,
    ranking_marker: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IndexStats {
    document_count: usize,
    snapshot_count: usize,
}
