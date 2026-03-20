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
    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(long, default_value = "tantivy")]
    pub engine: String,

    #[arg(long, default_value = "document_lexical")]
    pub kind: String,

    #[arg(long, value_name = "GENERATION", help = "Corpus generation id or path")]
    pub generation: Option<String>,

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
    #[arg(value_name = "GENERATION")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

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
pub struct RmArgs {
    #[arg(value_name = "GENERATION")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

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
pub struct UseArgs {
    #[arg(value_name = "GENERATION")]
    pub generation: Option<String>,

    #[arg(long, conflicts_with = "generation")]
    pub latest: bool,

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
    validate_index_args(&args.corpus, &args.engine, &args.kind)?;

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
        println!(
            "{marker} {} documents={} snapshots={} built_from={} generated_at={}",
            manifest.generation_id,
            manifest.stats.document_count,
            manifest.stats.snapshot_count,
            manifest.built_from.corpus_generation_id,
            manifest.generated_at,
        );
    }

    Ok(())
}

fn run_show(args: ShowArgs) -> Result<()> {
    validate_index_args(&args.corpus, &args.engine, &args.kind)?;

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir =
        crate::workspace::index_generations_dir(&workspace, &args.corpus, &args.engine, &args.kind);
    let generation_dir = if args.latest {
        resolve_latest_index_generation_dir(&generations_dir)?
    } else {
        let generation = args
            .generation
            .as_deref()
            .context("provide GENERATION or --latest")?;
        resolve_index_generation_dir(&generations_dir, generation)?
    };
    let manifest = load_index_manifest(&generation_dir)?;
    let active_path = fs::read_link(crate::workspace::index_current_path(
        &workspace,
        &args.corpus,
        &args.engine,
        &args.kind,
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
    validate_index_args(&args.corpus, &args.engine, &args.kind)?;

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir =
        crate::workspace::index_generations_dir(&workspace, &args.corpus, &args.engine, &args.kind);
    let generation_dir = if args.latest {
        resolve_latest_index_generation_dir(&generations_dir)?
    } else {
        let generation = args
            .generation
            .as_deref()
            .context("provide GENERATION or --latest")?;
        resolve_index_generation_dir(&generations_dir, generation)?
    };
    let manifest = load_index_manifest(&generation_dir)?;

    let current_path =
        crate::workspace::index_current_path(&workspace, &args.corpus, &args.engine, &args.kind);
    if fs::read_link(&current_path)
        .ok()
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
    validate_index_args(&args.corpus, &args.engine, &args.kind)?;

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
    let corpus_generation_dir = if let Some(generation) = args.generation.as_deref() {
        resolve_corpus_generation_dir(&workspace, &args.corpus, generation)?
    } else {
        resolve_active_corpus_generation_dir(&workspace, &args.corpus)?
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
        sanitize_name(&args.corpus),
        sanitize_name(&args.engine),
        sanitize_name(&args.kind),
    );

    let generations_dir =
        crate::workspace::index_generations_dir(&workspace, &args.corpus, &args.engine, &args.kind);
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
        corpus: args.corpus.clone(),
        created_by: CreatedBy {
            arcana_build: env!("CARGO_PKG_VERSION").to_string(),
            command: format!(
                "arcana index build --corpus {} --engine {} --kind {}",
                args.corpus, args.engine, args.kind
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
        let current_path = crate::workspace::index_current_path(
            &workspace,
            &args.corpus,
            &args.engine,
            &args.kind,
        );
        replace_symlink(&generation_dir, &current_path)?;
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
    validate_index_args(&args.corpus, &args.engine, &args.kind)?;

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generations_dir =
        crate::workspace::index_generations_dir(&workspace, &args.corpus, &args.engine, &args.kind);
    let generation_dir = if args.latest {
        resolve_latest_index_generation_dir(&generations_dir)?
    } else {
        let generation = args
            .generation
            .as_deref()
            .context("provide GENERATION or --latest")?;
        resolve_index_generation_dir(&generations_dir, generation)?
    };

    let manifest = load_index_manifest(&generation_dir)?;
    if manifest.corpus != args.corpus {
        bail!(
            "index generation corpus mismatch: expected '{}', manifest says '{}'",
            args.corpus,
            manifest.corpus
        );
    }
    if manifest.engine != args.engine {
        bail!(
            "index generation engine mismatch: expected '{}', manifest says '{}'",
            args.engine,
            manifest.engine
        );
    }
    if manifest.index_kind != args.kind {
        bail!(
            "index generation kind mismatch: expected '{}', manifest says '{}'",
            args.kind,
            manifest.index_kind
        );
    }

    let current_path =
        crate::workspace::index_current_path(&workspace, &args.corpus, &args.engine, &args.kind);
    replace_symlink(&generation_dir, &current_path)?;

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

fn validate_index_args(corpus: &str, engine: &str, kind: &str) -> Result<()> {
    if corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }
    if engine.trim().is_empty() {
        bail!("--engine must not be empty");
    }
    if kind.trim().is_empty() {
        bail!("--kind must not be empty");
    }
    Ok(())
}

fn resolve_active_corpus_generation_dir(workspace: &Path, corpus: &str) -> Result<PathBuf> {
    let current_path = crate::workspace::corpus_current_path(workspace, corpus);
    fs::read_link(&current_path).with_context(|| {
        format!(
            "failed to resolve active corpus generation at {}; run `arcana corpus use ...` first",
            current_path.display()
        )
    })
}

fn resolve_corpus_generation_dir(
    workspace: &Path,
    corpus: &str,
    generation: &str,
) -> Result<PathBuf> {
    resolve_generation_dir(
        &crate::workspace::corpus_generations_dir(workspace, corpus),
        generation,
        "corpus",
    )
}

fn resolve_index_generation_dir(generations_dir: &Path, generation: &str) -> Result<PathBuf> {
    resolve_generation_dir(generations_dir, generation, "index")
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

fn resolve_generation_dir(
    generations_dir: &Path,
    generation: &str,
    label: &str,
) -> Result<PathBuf> {
    let candidate = Path::new(generation);
    let generation_dir = if candidate.components().count() > 1 || candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        generations_dir.join(generation)
    };

    if !generation_dir.exists() {
        bail!(
            "{label} generation does not exist: {}",
            generation_dir.display()
        );
    }
    if !generation_dir.is_dir() {
        bail!(
            "{label} generation is not a directory: {}",
            generation_dir.display()
        );
    }

    Ok(generation_dir)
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
        bail!("index activation symlinks are only implemented on unix-like systems");
    }

    Ok(())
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

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{
        BuildArgs, ListArgs, RmArgs, ShowArgs, UseArgs, run_build, run_list, run_rm, run_show,
        run_use,
    };

    fn unique_temp_dir(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-index-cmd-test-{name}-{nonce}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn sample_doc() -> String {
        serde_json::json!({
            "document_id": "aa:123",
            "source": {
                "adapter": "aa",
                "record_id": "123",
                "namespace": "aa",
                "primary_source": "libgen",
                "record_kind_hint": null
            },
            "identifiers": [],
            "bibliographic": {
                "title": "Causal Inference for Search",
                "authors_display": "A. Author",
                "authors": ["A. Author"],
                "publisher_or_venue": "Example Press",
                "edition": null,
                "subjects": ["information retrieval"],
                "description": "ranking and causal inference",
                "year": 2024,
                "language_codes": ["en"],
                "document_kind_hint": "book"
            },
            "format": {
                "extension": "pdf",
                "content_type": "book_nonfiction",
                "filesize_bytes": null,
                "original_filename": null,
                "cover_url": null
            },
            "source_hints": null,
            "ranking_hints": {
                "source_rank": 10
            }
        })
        .to_string()
    }

    #[test]
    fn builds_and_activates_index_generation() {
        let workspace = unique_temp_dir("workspace");
        let corpus_generation = workspace.join("corpora/library/generations/corp_test");
        fs::create_dir_all(corpus_generation.join("snapshots")).unwrap();
        fs::write(
            corpus_generation.join("manifest.yaml"),
            "manifest_kind: corpus_generation\ngeneration_id: corp_test\nsource_adapter: aa\nnormalization:\n  document_schema_marker: normalized-document/books-papers\nsnapshots:\n  - path: snapshots/part-00000.ndjson\n",
        )
        .unwrap();
        fs::write(
            corpus_generation.join("snapshots/part-00000.ndjson"),
            format!("{}\n", sample_doc()),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            &corpus_generation,
            workspace.join("corpora/library/current"),
        )
        .unwrap();

        run_build(BuildArgs {
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            generation: None,
            workspace: Some(workspace.clone()),
            jobs: Some(1),
            writer_threads: Some(1),
            writer_memory_mb: 64,
            use_after_build: false,
        })
        .unwrap();

        let generations_dir =
            workspace.join("indexes/library/tantivy/document_lexical/generations");
        let generation = fs::read_dir(&generations_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert!(generation.join("manifest.yaml").exists());
        assert!(generation.join("index/meta.json").exists());

        let generation_name = generation
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        run_use(UseArgs {
            generation: Some(generation_name),
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            workspace: Some(workspace.clone()),
            latest: false,
        })
        .unwrap();

        let current = workspace.join("indexes/library/tantivy/document_lexical/current");
        let target = fs::read_link(current).unwrap();
        assert_eq!(target, generation);

        run_list(ListArgs {
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            workspace: Some(workspace.clone()),
        })
        .unwrap();

        run_show(ShowArgs {
            generation: Some(
                generation
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            ),
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            workspace: Some(workspace.clone()),
            latest: false,
        })
        .unwrap();

        run_show(ShowArgs {
            generation: None,
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            workspace: Some(workspace.clone()),
            latest: true,
        })
        .unwrap();

        run_use(UseArgs {
            generation: None,
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            workspace: Some(workspace.clone()),
            latest: true,
        })
        .unwrap();

        let old_generation = generations_dir.join("idx_old");
        fs::create_dir_all(old_generation.join("index")).unwrap();
        fs::write(
            old_generation.join("manifest.yaml"),
            "manifest_kind: index_generation\nmanifest_schema: arcana.manifest/index-generation\ngenerated_at: 2026-03-18T12:00:00Z\ngeneration_id: idx_old\ncorpus: library\ncreated_by:\n  arcana_build: test\n  command: test\nengine: tantivy\nindex_kind: document_lexical\nbuilt_from:\n  corpus_generation_id: corp_test\n  source_adapter: aa\n  document_schema_marker: normalized-document/books-papers\nindex_policy:\n  index_schema_marker: tantivy/document_lexical/v1\n  analyzer_marker: tantivy/default\n  ranking_marker: bm25/default\nstats:\n  document_count: 1\n  snapshot_count: 1\n",
        )
        .unwrap();

        run_rm(RmArgs {
            generation: Some("idx_old".into()),
            latest: false,
            corpus: "library".into(),
            engine: "tantivy".into(),
            kind: "document_lexical".into(),
            workspace: Some(workspace.clone()),
        })
        .unwrap();
        assert!(!old_generation.exists());

        let _ = fs::remove_dir_all(workspace);
    }
}
