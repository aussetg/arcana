use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use rayon::prelude::*;
use serde::Serialize;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

use crate::corpus::NormalizedDocument;

const CORPUS_MANIFEST_SCHEMA: &str = "arcana.manifest/corpus-generation";
const DOCUMENT_SCHEMA_MARKER: &str = "normalized-document/books-papers";
const DOCUMENT_ID_POLICY_MARKER: &str = "aa:record-id";
const IDENTIFIER_NORMALIZATION_MARKER: &str = "exact-identifiers/default";
const PROGRESS_BATCH_SIZE: usize = 10_000;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
const SNAPSHOT_WRITER_CAPACITY_BYTES: usize = 1024 * 1024;

#[derive(Debug, Args)]
pub struct IngestArgs {
    #[command(subcommand)]
    command: IngestCommand,
}

#[derive(Debug, Subcommand)]
enum IngestCommand {
    Aa(AaIngestArgs),
}

#[derive(Debug, Clone, Args)]
pub struct AaIngestArgs {
    #[arg(
        long,
        value_name = "PATH",
        help = "Input shard directory or a single .json.gz shard"
    )]
    pub input: PathBuf,

    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,

    #[arg(long = "use")]
    pub use_after_ingest: bool,

    #[arg(long)]
    pub max_shards: Option<usize>,

    #[arg(long)]
    pub max_records: Option<usize>,

    #[arg(long, value_name = "N")]
    pub jobs: Option<usize>,

    #[arg(long, default_value_t = 250_000)]
    pub snapshot_max_documents: usize,
}

pub fn run(args: IngestArgs) -> Result<()> {
    match args.command {
        IngestCommand::Aa(args) => run_aa(args),
    }
}

fn run_aa(args: AaIngestArgs) -> Result<()> {
    if args.corpus.trim().is_empty() {
        bail!("--corpus must not be empty");
    }

    if args.snapshot_max_documents == 0 {
        bail!("--snapshot-max-documents must be greater than zero");
    }

    if matches!(args.max_records, Some(0)) {
        bail!("--max-records must be greater than zero when provided");
    }

    if matches!(args.jobs, Some(0)) {
        bail!("--jobs must be greater than zero when provided");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let input = args.input;
    let shards = crate::extract::discover_input_shards(&input, args.max_shards)?;

    if shards.is_empty() {
        bail!("no input shards found under {}", input.display());
    }

    let jobs = args.jobs.unwrap_or_else(default_job_count);

    let now = OffsetDateTime::now_utc();
    let generated_at = now.format(&Rfc3339)?;
    let generation_stamp = now.format(format_description!(
        "[year][month][day]_[hour][minute][second]"
    ))?;
    let generation_id = format!("corp_{generation_stamp}_aa_{}", sanitize_name(&args.corpus));

    let generations_dir = crate::workspace::corpus_generations_dir(&workspace, &args.corpus);
    let staging_dir = generations_dir.join(format!(".staging-{generation_id}"));
    let generation_dir = generations_dir.join(&generation_id);
    let snapshots_dir = staging_dir.join("snapshots");

    if generation_dir.exists() || staging_dir.exists() {
        bail!("generation already exists: {generation_id}");
    }

    fs::create_dir_all(&snapshots_dir)
        .with_context(|| format!("failed to create {}", snapshots_dir.display()))?;

    eprintln!(
        "ingest: discovered {} shard(s); using {} job(s)",
        shards.len(),
        jobs,
    );

    let progress = Arc::new(ProgressState::new(shards.len()));
    let reporter = ProgressReporter::spawn(progress.clone());
    let record_budget = args.max_records.map(|_| Arc::new(AtomicUsize::new(0)));

    let shard_tasks: Vec<_> = shards
        .iter()
        .enumerate()
        .map(|(shard_index, shard_path)| ShardTask {
            shard_index,
            shard_path: shard_path.clone(),
        })
        .collect();
    let ingest_config = Arc::new(ShardIngestConfig {
        snapshots_dir: snapshots_dir.clone(),
        snapshot_max_documents: args.snapshot_max_documents,
        max_records: args.max_records,
        record_budget,
        progress: progress.clone(),
    });

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(jobs)
        .build()
        .context("failed to build ingest worker pool")?;

    let shard_results = pool.install(|| {
        shard_tasks
            .par_iter()
            .map(|task| ingest_aa_shard(task, &ingest_config))
            .collect::<Result<Vec<_>>>()
    });

    progress.finish();
    reporter.join();

    let mut shard_results = shard_results?;
    shard_results.sort_by(|left, right| left.shard_index.cmp(&right.shard_index));

    let mut stats = CorpusStats::default();
    let mut snapshots = Vec::new();
    for result in shard_results {
        stats.document_count += result.stats.document_count;
        stats.identifier_count += result.stats.identifier_count;
        stats.input_record_count += result.stats.input_record_count;
        stats.dropped_record_count += result.stats.dropped_record_count;
        stats.warning_count += result.stats.warning_count;
        snapshots.extend(result.snapshots);
    }

    let manifest = CorpusGenerationManifest {
        manifest_kind: "corpus_generation".to_string(),
        manifest_schema: CORPUS_MANIFEST_SCHEMA.to_string(),
        generated_at,
        generation_id: generation_id.clone(),
        corpus: args.corpus.clone(),
        created_by: CreatedBy {
            arcana_build: env!("CARGO_PKG_VERSION").to_string(),
            command: format!(
                "arcana ingest aa --input {} --corpus {}",
                input.display(),
                args.corpus
            ),
        },
        source_adapter: "aa".to_string(),
        normalization: NormalizationMarkers {
            document_schema_marker: DOCUMENT_SCHEMA_MARKER.to_string(),
            document_id_policy_marker: DOCUMENT_ID_POLICY_MARKER.to_string(),
            identifier_normalization_marker: IDENTIFIER_NORMALIZATION_MARKER.to_string(),
        },
        inputs: vec![InputDescriptor {
            kind: input_kind(&input).to_string(),
            path: input.display().to_string(),
            fingerprint: None,
        }],
        source_summary: SourceSummary {
            discovered_shards: shards.len(),
        },
        stats,
        snapshots,
    };

    let manifest_path = staging_dir.join("manifest.yaml");
    let manifest_yaml = serde_yaml::to_string(&manifest)?;
    fs::write(&manifest_path, manifest_yaml)
        .with_context(|| format!("failed to write {}", manifest_path.display()))?;

    fs::rename(&staging_dir, &generation_dir).with_context(|| {
        format!(
            "failed to publish corpus generation {} -> {}",
            staging_dir.display(),
            generation_dir.display()
        )
    })?;

    if args.use_after_ingest {
        let current_path = crate::workspace::corpus_current_path(&workspace, &args.corpus);
        replace_symlink(&generation_dir, &current_path)?;
    }

    println!(
        "ingested corpus generation: {} (documents: {}, identifiers: {}, snapshots: {}, active: {})",
        generation_dir.display(),
        manifest.stats.document_count,
        manifest.stats.identifier_count,
        manifest.snapshots.len(),
        args.use_after_ingest,
    );

    Ok(())
}

fn ingest_aa_shard(task: &ShardTask, config: &ShardIngestConfig) -> Result<ShardIngestResult> {
    let mut writer = ShardSnapshotWriter::new(
        &config.snapshots_dir,
        task.shard_index,
        config.snapshot_max_documents,
    )?;
    let mut stats = CorpusStats::default();
    let mut progress_documents = 0usize;
    let mut progress_identifiers = 0usize;

    crate::extract::stream_records(&task.shard_path, |record| {
        let continue_after_write = if let Some(limit) = config.max_records {
            let Some(continue_after_write) = reserve_document_slot(
                config
                    .record_budget
                    .as_deref()
                    .context("missing shared record budget")?,
                limit,
            ) else {
                return Ok(false);
            };
            continue_after_write
        } else {
            true
        };

        let document = NormalizedDocument::from_aa_record(record);
        let identifier_count = document.identifiers.len();
        writer.write_document(&document)?;

        stats.document_count += 1;
        stats.identifier_count += identifier_count;
        stats.input_record_count += 1;

        progress_documents += 1;
        progress_identifiers += identifier_count;
        if progress_documents >= PROGRESS_BATCH_SIZE {
            config
                .progress
                .add_counts(progress_documents, progress_identifiers);
            progress_documents = 0;
            progress_identifiers = 0;
        }

        Ok(continue_after_write)
    })?;

    if progress_documents > 0 || progress_identifiers > 0 {
        config
            .progress
            .add_counts(progress_documents, progress_identifiers);
    }
    config.progress.mark_shard_complete();

    Ok(ShardIngestResult {
        shard_index: task.shard_index,
        stats,
        snapshots: writer.finish()?,
    })
}

fn default_job_count() -> usize {
    thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
}

fn reserve_document_slot(counter: &AtomicUsize, limit: usize) -> Option<bool> {
    let mut current = counter.load(Ordering::Relaxed);

    loop {
        if current >= limit {
            return None;
        }

        match counter.compare_exchange_weak(
            current,
            current + 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return Some(current + 1 < limit),
            Err(actual) => current = actual,
        }
    }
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

fn input_kind(path: &Path) -> &'static str {
    if path.is_dir() { "directory" } else { "file" }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
struct CorpusStats {
    document_count: usize,
    identifier_count: usize,
    input_record_count: usize,
    dropped_record_count: usize,
    warning_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct CorpusGenerationManifest {
    manifest_kind: String,
    manifest_schema: String,
    generated_at: String,
    generation_id: String,
    corpus: String,
    created_by: CreatedBy,
    source_adapter: String,
    normalization: NormalizationMarkers,
    inputs: Vec<InputDescriptor>,
    source_summary: SourceSummary,
    stats: CorpusStats,
    snapshots: Vec<SnapshotEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct CreatedBy {
    arcana_build: String,
    command: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct NormalizationMarkers {
    document_schema_marker: String,
    document_id_policy_marker: String,
    identifier_normalization_marker: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct InputDescriptor {
    kind: String,
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    fingerprint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct SourceSummary {
    discovered_shards: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct SnapshotEntry {
    path: String,
    format: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    compression: Option<String>,
    document_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
}

#[derive(Debug, Clone)]
struct ShardTask {
    shard_index: usize,
    shard_path: PathBuf,
}

struct ShardIngestConfig {
    snapshots_dir: PathBuf,
    snapshot_max_documents: usize,
    max_records: Option<usize>,
    record_budget: Option<Arc<AtomicUsize>>,
    progress: Arc<ProgressState>,
}

struct ShardIngestResult {
    shard_index: usize,
    stats: CorpusStats,
    snapshots: Vec<SnapshotEntry>,
}

struct ShardSnapshotWriter {
    snapshots_dir: PathBuf,
    shard_index: usize,
    max_documents: usize,
    current_part_index: usize,
    current_documents: usize,
    current_rel_path: String,
    current_writer: Option<BufWriter<File>>,
    snapshots: Vec<SnapshotEntry>,
}

impl ShardSnapshotWriter {
    fn new(snapshots_dir: &Path, shard_index: usize, max_documents: usize) -> Result<Self> {
        let current_part_index = 0;
        let current_rel_path = snapshot_rel_path(shard_index, current_part_index);

        Ok(Self {
            snapshots_dir: snapshots_dir.to_path_buf(),
            shard_index,
            max_documents,
            current_part_index,
            current_documents: 0,
            current_rel_path,
            current_writer: None,
            snapshots: Vec::new(),
        })
    }

    fn write_document(&mut self, document: &NormalizedDocument) -> Result<()> {
        if self.current_documents == self.max_documents {
            self.rotate()?;
        }

        let writer = self.current_writer()?;
        serde_json::to_writer(&mut *writer, document)?;
        writer.write_all(b"\n")?;
        self.current_documents += 1;
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<SnapshotEntry>> {
        if let Some(writer) = self.current_writer.as_mut() {
            writer.flush()?;
        }

        if self.current_documents > 0 {
            self.snapshots.push(SnapshotEntry {
                path: self.current_rel_path,
                format: "ndjson".to_string(),
                compression: None,
                document_count: self.current_documents,
                sha256: None,
            });
        }

        Ok(self.snapshots)
    }

    fn rotate(&mut self) -> Result<()> {
        if let Some(writer) = self.current_writer.as_mut() {
            writer.flush()?;
        }
        self.snapshots.push(SnapshotEntry {
            path: self.current_rel_path.clone(),
            format: "ndjson".to_string(),
            compression: None,
            document_count: self.current_documents,
            sha256: None,
        });

        self.current_part_index += 1;
        self.current_documents = 0;
        self.current_rel_path = snapshot_rel_path(self.shard_index, self.current_part_index);
        self.current_writer = None;
        Ok(())
    }

    fn current_writer(&mut self) -> Result<&mut BufWriter<File>> {
        if self.current_writer.is_none() {
            let current_path = self.snapshots_dir.join(snapshot_file_name(
                self.shard_index,
                self.current_part_index,
            ));
            self.current_writer = Some(BufWriter::with_capacity(
                SNAPSHOT_WRITER_CAPACITY_BYTES,
                File::create(&current_path)
                    .with_context(|| format!("failed to create {}", current_path.display()))?,
            ));
        }

        Ok(self.current_writer.as_mut().expect("writer initialized"))
    }
}

fn snapshot_file_name(shard_index: usize, part_index: usize) -> String {
    format!("shard-{shard_index:05}-part-{part_index:05}.ndjson")
}

fn snapshot_rel_path(shard_index: usize, part_index: usize) -> String {
    format!("snapshots/{}", snapshot_file_name(shard_index, part_index))
}

struct ProgressState {
    total_shards: usize,
    completed_shards: AtomicUsize,
    document_count: AtomicUsize,
    identifier_count: AtomicUsize,
    finished: AtomicBool,
    started_at: Instant,
}

impl ProgressState {
    fn new(total_shards: usize) -> Self {
        Self {
            total_shards,
            completed_shards: AtomicUsize::new(0),
            document_count: AtomicUsize::new(0),
            identifier_count: AtomicUsize::new(0),
            finished: AtomicBool::new(false),
            started_at: Instant::now(),
        }
    }

    fn add_counts(&self, documents: usize, identifiers: usize) {
        self.document_count.fetch_add(documents, Ordering::Relaxed);
        self.identifier_count
            .fetch_add(identifiers, Ordering::Relaxed);
    }

    fn mark_shard_complete(&self) {
        self.completed_shards.fetch_add(1, Ordering::Relaxed);
    }

    fn finish(&self) {
        self.finished.store(true, Ordering::Relaxed);
    }
}

struct ProgressReporter {
    handle: Option<thread::JoinHandle<()>>,
}

impl ProgressReporter {
    fn spawn(progress: Arc<ProgressState>) -> Self {
        let handle = thread::spawn(move || {
            let mut last_completed = 0usize;
            let mut last_documents = 0usize;
            let mut last_identifiers = 0usize;

            loop {
                thread::park_timeout(PROGRESS_INTERVAL);

                let completed = progress.completed_shards.load(Ordering::Relaxed);
                let documents = progress.document_count.load(Ordering::Relaxed);
                let identifiers = progress.identifier_count.load(Ordering::Relaxed);
                let finished = progress.finished.load(Ordering::Relaxed);

                if finished
                    || completed != last_completed
                    || documents != last_documents
                    || identifiers != last_identifiers
                {
                    let elapsed = progress.started_at.elapsed();
                    let rate = documents as f64 / elapsed.as_secs_f64().max(0.001);
                    eprintln!(
                        "ingest progress: shards={}/{} docs={} ids={} rate={:.0} docs/s elapsed={}",
                        completed,
                        progress.total_shards,
                        documents,
                        identifiers,
                        rate,
                        format_elapsed(elapsed),
                    );
                    last_completed = completed;
                    last_documents = documents;
                    last_identifiers = identifiers;
                }

                if finished {
                    break;
                }
            }
        });

        Self {
            handle: Some(handle),
        }
    }

    fn join(mut self) {
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }
}

fn format_elapsed(elapsed: Duration) -> String {
    let seconds = elapsed.as_secs();
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let seconds = seconds % 60;

    if hours > 0 {
        format!("{hours}h{minutes:02}m{seconds:02}s")
    } else if minutes > 0 {
        format!("{minutes}m{seconds:02}s")
    } else {
        format!("{seconds}s")
    }
}

fn replace_symlink(target: &Path, link_path: &Path) -> Result<()> {
    if let Some(parent) = link_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    if link_path.exists() || link_path.symlink_metadata().is_ok() {
        fs::remove_file(link_path)
            .with_context(|| format!("failed to remove {}", link_path.display()))?;
    }

    std::os::unix::fs::symlink(target, link_path).with_context(|| {
        format!(
            "failed to create symlink {} -> {}",
            link_path.display(),
            target.display()
        )
    })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use serde_json::Value;

    use super::{AaIngestArgs, run_aa};

    fn unique_temp_dir(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-ingest-test-{name}-{nonce}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn ingests_aa_shards_into_corpus_generation() {
        let input_root = unique_temp_dir("input");
        let workspace_root = unique_temp_dir("workspace");
        let shard_path = input_root.join("aarecords__0.json.gz");

        let line = serde_json::json!({
            "_source": {
                "id": "123",
                "search_only_fields": {
                    "search_title": "The Practice of Search",
                    "search_author": "A. Author",
                    "search_year": "2024",
                    "search_most_likely_language_code": "en",
                    "search_extension": "pdf",
                    "search_content_type": "book_nonfiction",
                    "search_record_primary_source": "libgen",
                    "search_score_base_rank": "77",
                    "search_original_filename": "search.pdf"
                },
                "file_unified_data": {
                    "identifiers_unified": {
                        "md5": "ABCDEF0123456789ABCDEF0123456789",
                        "isbn13": ["978-0-13-110362-7"],
                        "doi": "https://doi.org/10.1000/XYZ"
                    },
                    "publisher_best": "Example Press",
                    "edition_varia_best": "2nd ed.",
                    "classifications_unified": {
                        "openlib_subject": ["Information retrieval", "Search systems"]
                    },
                    "stripped_description_best": "A useful book",
                    "filesize_best": "1234",
                    "cover_url_best": "https://example.test/cover.jpg",
                    "original_filename_best": "search.pdf",
                    "has_aa_downloads": true,
                    "has_torrent_paths": false
                }
            }
        })
        .to_string();

        let file = fs::File::create(&shard_path).unwrap();
        let mut encoder = GzEncoder::new(file, Compression::default());
        writeln!(encoder, "{line}").unwrap();
        encoder.finish().unwrap();

        run_aa(AaIngestArgs {
            input: input_root.clone(),
            corpus: "library".into(),
            workspace: Some(workspace_root.clone()),
            use_after_ingest: true,
            max_shards: None,
            max_records: None,
            jobs: Some(1),
            snapshot_max_documents: 10,
        })
        .unwrap();

        let generations_dir = workspace_root.join("corpora/library/generations");
        let generations: Vec<_> = fs::read_dir(&generations_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(generations.len(), 1);

        let generation = &generations[0];
        let manifest: serde_yaml::Value =
            serde_yaml::from_str(&fs::read_to_string(generation.join("manifest.yaml")).unwrap())
                .unwrap();
        assert_eq!(
            manifest["manifest_kind"].as_str(),
            Some("corpus_generation")
        );
        assert_eq!(manifest["corpus"].as_str(), Some("library"));
        assert_eq!(manifest["source_adapter"].as_str(), Some("aa"));
        assert_eq!(manifest["stats"]["document_count"].as_u64(), Some(1));

        let current = workspace_root.join("corpora/library/current");
        let target = fs::read_link(&current).unwrap();
        assert_eq!(target, *generation);

        let snapshot_path = manifest["snapshots"][0]["path"].as_str().unwrap();
        let snapshot_text = fs::read_to_string(generation.join(snapshot_path)).unwrap();
        let document: Value = serde_json::from_str(snapshot_text.lines().next().unwrap()).unwrap();
        assert_eq!(document["document_id"].as_str(), Some("aa:123"));
        assert_eq!(document["source"]["adapter"].as_str(), Some("aa"));
        assert_eq!(
            document["bibliographic"]["title"].as_str(),
            Some("The Practice of Search")
        );
        assert_eq!(
            document["identifiers"]
                .as_array()
                .map(|values| values.len()),
            Some(3)
        );

        let _ = fs::remove_dir_all(input_root);
        let _ = fs::remove_dir_all(workspace_root);
    }

    #[test]
    fn ingests_multiple_shards_with_stable_snapshot_order() {
        let input_root = unique_temp_dir("input-multi");
        let workspace_root = unique_temp_dir("workspace-multi");

        for (index, record_id) in [(0, "123"), (1, "456")] {
            let shard_path = input_root.join(format!("aarecords__{index}.json.gz"));
            let line = serde_json::json!({
                "_source": {
                    "id": record_id,
                    "search_only_fields": {
                        "search_title": format!("Title {record_id}")
                    },
                    "file_unified_data": {
                        "identifiers_unified": {}
                    }
                }
            })
            .to_string();

            let file = fs::File::create(&shard_path).unwrap();
            let mut encoder = GzEncoder::new(file, Compression::default());
            writeln!(encoder, "{line}").unwrap();
            encoder.finish().unwrap();
        }

        run_aa(AaIngestArgs {
            input: input_root.clone(),
            corpus: "library".into(),
            workspace: Some(workspace_root.clone()),
            use_after_ingest: false,
            max_shards: None,
            max_records: None,
            jobs: Some(2),
            snapshot_max_documents: 1,
        })
        .unwrap();

        let generation = fs::read_dir(workspace_root.join("corpora/library/generations"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let manifest: serde_yaml::Value =
            serde_yaml::from_str(&fs::read_to_string(generation.join("manifest.yaml")).unwrap())
                .unwrap();

        let snapshot_paths: Vec<_> = manifest["snapshots"]
            .as_sequence()
            .unwrap()
            .iter()
            .map(|entry| entry["path"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            snapshot_paths,
            vec![
                "snapshots/shard-00000-part-00000.ndjson".to_string(),
                "snapshots/shard-00001-part-00000.ndjson".to_string(),
            ]
        );

        let _ = fs::remove_dir_all(input_root);
        let _ = fs::remove_dir_all(workspace_root);
    }
}
