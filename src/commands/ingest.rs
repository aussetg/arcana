use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde::Serialize;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

use crate::corpus::NormalizedDocument;

const CORPUS_MANIFEST_SCHEMA: &str = "arcana.manifest/corpus-generation";
const DOCUMENT_SCHEMA_MARKER: &str = "normalized-document/books-papers";
const DOCUMENT_ID_POLICY_MARKER: &str = "aa:record-id";
const IDENTIFIER_NORMALIZATION_MARKER: &str = "exact-identifiers/default";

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

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let input = args.input;
    let shards = crate::extract::discover_input_shards(&input, args.max_shards)?;

    if shards.is_empty() {
        bail!("no input shards found under {}", input.display());
    }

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

    let mut writer = SnapshotSetWriter::new(&snapshots_dir, args.snapshot_max_documents)?;
    let mut stats = CorpusStats::default();

    'outer: for shard in &shards {
        let file_stats = crate::extract::stream_records(shard, |record| {
            if args
                .max_records
                .is_some_and(|limit| stats.document_count >= limit)
            {
                return Ok(false);
            }

            let document = NormalizedDocument::from_aa_record(record);
            stats.document_count += 1;
            stats.identifier_count += document.identifiers.len();
            writer.write_document(&document)?;

            Ok(args
                .max_records
                .is_none_or(|limit| stats.document_count < limit))
        })?;

        stats.input_record_count += file_stats.records;

        if args
            .max_records
            .is_some_and(|limit| stats.document_count >= limit)
        {
            break 'outer;
        }
    }

    let snapshots = writer.finish()?;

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

struct SnapshotSetWriter {
    snapshots_dir: PathBuf,
    max_documents: usize,
    current_index: usize,
    current_documents: usize,
    current_rel_path: String,
    current_writer: BufWriter<File>,
    snapshots: Vec<SnapshotEntry>,
}

impl SnapshotSetWriter {
    fn new(snapshots_dir: &Path, max_documents: usize) -> Result<Self> {
        let current_index = 0;
        let current_rel_path = snapshot_rel_path(current_index);
        let current_path = snapshots_dir.join(format!("part-{current_index:05}.ndjson"));
        let current_writer = BufWriter::new(
            File::create(&current_path)
                .with_context(|| format!("failed to create {}", current_path.display()))?,
        );

        Ok(Self {
            snapshots_dir: snapshots_dir.to_path_buf(),
            max_documents,
            current_index,
            current_documents: 0,
            current_rel_path,
            current_writer,
            snapshots: Vec::new(),
        })
    }

    fn write_document(&mut self, document: &NormalizedDocument) -> Result<()> {
        if self.current_documents == self.max_documents {
            self.rotate()?;
        }

        serde_json::to_writer(&mut self.current_writer, document)?;
        self.current_writer.write_all(b"\n")?;
        self.current_documents += 1;
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<SnapshotEntry>> {
        self.current_writer.flush()?;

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
        self.current_writer.flush()?;
        self.snapshots.push(SnapshotEntry {
            path: self.current_rel_path.clone(),
            format: "ndjson".to_string(),
            compression: None,
            document_count: self.current_documents,
            sha256: None,
        });

        self.current_index += 1;
        self.current_documents = 0;
        self.current_rel_path = snapshot_rel_path(self.current_index);
        let next_path = self
            .snapshots_dir
            .join(format!("part-{:05}.ndjson", self.current_index));
        self.current_writer = BufWriter::new(
            File::create(&next_path)
                .with_context(|| format!("failed to create {}", next_path.display()))?,
        );
        Ok(())
    }
}

fn snapshot_rel_path(index: usize) -> String {
    format!("snapshots/part-{index:05}.ndjson")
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

        let snapshot_text =
            fs::read_to_string(generation.join("snapshots/part-00000.ndjson")).unwrap();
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
}
