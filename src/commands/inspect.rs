use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};

use crate::corpus::NormalizedDocument;
use crate::output::report::{REPORT_VERSION, print_json};

#[derive(Debug, Args)]
pub struct InspectArgs {
    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,

    #[command(subcommand)]
    command: InspectCommand,
}

#[derive(Debug, Subcommand)]
enum InspectCommand {
    Doc(InspectDocArgs),
}

#[derive(Debug, Clone, Args)]
pub struct InspectDocArgs {
    #[arg(value_name = "DOCUMENT_ID")]
    pub document_id: String,

    #[arg(long, value_name = "GENERATION", help = "Corpus generation id or path")]
    pub corpus_generation: Option<String>,

    #[arg(long, help = "Resolve from the active generation for CORPUS")]
    pub corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

pub fn run(args: InspectArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("inspect", json, || run_inner(args))
}

fn run_inner(args: InspectArgs) -> Result<()> {
    let json = args.json;
    match args.command {
        InspectCommand::Doc(args) => run_doc(args, json),
    }
}

pub(crate) fn run_doc(args: InspectDocArgs, json: bool) -> Result<()> {
    if args.document_id.trim().is_empty() {
        bail!("document id must not be empty");
    }
    if let Some(generation) = args.corpus_generation.as_deref()
        && generation.trim().is_empty()
    {
        bail!("--corpus-generation must not be empty");
    }
    if let Some(corpus) = args.corpus.as_deref()
        && corpus.trim().is_empty()
    {
        bail!("--corpus must not be empty");
    }

    let workspace = args
        .workspace
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let generation_dir = resolve_document_generation_dir(
        &workspace,
        args.corpus_generation.as_deref(),
        args.corpus.as_deref(),
    )?;

    let manifest = load_manifest(&generation_dir)?;
    let document = find_document(&generation_dir, &manifest.snapshots, &args.document_id)?;

    if json {
        print_json(&InspectDocumentReport {
            report_version: REPORT_VERSION,
            kind: "inspect_document_report",
            corpus: manifest.corpus,
            generation_id: manifest.generation_id,
            document,
        })
    } else {
        print_text(&manifest.generation_id, &document);
        Ok(())
    }
}

pub(crate) fn inspect_document_in_generation(
    generation_dir: &Path,
    document_id: &str,
) -> Result<(String, NormalizedDocument)> {
    let manifest = load_manifest(generation_dir)?;
    let document = find_document(generation_dir, &manifest.snapshots, document_id)?;
    Ok((manifest.generation_id, document))
}

pub(crate) fn print_text(generation_id: &str, document: &NormalizedDocument) {
    println!("generation_id: {generation_id}");
    println!("document_id: {}", document.document_id);
    println!("source.adapter: {}", document.source.adapter);
    println!("source.record_id: {}", document.source.record_id);

    if let Some(title) = &document.bibliographic.title {
        println!("title: {title}");
    }
    if let Some(authors_display) = &document.bibliographic.authors_display {
        println!("authors: {authors_display}");
    }
    if let Some(year) = document.bibliographic.year {
        println!("year: {year}");
    }
    if !document.bibliographic.language_codes.is_empty() {
        println!(
            "language_codes: {}",
            document.bibliographic.language_codes.join(", ")
        );
    }
    if !document.identifiers.is_empty() {
        println!("identifiers:");
        for identifier in &document.identifiers {
            println!(
                "  - {}={} (normalized={})",
                identifier.kind, identifier.value, identifier.normalized_value
            );
        }
    }
    if !document.bibliographic.subjects.is_empty() {
        println!("subjects: {}", document.bibliographic.subjects.join(" ; "));
    }
}

pub(crate) fn load_index_corpus_generation_id(index_generation_dir: &Path) -> Result<String> {
    let manifest_path = index_generation_dir.join("manifest.yaml");
    let manifest: IndexGenerationManifest = serde_yaml::from_str(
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

    Ok(manifest.built_from.corpus_generation_id)
}

pub(crate) fn resolve_document_generation_dir(
    workspace: &Path,
    corpus_generation: Option<&str>,
    corpus: Option<&str>,
) -> Result<PathBuf> {
    if let Some(generation) = corpus_generation {
        return crate::workspace::resolve_corpus_generation(workspace, generation);
    }

    if let Some(corpus) = corpus {
        return crate::workspace::resolve_family_current_corpus_dir(workspace, corpus);
    }

    if let Some(index_generation_dir) =
        crate::workspace::try_resolve_workspace_current_index_dir(workspace)
    {
        let corpus_generation_id = load_index_corpus_generation_id(&index_generation_dir)?;
        return crate::workspace::resolve_corpus_generation(workspace, &corpus_generation_id);
    }

    crate::workspace::resolve_workspace_current_corpus_dir(workspace)
}

fn find_document(
    generation_dir: &Path,
    snapshots: &[Snapshot],
    document_id: &str,
) -> Result<NormalizedDocument> {
    for snapshot in snapshots {
        let snapshot_path = generation_dir.join(&snapshot.path);
        let file = fs::File::open(&snapshot_path)
            .with_context(|| format!("failed to open {}", snapshot_path.display()))?;
        let reader = BufReader::new(file);

        for (line_number, line) in reader.lines().enumerate() {
            let line =
                line.with_context(|| format!("failed to read {}", snapshot_path.display()))?;
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            let document: NormalizedDocument = serde_json::from_str(line).with_context(|| {
                format!(
                    "failed to parse normalized document {} line {}",
                    snapshot_path.display(),
                    line_number + 1
                )
            })?;

            if document.document_id == document_id {
                return Ok(document);
            }
        }
    }

    bail!("document not found: {document_id}")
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

#[derive(Debug, Serialize)]
struct InspectDocumentReport {
    report_version: u32,
    kind: &'static str,
    corpus: String,
    generation_id: String,
    document: NormalizedDocument,
}

#[derive(Debug, Deserialize)]
struct CorpusManifest {
    manifest_kind: String,
    generation_id: String,
    corpus: String,
    snapshots: Vec<Snapshot>,
}

#[derive(Debug, Deserialize)]
struct Snapshot {
    path: String,
}

#[derive(Debug, Deserialize)]
struct IndexGenerationManifest {
    manifest_kind: String,
    built_from: BuiltFrom,
}

#[derive(Debug, Deserialize)]
struct BuiltFrom {
    corpus_generation_id: String,
}
