use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use rayon::prelude::*;
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_RANGE, RANGE};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

use crate::config::ResolvedConfig;
use crate::corpus::NormalizedDocument;
use crate::output::report::REPORT_VERSION;
use crate::store::{
    AaCorpusManifest, AaSubsetSpec, CorpusStats, PayloadCodec, PayloadCodecManifest,
    PayloadEncoder, ShardCorpusMeta, ShardCorpusWriter, ShardManifestEntry, build_router,
    prepare_document_with_encoder,
};

const SOURCE: &str = "aa";
const INDEX_ENGINE: &str = "tantivy";
const INDEX_KIND: &str = "document_lexical";
const DEFAULT_FAST_DOWNLOAD_API_URL: &str = "https://annas-archive.gl/dyn/api/fast_download.json";
const DEFAULT_WIKIPEDIA_RAW_URL: &str =
    "https://en.wikipedia.org/w/index.php?title=Anna%27s_Archive&action=raw";
const HTTP_USER_AGENT: &str = concat!(
    "arcana/",
    env!("CARGO_PKG_VERSION"),
    " (personal local-first retrieval CLI)"
);
const REFRESH_PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
const PREPARED_BATCH_SIZE: usize = 128;
const DEFAULT_REFRESH_JOB_CAP: usize = 6;
const INDEX_PROGRESS_BATCH_SIZE: usize = 100_000;
const PAYLOAD_DICTIONARY_PATH: &str = "payload.zdict";
const PAYLOAD_DICTIONARY_SIZE_BYTES: usize = 256 * 1024;
const PAYLOAD_DICTIONARY_TRAIN_MAX_DOCUMENTS: usize = 20_000;
const PAYLOAD_DICTIONARY_TRAIN_MAX_RAW_CBOR_BYTES: u64 = 32 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct RefreshOptions {
    pub input: PathBuf,
    pub max_shards: Option<usize>,
    pub max_records: Option<usize>,
    pub subset: Option<AaSubsetSpec>,
    pub jobs: Option<usize>,
    pub build_index: bool,
    pub writer_threads: Option<usize>,
    pub writer_memory_mb: usize,
}

#[derive(Debug, Clone)]
pub struct ReindexOptions {
    pub writer_threads: Option<usize>,
    pub writer_memory_mb: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct RefreshReport {
    pub report_version: u32,
    pub kind: &'static str,
    pub action: &'static str,
    pub source: &'static str,
    pub refresh_id: String,
    pub refreshed_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subset: Option<AaSubsetSpec>,
    pub corpus_path: String,
    pub index_path: String,
    pub index_built: bool,
    pub shard_count: usize,
    pub parsed_document_count: usize,
    pub document_count: usize,
    pub filtered_out_document_count: usize,
    pub identifier_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveState {
    pub source: String,
    pub refresh_id: String,
    pub refreshed_at: String,
    pub input_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subset: Option<AaSubsetSpec>,
    pub corpus_path: String,
    pub index_path: String,
    #[serde(default = "default_index_built")]
    pub index_built: bool,
    pub shard_count: usize,
    pub parsed_document_count: usize,
    pub document_count: usize,
    pub filtered_out_document_count: usize,
    pub identifier_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShowReport {
    pub report_version: u32,
    pub kind: &'static str,
    pub state: LiveState,
    pub corpus_size_bytes: u64,
    pub corpus_size: String,
    pub index_size_bytes: u64,
    pub index_size: String,
}

#[derive(Debug, Clone)]
pub struct DownloadOptions {
    pub output_dir: PathBuf,
    pub output_name: Option<String>,
    pub filename_mode: FilenameMode,
    pub path_index: Option<u32>,
    pub domain_index: Option<u32>,
    pub replace_existing: bool,
    pub verify_md5: bool,
    pub api_url: Option<String>,
    pub wikipedia_raw_url: Option<String>,
}

#[derive(Debug, Clone)]
pub enum DownloadSelector {
    DocumentId(String),
    AaId(String),
    Md5(String),
    Isbn(String),
    Doi(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FilenameMode {
    Original,
    AaId,
    Md5,
    Flat,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownloadReport {
    pub report_version: u32,
    pub kind: &'static str,
    pub request: DownloadRequest,
    pub document: DownloadDocument,
    pub destination: String,
    pub outcome: DownloadOutcome,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownloadRequest {
    pub selector: DownloadSelectorReport,
    pub output_dir: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_name: Option<String>,
    pub filename_mode: FilenameMode,
    pub replace_existing: bool,
    pub verify_md5: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_index: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_index: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownloadSelectorReport {
    pub mode: DownloadSelectorMode,
    pub value: String,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadSelectorMode {
    DocumentId,
    AaId,
    Md5,
    Isbn,
    Doi,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownloadDocument {
    pub document_id: String,
    pub aa_id: String,
    pub md5: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authors: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extension: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub original_filename: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownloadOutcome {
    pub status: DownloadStatus,
    pub network_used: bool,
    pub resumed_partial: bool,
    pub restarted_partial: bool,
    pub md5_checked: bool,
    pub md5_ok: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_url_used: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadStatus {
    Downloaded,
    AlreadyPresent,
}

#[derive(Debug, Clone, Serialize)]
pub struct MirrorReport {
    pub report_version: u32,
    pub kind: &'static str,
    pub mode: MirrorResolutionMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wikipedia_raw_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub base_urls: Vec<String>,
    pub api_urls: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MirrorResolutionMode {
    ExplicitApiUrl,
    ConfigApiUrl,
    Wikipedia,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DownloadTransferResult {
    resumed_partial: bool,
    restarted_partial: bool,
}

#[derive(Debug, Clone)]
struct ResolvedDocument {
    document: NormalizedDocument,
    md5: String,
}

#[derive(Debug, Clone)]
struct FastDownloadResolution {
    api_url_used: String,
    download_url: String,
}

#[derive(Debug, Clone)]
struct ResolvedMirrorSet {
    mode: MirrorResolutionMode,
    wikipedia_raw_url: Option<String>,
    base_urls: Vec<String>,
    api_urls: Vec<String>,
}

fn default_index_built() -> bool {
    true
}

#[derive(Debug, Deserialize)]
struct FastDownloadApiResponse {
    download_url: Option<String>,
    error: Option<String>,
}

#[derive(Debug)]
struct ShardTask {
    shard_id: usize,
    shard_index: usize,
    total_shards: usize,
    shard_path: PathBuf,
}

#[derive(Debug)]
struct ShardProducerConfig {
    max_records: Option<usize>,
    record_budget: Option<Arc<AtomicUsize>>,
    subset: Option<AaSubsetSpec>,
    payload_codec: PayloadCodec,
}

#[derive(Debug, Clone)]
struct ShardRefreshSummary {
    shard_id: usize,
    input_shard_name: String,
    parsed_document_count: usize,
    document_count: usize,
    filtered_out_document_count: usize,
    identifier_count: usize,
}

#[derive(Debug)]
struct RefreshProgress {
    started_at: Instant,
    total_shards: usize,
    active_shards: AtomicUsize,
    completed_shards: AtomicUsize,
    parsed_documents: AtomicUsize,
    retained_documents: AtomicUsize,
    filtered_out_documents: AtomicUsize,
    retained_identifiers: AtomicUsize,
    last_shard_completed_at: Mutex<Option<Instant>>,
    finished: AtomicBool,
}

struct RefreshProgressReporter {
    handle: Option<thread::JoinHandle<()>>,
}

pub fn execute_refresh(config: &ResolvedConfig, options: &RefreshOptions) -> Result<RefreshReport> {
    if matches!(options.jobs, Some(0)) {
        bail!("--jobs must be greater than zero when provided");
    }
    if matches!(options.max_records, Some(0)) {
        bail!("--max-records must be greater than zero when provided");
    }
    if options.build_index && options.writer_memory_mb == 0 {
        bail!("--writer-memory-mb must be greater than zero");
    }
    if options.build_index && matches!(options.writer_threads, Some(0)) {
        bail!("--writer-threads must be greater than zero when provided");
    }

    let state_path = config.state_path();
    let corpus_store_path = config.corpus_store_path();
    let index_store_path = config.index_store_path();
    let _lock = crate::workspace::acquire_source_lock(&state_path, SOURCE)?;

    let now = OffsetDateTime::now_utc();
    let refreshed_at = now.format(&Rfc3339)?;
    let refresh_id = now.format(format_description!(
        "[year][month][day]_[hour][minute][second]"
    ))?;

    let staging_corpus_path =
        crate::workspace::source_staging_corpus_dir(&corpus_store_path, SOURCE, &refresh_id);
    let staging_index_dir = crate::workspace::source_staging_index_dir(
        &index_store_path,
        SOURCE,
        INDEX_ENGINE,
        INDEX_KIND,
        &refresh_id,
    );
    crate::workspace::remove_path_if_exists(&staging_corpus_path)?;
    crate::workspace::remove_path_if_exists(&staging_index_dir)?;

    let result = (|| -> Result<RefreshReport> {
        let stats = build_sharded_corpus(
            &staging_corpus_path,
            &options.input,
            &refresh_id,
            &refreshed_at,
            options,
        )?;

        let live_corpus_path = crate::workspace::source_live_corpus_dir(&corpus_store_path, SOURCE);
        let live_index_dir = crate::workspace::source_live_index_dir(
            &index_store_path,
            SOURCE,
            INDEX_ENGINE,
            INDEX_KIND,
        );
        if options.build_index {
            build_index_from_corpus(
                &staging_corpus_path,
                &staging_index_dir,
                options.writer_threads,
                options.writer_memory_mb,
            )?;
        }

        let state = LiveState {
            source: SOURCE.to_string(),
            refresh_id: refresh_id.clone(),
            refreshed_at: refreshed_at.clone(),
            input_path: options.input.display().to_string(),
            subset: options.subset.clone(),
            corpus_path: live_corpus_path.display().to_string(),
            index_path: live_index_dir.display().to_string(),
            index_built: options.build_index,
            shard_count: stats.shard_count,
            parsed_document_count: stats.parsed_document_count,
            document_count: stats.document_count,
            filtered_out_document_count: stats.filtered_out_document_count,
            identifier_count: stats.identifier_count,
        };
        publish_refresh_artifacts(
            &state_path,
            &staging_corpus_path,
            &live_corpus_path,
            options.build_index.then_some(staging_index_dir.as_path()),
            &live_index_dir,
            &state,
        )?;

        Ok(RefreshReport {
            report_version: REPORT_VERSION,
            kind: "source_refresh_report",
            action: "refresh",
            source: SOURCE,
            refresh_id,
            refreshed_at,
            input_path: Some(options.input.display().to_string()),
            subset: state.subset.clone(),
            corpus_path: state.corpus_path,
            index_path: state.index_path,
            index_built: state.index_built,
            shard_count: state.shard_count,
            parsed_document_count: state.parsed_document_count,
            document_count: state.document_count,
            filtered_out_document_count: state.filtered_out_document_count,
            identifier_count: state.identifier_count,
        })
    })();

    if result.is_err() {
        let _ = crate::workspace::remove_path_if_exists(&staging_corpus_path);
        let _ = crate::workspace::remove_path_if_exists(&staging_index_dir);
    }

    result
}

pub fn execute_reindex(config: &ResolvedConfig, options: &ReindexOptions) -> Result<RefreshReport> {
    if options.writer_memory_mb == 0 {
        bail!("--writer-memory-mb must be greater than zero");
    }
    if matches!(options.writer_threads, Some(0)) {
        bail!("--writer-threads must be greater than zero when provided");
    }

    let state_path = config.state_path();
    let index_store_path = config.index_store_path();
    let _lock = crate::workspace::acquire_source_lock(&state_path, SOURCE)?;
    let current = load_live_state(config)?
        .context("source aa is not initialized; run `arcana source aa refresh ...` first")?;

    let now = OffsetDateTime::now_utc();
    let refreshed_at = now.format(&Rfc3339)?;
    let refresh_id = now.format(format_description!(
        "[year][month][day]_[hour][minute][second]"
    ))?;
    let staging_index_dir = crate::workspace::source_staging_index_dir(
        &index_store_path,
        SOURCE,
        INDEX_ENGINE,
        INDEX_KIND,
        &refresh_id,
    );
    crate::workspace::remove_path_if_exists(&staging_index_dir)?;

    let result = (|| -> Result<RefreshReport> {
        let corpus_path = Path::new(&current.corpus_path);
        let stats = crate::store::read_stats(corpus_path)?;
        build_index_from_corpus(
            corpus_path,
            &staging_index_dir,
            options.writer_threads,
            options.writer_memory_mb,
        )?;

        let live_index_dir = crate::workspace::source_live_index_dir(
            &index_store_path,
            SOURCE,
            INDEX_ENGINE,
            INDEX_KIND,
        );

        let state = LiveState {
            source: SOURCE.to_string(),
            refresh_id: refresh_id.clone(),
            refreshed_at: refreshed_at.clone(),
            input_path: current.input_path.clone(),
            subset: current.subset.clone(),
            corpus_path: current.corpus_path.clone(),
            index_path: live_index_dir.display().to_string(),
            index_built: true,
            shard_count: stats.shard_count,
            parsed_document_count: stats.parsed_document_count,
            document_count: stats.document_count,
            filtered_out_document_count: stats.filtered_out_document_count,
            identifier_count: stats.identifier_count,
        };
        publish_reindex_artifacts(&state_path, &staging_index_dir, &live_index_dir, &state)?;

        Ok(RefreshReport {
            report_version: REPORT_VERSION,
            kind: "source_refresh_report",
            action: "reindex",
            source: SOURCE,
            refresh_id,
            refreshed_at,
            input_path: None,
            subset: state.subset.clone(),
            corpus_path: state.corpus_path,
            index_path: state.index_path,
            index_built: state.index_built,
            shard_count: state.shard_count,
            parsed_document_count: state.parsed_document_count,
            document_count: state.document_count,
            filtered_out_document_count: state.filtered_out_document_count,
            identifier_count: state.identifier_count,
        })
    })();

    if result.is_err() {
        let _ = crate::workspace::remove_path_if_exists(&staging_index_dir);
    }

    result
}

fn publish_refresh_artifacts(
    state_path: &Path,
    staging_corpus_path: &Path,
    live_corpus_path: &Path,
    staging_index_path: Option<&Path>,
    live_index_path: &Path,
    state: &LiveState,
) -> Result<()> {
    let (corpus_swap, index_swap) = {
        let _lock = crate::workspace::acquire_source_publication_write_lock(state_path, SOURCE)?;
        let mut corpus_swap =
            crate::workspace::DirectorySwap::replace(staging_corpus_path, live_corpus_path)?;
        let index_swap = match staging_index_path {
            Some(staging_index_path) => {
                crate::workspace::DirectorySwap::replace(staging_index_path, live_index_path)
            }
            None => crate::workspace::DirectorySwap::remove(live_index_path),
        };
        let mut index_swap = match index_swap {
            Ok(swap) => swap,
            Err(error) => {
                return Err(rollback_publication(error, &mut [&mut corpus_swap]));
            }
        };

        if let Err(error) = crate::workspace::write_yaml_atomic(
            &crate::workspace::source_state_file(state_path, SOURCE),
            state,
        ) {
            return Err(rollback_publication(
                error,
                &mut [&mut index_swap, &mut corpus_swap],
            ));
        }

        corpus_swap.commit();
        index_swap.commit();
        (corpus_swap, index_swap)
    };

    cleanup_committed_swap("corpus", corpus_swap);
    cleanup_committed_swap("index", index_swap);
    Ok(())
}

fn publish_reindex_artifacts(
    state_path: &Path,
    staging_index_path: &Path,
    live_index_path: &Path,
    state: &LiveState,
) -> Result<()> {
    let index_swap = {
        let _lock = crate::workspace::acquire_source_publication_write_lock(state_path, SOURCE)?;
        let mut index_swap =
            crate::workspace::DirectorySwap::replace(staging_index_path, live_index_path)?;

        if let Err(error) = crate::workspace::write_yaml_atomic(
            &crate::workspace::source_state_file(state_path, SOURCE),
            state,
        ) {
            return Err(rollback_publication(error, &mut [&mut index_swap]));
        }

        index_swap.commit();
        index_swap
    };

    cleanup_committed_swap("index", index_swap);
    Ok(())
}

fn cleanup_committed_swap(label: &str, swap: crate::workspace::DirectorySwap) {
    if let Err(error) = swap.cleanup() {
        eprintln!("warning: failed to remove previous live {label}: {error:#}");
    }
}

fn rollback_publication(
    error: anyhow::Error,
    swaps: &mut [&mut crate::workspace::DirectorySwap],
) -> anyhow::Error {
    let rollback_errors = swaps
        .iter_mut()
        .filter_map(|swap| swap.rollback().err())
        .map(|error| format!("{error:#}"))
        .collect::<Vec<_>>();

    if rollback_errors.is_empty() {
        error
    } else {
        anyhow::anyhow!(
            "publication failed: {error:#}; rollback also failed: {}",
            rollback_errors.join("; ")
        )
    }
}

pub fn load_live_state(config: &ResolvedConfig) -> Result<Option<LiveState>> {
    let path = crate::workspace::source_state_file(&config.state_path(), SOURCE);
    if !path.exists() {
        return Ok(None);
    }

    serde_yaml::from_str(
        &fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?,
    )
    .with_context(|| {
        format!(
            "failed to parse {}; if this is from an older AA live-state layout, run `arcana source aa refresh ...` again",
            path.display()
        )
    })
    .map(Some)
}

pub fn show_live_state(config: &ResolvedConfig) -> Result<Option<ShowReport>> {
    let _publication_lock =
        crate::workspace::acquire_source_publication_read_lock(&config.state_path(), SOURCE)?;
    let Some(state) = load_live_state(config)? else {
        return Ok(None);
    };

    let corpus_size_bytes = crate::fsutil::tree_size(Path::new(&state.corpus_path))?;
    let index_path = Path::new(&state.index_path);
    let index_size_bytes = if index_path.exists() {
        crate::fsutil::tree_size(index_path)?
    } else {
        0
    };

    Ok(Some(ShowReport {
        report_version: REPORT_VERSION,
        kind: "source_show_report",
        state,
        corpus_size_bytes,
        corpus_size: crate::fsutil::human_size(corpus_size_bytes),
        index_size_bytes,
        index_size: crate::fsutil::human_size(index_size_bytes),
    }))
}

pub fn print_refresh_text(report: &RefreshReport) {
    println!("{} source {}", report.action, report.source);
    println!("refresh_id: {}", report.refresh_id);
    println!("refreshed_at: {}", report.refreshed_at);
    if let Some(input_path) = &report.input_path {
        println!("input_path: {input_path}");
    }
    print_subset_text(report.subset.as_ref());
    println!("corpus_path: {}", report.corpus_path);
    println!("index_path: {}", report.index_path);
    println!("index_built: {}", report.index_built);
    println!("shard_count: {}", report.shard_count);
    println!("parsed_document_count: {}", report.parsed_document_count);
    println!("document_count: {}", report.document_count);
    println!(
        "filtered_out_document_count: {}",
        report.filtered_out_document_count
    );
    println!("identifier_count: {}", report.identifier_count);
}

pub fn print_show_text(report: &ShowReport) {
    println!("source: {}", report.state.source);
    println!("refresh_id: {}", report.state.refresh_id);
    println!("refreshed_at: {}", report.state.refreshed_at);
    println!("input_path: {}", report.state.input_path);
    print_subset_text(report.state.subset.as_ref());
    println!("corpus_path: {}", report.state.corpus_path);
    println!("corpus_size: {}", report.corpus_size);
    println!("index_path: {}", report.state.index_path);
    println!("index_built: {}", report.state.index_built);
    println!("index_size: {}", report.index_size);
    println!("shard_count: {}", report.state.shard_count);
    println!(
        "parsed_document_count: {}",
        report.state.parsed_document_count
    );
    println!("document_count: {}", report.state.document_count);
    println!(
        "filtered_out_document_count: {}",
        report.state.filtered_out_document_count
    );
    println!("identifier_count: {}", report.state.identifier_count);
}

pub fn print_subset_text(subset: Option<&AaSubsetSpec>) {
    match subset {
        Some(subset) if subset.is_active() => {
            println!("subset.languages_any: {}", subset.languages_any.join(", "));
            println!(
                "subset.include_unknown_language: {}",
                subset.include_unknown_language
            );
        }
        _ => println!("subset: full"),
    }
}

pub fn execute_download(
    config: &ResolvedConfig,
    selector: &DownloadSelector,
    options: &DownloadOptions,
) -> Result<DownloadReport> {
    let corpus_path = crate::workspace::source_live_corpus_dir(&config.corpus_store_path(), SOURCE);
    let resolved = {
        let _publication_lock =
            crate::workspace::acquire_source_publication_read_lock(&config.state_path(), SOURCE)?;
        resolve_document(&corpus_path, selector)?
    };

    if resolved.document.source.adapter != SOURCE {
        bail!(
            "document is not downloadable through source aa: {}",
            resolved.document.document_id
        );
    }

    fs::create_dir_all(&options.output_dir)
        .with_context(|| format!("failed to create {}", options.output_dir.display()))?;

    let destination = destination_path(
        &options.output_dir,
        &resolved.document,
        &resolved.md5,
        options.filename_mode,
        options.output_name.as_deref(),
    )?;

    if let Some(report) =
        maybe_report_for_existing_destination(selector, options, &resolved, &destination)?
    {
        return Ok(report);
    }

    download_missing_file(config, selector, options, resolved, destination)
}

pub fn print_text(report: &DownloadReport) {
    match report.outcome.status {
        DownloadStatus::Downloaded => println!("downloaded: {}", report.destination),
        DownloadStatus::AlreadyPresent => {
            println!("already present and verified: {}", report.destination)
        }
    }
    println!("document_id: {}", report.document.document_id);
    println!("aa_id: {}", report.document.aa_id);
    if let Some(api_url_used) = &report.outcome.api_url_used {
        println!("api_url: {api_url_used}");
    }
}

pub fn resolve_mirrors(
    config: &ResolvedConfig,
    api_url: Option<&str>,
    wikipedia_raw_url: Option<&str>,
) -> Result<MirrorReport> {
    let client = http_client()?;
    let mirrors = resolve_fast_download_api_urls(&client, config, api_url, wikipedia_raw_url)?;

    Ok(MirrorReport {
        report_version: REPORT_VERSION,
        kind: "source_aa_mirrors_report",
        mode: mirrors.mode,
        wikipedia_raw_url: mirrors.wikipedia_raw_url,
        base_urls: mirrors.base_urls,
        api_urls: mirrors.api_urls,
    })
}

pub fn print_mirrors_text(report: &MirrorReport) {
    println!("mode: {}", mirror_mode_name(report.mode));
    if let Some(wikipedia_raw_url) = &report.wikipedia_raw_url {
        println!("wikipedia_raw_url: {wikipedia_raw_url}");
    }
    for base_url in &report.base_urls {
        println!("base_url: {base_url}");
    }
    for api_url in &report.api_urls {
        println!("api_url: {api_url}");
    }
}

pub fn subset_from_language_filters(values: &[String]) -> Result<Option<AaSubsetSpec>> {
    if values.is_empty() {
        return Ok(None);
    }

    let mut languages = values
        .iter()
        .flat_map(|value| value.split(','))
        .map(normalize_language_filter)
        .collect::<Result<Vec<_>>>()?;
    languages.sort();
    languages.dedup();

    Ok(Some(AaSubsetSpec {
        languages_any: languages,
        include_unknown_language: false,
    }))
}

fn normalize_language_filter(value: &str) -> Result<String> {
    let normalized = value.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        bail!("--language must not be empty");
    }
    if !normalized
        .chars()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
    {
        bail!(
            "invalid --language value {:?}; expected only ascii letters, digits, or '-'",
            value
        );
    }
    Ok(normalized)
}

fn build_sharded_corpus(
    corpus_path: &Path,
    input: &Path,
    refresh_id: &str,
    refreshed_at: &str,
    options: &RefreshOptions,
) -> Result<CorpusStats> {
    let shards = crate::extract::discover_input_shards(input, options.max_shards)?;
    if shards.is_empty() {
        bail!("no input shards found under {}", input.display());
    }

    let payload_codec = build_payload_codec(corpus_path, &shards, options.subset.as_ref())?;

    fs::create_dir_all(crate::workspace::source_corpus_shards_dir(corpus_path))
        .with_context(|| format!("failed to create {}", corpus_path.display()))?;

    let jobs = options.jobs.unwrap_or_else(default_job_count);
    let progress = Arc::new(RefreshProgress::new(shards.len()));
    let reporter = RefreshProgressReporter::spawn(progress.clone());
    let record_budget = options.max_records.map(|_| Arc::new(AtomicUsize::new(0)));

    eprintln!(
        "aa refresh: discovered {} shard(s); using {} job(s)",
        shards.len(),
        jobs,
    );

    let shard_tasks: Vec<_> = shards
        .into_iter()
        .enumerate()
        .map(|(shard_index, shard_path)| ShardTask {
            shard_id: shard_id_from_path(&shard_path).unwrap_or(shard_index),
            shard_index,
            total_shards: progress.total_shards,
            shard_path,
        })
        .collect();
    let shard_config = Arc::new(ShardProducerConfig {
        max_records: options.max_records,
        record_budget,
        subset: options.subset.clone(),
        payload_codec,
    });

    let result = (|| -> Result<CorpusStats> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(jobs)
            .build()
            .context("failed to build AA refresh worker pool")?;

        let mut summaries = pool.install(|| {
            shard_tasks
                .par_iter()
                .map(|task| {
                    refresh_shard_to_sqlite(
                        corpus_path,
                        task,
                        input,
                        refresh_id,
                        refreshed_at,
                        &shard_config,
                        &progress,
                    )
                })
                .collect::<Result<Vec<_>>>()
        })?;

        summaries.sort_by_key(|summary| summary.shard_id);
        let manifest = build_corpus_manifest(
            input,
            refresh_id,
            refreshed_at,
            options.subset.clone(),
            shard_config.payload_codec.manifest().clone(),
            &summaries,
        );
        crate::store::write_manifest(corpus_path, &manifest)?;
        build_router(corpus_path, &manifest)?;
        Ok(manifest.stats)
    })();

    progress.finish();
    reporter.join();
    result
}

fn refresh_shard_to_sqlite(
    corpus_path: &Path,
    task: &ShardTask,
    input: &Path,
    refresh_id: &str,
    refreshed_at: &str,
    config: &ShardProducerConfig,
    progress: &RefreshProgress,
) -> Result<ShardRefreshSummary> {
    progress.mark_shard_started();
    let shard_started_at = Instant::now();
    let shard_name = task
        .shard_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("(unknown)")
        .to_string();
    eprintln!(
        "aa refresh shard start: {}/{} shard_id={} {}",
        task.shard_index + 1,
        task.total_shards,
        task.shard_id,
        shard_name,
    );

    let shard_db_path = crate::workspace::source_corpus_shard_db_path(corpus_path, task.shard_id);
    let mut writer = ShardCorpusWriter::create(
        &shard_db_path,
        ShardCorpusMeta {
            source: SOURCE.to_string(),
            refresh_id: refresh_id.to_string(),
            refreshed_at: refreshed_at.to_string(),
            input_path: input.display().to_string(),
            input_shard_name: shard_name.clone(),
            shard_id: task.shard_id,
        },
    )?;

    let mut batch = Vec::with_capacity(PREPARED_BATCH_SIZE);
    let mut payload_encoder = PayloadEncoder::new(&config.payload_codec)?;
    let mut parsed_document_count = 0usize;
    let mut filtered_out_document_count = 0usize;

    crate::extract::stream_records(&task.shard_path, |record| {
        let continue_after_record = if let Some(limit) = config.max_records {
            let Some(continue_after_record) = reserve_document_slot(
                config
                    .record_budget
                    .as_deref()
                    .context("missing shared record budget")?,
                limit,
            ) else {
                return Ok(false);
            };
            continue_after_record
        } else {
            true
        };

        parsed_document_count += 1;
        progress.mark_document_parsed();

        let document = NormalizedDocument::from_aa_record(record);
        if let Some(subset) = config.subset.as_ref()
            && !subset.matches(&document)
        {
            filtered_out_document_count += 1;
            progress.mark_document_filtered_out();
            return Ok(continue_after_record);
        }

        batch.push(prepare_document_with_encoder(
            document,
            &mut payload_encoder,
        )?);
        if batch.len() >= PREPARED_BATCH_SIZE {
            flush_prepared_batch(&mut writer, &mut batch, progress)?;
        }

        Ok(continue_after_record)
    })?;

    if !batch.is_empty() {
        flush_prepared_batch(&mut writer, &mut batch, progress)?;
    }

    let summary = writer.finish(parsed_document_count, filtered_out_document_count)?;
    progress.mark_shard_complete();
    eprintln!(
        "aa refresh shard done: {}/{} shard_id={} {} parsed={} retained={} filtered={} ids={} elapsed={}",
        task.shard_index + 1,
        task.total_shards,
        task.shard_id,
        shard_name,
        summary.parsed_document_count,
        summary.document_count,
        summary.filtered_out_document_count,
        summary.identifier_count,
        format_elapsed(shard_started_at.elapsed()),
    );

    Ok(ShardRefreshSummary {
        shard_id: summary.shard_id,
        input_shard_name: summary.input_shard_name,
        parsed_document_count: summary.parsed_document_count,
        document_count: summary.document_count,
        filtered_out_document_count: summary.filtered_out_document_count,
        identifier_count: summary.identifier_count,
    })
}

fn flush_prepared_batch(
    writer: &mut ShardCorpusWriter,
    batch: &mut Vec<crate::store::PreparedDocument>,
    progress: &RefreshProgress,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }

    let identifier_count = batch
        .iter()
        .map(crate::store::PreparedDocument::identifier_count)
        .sum::<usize>();
    writer.insert_batch(batch)?;
    progress.mark_documents_retained(batch.len(), identifier_count);
    batch.clear();
    Ok(())
}

fn build_payload_codec(
    corpus_path: &Path,
    shards: &[PathBuf],
    subset: Option<&AaSubsetSpec>,
) -> Result<PayloadCodec> {
    let started_at = Instant::now();
    let mut samples = Vec::with_capacity(PAYLOAD_DICTIONARY_TRAIN_MAX_DOCUMENTS);
    let mut raw_cbor_bytes = 0u64;
    let mut scanned = 0usize;
    let mut matched = 0usize;

    'shards: for shard in shards {
        crate::extract::stream_records(shard, |record| {
            scanned += 1;
            let document = NormalizedDocument::from_aa_record(record);
            if subset.is_some_and(|subset| !subset.matches(&document)) {
                return Ok(true);
            }
            matched += 1;

            let cbor = crate::store::encode_document_cbor(&document)?;
            if raw_cbor_bytes + cbor.len() as u64 > PAYLOAD_DICTIONARY_TRAIN_MAX_RAW_CBOR_BYTES
                && !samples.is_empty()
            {
                return Ok(false);
            }
            raw_cbor_bytes += cbor.len() as u64;
            samples.push(cbor);

            Ok(samples.len() < PAYLOAD_DICTIONARY_TRAIN_MAX_DOCUMENTS
                && raw_cbor_bytes < PAYLOAD_DICTIONARY_TRAIN_MAX_RAW_CBOR_BYTES)
        })?;

        if samples.len() >= PAYLOAD_DICTIONARY_TRAIN_MAX_DOCUMENTS
            || raw_cbor_bytes >= PAYLOAD_DICTIONARY_TRAIN_MAX_RAW_CBOR_BYTES
        {
            break 'shards;
        }
    }

    if samples.len() < 8 {
        eprintln!(
            "aa refresh payload dictionary: only {} training sample(s); using plain zstd",
            samples.len()
        );
        return PayloadCodec::plain_zstd(crate::store::DEFAULT_PAYLOAD_ZSTD_LEVEL);
    }

    eprintln!(
        "aa refresh payload dictionary: training samples={} raw_cbor={} scanned={} matched={}",
        samples.len(),
        crate::fsutil::human_size(raw_cbor_bytes),
        scanned,
        matched,
    );

    match zstd::dict::from_samples(&samples, PAYLOAD_DICTIONARY_SIZE_BYTES) {
        Ok(dictionary) => {
            fs::create_dir_all(corpus_path)
                .with_context(|| format!("failed to create {}", corpus_path.display()))?;
            let dictionary_path = corpus_path.join(PAYLOAD_DICTIONARY_PATH);
            fs::write(&dictionary_path, &dictionary)
                .with_context(|| format!("failed to write {}", dictionary_path.display()))?;
            eprintln!(
                "aa refresh payload dictionary: wrote {} ({} from {} raw CBOR sample bytes) in {}",
                dictionary_path.display(),
                crate::fsutil::human_size(dictionary.len() as u64),
                crate::fsutil::human_size(raw_cbor_bytes),
                format_elapsed(started_at.elapsed()),
            );
            PayloadCodec::zstd_dictionary(
                crate::store::DEFAULT_PAYLOAD_ZSTD_LEVEL,
                PAYLOAD_DICTIONARY_PATH,
                dictionary,
                samples.len(),
                raw_cbor_bytes,
            )
        }
        Err(error) => {
            eprintln!("aa refresh payload dictionary: training failed ({error}); using plain zstd");
            PayloadCodec::plain_zstd(crate::store::DEFAULT_PAYLOAD_ZSTD_LEVEL)
        }
    }
}

fn build_corpus_manifest(
    input: &Path,
    refresh_id: &str,
    refreshed_at: &str,
    subset: Option<AaSubsetSpec>,
    payload_codec: PayloadCodecManifest,
    summaries: &[ShardRefreshSummary],
) -> AaCorpusManifest {
    let mut stats = CorpusStats::default();
    let mut shards = Vec::with_capacity(summaries.len());

    for summary in summaries {
        stats.merge(&CorpusStats {
            shard_count: 1,
            parsed_document_count: summary.parsed_document_count,
            document_count: summary.document_count,
            filtered_out_document_count: summary.filtered_out_document_count,
            identifier_count: summary.identifier_count,
        });
        shards.push(ShardManifestEntry {
            shard_id: summary.shard_id,
            input_shard_name: summary.input_shard_name.clone(),
            db_path: format!("shards/{:05}.sqlite", summary.shard_id),
            parsed_document_count: summary.parsed_document_count,
            document_count: summary.document_count,
            filtered_out_document_count: summary.filtered_out_document_count,
            identifier_count: summary.identifier_count,
        });
    }

    AaCorpusManifest {
        kind: "aa_corpus_manifest".to_string(),
        layout: crate::store::AA_CORPUS_LAYOUT.to_string(),
        schema_version: crate::store::AA_CORPUS_SCHEMA_VERSION,
        source: SOURCE.to_string(),
        refresh_id: refresh_id.to_string(),
        refreshed_at: refreshed_at.to_string(),
        input_path: input.display().to_string(),
        subset,
        payload_codec,
        router_path: "router.sqlite".to_string(),
        stats,
        shards,
    }
}

fn shard_id_from_path(path: &Path) -> Option<usize> {
    path.file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix("aarecords__"))
        .and_then(|name| name.strip_suffix(".json.gz"))
        .and_then(|value| value.parse::<usize>().ok())
}

fn build_index_from_corpus(
    corpus_path: &Path,
    index_dir: &Path,
    writer_threads: Option<usize>,
    writer_memory_mb: usize,
) -> Result<usize> {
    if let Some(parent) = index_dir.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    fs::create_dir_all(index_dir)
        .with_context(|| format!("failed to create {}", index_dir.display()))?;

    eprintln!(
        "aa reindex: building Tantivy index at {}",
        index_dir.display()
    );

    let started_at = Instant::now();
    let mut last_count = 0usize;
    let mut last_tick = started_at;
    let mut builder = crate::index::DocumentLexicalIndexBuilder::create(
        index_dir,
        crate::index::BuildDocumentLexicalIndexOptions {
            jobs: None,
            writer_threads,
            writer_memory_bytes: writer_memory_mb * 1024 * 1024,
        },
    )?;

    let mut count = 0usize;
    crate::store::stream_documents(corpus_path, |document| {
        builder.add_document(&document)?;
        count += 1;
        if count % INDEX_PROGRESS_BATCH_SIZE == 0 {
            let now = Instant::now();
            let recent_rate =
                (count - last_count) as f64 / now.duration_since(last_tick).as_secs_f64().max(1e-9);
            eprintln!(
                "aa reindex progress: documents={} avg_rate={:.0} docs/s recent_rate={:.0} docs/s elapsed={}",
                count,
                count as f64 / started_at.elapsed().as_secs_f64().max(1e-9),
                recent_rate,
                format_elapsed(started_at.elapsed()),
            );
            last_count = count;
            last_tick = now;
        }
        Ok(())
    })?;

    let indexed = builder.finish()?;
    eprintln!(
        "aa reindex: indexed {} document(s) in {}",
        indexed,
        format_elapsed(started_at.elapsed())
    );
    Ok(indexed)
}

fn resolve_document(corpus_path: &Path, selector: &DownloadSelector) -> Result<ResolvedDocument> {
    let document = match selector {
        DownloadSelector::DocumentId(document_id) => {
            crate::store::read_document(corpus_path, document_id)?
        }
        DownloadSelector::AaId(aa_id) => {
            crate::store::read_document(corpus_path, &format!("{SOURCE}:{aa_id}"))?
        }
        DownloadSelector::Md5(value) => unique_exact_document(
            crate::store::read_documents_by_identifier(corpus_path, &["md5"], value)?,
            value,
        )?,
        DownloadSelector::Isbn(value) => unique_exact_document(
            crate::store::read_documents_by_identifier(corpus_path, &["isbn10", "isbn13"], value)?,
            value,
        )?,
        DownloadSelector::Doi(value) => unique_exact_document(
            crate::store::read_documents_by_identifier(corpus_path, &["doi"], value)?,
            value,
        )?,
    }
    .context("document not found")?;

    let md5 = document
        .identifiers
        .iter()
        .find(|identifier| identifier.kind == "md5")
        .map(|identifier| identifier.normalized_value.clone())
        .context("document has no md5; Anna fast-download API requires md5")?;

    Ok(ResolvedDocument { document, md5 })
}

fn unique_exact_document(
    documents: Vec<NormalizedDocument>,
    value: &str,
) -> Result<Option<NormalizedDocument>> {
    match documents.as_slice() {
        [] => Ok(None),
        [document] => Ok(Some(document.clone())),
        _ => {
            let candidates = documents
                .iter()
                .map(|document| {
                    let title = document
                        .bibliographic
                        .title
                        .as_deref()
                        .unwrap_or("(untitled)");
                    format!("- {} [{}]", document.document_id, title)
                })
                .collect::<Vec<_>>()
                .join("\n");
            bail!(
                "exact Anna download selector matched multiple documents for {value}; use a document id instead:\n{candidates}"
            )
        }
    }
}

fn maybe_report_for_existing_destination(
    selector: &DownloadSelector,
    options: &DownloadOptions,
    resolved: &ResolvedDocument,
    destination: &Path,
) -> Result<Option<DownloadReport>> {
    if !destination.exists() {
        return Ok(None);
    }

    if file_matches_md5(destination, &resolved.md5)? {
        return Ok(Some(report(
            selector,
            options,
            resolved,
            destination,
            DownloadOutcome {
                status: DownloadStatus::AlreadyPresent,
                network_used: false,
                resumed_partial: false,
                restarted_partial: false,
                md5_checked: true,
                md5_ok: Some(true),
                api_url_used: None,
            },
        )));
    }

    if !options.replace_existing {
        bail!(
            "destination already exists but md5 does not match expected document: {} (pass --replace-existing to overwrite)",
            destination.display()
        );
    }

    Ok(None)
}

fn download_missing_file(
    config: &ResolvedConfig,
    selector: &DownloadSelector,
    options: &DownloadOptions,
    resolved: ResolvedDocument,
    destination: PathBuf,
) -> Result<DownloadReport> {
    let client = http_client()?;
    let secret_key = config.secret_key()?;
    let mirrors = resolve_fast_download_api_urls(
        &client,
        config,
        options.api_url.as_deref(),
        options.wikipedia_raw_url.as_deref(),
    )?;
    let resolution = request_fast_download_url(
        &client,
        &mirrors.api_urls,
        &resolved.md5,
        &secret_key,
        options.path_index,
        options.domain_index,
    )?;

    let transfer = download_to_path(
        &client,
        &resolution.download_url,
        &destination,
        options.replace_existing,
        options.verify_md5.then_some(resolved.md5.as_str()),
    )?;

    Ok(report(
        selector,
        options,
        &resolved,
        &destination,
        DownloadOutcome {
            status: DownloadStatus::Downloaded,
            network_used: true,
            resumed_partial: transfer.resumed_partial,
            restarted_partial: transfer.restarted_partial,
            md5_checked: options.verify_md5,
            md5_ok: options.verify_md5.then_some(true),
            api_url_used: Some(resolution.api_url_used),
        },
    ))
}

fn destination_path(
    output_dir: &Path,
    document: &NormalizedDocument,
    md5: &str,
    filename_mode: FilenameMode,
    output_name: Option<&str>,
) -> Result<PathBuf> {
    let file_name = if let Some(output_name) = output_name {
        sanitize_file_name(output_name)
    } else {
        file_name_for_document(document, md5, filename_mode)
    };

    if file_name.trim().is_empty() {
        bail!("resolved destination file name is empty")
    }

    Ok(output_dir.join(file_name))
}

fn file_name_for_document(document: &NormalizedDocument, md5: &str, mode: FilenameMode) -> String {
    let extension = document
        .format
        .extension
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("bin");

    match mode {
        FilenameMode::Original => document
            .format
            .original_filename
            .as_deref()
            .map(sanitize_file_name)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| format!("{}.{}", document.source.record_id, extension)),
        FilenameMode::AaId => format!("{}.{}", document.source.record_id, extension),
        FilenameMode::Md5 => format!("{}.{}", md5, extension),
        FilenameMode::Flat => {
            let stem = document
                .bibliographic
                .title
                .as_deref()
                .map(sanitize_file_name)
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| sanitize_file_name(&document.source.record_id));
            format!("{}.{}", stem, extension)
        }
    }
}

fn sanitize_file_name(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        let safe = match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            _ if ch.is_control() => '_',
            _ => ch,
        };
        out.push(safe);
    }

    while out.contains("__") {
        out = out.replace("__", "_");
    }

    out.trim_matches(|ch| ch == ' ' || ch == '.').to_string()
}

fn report(
    selector: &DownloadSelector,
    options: &DownloadOptions,
    resolved: &ResolvedDocument,
    destination: &Path,
    outcome: DownloadOutcome,
) -> DownloadReport {
    DownloadReport {
        report_version: REPORT_VERSION,
        kind: "source_download_report",
        request: DownloadRequest {
            selector: selector.into(),
            output_dir: options.output_dir.display().to_string(),
            output_name: options.output_name.clone(),
            filename_mode: options.filename_mode,
            replace_existing: options.replace_existing,
            verify_md5: options.verify_md5,
            path_index: options.path_index,
            domain_index: options.domain_index,
        },
        document: DownloadDocument {
            document_id: resolved.document.document_id.clone(),
            aa_id: resolved.document.source.record_id.clone(),
            md5: resolved.md5.clone(),
            title: resolved.document.bibliographic.title.clone(),
            authors: resolved.document.bibliographic.authors_display.clone(),
            extension: resolved.document.format.extension.clone(),
            original_filename: resolved.document.format.original_filename.clone(),
        },
        destination: destination.display().to_string(),
        outcome,
    }
}

fn mirror_mode_name(mode: MirrorResolutionMode) -> &'static str {
    match mode {
        MirrorResolutionMode::ExplicitApiUrl => "explicit_api_url",
        MirrorResolutionMode::ConfigApiUrl => "config_api_url",
        MirrorResolutionMode::Wikipedia => "wikipedia",
    }
}

impl From<&DownloadSelector> for DownloadSelectorReport {
    fn from(selector: &DownloadSelector) -> Self {
        match selector {
            DownloadSelector::DocumentId(value) => Self {
                mode: DownloadSelectorMode::DocumentId,
                value: value.clone(),
            },
            DownloadSelector::AaId(value) => Self {
                mode: DownloadSelectorMode::AaId,
                value: value.clone(),
            },
            DownloadSelector::Md5(value) => Self {
                mode: DownloadSelectorMode::Md5,
                value: value.clone(),
            },
            DownloadSelector::Isbn(value) => Self {
                mode: DownloadSelectorMode::Isbn,
                value: value.clone(),
            },
            DownloadSelector::Doi(value) => Self {
                mode: DownloadSelectorMode::Doi,
                value: value.clone(),
            },
        }
    }
}

fn resolve_fast_download_api_urls(
    client: &Client,
    config: &ResolvedConfig,
    api_url_override: Option<&str>,
    wikipedia_raw_url_override: Option<&str>,
) -> Result<ResolvedMirrorSet> {
    if let Some(api_url) = api_url_override {
        let api_url = api_url.trim();
        if api_url.is_empty() {
            bail!("--api-url must not be empty");
        }

        return Ok(ResolvedMirrorSet {
            mode: MirrorResolutionMode::ExplicitApiUrl,
            wikipedia_raw_url: None,
            base_urls: Vec::new(),
            api_urls: vec![api_url.to_string()],
        });
    }

    if let Some(api_url) = configured_api_override(config) {
        return Ok(ResolvedMirrorSet {
            mode: MirrorResolutionMode::ConfigApiUrl,
            wikipedia_raw_url: None,
            base_urls: Vec::new(),
            api_urls: vec![api_url],
        });
    }

    let wikipedia_raw_url = wikipedia_raw_url_override
        .unwrap_or(DEFAULT_WIKIPEDIA_RAW_URL)
        .trim()
        .to_string();
    if wikipedia_raw_url.is_empty() {
        bail!("--wikipedia-raw-url must not be empty");
    }

    let base_urls = anna_base_urls_from_wikipedia(client, &wikipedia_raw_url)?;
    let api_urls = base_urls
        .iter()
        .map(|base_url| {
            format!(
                "{}/dyn/api/fast_download.json",
                base_url.trim_end_matches('/')
            )
        })
        .collect();

    Ok(ResolvedMirrorSet {
        mode: MirrorResolutionMode::Wikipedia,
        wikipedia_raw_url: Some(wikipedia_raw_url),
        base_urls,
        api_urls,
    })
}

fn configured_api_override(config: &ResolvedConfig) -> Option<String> {
    let value = config.fast_download_api_url();
    if value.trim().is_empty() || value == DEFAULT_FAST_DOWNLOAD_API_URL {
        None
    } else {
        Some(value.to_string())
    }
}

fn anna_base_urls_from_wikipedia(client: &Client, wikipedia_raw_url: &str) -> Result<Vec<String>> {
    let response = client
        .get(wikipedia_raw_url)
        .send()
        .context("failed to fetch Anna's Archive Wikipedia page")?;
    let status = response.status();
    if !status.is_success() {
        bail!(
            "failed to fetch Anna's Archive Wikipedia page: status {}",
            status
        );
    }

    let body = response
        .text()
        .context("failed to read Anna's Archive Wikipedia page")?;
    parse_anna_base_urls_from_wikitext(&body)
}

fn parse_anna_base_urls_from_wikitext(wikitext: &str) -> Result<Vec<String>> {
    let mut in_url_field = false;
    let mut urls = Vec::new();

    for line in wikitext.lines() {
        let trimmed = line.trim();

        if !in_url_field {
            if trimmed.starts_with("| url") {
                in_url_field = true;
                push_unique_urls(&mut urls, extract_template_urls(trimmed));
            }
            continue;
        }

        if trimmed.starts_with('|') && !trimmed.starts_with("| url") {
            break;
        }

        push_unique_urls(&mut urls, extract_template_urls(trimmed));
    }

    if urls.is_empty() {
        bail!("could not find any Anna mirror URLs on Wikipedia")
    }

    Ok(urls)
}

fn extract_template_urls(line: &str) -> Vec<String> {
    let mut urls = Vec::new();
    let mut rest = line;

    while let Some(start) = rest.find("{{URL") {
        rest = &rest[start + "{{URL".len()..];
        let Some(pipe) = rest.find('|') else {
            break;
        };
        rest = &rest[pipe + 1..];
        let Some(end) = rest.find("}}") else {
            break;
        };

        let url = rest[..end].trim();
        if url.starts_with("https://") || url.starts_with("http://") {
            urls.push(url.trim_end_matches('/').to_string());
        }
        rest = &rest[end + 2..];
    }

    urls
}

fn push_unique_urls(target: &mut Vec<String>, urls: Vec<String>) {
    for url in urls {
        if !target.contains(&url) {
            target.push(url);
        }
    }
}

fn request_fast_download_url(
    client: &Client,
    api_urls: &[String],
    md5: &str,
    secret_key: &str,
    path_index: Option<u32>,
    domain_index: Option<u32>,
) -> Result<FastDownloadResolution> {
    if api_urls.is_empty() {
        bail!("no Anna fast-download API URLs available");
    }

    let mut errors = Vec::new();

    for api_url in api_urls {
        match request_fast_download_url_once(
            client,
            api_url,
            md5,
            secret_key,
            path_index,
            domain_index,
        ) {
            Ok(download_url) => {
                return Ok(FastDownloadResolution {
                    api_url_used: api_url.clone(),
                    download_url,
                });
            }
            Err(error) => errors.push(format!("- {api_url}: {error:#}")),
        }
    }

    bail!(
        "all Anna fast-download API URLs failed for md5 {md5}:\n{}",
        errors.join("\n")
    )
}

fn request_fast_download_url_once(
    client: &Client,
    api_url: &str,
    md5: &str,
    secret_key: &str,
    path_index: Option<u32>,
    domain_index: Option<u32>,
) -> Result<String> {
    let mut request = client
        .get(api_url)
        .query(&[("md5", md5), ("key", secret_key)]);

    if let Some(path_index) = path_index {
        request = request.query(&[("path_index", path_index)]);
    }
    if let Some(domain_index) = domain_index {
        request = request.query(&[("domain_index", domain_index)]);
    }

    let response = request
        .send()
        .with_context(|| format!("failed to call Anna fast-download API at {api_url}"))?;
    let status = response.status();
    if !status.is_success() {
        bail!("status {status}");
    }

    let payload: FastDownloadApiResponse = response.json().with_context(|| {
        format!("failed to parse Anna fast-download API response from {api_url}")
    })?;

    if let Some(error) = payload.error.filter(|value| !value.trim().is_empty()) {
        bail!("Anna fast-download API returned error: {error}");
    }

    payload
        .download_url
        .filter(|value| !value.trim().is_empty())
        .context("Anna fast-download API returned no download URL")
}

fn http_client() -> Result<Client> {
    Client::builder()
        .user_agent(HTTP_USER_AGENT)
        .build()
        .context("failed to build HTTP client")
}

fn download_to_path(
    client: &Client,
    url: &str,
    destination: &Path,
    replace_existing: bool,
    expected_md5: Option<&str>,
) -> Result<DownloadTransferResult> {
    if destination.exists() && !replace_existing {
        bail!("destination already exists: {}", destination.display());
    }

    let part_path = part_path_for(destination);
    let mut resumed_partial = false;
    let mut restarted_partial = false;
    let mut start_offset = part_size(&part_path)?;

    let mut request = client.get(url);
    if start_offset > 0 {
        request = request.header(RANGE, format!("bytes={start_offset}-"));
    }

    let mut response = request
        .send()
        .with_context(|| format!("failed to download {url}"))?;

    if start_offset > 0 {
        if response.status() == StatusCode::PARTIAL_CONTENT {
            resumed_partial = true;
            if !response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with(&format!("bytes {start_offset}-")))
            {
                bail!("server returned an unexpected content-range for resumed download");
            }
        } else {
            fs::remove_file(&part_path)
                .with_context(|| format!("failed to remove {}", part_path.display()))?;
            restarted_partial = true;
            start_offset = 0;
            response = client
                .get(url)
                .send()
                .with_context(|| format!("failed to restart download {url}"))?;
        }
    }

    if response.status() != StatusCode::OK && response.status() != StatusCode::PARTIAL_CONTENT {
        bail!("download server returned status {}", response.status());
    }

    let mut file = if start_offset > 0 {
        fs::OpenOptions::new()
            .append(true)
            .open(&part_path)
            .with_context(|| format!("failed to open {}", part_path.display()))?
    } else {
        File::create(&part_path)
            .with_context(|| format!("failed to create {}", part_path.display()))?
    };

    response
        .copy_to(&mut file)
        .with_context(|| format!("failed to write {}", part_path.display()))?;
    drop(file);

    if let Some(expected_md5) = expected_md5
        && let Err(error) = verify_file_md5(&part_path, expected_md5)
    {
        return match fs::remove_file(&part_path) {
            Ok(()) => Err(error).context(
                "download verification failed; removed partial download and left the destination unchanged",
            ),
            Err(cleanup_error) => Err(error).context(format!(
                "download verification failed; destination is unchanged, but failed to remove {}: {}",
                part_path.display(),
                cleanup_error,
            )),
        };
    }

    fs::rename(&part_path, destination).with_context(|| {
        format!(
            "failed to publish {} -> {}",
            part_path.display(),
            destination.display()
        )
    })?;

    Ok(DownloadTransferResult {
        resumed_partial,
        restarted_partial,
    })
}

fn part_path_for(destination: &Path) -> PathBuf {
    let mut file_name = destination
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_else(|| "download".into());
    file_name.push(".part");
    destination.with_file_name(file_name)
}

fn part_size(path: &Path) -> Result<u64> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error).with_context(|| format!("failed to inspect {}", path.display())),
    }
}

fn file_matches_md5(path: &Path, expected_md5: &str) -> Result<bool> {
    Ok(compute_md5(path)? == expected_md5)
}

fn verify_file_md5(path: &Path, expected_md5: &str) -> Result<()> {
    let actual = compute_md5(path)?;
    if actual == expected_md5 {
        Ok(())
    } else {
        bail!("downloaded file md5 mismatch: expected {expected_md5}, got {actual}")
    }
}

fn compute_md5(path: &Path) -> Result<String> {
    let mut file =
        File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut context = md5::Context::new();
    let mut buffer = [0u8; 8192];

    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("failed to read {}", path.display()))?;
        if read == 0 {
            break;
        }
        context.consume(&buffer[..read]);
    }

    Ok(format!("{:x}", context.compute()))
}

fn default_job_count() -> usize {
    thread::available_parallelism()
        .map(|count| count.get())
        .map(|count| count.min(DEFAULT_REFRESH_JOB_CAP))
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

impl RefreshProgress {
    fn new(total_shards: usize) -> Self {
        Self {
            started_at: Instant::now(),
            total_shards,
            active_shards: AtomicUsize::new(0),
            completed_shards: AtomicUsize::new(0),
            parsed_documents: AtomicUsize::new(0),
            retained_documents: AtomicUsize::new(0),
            filtered_out_documents: AtomicUsize::new(0),
            retained_identifiers: AtomicUsize::new(0),
            last_shard_completed_at: Mutex::new(None),
            finished: AtomicBool::new(false),
        }
    }

    fn mark_shard_started(&self) {
        self.active_shards.fetch_add(1, Ordering::Relaxed);
    }

    fn mark_document_parsed(&self) {
        self.parsed_documents.fetch_add(1, Ordering::Relaxed);
    }

    fn mark_document_filtered_out(&self) {
        self.filtered_out_documents.fetch_add(1, Ordering::Relaxed);
    }

    fn mark_documents_retained(&self, documents: usize, identifiers: usize) {
        self.retained_documents
            .fetch_add(documents, Ordering::Relaxed);
        self.retained_identifiers
            .fetch_add(identifiers, Ordering::Relaxed);
    }

    fn mark_shard_complete(&self) {
        self.active_shards.fetch_sub(1, Ordering::Relaxed);
        self.completed_shards.fetch_add(1, Ordering::Relaxed);
        *self.last_shard_completed_at.lock().unwrap() = Some(Instant::now());
    }

    fn finish(&self) {
        self.finished.store(true, Ordering::Relaxed);
    }
}

impl RefreshProgressReporter {
    fn spawn(progress: Arc<RefreshProgress>) -> Self {
        let handle = thread::spawn(move || {
            let mut last_tick = progress.started_at;
            let mut last_parsed = 0usize;
            let mut last_retained = 0usize;

            loop {
                if progress.finished.load(Ordering::Relaxed) {
                    break;
                }

                thread::park_timeout(REFRESH_PROGRESS_INTERVAL);
                if progress.finished.load(Ordering::Relaxed) {
                    break;
                }

                let parsed_documents = progress.parsed_documents.load(Ordering::Relaxed);
                let retained_documents = progress.retained_documents.load(Ordering::Relaxed);
                let filtered_out_documents =
                    progress.filtered_out_documents.load(Ordering::Relaxed);
                let retained_identifiers = progress.retained_identifiers.load(Ordering::Relaxed);
                let active_shards = progress.active_shards.load(Ordering::Relaxed);
                let completed_shards = progress.completed_shards.load(Ordering::Relaxed);
                let now = Instant::now();
                let since_last_shard_complete = progress
                    .last_shard_completed_at
                    .lock()
                    .unwrap()
                    .map(|instant| format_elapsed(now.duration_since(instant)))
                    .unwrap_or_else(|| "never".to_string());
                let elapsed = now.duration_since(progress.started_at);
                let delta = now.duration_since(last_tick).as_secs_f64().max(1e-9);
                let parsed_recent_rate = (parsed_documents - last_parsed) as f64 / delta;
                let retained_recent_rate = (retained_documents - last_retained) as f64 / delta;

                eprintln!(
                    "aa refresh progress: shards={}/{} active_shards={} parsed_docs={} retained_docs={} filtered_docs={} retained_ids={} avg_parse_rate={:.0} docs/s avg_retained_rate={:.0} docs/s recent_parse_rate={:.0} docs/s recent_retained_rate={:.0} docs/s since_last_shard_complete={} elapsed={}",
                    completed_shards,
                    progress.total_shards,
                    active_shards,
                    parsed_documents,
                    retained_documents,
                    filtered_out_documents,
                    retained_identifiers,
                    parsed_documents as f64 / elapsed.as_secs_f64().max(1e-9),
                    retained_documents as f64 / elapsed.as_secs_f64().max(1e-9),
                    parsed_recent_rate,
                    retained_recent_rate,
                    since_last_shard_complete,
                    format_elapsed(elapsed),
                );

                last_tick = now;
                last_parsed = parsed_documents;
                last_retained = retained_documents;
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

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::thread;
    use std::time::{SystemTime, UNIX_EPOCH};

    use tiny_http::{Method, Response, Server};

    use super::{
        DownloadOptions, DownloadSelector, FilenameMode, LiveState, SOURCE, compute_md5,
        execute_download, extract_template_urls, parse_anna_base_urls_from_wikitext,
        publish_refresh_artifacts, sanitize_file_name, verify_file_md5,
    };
    use crate::config::{Resolved, ResolvedConfig, ValueSource};
    use crate::corpus::{
        BibliographicMetadata, FormatMetadata, NormalizedDocument, NormalizedIdentifier,
        RankingHints, SourceProvenance,
    };
    use crate::store::{
        AaCorpusManifest, CorpusStats, PayloadCodecManifest, ShardCorpusMeta, ShardCorpusWriter,
        ShardManifestEntry, build_router, prepare_document,
    };

    fn temp_root(name: &str) -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-aa-{name}-{nonce}"));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    fn test_config(root: &Path) -> ResolvedConfig {
        ResolvedConfig {
            config_file: root.join("config.yaml"),
            config_exists: true,
            state_path: Resolved {
                value: root.join("state"),
                source: ValueSource::ConfigFile,
            },
            corpus_store_path: Resolved {
                value: root.join("corpus"),
                source: ValueSource::ConfigFile,
            },
            index_store_path: Resolved {
                value: root.join("index"),
                source: ValueSource::ConfigFile,
            },
            download_dir: Resolved {
                value: root.join("downloads"),
                source: ValueSource::ConfigFile,
            },
            secret_key_env: Resolved {
                value: "ANNAS_ARCHIVE_SECRET_KEY".to_string(),
                source: ValueSource::ConfigFile,
            },
            fast_download_api_url: Resolved {
                value: "https://annas-archive.gl/dyn/api/fast_download.json".to_string(),
                source: ValueSource::Default,
            },
        }
    }

    fn test_live_state(refresh_id: &str, corpus_path: &Path, index_path: &Path) -> LiveState {
        LiveState {
            source: SOURCE.to_string(),
            refresh_id: refresh_id.to_string(),
            refreshed_at: "2026-07-10T00:00:00Z".to_string(),
            input_path: "/tmp/input".to_string(),
            subset: None,
            corpus_path: corpus_path.display().to_string(),
            index_path: index_path.display().to_string(),
            index_built: true,
            shard_count: 1,
            parsed_document_count: 1,
            document_count: 1,
            filtered_out_document_count: 0,
            identifier_count: 1,
        }
    }

    fn seed_document_store(root: &Path) {
        let corpus_path = crate::workspace::source_live_corpus_dir(&root.join("corpus"), SOURCE);
        let shard_path = crate::workspace::source_corpus_shard_db_path(&corpus_path, 0);
        let mut writer = ShardCorpusWriter::create(
            &shard_path,
            ShardCorpusMeta {
                source: SOURCE.to_string(),
                refresh_id: "test".to_string(),
                refreshed_at: "2026-03-21T00:00:00Z".to_string(),
                input_path: "/tmp/input".to_string(),
                input_shard_name: "aarecords__0.json.gz".to_string(),
                shard_id: 0,
            },
        )
        .unwrap();

        let document = NormalizedDocument {
            document_id: "aa:aa-nof1-1".to_string(),
            source: SourceProvenance {
                adapter: SOURCE.to_string(),
                record_id: "aa-nof1-1".to_string(),
                namespace: SOURCE.to_string(),
                primary_source: Some(SOURCE.to_string()),
                record_kind_hint: None,
            },
            identifiers: vec![
                NormalizedIdentifier {
                    kind: "md5".to_string(),
                    value: "c84811df7468e86be9e2b9e325326fd0".to_string(),
                    normalized_value: "c84811df7468e86be9e2b9e325326fd0".to_string(),
                },
                NormalizedIdentifier {
                    kind: "isbn13".to_string(),
                    value: "9789401771993".to_string(),
                    normalized_value: "9789401771993".to_string(),
                },
            ],
            bibliographic: BibliographicMetadata {
                title: Some("The Essential Guide to N-of-1 Trials in Health".to_string()),
                authors_display: Some("Johann Nikles".to_string()),
                authors: vec!["Johann Nikles".to_string()],
                publisher_or_venue: None,
                edition: None,
                subjects: vec![],
                description: None,
                year: Some(2024),
                language_codes: vec!["en".to_string()],
                document_kind_hint: Some("book".to_string()),
            },
            format: FormatMetadata {
                extension: Some("pdf".to_string()),
                content_type: Some("book".to_string()),
                filesize_bytes: None,
                original_filename: Some("nof1.pdf".to_string()),
                cover_url: None,
            },
            source_hints: None,
            ranking_hints: Some(RankingHints {
                source_rank: Some(42),
            }),
        };

        writer.insert(&prepare_document(document).unwrap()).unwrap();
        let summary = writer.finish(1, 0).unwrap();
        let manifest = AaCorpusManifest {
            kind: "aa_corpus_manifest".to_string(),
            layout: crate::store::AA_CORPUS_LAYOUT.to_string(),
            schema_version: crate::store::AA_CORPUS_SCHEMA_VERSION,
            source: SOURCE.to_string(),
            refresh_id: "test".to_string(),
            refreshed_at: "2026-03-21T00:00:00Z".to_string(),
            input_path: "/tmp/input".to_string(),
            subset: None,
            payload_codec: PayloadCodecManifest::plain_zstd(
                crate::store::DEFAULT_PAYLOAD_ZSTD_LEVEL,
            ),
            router_path: "router.sqlite".to_string(),
            stats: CorpusStats {
                shard_count: 1,
                parsed_document_count: 1,
                document_count: 1,
                filtered_out_document_count: 0,
                identifier_count: summary.identifier_count,
            },
            shards: vec![ShardManifestEntry {
                shard_id: summary.shard_id,
                input_shard_name: summary.input_shard_name,
                db_path: "shards/00000.sqlite".to_string(),
                parsed_document_count: summary.parsed_document_count,
                document_count: summary.document_count,
                filtered_out_document_count: summary.filtered_out_document_count,
                identifier_count: summary.identifier_count,
            }],
        };
        crate::store::write_manifest(&corpus_path, &manifest).unwrap();
        build_router(&corpus_path, &manifest).unwrap();
    }

    #[test]
    fn extracts_template_urls_from_line() {
        assert_eq!(
            extract_template_urls("* {{URL | https://annas-archive.gl/}}"),
            vec!["https://annas-archive.gl".to_string()]
        );
    }

    #[test]
    fn failed_publication_restores_the_previous_corpus_and_index() {
        let root = temp_root("publication-rollback");
        let state_path = root.join("state");
        let live_corpus = root.join("live-corpus");
        let staging_corpus = root.join("staging-corpus");
        let live_index = root.join("live-index");
        let staging_index = root.join("staging-index");

        for (path, marker) in [
            (&live_corpus, "old-corpus"),
            (&staging_corpus, "new-corpus"),
            (&live_index, "old-index"),
            (&staging_index, "new-index"),
        ] {
            std::fs::create_dir_all(path).unwrap();
            std::fs::write(path.join(marker), b"").unwrap();
        }

        let state_file = crate::workspace::source_state_file(&state_path, SOURCE);
        let old_state = test_live_state("old", &live_corpus, &live_index);
        crate::workspace::write_yaml_atomic(&state_file, &old_state).unwrap();

        let new_state = test_live_state("new", &live_corpus, &live_index);
        let missing_index = root.join("missing-index");
        let error = publish_refresh_artifacts(
            &state_path,
            &staging_corpus,
            &live_corpus,
            Some(&missing_index),
            &live_index,
            &new_state,
        )
        .unwrap_err();
        assert!(error.to_string().contains("failed to publish"));
        assert!(live_corpus.join("old-corpus").exists());
        assert!(staging_corpus.join("new-corpus").exists());
        assert!(live_index.join("old-index").exists());

        std::fs::create_dir(state_file.parent().unwrap().join(".state.yaml.staging")).unwrap();

        let error = publish_refresh_artifacts(
            &state_path,
            &staging_corpus,
            &live_corpus,
            Some(&staging_index),
            &live_index,
            &new_state,
        )
        .unwrap_err();
        assert!(error.to_string().contains("failed to write"));

        assert!(live_corpus.join("old-corpus").exists());
        assert!(staging_corpus.join("new-corpus").exists());
        assert!(live_index.join("old-index").exists());
        assert!(staging_index.join("new-index").exists());
        let persisted: LiveState = serde_yaml::from_str(
            &std::fs::read_to_string(crate::workspace::source_state_file(&state_path, SOURCE))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.refresh_id, "old");

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn extracts_urls_from_wikipedia_wikitext() {
        let wikitext = "{{Infobox website\n| url = {{plainlist |\n* {{URL | https://annas-archive.gl/}}\n* {{URL | https://annas-archive.pk/}}\n* {{URL | https://annas-archive.gd/}}\n}}\n| commercial = No\n}}";
        let urls = parse_anna_base_urls_from_wikitext(wikitext).unwrap();
        assert_eq!(
            urls,
            vec![
                "https://annas-archive.gl".to_string(),
                "https://annas-archive.pk".to_string(),
                "https://annas-archive.gd".to_string(),
            ]
        );
    }

    #[test]
    fn sanitizes_destination_filenames() {
        assert_eq!(sanitize_file_name("bad:/name?.pdf"), "bad_name_.pdf");
    }

    #[test]
    fn normalizes_language_subset_filters() {
        let subset = super::subset_from_language_filters(&[
            "FR".to_string(),
            "en,fr".to_string(),
            " pt-BR ".to_string(),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(subset.languages_any, vec!["en", "fr", "pt-br"]);
        assert!(!subset.include_unknown_language);
    }

    #[test]
    fn extracts_shard_id_from_standard_file_name() {
        assert_eq!(
            super::shard_id_from_path(Path::new("aarecords__42.json.gz")),
            Some(42)
        );
        assert_eq!(
            super::shard_id_from_path(Path::new("odd-name.json.gz")),
            None
        );
    }

    #[test]
    fn verifies_downloaded_md5() {
        let root = temp_root("md5");
        let path = root.join("file.bin");
        std::fs::write(&path, b"abc").unwrap();
        assert_eq!(
            compute_md5(&path).unwrap(),
            "900150983cd24fb0d6963f7d28e17f72"
        );
        verify_file_md5(&path, "900150983cd24fb0d6963f7d28e17f72").unwrap();
        let error = verify_file_md5(&path, "deadbeef").unwrap_err().to_string();
        assert!(error.contains("downloaded file md5 mismatch"));
    }

    #[test]
    fn resumes_partial_downloads() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::from_listener(listener, None).unwrap();
        let handle = thread::spawn(move || {
            let request = server.recv().unwrap();
            match request.url() {
                "/file" => {
                    if request
                        .headers()
                        .iter()
                        .any(|header| header.field.equiv("Range"))
                    {
                        request
                            .respond(
                                Response::from_data(b"world".to_vec())
                                    .with_status_code(206)
                                    .with_header(
                                        tiny_http::Header::from_bytes(
                                            b"Content-Range",
                                            b"bytes 5-9/10",
                                        )
                                        .unwrap(),
                                    ),
                            )
                            .unwrap();
                    } else {
                        request
                            .respond(
                                Response::from_data(b"helloworld".to_vec()).with_status_code(200),
                            )
                            .unwrap();
                    }
                }
                other => panic!("unexpected request path: {other}"),
            }
        });

        let root = temp_root("resume");
        let destination = root.join("book.pdf");
        let part_path = destination.with_file_name("book.pdf.part");
        std::fs::write(&part_path, b"hello").unwrap();

        let result = super::download_to_path(
            &super::http_client().unwrap(),
            &format!("http://{address}/file"),
            &destination,
            false,
            None,
        )
        .unwrap();

        assert!(result.resumed_partial);
        assert_eq!(std::fs::read(destination).unwrap(), b"helloworld");
        handle.join().unwrap();
    }

    #[test]
    fn failed_replacement_setup_preserves_existing_destination() {
        let root = temp_root("replacement-setup-failure");
        seed_document_store(&root);
        let mut config = test_config(&root);
        config.secret_key_env.value = "ARCANA_TEST_MISSING_SECRET_KEY".to_string();

        let output_dir = root.join("downloads");
        std::fs::create_dir_all(&output_dir).unwrap();
        let destination = output_dir.join("book.pdf");
        std::fs::write(&destination, b"keep-me").unwrap();

        let error = execute_download(
            &config,
            &DownloadSelector::DocumentId("aa:aa-nof1-1".to_string()),
            &DownloadOptions {
                output_dir,
                output_name: Some("book.pdf".to_string()),
                filename_mode: FilenameMode::Original,
                path_index: None,
                domain_index: None,
                replace_existing: true,
                verify_md5: true,
                api_url: Some("https://example.invalid/api".to_string()),
                wikipedia_raw_url: None,
            },
        )
        .unwrap_err();

        assert!(error.to_string().contains("ARCANA_TEST_MISSING_SECRET_KEY"));
        assert_eq!(std::fs::read(destination).unwrap(), b"keep-me");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failed_replacement_verification_preserves_existing_destination() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::from_listener(listener, None).unwrap();
        let handle = thread::spawn(move || {
            let request = server.recv().unwrap();
            request
                .respond(Response::from_data(b"bad replacement".to_vec()).with_status_code(200))
                .unwrap();
        });

        let root = temp_root("replacement-verification-failure");
        let destination = root.join("book.pdf");
        let part_path = destination.with_file_name("book.pdf.part");
        std::fs::write(&destination, b"keep-me").unwrap();

        let error = super::download_to_path(
            &super::http_client().unwrap(),
            &format!("http://{address}/file"),
            &destination,
            true,
            Some("900150983cd24fb0d6963f7d28e17f72"),
        )
        .unwrap_err();

        assert!(error.to_string().contains("download verification failed"));
        assert_eq!(std::fs::read(destination).unwrap(), b"keep-me");
        assert!(!part_path.exists());
        handle.join().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn downloads_from_live_sqlite_corpus() {
        let root = temp_root("download");
        seed_document_store(&root);
        let config = test_config(&root);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::from_listener(listener, None).unwrap();
        let handle = thread::spawn(move || {
            for _ in 0..2 {
                let request = server.recv().unwrap();
                match request.url() {
                    "/dyn/api/fast_download.json?md5=c84811df7468e86be9e2b9e325326fd0&key=test-key" =>
                    {
                        assert_eq!(request.method(), &Method::Get);
                        request
                            .respond(
                                Response::from_string(format!(
                                    "{{\"download_url\":\"http://{address}/files/book.pdf\",\"error\":null}}"
                                ))
                                .with_status_code(200),
                            )
                            .unwrap();
                    }
                    "/files/book.pdf" => {
                        assert_eq!(request.method(), &Method::Get);
                        request
                            .respond(
                                Response::from_data(b"not-the-real-book".to_vec())
                                    .with_status_code(200),
                            )
                            .unwrap();
                    }
                    other => panic!("unexpected request path: {other}"),
                }
            }
        });

        unsafe {
            std::env::set_var("ANNAS_ARCHIVE_SECRET_KEY", "test-key");
        }
        let report = execute_download(
            &config,
            &DownloadSelector::Isbn("9789401771993".to_string()),
            &DownloadOptions {
                output_dir: root.join("downloads"),
                output_name: Some("book.pdf".to_string()),
                filename_mode: FilenameMode::Original,
                path_index: None,
                domain_index: None,
                replace_existing: false,
                verify_md5: false,
                api_url: Some(format!("http://{address}/dyn/api/fast_download.json")),
                wikipedia_raw_url: None,
            },
        )
        .unwrap();
        unsafe {
            std::env::remove_var("ANNAS_ARCHIVE_SECRET_KEY");
        }

        assert_eq!(report.document.document_id, "aa:aa-nof1-1");
        assert_eq!(
            std::fs::read(root.join("downloads/book.pdf")).unwrap(),
            b"not-the-real-book"
        );
        handle.join().unwrap();
    }
}
