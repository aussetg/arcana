use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_RANGE, RANGE};
use serde::{Deserialize, Serialize};

use crate::config::ResolvedConfig;
use crate::corpus::NormalizedDocument;
use crate::model::SearchResult;
use crate::output::report::REPORT_VERSION;
use crate::query::SearchFilters;

const DEFAULT_FAST_DOWNLOAD_API_URL: &str = "https://annas-archive.gl/dyn/api/fast_download.json";
const DEFAULT_WIKIPEDIA_RAW_URL: &str =
    "https://en.wikipedia.org/w/index.php?title=Anna%27s_Archive&action=raw";
const HTTP_USER_AGENT: &str = concat!(
    "arcana/",
    env!("CARGO_PKG_VERSION"),
    " (personal local-first retrieval CLI)"
);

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

#[derive(Debug, Clone, Default)]
pub struct LookupOptions {
    pub index_generation: Option<String>,
    pub corpus_generation: Option<String>,
    pub corpus: Option<String>,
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

#[derive(Debug, Deserialize)]
struct FastDownloadApiResponse {
    download_url: Option<String>,
    error: Option<String>,
}

pub fn execute_download(
    workspace: &Path,
    config: &ResolvedConfig,
    selector: &DownloadSelector,
    lookup: &LookupOptions,
    options: &DownloadOptions,
) -> Result<DownloadReport> {
    let resolved = resolve_document(workspace, selector, lookup)?;

    if resolved.document.source.adapter != "aa" {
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

    download_missing_file(workspace, config, selector, options, resolved, destination)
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

    fs::remove_file(destination)
        .with_context(|| format!("failed to remove {}", destination.display()))?;
    Ok(None)
}

fn download_missing_file(
    workspace: &Path,
    config: &ResolvedConfig,
    selector: &DownloadSelector,
    options: &DownloadOptions,
    resolved: ResolvedDocument,
    destination: PathBuf,
) -> Result<DownloadReport> {
    let client = http_client()?;
    let secret_key = config.secret_key()?;
    let api_urls = resolve_fast_download_api_urls(
        &client,
        config,
        options.api_url.as_deref(),
        options.wikipedia_raw_url.as_deref(),
    )?;
    let resolution = request_fast_download_url(
        &client,
        &api_urls.api_urls,
        &resolved.md5,
        &secret_key,
        options.path_index,
        options.domain_index,
    )
    .with_context(|| {
        let workspace = workspace.display();
        format!("failed to resolve Anna fast-download URL in workspace {workspace}")
    })?;

    download_missing_file_inner(selector, options, &resolved, &destination, resolution)
}

fn download_missing_file_inner(
    selector: &DownloadSelector,
    options: &DownloadOptions,
    resolved: &ResolvedDocument,
    destination: &Path,
    fast_download: FastDownloadResolution,
) -> Result<DownloadReport> {
    let client = http_client()?;
    let transfer = download_to_path(
        &client,
        &fast_download.download_url,
        destination,
        options.replace_existing,
    )?;

    if options.verify_md5 {
        if let Err(error) = verify_file_md5(destination, &resolved.md5) {
            let _ = fs::remove_file(destination);
            return Err(error).context("download verification failed; removed downloaded file");
        }
    }

    Ok(report(
        selector,
        options,
        resolved,
        destination,
        DownloadOutcome {
            status: DownloadStatus::Downloaded,
            network_used: true,
            resumed_partial: transfer.resumed_partial,
            restarted_partial: transfer.restarted_partial,
            md5_checked: options.verify_md5,
            md5_ok: options.verify_md5.then_some(true),
            api_url_used: Some(fast_download.api_url_used),
        },
    ))
}

fn resolve_document(
    workspace: &Path,
    selector: &DownloadSelector,
    lookup: &LookupOptions,
) -> Result<ResolvedDocument> {
    let document = match selector {
        DownloadSelector::DocumentId(document_id) => {
            resolve_document_by_id(workspace, document_id, lookup)?
        }
        DownloadSelector::AaId(aa_id) => {
            resolve_document_by_id(workspace, &format!("aa:{aa_id}"), lookup)?
        }
        DownloadSelector::Md5(value) => {
            resolve_document_by_exact(workspace, lookup, &["md5"], value)?
        }
        DownloadSelector::Isbn(value) => {
            resolve_document_by_exact(workspace, lookup, &["isbn10", "isbn13"], value)?
        }
        DownloadSelector::Doi(value) => {
            resolve_document_by_exact(workspace, lookup, &["doi"], value)?
        }
    };

    let md5 = document
        .identifiers
        .iter()
        .find(|identifier| identifier.kind == "md5")
        .map(|identifier| identifier.normalized_value.clone())
        .context("document has no md5; Anna fast-download API requires md5")?;

    Ok(ResolvedDocument { document, md5 })
}

fn resolve_document_by_id(
    workspace: &Path,
    document_id: &str,
    lookup: &LookupOptions,
) -> Result<NormalizedDocument> {
    let generation_dir = if let Some(index_generation) = lookup.index_generation.as_deref() {
        let index_generation_dir =
            crate::workspace::resolve_index_generation(workspace, index_generation)?;
        let corpus_generation_id =
            crate::commands::inspect::load_index_corpus_generation_id(&index_generation_dir)?;
        crate::workspace::resolve_corpus_generation(workspace, &corpus_generation_id)?
    } else {
        crate::commands::inspect::resolve_document_generation_dir(
            workspace,
            lookup.corpus_generation.as_deref(),
            lookup.corpus.as_deref(),
        )?
    };

    let (_, document) =
        crate::commands::inspect::inspect_document_in_generation(&generation_dir, document_id)?;
    Ok(document)
}

fn resolve_document_by_exact(
    workspace: &Path,
    lookup: &LookupOptions,
    kinds: &[&str],
    value: &str,
) -> Result<NormalizedDocument> {
    let index_generation_dir = if let Some(index_generation) = lookup.index_generation.as_deref() {
        crate::workspace::resolve_index_generation(workspace, index_generation)?
    } else {
        crate::workspace::resolve_workspace_current_index_dir(workspace)
            .context("exact Anna download lookups require an active index; use `arcana index use ...` or pass --index")?
    };

    let filters = SearchFilters {
        language: None,
        extension: None,
        year: None,
        limit: 10,
    };
    let results = crate::index::search_document_lexical_exact(
        &index_generation_dir.join("index"),
        kinds,
        value,
        &filters,
    )?;
    let result = unique_exact_result(&results, value)?;
    let corpus_generation_id =
        crate::commands::inspect::load_index_corpus_generation_id(&index_generation_dir)?;
    let corpus_generation_dir =
        crate::workspace::resolve_corpus_generation(workspace, &corpus_generation_id)?;
    let (_, document) = crate::commands::inspect::inspect_document_in_generation(
        &corpus_generation_dir,
        &result.document_id,
    )?;
    Ok(document)
}

fn unique_exact_result<'a>(results: &'a [SearchResult], value: &str) -> Result<&'a SearchResult> {
    match results {
        [] => bail!("no documents matched exact Anna download selector: {value}"),
        [result] => Ok(result),
        _ => {
            let candidates = results
                .iter()
                .map(|result| {
                    let title = result.title.as_deref().unwrap_or("(untitled)");
                    format!("- {} [{}]", result.document_id, title)
                })
                .collect::<Vec<_>>()
                .join("\n");
            bail!(
                "exact Anna download selector matched multiple documents; use a document id instead:\n{candidates}"
            )
        }
    }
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
        default_file_name(document, md5, filename_mode)
    };

    if file_name.is_empty() {
        bail!("could not derive a destination filename");
    }

    Ok(output_dir.join(file_name))
}

fn sanitize_file_name(input: &str) -> String {
    input
        .chars()
        .map(|character| match character {
            '/' | '\\' | '\0' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            _ => character,
        })
        .collect::<String>()
        .trim()
        .to_string()
}

fn default_file_name(
    document: &NormalizedDocument,
    md5: &str,
    filename_mode: FilenameMode,
) -> String {
    let extension = document
        .format
        .extension
        .as_deref()
        .filter(|extension| !extension.trim().is_empty())
        .unwrap_or("bin");

    match filename_mode {
        FilenameMode::Original => {
            if let Some(original_filename) = &document.format.original_filename {
                sanitize_file_name(original_filename)
            } else {
                sanitize_file_name(&format!("{}.{extension}", document.source.record_id))
            }
        }
        FilenameMode::AaId => {
            sanitize_file_name(&format!("{}.{extension}", document.source.record_id))
        }
        FilenameMode::Md5 => sanitize_file_name(&format!("{md5}.{extension}")),
        FilenameMode::Flat => {
            sanitize_file_name(&format!("{}.{}", flat_base_name(document), extension))
        }
    }
}

fn flat_base_name(document: &NormalizedDocument) -> String {
    let mut parts = Vec::new();

    if let Some(title) = document
        .bibliographic
        .title
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        parts.push(title.trim().to_string());
    }

    if let Some(author) = document
        .bibliographic
        .authors_display
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        parts.push(author.trim().to_string());
    }

    if parts.is_empty() {
        document.source.record_id.clone()
    } else {
        parts.join(" -- ")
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
        .with_context(|| format!("failed to contact Anna fast-download API at {api_url}"))?;
    let status = response.status();
    let body = response.text().with_context(|| {
        format!("failed to read Anna fast-download API response from {api_url}")
    })?;

    let parsed: FastDownloadApiResponse = serde_json::from_str(&body).with_context(|| {
        format!("Anna fast-download API returned invalid JSON from {api_url} with status {status}")
    })?;

    if !status.is_success() {
        bail!(
            "Anna fast-download API error for md5 {} (status {}): {}",
            md5,
            status,
            parsed.error.unwrap_or_else(|| "unknown error".to_string())
        );
    }

    parsed
        .download_url
        .filter(|url| !url.trim().is_empty())
        .with_context(|| format!("Anna fast-download API returned no download_url for md5 {md5}"))
}

fn http_client() -> Result<Client> {
    Client::builder()
        .user_agent(HTTP_USER_AGENT)
        .timeout(Duration::from_secs(30))
        .build()
        .context("failed to build HTTP client")
}

fn file_matches_md5(path: &Path, expected_md5: &str) -> Result<bool> {
    Ok(file_md5_hex(path)?.eq_ignore_ascii_case(expected_md5))
}

fn verify_file_md5(path: &Path, expected_md5: &str) -> Result<()> {
    let actual = file_md5_hex(path)?;
    if actual.eq_ignore_ascii_case(expected_md5) {
        return Ok(());
    }

    bail!(
        "md5 mismatch for {}: expected {}, got {}",
        path.display(),
        expected_md5,
        actual
    )
}

fn download_to_path(
    client: &Client,
    download_url: &str,
    destination: &Path,
    replace_existing: bool,
) -> Result<DownloadTransferResult> {
    if destination.exists() && !destination.is_file() {
        bail!(
            "destination exists but is not a regular file: {}",
            destination.display()
        );
    }

    if destination.exists() && replace_existing {
        fs::remove_file(destination)
            .with_context(|| format!("failed to remove {}", destination.display()))?;
    }

    let partial_path = partial_download_path(destination);
    if partial_path.exists() && !partial_path.is_file() {
        bail!(
            "partial download path exists but is not a regular file: {}",
            partial_path.display()
        );
    }
    if replace_existing && partial_path.exists() {
        fs::remove_file(&partial_path)
            .with_context(|| format!("failed to remove {}", partial_path.display()))?;
    }

    let existing_partial_len = partial_path.metadata().map(|meta| meta.len()).unwrap_or(0);

    let mut request = client.get(download_url);
    if existing_partial_len > 0 {
        request = request.header(RANGE, format!("bytes={existing_partial_len}-"));
    }

    let response = request
        .send()
        .with_context(|| format!("failed to download {download_url}"))?;

    let status = response.status();
    let transfer = match status {
        StatusCode::OK => {
            write_response_to_partial(response, &partial_path, false)?;
            DownloadTransferResult {
                resumed_partial: false,
                restarted_partial: existing_partial_len > 0,
            }
        }
        StatusCode::PARTIAL_CONTENT => {
            if existing_partial_len == 0 {
                bail!(
                    "download server returned 206 Partial Content without a resumable partial file"
                );
            }

            validate_partial_content_response(&response, existing_partial_len)?;
            write_response_to_partial(response, &partial_path, true)?;
            DownloadTransferResult {
                resumed_partial: true,
                restarted_partial: false,
            }
        }
        StatusCode::RANGE_NOT_SATISFIABLE if existing_partial_len > 0 => {
            fs::remove_file(&partial_path)
                .with_context(|| format!("failed to remove {}", partial_path.display()))?;
            let retry = client
                .get(download_url)
                .send()
                .with_context(|| format!("failed to retry download {download_url}"))?;
            if retry.status() != StatusCode::OK {
                bail!("download server returned status {}", retry.status());
            }
            write_response_to_partial(retry, &partial_path, false)?;
            DownloadTransferResult {
                resumed_partial: false,
                restarted_partial: true,
            }
        }
        _ => bail!("download server returned status {}", status),
    };

    fs::rename(&partial_path, destination).with_context(|| {
        format!(
            "failed to move {} to {}",
            partial_path.display(),
            destination.display()
        )
    })?;

    Ok(transfer)
}

fn validate_partial_content_response(
    response: &reqwest::blocking::Response,
    existing_partial_len: u64,
) -> Result<()> {
    let content_range = response
        .headers()
        .get(CONTENT_RANGE)
        .context("download server returned 206 without Content-Range")?
        .to_str()
        .context("download server returned non-UTF-8 Content-Range")?;

    let range = content_range
        .strip_prefix("bytes ")
        .context("download server returned malformed Content-Range")?;
    let (byte_range, _total) = range
        .split_once('/')
        .context("download server returned malformed Content-Range")?;
    let (start, _end) = byte_range
        .split_once('-')
        .context("download server returned malformed Content-Range")?;
    let start: u64 = start
        .parse()
        .context("download server returned malformed Content-Range start")?;

    if start != existing_partial_len {
        bail!(
            "download server resumed from byte {} but local partial is {} bytes",
            start,
            existing_partial_len
        );
    }

    Ok(())
}

fn partial_download_path(destination: &Path) -> PathBuf {
    let file_name = destination
        .file_name()
        .and_then(|value| value.to_str())
        .map(|value| format!("{value}.part"))
        .unwrap_or_else(|| {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            format!("arcana-download-{nonce}.part")
        });

    destination.with_file_name(file_name)
}

fn write_response_to_partial(
    mut response: reqwest::blocking::Response,
    partial_path: &Path,
    append: bool,
) -> Result<()> {
    let mut file = if append {
        File::options()
            .append(true)
            .open(partial_path)
            .with_context(|| format!("failed to open {}", partial_path.display()))?
    } else {
        File::create(partial_path)
            .with_context(|| format!("failed to create {}", partial_path.display()))?
    };

    response
        .copy_to(&mut file)
        .context("failed while streaming download body")?;
    file.flush()?;
    Ok(())
}

fn file_md5_hex(path: &Path) -> Result<String> {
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
    fn from(value: &DownloadSelector) -> Self {
        match value {
            DownloadSelector::DocumentId(text) => Self {
                mode: DownloadSelectorMode::DocumentId,
                value: text.clone(),
            },
            DownloadSelector::AaId(text) => Self {
                mode: DownloadSelectorMode::AaId,
                value: text.clone(),
            },
            DownloadSelector::Md5(text) => Self {
                mode: DownloadSelectorMode::Md5,
                value: text.clone(),
            },
            DownloadSelector::Isbn(text) => Self {
                mode: DownloadSelectorMode::Isbn,
                value: text.clone(),
            },
            DownloadSelector::Doi(text) => Self {
                mode: DownloadSelectorMode::Doi,
                value: text.clone(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::TcpListener;
    use std::path::Path;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{SystemTime, UNIX_EPOCH};

    use reqwest::blocking::Client;
    use tiny_http::{Method, Response, Server};

    use crate::corpus::{
        BibliographicMetadata, FormatMetadata, NormalizedDocument, SourceProvenance,
    };

    use super::{
        FilenameMode, destination_path, download_to_path, extract_template_urls,
        parse_anna_base_urls_from_wikitext, sanitize_file_name, verify_file_md5,
    };

    fn sample_document() -> NormalizedDocument {
        NormalizedDocument {
            document_id: "aa:aa-1".into(),
            source: SourceProvenance {
                adapter: "aa".into(),
                record_id: "aa-1".into(),
                namespace: "aa".into(),
                primary_source: None,
                record_kind_hint: None,
            },
            identifiers: Vec::new(),
            bibliographic: BibliographicMetadata {
                title: Some("Deep Learning".into()),
                authors_display: Some("Ian Goodfellow".into()),
                authors: Vec::new(),
                publisher_or_venue: None,
                edition: None,
                subjects: Vec::new(),
                description: None,
                year: None,
                language_codes: Vec::new(),
                document_kind_hint: None,
            },
            format: FormatMetadata {
                extension: Some("pdf".into()),
                content_type: None,
                filesize_bytes: None,
                original_filename: Some("nested/original.pdf".into()),
                cover_url: None,
            },
            source_hints: None,
            ranking_hints: None,
        }
    }

    #[test]
    fn extracts_urls_from_wikipedia_wikitext() {
        let wikitext = r#"
{{Infobox website
| name = Anna's Archive
| url = {{plainlist |
* {{URL | https://annas-archive.gl/}}
* {{URL | https://annas-archive.pk/}}
* {{URL | https://annas-archive.gd/}}
}}
| commercial = No
}}
"#;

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
    fn extracts_template_urls_from_line() {
        assert_eq!(
            extract_template_urls("* {{URL | https://annas-archive.gl/}}"),
            vec!["https://annas-archive.gl".to_string()]
        );
    }

    #[test]
    fn sanitizes_destination_filenames() {
        assert_eq!(
            sanitize_file_name("bad/name:here?.pdf"),
            "bad_name_here_.pdf"
        );

        let destination = destination_path(
            Path::new("/tmp/output"),
            &sample_document(),
            "abcdef0123456789abcdef0123456789",
            FilenameMode::Original,
            None,
        )
        .unwrap();
        assert!(destination.ends_with("nested_original.pdf"));
    }

    #[test]
    fn supports_output_name_and_filename_modes() {
        let document = sample_document();

        assert!(
            destination_path(
                Path::new("/tmp/output"),
                &document,
                "abcdef0123456789abcdef0123456789",
                FilenameMode::AaId,
                None,
            )
            .unwrap()
            .ends_with("aa-1.pdf")
        );
        assert!(
            destination_path(
                Path::new("/tmp/output"),
                &document,
                "abcdef0123456789abcdef0123456789",
                FilenameMode::Md5,
                None,
            )
            .unwrap()
            .ends_with("abcdef0123456789abcdef0123456789.pdf")
        );
        assert!(
            destination_path(
                Path::new("/tmp/output"),
                &document,
                "abcdef0123456789abcdef0123456789",
                FilenameMode::Flat,
                None,
            )
            .unwrap()
            .ends_with("Deep Learning -- Ian Goodfellow.pdf")
        );
    }

    #[test]
    fn verifies_downloaded_md5() {
        let root = std::env::temp_dir().join(format!(
            "arcana-aa-download-md5-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("file.bin");
        fs::write(&path, b"hello").unwrap();

        verify_file_md5(&path, "5d41402abc4b2a76b9719d911017c592").unwrap();
        assert!(verify_file_md5(&path, "deadbeef").is_err());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn resumes_partial_downloads() {
        let root = std::env::temp_dir().join(format!(
            "arcana-aa-download-resume-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let destination = root.join("book.pdf");
        let partial = root.join("book.pdf.part");
        fs::write(&partial, b"hello ").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);

        let server = Server::http(address).unwrap();
        let (tx, rx) = mpsc::channel();

        let handle = thread::spawn(move || {
            let request = server.recv().unwrap();
            assert_eq!(request.method(), &Method::Get);
            let range_header = request
                .headers()
                .iter()
                .find(|header| header.field.as_str().as_str().eq_ignore_ascii_case("Range"))
                .unwrap();
            assert_eq!(range_header.value.as_str(), "bytes=6-");
            let response = Response::from_data(b"world".to_vec())
                .with_status_code(206)
                .with_header(
                    tiny_http::Header::from_bytes(&b"Content-Range"[..], &b"bytes 6-10/11"[..])
                        .unwrap(),
                );
            request.respond(response).unwrap();
            tx.send(()).unwrap();
        });

        let client = Client::builder().build().unwrap();
        let transfer = download_to_path(
            &client,
            &format!("http://{address}/file.pdf"),
            &destination,
            false,
        )
        .unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"hello world");
        assert!(transfer.resumed_partial);
        assert!(!transfer.restarted_partial);

        rx.recv().unwrap();
        handle.join().unwrap();
        let _ = fs::remove_dir_all(root);
    }
}
