use std::path::PathBuf;

use anyhow::{Result, bail};
use clap::{Args, Subcommand};

#[derive(Debug, Args)]
pub struct SourceArgs {
    #[command(subcommand)]
    command: SourceCommand,
}

#[derive(Debug, Subcommand)]
enum SourceCommand {
    Aa(AaArgs),
}

#[derive(Debug, Args)]
struct AaArgs {
    #[command(subcommand)]
    command: AaCommand,
}

#[derive(Debug, Subcommand)]
enum AaCommand {
    Download(AaDownloadArgs),
    Mirrors(AaMirrorsArgs),
}

#[derive(Debug, Clone, Args)]
pub struct AaDownloadArgs {
    #[arg(
        value_name = "TARGET",
        help = "Document id or exact prefix like aa-id:..., isbn:..., doi:..., md5:..."
    )]
    target: Option<String>,

    #[arg(long, help = "Download the AA record with this source record id")]
    aa_id: Option<String>,

    #[arg(long, help = "Download the document with this md5")]
    md5: Option<String>,

    #[arg(long, help = "Download the document matching this ISBN")]
    isbn: Option<String>,

    #[arg(long, help = "Download the document matching this DOI")]
    doi: Option<String>,

    #[arg(long, value_name = "GENERATION", help = "Index generation id or path")]
    index: Option<String>,

    #[arg(long, value_name = "GENERATION", help = "Corpus generation id or path")]
    corpus_generation: Option<String>,

    #[arg(long, help = "Resolve from the active generation for CORPUS")]
    corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Directory where downloaded files will be stored (defaults to config file or XDG Downloads)"
    )]
    output_dir: Option<PathBuf>,

    #[arg(long, value_name = "NAME", help = "Override the destination file name")]
    output_name: Option<String>,

    #[arg(long, value_enum, default_value_t = crate::source::aa::FilenameMode::Original)]
    filename_mode: crate::source::aa::FilenameMode,

    #[arg(long, help = "Fast-download path index override")]
    path_index: Option<u32>,

    #[arg(long, help = "Fast-download domain index override")]
    domain_index: Option<u32>,

    #[arg(long, help = "Overwrite an existing file at the destination path")]
    replace_existing: bool,

    #[arg(long, help = "Verify the downloaded file against the expected MD5")]
    verify_md5: bool,

    #[arg(long, value_name = "URL", help = "Anna fast-download API URL override")]
    api_url: Option<String>,

    #[arg(
        long,
        value_name = "URL",
        help = "Wikipedia raw page URL override for Anna mirror discovery"
    )]
    wikipedia_raw_url: Option<String>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

#[derive(Debug, Clone, Args)]
pub struct AaMirrorsArgs {
    #[arg(long, value_name = "URL", help = "Anna fast-download API URL override")]
    api_url: Option<String>,

    #[arg(
        long,
        value_name = "URL",
        help = "Wikipedia raw page URL override for Anna mirror discovery"
    )]
    wikipedia_raw_url: Option<String>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

pub fn run(args: SourceArgs) -> Result<()> {
    run_inner(args)
}

fn run_inner(args: SourceArgs) -> Result<()> {
    match args.command {
        SourceCommand::Aa(args) => match args.command {
            AaCommand::Download(args) => run_aa_download(args),
            AaCommand::Mirrors(args) => run_aa_mirrors(args),
        },
    }
}

fn run_aa_download(args: AaDownloadArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("source aa download", json, || {
        let selector = resolve_selector(&args)?;
        let config = crate::config::resolve()?;
        let workspace = args.workspace.clone().unwrap_or(config.workspace_path());
        let output_dir = args.output_dir.clone().unwrap_or(config.download_dir());
        let report = crate::source::aa::execute_download(
            &workspace,
            &config,
            &selector,
            &crate::source::aa::LookupOptions {
                index_generation: args.index.clone(),
                corpus_generation: args.corpus_generation.clone(),
                corpus: args.corpus.clone(),
            },
            &crate::source::aa::DownloadOptions {
                output_dir,
                output_name: args.output_name.clone(),
                filename_mode: args.filename_mode,
                path_index: args.path_index,
                domain_index: args.domain_index,
                replace_existing: args.replace_existing,
                verify_md5: args.verify_md5,
                api_url: args.api_url.clone(),
                wikipedia_raw_url: args.wikipedia_raw_url.clone(),
            },
        )?;

        if json {
            crate::output::report::print_json(&report)
        } else {
            crate::source::aa::print_text(&report);
            Ok(())
        }
    })
}

fn run_aa_mirrors(args: AaMirrorsArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("source aa mirrors", json, || {
        let config = crate::config::resolve()?;
        let report = crate::source::aa::resolve_mirrors(
            &config,
            args.api_url.as_deref(),
            args.wikipedia_raw_url.as_deref(),
        )?;

        if json {
            crate::output::report::print_json(&report)
        } else {
            crate::source::aa::print_mirrors_text(&report);
            Ok(())
        }
    })
}

fn resolve_selector(args: &AaDownloadArgs) -> Result<crate::source::aa::DownloadSelector> {
    let exact_count = usize::from(args.aa_id.is_some())
        + usize::from(args.md5.is_some())
        + usize::from(args.isbn.is_some())
        + usize::from(args.doi.is_some());

    if exact_count > 1 || (exact_count > 0 && args.target.is_some()) {
        bail!("use only one of TARGET, --aa-id, --md5, --isbn, or --doi at a time");
    }

    if let Some(aa_id) = &args.aa_id {
        return non_empty_selector(aa_id, "--aa-id", crate::source::aa::DownloadSelector::AaId);
    }
    if let Some(md5) = &args.md5 {
        return non_empty_selector(md5, "--md5", crate::source::aa::DownloadSelector::Md5);
    }
    if let Some(isbn) = &args.isbn {
        return non_empty_selector(isbn, "--isbn", crate::source::aa::DownloadSelector::Isbn);
    }
    if let Some(doi) = &args.doi {
        return non_empty_selector(doi, "--doi", crate::source::aa::DownloadSelector::Doi);
    }

    let target = args
        .target
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("provide TARGET or one exact lookup flag"))?;
    let target = target.trim();
    if target.is_empty() {
        bail!("TARGET must not be empty");
    }

    if let Some(value) = target.strip_prefix("aa-id:") {
        return non_empty_selector(value, "aa-id:", crate::source::aa::DownloadSelector::AaId);
    }
    if let Some(value) = target.strip_prefix("md5:") {
        return non_empty_selector(value, "md5:", crate::source::aa::DownloadSelector::Md5);
    }
    if let Some(value) = target.strip_prefix("isbn:") {
        return non_empty_selector(value, "isbn:", crate::source::aa::DownloadSelector::Isbn);
    }
    if let Some(value) = target.strip_prefix("doi:") {
        return non_empty_selector(value, "doi:", crate::source::aa::DownloadSelector::Doi);
    }

    Ok(crate::source::aa::DownloadSelector::DocumentId(
        target.to_string(),
    ))
}

fn non_empty_selector(
    value: &str,
    label: &str,
    constructor: impl FnOnce(String) -> crate::source::aa::DownloadSelector,
) -> Result<crate::source::aa::DownloadSelector> {
    let value = value.trim();
    if value.is_empty() {
        bail!("{label} must not be empty");
    }
    Ok(constructor(value.to_string()))
}
