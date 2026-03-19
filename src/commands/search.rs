use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use clap::Args;
use serde::Deserialize;

use crate::output::search::{SearchQueryMode, SearchReport};

#[derive(Debug, Args)]
pub struct SearchArgs {
    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root for corpus/index generations (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,

    #[arg(long, default_value = "library")]
    pub corpus: String,

    #[arg(long, default_value = "tantivy")]
    pub engine: String,

    #[arg(long, default_value = "document_lexical")]
    pub kind: String,

    #[arg(value_name = "QUERY")]
    pub query: Option<String>,

    #[arg(long)]
    pub isbn: Option<String>,

    #[arg(long)]
    pub doi: Option<String>,

    #[arg(long)]
    pub md5: Option<String>,

    #[arg(long)]
    pub language: Option<String>,

    #[arg(long)]
    pub extension: Option<String>,

    #[arg(long)]
    pub year: Option<i32>,

    #[arg(long, default_value_t = 20)]
    pub limit: usize,

    #[arg(long)]
    pub show_doc: bool,

    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,
}

pub fn run(args: SearchArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("search", json, || run_inner(args))
}

fn run_inner(args: SearchArgs) -> Result<()> {
    if args.limit == 0 {
        bail!("--limit must be greater than zero");
    }

    let query_count = usize::from(args.query.is_some())
        + usize::from(args.isbn.is_some())
        + usize::from(args.doi.is_some())
        + usize::from(args.md5.is_some());

    if query_count == 0 {
        bail!("provide a keyword query or one exact lookup flag")
    }

    if query_count > 1 {
        bail!("use only one of QUERY, --isbn, --doi, or --md5 at a time")
    }

    let filters = crate::query::SearchFilters {
        language: args.language,
        extension: args.extension,
        year: args.year,
        limit: args.limit,
    };

    let workspace = args
        .workspace
        .clone()
        .unwrap_or(crate::workspace::default_workspace_path()?);
    let active_index =
        crate::workspace::index_current_path(&workspace, &args.corpus, &args.engine, &args.kind);
    let index_generation_dir = fs::read_link(&active_index).with_context(|| {
        format!(
            "failed to resolve active index generation at {}; run `arcana index use ...` first",
            active_index.display()
        )
    })?;
    let index_dir = index_generation_dir.join("index");

    let (query_mode, query_text, results) = if let Some(query) = args.query {
        (
            SearchQueryMode::Keyword,
            query.clone(),
            crate::index::search_document_lexical_index(&index_dir, &query, &filters)?,
        )
    } else if let Some(isbn) = args.isbn {
        (
            SearchQueryMode::Isbn,
            isbn.clone(),
            crate::index::search_document_lexical_exact(
                &index_dir,
                &["isbn10", "isbn13"],
                &isbn,
                &filters,
            )?,
        )
    } else if let Some(doi) = args.doi {
        (
            SearchQueryMode::Doi,
            doi.clone(),
            crate::index::search_document_lexical_exact(&index_dir, &["doi"], &doi, &filters)?,
        )
    } else if let Some(md5) = args.md5 {
        (
            SearchQueryMode::Md5,
            md5.clone(),
            crate::index::search_document_lexical_exact(&index_dir, &["md5"], &md5, &filters)?,
        )
    } else {
        bail!("unreachable search mode")
    };

    let inspected_documents = if args.show_doc {
        let corpus_generation_id = load_index_corpus_generation_id(&index_generation_dir)?;
        let corpus_generation_dir =
            crate::workspace::corpus_generations_dir(&workspace, &args.corpus)
                .join(&corpus_generation_id);

        let mut documents = Vec::with_capacity(results.len());
        for result in &results {
            let (_, document) = crate::commands::inspect::inspect_document_in_generation(
                &corpus_generation_dir,
                &result.document_id,
            )?;
            documents.push(document);
        }

        Some((corpus_generation_id, documents))
    } else {
        None
    };

    let mut report = SearchReport::new(query_mode, query_text, &filters, results);
    if let Some((corpus_generation_id, documents)) = inspected_documents.as_ref() {
        report = report.with_documents(corpus_generation_id.clone(), documents.clone());
    }

    if args.json {
        crate::output::search::print_json(&report)?;
    } else {
        crate::output::search::print_text(&report);
        if let Some((corpus_generation_id, documents)) = inspected_documents {
            for (index, document) in documents.iter().enumerate() {
                println!("doc {}:", index + 1);
                crate::commands::inspect::print_text(corpus_generation_id.as_str(), document);
                println!();
            }
        }
    }
    Ok(())
}

fn load_index_corpus_generation_id(index_generation_dir: &std::path::Path) -> Result<String> {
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

#[derive(Debug, Deserialize)]
struct IndexGenerationManifest {
    manifest_kind: String,
    built_from: BuiltFrom,
}

#[derive(Debug, Deserialize)]
struct BuiltFrom {
    corpus_generation_id: String,
}
