use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use clap::Args;

use crate::output::search::{SearchQueryMode, SearchReport};

#[derive(Debug, Args)]
pub struct SearchArgs {
    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root for corpus/index generations (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,

    #[arg(
        long,
        value_name = "GENERATION",
        help = "Index generation id or path (defaults to workspace current index)"
    )]
    pub index: Option<String>,

    #[arg(
        value_name = "QUERY",
        help = "Keyword query or exact prefix like isbn:..., doi:..., md5:..."
    )]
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
    if let Some(index) = args.index.as_deref()
        && index.trim().is_empty()
    {
        bail!("--index must not be empty");
    }

    let selection = resolve_query_selection(args.query, args.isbn, args.doi, args.md5)?;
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
    let index_generation_dir = if let Some(index) = args.index.as_deref() {
        crate::workspace::resolve_index_generation(&workspace, index)?
    } else {
        crate::workspace::resolve_workspace_current_index_dir(&workspace)?
    };
    let index_dir = index_generation_dir.join("index");

    let (query_mode, query_text, results) = match selection {
        QuerySelection::Keyword(query) => (
            SearchQueryMode::Keyword,
            query.clone(),
            crate::index::search_document_lexical_index(&index_dir, &query, &filters)?,
        ),
        QuerySelection::Exact { mode, kinds, value } => (
            mode,
            value.clone(),
            crate::index::search_document_lexical_exact(&index_dir, kinds, &value, &filters)?,
        ),
    };

    let inspected_documents = if args.show_doc {
        let corpus_generation_id =
            crate::commands::inspect::load_index_corpus_generation_id(&index_generation_dir)?;
        let corpus_generation_dir =
            crate::workspace::resolve_corpus_generation(&workspace, &corpus_generation_id)?;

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

enum QuerySelection {
    Keyword(String),
    Exact {
        mode: SearchQueryMode,
        kinds: &'static [&'static str],
        value: String,
    },
}

fn resolve_query_selection(
    query: Option<String>,
    isbn: Option<String>,
    doi: Option<String>,
    md5: Option<String>,
) -> Result<QuerySelection> {
    let explicit_count =
        usize::from(isbn.is_some()) + usize::from(doi.is_some()) + usize::from(md5.is_some());

    if explicit_count > 1 {
        bail!("use only one of QUERY, --isbn, --doi, or --md5 at a time");
    }
    if explicit_count > 0 && query.is_some() {
        bail!("use only one of QUERY, --isbn, --doi, or --md5 at a time");
    }

    if let Some(value) = isbn {
        return exact_selection(
            SearchQueryMode::Isbn,
            &["isbn10", "isbn13"],
            value,
            "--isbn",
        );
    }
    if let Some(value) = doi {
        return exact_selection(SearchQueryMode::Doi, &["doi"], value, "--doi");
    }
    if let Some(value) = md5 {
        return exact_selection(SearchQueryMode::Md5, &["md5"], value, "--md5");
    }

    let query = query.context("provide a keyword query or one exact lookup flag")?;
    let query = query.trim();
    if query.is_empty() {
        bail!("QUERY must not be empty");
    }

    if let Some(selection) = parse_prefixed_query(query)? {
        return Ok(selection);
    }

    Ok(QuerySelection::Keyword(query.to_string()))
}

fn exact_selection(
    mode: SearchQueryMode,
    kinds: &'static [&'static str],
    value: String,
    flag: &str,
) -> Result<QuerySelection> {
    let value = value.trim();
    if value.is_empty() {
        bail!("{flag} must not be empty");
    }

    Ok(QuerySelection::Exact {
        mode,
        kinds,
        value: value.to_string(),
    })
}

fn parse_prefixed_query(query: &str) -> Result<Option<QuerySelection>> {
    let Some((kind, value)) = query.split_once(':') else {
        return Ok(None);
    };

    let value = value.trim().to_string();
    let selection = match kind.to_ascii_lowercase().as_str() {
        "isbn" => Some(exact_selection(
            SearchQueryMode::Isbn,
            &["isbn10", "isbn13"],
            value,
            "isbn:",
        )?),
        "doi" => Some(exact_selection(
            SearchQueryMode::Doi,
            &["doi"],
            value,
            "doi:",
        )?),
        "md5" => Some(exact_selection(
            SearchQueryMode::Md5,
            &["md5"],
            value,
            "md5:",
        )?),
        _ => None,
    };

    Ok(selection)
}
