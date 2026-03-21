use anyhow::{Result, bail};
use clap::Args;

use crate::corpus::NormalizedDocument;
use crate::output::search::SearchReport;
use crate::query::{SearchFilters, SearchQueryMode, SearchSelection, resolve_search_selection};

const SOURCE: &str = "aa";
const INDEX_ENGINE: &str = "tantivy";
const INDEX_KIND: &str = "document_lexical";

#[derive(Debug, Args)]
pub struct SearchArgs {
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

    let selection = resolve_search_selection(args.query, args.isbn, args.doi, args.md5)?;
    let filters = SearchFilters {
        language: args.language,
        extension: args.extension,
        year: args.year,
        limit: args.limit,
    };

    let config = crate::config::resolve()?;
    let corpus_path =
        crate::workspace::source_live_corpus_db_path(&config.corpus_store_path(), SOURCE);
    let index_dir = crate::workspace::source_live_index_dir(
        &config.index_store_path(),
        SOURCE,
        INDEX_ENGINE,
        INDEX_KIND,
    );

    let (query_mode, query_text, results) = match selection {
        SearchSelection::Keyword(query) => {
            if !index_dir.exists() {
                bail!(
                    "live index does not exist at {}; run `arcana source aa refresh ...` or `arcana source aa reindex` first",
                    index_dir.display()
                );
            }

            (
                SearchQueryMode::Keyword,
                query.clone(),
                crate::index::search_document_lexical_index(&index_dir, &query, &filters)?,
            )
        }
        SearchSelection::Exact { mode, kinds, value } => (
            mode,
            value.clone(),
            exact_search_results(&corpus_path, kinds, &value, &filters)?,
        ),
    };

    let documents = if args.show_doc {
        let mut documents = Vec::with_capacity(results.len());
        for result in &results {
            let document = crate::store::read_document(&corpus_path, &result.document_id)?
                .ok_or_else(|| anyhow::anyhow!("document not found: {}", result.document_id))?;
            documents.push(document);
        }
        Some(documents)
    } else {
        None
    };

    let mut report = SearchReport::new(query_mode, query_text, &filters, results);
    if let Some(documents) = documents.as_ref() {
        report = report.with_documents(SOURCE.to_string(), documents.clone());
    }

    if args.json {
        crate::output::search::print_json(&report)?;
    } else {
        crate::output::search::print_text(&report);
        if let Some(documents) = documents {
            for (index, document) in documents.iter().enumerate() {
                println!("doc {}:", index + 1);
                print_document_text(document);
                println!();
            }
        }
    }

    Ok(())
}

fn exact_search_results(
    corpus_path: &std::path::Path,
    kinds: &[&str],
    value: &str,
    filters: &SearchFilters,
) -> Result<Vec<crate::model::SearchResult>> {
    let mut documents = crate::store::read_documents_by_identifier(corpus_path, kinds, value)?;
    documents.retain(|document| matches_filters(document, filters));
    documents.sort_by(|left, right| {
        source_rank(right)
            .cmp(&source_rank(left))
            .then_with(|| left.document_id.cmp(&right.document_id))
    });

    Ok(documents
        .into_iter()
        .take(filters.limit)
        .map(search_result_from_document)
        .collect())
}

fn matches_filters(document: &NormalizedDocument, filters: &SearchFilters) -> bool {
    if let Some(language) = &filters.language {
        let language = language.to_ascii_lowercase();
        if !document
            .bibliographic
            .language_codes
            .iter()
            .any(|code| code == &language)
        {
            return false;
        }
    }

    if let Some(extension) = &filters.extension
        && document.format.extension.as_deref() != Some(extension.as_str())
    {
        return false;
    }

    if let Some(year) = filters.year
        && document.bibliographic.year != Some(year)
    {
        return false;
    }

    true
}

fn search_result_from_document(document: NormalizedDocument) -> crate::model::SearchResult {
    crate::model::SearchResult {
        document_id: document.document_id,
        aa_id: document.source.record_id,
        title: document.bibliographic.title,
        author: document.bibliographic.authors_display,
        year: document.bibliographic.year,
        language: document.bibliographic.language_codes.first().cloned(),
        extension: document.format.extension,
        publisher: document.bibliographic.publisher_or_venue,
        primary_source: document.source.primary_source,
        score_base_rank: document
            .ranking_hints
            .as_ref()
            .and_then(|hints| hints.source_rank),
        local_path: None,
        bm25_score: None,
    }
}

fn source_rank(document: &NormalizedDocument) -> i64 {
    document
        .ranking_hints
        .as_ref()
        .and_then(|hints| hints.source_rank)
        .unwrap_or(i64::MIN)
}

fn print_document_text(document: &NormalizedDocument) {
    println!("source: {}", SOURCE);
    println!("document_id: {}", document.document_id);
    println!("source_record_id: {}", document.source.record_id);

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
}
