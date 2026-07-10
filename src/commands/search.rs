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
    let publication_lock =
        crate::workspace::acquire_source_publication_read_lock(&config.state_path(), SOURCE)?;
    let corpus_path = crate::workspace::source_live_corpus_dir(&config.corpus_store_path(), SOURCE);
    let index_dir = crate::workspace::source_live_index_dir(
        &config.index_store_path(),
        SOURCE,
        INDEX_ENGINE,
        INDEX_KIND,
    );

    let mut corpus = None;
    let (query_mode, query_text, results) = match selection {
        SearchSelection::Keyword(query) => {
            if !index_dir.exists() {
                bail!(
                    "live index does not exist at {}; run `arcana source aa refresh ...` or `arcana source aa reindex` first",
                    index_dir.display()
                );
            }

            let index = crate::index::DocumentLexicalIndex::open(&index_dir)?;

            (
                SearchQueryMode::Keyword,
                query.clone(),
                index.search(&query, &filters)?,
            )
        }
        SearchSelection::Exact { mode, kinds, value } => {
            let opened_corpus = crate::store::Corpus::open(&corpus_path)?;
            let results = exact_search_results(&opened_corpus, kinds, &value, &filters)?;
            corpus = Some(opened_corpus);
            (mode, value, results)
        }
    };

    let documents = if args.show_doc {
        let document_ids = results
            .iter()
            .map(|result| result.document_id.clone())
            .collect::<Vec<_>>();
        let corpus = match corpus.as_ref() {
            Some(corpus) => corpus,
            None => corpus.insert(crate::store::Corpus::open(&corpus_path)?),
        };
        Some(corpus.read_documents(&document_ids)?)
    } else {
        None
    };
    drop(publication_lock);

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
    corpus: &crate::store::Corpus,
    kinds: &[&str],
    value: &str,
    filters: &SearchFilters,
) -> Result<Vec<crate::model::SearchResult>> {
    let mut documents = corpus.read_documents_by_identifier(kinds, value)?;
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
