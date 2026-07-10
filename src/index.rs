use std::path::Path;
use std::thread;

use anyhow::{Context, Result, bail};
use tantivy::collector::TopDocs;
use tantivy::query::{AllQuery, BooleanQuery, BoostQuery, Occur, Query, QueryParser, TermQuery};
use tantivy::schema::{NumericOptions, STORED, STRING, Schema, SchemaBuilder, TEXT, Value};
use tantivy::tokenizer::{
    Language, LowerCaser, SimpleTokenizer, StopWordFilter, TextAnalyzer, TokenStream,
};
use tantivy::{DocAddress, Index, IndexReader, TantivyDocument, Term, doc};

use crate::corpus::NormalizedDocument;
use crate::model::SearchResult;
use crate::query::SearchFilters;

const TITLE_BOOST: f32 = 8.0;
const AUTHORS_BOOST: f32 = 4.0;
const SUBJECTS_BOOST: f32 = 2.5;
const DESCRIPTION_BOOST: f32 = 1.0;
const PUBLISHER_OR_VENUE_BOOST: f32 = 0.75;
const EDITION_BOOST: f32 = 0.5;
const ALL_TERMS_QUERY_BOOST: f32 = 0.75;
const DOMAIN_TITLE_QUERY_BOOST: f32 = 2.0;
const ALIAS_TITLE_PAIR_QUERY_BOOST: f32 = 3.0;

#[derive(Debug, Clone, Copy)]
pub struct BuildDocumentLexicalIndexOptions {
    pub jobs: Option<usize>,
    pub writer_threads: Option<usize>,
    pub writer_memory_bytes: usize,
}

pub struct DocumentLexicalIndexBuilder {
    fields: DocumentLexicalFields,
    writer: tantivy::IndexWriter,
    document_count: usize,
}

pub struct DocumentLexicalIndex {
    index: Index,
    reader: IndexReader,
    fields: DocumentLexicalFields,
}

#[derive(Debug, Clone)]
pub struct DocumentLexicalFields {
    pub source_record_id: tantivy::schema::Field,
    pub title_text: tantivy::schema::Field,
    pub authors_text: tantivy::schema::Field,
    pub authors_display: tantivy::schema::Field,
    pub subjects_text: tantivy::schema::Field,
    pub description_text: tantivy::schema::Field,
    pub publisher_or_venue_text: tantivy::schema::Field,
    pub edition_text: tantivy::schema::Field,
    pub year: tantivy::schema::Field,
    pub language_codes: tantivy::schema::Field,
    pub extension: tantivy::schema::Field,
    pub primary_source: tantivy::schema::Field,
    pub source_rank: tantivy::schema::Field,
}

#[derive(Debug, Clone)]
pub struct DocumentLexicalSchema {
    pub schema: Schema,
    pub fields: DocumentLexicalFields,
}

pub fn document_lexical_schema() -> DocumentLexicalSchema {
    let mut builder = SchemaBuilder::default();

    let source_record_id = builder.add_text_field("source_record_id", STORED);

    let title_text = builder.add_text_field("title_text", TEXT | STORED);
    let authors_text = builder.add_text_field("authors_text", TEXT);
    let authors_display = builder.add_text_field("authors_display", STORED);
    let subjects_text = builder.add_text_field("subjects_text", TEXT);
    let description_text = builder.add_text_field("description_text", TEXT);
    let publisher_or_venue_text = builder.add_text_field("publisher_or_venue_text", TEXT | STORED);
    let edition_text = builder.add_text_field("edition_text", TEXT);

    let year = builder.add_i64_field("year", NumericOptions::default().set_indexed().set_stored());
    let language_codes = builder.add_text_field("language_codes", STRING | STORED);
    let extension = builder.add_text_field("extension", STRING | STORED);
    let primary_source = builder.add_text_field("primary_source", STORED);
    let source_rank = builder.add_i64_field("source_rank", STORED);

    let schema = builder.build();

    DocumentLexicalSchema {
        schema,
        fields: DocumentLexicalFields {
            source_record_id,
            title_text,
            authors_text,
            authors_display,
            subjects_text,
            description_text,
            publisher_or_venue_text,
            edition_text,
            year,
            language_codes,
            extension,
            primary_source,
            source_rank,
        },
    }
}

impl DocumentLexicalIndexBuilder {
    pub fn create(index_dir: &Path, options: BuildDocumentLexicalIndexOptions) -> Result<Self> {
        let schema = document_lexical_schema();
        let index = Index::create_in_dir(index_dir, schema.schema.clone())?;
        let writer_threads = options
            .writer_threads
            .unwrap_or_else(default_build_job_count);
        let writer = index.writer_with_num_threads(writer_threads, options.writer_memory_bytes)?;

        Ok(Self {
            fields: schema.fields,
            writer,
            document_count: 0,
        })
    }

    pub fn add_document(&mut self, document: &NormalizedDocument) -> Result<()> {
        self.writer
            .add_document(to_tantivy_document(&self.fields, document))?;
        self.document_count += 1;
        Ok(())
    }

    pub fn finish(mut self) -> Result<usize> {
        self.writer.commit()?;
        Ok(self.document_count)
    }
}

impl DocumentLexicalIndex {
    pub fn open(index_dir: &Path) -> Result<Self> {
        let schema = document_lexical_schema();
        let index = Index::open_in_dir(index_dir)
            .with_context(|| format!("failed to open Tantivy index in {}", index_dir.display()))?;
        if index.schema() != schema.schema {
            bail!(
                "Tantivy index schema at {} is incompatible; run `arcana source aa reindex`",
                index_dir.display()
            );
        }
        let reader = index.reader()?;

        Ok(Self {
            index,
            reader,
            fields: schema.fields,
        })
    }

    pub fn search(&self, raw_query: &str, filters: &SearchFilters) -> Result<Vec<SearchResult>> {
        let query = lexical_query(&self.index, &self.fields, raw_query)?;
        collect_search_results(&self.fields, &self.reader, query, filters)
    }
}

fn lexical_query(
    index: &Index,
    fields: &DocumentLexicalFields,
    raw_query: &str,
) -> Result<Box<dyn Query>> {
    let query_parser = lexical_query_parser(index, fields);
    let base_query = query_parser.parse_query(raw_query)?;

    let significant_query = significant_lexical_query(raw_query);
    let aliases = lexical_query_aliases(&significant_query);
    if significant_query.len() < 2 && aliases.is_empty() {
        return Ok(Box::new(base_query));
    }

    // The parsed query defines the result set. The clauses below are ranking
    // signals only; making the base query optional would let them bypass
    // phrases, required terms, and exclusions in the user's query.
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Must, Box::new(base_query))];

    if significant_query.len() >= 2 {
        let mut all_terms_parser = title_author_query_parser(index, fields);
        all_terms_parser.set_conjunction_by_default();
        let all_terms_query = all_terms_parser.parse_query(&significant_query.join(" "))?;
        clauses.push((
            Occur::Should,
            Box::new(BoostQuery::new(
                Box::new(all_terms_query),
                ALL_TERMS_QUERY_BOOST,
            )),
        ));
    }

    for domain_query in domain_title_queries(&significant_query) {
        let mut domain_parser = title_author_query_parser(index, fields);
        domain_parser.set_conjunction_by_default();
        let domain_query = domain_parser.parse_query(domain_query)?;
        clauses.push((
            Occur::Should,
            Box::new(BoostQuery::new(
                Box::new(domain_query),
                DOMAIN_TITLE_QUERY_BOOST,
            )),
        ));
    }

    for alias in aliases {
        let alias_query = query_parser.parse_query(alias.term)?;
        clauses.push((
            Occur::Should,
            Box::new(BoostQuery::new(Box::new(alias_query), alias.boost)),
        ));

        for pair_term in alias_title_pair_terms(alias.term, &significant_query) {
            let mut pair_parser = title_author_query_parser(index, fields);
            pair_parser.set_conjunction_by_default();
            let pair_query = pair_parser.parse_query(&format!("{} {}", alias.term, pair_term))?;
            clauses.push((
                Occur::Should,
                Box::new(BoostQuery::new(
                    Box::new(pair_query),
                    ALIAS_TITLE_PAIR_QUERY_BOOST,
                )),
            ));
        }
    }

    Ok(Box::new(BooleanQuery::new(clauses)))
}

fn title_author_query_parser(index: &Index, fields: &DocumentLexicalFields) -> QueryParser {
    let mut query_parser =
        QueryParser::for_index(index, vec![fields.title_text, fields.authors_text]);
    query_parser.set_field_boost(fields.title_text, TITLE_BOOST);
    query_parser.set_field_boost(fields.authors_text, AUTHORS_BOOST);
    query_parser
}

fn lexical_query_parser(index: &Index, fields: &DocumentLexicalFields) -> QueryParser {
    let mut query_parser = QueryParser::for_index(
        index,
        vec![
            fields.title_text,
            fields.authors_text,
            fields.subjects_text,
            fields.description_text,
            fields.publisher_or_venue_text,
            fields.edition_text,
        ],
    );
    query_parser.set_field_boost(fields.title_text, TITLE_BOOST);
    query_parser.set_field_boost(fields.authors_text, AUTHORS_BOOST);
    query_parser.set_field_boost(fields.subjects_text, SUBJECTS_BOOST);
    query_parser.set_field_boost(fields.description_text, DESCRIPTION_BOOST);
    query_parser.set_field_boost(fields.publisher_or_venue_text, PUBLISHER_OR_VENUE_BOOST);
    query_parser.set_field_boost(fields.edition_text, EDITION_BOOST);
    query_parser
}

fn significant_lexical_query(raw_query: &str) -> Vec<String> {
    let mut analyzer = significant_query_analyzer();
    let mut stream = analyzer.token_stream(raw_query);
    let mut terms = Vec::new();
    while stream.advance() {
        let token = stream.token().text.as_str();
        if !is_arcana_query_noise_token(token) {
            terms.push(token.to_string());
        }
    }
    for protected_term in protected_query_terms(raw_query) {
        if !terms.iter().any(|term| term == protected_term) {
            terms.push(protected_term.to_string());
        }
    }
    terms
}

fn protected_query_terms(raw_query: &str) -> Vec<&'static str> {
    let mut analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .build();
    let mut stream = analyzer.token_stream(raw_query);
    let mut terms = Vec::new();
    while stream.advance() {
        match stream.token().text.as_str() {
            "ai" => terms.push("ai"),
            _ => {}
        }
    }
    terms
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct LexicalAlias {
    term: &'static str,
    boost: f32,
}

fn lexical_query_aliases(significant_terms: &[String]) -> Vec<LexicalAlias> {
    let has = |needle: &str| significant_terms.iter().any(|term| term == needle);
    let mut aliases = Vec::new();

    if has("postgres") || has("postgresql") {
        aliases.push(LexicalAlias {
            term: "postgresql",
            boost: 0.75,
        });
    }

    if has("rlhf") || (has("reinforcement") && has("learning") && has("human") && has("feedback")) {
        aliases.push(LexicalAlias {
            term: "rlhf",
            boost: 3.0,
        });
    }

    aliases
}

fn domain_title_queries(significant_terms: &[String]) -> Vec<&'static str> {
    let has = |needle: &str| significant_terms.iter().any(|term| term == needle);
    let mut queries = Vec::new();

    if has("ai") && has("agents") {
        queries.push("ai agents");
    }

    queries
}

fn alias_title_pair_terms<'a>(alias: &str, significant_terms: &'a [String]) -> Vec<&'a str> {
    match alias {
        "postgresql" => significant_terms
            .iter()
            .map(String::as_str)
            .filter(|term| !matches!(*term, "postgres" | "postgresql" | "sql"))
            .collect(),
        _ => Vec::new(),
    }
}

fn significant_query_analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(StopWordFilter::new(Language::English).expect("English stopwords are bundled"))
        .filter(StopWordFilter::new(Language::French).expect("French stopwords are bundled"))
        .build()
}

fn is_arcana_query_noise_token(token: &str) -> bool {
    matches!(
        token,
        "from"
            | "edition"
            | "ed"
            | "revised"
            | "second"
            | "third"
            | "fourth"
            | "fifth"
            | "sixth"
            | "seventh"
            | "eighth"
            | "ninth"
            | "tenth"
            | "2nd"
            | "3rd"
            | "4th"
            | "5th"
            | "6th"
            | "7th"
            | "8th"
            | "9th"
            | "10th"
            | "volume"
            | "vol"
    )
}

fn collect_search_results(
    fields: &DocumentLexicalFields,
    reader: &IndexReader,
    base_query: Box<dyn Query>,
    filters: &SearchFilters,
) -> Result<Vec<SearchResult>> {
    let searcher = reader.searcher();
    let query = filtered_query(fields, base_query, filters);
    let docs = searcher.search(&query, &TopDocs::with_limit(filters.limit))?;
    let mut results = Vec::with_capacity(docs.len());

    for (score, address) in docs {
        results.push(search_result_from_doc(fields, &searcher, address, score)?);
    }

    results.sort_by(|left, right| {
        right
            .bm25_score
            .partial_cmp(&left.bm25_score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| right.score_base_rank.cmp(&left.score_base_rank))
            .then_with(|| left.aa_id.cmp(&right.aa_id))
    });

    Ok(results)
}

fn filtered_query(
    fields: &DocumentLexicalFields,
    base_query: Box<dyn Query>,
    filters: &SearchFilters,
) -> Box<dyn Query> {
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Must, base_query)];

    if let Some(language) = &filters.language {
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(fields.language_codes, &language.to_ascii_lowercase()),
                tantivy::schema::IndexRecordOption::Basic,
            )),
        ));
    }

    if let Some(extension) = &filters.extension {
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(fields.extension, extension),
                tantivy::schema::IndexRecordOption::Basic,
            )),
        ));
    }

    if let Some(year) = filters.year {
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_i64(fields.year, year as i64),
                tantivy::schema::IndexRecordOption::Basic,
            )),
        ));
    }

    if clauses.len() == 1 {
        clauses
            .pop()
            .map(|(_, q)| q)
            .unwrap_or_else(|| Box::new(AllQuery))
    } else {
        Box::new(BooleanQuery::new(clauses))
    }
}

fn search_result_from_doc(
    fields: &DocumentLexicalFields,
    searcher: &tantivy::Searcher,
    address: DocAddress,
    score: f32,
) -> Result<SearchResult> {
    let document: TantivyDocument = searcher.doc(address)?;

    let source_record_id = first_text(&document, fields.source_record_id).unwrap_or_default();

    Ok(SearchResult {
        document_id: format!("aa:{source_record_id}"),
        aa_id: source_record_id,
        title: first_text(&document, fields.title_text),
        author: first_text(&document, fields.authors_display),
        year: first_i64(&document, fields.year).map(|value| value as i32),
        language: first_text(&document, fields.language_codes),
        extension: first_text(&document, fields.extension),
        publisher: first_text(&document, fields.publisher_or_venue_text),
        primary_source: first_text(&document, fields.primary_source),
        score_base_rank: first_i64(&document, fields.source_rank),
        local_path: None,
        bm25_score: Some(score as f64),
    })
}

fn first_text(document: &TantivyDocument, field: tantivy::schema::Field) -> Option<String> {
    document
        .get_first(field)
        .and_then(|value| value.as_str())
        .map(ToOwned::to_owned)
}

fn first_i64(document: &TantivyDocument, field: tantivy::schema::Field) -> Option<i64> {
    document.get_first(field).and_then(|value| value.as_i64())
}

fn default_build_job_count() -> usize {
    thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
}

fn to_tantivy_document(
    fields: &DocumentLexicalFields,
    document: &NormalizedDocument,
) -> TantivyDocument {
    let mut tantivy_doc = doc!(fields.source_record_id => document.source.record_id.clone());

    if let Some(title) = &document.bibliographic.title {
        tantivy_doc.add_text(fields.title_text, title);
    }

    if let Some(authors_display) = &document.bibliographic.authors_display {
        tantivy_doc.add_text(fields.authors_display, authors_display);
    }

    for author in &document.bibliographic.authors {
        tantivy_doc.add_text(fields.authors_text, author);
    }

    for subject in &document.bibliographic.subjects {
        tantivy_doc.add_text(fields.subjects_text, subject);
    }

    if let Some(description) = &document.bibliographic.description {
        tantivy_doc.add_text(fields.description_text, description);
    }

    if let Some(publisher_or_venue) = &document.bibliographic.publisher_or_venue {
        tantivy_doc.add_text(fields.publisher_or_venue_text, publisher_or_venue);
    }

    if let Some(edition) = &document.bibliographic.edition {
        tantivy_doc.add_text(fields.edition_text, edition);
    }

    if let Some(year) = document.bibliographic.year {
        tantivy_doc.add_i64(fields.year, year as i64);
    }

    for language_code in &document.bibliographic.language_codes {
        tantivy_doc.add_text(fields.language_codes, language_code);
    }

    if let Some(extension) = &document.format.extension {
        tantivy_doc.add_text(fields.extension, extension);
    }

    if let Some(primary_source) = &document.source.primary_source {
        tantivy_doc.add_text(fields.primary_source, primary_source);
    }

    if let Some(source_rank) = document
        .ranking_hints
        .as_ref()
        .and_then(|ranking_hints| ranking_hints.source_rank)
    {
        tantivy_doc.add_i64(fields.source_rank, source_rank);
    }
    tantivy_doc
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tantivy::Index;
    use tantivy::collector::TopDocs;
    use tantivy::query::QueryParser;

    use crate::corpus::{
        BibliographicMetadata, FormatMetadata, NormalizedDocument, RankingHints, SourceProvenance,
    };
    use crate::query::SearchFilters;

    use super::{
        BuildDocumentLexicalIndexOptions, DocumentLexicalIndex, DocumentLexicalIndexBuilder,
        LexicalAlias, alias_title_pair_terms, document_lexical_schema, domain_title_queries,
        lexical_query_aliases, significant_lexical_query,
    };

    fn unique_temp_dir(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-index-test-{name}-{nonce}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn document_with_title(record_id: &str, title: &str) -> NormalizedDocument {
        NormalizedDocument {
            document_id: format!("aa:{record_id}"),
            source: SourceProvenance {
                adapter: "aa".into(),
                record_id: record_id.into(),
                namespace: "aa".into(),
                primary_source: None,
                record_kind_hint: None,
            },
            identifiers: vec![],
            bibliographic: BibliographicMetadata {
                title: Some(title.into()),
                authors_display: None,
                authors: vec![],
                publisher_or_venue: None,
                edition: None,
                subjects: vec![],
                description: None,
                year: None,
                language_codes: vec![],
                document_kind_hint: None,
            },
            format: FormatMetadata {
                extension: None,
                content_type: None,
                filesize_bytes: None,
                original_filename: None,
                cover_url: None,
            },
            source_hints: None,
            ranking_hints: None,
        }
    }

    #[test]
    fn schema_indexes_only_retrieval_and_filter_fields() {
        let schema = document_lexical_schema();
        let field_names = schema
            .schema
            .fields()
            .map(|(_, entry)| entry.name())
            .collect::<Vec<_>>();
        assert_eq!(
            field_names,
            vec![
                "source_record_id",
                "title_text",
                "authors_text",
                "authors_display",
                "subjects_text",
                "description_text",
                "publisher_or_venue_text",
                "edition_text",
                "year",
                "language_codes",
                "extension",
                "primary_source",
                "source_rank",
            ]
        );

        for field in [
            schema.fields.source_record_id,
            schema.fields.authors_display,
            schema.fields.primary_source,
            schema.fields.source_rank,
        ] {
            let entry = schema.schema.get_field_entry(field);
            assert!(entry.is_stored());
            assert!(!entry.is_indexed());
            assert!(!entry.is_fast());
        }

        for field in [
            schema.fields.title_text,
            schema.fields.authors_text,
            schema.fields.subjects_text,
            schema.fields.description_text,
            schema.fields.publisher_or_venue_text,
            schema.fields.edition_text,
            schema.fields.language_codes,
            schema.fields.extension,
        ] {
            let entry = schema.schema.get_field_entry(field);
            assert!(entry.is_indexed());
            assert!(!entry.is_fast());
        }

        let year = schema.schema.get_field_entry(schema.fields.year);
        assert!(year.is_indexed());
        assert!(year.is_stored());
        assert!(!year.is_fast());
        assert!(!year.has_fieldnorms());
    }

    #[test]
    fn rejects_an_incompatible_index_schema() {
        let root = unique_temp_dir("incompatible-schema");
        let index_dir = root.join("index");
        fs::create_dir_all(&index_dir).unwrap();

        let mut schema = tantivy::schema::Schema::builder();
        schema.add_text_field("obsolete", tantivy::schema::STRING);
        Index::create_in_dir(&index_dir, schema.build()).unwrap();

        let error = DocumentLexicalIndex::open(&index_dir)
            .err()
            .expect("incompatible schema should be rejected")
            .to_string();
        assert!(error.contains("arcana source aa reindex"));

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn builds_searchable_tantivy_index_from_documents() {
        let root = unique_temp_dir("tantivy-build");
        let index_dir = root.join("index");
        fs::create_dir_all(&index_dir).unwrap();

        let document = NormalizedDocument {
            document_id: "aa:123".into(),
            source: SourceProvenance {
                adapter: "aa".into(),
                record_id: "123".into(),
                namespace: "aa".into(),
                primary_source: Some("libgen".into()),
                record_kind_hint: None,
            },
            identifiers: vec![],
            bibliographic: BibliographicMetadata {
                title: Some("Causal Inference for Search".into()),
                authors_display: Some("A. Author".into()),
                authors: vec!["A. Author".into()],
                publisher_or_venue: Some("Example Press".into()),
                edition: None,
                subjects: vec!["information retrieval".into()],
                description: Some("ranking and causal inference".into()),
                year: Some(2024),
                language_codes: vec!["en".into()],
                document_kind_hint: Some("book".into()),
            },
            format: FormatMetadata {
                extension: Some("pdf".into()),
                content_type: Some("book_nonfiction".into()),
                filesize_bytes: None,
                original_filename: None,
                cover_url: None,
            },
            source_hints: None,
            ranking_hints: Some(RankingHints {
                source_rank: Some(10),
            }),
        };
        let indexed = {
            let mut builder = DocumentLexicalIndexBuilder::create(
                &index_dir,
                BuildDocumentLexicalIndexOptions {
                    jobs: None,
                    writer_threads: Some(1),
                    writer_memory_bytes: 64 * 1024 * 1024,
                },
            )
            .unwrap();
            builder.add_document(&document).unwrap();
            builder.finish().unwrap()
        };
        assert_eq!(indexed, 1);

        let schema = document_lexical_schema();
        let index = Index::open_in_dir(&index_dir).unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let query_parser = QueryParser::for_index(
            &index,
            vec![schema.fields.title_text, schema.fields.description_text],
        );
        let query = query_parser.parse_query("causal").unwrap();
        let docs = searcher.search(&query, &TopDocs::with_limit(5)).unwrap();
        assert_eq!(docs.len(), 1);

        let index = DocumentLexicalIndex::open(&index_dir).unwrap();
        let results = index
            .search(
                "causal",
                &SearchFilters {
                    language: Some("en".into()),
                    extension: Some("pdf".into()),
                    year: Some(2024),
                    limit: 5,
                },
            )
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].document_id, "aa:123");
        assert_eq!(results[0].primary_source.as_deref(), Some("libgen"));
        assert_eq!(results[0].score_base_rank, Some(10));

        let wrong_year = index
            .search(
                "causal",
                &SearchFilters {
                    language: None,
                    extension: None,
                    year: Some(2023),
                    limit: 5,
                },
            )
            .unwrap();
        assert!(wrong_year.is_empty());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn ranking_boosts_do_not_expand_the_parsed_query_match_set() {
        let root = unique_temp_dir("query-semantics");
        let index_dir = root.join("index");
        fs::create_dir_all(&index_dir).unwrap();

        let mut builder = DocumentLexicalIndexBuilder::create(
            &index_dir,
            BuildDocumentLexicalIndexOptions {
                jobs: None,
                writer_threads: Some(1),
                writer_memory_bytes: 64 * 1024 * 1024,
            },
        )
        .unwrap();
        for document in [
            document_with_title("excluded", "Rust Python Handbook"),
            document_with_title("included", "Rust Handbook"),
            document_with_title("non-phrase", "Large Practical Language Models"),
        ] {
            builder.add_document(&document).unwrap();
        }
        builder.finish().unwrap();

        let filters = SearchFilters {
            language: None,
            extension: None,
            year: None,
            limit: 10,
        };
        let index = DocumentLexicalIndex::open(&index_dir).unwrap();
        let excluded = index.search("rust -python", &filters).unwrap();
        assert_eq!(
            excluded
                .iter()
                .map(|result| result.document_id.as_str())
                .collect::<Vec<_>>(),
            vec!["aa:included"]
        );

        let phrase = index.search("\"large language models\"", &filters).unwrap();
        assert!(phrase.is_empty());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn significant_query_terms_drop_stopwords_and_edition_noise() {
        assert_eq!(
            significant_lexical_query("statistical rethinking second edition"),
            vec!["statistical", "rethinking"]
        );
        assert_eq!(
            significant_lexical_query("build a large language model from scratch"),
            vec!["build", "large", "language", "model", "scratch"]
        );
    }

    #[test]
    fn significant_query_terms_keep_ai_acronym_despite_french_stopwords() {
        assert_eq!(
            significant_lexical_query("ai agents tools workflows"),
            vec!["agents", "tools", "workflows", "ai"]
        );
    }

    #[test]
    fn lexical_query_aliases_cover_bibliographic_domain_terms() {
        assert_eq!(
            lexical_query_aliases(&significant_lexical_query(
                "postgres performance administration sql"
            )),
            vec![LexicalAlias {
                term: "postgresql",
                boost: 0.75,
            }]
        );
        assert_eq!(
            lexical_query_aliases(&significant_lexical_query(
                "reinforcement learning from human feedback"
            )),
            vec![LexicalAlias {
                term: "rlhf",
                boost: 3.0,
            }]
        );
    }

    #[test]
    fn postgres_alias_pair_terms_ignore_generic_sql_terms() {
        assert_eq!(
            alias_title_pair_terms(
                "postgresql",
                &significant_lexical_query("postgres performance administration sql")
            ),
            vec!["performance", "administration"]
        );
    }

    #[test]
    fn domain_title_queries_cover_multiword_subject_heads() {
        assert_eq!(
            domain_title_queries(&significant_lexical_query("ai agents tools workflows")),
            vec!["ai agents"]
        );
    }
}
