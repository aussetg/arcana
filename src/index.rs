use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use rayon::prelude::*;
use tantivy::collector::TopDocs;
use tantivy::query::{AllQuery, BooleanQuery, Occur, Query, QueryParser, RangeQuery, TermQuery};
use tantivy::schema::{FAST, INDEXED, STORED, STRING, Schema, SchemaBuilder, TEXT, Value};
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
const INDEX_BUILD_READER_CAPACITY_BYTES: usize = 1024 * 1024;
const INDEX_BUILD_BATCH_SIZE: usize = 1_024;
const INDEX_BUILD_PROGRESS_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
pub struct BuildDocumentLexicalIndexOptions {
    pub jobs: Option<usize>,
    pub writer_threads: Option<usize>,
    pub writer_memory_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct DocumentLexicalFields {
    pub document_id: tantivy::schema::Field,
    pub source_adapter: tantivy::schema::Field,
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
    pub content_type: tantivy::schema::Field,
    pub primary_source: tantivy::schema::Field,
    pub document_kind_hint: tantivy::schema::Field,
    pub source_rank: tantivy::schema::Field,
    pub isbn10: tantivy::schema::Field,
    pub isbn13: tantivy::schema::Field,
    pub doi: tantivy::schema::Field,
    pub md5: tantivy::schema::Field,
    pub oclc: tantivy::schema::Field,
    pub ol: tantivy::schema::Field,
    pub zlib: tantivy::schema::Field,
}

#[derive(Debug, Clone)]
pub struct DocumentLexicalSchema {
    pub schema: Schema,
    pub fields: DocumentLexicalFields,
}

pub fn document_lexical_schema() -> DocumentLexicalSchema {
    let mut builder = SchemaBuilder::default();

    let document_id = builder.add_text_field("document_id", STRING | STORED);
    let source_adapter = builder.add_text_field("source_adapter", STRING | STORED);
    let source_record_id = builder.add_text_field("source_record_id", STRING | STORED);

    let title_text = builder.add_text_field("title_text", TEXT | STORED);
    let authors_text = builder.add_text_field("authors_text", TEXT);
    let authors_display = builder.add_text_field("authors_display", STORED);
    let subjects_text = builder.add_text_field("subjects_text", TEXT);
    let description_text = builder.add_text_field("description_text", TEXT);
    let publisher_or_venue_text = builder.add_text_field("publisher_or_venue_text", TEXT | STORED);
    let edition_text = builder.add_text_field("edition_text", TEXT);

    let year = builder.add_i64_field("year", INDEXED | FAST | STORED);
    let language_codes = builder.add_text_field("language_codes", STRING | STORED);
    let extension = builder.add_text_field("extension", STRING | STORED);
    let content_type = builder.add_text_field("content_type", STRING | STORED);
    let primary_source = builder.add_text_field("primary_source", STRING | STORED);
    let document_kind_hint = builder.add_text_field("document_kind_hint", STRING | STORED);
    let source_rank = builder.add_i64_field("source_rank", INDEXED | FAST | STORED);

    let isbn10 = builder.add_text_field("isbn10", STRING);
    let isbn13 = builder.add_text_field("isbn13", STRING);
    let doi = builder.add_text_field("doi", STRING);
    let md5 = builder.add_text_field("md5", STRING);
    let oclc = builder.add_text_field("oclc", STRING);
    let ol = builder.add_text_field("ol", STRING);
    let zlib = builder.add_text_field("zlib", STRING);

    let schema = builder.build();

    DocumentLexicalSchema {
        schema,
        fields: DocumentLexicalFields {
            document_id,
            source_adapter,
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
            content_type,
            primary_source,
            document_kind_hint,
            source_rank,
            isbn10,
            isbn13,
            doi,
            md5,
            oclc,
            ol,
            zlib,
        },
    }
}

pub fn build_document_lexical_index(
    index_dir: &Path,
    snapshots: &[&Path],
    options: BuildDocumentLexicalIndexOptions,
) -> Result<usize> {
    let schema = document_lexical_schema();
    let index = Index::create_in_dir(index_dir, schema.schema.clone())?;
    let jobs = options.jobs.unwrap_or_else(default_build_job_count);
    let writer_threads = options.writer_threads.unwrap_or_else(|| jobs.max(1));
    let writer_memory_bytes = options.writer_memory_bytes;
    let mut writer = index.writer_with_num_threads(writer_threads, writer_memory_bytes)?;
    let progress = Arc::new(IndexBuildProgress::new(snapshots.len()));
    let reporter = IndexBuildProgressReporter::spawn(progress.clone());
    let (sender, receiver) = sync_channel::<IndexBatch>(jobs.max(1) * 2);
    let snapshot_paths: Vec<PathBuf> = snapshots.iter().map(|path| path.to_path_buf()).collect();
    let producer_fields = schema.fields.clone();
    let producer_progress = progress.clone();

    eprintln!(
        "index build: snapshots={} jobs={} writer_threads={} writer_memory_mb={}",
        snapshot_paths.len(),
        jobs,
        writer_threads,
        writer_memory_bytes / (1024 * 1024),
    );

    let producer = thread::spawn(move || -> Result<()> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(jobs)
            .build()
            .context("failed to build index snapshot worker pool")?;

        let result = pool.install(|| {
            snapshot_paths.par_iter().enumerate().try_for_each_with(
                sender,
                |sender, (snapshot_index, snapshot_path)| {
                    send_snapshot_batches(
                        &producer_fields,
                        snapshot_index,
                        snapshot_path,
                        sender,
                        &producer_progress,
                    )
                },
            )
        });

        producer_progress.finish_parsing();
        result
    });

    let mut document_count = 0usize;

    for batch in receiver {
        for document in batch.documents {
            writer.add_document(document)?;
        }
        document_count += batch.document_count;
        progress.add_indexed(batch.document_count);
    }

    producer
        .join()
        .map_err(|_| anyhow::anyhow!("index build producer thread panicked"))??;

    eprintln!("index build: committing index segments");
    writer.commit()?;
    progress.finish();
    reporter.join();
    Ok(document_count)
}

pub fn search_document_lexical_index(
    index_dir: &Path,
    raw_query: &str,
    filters: &SearchFilters,
) -> Result<Vec<SearchResult>> {
    let schema = document_lexical_schema();
    let index = Index::open_in_dir(index_dir)
        .with_context(|| format!("failed to open Tantivy index in {}", index_dir.display()))?;
    let reader = index.reader()?;

    let query_parser = QueryParser::for_index(
        &index,
        vec![
            schema.fields.title_text,
            schema.fields.authors_text,
            schema.fields.subjects_text,
            schema.fields.description_text,
            schema.fields.publisher_or_venue_text,
            schema.fields.edition_text,
        ],
    );
    let mut query_parser = query_parser;
    query_parser.set_field_boost(schema.fields.title_text, TITLE_BOOST);
    query_parser.set_field_boost(schema.fields.authors_text, AUTHORS_BOOST);
    query_parser.set_field_boost(schema.fields.subjects_text, SUBJECTS_BOOST);
    query_parser.set_field_boost(schema.fields.description_text, DESCRIPTION_BOOST);
    query_parser.set_field_boost(
        schema.fields.publisher_or_venue_text,
        PUBLISHER_OR_VENUE_BOOST,
    );
    query_parser.set_field_boost(schema.fields.edition_text, EDITION_BOOST);
    let query = query_parser.parse_query(raw_query)?;

    collect_search_results(&schema.fields, &reader, Box::new(query), filters)
}

pub fn search_document_lexical_exact(
    index_dir: &Path,
    kinds: &[&str],
    value: &str,
    filters: &SearchFilters,
) -> Result<Vec<SearchResult>> {
    let value = value.trim();
    if value.is_empty() {
        bail!("exact lookup value is empty");
    }

    let schema = document_lexical_schema();
    let index = Index::open_in_dir(index_dir)
        .with_context(|| format!("failed to open Tantivy index in {}", index_dir.display()))?;
    let reader = index.reader()?;
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();

    for kind in kinds {
        let Some(normalized) = crate::corpus::normalize_identifier_value(kind, value) else {
            continue;
        };
        let Some(field) = exact_field_for_kind(&schema.fields, kind) else {
            continue;
        };
        let term = Term::from_field_text(field, &normalized);
        clauses.push((
            Occur::Should,
            Box::new(TermQuery::new(
                term,
                tantivy::schema::IndexRecordOption::Basic,
            )),
        ));
    }

    if clauses.is_empty() {
        return Ok(Vec::new());
    }

    collect_search_results(
        &schema.fields,
        &reader,
        Box::new(BooleanQuery::new(clauses)),
        filters,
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
            Box::new(RangeQuery::new_i64_bounds(
                "year".to_string(),
                std::ops::Bound::Included(year as i64),
                std::ops::Bound::Included(year as i64),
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
    let document_id = first_text(&document, fields.document_id)
        .unwrap_or_else(|| format!("aa:{source_record_id}"));

    Ok(SearchResult {
        document_id,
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

fn exact_field_for_kind(
    fields: &DocumentLexicalFields,
    kind: &str,
) -> Option<tantivy::schema::Field> {
    match kind {
        "isbn10" => Some(fields.isbn10),
        "isbn13" => Some(fields.isbn13),
        "doi" => Some(fields.doi),
        "md5" => Some(fields.md5),
        "oclc" => Some(fields.oclc),
        "ol" => Some(fields.ol),
        "zlib" => Some(fields.zlib),
        _ => None,
    }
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

fn send_snapshot_batches(
    fields: &DocumentLexicalFields,
    snapshot_index: usize,
    snapshot_path: &Path,
    sender: &mut SyncSender<IndexBatch>,
    progress: &Arc<IndexBuildProgress>,
) -> Result<()> {
    let file = File::open(snapshot_path)
        .with_context(|| format!("failed to open {}", snapshot_path.display()))?;
    let mut reader = BufReader::with_capacity(INDEX_BUILD_READER_CAPACITY_BYTES, file);
    let mut documents = Vec::with_capacity(INDEX_BUILD_BATCH_SIZE);
    let mut line = Vec::new();
    let mut line_number = 0usize;
    let mut total_documents = 0usize;

    loop {
        line.clear();
        let bytes_read = reader
            .read_until(b'\n', &mut line)
            .with_context(|| format!("failed to read {}", snapshot_path.display()))?;

        if bytes_read == 0 {
            break;
        }

        line_number += 1;
        let Some(trimmed) = trim_ascii_whitespace_mut(&mut line) else {
            continue;
        };

        let document: NormalizedDocument = serde_json::from_slice(trimmed).with_context(|| {
            format!(
                "failed to parse normalized document {} line {}",
                snapshot_path.display(),
                line_number + 1
            )
        })?;

        documents.push(to_tantivy_document(fields, &document));
        total_documents += 1;

        if documents.len() >= INDEX_BUILD_BATCH_SIZE {
            progress.add_parsed(documents.len());
            sender
                .send(IndexBatch {
                    documents: std::mem::take(&mut documents),
                    document_count: INDEX_BUILD_BATCH_SIZE,
                })
                .with_context(|| {
                    format!(
                        "failed to send prepared index batch for {}",
                        snapshot_path.display()
                    )
                })?;
            documents = Vec::with_capacity(INDEX_BUILD_BATCH_SIZE);
        }
    }

    if !documents.is_empty() {
        progress.add_parsed(documents.len());
        sender
            .send(IndexBatch {
                document_count: documents.len(),
                documents,
            })
            .with_context(|| {
                format!(
                    "failed to send prepared index batch for {}",
                    snapshot_path.display()
                )
            })?;
    }

    progress.mark_snapshot_complete(snapshot_index, total_documents);
    Ok(())
}

fn default_build_job_count() -> usize {
    thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
}

fn trim_ascii_whitespace_mut(bytes: &mut Vec<u8>) -> Option<&mut [u8]> {
    let start = bytes.iter().position(|byte| !byte.is_ascii_whitespace())?;
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|index| index + 1)?;
    Some(&mut bytes[start..end])
}

struct IndexBatch {
    documents: Vec<TantivyDocument>,
    document_count: usize,
}

struct IndexBuildProgress {
    total_snapshots: usize,
    completed_snapshots: AtomicUsize,
    parsed_documents: AtomicUsize,
    indexed_documents: AtomicUsize,
    finished_parsing: AtomicBool,
    finished: AtomicBool,
    started_at: Instant,
}

impl IndexBuildProgress {
    fn new(total_snapshots: usize) -> Self {
        Self {
            total_snapshots,
            completed_snapshots: AtomicUsize::new(0),
            parsed_documents: AtomicUsize::new(0),
            indexed_documents: AtomicUsize::new(0),
            finished_parsing: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            started_at: Instant::now(),
        }
    }

    fn add_parsed(&self, documents: usize) {
        self.parsed_documents
            .fetch_add(documents, Ordering::Relaxed);
    }

    fn add_indexed(&self, documents: usize) {
        self.indexed_documents
            .fetch_add(documents, Ordering::Relaxed);
    }

    fn mark_snapshot_complete(&self, _snapshot_index: usize, _documents: usize) {
        self.completed_snapshots.fetch_add(1, Ordering::Relaxed);
    }

    fn finish_parsing(&self) {
        self.finished_parsing.store(true, Ordering::Relaxed);
    }

    fn finish(&self) {
        self.finished.store(true, Ordering::Relaxed);
    }
}

struct IndexBuildProgressReporter {
    handle: Option<thread::JoinHandle<()>>,
}

impl IndexBuildProgressReporter {
    fn spawn(progress: Arc<IndexBuildProgress>) -> Self {
        let handle = thread::spawn(move || {
            let mut last_snapshots = 0usize;
            let mut last_parsed = 0usize;
            let mut last_indexed = 0usize;

            loop {
                thread::park_timeout(INDEX_BUILD_PROGRESS_INTERVAL);

                let completed_snapshots = progress.completed_snapshots.load(Ordering::Relaxed);
                let parsed_documents = progress.parsed_documents.load(Ordering::Relaxed);
                let indexed_documents = progress.indexed_documents.load(Ordering::Relaxed);
                let finished_parsing = progress.finished_parsing.load(Ordering::Relaxed);
                let finished = progress.finished.load(Ordering::Relaxed);

                if finished
                    || completed_snapshots != last_snapshots
                    || parsed_documents != last_parsed
                    || indexed_documents != last_indexed
                {
                    let elapsed = progress.started_at.elapsed();
                    let parse_rate = parsed_documents as f64 / elapsed.as_secs_f64().max(0.001);
                    let index_rate = indexed_documents as f64 / elapsed.as_secs_f64().max(0.001);
                    eprintln!(
                        "index progress: snapshots={}/{} parsed={} indexed={} parse_rate={:.0} docs/s index_rate={:.0} docs/s elapsed={}",
                        completed_snapshots,
                        progress.total_snapshots,
                        parsed_documents,
                        indexed_documents,
                        parse_rate,
                        index_rate,
                        format_elapsed(elapsed),
                    );
                    last_snapshots = completed_snapshots;
                    last_parsed = parsed_documents;
                    last_indexed = indexed_documents;
                }

                if finished {
                    break;
                }

                if finished_parsing && completed_snapshots == progress.total_snapshots {
                    // continue reporting until commit finishes
                }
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

fn to_tantivy_document(
    fields: &DocumentLexicalFields,
    document: &NormalizedDocument,
) -> TantivyDocument {
    let mut tantivy_doc = doc!(
        fields.document_id => document.document_id.clone(),
        fields.source_adapter => document.source.adapter.clone(),
        fields.source_record_id => document.source.record_id.clone(),
    );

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

    if let Some(document_kind_hint) = &document.bibliographic.document_kind_hint {
        tantivy_doc.add_text(fields.document_kind_hint, document_kind_hint);
    }

    if let Some(extension) = &document.format.extension {
        tantivy_doc.add_text(fields.extension, extension);
    }

    if let Some(content_type) = &document.format.content_type {
        tantivy_doc.add_text(fields.content_type, content_type);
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

    for identifier in &document.identifiers {
        let field = match identifier.kind.as_str() {
            "isbn10" => Some(fields.isbn10),
            "isbn13" => Some(fields.isbn13),
            "doi" => Some(fields.doi),
            "md5" => Some(fields.md5),
            "oclc" => Some(fields.oclc),
            "ol" => Some(fields.ol),
            "zlib" => Some(fields.zlib),
            _ => None,
        };

        if let Some(field) = field {
            tantivy_doc.add_text(field, &identifier.normalized_value);
        }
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

    use super::{
        BuildDocumentLexicalIndexOptions, build_document_lexical_index, document_lexical_schema,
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

    #[test]
    fn builds_searchable_tantivy_index_from_snapshot() {
        let root = unique_temp_dir("tantivy-build");
        let snapshot = root.join("part-00000.ndjson");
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
        fs::write(
            &snapshot,
            format!("{}\n", serde_json::to_string(&document).unwrap()),
        )
        .unwrap();

        let indexed = build_document_lexical_index(
            &index_dir,
            &[snapshot.as_path()],
            BuildDocumentLexicalIndexOptions {
                jobs: Some(1),
                writer_threads: Some(1),
                writer_memory_bytes: 64 * 1024 * 1024,
            },
        )
        .unwrap();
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

        let _ = fs::remove_dir_all(root);
    }
}
