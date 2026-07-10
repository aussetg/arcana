use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use arcana::config::compact_tilde_path;
use arcana::model::SearchResult;
use arcana::query::{SearchFilters, SearchQueryMode, SearchSelection, parse_search_query};
use clap::Parser;
use serde::{Deserialize, Serialize};

#[derive(Debug, Parser)]
struct Args {
    #[arg(
        long,
        value_name = "PATH",
        help = "Tantivy index directory override (defaults to the live AA index from config)"
    )]
    index_path: Option<PathBuf>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Corpus directory override for exact queries (defaults to the live AA corpus from config)"
    )]
    corpus_path: Option<PathBuf>,

    #[arg(long, value_name = "PATH")]
    queries: PathBuf,

    #[arg(long, default_value_t = 5)]
    repeats: usize,

    #[arg(long, default_value_t = 1)]
    warmup: usize,

    #[arg(long, value_delimiter = ',', default_value = "1,3,5,10")]
    hit_ks: Vec<usize>,

    #[arg(
        long,
        help = "Exit non-zero when any quality case misses the largest hit@k"
    )]
    fail_on_miss: bool,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

#[derive(Debug, Deserialize)]
struct QueryCorpus {
    version: u32,
    cases: Vec<QueryCase>,
}

#[derive(Debug, Deserialize)]
struct QueryCase {
    name: String,
    query: String,
    #[serde(default)]
    filters: QueryFilters,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    expected_any_document_ids: Vec<String>,
    #[serde(default)]
    notes: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct QueryFilters {
    language: Option<String>,
    extension: Option<String>,
    year: Option<i32>,
}

#[derive(Debug, Serialize)]
struct BenchReport {
    report_version: u32,
    kind: &'static str,
    target: BenchTargetReport,
    query_path: String,
    repeats: usize,
    warmup: usize,
    hit_ks: Vec<usize>,
    totals: BenchTotals,
    cases: Vec<CaseReport>,
}

#[derive(Debug, Serialize)]
struct BenchTargetReport {
    mode: &'static str,
    label: String,
}

#[derive(Debug, Serialize)]
struct BenchTotals {
    case_count: usize,
    quality_case_count: usize,
    total_timed_runs: usize,
    latency_ms: LatencyStats,
    hits: BTreeMap<String, HitSummary>,
}

#[derive(Debug, Serialize)]
struct CaseReport {
    name: String,
    query_mode: SearchQueryMode,
    query: String,
    limit: usize,
    result_count: usize,
    top_hits: Vec<TopHitReport>,
    expected_any_document_ids: Vec<String>,
    best_expected_rank: Option<usize>,
    hits: BTreeMap<String, bool>,
    latency_ms: LatencyStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    notes: Option<String>,
}

#[derive(Debug, Serialize)]
struct TopHitReport {
    document_id: String,
    aa_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    bm25_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_rank: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    author: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    year: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    extension: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publisher: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_source: Option<String>,
}

#[derive(Debug, Serialize)]
struct HitSummary {
    hits: usize,
    total: usize,
    ratio: f64,
}

#[derive(Debug, Serialize)]
struct LatencyStats {
    mean: f64,
    p50: f64,
    p95: f64,
    min: f64,
    max: f64,
}

struct SearchTarget {
    lexical_index: arcana::index::DocumentLexicalIndex,
    corpus: arcana::store::Corpus,
    label: String,
    _publication_lock: Option<arcana::workspace::SourcePublicationLock>,
}

fn default_limit() -> usize {
    10
}

fn main() -> Result<()> {
    let args = Args::parse();

    if args.repeats == 0 {
        bail!("--repeats must be greater than zero");
    }

    let mut hit_ks = args.hit_ks;
    if hit_ks.is_empty() {
        bail!("--hit-ks must not be empty");
    }
    hit_ks.sort_unstable();
    hit_ks.dedup();

    let corpus: QueryCorpus = serde_json::from_slice(
        &fs::read(&args.queries)
            .with_context(|| format!("failed to read {}", args.queries.display()))?,
    )
    .with_context(|| format!("failed to parse {}", args.queries.display()))?;

    if corpus.version != 1 {
        bail!("unsupported query corpus version: {}", corpus.version);
    }

    let target = open_target(args.index_path.clone(), args.corpus_path.clone())?;

    let mut case_reports = Vec::with_capacity(corpus.cases.len());
    let mut all_latencies = Vec::new();
    let mut quality_case_count = 0usize;
    let mut hit_counts = BTreeMap::<usize, usize>::new();

    for case in corpus.cases {
        if case.limit == 0 {
            bail!("case `{}` has limit=0", case.name);
        }

        let selection = parse_search_query(&case.query)
            .with_context(|| format!("case `{}` has an invalid query", case.name))?;
        let filters = SearchFilters {
            language: case.filters.language.clone(),
            extension: case.filters.extension.clone(),
            year: case.filters.year,
            limit: case.limit,
        };

        for _ in 0..args.warmup {
            let _ = execute_case(&target, &selection, &filters)?;
        }

        let mut durations = Vec::with_capacity(args.repeats);
        let mut final_results = None;

        for _ in 0..args.repeats {
            let started_at = Instant::now();
            let results = execute_case(&target, &selection, &filters)?;
            durations.push(started_at.elapsed());
            final_results = Some(results);
        }

        let results = final_results.expect("timed repeats must produce results");
        all_latencies.extend(durations.iter().copied());

        let expected_set = case
            .expected_any_document_ids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let best_expected_rank = if expected_set.is_empty() {
            None
        } else {
            quality_case_count += 1;
            best_rank(&results, &expected_set)
        };

        let mut hits = BTreeMap::new();
        for k in &hit_ks {
            let hit = best_expected_rank.is_some_and(|rank| rank <= *k);
            if !expected_set.is_empty() && hit {
                *hit_counts.entry(*k).or_default() += 1;
            }
            hits.insert(format!("hit@{k}"), hit);
        }

        case_reports.push(CaseReport {
            name: case.name,
            query_mode: selection.mode(),
            query: case.query,
            limit: case.limit,
            result_count: results.len(),
            top_hits: results.iter().take(10).map(top_hit_report).collect(),
            expected_any_document_ids: case.expected_any_document_ids,
            best_expected_rank,
            hits,
            latency_ms: latency_stats_ms(&durations),
            notes: case.notes,
        });
    }

    let mut hit_summaries = BTreeMap::new();
    for k in &hit_ks {
        let hits = *hit_counts.get(k).unwrap_or(&0);
        let total = quality_case_count;
        let ratio = if total == 0 {
            0.0
        } else {
            hits as f64 / total as f64
        };
        hit_summaries.insert(format!("hit@{k}"), HitSummary { hits, total, ratio });
    }

    let report = BenchReport {
        report_version: 2,
        kind: "search_bench_report",
        target: BenchTargetReport {
            mode: "tantivy_workspace",
            label: target.label.clone(),
        },
        query_path: args.queries.display().to_string(),
        repeats: args.repeats,
        warmup: args.warmup,
        hit_ks: hit_ks.clone(),
        totals: BenchTotals {
            case_count: case_reports.len(),
            quality_case_count,
            total_timed_runs: all_latencies.len(),
            latency_ms: latency_stats_ms(&all_latencies),
            hits: hit_summaries,
        },
        cases: case_reports,
    };

    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_text_report(&report);
    }

    if args.fail_on_miss {
        let largest_k = *hit_ks.iter().max().expect("hit ks is non-empty");
        let missed = report
            .cases
            .iter()
            .filter(|case| !case.expected_any_document_ids.is_empty())
            .any(|case| !case.hits[&format!("hit@{largest_k}")]);
        if missed {
            bail!("one or more quality cases missed hit@{largest_k}");
        }
    }

    Ok(())
}

fn open_target(index_path: Option<PathBuf>, corpus_path: Option<PathBuf>) -> Result<SearchTarget> {
    let config = arcana::config::resolve()?;
    let uses_live_target = index_path.is_none() || corpus_path.is_none();
    let publication_lock = uses_live_target
        .then(|| {
            arcana::workspace::acquire_source_publication_read_lock(&config.state_path(), "aa")
        })
        .transpose()?;
    let index_dir = index_path.unwrap_or_else(|| {
        arcana::workspace::source_live_index_dir(
            &config.index_store_path(),
            "aa",
            "tantivy",
            "document_lexical",
        )
    });
    if !index_dir.exists() {
        bail!("index directory does not exist: {}", index_dir.display());
    }

    let corpus_path = corpus_path.unwrap_or_else(|| {
        arcana::workspace::source_live_corpus_dir(&config.corpus_store_path(), "aa")
    });
    if !corpus_path.exists() {
        bail!("corpus directory does not exist: {}", corpus_path.display());
    }

    let label = format!(
        "index={} corpus={}",
        compact_tilde_path(&index_dir),
        compact_tilde_path(&corpus_path)
    );
    let lexical_index = arcana::index::DocumentLexicalIndex::open(&index_dir)?;
    let corpus = arcana::store::Corpus::open(&corpus_path)?;

    Ok(SearchTarget {
        lexical_index,
        corpus,
        label,
        _publication_lock: publication_lock,
    })
}

fn execute_case(
    target: &SearchTarget,
    selection: &SearchSelection,
    filters: &SearchFilters,
) -> Result<Vec<SearchResult>> {
    match selection {
        SearchSelection::Keyword(query) => target.lexical_index.search(query, filters),
        SearchSelection::Exact { kinds, value, .. } => {
            let mut documents = target.corpus.read_documents_by_identifier(kinds, value)?;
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
    }
}

fn matches_filters(document: &arcana::corpus::NormalizedDocument, filters: &SearchFilters) -> bool {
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

fn source_rank(document: &arcana::corpus::NormalizedDocument) -> i64 {
    document
        .ranking_hints
        .as_ref()
        .and_then(|hints| hints.source_rank)
        .unwrap_or(i64::MIN)
}

fn search_result_from_document(document: arcana::corpus::NormalizedDocument) -> SearchResult {
    SearchResult {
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

fn best_rank(results: &[SearchResult], expected: &BTreeSet<String>) -> Option<usize> {
    results
        .iter()
        .position(|result| expected.contains(&result.document_id))
        .map(|index| index + 1)
}

fn top_hit_report(result: &SearchResult) -> TopHitReport {
    TopHitReport {
        document_id: result.document_id.clone(),
        aa_id: result.aa_id.clone(),
        bm25_score: result.bm25_score,
        source_rank: result.score_base_rank,
        title: result.title.clone(),
        author: result.author.clone(),
        year: result.year,
        language: result.language.clone(),
        extension: result.extension.clone(),
        publisher: result.publisher.clone(),
        primary_source: result.primary_source.clone(),
    }
}

fn latency_stats_ms(durations: &[Duration]) -> LatencyStats {
    if durations.is_empty() {
        return LatencyStats {
            mean: 0.0,
            p50: 0.0,
            p95: 0.0,
            min: 0.0,
            max: 0.0,
        };
    }

    let mut sorted = durations.to_vec();
    sorted.sort_unstable();

    let mean = sorted.iter().map(Duration::as_secs_f64).sum::<f64>() * 1000.0 / sorted.len() as f64;

    LatencyStats {
        mean,
        p50: duration_ms(sorted[percentile_index(sorted.len(), 50)]),
        p95: duration_ms(sorted[percentile_index(sorted.len(), 95)]),
        min: duration_ms(sorted[0]),
        max: duration_ms(*sorted.last().expect("non-empty durations")),
    }
}

fn percentile_index(len: usize, percentile: usize) -> usize {
    let rank = (len * percentile).div_ceil(100);
    rank.saturating_sub(1).min(len.saturating_sub(1))
}

fn duration_ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn print_text_report(report: &BenchReport) {
    println!(
        "search bench: target={} queries={} repeats={} warmup={}",
        report.target.label, report.query_path, report.repeats, report.warmup,
    );
    println!(
        "totals: cases={} quality_cases={} timed_runs={} latency_mean={:.3}ms p50={:.3}ms p95={:.3}ms",
        report.totals.case_count,
        report.totals.quality_case_count,
        report.totals.total_timed_runs,
        report.totals.latency_ms.mean,
        report.totals.latency_ms.p50,
        report.totals.latency_ms.p95,
    );

    if report.totals.quality_case_count > 0 {
        for k in &report.hit_ks {
            let name = format!("hit@{k}");
            let summary = &report.totals.hits[&name];
            println!(
                "{}: {}/{} ({:.1}%)",
                name,
                summary.hits,
                summary.total,
                summary.ratio * 100.0,
            );
        }
    }

    println!();
    for case in &report.cases {
        let quality = if case.expected_any_document_ids.is_empty() {
            "quality=n/a".to_string()
        } else if let Some(rank) = case.best_expected_rank {
            format!("best_rank={rank}")
        } else {
            "best_rank=miss".to_string()
        };

        println!(
            "- {} [{}] query={:?} results={} {} latency_mean={:.3}ms p95={:.3}ms top={}",
            case.name,
            mode_name(case.query_mode),
            case.query,
            case.result_count,
            quality,
            case.latency_ms.mean,
            case.latency_ms.p95,
            top_hit_labels(&case.top_hits),
        );
    }
}

fn top_hit_labels(top_hits: &[TopHitReport]) -> String {
    top_hits
        .iter()
        .map(|hit| hit.document_id.as_str())
        .collect::<Vec<_>>()
        .join(",")
}

fn mode_name(mode: SearchQueryMode) -> &'static str {
    match mode {
        SearchQueryMode::Keyword => "keyword",
        SearchQueryMode::Isbn => "isbn",
        SearchQueryMode::Doi => "doi",
        SearchQueryMode::Md5 => "md5",
    }
}
