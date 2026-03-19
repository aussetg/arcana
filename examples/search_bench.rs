use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use arcana::config::compact_tilde_path;
use arcana::model::SearchResult;
use arcana::query::SearchFilters;
use clap::Parser;
use serde::{Deserialize, Serialize};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, value_name = "PATH")]
    workspace: Option<PathBuf>,

    #[arg(long, default_value = "library")]
    corpus: String,

    #[arg(long, default_value = "tantivy")]
    engine: String,

    #[arg(long, default_value = "document_lexical")]
    kind: String,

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
    mode: QueryMode,
    value: String,
    #[serde(default)]
    filters: QueryFilters,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    expected_any: Vec<String>,
    #[serde(default)]
    notes: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum QueryMode {
    Keyword,
    Isbn,
    Doi,
    Md5,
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
    mode: QueryMode,
    value: String,
    limit: usize,
    result_count: usize,
    top_aa_ids: Vec<String>,
    expected_any: Vec<String>,
    best_expected_rank: Option<usize>,
    hits: BTreeMap<String, bool>,
    latency_ms: LatencyStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    notes: Option<String>,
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
    index_dir: PathBuf,
    label: String,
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

    let target = open_target(args.workspace, &args.corpus, &args.engine, &args.kind)?;

    let mut case_reports = Vec::with_capacity(corpus.cases.len());
    let mut all_latencies = Vec::new();
    let mut quality_case_count = 0usize;
    let mut hit_counts = BTreeMap::<usize, usize>::new();

    for case in corpus.cases {
        if case.limit == 0 {
            bail!("case `{}` has limit=0", case.name);
        }

        for _ in 0..args.warmup {
            let _ = execute_case(&target, &case)?;
        }

        let mut durations = Vec::with_capacity(args.repeats);
        let mut final_results = None;

        for _ in 0..args.repeats {
            let started_at = Instant::now();
            let results = execute_case(&target, &case)?;
            durations.push(started_at.elapsed());
            final_results = Some(results);
        }

        let results = final_results.expect("timed repeats must produce results");
        all_latencies.extend(durations.iter().copied());

        let expected_set = case.expected_any.iter().cloned().collect::<BTreeSet<_>>();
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
            mode: case.mode,
            value: case.value,
            limit: case.limit,
            result_count: results.len(),
            top_aa_ids: results
                .iter()
                .take(10)
                .map(|result| result.aa_id.clone())
                .collect(),
            expected_any: case.expected_any,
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
        report_version: 1,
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
            .filter(|case| !case.expected_any.is_empty())
            .any(|case| !case.hits[&format!("hit@{largest_k}")]);
        if missed {
            bail!("one or more quality cases missed hit@{largest_k}");
        }
    }

    Ok(())
}

fn open_target(
    workspace: Option<PathBuf>,
    corpus: &str,
    engine: &str,
    kind: &str,
) -> Result<SearchTarget> {
    let workspace = workspace.unwrap_or(arcana::workspace::default_workspace_path()?);
    let current_path = arcana::workspace::index_current_path(&workspace, corpus, engine, kind);
    let generation_dir = fs::read_link(&current_path).with_context(|| {
        format!(
            "failed to resolve active index generation at {}",
            current_path.display()
        )
    })?;
    let index_dir = generation_dir.join("index");
    if !index_dir.exists() {
        bail!(
            "active index directory does not exist: {}",
            index_dir.display()
        );
    }

    Ok(SearchTarget {
        index_dir,
        label: format!(
            "workspace={} corpus={} engine={} kind={}",
            compact_tilde_path(&workspace),
            corpus,
            engine,
            kind
        ),
    })
}

fn execute_case(target: &SearchTarget, case: &QueryCase) -> Result<Vec<SearchResult>> {
    let filters = SearchFilters {
        language: case.filters.language.clone(),
        extension: case.filters.extension.clone(),
        year: case.filters.year,
        limit: case.limit,
    };

    match case.mode {
        QueryMode::Keyword => {
            arcana::index::search_document_lexical_index(&target.index_dir, &case.value, &filters)
        }
        QueryMode::Isbn => arcana::index::search_document_lexical_exact(
            &target.index_dir,
            &["isbn10", "isbn13"],
            &case.value,
            &filters,
        ),
        QueryMode::Doi => arcana::index::search_document_lexical_exact(
            &target.index_dir,
            &["doi"],
            &case.value,
            &filters,
        ),
        QueryMode::Md5 => arcana::index::search_document_lexical_exact(
            &target.index_dir,
            &["md5"],
            &case.value,
            &filters,
        ),
    }
}

fn best_rank(results: &[SearchResult], expected: &BTreeSet<String>) -> Option<usize> {
    results
        .iter()
        .position(|result| expected.contains(&result.aa_id))
        .map(|index| index + 1)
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
        let quality = if case.expected_any.is_empty() {
            "quality=n/a".to_string()
        } else if let Some(rank) = case.best_expected_rank {
            format!("best_rank={rank}")
        } else {
            "best_rank=miss".to_string()
        };

        println!(
            "- {} [{}] results={} {} latency_mean={:.3}ms p95={:.3}ms top={}",
            case.name,
            mode_name(case.mode),
            case.result_count,
            quality,
            case.latency_ms.mean,
            case.latency_ms.p95,
            case.top_aa_ids.join(","),
        );
    }
}

fn mode_name(mode: QueryMode) -> &'static str {
    match mode {
        QueryMode::Keyword => "keyword",
        QueryMode::Isbn => "isbn",
        QueryMode::Doi => "doi",
        QueryMode::Md5 => "md5",
    }
}
