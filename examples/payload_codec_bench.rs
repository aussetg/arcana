use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use arcana::corpus::NormalizedDocument;
use arcana::store::AaSubsetSpec;
use clap::Parser;
use serde::Serialize;

const REPORT_VERSION: u32 = 1;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, value_name = "PATH")]
    input: PathBuf,

    #[arg(long)]
    max_shards: Option<usize>,

    #[arg(
        long,
        value_name = "CODE",
        value_delimiter = ',',
        help = "Retain only documents whose language_codes contain CODE; repeatable"
    )]
    language: Vec<String>,

    #[arg(long, default_value_t = 50_000)]
    train_docs: usize,

    #[arg(long, default_value_t = 64)]
    train_raw_mib: usize,

    #[arg(long, default_value_t = 200_000)]
    test_docs: usize,

    #[arg(long, value_delimiter = ',', default_value = "3,6,9")]
    levels: Vec<i32>,

    #[arg(long, value_delimiter = ',', default_value = "65536,262144")]
    dict_sizes: Vec<usize>,

    #[arg(
        long,
        default_value_t = 10_000,
        help = "Number of test documents to decompress and byte-check per candidate"
    )]
    decode_docs: usize,

    #[arg(long, default_value_t = 600)]
    max_seconds: u64,

    #[arg(long, value_name = "PATH", help = "Write JSON report to this path")]
    output: Option<PathBuf>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

#[derive(Debug, Clone)]
struct Candidate {
    label: String,
    level: i32,
    dictionary_size: Option<usize>,
    dictionary: Vec<u8>,
}

#[derive(Debug, Serialize)]
struct BenchReport {
    report_version: u32,
    kind: &'static str,
    input: String,
    max_shards: Option<usize>,
    subset: Option<AaSubsetSpec>,
    train_docs_limit: usize,
    train_raw_bytes_limit: u64,
    test_docs_limit: usize,
    decode_docs_limit: usize,
    max_seconds: u64,
    shards: Vec<String>,
    training: TrainingReport,
    candidates: Vec<CandidateReport>,
    elapsed_ms: f64,
}

#[derive(Debug, Serialize)]
struct TrainingReport {
    document_count: usize,
    raw_cbor_bytes: u64,
    scanned_record_count: usize,
    matched_document_count: usize,
    elapsed_ms: f64,
    dictionaries: Vec<DictionaryReport>,
}

#[derive(Debug, Serialize)]
struct DictionaryReport {
    requested_bytes: usize,
    actual_bytes: Option<usize>,
    train_elapsed_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct CandidateReport {
    label: String,
    level: i32,
    dictionary_size: Option<usize>,
    dictionary_bytes: usize,
    test_document_count: usize,
    scanned_record_count: usize,
    skipped_matching_document_count: usize,
    raw_cbor_bytes: u64,
    compressed_bytes: u64,
    compression_ratio: f64,
    savings_vs_raw: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    savings_vs_zstd3: Option<f64>,
    cbor_encode_ms: f64,
    compress_ms: f64,
    decode_ms: f64,
    decoded_document_count: usize,
    compress_docs_per_second: f64,
    decode_docs_per_second: Option<f64>,
    elapsed_ms: f64,
}

struct TrainingSamples {
    samples: Vec<Vec<u8>>,
    raw_cbor_bytes: u64,
    scanned_record_count: usize,
    matched_document_count: usize,
    elapsed: Duration,
}

#[derive(Default)]
struct CandidateStats {
    test_document_count: usize,
    scanned_record_count: usize,
    skipped_matching_document_count: usize,
    raw_cbor_bytes: u64,
    compressed_bytes: u64,
    cbor_encode_elapsed: Duration,
    compress_elapsed: Duration,
    decode_elapsed: Duration,
    decoded_document_count: usize,
}

fn main() -> Result<()> {
    let args = Args::parse();
    validate_args(&args)?;

    let started_at = Instant::now();
    let subset = subset_from_language_filters(&args.language)?;
    let shards = arcana::extract::discover_input_shards(&args.input, args.max_shards)?;
    if shards.is_empty() {
        bail!("no input shards found under {}", args.input.display());
    }

    eprintln!(
        "payload codec bench: shards={} train_docs={} train_raw_mib={} test_docs={} levels={:?} dict_sizes={:?}",
        shards.len(),
        args.train_docs,
        args.train_raw_mib,
        args.test_docs,
        args.levels,
        args.dict_sizes,
    );

    let training = collect_training_samples(&shards, subset.as_ref(), &args, started_at)?;
    eprintln!(
        "payload codec bench: training samples={} raw={} elapsed={}",
        training.samples.len(),
        human_size(training.raw_cbor_bytes),
        format_duration(training.elapsed),
    );

    let (dict_reports, dictionaries) = train_dictionaries(&training.samples, &args, started_at)?;
    let mut candidates = Vec::new();
    for level in &args.levels {
        candidates.push(Candidate {
            label: format!("zstd{level}"),
            level: *level,
            dictionary_size: None,
            dictionary: Vec::new(),
        });
    }
    for (dict_size, dictionary) in dictionaries {
        for level in &args.levels {
            candidates.push(Candidate {
                label: format!("zstd{level}+dict{dict_size}"),
                level: *level,
                dictionary_size: Some(dict_size),
                dictionary: dictionary.clone(),
            });
        }
    }

    let mut candidate_reports = Vec::with_capacity(candidates.len());
    for candidate in &candidates {
        ensure_time_budget(started_at, &args)?;
        eprintln!("payload codec bench: testing {}", candidate.label);
        candidate_reports.push(run_candidate(
            &shards,
            subset.as_ref(),
            candidate,
            training.samples.len(),
            &args,
            started_at,
        )?);
    }

    let baseline_zstd3 = candidate_reports
        .iter()
        .find(|report| report.level == 3 && report.dictionary_size.is_none())
        .map(|report| report.compressed_bytes);
    if let Some(baseline) = baseline_zstd3 {
        for report in &mut candidate_reports {
            report.savings_vs_zstd3 =
                Some(1.0 - (report.compressed_bytes as f64 / baseline as f64));
        }
    }

    let report = BenchReport {
        report_version: REPORT_VERSION,
        kind: "payload_codec_bench_report",
        input: args.input.display().to_string(),
        max_shards: args.max_shards,
        subset,
        train_docs_limit: args.train_docs,
        train_raw_bytes_limit: train_raw_limit_bytes(&args)?,
        test_docs_limit: args.test_docs,
        decode_docs_limit: args.decode_docs,
        max_seconds: args.max_seconds,
        shards: shards
            .iter()
            .map(|path| path.display().to_string())
            .collect(),
        training: TrainingReport {
            document_count: training.samples.len(),
            raw_cbor_bytes: training.raw_cbor_bytes,
            scanned_record_count: training.scanned_record_count,
            matched_document_count: training.matched_document_count,
            elapsed_ms: millis(training.elapsed),
            dictionaries: dict_reports,
        },
        candidates: candidate_reports,
        elapsed_ms: millis(started_at.elapsed()),
    };

    let json = serde_json::to_string_pretty(&report)?;
    if let Some(output) = args.output.as_ref() {
        if let Some(parent) = output.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        std::fs::write(output, json.as_bytes())
            .with_context(|| format!("failed to write {}", output.display()))?;
    }

    if args.json {
        println!("{json}");
    } else {
        print_text_report(&report);
    }

    Ok(())
}

fn validate_args(args: &Args) -> Result<()> {
    if args.train_docs == 0 {
        bail!("--train-docs must be greater than zero");
    }
    if args.train_raw_mib == 0 {
        bail!("--train-raw-mib must be greater than zero");
    }
    if args.test_docs == 0 {
        bail!("--test-docs must be greater than zero");
    }
    if args.levels.is_empty() {
        bail!("--levels must not be empty");
    }
    if args.levels.iter().any(|level| *level < 1) {
        bail!("--levels must contain positive zstd levels");
    }
    if args.dict_sizes.iter().any(|size| *size == 0) {
        bail!("--dict-sizes must contain positive byte sizes");
    }
    if args.max_seconds == 0 {
        bail!("--max-seconds must be greater than zero");
    }
    Ok(())
}

fn collect_training_samples(
    shards: &[PathBuf],
    subset: Option<&AaSubsetSpec>,
    args: &Args,
    bench_started_at: Instant,
) -> Result<TrainingSamples> {
    let started_at = Instant::now();
    let raw_limit = train_raw_limit_bytes(args)?;
    let mut samples = Vec::with_capacity(args.train_docs.min(50_000));
    let mut raw_cbor_bytes = 0u64;
    let mut scanned_record_count = 0usize;
    let mut matched_document_count = 0usize;
    let mut done = false;

    for shard in shards {
        if done {
            break;
        }
        arcana::extract::stream_records(shard, |record| {
            scanned_record_count += 1;
            ensure_time_budget(bench_started_at, args)?;

            let document = NormalizedDocument::from_aa_record(record);
            if subset.is_some_and(|subset| !subset.matches(&document)) {
                return Ok(true);
            }
            matched_document_count += 1;

            let cbor = encode_cbor(&document)?;
            if raw_cbor_bytes + cbor.len() as u64 > raw_limit && !samples.is_empty() {
                done = true;
                return Ok(false);
            }

            raw_cbor_bytes += cbor.len() as u64;
            samples.push(cbor);
            done = samples.len() >= args.train_docs || raw_cbor_bytes >= raw_limit;
            Ok(!done)
        })?;
    }

    if samples.is_empty() {
        bail!("no training samples collected; check input and --language filters");
    }

    Ok(TrainingSamples {
        samples,
        raw_cbor_bytes,
        scanned_record_count,
        matched_document_count,
        elapsed: started_at.elapsed(),
    })
}

fn train_dictionaries(
    samples: &[Vec<u8>],
    args: &Args,
    bench_started_at: Instant,
) -> Result<(Vec<DictionaryReport>, Vec<(usize, Vec<u8>)>)> {
    let mut reports = Vec::new();
    let mut dictionaries = Vec::new();

    for size in &args.dict_sizes {
        ensure_time_budget(bench_started_at, args)?;
        let started_at = Instant::now();
        match zstd::dict::from_samples(samples, *size) {
            Ok(dictionary) => {
                let elapsed = started_at.elapsed();
                reports.push(DictionaryReport {
                    requested_bytes: *size,
                    actual_bytes: Some(dictionary.len()),
                    train_elapsed_ms: millis(elapsed),
                    error: None,
                });
                dictionaries.push((*size, dictionary));
            }
            Err(error) => {
                reports.push(DictionaryReport {
                    requested_bytes: *size,
                    actual_bytes: None,
                    train_elapsed_ms: millis(started_at.elapsed()),
                    error: Some(error.to_string()),
                });
            }
        }
    }

    Ok((reports, dictionaries))
}

fn run_candidate(
    shards: &[PathBuf],
    subset: Option<&AaSubsetSpec>,
    candidate: &Candidate,
    train_document_count: usize,
    args: &Args,
    bench_started_at: Instant,
) -> Result<CandidateReport> {
    let started_at = Instant::now();
    let mut compressor =
        zstd::bulk::Compressor::with_dictionary(candidate.level, candidate.dictionary.as_slice())
            .with_context(|| format!("failed to create compressor for {}", candidate.label))?;
    let mut decompressor =
        zstd::bulk::Decompressor::with_dictionary(candidate.dictionary.as_slice())
            .with_context(|| format!("failed to create decompressor for {}", candidate.label))?;
    let mut stats = CandidateStats::default();
    let mut matched_seen = 0usize;
    let mut done = false;

    for shard in shards {
        if done {
            break;
        }
        arcana::extract::stream_records(shard, |record| {
            stats.scanned_record_count += 1;
            ensure_time_budget(bench_started_at, args)?;

            let document = NormalizedDocument::from_aa_record(record);
            if subset.is_some_and(|subset| !subset.matches(&document)) {
                return Ok(true);
            }

            if matched_seen < train_document_count {
                matched_seen += 1;
                stats.skipped_matching_document_count += 1;
                return Ok(true);
            }
            matched_seen += 1;

            let cbor_started_at = Instant::now();
            let cbor = encode_cbor(&document)?;
            stats.cbor_encode_elapsed += cbor_started_at.elapsed();
            stats.raw_cbor_bytes += cbor.len() as u64;

            let compress_started_at = Instant::now();
            let compressed = compressor.compress(&cbor)?;
            stats.compress_elapsed += compress_started_at.elapsed();
            stats.compressed_bytes += compressed.len() as u64;

            if stats.decoded_document_count < args.decode_docs {
                let decode_started_at = Instant::now();
                let decoded = decompressor.decompress(&compressed, cbor.len())?;
                stats.decode_elapsed += decode_started_at.elapsed();
                if decoded != cbor {
                    bail!("decode check failed for {}", candidate.label);
                }
                stats.decoded_document_count += 1;
            }

            stats.test_document_count += 1;
            done = stats.test_document_count >= args.test_docs;
            Ok(!done)
        })?;
    }

    if stats.test_document_count == 0 {
        bail!(
            "no test samples collected for {}; reduce --train-docs/--train-raw-mib or increase input",
            candidate.label
        );
    }

    let compression_ratio = stats.compressed_bytes as f64 / stats.raw_cbor_bytes as f64;
    let compress_seconds = stats.compress_elapsed.as_secs_f64();
    let decode_seconds = stats.decode_elapsed.as_secs_f64();
    Ok(CandidateReport {
        label: candidate.label.clone(),
        level: candidate.level,
        dictionary_size: candidate.dictionary_size,
        dictionary_bytes: candidate.dictionary.len(),
        test_document_count: stats.test_document_count,
        scanned_record_count: stats.scanned_record_count,
        skipped_matching_document_count: stats.skipped_matching_document_count,
        raw_cbor_bytes: stats.raw_cbor_bytes,
        compressed_bytes: stats.compressed_bytes,
        compression_ratio,
        savings_vs_raw: 1.0 - compression_ratio,
        savings_vs_zstd3: None,
        cbor_encode_ms: millis(stats.cbor_encode_elapsed),
        compress_ms: millis(stats.compress_elapsed),
        decode_ms: millis(stats.decode_elapsed),
        decoded_document_count: stats.decoded_document_count,
        compress_docs_per_second: stats.test_document_count as f64 / compress_seconds.max(1e-9),
        decode_docs_per_second: (stats.decoded_document_count > 0)
            .then(|| stats.decoded_document_count as f64 / decode_seconds.max(1e-9)),
        elapsed_ms: millis(started_at.elapsed()),
    })
}

fn subset_from_language_filters(values: &[String]) -> Result<Option<AaSubsetSpec>> {
    if values.is_empty() {
        return Ok(None);
    }

    let mut languages = values
        .iter()
        .flat_map(|value| value.split(','))
        .map(normalize_language_filter)
        .collect::<Result<Vec<_>>>()?;
    languages.sort();
    languages.dedup();

    Ok(Some(AaSubsetSpec {
        languages_any: languages,
        include_unknown_language: false,
    }))
}

fn normalize_language_filter(value: &str) -> Result<String> {
    let normalized = value.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        bail!("--language must not be empty");
    }
    if !normalized
        .chars()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
    {
        bail!(
            "invalid --language value {:?}; expected only ascii letters, digits, or '-'",
            value
        );
    }
    Ok(normalized)
}

fn encode_cbor(document: &NormalizedDocument) -> Result<Vec<u8>> {
    let mut cbor = Vec::new();
    ciborium::into_writer(document, &mut cbor)
        .context("failed to encode corpus document as CBOR")?;
    Ok(cbor)
}

fn ensure_time_budget(started_at: Instant, args: &Args) -> Result<()> {
    if started_at.elapsed().as_secs() >= args.max_seconds {
        bail!(
            "payload codec bench exceeded --max-seconds={} before writing corpus/index files",
            args.max_seconds
        );
    }
    Ok(())
}

fn train_raw_limit_bytes(args: &Args) -> Result<u64> {
    (args.train_raw_mib as u64)
        .checked_mul(1024 * 1024)
        .context("--train-raw-mib is too large")
}

fn print_text_report(report: &BenchReport) {
    println!("payload codec bench");
    println!("input: {}", report.input);
    println!("shards: {}", report.shards.len());
    match report.subset.as_ref() {
        Some(subset) if subset.is_active() => {
            println!("subset.languages_any: {}", subset.languages_any.join(", "));
        }
        _ => println!("subset: full"),
    }
    println!("training_docs: {}", report.training.document_count);
    println!(
        "training_raw_cbor: {} ({})",
        report.training.raw_cbor_bytes,
        human_size(report.training.raw_cbor_bytes)
    );
    for dictionary in &report.training.dictionaries {
        match (dictionary.actual_bytes, dictionary.error.as_ref()) {
            (Some(actual), _) => println!(
                "dictionary: requested={} actual={} train_ms={:.1}",
                dictionary.requested_bytes, actual, dictionary.train_elapsed_ms
            ),
            (_, Some(error)) => println!(
                "dictionary: requested={} error={} train_ms={:.1}",
                dictionary.requested_bytes, error, dictionary.train_elapsed_ms
            ),
            _ => {}
        }
    }
    println!();
    println!(
        "{:<22} {:>8} {:>12} {:>10} {:>11} {:>10} {:>10}",
        "candidate", "docs", "compressed", "ratio", "vs_zstd3", "enc_doc/s", "dec_doc/s"
    );
    for candidate in &report.candidates {
        let vs_zstd3 = candidate
            .savings_vs_zstd3
            .map(|value| format!("{:.1}%", value * 100.0))
            .unwrap_or_else(|| "n/a".to_string());
        let decode_rate = candidate
            .decode_docs_per_second
            .map(|value| format!("{value:.0}"))
            .unwrap_or_else(|| "n/a".to_string());
        println!(
            "{:<22} {:>8} {:>12} {:>9.3} {:>11} {:>10.0} {:>10}",
            candidate.label,
            candidate.test_document_count,
            human_size(candidate.compressed_bytes),
            candidate.compression_ratio,
            vs_zstd3,
            candidate.compress_docs_per_second,
            decode_rate,
        );
    }
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn human_size(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0usize;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} {}", bytes, UNITS[unit])
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn format_duration(duration: Duration) -> String {
    let seconds = duration.as_secs();
    let minutes = seconds / 60;
    let seconds = seconds % 60;
    if minutes > 0 {
        format!("{minutes}m{seconds:02}s")
    } else {
        format!("{seconds}s")
    }
}
