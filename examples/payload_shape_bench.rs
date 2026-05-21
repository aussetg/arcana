use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use arcana::corpus::{
    BibliographicMetadata, FormatMetadata, NormalizedDocument, RankingHints, SourceHints,
    SourceProvenance,
};
use arcana::store::AaSubsetSpec;
use clap::Parser;
use serde::Serialize;

const REPORT_VERSION: u32 = 2;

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

    #[arg(long, default_value_t = 20_000)]
    train_docs: usize,

    #[arg(
        long,
        default_value_t = 16,
        help = "Raw CBOR MiB to keep for dictionary training per payload variant"
    )]
    train_raw_mib: usize,

    #[arg(long, default_value_t = 100_000)]
    test_docs: usize,

    #[arg(long, default_value_t = arcana::store::DEFAULT_PAYLOAD_ZSTD_LEVEL)]
    zstd_level: i32,

    #[arg(long, default_value_t = 262_144)]
    dictionary_size: usize,

    #[arg(
        long,
        default_value_t = 1_000,
        help = "Number of compressed documents to decompress and byte-check per variant"
    )]
    decode_docs: usize,

    #[arg(long, default_value_t = 600)]
    max_seconds: u64,

    #[arg(long, value_name = "PATH", help = "Write JSON report to this path")]
    output: Option<PathBuf>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum VariantKind {
    CurrentFull,
    CompactReconstructable,
    NoIdentifierNormalized,
    NoDescription,
    NoSubjects,
    NoDescriptionSubjects,
    NoSourceHints,
    NoCoverOriginalFilename,
    CompactReconstructableNoDescriptionSubjects,
}

impl VariantKind {
    fn all() -> &'static [Self] {
        &[
            Self::CurrentFull,
            Self::CompactReconstructable,
            Self::NoIdentifierNormalized,
            Self::NoDescription,
            Self::NoSubjects,
            Self::NoDescriptionSubjects,
            Self::NoSourceHints,
            Self::NoCoverOriginalFilename,
            Self::CompactReconstructableNoDescriptionSubjects,
        ]
    }

    fn index(self) -> usize {
        Self::all()
            .iter()
            .position(|candidate| *candidate == self)
            .expect("variant is listed in VariantKind::all")
    }

    fn key(self) -> &'static str {
        match self {
            Self::CurrentFull => "current_full",
            Self::CompactReconstructable => "compact_reconstructable",
            Self::NoIdentifierNormalized => "no_identifier_normalized",
            Self::NoDescription => "no_description",
            Self::NoSubjects => "no_subjects",
            Self::NoDescriptionSubjects => "no_description_subjects",
            Self::NoSourceHints => "no_source_hints",
            Self::NoCoverOriginalFilename => "no_cover_original_filename",
            Self::CompactReconstructableNoDescriptionSubjects => {
                "compact_reconstructable_no_description_subjects"
            }
        }
    }

    fn description(self) -> &'static str {
        match self {
            Self::CurrentFull => "Current NormalizedDocument payload",
            Self::CompactReconstructable => {
                "Omit document_id, source adapter/namespace/record_id, and identifier.normalized_value"
            }
            Self::NoIdentifierNormalized => "Omit identifier.normalized_value only",
            Self::NoDescription => "Omit bibliographic.description",
            Self::NoSubjects => "Omit bibliographic.subjects",
            Self::NoDescriptionSubjects => "Omit description and subjects",
            Self::NoSourceHints => "Omit source_hints",
            Self::NoCoverOriginalFilename => "Omit format.cover_url and format.original_filename",
            Self::CompactReconstructableNoDescriptionSubjects => {
                "Compact reconstructable payload plus omit description and subjects"
            }
        }
    }

    fn shape(self) -> ShapeOptions {
        match self {
            Self::CurrentFull => ShapeOptions::default(),
            Self::CompactReconstructable => ShapeOptions {
                omit_document_id: true,
                compact_source: true,
                omit_identifier_normalized: true,
                ..ShapeOptions::default()
            },
            Self::NoIdentifierNormalized => ShapeOptions {
                omit_identifier_normalized: true,
                ..ShapeOptions::default()
            },
            Self::NoDescription => ShapeOptions {
                omit_description: true,
                ..ShapeOptions::default()
            },
            Self::NoSubjects => ShapeOptions {
                omit_subjects: true,
                ..ShapeOptions::default()
            },
            Self::NoDescriptionSubjects => ShapeOptions {
                omit_description: true,
                omit_subjects: true,
                ..ShapeOptions::default()
            },
            Self::NoSourceHints => ShapeOptions {
                omit_source_hints: true,
                ..ShapeOptions::default()
            },
            Self::NoCoverOriginalFilename => ShapeOptions {
                omit_cover_url: true,
                omit_original_filename: true,
                ..ShapeOptions::default()
            },
            Self::CompactReconstructableNoDescriptionSubjects => ShapeOptions {
                omit_document_id: true,
                compact_source: true,
                omit_identifier_normalized: true,
                omit_description: true,
                omit_subjects: true,
                ..ShapeOptions::default()
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum SplitKind {
    Description,
}

impl SplitKind {
    fn key(self) -> &'static str {
        match self {
            Self::Description => "split_description",
        }
    }

    fn description(self) -> &'static str {
        match self {
            Self::Description => {
                "Hot payload omits description; cold payload stores description only when present"
            }
        }
    }

    fn hot_variant(self) -> VariantKind {
        match self {
            Self::Description => VariantKind::NoDescription,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ShapeOptions {
    omit_document_id: bool,
    compact_source: bool,
    omit_identifier_normalized: bool,
    omit_description: bool,
    omit_subjects: bool,
    omit_source_hints: bool,
    omit_cover_url: bool,
    omit_original_filename: bool,
}

#[derive(Debug, Serialize)]
struct BenchReport {
    report_version: u32,
    kind: &'static str,
    input: String,
    max_shards: Option<usize>,
    subset: Option<AaSubsetSpec>,
    train_docs_limit: usize,
    train_raw_bytes_per_variant_limit: u64,
    test_docs_limit: usize,
    zstd_level: i32,
    dictionary_size: usize,
    decode_docs_limit: usize,
    max_seconds: u64,
    shards: Vec<String>,
    training: TrainingReport,
    variants: Vec<VariantReport>,
    splits: Vec<SplitReport>,
    elapsed_ms: f64,
}

#[derive(Debug, Serialize)]
struct TrainingReport {
    scanned_record_count: usize,
    matched_document_count: usize,
    elapsed_ms: f64,
    variants: Vec<TrainingVariantReport>,
    splits: Vec<TrainingSplitReport>,
}

#[derive(Debug, Serialize)]
struct TrainingVariantReport {
    key: &'static str,
    description: &'static str,
    document_count: usize,
    raw_cbor_bytes: u64,
    dictionary_bytes: usize,
    dictionary_train_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    dictionary_error: Option<String>,
}

#[derive(Debug, Serialize)]
struct TrainingSplitReport {
    key: &'static str,
    description: &'static str,
    hot_variant_key: &'static str,
    cold_document_count: usize,
    cold_raw_cbor_bytes: u64,
    cold_dictionary_bytes: usize,
    cold_dictionary_train_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    cold_dictionary_error: Option<String>,
}

#[derive(Debug, Serialize)]
struct VariantReport {
    key: &'static str,
    description: &'static str,
    test_document_count: usize,
    raw_cbor_bytes: u64,
    compressed_bytes: u64,
    compression_ratio: f64,
    raw_savings_vs_current_full: f64,
    compressed_savings_vs_current_full: f64,
    cbor_encode_ms: f64,
    compress_ms: f64,
    decode_ms: f64,
    decoded_document_count: usize,
    compress_docs_per_second: f64,
    decode_docs_per_second: Option<f64>,
    elapsed_ms: f64,
}

#[derive(Debug, Serialize)]
struct SplitReport {
    key: &'static str,
    description: &'static str,
    hot_variant_key: &'static str,
    test_document_count: usize,
    cold_document_count: usize,
    cold_document_ratio: f64,
    hot_raw_cbor_bytes: u64,
    hot_compressed_bytes: u64,
    cold_raw_cbor_bytes: u64,
    cold_compressed_bytes: u64,
    total_raw_cbor_bytes: u64,
    total_compressed_bytes: u64,
    total_compression_ratio: f64,
    hot_compressed_savings_vs_current_full: f64,
    total_raw_savings_vs_current_full: f64,
    total_compressed_savings_vs_current_full: f64,
    hot_cbor_encode_ms: f64,
    hot_compress_ms: f64,
    cold_cbor_encode_ms: f64,
    cold_compress_ms: f64,
    decode_ms: f64,
    hot_decoded_document_count: usize,
    cold_decoded_document_count: usize,
    elapsed_ms: f64,
}

struct TrainingSamples {
    samples: Vec<Vec<Vec<u8>>>,
    raw_cbor_bytes: Vec<u64>,
    description_cold_samples: Vec<Vec<u8>>,
    description_cold_raw_cbor_bytes: u64,
    description_cold_document_count: usize,
    scanned_record_count: usize,
    matched_document_count: usize,
    elapsed: Duration,
}

struct TrainedPayloadDictionaries {
    variant_reports: Vec<TrainingVariantReport>,
    variant_dictionaries: Vec<Vec<u8>>,
    split_reports: Vec<TrainingSplitReport>,
    description_cold_dictionary: Vec<u8>,
}

struct RuntimeVariant {
    kind: VariantKind,
    compressor: zstd::bulk::Compressor<'static>,
    decompressor: zstd::bulk::Decompressor<'static>,
    stats: VariantStats,
}

struct RuntimeSplit {
    kind: SplitKind,
    hot_compressor: zstd::bulk::Compressor<'static>,
    hot_decompressor: zstd::bulk::Decompressor<'static>,
    cold_compressor: zstd::bulk::Compressor<'static>,
    cold_decompressor: zstd::bulk::Decompressor<'static>,
    stats: SplitStats,
}

#[derive(Default)]
struct VariantStats {
    test_document_count: usize,
    raw_cbor_bytes: u64,
    compressed_bytes: u64,
    cbor_encode_elapsed: Duration,
    compress_elapsed: Duration,
    decode_elapsed: Duration,
    decoded_document_count: usize,
    elapsed: Duration,
}

#[derive(Default)]
struct SplitStats {
    test_document_count: usize,
    cold_document_count: usize,
    hot_raw_cbor_bytes: u64,
    hot_compressed_bytes: u64,
    cold_raw_cbor_bytes: u64,
    cold_compressed_bytes: u64,
    hot_cbor_encode_elapsed: Duration,
    hot_compress_elapsed: Duration,
    cold_cbor_encode_elapsed: Duration,
    cold_compress_elapsed: Duration,
    decode_elapsed: Duration,
    hot_decoded_document_count: usize,
    cold_decoded_document_count: usize,
    elapsed: Duration,
}

#[derive(Serialize)]
struct ShapePayload<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    document_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<ShapeSource<'a>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    identifiers: Vec<ShapeIdentifier<'a>>,
    bibliographic: ShapeBibliographic<'a>,
    format: ShapeFormat<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_hints: Option<&'a SourceHints>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ranking_hints: Option<&'a RankingHints>,
}

#[derive(Serialize)]
struct ShapeSource<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    adapter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    record_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    namespace: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_source: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    record_kind_hint: Option<&'a str>,
}

#[derive(Serialize)]
struct ShapeIdentifier<'a> {
    kind: &'a str,
    value: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    normalized_value: Option<&'a str>,
}

#[derive(Serialize)]
struct ShapeBibliographic<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    authors_display: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    authors: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publisher_or_venue: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    edition: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subjects: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    year: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    language_codes: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    document_kind_hint: Option<&'a str>,
}

#[derive(Serialize)]
struct ShapeFormat<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    extension: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_type: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filesize_bytes: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_filename: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cover_url: Option<&'a str>,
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
        "payload shape bench: shards={} train_docs={} train_raw_mib_per_variant={} test_docs={} zstd_level={} dict_size={}",
        shards.len(),
        args.train_docs,
        args.train_raw_mib,
        args.test_docs,
        args.zstd_level,
        args.dictionary_size,
    );

    let training = collect_training_samples(&shards, subset.as_ref(), &args, started_at)?;
    let trained = train_dictionaries(&training, &args, started_at)?;
    let (variant_reports, split_reports) = run_test_pass(
        &shards,
        subset.as_ref(),
        &trained.variant_dictionaries,
        &trained.description_cold_dictionary,
        training.matched_document_count,
        &args,
        started_at,
    )?;

    let report = BenchReport {
        report_version: REPORT_VERSION,
        kind: "payload_shape_bench_report",
        input: args.input.display().to_string(),
        max_shards: args.max_shards,
        subset,
        train_docs_limit: args.train_docs,
        train_raw_bytes_per_variant_limit: train_raw_limit_bytes(&args)?,
        test_docs_limit: args.test_docs,
        zstd_level: args.zstd_level,
        dictionary_size: args.dictionary_size,
        decode_docs_limit: args.decode_docs,
        max_seconds: args.max_seconds,
        shards: shards
            .iter()
            .map(|path| path.display().to_string())
            .collect(),
        training: TrainingReport {
            scanned_record_count: training.scanned_record_count,
            matched_document_count: training.matched_document_count,
            elapsed_ms: millis(training.elapsed),
            variants: trained.variant_reports,
            splits: trained.split_reports,
        },
        variants: variant_reports,
        splits: split_reports,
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
    if args.zstd_level < 1 {
        bail!("--zstd-level must be positive");
    }
    if args.dictionary_size == 0 {
        bail!("--dictionary-size must be greater than zero");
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
    let variants = VariantKind::all();
    let raw_limit = train_raw_limit_bytes(args)?;
    let mut samples = vec![Vec::new(); variants.len()];
    let mut raw_cbor_bytes = vec![0u64; variants.len()];
    let mut done = vec![false; variants.len()];
    let mut description_cold_samples = Vec::new();
    let mut description_cold_raw_cbor_bytes = 0u64;
    let mut description_cold_done = false;
    let mut scanned_record_count = 0usize;
    let mut matched_document_count = 0usize;
    let mut all_done = false;

    for shard in shards {
        if all_done {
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

            for (index, variant) in variants.iter().copied().enumerate() {
                if done[index] {
                    continue;
                }

                let cbor = encode_variant(&document, variant)?;
                if raw_cbor_bytes[index] + cbor.len() as u64 > raw_limit
                    && !samples[index].is_empty()
                {
                    done[index] = true;
                    continue;
                }

                raw_cbor_bytes[index] += cbor.len() as u64;
                samples[index].push(cbor);
                done[index] =
                    samples[index].len() >= args.train_docs || raw_cbor_bytes[index] >= raw_limit;
            }

            if !description_cold_done
                && let Some(description) = document.bibliographic.description.as_deref()
            {
                let cbor = encode_cold_description(description)?;
                if description_cold_raw_cbor_bytes + cbor.len() as u64 > raw_limit
                    && !description_cold_samples.is_empty()
                {
                    description_cold_done = true;
                } else {
                    description_cold_raw_cbor_bytes += cbor.len() as u64;
                    description_cold_samples.push(cbor);
                    description_cold_done = description_cold_samples.len() >= args.train_docs
                        || description_cold_raw_cbor_bytes >= raw_limit;
                }
            }

            all_done = done.iter().all(|value| *value) && description_cold_done;
            Ok(!all_done)
        })?;
    }

    for (index, variant) in variants.iter().copied().enumerate() {
        if samples[index].is_empty() {
            bail!(
                "no training samples collected for {}; check input and --language filters",
                variant.key()
            );
        }
    }

    Ok(TrainingSamples {
        samples,
        raw_cbor_bytes,
        description_cold_document_count: description_cold_samples.len(),
        description_cold_samples,
        description_cold_raw_cbor_bytes,
        scanned_record_count,
        matched_document_count,
        elapsed: started_at.elapsed(),
    })
}

fn train_dictionaries(
    training: &TrainingSamples,
    args: &Args,
    bench_started_at: Instant,
) -> Result<TrainedPayloadDictionaries> {
    let mut variant_reports = Vec::new();
    let mut variant_dictionaries = Vec::new();

    for (index, variant) in VariantKind::all().iter().copied().enumerate() {
        ensure_time_budget(bench_started_at, args)?;
        let started_at = Instant::now();
        match zstd::dict::from_samples(&training.samples[index], args.dictionary_size) {
            Ok(dictionary) => {
                variant_reports.push(TrainingVariantReport {
                    key: variant.key(),
                    description: variant.description(),
                    document_count: training.samples[index].len(),
                    raw_cbor_bytes: training.raw_cbor_bytes[index],
                    dictionary_bytes: dictionary.len(),
                    dictionary_train_ms: millis(started_at.elapsed()),
                    dictionary_error: None,
                });
                variant_dictionaries.push(dictionary);
            }
            Err(error) => {
                variant_reports.push(TrainingVariantReport {
                    key: variant.key(),
                    description: variant.description(),
                    document_count: training.samples[index].len(),
                    raw_cbor_bytes: training.raw_cbor_bytes[index],
                    dictionary_bytes: 0,
                    dictionary_train_ms: millis(started_at.elapsed()),
                    dictionary_error: Some(error.to_string()),
                });
                variant_dictionaries.push(Vec::new());
            }
        }
    }

    ensure_time_budget(bench_started_at, args)?;
    let split_kind = SplitKind::Description;
    let started_at = Instant::now();
    let (description_cold_dictionary, cold_dictionary_error) =
        if training.description_cold_samples.is_empty() {
            (
                Vec::new(),
                Some("no cold description training samples".to_string()),
            )
        } else {
            match zstd::dict::from_samples(&training.description_cold_samples, args.dictionary_size)
            {
                Ok(dictionary) => (dictionary, None),
                Err(error) => (Vec::new(), Some(error.to_string())),
            }
        };
    let split_reports = vec![TrainingSplitReport {
        key: split_kind.key(),
        description: split_kind.description(),
        hot_variant_key: split_kind.hot_variant().key(),
        cold_document_count: training.description_cold_document_count,
        cold_raw_cbor_bytes: training.description_cold_raw_cbor_bytes,
        cold_dictionary_bytes: description_cold_dictionary.len(),
        cold_dictionary_train_ms: millis(started_at.elapsed()),
        cold_dictionary_error,
    }];

    Ok(TrainedPayloadDictionaries {
        variant_reports,
        variant_dictionaries,
        split_reports,
        description_cold_dictionary,
    })
}

fn run_test_pass(
    shards: &[PathBuf],
    subset: Option<&AaSubsetSpec>,
    dictionaries: &[Vec<u8>],
    description_cold_dictionary: &[u8],
    skip_matching_documents: usize,
    args: &Args,
    bench_started_at: Instant,
) -> Result<(Vec<VariantReport>, Vec<SplitReport>)> {
    let variants = VariantKind::all();
    let mut runtimes = Vec::with_capacity(variants.len());
    for (index, variant) in variants.iter().copied().enumerate() {
        runtimes.push(RuntimeVariant {
            kind: variant,
            compressor: zstd::bulk::Compressor::with_dictionary(
                args.zstd_level,
                dictionaries[index].as_slice(),
            )
            .with_context(|| format!("failed to create compressor for {}", variant.key()))?,
            decompressor: zstd::bulk::Decompressor::with_dictionary(dictionaries[index].as_slice())
                .with_context(|| format!("failed to create decompressor for {}", variant.key()))?,
            stats: VariantStats::default(),
        });
    }

    let split_kind = SplitKind::Description;
    let hot_dictionary = dictionaries
        .get(split_kind.hot_variant().index())
        .context("description split hot dictionary missing")?;
    let mut split = RuntimeSplit {
        kind: split_kind,
        hot_compressor: zstd::bulk::Compressor::with_dictionary(
            args.zstd_level,
            hot_dictionary.as_slice(),
        )
        .context("failed to create split hot compressor")?,
        hot_decompressor: zstd::bulk::Decompressor::with_dictionary(hot_dictionary.as_slice())
            .context("failed to create split hot decompressor")?,
        cold_compressor: zstd::bulk::Compressor::with_dictionary(
            args.zstd_level,
            description_cold_dictionary,
        )
        .context("failed to create split cold compressor")?,
        cold_decompressor: zstd::bulk::Decompressor::with_dictionary(description_cold_dictionary)
            .context("failed to create split cold decompressor")?,
        stats: SplitStats::default(),
    };

    let mut matched_seen = 0usize;
    let mut tested_documents = 0usize;
    let mut done = false;

    for shard in shards {
        if done {
            break;
        }
        arcana::extract::stream_records(shard, |record| {
            ensure_time_budget(bench_started_at, args)?;

            let document = NormalizedDocument::from_aa_record(record);
            if subset.is_some_and(|subset| !subset.matches(&document)) {
                return Ok(true);
            }

            if matched_seen < skip_matching_documents {
                matched_seen += 1;
                return Ok(true);
            }
            matched_seen += 1;

            for runtime in &mut runtimes {
                let variant_started_at = Instant::now();
                let encode_started_at = Instant::now();
                let cbor = encode_variant(&document, runtime.kind)?;
                runtime.stats.cbor_encode_elapsed += encode_started_at.elapsed();
                runtime.stats.raw_cbor_bytes += cbor.len() as u64;

                let compress_started_at = Instant::now();
                let compressed = runtime.compressor.compress(&cbor)?;
                runtime.stats.compress_elapsed += compress_started_at.elapsed();
                runtime.stats.compressed_bytes += compressed.len() as u64;

                if runtime.stats.decoded_document_count < args.decode_docs {
                    let decode_started_at = Instant::now();
                    let decoded = runtime.decompressor.decompress(&compressed, cbor.len())?;
                    runtime.stats.decode_elapsed += decode_started_at.elapsed();
                    if decoded != cbor {
                        bail!("decode check failed for {}", runtime.kind.key());
                    }
                    runtime.stats.decoded_document_count += 1;
                }

                runtime.stats.test_document_count += 1;
                runtime.stats.elapsed += variant_started_at.elapsed();
            }

            let split_started_at = Instant::now();
            let hot_encode_started_at = Instant::now();
            let hot_cbor = encode_variant(&document, split.kind.hot_variant())?;
            split.stats.hot_cbor_encode_elapsed += hot_encode_started_at.elapsed();
            split.stats.hot_raw_cbor_bytes += hot_cbor.len() as u64;

            let hot_compress_started_at = Instant::now();
            let hot_compressed = split.hot_compressor.compress(&hot_cbor)?;
            split.stats.hot_compress_elapsed += hot_compress_started_at.elapsed();
            split.stats.hot_compressed_bytes += hot_compressed.len() as u64;

            if split.stats.hot_decoded_document_count < args.decode_docs {
                let decode_started_at = Instant::now();
                let decoded = split
                    .hot_decompressor
                    .decompress(&hot_compressed, hot_cbor.len())?;
                split.stats.decode_elapsed += decode_started_at.elapsed();
                if decoded != hot_cbor {
                    bail!("decode check failed for split_description hot payload");
                }
                split.stats.hot_decoded_document_count += 1;
            }

            if let Some(description) = document.bibliographic.description.as_deref() {
                let cold_encode_started_at = Instant::now();
                let cold_cbor = encode_cold_description(description)?;
                split.stats.cold_cbor_encode_elapsed += cold_encode_started_at.elapsed();
                split.stats.cold_raw_cbor_bytes += cold_cbor.len() as u64;

                let cold_compress_started_at = Instant::now();
                let cold_compressed = split.cold_compressor.compress(&cold_cbor)?;
                split.stats.cold_compress_elapsed += cold_compress_started_at.elapsed();
                split.stats.cold_compressed_bytes += cold_compressed.len() as u64;

                if split.stats.cold_decoded_document_count < args.decode_docs {
                    let decode_started_at = Instant::now();
                    let decoded = split
                        .cold_decompressor
                        .decompress(&cold_compressed, cold_cbor.len())?;
                    split.stats.decode_elapsed += decode_started_at.elapsed();
                    if decoded != cold_cbor {
                        bail!("decode check failed for split_description cold payload");
                    }
                    split.stats.cold_decoded_document_count += 1;
                }

                split.stats.cold_document_count += 1;
            }

            split.stats.test_document_count += 1;
            split.stats.elapsed += split_started_at.elapsed();

            tested_documents += 1;
            done = tested_documents >= args.test_docs;
            Ok(!done)
        })?;
    }

    if tested_documents == 0 {
        bail!("no test samples collected; reduce training limits or increase input");
    }

    let full = runtimes
        .iter()
        .find(|runtime| runtime.kind == VariantKind::CurrentFull)
        .context("current_full variant missing")?;
    let full_raw = full.stats.raw_cbor_bytes.max(1) as f64;
    let full_compressed = full.stats.compressed_bytes.max(1) as f64;

    let variant_reports = runtimes
        .into_iter()
        .map(|runtime| {
            let stats = runtime.stats;
            let compression_ratio = stats.compressed_bytes as f64 / stats.raw_cbor_bytes as f64;
            let compress_seconds = stats.compress_elapsed.as_secs_f64();
            let decode_seconds = stats.decode_elapsed.as_secs_f64();
            VariantReport {
                key: runtime.kind.key(),
                description: runtime.kind.description(),
                test_document_count: stats.test_document_count,
                raw_cbor_bytes: stats.raw_cbor_bytes,
                compressed_bytes: stats.compressed_bytes,
                compression_ratio,
                raw_savings_vs_current_full: 1.0 - (stats.raw_cbor_bytes as f64 / full_raw),
                compressed_savings_vs_current_full: 1.0
                    - (stats.compressed_bytes as f64 / full_compressed),
                cbor_encode_ms: millis(stats.cbor_encode_elapsed),
                compress_ms: millis(stats.compress_elapsed),
                decode_ms: millis(stats.decode_elapsed),
                decoded_document_count: stats.decoded_document_count,
                compress_docs_per_second: stats.test_document_count as f64
                    / compress_seconds.max(1e-9),
                decode_docs_per_second: (stats.decoded_document_count > 0)
                    .then(|| stats.decoded_document_count as f64 / decode_seconds.max(1e-9)),
                elapsed_ms: millis(stats.elapsed),
            }
        })
        .collect();

    let split_stats = split.stats;
    let split_total_raw = split_stats.hot_raw_cbor_bytes + split_stats.cold_raw_cbor_bytes;
    let split_total_compressed =
        split_stats.hot_compressed_bytes + split_stats.cold_compressed_bytes;
    let split_reports = vec![SplitReport {
        key: split.kind.key(),
        description: split.kind.description(),
        hot_variant_key: split.kind.hot_variant().key(),
        test_document_count: split_stats.test_document_count,
        cold_document_count: split_stats.cold_document_count,
        cold_document_ratio: split_stats.cold_document_count as f64
            / split_stats.test_document_count.max(1) as f64,
        hot_raw_cbor_bytes: split_stats.hot_raw_cbor_bytes,
        hot_compressed_bytes: split_stats.hot_compressed_bytes,
        cold_raw_cbor_bytes: split_stats.cold_raw_cbor_bytes,
        cold_compressed_bytes: split_stats.cold_compressed_bytes,
        total_raw_cbor_bytes: split_total_raw,
        total_compressed_bytes: split_total_compressed,
        total_compression_ratio: split_total_compressed as f64 / split_total_raw.max(1) as f64,
        hot_compressed_savings_vs_current_full: 1.0
            - (split_stats.hot_compressed_bytes as f64 / full_compressed),
        total_raw_savings_vs_current_full: 1.0 - (split_total_raw as f64 / full_raw),
        total_compressed_savings_vs_current_full: 1.0
            - (split_total_compressed as f64 / full_compressed),
        hot_cbor_encode_ms: millis(split_stats.hot_cbor_encode_elapsed),
        hot_compress_ms: millis(split_stats.hot_compress_elapsed),
        cold_cbor_encode_ms: millis(split_stats.cold_cbor_encode_elapsed),
        cold_compress_ms: millis(split_stats.cold_compress_elapsed),
        decode_ms: millis(split_stats.decode_elapsed),
        hot_decoded_document_count: split_stats.hot_decoded_document_count,
        cold_decoded_document_count: split_stats.cold_decoded_document_count,
        elapsed_ms: millis(split_stats.elapsed),
    }];

    Ok((variant_reports, split_reports))
}

fn encode_variant(document: &NormalizedDocument, variant: VariantKind) -> Result<Vec<u8>> {
    if variant == VariantKind::CurrentFull {
        return arcana::store::encode_document_cbor(document);
    }

    let shape = variant.shape();
    let payload = ShapePayload {
        document_id: (!shape.omit_document_id).then_some(document.document_id.as_str()),
        source: shape_source(&document.source, shape),
        identifiers: document
            .identifiers
            .iter()
            .map(|identifier| ShapeIdentifier {
                kind: identifier.kind.as_str(),
                value: identifier.value.as_str(),
                normalized_value: (!shape.omit_identifier_normalized)
                    .then_some(identifier.normalized_value.as_str()),
            })
            .collect(),
        bibliographic: shape_bibliographic(&document.bibliographic, shape),
        format: shape_format(&document.format, shape),
        source_hints: (!shape.omit_source_hints)
            .then_some(document.source_hints.as_ref())
            .flatten(),
        ranking_hints: document.ranking_hints.as_ref(),
    };

    let mut cbor = Vec::new();
    ciborium::into_writer(&payload, &mut cbor).context("failed to encode payload shape as CBOR")?;
    Ok(cbor)
}

fn encode_cold_description(description: &str) -> Result<Vec<u8>> {
    let mut cbor = Vec::new();
    ciborium::into_writer(description, &mut cbor)
        .context("failed to encode cold description as CBOR")?;
    Ok(cbor)
}

fn shape_source<'a>(source: &'a SourceProvenance, shape: ShapeOptions) -> Option<ShapeSource<'a>> {
    if shape.compact_source {
        if source.primary_source.is_none() && source.record_kind_hint.is_none() {
            None
        } else {
            Some(ShapeSource {
                adapter: None,
                record_id: None,
                namespace: None,
                primary_source: source.primary_source.as_deref(),
                record_kind_hint: source.record_kind_hint.as_deref(),
            })
        }
    } else {
        Some(ShapeSource {
            adapter: Some(source.adapter.as_str()),
            record_id: Some(source.record_id.as_str()),
            namespace: Some(source.namespace.as_str()),
            primary_source: source.primary_source.as_deref(),
            record_kind_hint: source.record_kind_hint.as_deref(),
        })
    }
}

fn shape_bibliographic<'a>(
    bibliographic: &'a BibliographicMetadata,
    shape: ShapeOptions,
) -> ShapeBibliographic<'a> {
    ShapeBibliographic {
        title: bibliographic.title.as_deref(),
        authors_display: bibliographic.authors_display.as_deref(),
        authors: non_empty_slice(&bibliographic.authors),
        publisher_or_venue: bibliographic.publisher_or_venue.as_deref(),
        edition: bibliographic.edition.as_deref(),
        subjects: (!shape.omit_subjects)
            .then_some(non_empty_slice(&bibliographic.subjects))
            .flatten(),
        description: (!shape.omit_description)
            .then_some(bibliographic.description.as_deref())
            .flatten(),
        year: bibliographic.year,
        language_codes: non_empty_slice(&bibliographic.language_codes),
        document_kind_hint: bibliographic.document_kind_hint.as_deref(),
    }
}

fn shape_format<'a>(format: &'a FormatMetadata, shape: ShapeOptions) -> ShapeFormat<'a> {
    ShapeFormat {
        extension: format.extension.as_deref(),
        content_type: format.content_type.as_deref(),
        filesize_bytes: format.filesize_bytes,
        original_filename: (!shape.omit_original_filename)
            .then_some(format.original_filename.as_deref())
            .flatten(),
        cover_url: (!shape.omit_cover_url)
            .then_some(format.cover_url.as_deref())
            .flatten(),
    }
}

fn non_empty_slice(values: &[String]) -> Option<&[String]> {
    (!values.is_empty()).then_some(values)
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

fn ensure_time_budget(started_at: Instant, args: &Args) -> Result<()> {
    if started_at.elapsed().as_secs() >= args.max_seconds {
        bail!(
            "payload shape bench exceeded --max-seconds={} before writing corpus/index files",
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
    println!("payload shape bench");
    println!("input: {}", report.input);
    println!("shards: {}", report.shards.len());
    match report.subset.as_ref() {
        Some(subset) if subset.is_active() => {
            println!("subset.languages_any: {}", subset.languages_any.join(", "));
        }
        _ => println!("subset: full"),
    }
    println!(
        "training_matched_documents: {}",
        report.training.matched_document_count
    );
    println!();
    println!(
        "{:<48} {:>8} {:>11} {:>12} {:>8} {:>11} {:>11}",
        "variant", "docs", "raw", "compressed", "ratio", "raw_save", "zstd_save"
    );
    for variant in &report.variants {
        println!(
            "{:<48} {:>8} {:>11} {:>12} {:>7.3} {:>10.1}% {:>10.1}%",
            variant.key,
            variant.test_document_count,
            human_size(variant.raw_cbor_bytes),
            human_size(variant.compressed_bytes),
            variant.compression_ratio,
            variant.raw_savings_vs_current_full * 100.0,
            variant.compressed_savings_vs_current_full * 100.0,
        );
    }

    if !report.splits.is_empty() {
        println!();
        println!(
            "{:<48} {:>8} {:>8} {:>11} {:>11} {:>12} {:>11}",
            "split", "docs", "cold", "hot_zstd", "cold_zstd", "total_zstd", "save"
        );
        for split in &report.splits {
            println!(
                "{:<48} {:>8} {:>8} {:>11} {:>11} {:>12} {:>10.1}%",
                split.key,
                split.test_document_count,
                split.cold_document_count,
                human_size(split.hot_compressed_bytes),
                human_size(split.cold_compressed_bytes),
                human_size(split.total_compressed_bytes),
                split.total_compressed_savings_vs_current_full * 100.0,
            );
        }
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
