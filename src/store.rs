use std::cell::{Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::corpus::{NormalizedDocument, normalize_identifier_value};

pub const AA_CORPUS_LAYOUT: &str = "sharded_sqlite_v1";
pub const AA_CORPUS_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_PAYLOAD_ZSTD_LEVEL: i32 = 3;

const SQLITE_BULK_PAGE_SIZE_BYTES: usize = 32 * 1024;
const SQLITE_BULK_CACHE_SIZE_KIB: i32 = -262_144;
const SQLITE_BULK_MMAP_SIZE_BYTES: usize = 1_073_741_824;
const SQLITE_READ_CACHE_SIZE_KIB: i32 = -65_536;
const SQLITE_READ_MMAP_SIZE_BYTES: usize = 1_073_741_824;
const SQLITE_BULK_COMMIT_EVERY_DOCUMENTS: usize = 10_000;
const MAX_DECOMPRESSED_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
enum SqliteJournalMode {
    Off,
    Wal,
    Memory,
}

#[derive(Debug, Clone, Copy)]
struct CorpusWriteOptions {
    journal_mode: SqliteJournalMode,
    commit_every_documents: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AaSubsetSpec {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub languages_any: Vec<String>,
    #[serde(default)]
    pub include_unknown_language: bool,
}

impl AaSubsetSpec {
    pub fn is_active(&self) -> bool {
        !self.languages_any.is_empty()
    }

    pub fn matches(&self, document: &NormalizedDocument) -> bool {
        if !self.is_active() {
            return true;
        }

        let languages = &document.bibliographic.language_codes;
        if languages.is_empty() {
            return self.include_unknown_language;
        }

        languages
            .iter()
            .any(|language| self.languages_any.contains(language))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorpusMeta {
    pub source: String,
    pub refresh_id: String,
    pub refreshed_at: String,
    pub input_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subset: Option<AaSubsetSpec>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CorpusStats {
    pub shard_count: usize,
    pub parsed_document_count: usize,
    pub document_count: usize,
    pub filtered_out_document_count: usize,
    pub identifier_count: usize,
}

impl CorpusStats {
    pub fn merge(&mut self, other: &Self) {
        self.shard_count += other.shard_count;
        self.parsed_document_count += other.parsed_document_count;
        self.document_count += other.document_count;
        self.filtered_out_document_count += other.filtered_out_document_count;
        self.identifier_count += other.identifier_count;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardManifestEntry {
    pub shard_id: usize,
    pub input_shard_name: String,
    pub db_path: String,
    pub parsed_document_count: usize,
    pub document_count: usize,
    pub filtered_out_document_count: usize,
    pub identifier_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AaCorpusManifest {
    pub kind: String,
    pub layout: String,
    pub schema_version: u32,
    pub source: String,
    pub refresh_id: String,
    pub refreshed_at: String,
    pub input_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subset: Option<AaSubsetSpec>,
    pub payload_codec: PayloadCodecManifest,
    pub router_path: String,
    pub stats: CorpusStats,
    pub shards: Vec<ShardManifestEntry>,
}

impl AaCorpusManifest {
    pub fn validate(&self) -> Result<()> {
        if self.kind != "aa_corpus_manifest" {
            bail!(
                "unsupported corpus manifest kind {:?}; expected \"aa_corpus_manifest\"",
                self.kind
            );
        }
        if self.layout != AA_CORPUS_LAYOUT {
            bail!(
                "unsupported corpus manifest layout {:?}; expected {:?}; run `arcana source aa refresh ...` first",
                self.layout,
                AA_CORPUS_LAYOUT,
            );
        }
        if self.schema_version != AA_CORPUS_SCHEMA_VERSION {
            bail!(
                "unsupported corpus manifest schema_version {}; expected {}; run `arcana source aa refresh ...` first",
                self.schema_version,
                AA_CORPUS_SCHEMA_VERSION,
            );
        }

        let mut shard_count = 0usize;
        let mut parsed_document_count = 0usize;
        let mut document_count = 0usize;
        let mut filtered_out_document_count = 0usize;
        let mut identifier_count = 0usize;
        let mut last_shard_id = None;

        for shard in &self.shards {
            if let Some(previous) = last_shard_id
                && shard.shard_id <= previous
            {
                bail!(
                    "corpus manifest shards are not strictly sorted by shard_id: {} then {}",
                    previous,
                    shard.shard_id
                );
            }
            if shard.db_path.trim().is_empty() {
                bail!(
                    "corpus manifest shard {} has an empty db_path",
                    shard.shard_id
                );
            }
            if shard.parsed_document_count
                != shard.document_count + shard.filtered_out_document_count
            {
                bail!(
                    "corpus manifest shard {} violates parsed=document+filtered",
                    shard.shard_id
                );
            }

            shard_count += 1;
            parsed_document_count += shard.parsed_document_count;
            document_count += shard.document_count;
            filtered_out_document_count += shard.filtered_out_document_count;
            identifier_count += shard.identifier_count;
            last_shard_id = Some(shard.shard_id);
        }

        if self.stats.shard_count != shard_count {
            bail!(
                "corpus manifest shard_count mismatch: stats={} actual={}",
                self.stats.shard_count,
                shard_count
            );
        }
        if self.stats.parsed_document_count != parsed_document_count {
            bail!(
                "corpus manifest parsed_document_count mismatch: stats={} actual={}",
                self.stats.parsed_document_count,
                parsed_document_count
            );
        }
        if self.stats.document_count != document_count {
            bail!(
                "corpus manifest document_count mismatch: stats={} actual={}",
                self.stats.document_count,
                document_count
            );
        }
        if self.stats.filtered_out_document_count != filtered_out_document_count {
            bail!(
                "corpus manifest filtered_out_document_count mismatch: stats={} actual={}",
                self.stats.filtered_out_document_count,
                filtered_out_document_count
            );
        }
        if self.stats.identifier_count != identifier_count {
            bail!(
                "corpus manifest identifier_count mismatch: stats={} actual={}",
                self.stats.identifier_count,
                identifier_count
            );
        }
        if self.stats.parsed_document_count
            != self.stats.document_count + self.stats.filtered_out_document_count
        {
            bail!("corpus manifest violates parsed=document+filtered");
        }
        self.payload_codec.validate()?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayloadCodecManifest {
    pub kind: String,
    pub zstd_level: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dictionary_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dictionary_size_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub train_document_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub train_raw_cbor_bytes: Option<u64>,
}

impl PayloadCodecManifest {
    pub fn plain_zstd(level: i32) -> Self {
        Self {
            kind: "zstd_cbor".to_string(),
            zstd_level: level,
            dictionary_path: None,
            dictionary_size_bytes: None,
            train_document_count: None,
            train_raw_cbor_bytes: None,
        }
    }

    pub fn zstd_dictionary(
        level: i32,
        dictionary_path: impl Into<String>,
        dictionary_size_bytes: usize,
        train_document_count: usize,
        train_raw_cbor_bytes: u64,
    ) -> Self {
        Self {
            kind: "zstd_cbor_dictionary".to_string(),
            zstd_level: level,
            dictionary_path: Some(dictionary_path.into()),
            dictionary_size_bytes: Some(dictionary_size_bytes),
            train_document_count: Some(train_document_count),
            train_raw_cbor_bytes: Some(train_raw_cbor_bytes),
        }
    }

    fn validate(&self) -> Result<()> {
        if self.zstd_level <= 0 {
            bail!("payload codec zstd_level must be positive");
        }
        match self.kind.as_str() {
            "zstd_cbor" => {
                if self.dictionary_path.is_some() || self.dictionary_size_bytes.is_some() {
                    bail!("plain zstd_cbor payload codec must not declare a dictionary");
                }
            }
            "zstd_cbor_dictionary" => {
                let Some(path) = self.dictionary_path.as_ref() else {
                    bail!("dictionary payload codec is missing dictionary_path");
                };
                if path.trim().is_empty() {
                    bail!("dictionary payload codec has an empty dictionary_path");
                }
                let Some(size) = self.dictionary_size_bytes else {
                    bail!("dictionary payload codec is missing dictionary_size_bytes");
                };
                if size == 0 {
                    bail!("dictionary payload codec dictionary_size_bytes must be positive");
                }
            }
            other => bail!("unsupported payload codec kind {:?}", other),
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct PayloadCodec {
    manifest: PayloadCodecManifest,
    dictionary: Arc<[u8]>,
}

impl PayloadCodec {
    pub fn plain_zstd(level: i32) -> Result<Self> {
        let manifest = PayloadCodecManifest::plain_zstd(level);
        manifest.validate()?;
        Ok(Self {
            manifest,
            dictionary: Arc::from([]),
        })
    }

    pub fn zstd_dictionary(
        level: i32,
        dictionary_path: impl Into<String>,
        dictionary: Vec<u8>,
        train_document_count: usize,
        train_raw_cbor_bytes: u64,
    ) -> Result<Self> {
        let manifest = PayloadCodecManifest::zstd_dictionary(
            level,
            dictionary_path,
            dictionary.len(),
            train_document_count,
            train_raw_cbor_bytes,
        );
        manifest.validate()?;
        Ok(Self {
            manifest,
            dictionary: Arc::from(dictionary),
        })
    }

    pub fn from_manifest(root: &Path, manifest: &PayloadCodecManifest) -> Result<Self> {
        manifest.validate()?;
        let dictionary = if let Some(dictionary_path) = manifest.dictionary_path.as_ref() {
            let path = root.join(dictionary_path);
            let bytes = fs::read(&path)
                .with_context(|| format!("failed to read payload dictionary {}", path.display()))?;
            if let Some(expected) = manifest.dictionary_size_bytes
                && bytes.len() != expected
            {
                bail!(
                    "payload dictionary size mismatch for {}: manifest={} actual={}",
                    path.display(),
                    expected,
                    bytes.len()
                );
            }
            Arc::from(bytes)
        } else {
            Arc::from([])
        };
        Ok(Self {
            manifest: manifest.clone(),
            dictionary,
        })
    }

    pub fn manifest(&self) -> &PayloadCodecManifest {
        &self.manifest
    }

    pub fn dictionary(&self) -> &[u8] {
        &self.dictionary
    }

    fn zstd_level(&self) -> i32 {
        self.manifest.zstd_level
    }
}

pub struct PayloadEncoder {
    compressor: zstd::bulk::Compressor<'static>,
}

impl PayloadEncoder {
    pub fn new(codec: &PayloadCodec) -> Result<Self> {
        Ok(Self {
            compressor: zstd::bulk::Compressor::with_dictionary(
                codec.zstd_level(),
                codec.dictionary(),
            )?,
        })
    }

    pub fn encode_document(&mut self, document: &NormalizedDocument) -> Result<Vec<u8>> {
        let cbor = encode_document_cbor(document)?;
        self.compressor
            .compress(&cbor)
            .context("failed to compress corpus document")
    }
}

pub struct PayloadDecoder {
    decompressor: zstd::bulk::Decompressor<'static>,
}

impl PayloadDecoder {
    pub fn new(codec: &PayloadCodec) -> Result<Self> {
        Ok(Self {
            decompressor: zstd::bulk::Decompressor::with_dictionary(codec.dictionary())?,
        })
    }

    pub fn decode_document(&mut self, payload: &[u8]) -> Result<NormalizedDocument> {
        let decoded = self
            .decompressor
            .decompress(payload, MAX_DECOMPRESSED_PAYLOAD_BYTES)
            .context("failed to decompress corpus document")?;
        ciborium::from_reader(Cursor::new(decoded)).context("failed to decode corpus document")
    }
}

#[derive(Debug, Clone)]
pub struct PreparedDocument {
    document_id: String,
    payload: Vec<u8>,
    identifiers: Vec<PreparedIdentifier>,
}

impl PreparedDocument {
    pub fn identifier_count(&self) -> usize {
        self.identifiers.len()
    }
}

#[derive(Debug, Clone)]
struct PreparedIdentifier {
    kind: String,
    normalized_value: String,
}

#[derive(Debug, Clone)]
pub struct ShardCorpusMeta {
    pub source: String,
    pub refresh_id: String,
    pub refreshed_at: String,
    pub input_path: String,
    pub input_shard_name: String,
    pub shard_id: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardWriteSummary {
    pub shard_id: usize,
    pub input_shard_name: String,
    pub parsed_document_count: usize,
    pub document_count: usize,
    pub filtered_out_document_count: usize,
    pub identifier_count: usize,
}

pub struct ShardCorpusWriter {
    conn: Connection,
    meta: ShardCorpusMeta,
    document_count: usize,
    identifier_count: usize,
    documents_in_transaction: usize,
    commit_count: usize,
    commit_every_documents: usize,
}

pub struct Corpus {
    root: PathBuf,
    manifest: AaCorpusManifest,
    meta: CorpusMeta,
    stats: CorpusStats,
    payload_codec: PayloadCodec,
    router: CachedReadConnection,
    shards: HashMap<usize, CachedReadConnection>,
}

struct CachedReadConnection {
    path: PathBuf,
    connection: RefCell<Option<Connection>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct DocumentLocation {
    shard_id: usize,
    doc_seq: i64,
}

impl SqliteJournalMode {
    fn pragma_value(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Wal => "WAL",
            Self::Memory => "MEMORY",
        }
    }

    fn synchronous_pragma(self) -> &'static str {
        match self {
            Self::Wal => "NORMAL",
            Self::Off | Self::Memory => "OFF",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Wal => "wal",
            Self::Memory => "memory",
        }
    }
}

impl CorpusWriteOptions {
    fn from_env() -> Result<Self> {
        let journal_mode = match std::env::var("ARCANA_SQLITE_JOURNAL_MODE") {
            Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
                "off" => SqliteJournalMode::Off,
                "wal" => SqliteJournalMode::Wal,
                "memory" => SqliteJournalMode::Memory,
                other => anyhow::bail!(
                    "invalid ARCANA_SQLITE_JOURNAL_MODE={other:?}; expected off|wal|memory"
                ),
            },
            Err(std::env::VarError::NotPresent) => SqliteJournalMode::Memory,
            Err(error) => return Err(error).context("failed to read ARCANA_SQLITE_JOURNAL_MODE"),
        };

        let commit_every_documents = match std::env::var("ARCANA_SQLITE_COMMIT_EVERY") {
            Ok(value) => value
                .trim()
                .parse::<usize>()
                .context("failed to parse ARCANA_SQLITE_COMMIT_EVERY as usize")?,
            Err(std::env::VarError::NotPresent) => SQLITE_BULK_COMMIT_EVERY_DOCUMENTS,
            Err(error) => return Err(error).context("failed to read ARCANA_SQLITE_COMMIT_EVERY"),
        };

        if commit_every_documents == 0 {
            bail!("ARCANA_SQLITE_COMMIT_EVERY must be greater than zero")
        }

        Ok(Self {
            journal_mode,
            commit_every_documents,
        })
    }
}

impl ShardCorpusWriter {
    pub fn create(path: &Path, meta: ShardCorpusMeta) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }

        let options = CorpusWriteOptions::from_env()?;
        let conn =
            Connection::open(path).with_context(|| format!("failed to open {}", path.display()))?;
        conn.execute_batch(&format!(
            "
            PRAGMA page_size = {SQLITE_BULK_PAGE_SIZE_BYTES};
            PRAGMA journal_mode = {};
            PRAGMA synchronous = {};
            PRAGMA temp_store = MEMORY;
            PRAGMA locking_mode = EXCLUSIVE;
            PRAGMA foreign_keys = OFF;
            PRAGMA automatic_index = OFF;
            PRAGMA cache_size = {SQLITE_BULK_CACHE_SIZE_KIB};
            PRAGMA mmap_size = {SQLITE_BULK_MMAP_SIZE_BYTES};
            BEGIN IMMEDIATE;

            CREATE TABLE meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            ) WITHOUT ROWID;

            CREATE TABLE documents (
                doc_seq INTEGER PRIMARY KEY,
                document_id TEXT NOT NULL,
                payload BLOB NOT NULL
            ) WITHOUT ROWID;

            CREATE TABLE identifiers (
                -- Keep doc_seq first for bulk-ingest locality.
                -- Exact lookup uses identifiers_kind_value_idx below.
                doc_seq INTEGER NOT NULL,
                kind TEXT NOT NULL,
                normalized_value TEXT NOT NULL,
                PRIMARY KEY(doc_seq, kind, normalized_value)
            ) WITHOUT ROWID;
            ",
            options.journal_mode.pragma_value(),
            options.journal_mode.synchronous_pragma(),
        ))
        .context("failed to initialize SQLite shard corpus schema")?;

        eprintln!(
            "aa refresh sqlite shard settings: shard={} journal_mode={} synchronous={} commit_every={} page_size={} cache_size_kib={} mmap_size={} path={}",
            meta.shard_id,
            options.journal_mode.name(),
            options
                .journal_mode
                .synchronous_pragma()
                .to_ascii_lowercase(),
            options.commit_every_documents,
            SQLITE_BULK_PAGE_SIZE_BYTES,
            SQLITE_BULK_CACHE_SIZE_KIB,
            SQLITE_BULK_MMAP_SIZE_BYTES,
            path.display(),
        );

        Ok(Self {
            conn,
            meta,
            document_count: 0,
            identifier_count: 0,
            documents_in_transaction: 0,
            commit_count: 0,
            commit_every_documents: options.commit_every_documents,
        })
    }

    pub fn insert(&mut self, document: &PreparedDocument) -> Result<()> {
        self.insert_batch(std::slice::from_ref(document))
    }

    pub fn insert_batch(&mut self, documents: &[PreparedDocument]) -> Result<()> {
        if documents.is_empty() {
            return Ok(());
        }

        let mut insert_document = self.conn.prepare_cached(
            "
            INSERT INTO documents (doc_seq, document_id, payload)
            VALUES (?, ?, ?)
            ",
        )?;
        let mut insert_identifier = self.conn.prepare_cached(
            "
            INSERT INTO identifiers (doc_seq, kind, normalized_value)
            VALUES (?, ?, ?)
            ",
        )?;

        let mut identifier_count = 0usize;
        for (offset, document) in documents.iter().enumerate() {
            let doc_seq = (self.document_count + offset + 1) as i64;
            insert_document.execute(params![doc_seq, &document.document_id, &document.payload,])?;

            for identifier in &document.identifiers {
                insert_identifier.execute(params![
                    doc_seq,
                    &identifier.kind,
                    &identifier.normalized_value,
                ])?;
            }
            identifier_count += document.identifiers.len();
        }

        self.document_count += documents.len();
        self.identifier_count += identifier_count;
        self.documents_in_transaction += documents.len();
        if self.documents_in_transaction >= self.commit_every_documents {
            let tx_docs = self.documents_in_transaction;
            let started_at = Instant::now();
            self.conn.execute_batch("COMMIT; BEGIN IMMEDIATE;")?;
            self.commit_count += 1;
            eprintln!(
                "aa refresh sqlite shard commit: shard={} commits={} docs={} tx_docs={} elapsed={}",
                self.meta.shard_id,
                self.commit_count,
                self.document_count,
                tx_docs,
                format_elapsed(started_at.elapsed()),
            );
            self.documents_in_transaction = 0;
        }

        Ok(())
    }

    pub fn finish(
        self,
        parsed_document_count: usize,
        filtered_out_document_count: usize,
    ) -> Result<ShardWriteSummary> {
        let conn = self.conn;
        let meta = self.meta;
        let summary = ShardWriteSummary {
            shard_id: meta.shard_id,
            input_shard_name: meta.input_shard_name.clone(),
            parsed_document_count,
            document_count: self.document_count,
            filtered_out_document_count,
            identifier_count: self.identifier_count,
        };

        let mut insert_meta = conn.prepare_cached("INSERT INTO meta (key, value) VALUES (?, ?)")?;
        for (key, value) in [
            ("schema_version", AA_CORPUS_SCHEMA_VERSION.to_string()),
            ("source", meta.source),
            ("refresh_id", meta.refresh_id),
            ("refreshed_at", meta.refreshed_at),
            ("input_path", meta.input_path),
            ("input_shard_name", summary.input_shard_name.clone()),
            ("shard_id", summary.shard_id.to_string()),
            (
                "parsed_document_count",
                summary.parsed_document_count.to_string(),
            ),
            ("document_count", summary.document_count.to_string()),
            (
                "filtered_out_document_count",
                summary.filtered_out_document_count.to_string(),
            ),
            ("identifier_count", summary.identifier_count.to_string()),
        ] {
            insert_meta.execute(params![key, value])?;
        }
        drop(insert_meta);

        eprintln!(
            "aa refresh sqlite shard finalize: shard={} docs={} ids={} parsed={} filtered={}",
            summary.shard_id,
            summary.document_count,
            summary.identifier_count,
            summary.parsed_document_count,
            summary.filtered_out_document_count,
        );
        let finalize_started_at = Instant::now();
        conn.execute_batch(
            "
            CREATE INDEX identifiers_kind_value_idx
                ON identifiers(kind, normalized_value, doc_seq);
            COMMIT;
            ",
        )?;
        eprintln!(
            "aa refresh sqlite shard finalize: shard={} exact lookup index ready in {}",
            summary.shard_id,
            format_elapsed(finalize_started_at.elapsed()),
        );

        Ok(summary)
    }
}

impl Corpus {
    pub fn open(root: &Path) -> Result<Self> {
        let manifest = read_manifest(root)?;
        let router_path = crate::workspace::source_corpus_router_path(root);
        if !router_path.exists() {
            bail!(
                "corpus router does not exist at {}; run `arcana source aa refresh ...` first",
                router_path.display()
            );
        }

        let mut shards = HashMap::with_capacity(manifest.shards.len());
        for shard in &manifest.shards {
            let path = root.join(&shard.db_path);
            if !path.exists() {
                bail!("corpus manifest lists missing shard db {}", path.display());
            }
            shards.insert(shard.shard_id, CachedReadConnection::new(path));
        }

        let payload_codec = PayloadCodec::from_manifest(root, &manifest.payload_codec)?;
        let meta = CorpusMeta {
            source: manifest.source.clone(),
            refresh_id: manifest.refresh_id.clone(),
            refreshed_at: manifest.refreshed_at.clone(),
            input_path: manifest.input_path.clone(),
            subset: manifest.subset.clone(),
        };

        Ok(Self {
            root: root.to_path_buf(),
            stats: manifest.stats,
            meta,
            manifest,
            payload_codec,
            router: CachedReadConnection::new(router_path),
            shards,
        })
    }

    pub fn meta(&self) -> &CorpusMeta {
        &self.meta
    }

    pub fn stats(&self) -> &CorpusStats {
        &self.stats
    }

    pub fn manifest(&self) -> &AaCorpusManifest {
        &self.manifest
    }

    pub fn read_document(&self, document_id: &str) -> Result<Option<NormalizedDocument>> {
        let router = self.router.connection()?;
        let Some(location) = lookup_document_location(&router, document_id)? else {
            return Ok(None);
        };
        let shard = self.shard(location.shard_id)?.connection()?;
        read_document_from_shard(&shard, location.doc_seq, &self.payload_codec)
    }

    pub fn read_documents(&self, document_ids: &[String]) -> Result<Vec<NormalizedDocument>> {
        if document_ids.is_empty() {
            return Ok(Vec::new());
        }

        let router = self.router.connection()?;
        let mut by_shard: BTreeMap<usize, Vec<(usize, String, i64)>> = BTreeMap::new();
        for (position, document_id) in document_ids.iter().enumerate() {
            let Some(location) = lookup_document_location(&router, document_id)? else {
                bail!("document not found: {document_id}");
            };
            by_shard.entry(location.shard_id).or_default().push((
                position,
                document_id.clone(),
                location.doc_seq,
            ));
        }

        let mut by_position: Vec<Option<NormalizedDocument>> = vec![None; document_ids.len()];
        for (shard_id, items) in by_shard {
            let conn = self.shard(shard_id)?.connection()?;
            let mut decoder = PayloadDecoder::new(&self.payload_codec)?;
            let mut stmt =
                conn.prepare_cached("SELECT payload FROM documents WHERE doc_seq = ?")?;

            for (position, document_id, doc_seq) in items {
                let payload = stmt
                    .query_row([doc_seq], |row| row.get::<_, Vec<u8>>(0))
                    .optional()?;
                let payload =
                    payload.ok_or_else(|| anyhow::anyhow!("document not found: {document_id}"))?;
                by_position[position] = Some(decoder.decode_document(&payload)?);
            }
        }

        by_position
            .into_iter()
            .enumerate()
            .map(|(index, document)| {
                document
                    .ok_or_else(|| anyhow::anyhow!("document not found: {}", document_ids[index]))
            })
            .collect()
    }

    pub fn read_documents_by_identifier(
        &self,
        kinds: &[&str],
        value: &str,
    ) -> Result<Vec<NormalizedDocument>> {
        let normalized_kinds: Vec<_> = kinds
            .iter()
            .filter_map(|kind| {
                normalize_identifier_value(kind, value).map(|normalized| (*kind, normalized))
            })
            .collect();
        if normalized_kinds.is_empty() {
            return Ok(Vec::new());
        }

        let mut locations = BTreeSet::new();
        for shard in &self.manifest.shards {
            let conn = self.shard(shard.shard_id)?.connection()?;
            let mut stmt = conn.prepare_cached(
                "
                SELECT doc_seq FROM identifiers
                WHERE kind = ? AND normalized_value = ?
                ORDER BY doc_seq
                ",
            )?;
            for (kind, normalized) in &normalized_kinds {
                let rows = stmt.query_map(params![kind, normalized], |row| row.get::<_, i64>(0))?;
                for row in rows {
                    locations.insert(DocumentLocation {
                        shard_id: shard.shard_id,
                        doc_seq: row?,
                    });
                }
            }
        }

        self.read_documents_by_location(&locations.into_iter().collect::<Vec<_>>())
    }

    fn read_documents_by_location(
        &self,
        locations: &[DocumentLocation],
    ) -> Result<Vec<NormalizedDocument>> {
        if locations.is_empty() {
            return Ok(Vec::new());
        }

        let mut by_shard: BTreeMap<usize, Vec<(usize, i64)>> = BTreeMap::new();
        for (position, location) in locations.iter().copied().enumerate() {
            by_shard
                .entry(location.shard_id)
                .or_default()
                .push((position, location.doc_seq));
        }

        let mut by_position: Vec<Option<NormalizedDocument>> = vec![None; locations.len()];
        for (shard_id, items) in by_shard {
            let conn = self.shard(shard_id)?.connection()?;
            let mut decoder = PayloadDecoder::new(&self.payload_codec)?;
            let mut stmt =
                conn.prepare_cached("SELECT payload FROM documents WHERE doc_seq = ?")?;

            for (position, doc_seq) in items {
                let payload = stmt
                    .query_row([doc_seq], |row| row.get::<_, Vec<u8>>(0))
                    .optional()?;
                let payload = payload.ok_or_else(|| {
                    anyhow::anyhow!(
                        "document not found: shard_id={} doc_seq={}",
                        shard_id,
                        doc_seq
                    )
                })?;
                by_position[position] = Some(decoder.decode_document(&payload)?);
            }
        }

        by_position
            .into_iter()
            .enumerate()
            .map(|(index, document)| {
                document.ok_or_else(|| {
                    anyhow::anyhow!("document not found for location {:?}", locations[index])
                })
            })
            .collect()
    }

    pub fn stream_documents(
        &self,
        mut visit: impl FnMut(NormalizedDocument) -> Result<()>,
    ) -> Result<usize> {
        let mut count = 0usize;
        for shard in &self.manifest.shards {
            let conn = self.shard(shard.shard_id)?.connection()?;
            let mut decoder = PayloadDecoder::new(&self.payload_codec)?;
            let mut stmt = conn.prepare_cached("SELECT payload FROM documents ORDER BY doc_seq")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let payload: Vec<u8> = row.get(0)?;
                visit(decoder.decode_document(&payload)?)?;
                count += 1;
            }
        }
        Ok(count)
    }

    fn shard(&self, shard_id: usize) -> Result<&CachedReadConnection> {
        self.shards.get(&shard_id).ok_or_else(|| {
            anyhow::anyhow!(
                "corpus router references unknown shard_id {} under {}",
                shard_id,
                self.root.display()
            )
        })
    }
}

impl CachedReadConnection {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            connection: RefCell::new(None),
        }
    }

    fn connection(&self) -> Result<Ref<'_, Connection>> {
        if self.connection.borrow().is_none() {
            *self.connection.borrow_mut() = Some(open_read_connection(&self.path)?);
        }

        Ref::filter_map(self.connection.borrow(), Option::as_ref).map_err(|_| {
            anyhow::anyhow!("read connection cache is empty for {}", self.path.display())
        })
    }
}

pub fn prepare_document(document: NormalizedDocument) -> Result<PreparedDocument> {
    let codec = PayloadCodec::plain_zstd(DEFAULT_PAYLOAD_ZSTD_LEVEL)?;
    let mut encoder = PayloadEncoder::new(&codec)?;
    prepare_document_with_encoder(document, &mut encoder)
}

pub fn prepare_document_with_encoder(
    document: NormalizedDocument,
    encoder: &mut PayloadEncoder,
) -> Result<PreparedDocument> {
    let payload = encoder.encode_document(&document)?;
    Ok(PreparedDocument {
        document_id: document.document_id,
        payload,
        identifiers: document
            .identifiers
            .into_iter()
            .map(|identifier| PreparedIdentifier {
                kind: identifier.kind,
                normalized_value: identifier.normalized_value,
            })
            .collect(),
    })
}

pub fn write_manifest(root: &Path, manifest: &AaCorpusManifest) -> Result<()> {
    manifest.validate()?;
    crate::workspace::write_yaml_atomic(
        &crate::workspace::source_corpus_manifest_path(root),
        manifest,
    )
}

pub fn read_manifest(root: &Path) -> Result<AaCorpusManifest> {
    ensure_corpus_root_layout(root)?;
    let path = crate::workspace::source_corpus_manifest_path(root);
    let manifest: AaCorpusManifest = serde_yaml::from_str(
        &fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", path.display()))?;
    manifest.validate()?;
    Ok(manifest)
}

pub fn build_router(root: &Path, manifest: &AaCorpusManifest) -> Result<()> {
    manifest.validate()?;

    let router_path = crate::workspace::source_corpus_router_path(root);
    if let Some(parent) = router_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    let conn = Connection::open(&router_path)
        .with_context(|| format!("failed to open {}", router_path.display()))?;
    conn.execute_batch(
        "
        PRAGMA page_size = 32768;
        PRAGMA journal_mode = MEMORY;
        PRAGMA synchronous = OFF;
        PRAGMA temp_store = MEMORY;
        PRAGMA locking_mode = EXCLUSIVE;
        BEGIN IMMEDIATE;

        CREATE TABLE meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        ) WITHOUT ROWID;

        CREATE TABLE documents (
            document_id TEXT PRIMARY KEY,
            shard_id INTEGER NOT NULL,
            doc_seq INTEGER NOT NULL
        ) WITHOUT ROWID;
        ",
    )?;

    let mut insert_document = conn.prepare_cached(
        "INSERT INTO documents (document_id, shard_id, doc_seq) VALUES (?, ?, ?)",
    )?;
    let mut inserted = 0usize;
    for shard in &manifest.shards {
        let shard_path = root.join(&shard.db_path);
        stream_document_locations_from_shard_path(&shard_path, |doc_seq, document_id| {
            insert_document.execute(params![document_id, shard.shard_id, doc_seq])?;
            inserted += 1;
            Ok(())
        })?;
    }
    drop(insert_document);

    let mut insert_meta = conn.prepare_cached("INSERT INTO meta (key, value) VALUES (?, ?)")?;
    for (key, value) in [
        ("schema_version", AA_CORPUS_SCHEMA_VERSION.to_string()),
        ("source", manifest.source.clone()),
        ("refresh_id", manifest.refresh_id.clone()),
        ("refreshed_at", manifest.refreshed_at.clone()),
        ("document_count", inserted.to_string()),
    ] {
        insert_meta.execute(params![key, value])?;
    }
    drop(insert_meta);
    conn.execute_batch("COMMIT;")?;

    if inserted != manifest.stats.document_count {
        bail!(
            "router document_count mismatch: built={} manifest={}",
            inserted,
            manifest.stats.document_count
        );
    }

    Ok(())
}

pub fn read_document(root: &Path, document_id: &str) -> Result<Option<NormalizedDocument>> {
    Corpus::open(root)?.read_document(document_id)
}

pub fn read_documents(root: &Path, document_ids: &[String]) -> Result<Vec<NormalizedDocument>> {
    Corpus::open(root)?.read_documents(document_ids)
}

pub fn read_documents_by_identifier(
    root: &Path,
    kinds: &[&str],
    value: &str,
) -> Result<Vec<NormalizedDocument>> {
    Corpus::open(root)?.read_documents_by_identifier(kinds, value)
}

pub fn stream_documents(
    root: &Path,
    visit: impl FnMut(NormalizedDocument) -> Result<()>,
) -> Result<usize> {
    Corpus::open(root)?.stream_documents(visit)
}

pub fn read_stats(root: &Path) -> Result<CorpusStats> {
    Ok(*Corpus::open(root)?.stats())
}

pub fn read_meta(root: &Path) -> Result<CorpusMeta> {
    Ok(Corpus::open(root)?.meta().clone())
}

fn ensure_corpus_root_layout(root: &Path) -> Result<()> {
    if root.is_file() {
        bail!(
            "corpus at {} uses an old incompatible file layout; run `arcana source aa refresh ...` first",
            root.display()
        );
    }
    if !root.exists() {
        bail!(
            "live corpus does not exist at {}; run `arcana source aa refresh ...` first",
            root.display()
        );
    }
    if !root.is_dir() {
        bail!(
            "corpus path is not a directory: {}; run `arcana source aa refresh ...` first",
            root.display()
        );
    }

    let manifest_path = crate::workspace::source_corpus_manifest_path(root);
    if !manifest_path.exists() {
        bail!(
            "corpus manifest does not exist at {}; run `arcana source aa refresh ...` first",
            manifest_path.display()
        );
    }

    Ok(())
}

fn lookup_document_location(
    conn: &Connection,
    document_id: &str,
) -> Result<Option<DocumentLocation>> {
    conn.prepare_cached(
        "
            SELECT shard_id, doc_seq FROM documents
            WHERE document_id = ?
            LIMIT 1
            ",
    )?
    .query_row([document_id], |row| {
        Ok(DocumentLocation {
            shard_id: row.get::<_, i64>(0)?.max(0) as usize,
            doc_seq: row.get::<_, i64>(1)?,
        })
    })
    .optional()
    .map_err(Into::into)
}

fn read_document_from_shard(
    conn: &Connection,
    doc_seq: i64,
    codec: &PayloadCodec,
) -> Result<Option<NormalizedDocument>> {
    let mut decoder = PayloadDecoder::new(codec)?;
    let payload = conn
        .prepare_cached("SELECT payload FROM documents WHERE doc_seq = ?")?
        .query_row([doc_seq], |row| row.get::<_, Vec<u8>>(0))
        .optional()?;
    payload
        .map(|payload| decoder.decode_document(&payload))
        .transpose()
}

fn stream_document_locations_from_shard_path(
    path: &Path,
    mut visit: impl FnMut(i64, &str) -> Result<()>,
) -> Result<()> {
    let conn = open_read_connection(path)?;
    let mut stmt =
        conn.prepare_cached("SELECT doc_seq, document_id FROM documents ORDER BY doc_seq")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let doc_seq: i64 = row.get(0)?;
        let document_id: String = row.get(1)?;
        visit(doc_seq, &document_id)?;
    }
    Ok(())
}

fn open_read_connection(path: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("failed to open {}", path.display()))?;
    apply_read_pragmas(&conn)?;
    Ok(conn)
}

fn apply_read_pragmas(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "
        PRAGMA query_only = ON;
        PRAGMA temp_store = MEMORY;
        ",
    )?;
    conn.pragma_update(None, "cache_size", SQLITE_READ_CACHE_SIZE_KIB)?;
    conn.pragma_update(None, "mmap_size", SQLITE_READ_MMAP_SIZE_BYTES)?;
    Ok(())
}

pub fn encode_document_cbor(document: &NormalizedDocument) -> Result<Vec<u8>> {
    let mut cbor = Vec::new();
    ciborium::into_writer(document, &mut cbor)
        .context("failed to encode corpus document as CBOR")?;
    Ok(cbor)
}

fn format_elapsed(elapsed: std::time::Duration) -> String {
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

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::corpus::{
        BibliographicMetadata, FormatMetadata, NormalizedDocument, NormalizedIdentifier,
        RankingHints, SourceProvenance,
    };

    use super::{
        AaCorpusManifest, AaSubsetSpec, CorpusMeta, CorpusStats, ShardCorpusMeta,
        ShardCorpusWriter, ShardManifestEntry, build_router, prepare_document, read_document,
        read_documents_by_identifier, read_manifest, read_stats, stream_documents, write_manifest,
    };

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-store-test-{name}-{nonce}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn make_document(
        document_id: &str,
        record_id: &str,
        language: Option<&str>,
        identifier_kind: &str,
        identifier_value: &str,
    ) -> NormalizedDocument {
        NormalizedDocument {
            document_id: document_id.to_string(),
            source: SourceProvenance {
                adapter: "aa".to_string(),
                record_id: record_id.to_string(),
                namespace: "aa".to_string(),
                primary_source: Some("aa".to_string()),
                record_kind_hint: None,
            },
            identifiers: vec![NormalizedIdentifier {
                kind: identifier_kind.to_string(),
                value: identifier_value.to_string(),
                normalized_value: identifier_value.to_string(),
            }],
            bibliographic: BibliographicMetadata {
                title: Some(document_id.to_string()),
                authors_display: Some("Ada".to_string()),
                authors: vec!["Ada".to_string()],
                publisher_or_venue: None,
                edition: None,
                subjects: vec![],
                description: None,
                year: Some(2024),
                language_codes: language
                    .into_iter()
                    .map(|value| value.to_string())
                    .collect(),
                document_kind_hint: Some("book".to_string()),
            },
            format: FormatMetadata {
                extension: Some("pdf".to_string()),
                content_type: Some("book".to_string()),
                filesize_bytes: None,
                original_filename: Some(format!("{document_id}.pdf")),
                cover_url: None,
            },
            source_hints: None,
            ranking_hints: Some(RankingHints {
                source_rank: Some(1),
            }),
        }
    }

    #[test]
    fn writes_and_reads_sharded_corpus() {
        let root = temp_dir("sharded");
        let shard0 = crate::workspace::source_corpus_shard_db_path(&root, 0);
        let shard1 = crate::workspace::source_corpus_shard_db_path(&root, 1);

        let doc0 = make_document(
            "aa:example-0",
            "example-0",
            Some("en"),
            "md5",
            "abcdef0123456789abcdef0123456789",
        );
        let doc1 = make_document(
            "aa:example-1",
            "example-1",
            Some("fr"),
            "doi",
            "10.1000/example",
        );

        let mut writer0 = ShardCorpusWriter::create(
            &shard0,
            ShardCorpusMeta {
                source: "aa".to_string(),
                refresh_id: "test".to_string(),
                refreshed_at: "2026-04-01T00:00:00Z".to_string(),
                input_path: "/tmp/input".to_string(),
                input_shard_name: "aarecords__0.json.gz".to_string(),
                shard_id: 0,
            },
        )
        .unwrap();
        writer0
            .insert(&prepare_document(doc0.clone()).unwrap())
            .unwrap();
        let shard0_summary = writer0.finish(1, 0).unwrap();

        let mut writer1 = ShardCorpusWriter::create(
            &shard1,
            ShardCorpusMeta {
                source: "aa".to_string(),
                refresh_id: "test".to_string(),
                refreshed_at: "2026-04-01T00:00:00Z".to_string(),
                input_path: "/tmp/input".to_string(),
                input_shard_name: "aarecords__1.json.gz".to_string(),
                shard_id: 1,
            },
        )
        .unwrap();
        writer1
            .insert(&prepare_document(doc1.clone()).unwrap())
            .unwrap();
        let shard1_summary = writer1.finish(1, 0).unwrap();

        let manifest = AaCorpusManifest {
            kind: "aa_corpus_manifest".to_string(),
            layout: super::AA_CORPUS_LAYOUT.to_string(),
            schema_version: super::AA_CORPUS_SCHEMA_VERSION,
            source: "aa".to_string(),
            refresh_id: "test".to_string(),
            refreshed_at: "2026-04-01T00:00:00Z".to_string(),
            input_path: "/tmp/input".to_string(),
            subset: Some(AaSubsetSpec {
                languages_any: vec!["en".to_string(), "fr".to_string()],
                include_unknown_language: false,
            }),
            payload_codec: super::PayloadCodecManifest::plain_zstd(
                super::DEFAULT_PAYLOAD_ZSTD_LEVEL,
            ),
            router_path: "router.sqlite".to_string(),
            stats: CorpusStats {
                shard_count: 2,
                parsed_document_count: 2,
                document_count: 2,
                filtered_out_document_count: 0,
                identifier_count: 2,
            },
            shards: vec![
                ShardManifestEntry {
                    shard_id: shard0_summary.shard_id,
                    input_shard_name: shard0_summary.input_shard_name.clone(),
                    db_path: "shards/00000.sqlite".to_string(),
                    parsed_document_count: shard0_summary.parsed_document_count,
                    document_count: shard0_summary.document_count,
                    filtered_out_document_count: shard0_summary.filtered_out_document_count,
                    identifier_count: shard0_summary.identifier_count,
                },
                ShardManifestEntry {
                    shard_id: shard1_summary.shard_id,
                    input_shard_name: shard1_summary.input_shard_name.clone(),
                    db_path: "shards/00001.sqlite".to_string(),
                    parsed_document_count: shard1_summary.parsed_document_count,
                    document_count: shard1_summary.document_count,
                    filtered_out_document_count: shard1_summary.filtered_out_document_count,
                    identifier_count: shard1_summary.identifier_count,
                },
            ],
        };

        write_manifest(&root, &manifest).unwrap();
        build_router(&root, &manifest).unwrap();

        assert_eq!(read_manifest(&root).unwrap(), manifest);
        assert_eq!(read_stats(&root).unwrap(), manifest.stats);
        assert_eq!(
            read_document(&root, "aa:example-0").unwrap(),
            Some(doc0.clone())
        );
        assert_eq!(
            read_document(&root, "aa:example-1").unwrap(),
            Some(doc1.clone())
        );
        assert_eq!(
            read_documents_by_identifier(&root, &["md5"], "abcdef0123456789abcdef0123456789")
                .unwrap(),
            vec![doc0.clone()]
        );

        let mut streamed = Vec::new();
        let count = stream_documents(&root, |document| {
            streamed.push(document.document_id.clone());
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 2);
        assert_eq!(streamed, vec!["aa:example-0", "aa:example-1"]);

        let meta = super::read_meta(&root).unwrap();
        assert_eq!(
            meta,
            CorpusMeta {
                source: "aa".to_string(),
                refresh_id: "test".to_string(),
                refreshed_at: "2026-04-01T00:00:00Z".to_string(),
                input_path: "/tmp/input".to_string(),
                subset: manifest.subset.clone(),
            }
        );

        let corpus = super::Corpus::open(&root).unwrap();
        assert!(corpus.router.connection.borrow().is_none());
        assert!(
            corpus
                .shards
                .values()
                .all(|shard| shard.connection.borrow().is_none())
        );
        for _ in 0..2 {
            assert_eq!(
                corpus.read_document("aa:example-0").unwrap(),
                Some(doc0.clone())
            );
            assert_eq!(
                corpus
                    .read_documents_by_identifier(&["md5"], "abcdef0123456789abcdef0123456789")
                    .unwrap(),
                vec![doc0.clone()]
            );
        }
        assert!(corpus.router.connection.borrow().is_some());
        assert!(
            corpus
                .shards
                .values()
                .all(|shard| shard.connection.borrow().is_some())
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn shard_schema_uses_local_doc_seq_for_compact_identifiers() {
        let root = temp_dir("doc-seq-identifiers");
        let shard = crate::workspace::source_corpus_shard_db_path(&root, 0);

        let mut writer = ShardCorpusWriter::create(
            &shard,
            ShardCorpusMeta {
                source: "aa".to_string(),
                refresh_id: "test".to_string(),
                refreshed_at: "2026-04-02T00:00:00Z".to_string(),
                input_path: "/tmp/input".to_string(),
                input_shard_name: "aarecords__0.json.gz".to_string(),
                shard_id: 0,
            },
        )
        .unwrap();
        writer
            .insert(
                &prepare_document(make_document("aa:doc", "doc", Some("en"), "md5", "a")).unwrap(),
            )
            .unwrap();
        writer.finish(1, 0).unwrap();

        let conn = rusqlite::Connection::open(&shard).unwrap();
        let columns = conn
            .prepare("PRAGMA table_info(documents)")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(columns, vec!["doc_seq", "document_id", "payload"]);

        let indexes = conn
            .prepare("PRAGMA index_list(documents)")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert!(
            indexes
                .iter()
                .all(|name| name != "documents_source_record_idx")
        );

        let identifier_columns = conn
            .prepare("PRAGMA table_info(identifiers)")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            identifier_columns,
            vec!["doc_seq", "kind", "normalized_value"]
        );

        let identifier_indexes = conn
            .prepare("PRAGMA index_list(identifiers)")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert!(
            identifier_indexes
                .iter()
                .any(|name| name == "identifiers_kind_value_idx")
        );

        let doc_seq: i64 = conn
            .query_row(
                "SELECT doc_seq FROM identifiers WHERE kind = ? AND normalized_value = ?",
                ["md5", "a"],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(doc_seq, 1);

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn subset_matches_language_codes() {
        let doc = make_document("aa:doc", "doc", Some("fr"), "md5", "a");
        let subset = AaSubsetSpec {
            languages_any: vec!["en".to_string(), "fr".to_string()],
            include_unknown_language: false,
        };
        assert!(subset.matches(&doc));
    }
}
