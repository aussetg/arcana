use std::io::Cursor;
use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};

use crate::corpus::{NormalizedDocument, normalize_identifier_value};

const PAYLOAD_COMPRESSION_LEVEL: i32 = 3;

#[derive(Debug, Clone)]
pub struct CorpusMeta {
    pub source: String,
    pub refresh_id: String,
    pub refreshed_at: String,
    pub input_path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CorpusStats {
    pub document_count: usize,
    pub identifier_count: usize,
}

#[derive(Debug, Clone)]
pub struct PreparedDocument {
    document_id: String,
    source_adapter: String,
    source_record_id: String,
    title: Option<String>,
    authors_display: Option<String>,
    year: Option<i32>,
    extension: Option<String>,
    content_type: Option<String>,
    primary_source: Option<String>,
    document_kind_hint: Option<String>,
    source_rank: Option<i64>,
    original_filename: Option<String>,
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
    value: String,
    normalized_value: String,
}

pub struct CorpusWriter {
    conn: Connection,
    meta: CorpusMeta,
    stats: CorpusStats,
}

impl CorpusWriter {
    pub fn create(path: &Path, meta: CorpusMeta) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }

        let conn =
            Connection::open(path).with_context(|| format!("failed to open {}", path.display()))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = OFF;
            PRAGMA synchronous = OFF;
            PRAGMA temp_store = MEMORY;
            PRAGMA locking_mode = EXCLUSIVE;
            BEGIN IMMEDIATE;

            CREATE TABLE meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE documents (
                document_id TEXT PRIMARY KEY,
                source_adapter TEXT NOT NULL,
                source_record_id TEXT NOT NULL,
                title TEXT,
                authors_display TEXT,
                year INTEGER,
                extension TEXT,
                content_type TEXT,
                primary_source TEXT,
                document_kind_hint TEXT,
                source_rank INTEGER,
                original_filename TEXT,
                payload BLOB NOT NULL
            );

            CREATE INDEX documents_source_record_idx
                ON documents(source_adapter, source_record_id);

            CREATE TABLE identifiers (
                document_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                value TEXT NOT NULL,
                normalized_value TEXT NOT NULL,
                PRIMARY KEY(document_id, kind, normalized_value)
            );

            CREATE INDEX identifiers_kind_value_idx
                ON identifiers(kind, normalized_value);
            ",
        )
        .context("failed to initialize SQLite corpus schema")?;

        Ok(Self {
            conn,
            meta,
            stats: CorpusStats::default(),
        })
    }

    pub fn insert(&mut self, document: &PreparedDocument) -> Result<()> {
        self.conn
            .prepare_cached(
                "
                INSERT INTO documents (
                    document_id,
                    source_adapter,
                    source_record_id,
                    title,
                    authors_display,
                    year,
                    extension,
                    content_type,
                    primary_source,
                    document_kind_hint,
                    source_rank,
                    original_filename,
                    payload
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ",
            )?
            .execute(params![
                &document.document_id,
                &document.source_adapter,
                &document.source_record_id,
                &document.title,
                &document.authors_display,
                &document.year,
                &document.extension,
                &document.content_type,
                &document.primary_source,
                &document.document_kind_hint,
                &document.source_rank,
                &document.original_filename,
                &document.payload,
            ])?;

        let mut insert_identifier = self.conn.prepare_cached(
            "
            INSERT INTO identifiers (document_id, kind, value, normalized_value)
            VALUES (?, ?, ?, ?)
            ",
        )?;
        for identifier in &document.identifiers {
            insert_identifier.execute(params![
                &document.document_id,
                &identifier.kind,
                &identifier.value,
                &identifier.normalized_value,
            ])?;
        }

        self.stats.document_count += 1;
        self.stats.identifier_count += document.identifiers.len();
        Ok(())
    }

    pub fn finish(self) -> Result<CorpusStats> {
        let stats = self.stats;
        let meta = self.meta;
        let conn = self.conn;

        let mut insert_meta = conn.prepare_cached("INSERT INTO meta (key, value) VALUES (?, ?)")?;
        for (key, value) in [
            ("schema_version", "1".to_string()),
            ("source", meta.source),
            ("refresh_id", meta.refresh_id),
            ("refreshed_at", meta.refreshed_at),
            ("input_path", meta.input_path),
            ("document_count", stats.document_count.to_string()),
            ("identifier_count", stats.identifier_count.to_string()),
        ] {
            insert_meta.execute(params![key, value])?;
        }
        drop(insert_meta);

        conn.execute_batch("COMMIT; VACUUM;")?;
        Ok(stats)
    }
}

pub fn prepare_document(document: NormalizedDocument) -> Result<PreparedDocument> {
    let payload = encode_document(&document)?;
    Ok(PreparedDocument {
        document_id: document.document_id,
        source_adapter: document.source.adapter,
        source_record_id: document.source.record_id,
        title: document.bibliographic.title,
        authors_display: document.bibliographic.authors_display,
        year: document.bibliographic.year,
        extension: document.format.extension,
        content_type: document.format.content_type,
        primary_source: document.source.primary_source,
        document_kind_hint: document.bibliographic.document_kind_hint,
        source_rank: document
            .ranking_hints
            .as_ref()
            .and_then(|hints| hints.source_rank),
        original_filename: document.format.original_filename,
        payload,
        identifiers: document
            .identifiers
            .into_iter()
            .map(|identifier| PreparedIdentifier {
                kind: identifier.kind,
                value: identifier.value,
                normalized_value: identifier.normalized_value,
            })
            .collect(),
    })
}

pub fn read_document(path: &Path, document_id: &str) -> Result<Option<NormalizedDocument>> {
    let conn = open_connection(path)?;
    let payload = conn
        .prepare_cached("SELECT payload FROM documents WHERE document_id = ?")?
        .query_row([document_id], |row| row.get::<_, Vec<u8>>(0))
        .optional()?;

    payload.map(|payload| decode_document(&payload)).transpose()
}

pub fn read_document_by_source_record_id(
    path: &Path,
    source_adapter: &str,
    source_record_id: &str,
) -> Result<Option<NormalizedDocument>> {
    let conn = open_connection(path)?;
    let payload = conn
        .prepare_cached(
            "
            SELECT payload FROM documents
            WHERE source_adapter = ? AND source_record_id = ?
            LIMIT 1
            ",
        )?
        .query_row(params![source_adapter, source_record_id], |row| {
            row.get::<_, Vec<u8>>(0)
        })
        .optional()?;

    payload.map(|payload| decode_document(&payload)).transpose()
}

pub fn read_documents_by_identifier(
    path: &Path,
    kinds: &[&str],
    value: &str,
) -> Result<Vec<NormalizedDocument>> {
    let conn = open_connection(path)?;
    let mut document_ids = Vec::new();

    for kind in kinds {
        let Some(normalized) = normalize_identifier_value(kind, value) else {
            continue;
        };

        let mut stmt = conn.prepare_cached(
            "
            SELECT document_id FROM identifiers
            WHERE kind = ? AND normalized_value = ?
            ORDER BY document_id
            ",
        )?;
        let rows = stmt.query_map(params![kind, normalized], |row| row.get::<_, String>(0))?;
        for row in rows {
            let document_id = row?;
            if !document_ids.contains(&document_id) {
                document_ids.push(document_id);
            }
        }
    }

    let mut documents = Vec::with_capacity(document_ids.len());
    for document_id in document_ids {
        if let Some(document) = read_document(path, &document_id)? {
            documents.push(document);
        }
    }

    Ok(documents)
}

pub fn stream_documents(
    path: &Path,
    mut visit: impl FnMut(NormalizedDocument) -> Result<()>,
) -> Result<usize> {
    let conn = open_connection(path)?;
    let mut stmt = conn.prepare_cached("SELECT payload FROM documents ORDER BY rowid")?;
    let mut rows = stmt.query([])?;
    let mut count = 0usize;

    while let Some(row) = rows.next()? {
        let payload: Vec<u8> = row.get(0)?;
        visit(decode_document(&payload)?)?;
        count += 1;
    }

    Ok(count)
}

pub fn read_stats(path: &Path) -> Result<CorpusStats> {
    let conn = open_connection(path)?;
    let document_count = conn.query_row("SELECT COUNT(*) FROM documents", [], |row| {
        row.get::<_, i64>(0)
    })?;
    let identifier_count = conn.query_row("SELECT COUNT(*) FROM identifiers", [], |row| {
        row.get::<_, i64>(0)
    })?;

    Ok(CorpusStats {
        document_count: document_count.max(0) as usize,
        identifier_count: identifier_count.max(0) as usize,
    })
}

pub fn read_meta(path: &Path) -> Result<CorpusMeta> {
    let conn = open_connection(path)?;
    Ok(CorpusMeta {
        source: read_meta_value(&conn, "source")?.unwrap_or_else(|| "unknown".to_string()),
        refresh_id: read_meta_value(&conn, "refresh_id")?.unwrap_or_else(|| "unknown".to_string()),
        refreshed_at: read_meta_value(&conn, "refreshed_at")?
            .unwrap_or_else(|| "unknown".to_string()),
        input_path: read_meta_value(&conn, "input_path")?.unwrap_or_else(|| "unknown".to_string()),
    })
}

fn read_meta_value(conn: &Connection, key: &str) -> Result<Option<String>> {
    conn.prepare_cached("SELECT value FROM meta WHERE key = ?")?
        .query_row([key], |row| row.get::<_, String>(0))
        .optional()
        .map_err(Into::into)
}

fn open_connection(path: &Path) -> Result<Connection> {
    Connection::open(path).with_context(|| format!("failed to open {}", path.display()))
}

fn encode_document(document: &NormalizedDocument) -> Result<Vec<u8>> {
    let mut cbor = Vec::new();
    ciborium::into_writer(document, &mut cbor).context("failed to encode corpus document")?;
    zstd::stream::encode_all(Cursor::new(cbor), PAYLOAD_COMPRESSION_LEVEL)
        .context("failed to compress corpus document")
}

fn decode_document(payload: &[u8]) -> Result<NormalizedDocument> {
    let decoded = zstd::stream::decode_all(Cursor::new(payload))
        .context("failed to decompress corpus document")?;
    ciborium::from_reader(Cursor::new(decoded)).context("failed to decode corpus document")
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::corpus::{
        BibliographicMetadata, FormatMetadata, NormalizedDocument, NormalizedIdentifier,
        RankingHints, SourceProvenance,
    };

    use super::{CorpusMeta, CorpusWriter, prepare_document, read_document, read_stats};

    fn temp_db_path() -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("arcana-store-test-{nonce}.sqlite"))
    }

    #[test]
    fn stores_and_reads_documents() {
        let path = temp_db_path();
        let document = NormalizedDocument {
            document_id: "aa:example-1".to_string(),
            source: SourceProvenance {
                adapter: "aa".to_string(),
                record_id: "example-1".to_string(),
                namespace: "aa".to_string(),
                primary_source: Some("aa".to_string()),
                record_kind_hint: None,
            },
            identifiers: vec![NormalizedIdentifier {
                kind: "md5".to_string(),
                value: "abcdef0123456789abcdef0123456789".to_string(),
                normalized_value: "abcdef0123456789abcdef0123456789".to_string(),
            }],
            bibliographic: BibliographicMetadata {
                title: Some("Example".to_string()),
                authors_display: Some("Ada".to_string()),
                authors: vec!["Ada".to_string()],
                publisher_or_venue: None,
                edition: None,
                subjects: vec![],
                description: None,
                year: Some(2024),
                language_codes: vec!["en".to_string()],
                document_kind_hint: Some("book".to_string()),
            },
            format: FormatMetadata {
                extension: Some("pdf".to_string()),
                content_type: Some("book".to_string()),
                filesize_bytes: None,
                original_filename: Some("example.pdf".to_string()),
                cover_url: None,
            },
            source_hints: None,
            ranking_hints: Some(RankingHints {
                source_rank: Some(9),
            }),
        };

        let mut writer = CorpusWriter::create(
            &path,
            CorpusMeta {
                source: "aa".to_string(),
                refresh_id: "test".to_string(),
                refreshed_at: "2026-03-21T00:00:00Z".to_string(),
                input_path: "/tmp/input".to_string(),
            },
        )
        .unwrap();
        writer
            .insert(&prepare_document(document.clone()).unwrap())
            .unwrap();
        let stats = writer.finish().unwrap();

        assert_eq!(stats.document_count, 1);
        assert_eq!(stats.identifier_count, 1);
        assert_eq!(read_stats(&path).unwrap(), stats);
        assert_eq!(
            read_document(&path, "aa:example-1").unwrap(),
            Some(document)
        );

        let _ = fs::remove_file(path);
    }
}
