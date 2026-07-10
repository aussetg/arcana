use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::model::{ExactCode, ExtractedRecord, FlatRecord};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedDocument {
    pub document_id: String,
    pub source: SourceProvenance,
    pub identifiers: Vec<NormalizedIdentifier>,
    pub bibliographic: BibliographicMetadata,
    pub format: FormatMetadata,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_hints: Option<SourceHints>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ranking_hints: Option<RankingHints>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceProvenance {
    pub adapter: String,
    pub record_id: String,
    pub namespace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record_kind_hint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedIdentifier {
    pub kind: String,
    pub value: String,
    pub normalized_value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BibliographicMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authors_display: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publisher_or_venue: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subjects: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub year: Option<i32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub language_codes: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub document_kind_hint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormatMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extension: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filesize_bytes: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub original_filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cover_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceHints {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_source_download: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_torrent_paths: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankingHints {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_rank: Option<i64>,
}

impl NormalizedDocument {
    pub fn from_aa_record(extracted: ExtractedRecord) -> Self {
        let ExtractedRecord { record, codes } = extracted;
        let document_id = format!("aa:{}", record.aa_id);

        Self {
            document_id,
            source: SourceProvenance {
                adapter: "aa".to_string(),
                record_id: record.aa_id.clone(),
                namespace: "aa".to_string(),
                primary_source: record.primary_source.clone(),
                record_kind_hint: None,
            },
            identifiers: normalize_identifiers(&record, &codes),
            bibliographic: BibliographicMetadata {
                title: record.title.clone(),
                authors_display: record.author.clone(),
                authors: author_list(record.author.as_deref()),
                publisher_or_venue: record.publisher.clone(),
                edition: record.edition_varia.clone(),
                subjects: split_semicolon_list(record.subjects.as_deref()),
                description: record.description.clone(),
                year: record.year,
                language_codes: language_codes(&record.languages),
                document_kind_hint: infer_document_kind(record.content_type.as_deref()),
            },
            format: FormatMetadata {
                extension: record.extension.clone(),
                content_type: record.content_type.clone(),
                filesize_bytes: record.filesize,
                original_filename: record.original_filename.clone(),
                cover_url: record.cover_url.clone(),
            },
            source_hints: source_hints(&record),
            ranking_hints: ranking_hints(&record),
        }
    }
}

fn normalize_identifiers(record: &FlatRecord, codes: &[ExactCode]) -> Vec<NormalizedIdentifier> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for (kind, value) in [
        ("md5", record.md5.as_deref()),
        ("isbn13", record.isbn13.as_deref()),
        ("doi", record.doi.as_deref()),
    ] {
        if let Some(identifier) = normalize_identifier(kind, value) {
            if seen.insert((identifier.kind.clone(), identifier.normalized_value.clone())) {
                out.push(identifier);
            }
        }
    }

    for code in codes {
        if let Some(identifier) = normalize_identifier(&code.kind, Some(&code.value)) {
            if seen.insert((identifier.kind.clone(), identifier.normalized_value.clone())) {
                out.push(identifier);
            }
        }
    }

    out
}

fn normalize_identifier(kind: &str, value: Option<&str>) -> Option<NormalizedIdentifier> {
    let value = value?.trim();
    if value.is_empty() {
        return None;
    }

    let normalized_value = normalize_identifier_value(kind, value)?;

    Some(NormalizedIdentifier {
        kind: kind.to_string(),
        value: normalized_value.clone(),
        normalized_value,
    })
}

pub fn normalize_identifier_value(kind: &str, value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }

    match kind {
        "doi" => normalize_doi(value),
        "isbn10" => normalize_isbn10(value),
        "isbn13" => normalize_isbn13(value),
        "md5" => normalize_md5(value),
        "ol" => Some(value.to_ascii_uppercase()),
        "oclc" | "zlib" => Some(value.to_string()),
        _ => Some(value.to_string()),
    }
}

fn normalize_doi(value: &str) -> Option<String> {
    let mut normalized = value.trim().to_ascii_lowercase();

    for prefix in [
        "doi:",
        "https://doi.org/",
        "http://doi.org/",
        "https://dx.doi.org/",
        "http://dx.doi.org/",
    ] {
        if let Some(rest) = normalized.strip_prefix(prefix) {
            normalized = rest.trim().to_string();
            break;
        }
    }

    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

fn normalize_isbn10(value: &str) -> Option<String> {
    let normalized = strip_isbn_formatting(value).to_ascii_uppercase();
    if normalized.len() == 10
        && normalized.chars().take(9).all(|ch| ch.is_ascii_digit())
        && normalized
            .chars()
            .last()
            .is_some_and(|ch| ch.is_ascii_digit() || ch == 'X')
    {
        Some(normalized)
    } else {
        None
    }
}

fn normalize_isbn13(value: &str) -> Option<String> {
    let normalized = strip_isbn_formatting(value);
    if normalized.len() == 13 && normalized.chars().all(|ch| ch.is_ascii_digit()) {
        Some(normalized)
    } else {
        None
    }
}

fn normalize_md5(value: &str) -> Option<String> {
    let normalized = value.trim().to_ascii_lowercase();
    if normalized.len() == 32 && normalized.chars().all(|ch| ch.is_ascii_hexdigit()) {
        Some(normalized)
    } else {
        None
    }
}

fn strip_isbn_formatting(value: &str) -> String {
    value
        .trim()
        .chars()
        .filter(|ch| *ch != '-' && !ch.is_ascii_whitespace())
        .collect()
}

fn author_list(author: Option<&str>) -> Vec<String> {
    author
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| vec![value.to_string()])
        .unwrap_or_default()
}

fn split_semicolon_list(value: Option<&str>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();

    let Some(value) = value else {
        return out;
    };

    for part in value.split(';') {
        let normalized = part.trim();
        if normalized.is_empty() {
            continue;
        }

        let dedupe_key = normalized.to_ascii_lowercase();
        if seen.insert(dedupe_key) {
            out.push(normalized.to_string());
        }
    }

    out
}

fn language_codes(values: &[String]) -> Vec<String> {
    let mut seen = HashSet::with_capacity(values.len());
    let mut codes = Vec::with_capacity(values.len());

    for value in values {
        let code = value.trim().to_ascii_lowercase();
        if !code.is_empty() && seen.insert(code.clone()) {
            codes.push(code);
        }
    }

    codes
}

fn infer_document_kind(content_type: Option<&str>) -> Option<String> {
    let content_type = content_type?.trim().to_ascii_lowercase();

    if content_type.contains("article") || content_type.contains("journal") {
        return Some("paper".to_string());
    }

    if content_type.contains("book") {
        return Some("book".to_string());
    }

    None
}

fn source_hints(record: &FlatRecord) -> Option<SourceHints> {
    let has_source_download = record.has_aa_downloads.map(|value| value != 0);
    let has_torrent_paths = record.has_torrent_paths.map(|value| value != 0);

    if has_source_download.is_none() && has_torrent_paths.is_none() {
        None
    } else {
        Some(SourceHints {
            has_source_download,
            has_torrent_paths,
        })
    }
}

fn ranking_hints(record: &FlatRecord) -> Option<RankingHints> {
    record.score_base_rank.map(|source_rank| RankingHints {
        source_rank: Some(source_rank),
    })
}

#[cfg(test)]
mod tests {
    use crate::model::{ExactCode, ExtractedRecord, FlatRecord};

    use super::NormalizedDocument;

    #[test]
    fn normalizes_aa_record_into_document_shape() {
        let document = NormalizedDocument::from_aa_record(ExtractedRecord {
            record: FlatRecord {
                aa_id: "123".into(),
                md5: Some("ABCDEF0123456789ABCDEF0123456789".into()),
                isbn13: Some("978-0-13-110362-7".into()),
                doi: Some("https://doi.org/10.1000/XYZ".into()),
                title: Some("The Practice of Search".into()),
                author: Some("A. Author".into()),
                publisher: Some("Example Press".into()),
                edition_varia: Some("2nd ed.".into()),
                subjects: Some(
                    "Information retrieval ; Search systems ; Information Retrieval".into(),
                ),
                description: Some("A useful book".into()),
                year: Some(2024),
                languages: vec!["EN".into(), "fr".into(), "en".into()],
                extension: Some("pdf".into()),
                content_type: Some("book_nonfiction".into()),
                filesize: Some(1234),
                added_date: None,
                primary_source: Some("libgen".into()),
                score_base_rank: Some(77),
                cover_url: Some("https://example.test/cover.jpg".into()),
                original_filename: Some("search.pdf".into()),
                has_aa_downloads: Some(1),
                has_torrent_paths: Some(0),
            },
            codes: vec![ExactCode {
                kind: "isbn10".into(),
                value: "0-201-03801-3".into(),
            }],
        });

        assert_eq!(document.document_id, "aa:123");
        assert_eq!(document.source.adapter, "aa");
        assert_eq!(document.identifiers.len(), 4);
        assert_eq!(
            document.identifiers[0].normalized_value,
            "abcdef0123456789abcdef0123456789"
        );
        assert_eq!(document.bibliographic.authors, vec!["A. Author"]);
        assert_eq!(
            document.bibliographic.subjects,
            vec!["Information retrieval", "Search systems"]
        );
        assert_eq!(document.bibliographic.language_codes, vec!["en", "fr"]);
        assert_eq!(
            document.bibliographic.document_kind_hint.as_deref(),
            Some("book")
        );
        assert_eq!(
            document
                .source_hints
                .as_ref()
                .and_then(|value| value.has_source_download),
            Some(true)
        );
        assert_eq!(
            document
                .ranking_hints
                .as_ref()
                .and_then(|value| value.source_rank),
            Some(77)
        );
    }
}
