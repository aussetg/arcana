use std::collections::HashSet;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::{
    model::{ExactCode, ExtractedRecord, FlatRecord},
    normalize, subjects,
};

const EXACT_CODE_KINDS: &[&str] = &["md5", "isbn10", "isbn13", "doi", "oclc", "ol", "zlib"];

#[derive(Debug, Deserialize)]
struct SourceDocument {
    _source: SourceRecord,
}

#[derive(Debug, Deserialize)]
struct SourceRecord {
    id: Option<RawValue>,
    search_only_fields: Option<SearchOnlyFields>,
    file_unified_data: Option<FileUnifiedData>,
}

#[derive(Debug, Default, Deserialize)]
struct SearchOnlyFields {
    search_title: Option<RawValue>,
    search_author: Option<RawValue>,
    search_publisher: Option<RawValue>,
    search_edition_varia: Option<RawValue>,
    search_description_comments: Option<RawValue>,
    search_year: Option<RawValue>,
    search_most_likely_language_code: Option<RawValue>,
    search_extension: Option<RawValue>,
    search_content_type: Option<RawValue>,
    search_filesize: Option<RawValue>,
    search_added_date: Option<RawValue>,
    search_record_primary_source: Option<RawValue>,
    search_score_base_rank: Option<RawValue>,
    search_original_filename: Option<RawValue>,
}

#[derive(Debug, Default, Deserialize)]
struct FileUnifiedData {
    identifiers_unified: Option<IdentifiersUnified>,
    title_best: Option<RawValue>,
    author_best: Option<RawValue>,
    publisher_best: Option<RawValue>,
    edition_varia_best: Option<RawValue>,
    classifications_unified: Option<ClassificationsUnified>,
    stripped_description_best: Option<RawValue>,
    stripped_description_additional: Option<RawValue>,
    most_likely_language_codes: Option<RawValue>,
    extension_best: Option<RawValue>,
    content_type_best: Option<RawValue>,
    filesize_best: Option<RawValue>,
    added_date_best: Option<RawValue>,
    cover_url_best: Option<RawValue>,
    original_filename_best: Option<RawValue>,
    has_aa_downloads: Option<RawValue>,
    has_torrent_paths: Option<RawValue>,
}

#[derive(Debug, Default, Deserialize)]
struct IdentifiersUnified {
    md5: Option<RawValue>,
    isbn10: Option<RawValue>,
    isbn13: Option<RawValue>,
    doi: Option<RawValue>,
    oclc: Option<RawValue>,
    ol: Option<RawValue>,
    zlib: Option<RawValue>,
}

impl IdentifiersUnified {
    fn get(&self, kind: &str) -> Option<&RawValue> {
        match kind {
            "md5" => self.md5.as_ref(),
            "isbn10" => self.isbn10.as_ref(),
            "isbn13" => self.isbn13.as_ref(),
            "doi" => self.doi.as_ref(),
            "oclc" => self.oclc.as_ref(),
            "ol" => self.ol.as_ref(),
            "zlib" => self.zlib.as_ref(),
            _ => None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct ClassificationsUnified {
    openlib_subject: Option<RawValue>,
    zlib_category_name: Option<RawValue>,
    rgb_subject: Option<RawValue>,
    sciencereading_category: Option<RawValue>,
    edsebk_subject: Option<RawValue>,
    lgrsnf_topic: Option<RawValue>,
    nexusstc_tag: Option<RawValue>,
}

impl ClassificationsUnified {
    fn subject_values(&self) -> [Option<&RawValue>; 7] {
        [
            self.openlib_subject.as_ref(),
            self.zlib_category_name.as_ref(),
            self.rgb_subject.as_ref(),
            self.sciencereading_category.as_ref(),
            self.edsebk_subject.as_ref(),
            self.lgrsnf_topic.as_ref(),
            self.nexusstc_tag.as_ref(),
        ]
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum RawValue {
    String(String),
    Int(i64),
    UInt(u64),
    Float(f64),
    Bool(bool),
    Array(Vec<RawValue>),
}

impl normalize::ScalarValue for RawValue {
    fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            _ => None,
        }
    }

    fn as_u64(&self) -> Option<u64> {
        match self {
            Self::UInt(value) => Some(*value),
            _ => None,
        }
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(value) => Some(*value),
            _ => None,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    fn as_array(&self) -> Option<&[Self]> {
        match self {
            Self::Array(values) => Some(values),
            _ => None,
        }
    }
}

pub(super) fn parse_document_bytes(bytes: &mut [u8]) -> Result<ExtractedRecord> {
    let document: SourceDocument = simd_json::serde::from_slice(bytes)?;
    flatten_document(document)
}

fn flatten_document(document: SourceDocument) -> Result<ExtractedRecord> {
    let source = document._source;
    let search = source.search_only_fields.as_ref();
    let unified = source.file_unified_data.as_ref();
    let identifiers = unified.and_then(|data| data.identifiers_unified.as_ref());

    let aa_id =
        normalize::first_trimmed_string_of(source.id.as_ref()).context("missing _source.id")?;

    let record = FlatRecord {
        aa_id,
        md5: first_identifier(identifiers, "md5"),
        isbn13: first_identifier(identifiers, "isbn13"),
        doi: first_identifier(identifiers, "doi"),
        title: preferred_text(
            search.and_then(|value| value.search_title.as_ref()),
            unified.and_then(|value| value.title_best.as_ref()),
        ),
        author: preferred_text(
            search.and_then(|value| value.search_author.as_ref()),
            unified.and_then(|value| value.author_best.as_ref()),
        ),
        publisher: preferred_text(
            search.and_then(|value| value.search_publisher.as_ref()),
            unified.and_then(|value| value.publisher_best.as_ref()),
        ),
        edition_varia: preferred_text(
            search.and_then(|value| value.search_edition_varia.as_ref()),
            unified.and_then(|value| value.edition_varia_best.as_ref()),
        ),
        subjects: synthesize_subjects(
            unified.and_then(|value| value.classifications_unified.as_ref()),
        ),
        description: first_description(search, unified),
        year: normalize::parse_year_of(search.and_then(|value| value.search_year.as_ref())),
        languages: preferred_texts(
            search.and_then(|value| value.search_most_likely_language_code.as_ref()),
            unified.and_then(|value| value.most_likely_language_codes.as_ref()),
        ),
        extension: preferred_text(
            search.and_then(|value| value.search_extension.as_ref()),
            unified.and_then(|value| value.extension_best.as_ref()),
        ),
        content_type: preferred_text(
            search.and_then(|value| value.search_content_type.as_ref()),
            unified.and_then(|value| value.content_type_best.as_ref()),
        ),
        filesize: first_filesize(search, unified),
        added_date: preferred_text(
            search.and_then(|value| value.search_added_date.as_ref()),
            unified.and_then(|value| value.added_date_best.as_ref()),
        ),
        primary_source: normalize::first_clean_text_of(
            search.and_then(|value| value.search_record_primary_source.as_ref()),
        ),
        score_base_rank: normalize::parse_i64_of(
            search.and_then(|value| value.search_score_base_rank.as_ref()),
        ),
        cover_url: normalize::first_clean_text_of(
            unified.and_then(|value| value.cover_url_best.as_ref()),
        ),
        original_filename: preferred_text(
            search.and_then(|value| value.search_original_filename.as_ref()),
            unified.and_then(|value| value.original_filename_best.as_ref()),
        ),
        has_aa_downloads: normalize::parse_bool_flag_of(
            unified.and_then(|value| value.has_aa_downloads.as_ref()),
        ),
        has_torrent_paths: normalize::parse_bool_flag_of(
            unified.and_then(|value| value.has_torrent_paths.as_ref()),
        ),
    };

    Ok(ExtractedRecord {
        record,
        codes: extract_codes(identifiers),
    })
}

fn first_description(
    search: Option<&SearchOnlyFields>,
    unified: Option<&FileUnifiedData>,
) -> Option<String> {
    [
        normalize::first_clean_text_of(
            unified.and_then(|value| value.stripped_description_best.as_ref()),
        ),
        normalize::join_parts(
            normalize::cleaned_texts_of(
                unified.and_then(|value| value.stripped_description_additional.as_ref()),
            ),
            "\n\n",
        ),
        normalize::first_clean_text_of(
            search.and_then(|value| value.search_description_comments.as_ref()),
        ),
    ]
    .into_iter()
    .flatten()
    .next()
}

fn first_filesize(
    search: Option<&SearchOnlyFields>,
    unified: Option<&FileUnifiedData>,
) -> Option<i64> {
    normalize::parse_i64_of(search.and_then(|value| value.search_filesize.as_ref()))
        .or_else(|| normalize::parse_i64_of(unified.and_then(|value| value.filesize_best.as_ref())))
}

fn preferred_text(search: Option<&RawValue>, unified: Option<&RawValue>) -> Option<String> {
    [
        normalize::first_clean_text_of(search),
        normalize::first_clean_text_of(unified),
    ]
    .into_iter()
    .flatten()
    .next()
}

fn preferred_texts(search: Option<&RawValue>, unified: Option<&RawValue>) -> Vec<String> {
    let search = normalize::cleaned_texts_of(search);
    if search.is_empty() {
        normalize::cleaned_texts_of(unified)
    } else {
        search
    }
}

fn first_identifier(identifiers: Option<&IdentifiersUnified>, kind: &str) -> Option<String> {
    normalize::first_trimmed_string_of(identifiers?.get(kind))
}

fn extract_codes(identifiers: Option<&IdentifiersUnified>) -> Vec<ExactCode> {
    let Some(identifiers) = identifiers else {
        return Vec::new();
    };

    let mut codes = Vec::new();

    for kind in EXACT_CODE_KINDS {
        let Some(value) = identifiers.get(kind) else {
            continue;
        };

        let mut seen = HashSet::new();

        for value in normalize::trimmed_strings_of(Some(value)) {
            if seen.insert(value.clone()) {
                codes.push(ExactCode {
                    kind: (*kind).to_string(),
                    value,
                });
            }
        }
    }

    codes
}

fn synthesize_subjects(classifications: Option<&ClassificationsUnified>) -> Option<String> {
    subjects::collect(classifications?.subject_values())
}
