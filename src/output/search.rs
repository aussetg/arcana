use crate::corpus::NormalizedDocument;
use crate::model::SearchResult;
use crate::output::report::{REPORT_VERSION, print_json as print_report_json};
use crate::query::SearchFilters;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct SearchReport {
    pub report_version: u32,
    pub kind: &'static str,
    pub request: SearchRequest,
    pub result_count: usize,
    pub results: Vec<SearchResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inspected_corpus_generation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub documents: Option<Vec<NormalizedDocument>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchRequest {
    pub mode: SearchQueryMode,
    pub value: String,
    pub filters: SearchReportFilters,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchQueryMode {
    Keyword,
    Isbn,
    Doi,
    Md5,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchReportFilters {
    pub language: Option<String>,
    pub extension: Option<String>,
    pub year: Option<i32>,
    pub limit: usize,
}

impl SearchReport {
    pub fn new(
        mode: SearchQueryMode,
        query: impl Into<String>,
        filters: &SearchFilters,
        results: Vec<SearchResult>,
    ) -> Self {
        Self {
            report_version: REPORT_VERSION,
            kind: "search_report",
            request: SearchRequest {
                mode,
                value: query.into(),
                filters: SearchReportFilters {
                    language: filters.language.clone(),
                    extension: filters.extension.clone(),
                    year: filters.year,
                    limit: filters.limit,
                },
            },
            result_count: results.len(),
            results,
            inspected_corpus_generation_id: None,
            documents: None,
        }
    }

    pub fn with_documents(
        mut self,
        corpus_generation_id: impl Into<String>,
        documents: Vec<NormalizedDocument>,
    ) -> Self {
        self.inspected_corpus_generation_id = Some(corpus_generation_id.into());
        self.documents = Some(documents);
        self
    }
}

pub fn print_text(report: &SearchReport) {
    if report.results.is_empty() {
        println!("no results");
        return;
    }

    for (index, result) in report.results.iter().enumerate() {
        print_result(index + 1, result);
    }
}

pub fn print_json(report: &SearchReport) -> anyhow::Result<()> {
    print_report_json(report)
}

fn print_result(index: usize, result: &SearchResult) {
    println!(
        "{index}. {}",
        result.title.as_deref().unwrap_or("(untitled)")
    );

    let mut meta = Vec::new();
    if let Some(author) = &result.author {
        meta.push(author.clone());
    }
    if let Some(year) = result.year {
        meta.push(year.to_string());
    }
    if let Some(language) = &result.language {
        meta.push(language.clone());
    }
    if let Some(extension) = &result.extension {
        meta.push(extension.clone());
    }
    if !meta.is_empty() {
        println!("   {}", meta.join(" · "));
    }

    println!("   aa_id: {}", result.aa_id);
    println!("   document_id: {}", result.document_id);

    if let Some(source) = &result.primary_source {
        println!("   source: {source}");
    }

    if let Some(rank) = result.score_base_rank {
        println!("   base-rank: {rank}");
    }

    if let Some(score) = result.bm25_score {
        println!("   bm25: {score:.6}");
    }

    if let Some(path) = &result.local_path {
        println!("   local: {path}");
    }

    println!();
}
