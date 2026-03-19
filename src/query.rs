use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SearchFilters {
    pub language: Option<String>,
    pub extension: Option<String>,
    pub year: Option<i32>,
    pub limit: usize,
}
