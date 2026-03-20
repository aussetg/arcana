use anyhow::{Context, Result, bail};
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SearchFilters {
    pub language: Option<String>,
    pub extension: Option<String>,
    pub year: Option<i32>,
    pub limit: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchQueryMode {
    Keyword,
    Isbn,
    Doi,
    Md5,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchSelection {
    Keyword(String),
    Exact {
        mode: SearchQueryMode,
        kinds: &'static [&'static str],
        value: String,
    },
}

impl SearchSelection {
    pub fn mode(&self) -> SearchQueryMode {
        match self {
            Self::Keyword(_) => SearchQueryMode::Keyword,
            Self::Exact { mode, .. } => *mode,
        }
    }
}

pub fn resolve_search_selection(
    query: Option<String>,
    isbn: Option<String>,
    doi: Option<String>,
    md5: Option<String>,
) -> Result<SearchSelection> {
    let explicit_count =
        usize::from(isbn.is_some()) + usize::from(doi.is_some()) + usize::from(md5.is_some());

    if explicit_count > 1 {
        bail!("use only one of QUERY, --isbn, --doi, or --md5 at a time");
    }
    if explicit_count > 0 && query.is_some() {
        bail!("use only one of QUERY, --isbn, --doi, or --md5 at a time");
    }

    if let Some(value) = isbn {
        return exact_search_selection(
            SearchQueryMode::Isbn,
            &["isbn10", "isbn13"],
            value,
            "--isbn",
        );
    }
    if let Some(value) = doi {
        return exact_search_selection(SearchQueryMode::Doi, &["doi"], value, "--doi");
    }
    if let Some(value) = md5 {
        return exact_search_selection(SearchQueryMode::Md5, &["md5"], value, "--md5");
    }

    let query = query.context("provide a keyword query or one exact lookup flag")?;
    parse_search_query(&query)
}

pub fn parse_search_query(query: &str) -> Result<SearchSelection> {
    let query = query.trim();
    if query.is_empty() {
        bail!("QUERY must not be empty");
    }

    if let Some(selection) = parse_prefixed_search_query(query)? {
        return Ok(selection);
    }

    Ok(SearchSelection::Keyword(query.to_string()))
}

pub fn parse_prefixed_search_query(query: &str) -> Result<Option<SearchSelection>> {
    let Some((kind, value)) = query.split_once(':') else {
        return Ok(None);
    };

    let value = value.trim().to_string();
    let selection = match kind.to_ascii_lowercase().as_str() {
        "isbn" => Some(exact_search_selection(
            SearchQueryMode::Isbn,
            &["isbn10", "isbn13"],
            value,
            "isbn:",
        )?),
        "doi" => Some(exact_search_selection(
            SearchQueryMode::Doi,
            &["doi"],
            value,
            "doi:",
        )?),
        "md5" => Some(exact_search_selection(
            SearchQueryMode::Md5,
            &["md5"],
            value,
            "md5:",
        )?),
        _ => None,
    };

    Ok(selection)
}

fn exact_search_selection(
    mode: SearchQueryMode,
    kinds: &'static [&'static str],
    value: String,
    label: &str,
) -> Result<SearchSelection> {
    let value = value.trim();
    if value.is_empty() {
        bail!("{label} must not be empty");
    }

    Ok(SearchSelection::Exact {
        mode,
        kinds,
        value: value.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::{
        SearchQueryMode, SearchSelection, parse_prefixed_search_query, parse_search_query,
        resolve_search_selection,
    };

    #[test]
    fn parses_keyword_queries() {
        assert_eq!(
            parse_search_query("rust systems programming").unwrap(),
            SearchSelection::Keyword("rust systems programming".to_string())
        );
    }

    #[test]
    fn parses_prefixed_exact_queries() {
        assert_eq!(
            parse_prefixed_search_query("isbn:9780131103627").unwrap(),
            Some(SearchSelection::Exact {
                mode: SearchQueryMode::Isbn,
                kinds: &["isbn10", "isbn13"],
                value: "9780131103627".to_string(),
            })
        );
    }

    #[test]
    fn resolves_exact_flag_selection() {
        assert_eq!(
            resolve_search_selection(None, None, Some("10.1000/example".to_string()), None)
                .unwrap(),
            SearchSelection::Exact {
                mode: SearchQueryMode::Doi,
                kinds: &["doi"],
                value: "10.1000/example".to_string(),
            }
        );
    }

    #[test]
    fn rejects_empty_prefixed_values() {
        let error = parse_search_query("md5:   ").unwrap_err().to_string();
        assert_eq!(error, "md5: must not be empty");
    }
}
