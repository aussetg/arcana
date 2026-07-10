use anyhow::{Result, bail};
use clap::Args;

use crate::corpus::NormalizedDocument;
use crate::output::report::{REPORT_VERSION, print_json};

const SOURCE: &str = "aa";

#[derive(Debug, Clone, Args)]
pub struct DocArgs {
    #[arg(value_name = "DOCUMENT_ID")]
    pub document_id: String,

    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,
}

pub fn run(args: DocArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("doc", json, || run_inner(args, json))
}

fn run_inner(args: DocArgs, json: bool) -> Result<()> {
    let document_id = args.document_id.trim();
    if document_id.is_empty() {
        bail!("document id must not be empty");
    }

    let config = crate::config::resolve()?;
    let publication_lock =
        crate::workspace::acquire_source_publication_read_lock(&config.state_path(), SOURCE)?;
    let corpus_path = crate::workspace::source_live_corpus_dir(&config.corpus_store_path(), SOURCE);
    let document = crate::store::read_document(&corpus_path, document_id)?
        .ok_or_else(|| anyhow::anyhow!("document not found: {document_id}"))?;
    drop(publication_lock);

    if json {
        print_json(&DocReport {
            report_version: REPORT_VERSION,
            kind: "doc_report",
            source: SOURCE.to_string(),
            document,
        })
    } else {
        print_text(&document);
        Ok(())
    }
}

fn print_text(document: &NormalizedDocument) {
    println!("source: {SOURCE}");
    println!("document_id: {}", document.document_id);
    println!("source.adapter: {}", document.source.adapter);
    println!("source.record_id: {}", document.source.record_id);

    if let Some(title) = &document.bibliographic.title {
        println!("title: {title}");
    }
    if let Some(authors_display) = &document.bibliographic.authors_display {
        println!("authors: {authors_display}");
    }
    if let Some(year) = document.bibliographic.year {
        println!("year: {year}");
    }
    if !document.bibliographic.language_codes.is_empty() {
        println!(
            "language_codes: {}",
            document.bibliographic.language_codes.join(", ")
        );
    }
    if !document.identifiers.is_empty() {
        println!("identifiers:");
        for identifier in &document.identifiers {
            println!(
                "  - {}={} (normalized={})",
                identifier.kind, identifier.value, identifier.normalized_value
            );
        }
    }
    if !document.bibliographic.subjects.is_empty() {
        println!("subjects: {}", document.bibliographic.subjects.join(" ; "));
    }
}

#[derive(serde::Serialize)]
struct DocReport {
    report_version: u32,
    kind: &'static str,
    source: String,
    document: NormalizedDocument,
}
