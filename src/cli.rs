use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "arcana",
    version,
    about = "Personal local-first retrieval for books and papers"
)]
pub struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Config(crate::commands::config::ConfigArgs),
    Corpus(crate::commands::corpus::CorpusArgs),
    Doc(crate::commands::doc::DocArgs),
    Ingest(crate::commands::ingest::IngestArgs),
    Index(crate::commands::index::IndexArgs),
    Inspect(crate::commands::inspect::InspectArgs),
    Search(crate::commands::search::SearchArgs),
    Source(crate::commands::source::SourceArgs),
    Status(crate::commands::status::StatusArgs),
}

pub fn run() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Command::Config(args) => crate::commands::config::run(args),
        Command::Corpus(args) => crate::commands::corpus::run(args),
        Command::Doc(args) => crate::commands::doc::run(args),
        Command::Ingest(args) => crate::commands::ingest::run(args),
        Command::Index(args) => crate::commands::index::run(args),
        Command::Inspect(args) => crate::commands::inspect::run(args),
        Command::Search(args) => crate::commands::search::run(args),
        Command::Source(args) => crate::commands::source::run(args),
        Command::Status(args) => crate::commands::status::run(args),
    }
}
