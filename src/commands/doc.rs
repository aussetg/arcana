use std::path::PathBuf;

use anyhow::Result;
use clap::Args;

#[derive(Debug, Clone, Args)]
pub struct DocArgs {
    #[arg(value_name = "DOCUMENT_ID")]
    pub document_id: String,

    #[arg(long, help = "Emit machine-readable JSON output")]
    pub json: bool,

    #[arg(long, value_name = "GENERATION", help = "Corpus generation id or path")]
    pub corpus_generation: Option<String>,

    #[arg(long, help = "Resolve from the active generation for CORPUS")]
    pub corpus: Option<String>,

    #[arg(
        long,
        value_name = "PATH",
        help = "Arcana workspace root (defaults to ~/.config/arcana/workspace)"
    )]
    pub workspace: Option<PathBuf>,
}

pub fn run(args: DocArgs) -> Result<()> {
    let json = args.json;
    crate::output::error::run_json("doc", json, || {
        crate::commands::inspect::run_doc(
            crate::commands::inspect::InspectDocArgs {
                document_id: args.document_id,
                corpus_generation: args.corpus_generation,
                corpus: args.corpus,
                workspace: args.workspace,
            },
            json,
        )
    })
}
