use std::path::{Path, PathBuf};

use anyhow::Result;

pub fn default_workspace_path() -> Result<PathBuf> {
    Ok(crate::config::resolve()?.workspace_path())
}

pub fn corpus_generations_dir(workspace: &Path, corpus: &str) -> PathBuf {
    workspace.join("corpora").join(corpus).join("generations")
}

pub fn corpus_current_path(workspace: &Path, corpus: &str) -> PathBuf {
    workspace.join("corpora").join(corpus).join("current")
}

pub fn index_generations_dir(workspace: &Path, corpus: &str, engine: &str, kind: &str) -> PathBuf {
    workspace
        .join("indexes")
        .join(corpus)
        .join(engine)
        .join(kind)
        .join("generations")
}

pub fn index_current_path(workspace: &Path, corpus: &str, engine: &str, kind: &str) -> PathBuf {
    workspace
        .join("indexes")
        .join(corpus)
        .join(engine)
        .join(kind)
        .join("current")
}
