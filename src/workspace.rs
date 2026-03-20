use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedCorpusGeneration {
    pub corpus: String,
    pub generation_id: String,
    pub path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedIndexGeneration {
    pub corpus: String,
    pub engine: String,
    pub kind: String,
    pub generation_id: String,
    pub path: PathBuf,
}

pub fn default_workspace_path() -> Result<PathBuf> {
    Ok(crate::config::resolve()?.workspace_path())
}

pub fn corpus_generations_dir(workspace: &Path, corpus: &str) -> PathBuf {
    corpus_dir(workspace, corpus).join("generations")
}

pub fn corpus_current_path(workspace: &Path, corpus: &str) -> PathBuf {
    corpus_dir(workspace, corpus).join("current")
}

pub fn current_corpus_path(workspace: &Path) -> PathBuf {
    workspace.join("current-corpus")
}

pub fn index_generations_dir(workspace: &Path, corpus: &str, engine: &str, kind: &str) -> PathBuf {
    index_dir(workspace, corpus, engine, kind).join("generations")
}

pub fn index_current_path(workspace: &Path, corpus: &str, engine: &str, kind: &str) -> PathBuf {
    index_dir(workspace, corpus, engine, kind).join("current")
}

pub fn current_index_path(workspace: &Path) -> PathBuf {
    workspace.join("current-index")
}

pub fn set_current_corpus(workspace: &Path, corpus: &str, generation_dir: &Path) -> Result<()> {
    replace_symlink(generation_dir, &corpus_current_path(workspace, corpus))?;
    replace_symlink(generation_dir, &current_corpus_path(workspace))
}

pub fn set_current_index(
    workspace: &Path,
    corpus: &str,
    engine: &str,
    kind: &str,
    generation_dir: &Path,
) -> Result<()> {
    replace_symlink(
        generation_dir,
        &index_current_path(workspace, corpus, engine, kind),
    )?;
    replace_symlink(generation_dir, &current_index_path(workspace))
}

pub fn resolve_family_current_corpus_dir(workspace: &Path, corpus: &str) -> Result<PathBuf> {
    let current_path = corpus_current_path(workspace, corpus);
    fs::read_link(&current_path).with_context(|| {
        format!(
            "failed to resolve active corpus generation at {}; run `arcana corpus use ...` first",
            current_path.display()
        )
    })
}

pub fn resolve_family_current_index_dir(
    workspace: &Path,
    corpus: &str,
    engine: &str,
    kind: &str,
) -> Result<PathBuf> {
    let current_path = index_current_path(workspace, corpus, engine, kind);
    fs::read_link(&current_path).with_context(|| {
        format!(
            "failed to resolve active index generation at {}; run `arcana index use ...` first",
            current_path.display()
        )
    })
}

pub fn resolve_workspace_current_corpus_dir(workspace: &Path) -> Result<PathBuf> {
    let current_path = current_corpus_path(workspace);
    fs::read_link(&current_path).with_context(|| {
        format!(
            "failed to resolve workspace current corpus at {}; run `arcana corpus use ...` first",
            current_path.display()
        )
    })
}

pub fn resolve_workspace_current_index_dir(workspace: &Path) -> Result<PathBuf> {
    let current_path = current_index_path(workspace);
    fs::read_link(&current_path).with_context(|| {
        format!(
            "failed to resolve workspace current index at {}; run `arcana index use ...` first",
            current_path.display()
        )
    })
}

pub fn try_resolve_workspace_current_corpus_dir(workspace: &Path) -> Option<PathBuf> {
    fs::read_link(current_corpus_path(workspace)).ok()
}

pub fn try_resolve_workspace_current_index_dir(workspace: &Path) -> Option<PathBuf> {
    fs::read_link(current_index_path(workspace)).ok()
}

pub fn resolve_corpus_generation(workspace: &Path, generation: &str) -> Result<PathBuf> {
    resolve_generation(workspace, generation, "corpus")
}

pub fn resolve_index_generation(workspace: &Path, generation: &str) -> Result<PathBuf> {
    resolve_generation(workspace, generation, "index")
}

pub fn locate_corpus_generation_dir(
    workspace: &Path,
    generation_dir: &Path,
) -> Option<LocatedCorpusGeneration> {
    let generation_dir = normalize_generation_path(workspace, generation_dir);
    let mut components = generation_dir.strip_prefix(workspace).ok()?.components();

    match (
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        components.next(),
    ) {
        ("corpora", corpus, "generations", generation_id, None) => Some(LocatedCorpusGeneration {
            corpus: corpus.to_string(),
            generation_id: generation_id.to_string(),
            path: generation_dir,
        }),
        _ => None,
    }
}

pub fn locate_index_generation_dir(
    workspace: &Path,
    generation_dir: &Path,
) -> Option<LocatedIndexGeneration> {
    let generation_dir = normalize_generation_path(workspace, generation_dir);
    let mut components = generation_dir.strip_prefix(workspace).ok()?.components();

    match (
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        component_text(components.next()?)?,
        components.next(),
    ) {
        ("indexes", corpus, engine, kind, "generations", generation_id, None) => {
            Some(LocatedIndexGeneration {
                corpus: corpus.to_string(),
                engine: engine.to_string(),
                kind: kind.to_string(),
                generation_id: generation_id.to_string(),
                path: generation_dir,
            })
        }
        _ => None,
    }
}

pub fn replace_symlink(target: &Path, link_path: &Path) -> Result<()> {
    if let Some(parent) = link_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    match fs::symlink_metadata(link_path) {
        Ok(metadata) => {
            if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() {
                fs::remove_dir_all(link_path)
                    .with_context(|| format!("failed to remove {}", link_path.display()))?;
            } else {
                fs::remove_file(link_path)
                    .with_context(|| format!("failed to remove {}", link_path.display()))?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to inspect {}", link_path.display()));
        }
    }

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link_path).with_context(|| {
            format!(
                "failed to create symlink {} -> {}",
                link_path.display(),
                target.display()
            )
        })?;
    }

    #[cfg(not(unix))]
    {
        bail!("workspace activation symlinks are only implemented on unix-like systems");
    }

    Ok(())
}

fn corpus_dir(workspace: &Path, corpus: &str) -> PathBuf {
    workspace.join("corpora").join(corpus)
}

fn index_dir(workspace: &Path, corpus: &str, engine: &str, kind: &str) -> PathBuf {
    workspace
        .join("indexes")
        .join(corpus)
        .join(engine)
        .join(kind)
}

fn resolve_generation(workspace: &Path, generation: &str, label: &str) -> Result<PathBuf> {
    let candidate = Path::new(generation);
    if candidate.is_absolute() || candidate.components().count() > 1 {
        return validate_generation_dir(candidate, label);
    }

    let matches = match label {
        "corpus" => find_corpus_generation_matches(workspace, generation)?,
        "index" => find_index_generation_matches(workspace, generation)?,
        _ => bail!("unsupported generation label: {label}"),
    };

    unique_generation_match(matches, label, generation)
}

fn find_corpus_generation_matches(workspace: &Path, generation: &str) -> Result<Vec<PathBuf>> {
    let corpora_dir = workspace.join("corpora");
    if !corpora_dir.exists() {
        return Ok(Vec::new());
    }

    let mut matches = Vec::new();
    for corpus_dir in visible_dirs(&corpora_dir)? {
        let candidate = corpus_dir.join("generations").join(generation);
        if candidate.is_dir() {
            matches.push(candidate);
        }
    }

    Ok(matches)
}

fn find_index_generation_matches(workspace: &Path, generation: &str) -> Result<Vec<PathBuf>> {
    let indexes_dir = workspace.join("indexes");
    if !indexes_dir.exists() {
        return Ok(Vec::new());
    }

    let mut matches = Vec::new();
    for corpus_dir in visible_dirs(&indexes_dir)? {
        for engine_dir in visible_dirs(&corpus_dir)? {
            for kind_dir in visible_dirs(&engine_dir)? {
                let candidate = kind_dir.join("generations").join(generation);
                if candidate.is_dir() {
                    matches.push(candidate);
                }
            }
        }
    }

    Ok(matches)
}

fn unique_generation_match(
    mut matches: Vec<PathBuf>,
    label: &str,
    generation: &str,
) -> Result<PathBuf> {
    match matches.len() {
        0 => bail!("unknown {label} generation: {generation}"),
        1 => Ok(matches.pop().expect("single match")),
        _ => {
            matches.sort();
            let candidates = matches
                .iter()
                .map(|path| format!("- {}", path.display()))
                .collect::<Vec<_>>()
                .join("\n");
            bail!("ambiguous {label} generation id '{generation}'; candidates:\n{candidates}")
        }
    }
}

fn validate_generation_dir(path: &Path, label: &str) -> Result<PathBuf> {
    if !path.exists() {
        bail!("{label} generation does not exist: {}", path.display());
    }
    if !path.is_dir() {
        bail!("{label} generation is not a directory: {}", path.display());
    }

    Ok(path.to_path_buf())
}

fn visible_dirs(path: &Path) -> Result<Vec<PathBuf>> {
    let mut dirs = Vec::new();

    for entry in fs::read_dir(path).with_context(|| format!("failed to read {}", path.display()))? {
        let path = entry?.path();
        if !path.is_dir() {
            continue;
        }
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with('.'))
        {
            continue;
        }
        dirs.push(path);
    }

    Ok(dirs)
}

fn normalize_generation_path(_workspace: &Path, generation_dir: &Path) -> PathBuf {
    if generation_dir.is_absolute() {
        generation_dir.to_path_buf()
    } else {
        generation_dir.to_path_buf()
    }
}

fn component_text(component: Component<'_>) -> Option<&str> {
    match component {
        Component::Normal(value) => value.to_str(),
        _ => None,
    }
}
