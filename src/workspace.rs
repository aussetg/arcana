use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

pub fn default_state_path() -> Result<PathBuf> {
    Ok(crate::config::resolve()?.state_path())
}

pub fn default_corpus_store_path() -> Result<PathBuf> {
    Ok(crate::config::resolve()?.corpus_store_path())
}

pub fn default_index_store_path() -> Result<PathBuf> {
    Ok(crate::config::resolve()?.index_store_path())
}

pub fn source_state_dir(state_path: &Path, source: &str) -> PathBuf {
    state_path.join("sources").join(source)
}

pub fn source_state_file(state_path: &Path, source: &str) -> PathBuf {
    source_state_dir(state_path, source).join("state.yaml")
}

pub fn source_lock_path(state_path: &Path, source: &str) -> PathBuf {
    source_state_dir(state_path, source).join("lock")
}

pub fn source_publication_lock_path(state_path: &Path, source: &str) -> PathBuf {
    source_state_dir(state_path, source).join("publication.lock")
}

pub fn source_live_corpus_dir(corpus_store_path: &Path, source: &str) -> PathBuf {
    corpus_store_path.join(source).join("corpus")
}

pub fn source_staging_corpus_dir(
    corpus_store_path: &Path,
    source: &str,
    refresh_id: &str,
) -> PathBuf {
    corpus_store_path
        .join(source)
        .join(format!(".corpus.staging-{refresh_id}"))
}

pub fn source_corpus_manifest_path(corpus_dir: &Path) -> PathBuf {
    corpus_dir.join("manifest.yaml")
}

pub fn source_corpus_router_path(corpus_dir: &Path) -> PathBuf {
    corpus_dir.join("router.sqlite")
}

pub fn source_corpus_shards_dir(corpus_dir: &Path) -> PathBuf {
    corpus_dir.join("shards")
}

pub fn source_corpus_shard_db_path(corpus_dir: &Path, shard_id: usize) -> PathBuf {
    source_corpus_shards_dir(corpus_dir).join(format!("{shard_id:05}.sqlite"))
}

pub fn source_live_index_dir(
    index_store_path: &Path,
    source: &str,
    engine: &str,
    kind: &str,
) -> PathBuf {
    index_store_path
        .join(source)
        .join(engine)
        .join(kind)
        .join("index")
}

pub fn source_staging_index_dir(
    index_store_path: &Path,
    source: &str,
    engine: &str,
    kind: &str,
    refresh_id: &str,
) -> PathBuf {
    index_store_path
        .join(source)
        .join(engine)
        .join(kind)
        .join(format!(".index.staging-{refresh_id}"))
}

pub fn write_yaml_atomic<T>(path: &Path, value: &T) -> Result<()>
where
    T: serde::Serialize,
{
    let parent = path
        .parent()
        .with_context(|| format!("{} has no parent directory", path.display()))?;
    fs::create_dir_all(parent).with_context(|| format!("failed to create {}", parent.display()))?;

    let staging_path = parent.join(format!(
        ".{}.staging",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("state")
    ));
    fs::write(&staging_path, serde_yaml::to_string(value)?)
        .with_context(|| format!("failed to write {}", staging_path.display()))?;
    fs::rename(&staging_path, path).with_context(|| {
        format!(
            "failed to publish {} -> {}",
            staging_path.display(),
            path.display()
        )
    })?;
    Ok(())
}

pub fn remove_path_if_exists(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() {
                fs::remove_dir_all(path)
                    .with_context(|| format!("failed to remove {}", path.display()))?;
            } else {
                fs::remove_file(path)
                    .with_context(|| format!("failed to remove {}", path.display()))?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| format!("failed to inspect {}", path.display()));
        }
    }

    Ok(())
}

pub struct DirectorySwap {
    staging_path: Option<PathBuf>,
    live_path: PathBuf,
    backup_path: PathBuf,
    had_live_path: bool,
    installed_staging_path: bool,
    rollback_pending: bool,
}

impl DirectorySwap {
    pub fn replace(staging_path: &Path, live_path: &Path) -> Result<Self> {
        Self::begin(Some(staging_path), live_path)
    }

    pub fn remove(live_path: &Path) -> Result<Self> {
        Self::begin(None, live_path)
    }

    fn begin(staging_path: Option<&Path>, live_path: &Path) -> Result<Self> {
        let parent = live_path
            .parent()
            .with_context(|| format!("{} has no parent directory", live_path.display()))?;
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;

        let backup_path = parent.join(format!(
            ".{}.old",
            live_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("live")
        ));
        remove_path_if_exists(&backup_path)?;

        let had_live_path = live_path.exists();
        if had_live_path {
            fs::rename(live_path, &backup_path).with_context(|| {
                format!(
                    "failed to move {} -> {}",
                    live_path.display(),
                    backup_path.display()
                )
            })?;
        }

        let installed_staging_path = if let Some(staging_path) = staging_path {
            if let Err(error) = fs::rename(staging_path, live_path) {
                if had_live_path {
                    fs::rename(&backup_path, live_path).with_context(|| {
                        format!(
                            "failed to publish {} -> {}; also failed to restore {} -> {} after: {}",
                            staging_path.display(),
                            live_path.display(),
                            backup_path.display(),
                            live_path.display(),
                            error
                        )
                    })?;
                }
                return Err(error).with_context(|| {
                    format!(
                        "failed to publish {} -> {}",
                        staging_path.display(),
                        live_path.display()
                    )
                });
            }
            true
        } else {
            false
        };

        Ok(Self {
            staging_path: staging_path.map(Path::to_path_buf),
            live_path: live_path.to_path_buf(),
            backup_path,
            had_live_path,
            installed_staging_path,
            rollback_pending: true,
        })
    }

    pub fn rollback(&mut self) -> Result<()> {
        if !self.rollback_pending {
            return Ok(());
        }

        if self.installed_staging_path {
            let staging_path = self
                .staging_path
                .as_ref()
                .context("directory replacement is missing its staging path")?;
            fs::rename(&self.live_path, staging_path).with_context(|| {
                format!(
                    "failed to move unpublished {} back to {}",
                    self.live_path.display(),
                    staging_path.display()
                )
            })?;
            self.installed_staging_path = false;
        }

        if self.had_live_path {
            fs::rename(&self.backup_path, &self.live_path).with_context(|| {
                format!(
                    "failed to restore {} -> {}",
                    self.backup_path.display(),
                    self.live_path.display()
                )
            })?;
            self.had_live_path = false;
        }

        self.rollback_pending = false;
        Ok(())
    }

    pub fn commit(&mut self) {
        self.rollback_pending = false;
    }

    pub fn cleanup(self) -> Result<()> {
        remove_path_if_exists(&self.backup_path)
    }
}

impl Drop for DirectorySwap {
    fn drop(&mut self) {
        if self.rollback_pending {
            let _ = self.rollback();
        }
    }
}

pub struct SourcePublicationLock {
    _file: File,
}

pub fn acquire_source_publication_read_lock(
    state_path: &Path,
    source: &str,
) -> Result<SourcePublicationLock> {
    let file = open_source_publication_lock(state_path, source)?;
    file.lock_shared().with_context(|| {
        format!(
            "failed to acquire shared source publication lock {}",
            source_publication_lock_path(state_path, source).display()
        )
    })?;
    Ok(SourcePublicationLock { _file: file })
}

pub fn acquire_source_publication_write_lock(
    state_path: &Path,
    source: &str,
) -> Result<SourcePublicationLock> {
    let file = open_source_publication_lock(state_path, source)?;
    file.lock().with_context(|| {
        format!(
            "failed to acquire exclusive source publication lock {}",
            source_publication_lock_path(state_path, source).display()
        )
    })?;
    Ok(SourcePublicationLock { _file: file })
}

fn open_source_publication_lock(state_path: &Path, source: &str) -> Result<File> {
    let lock_path = source_publication_lock_path(state_path, source);
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .with_context(|| {
            format!(
                "failed to open source publication lock {}",
                lock_path.display()
            )
        })
}

pub struct SourceLock {
    path: PathBuf,
    _file: File,
}

pub fn acquire_source_lock(state_path: &Path, source: &str) -> Result<SourceLock> {
    let lock_path = source_lock_path(state_path, source);
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&lock_path)
        .with_context(|| {
            format!(
                "failed to acquire source lock {}; another refresh may be running",
                lock_path.display()
            )
        })?;

    Ok(SourceLock {
        path: lock_path,
        _file: file,
    })
}

impl Drop for SourceLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
