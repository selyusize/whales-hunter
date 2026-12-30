use super::manifest::valid_key;
use crate::observation::port::history_storage::{HistoryStorage, Metadata, StorageError};
use std::{io::ErrorKind, path::PathBuf};
use tokio::fs;

pub struct Local {
    pub(crate) live: PathBuf,
    pub(crate) archives: Option<PathBuf>,
}

impl Local {
    pub fn new(root: PathBuf) -> Self {
        Self {
            live: root.join("live"),
            archives: Some(root.join("archives")),
        }
    }

    async fn path(&self, key: &str) -> Result<PathBuf, StorageError> {
        if !valid_key(key) {
            return Err(StorageError::Key);
        }
        let mut parts = key.split('/');
        let mut path = match parts.next() {
            Some("live") => self.live.clone(),
            Some("archives") => self.archives.clone().ok_or(StorageError::Key)?,
            _ => return Err(StorageError::Key),
        };
        for part in std::iter::once("").chain(parts) {
            if !part.is_empty() {
                path.push(part);
            }
            match fs::symlink_metadata(&path).await {
                Ok(m) if m.is_symlink() => return Err(StorageError::Key),
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        Ok(path)
    }
}

#[async_trait::async_trait]
impl HistoryStorage for Local {
    async fn read(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        match fs::read(self.path(key).await?).await {
            Ok(data) => Ok(Some(data)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn metadata(&self, key: &str) -> Result<Option<Metadata>, StorageError> {
        match fs::metadata(self.path(key).await?).await {
            Ok(m) if m.is_file() => Ok(Some(Metadata {
                size: m.len(),
                modified: m.modified()?,
            })),
            Ok(_) => Err(StorageError::Key),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn create(&self, key: &str, data: Vec<u8>) -> Result<bool, StorageError> {
        let path = self.path(key).await?;
        let root = if key.starts_with("live/") {
            self.live.clone()
        } else {
            self.archives.clone().ok_or(StorageError::Key)?
        };
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            let dir = path.parent().ok_or(StorageError::Key)?;
            // Корень смонтирован заранее. При отключении тома не создаём его заново.
            let mut parent = root.clone();
            for component in dir.strip_prefix(&root).map_err(|_| StorageError::Key)? {
                parent.push(component);
                match std::fs::create_dir(&parent) {
                    Err(e)
                        if e.kind() == ErrorKind::AlreadyExists
                            && std::fs::symlink_metadata(&parent)?.is_dir() => {}
                    result => result?,
                }
            }
            let mut file = tempfile::NamedTempFile::new_in(dir)?;
            file.write_all(&data)?;
            file.as_file().sync_all()?;
            match file.persist_noclobber(path.as_path()) {
                Ok(_) => {
                    std::fs::File::open(dir)?.sync_all()?;
                    Ok(true)
                }
                Err(e) if e.error.kind() == ErrorKind::AlreadyExists => Ok(false),
                Err(e) => Err(e.error.into()),
            }
        })
        .await
        .map_err(std::io::Error::other)?
    }

    async fn list(&self) -> Result<Vec<String>, StorageError> {
        let roots = [
            ("live", Some(self.live.clone())),
            ("archives", self.archives.clone()),
        ];
        tokio::task::spawn_blocking(move || {
            let mut keys = Vec::new();
            for (prefix, root) in roots {
                let Some(root) = root else { continue };
                if !root.try_exists()? {
                    continue;
                }
                for entry in walkdir::WalkDir::new(&root)
                    .follow_root_links(false)
                    .into_iter()
                    .filter_entry(|e| {
                        e.depth() == 0 || !e.file_name().to_string_lossy().starts_with('.')
                    })
                {
                    let entry = entry.map_err(std::io::Error::from)?;
                    if !entry.file_type().is_file() {
                        continue;
                    }
                    let relative = entry
                        .path()
                        .strip_prefix(&root)
                        .map_err(|_| StorageError::Key)?;
                    let key = format!("{prefix}/{}", relative.display());
                    if valid_key(&key)
                        && (key.ends_with(".json")
                            || key.ends_with(".zst")
                            || key.ends_with(".gap")
                            || key.ends_with(".part")
                            || super::journal_catalog::part_base(&key).is_some()
                            || key.ends_with(super::journal_catalog::SUFFIX)
                            || key.ends_with(super::journal_catalog::MANIFEST_SUFFIX))
                    {
                        keys.push(key);
                    }
                }
            }
            keys.sort();
            Ok(keys)
        })
        .await
        .map_err(std::io::Error::other)?
    }
}
