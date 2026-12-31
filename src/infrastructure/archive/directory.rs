use crate::Error;
use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub(crate) struct Directory {
    path: PathBuf,
    file: File,
}

impl Directory {
    pub fn open(path: &Path) -> Result<Self, Error> {
        let directory = Self {
            path: path.into(),
            file: File::open(path)?,
        };
        directory.check()?;
        Ok(directory)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn check(&self) -> Result<(), Error> {
        let expected = self.file.metadata()?;
        let actual = std::fs::symlink_metadata(&self.path)?;
        if !actual.is_dir() || expected.dev() != actual.dev() || expected.ino() != actual.ino() {
            return Err(Error::Archive("Каталог истории заменён".into()));
        }
        Ok(())
    }

    pub fn sync(&self) -> Result<(), Error> {
        self.check()?;
        self.file.sync_all()?;
        Ok(())
    }
}
