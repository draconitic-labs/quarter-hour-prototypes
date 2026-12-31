use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LeaseError {
    #[error("writer lease path is not usable")]
    Io(#[from] std::io::Error),
    #[error("writer lease is owned by another profile: {owner}")]
    Unavailable { owner: String },
}

pub struct WriterLease {
    file: File,
    path: PathBuf,
    profile_id: String,
}

impl std::fmt::Debug for WriterLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WriterLease")
            .field("path", &self.path)
            .field("profile_id", &self.profile_id)
            .finish_non_exhaustive()
    }
}

impl WriterLease {
    pub fn acquire(
        path: impl AsRef<Path>,
        profile_id: impl Into<String>,
    ) -> Result<Self, LeaseError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        if let Err(error) = file.try_lock_exclusive() {
            let owner = read_owner(&mut file).unwrap_or_else(|| "unknown".to_owned());
            return Err(if error.kind() == std::io::ErrorKind::WouldBlock {
                LeaseError::Unavailable { owner }
            } else {
                LeaseError::Io(error)
            });
        }
        let profile_id = profile_id.into();
        file.set_len(0)?;
        file.write_all(profile_id.as_bytes())?;
        file.sync_data()?;
        Ok(Self {
            file,
            path,
            profile_id,
        })
    }

    #[must_use]
    pub fn profile_id(&self) -> &str {
        &self.profile_id
    }
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

fn read_owner(file: &mut File) -> Option<String> {
    file.seek(SeekFrom::Start(0)).ok()?;
    let mut value = String::new();
    file.read_to_string(&mut value).ok()?;
    Some(value.trim().to_owned())
}
