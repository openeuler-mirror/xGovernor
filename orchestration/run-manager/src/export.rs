use std::fs::{self, File, Metadata, OpenOptions, Permissions};
use std::io::{self, BufReader, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use serde::Serialize;
use serde_json::Value;

use crate::Result;

#[derive(Serialize)]
pub(crate) struct Omitted {
    artifact_id: &'static str,
    bytes: u64,
    reason: &'static str,
}

pub(crate) fn patch_and_omissions(
    directory: &Path,
    max_patch_bytes: u64,
) -> Result<(Option<String>, Vec<Omitted>)> {
    let mut omitted = Vec::new();
    let patch = match open_regular(&directory.join("selected.patch"))? {
        Some((file, metadata)) => {
            let mut size = metadata.len();
            let mut bytes = Vec::new();
            if size <= max_patch_bytes {
                (&file)
                    .take(max_patch_bytes.saturating_add(1))
                    .read_to_end(&mut bytes)?;
                if bytes.len() as u64 > max_patch_bytes {
                    size = file.metadata()?.len().max(bytes.len() as u64);
                }
            }
            if size > max_patch_bytes {
                omitted.push(Omitted {
                    artifact_id: "selected.patch",
                    bytes: size,
                    reason: "size_limit",
                });
                None
            } else {
                Some(String::from_utf8(bytes)?)
            }
        }
        None => None,
    };
    if let Some(archive) = regular_metadata(&directory.join("workspace.tar"))? {
        omitted.push(Omitted {
            artifact_id: "workspace.tar",
            bytes: archive.len(),
            reason: "binary",
        });
    }
    Ok((patch, omitted))
}

pub(crate) fn read_optional_json(path: &Path) -> Result<Option<Value>> {
    open_regular(path)?
        .map(|(file, _)| serde_json::from_reader(BufReader::new(file)).map_err(Into::into))
        .transpose()
}

fn regular_metadata(path: &Path) -> io::Result<Option<Metadata>> {
    Ok(optional(fs::symlink_metadata(path))?.filter(|metadata| metadata.is_file()))
}

fn open_regular(path: &Path) -> io::Result<Option<(File, Metadata)>> {
    if regular_metadata(path)?.is_none() {
        return Ok(None);
    }
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ELOOP) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let metadata = file.metadata()?;
    Ok(metadata.is_file().then_some((file, metadata)))
}

fn optional<T>(value: io::Result<T>) -> io::Result<Option<T>> {
    match value {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn write(output: &Path, record: &Value) -> Result<()> {
    let parent = output
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    temporary
        .as_file()
        .set_permissions(Permissions::from_mode(0o600))?;
    serde_json::to_writer_pretty(&mut temporary, record)?;
    temporary.write_all(b"\n")?;
    temporary.as_file().sync_all()?;
    temporary.persist_noclobber(output)?;
    Ok(())
}
