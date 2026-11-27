use std::fs::{self, File, Metadata, OpenOptions, Permissions};
use std::io::{self, BufReader, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use orchestration_contract::run::{PatchView, RunResult};
use serde::Serialize;
use serde_json::Value;

use crate::Result;

#[derive(Serialize)]
pub(crate) struct Omitted {
    artifact_id: &'static str,
    bytes: u64,
    reason: &'static str,
}

pub(crate) const DEFAULT_PATCH_LIMIT: u64 = 8 * 1024 * 1024;

pub(crate) fn selected_patch(
    directory: &Path,
    result: Option<&RunResult>,
    limit: u64,
) -> (PatchView, Option<String>) {
    let registered = result.is_some_and(|record| {
        record.artifacts.iter().any(|artifact| {
            artifact.artifact_id == "selected.patch"
                && artifact.kind == "patch"
                && artifact.media_type == "text/x-diff"
        })
    });
    if !registered {
        return (PatchView::Unregistered, None);
    }
    if !fs::symlink_metadata(directory).is_ok_and(|metadata| metadata.is_dir()) {
        return (PatchView::Damaged, None);
    }
    let Ok(Some((file, metadata))) = open_regular(&directory.join("selected.patch")) else {
        return (PatchView::Damaged, None);
    };
    if metadata.len() > limit {
        return (
            PatchView::Omitted {
                bytes: metadata.len(),
            },
            None,
        );
    }
    let mut buffer = Vec::new();
    if file
        .take(limit.saturating_add(1))
        .read_to_end(&mut buffer)
        .is_err()
    {
        return (PatchView::Damaged, None);
    }
    let bytes = buffer.len() as u64;
    if bytes > limit {
        return (PatchView::Omitted { bytes }, None);
    }
    match String::from_utf8(buffer) {
        Ok(mut text) => {
            if text.starts_with('\u{feff}') {
                text.replace_range(..'\u{feff}'.len_utf8(), "");
            }
            (PatchView::Delivered { bytes }, Some(text))
        }
        Err(_) => (PatchView::Damaged, None),
    }
}

pub(crate) fn omissions(directory: &Path, patch: &PatchView) -> Result<Vec<Omitted>> {
    let mut omitted = Vec::new();
    let patch_omission = match patch {
        PatchView::Omitted { bytes } => Some((*bytes, "size_limit")),
        PatchView::Damaged => Some((0, "damaged")),
        _ => None,
    };
    if let Some((bytes, reason)) = patch_omission {
        omitted.push(Omitted {
            artifact_id: "selected.patch",
            bytes,
            reason,
        });
    }
    if let Some(archive) = regular_metadata(&directory.join("workspace.tar"))? {
        omitted.push(Omitted {
            artifact_id: "workspace.tar",
            bytes: archive.len(),
            reason: "binary",
        });
    }
    Ok(omitted)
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
