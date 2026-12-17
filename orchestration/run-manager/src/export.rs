use std::fs::{self, File, Metadata, OpenOptions, Permissions};
use std::io::{self, BufReader, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use orchestration_contract::run::{PatchView, RunResult};
use rustix::fs::{openat, statat, AtFlags, FileType, Mode, OFlags, CWD};
use serde::Serialize;
use serde_json::Value;

use crate::Result;

#[derive(Serialize)]
pub(crate) struct Omitted {
    artifact_id: &'static str,
    bytes: u64,
    reason: &'static str,
}

pub(crate) fn selected_patch(
    directory: &Path,
    result: Option<&RunResult>,
    limit: Option<u64>,
) -> (PatchView, Option<String>) {
    let (view, file) = patch_file(directory, result, limit);
    let (PatchView::Delivered { bytes }, Some(file)) = (&view, file) else {
        return (view, None);
    };
    let mut buffer = Vec::new();
    let read = file.take(bytes.saturating_add(1)).read_to_end(&mut buffer);
    if read.is_err() || buffer.len() as u64 != *bytes {
        return (PatchView::Damaged, None);
    }
    match String::from_utf8(buffer) {
        Ok(mut text) => {
            if text.starts_with('\u{feff}') {
                text.replace_range(..'\u{feff}'.len_utf8(), "");
            }
            (view, Some(text))
        }
        Err(_) => (PatchView::Damaged, None),
    }
}

pub(crate) fn selected_patch_metadata(
    directory: &Path,
    result: Option<&RunResult>,
    limit: Option<u64>,
) -> PatchView {
    patch_file(directory, result, limit).0
}

fn patch_file(
    directory: &Path,
    result: Option<&RunResult>,
    limit: Option<u64>,
) -> (PatchView, Option<File>) {
    if !result.is_some_and(|record| {
        record.artifacts.iter().any(|artifact| {
            artifact.artifact_id == "selected.patch"
                && artifact.kind == "patch"
                && artifact.media_type == "text/x-diff"
        })
    }) {
        return (PatchView::Unregistered, None);
    }
    if !fs::symlink_metadata(directory).is_ok_and(|metadata| metadata.is_dir()) {
        return (PatchView::Damaged, None);
    }
    let Ok(Some((file, metadata))) = open_regular_at(CWD, &directory.join("selected.patch")) else {
        return (PatchView::Damaged, None);
    };
    let bytes = metadata.len();
    // A projection cannot register a patch, but it can reveal damage even
    // when the remaining bytes still form valid UTF-8.
    let published = read_optional_json(&directory.join("state.json"))
        .ok()
        .flatten()
        .filter(|state| state["run_id"].as_str() == directory.file_name().and_then(|s| s.to_str()))
        .and_then(|state| serde_json::from_value(state.get("patch_view")?.clone()).ok());
    match published {
        Some(PatchView::Damaged) => return (PatchView::Damaged, None),
        Some(PatchView::Delivered { bytes: expected }) if expected != bytes => {
            return (PatchView::Damaged, None);
        }
        _ => {}
    }
    if limit.is_some_and(|limit| bytes > limit) {
        (PatchView::Omitted { bytes }, None)
    } else {
        (PatchView::Delivered { bytes }, Some(file))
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
    // Pin the run directory as well as checking the individual artifact.
    let Some(parent) = optional(
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path.parent().ok_or("missing run directory")?),
    )?
    else {
        return Ok(None);
    };
    let name = path.file_name().ok_or("missing artifact name")?;
    open_regular_at(parent, Path::new(name))?
        .map(|(file, _)| serde_json::from_reader(BufReader::new(file)).map_err(Into::into))
        .transpose()
}

fn regular_metadata(path: &Path) -> io::Result<Option<Metadata>> {
    Ok(optional(fs::symlink_metadata(path))?.filter(|metadata| metadata.is_file()))
}

fn open_regular_at(parent: impl AsFd, path: &Path) -> io::Result<Option<(File, Metadata)>> {
    let metadata =
        optional(statat(&parent, path, AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from))?;
    if !metadata.is_some_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile)
    {
        return Ok(None);
    }
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = match openat(parent, path, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::NOENT | rustix::io::Errno::LOOP) => return Ok(None),
        Err(error) => return Err(error.into()),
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
