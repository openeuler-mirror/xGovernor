use std::fs::{self, File, Metadata, OpenOptions, Permissions};
use std::io::{self, BufReader, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use orchestration_contract::run::{PatchView, RunResult};
use rustix::fs::{openat, statat, AtFlags, FileType, Mode, OFlags, CWD};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::Result;

pub(crate) enum PendingCapture {
    Patch(Vec<u8>, String),
    Oversize(u64, String),
    Omitted(&'static str),
}

impl PendingCapture {
    pub(crate) fn check(patch: Vec<u8>, limit: Option<u64>, secrets: &[String]) -> Self {
        if patch.is_empty() {
            return Self::Omitted("empty");
        }
        let Ok(text) = std::str::from_utf8(&patch) else {
            return Self::Omitted("invalid_utf8");
        };
        if crate::redaction::text(text.to_owned(), secrets) != text {
            return Self::Omitted("sensitive");
        }
        if text.lines().any(|line| line.starts_with("Binary files ")) {
            return Self::Omitted("binary_summary");
        }
        let parsed = tempfile::NamedTempFile::new().ok().and_then(|mut file| {
            file.write_all(&patch).ok()?;
            crate::application::statistics(file.path())
        });
        if parsed.is_none_or(|files| files.is_empty()) {
            return Self::Omitted("unparseable");
        }
        let hash = format!("{:x}", Sha256::digest(&patch));
        if limit.is_some_and(|max| patch.len() as u64 > max) {
            return Self::Oversize(patch.len() as u64, hash);
        }
        Self::Patch(patch, hash)
    }
}

pub(crate) fn pending(
    tx: &rusqlite::Transaction<'_>,
    run: &str,
    node: &str,
    limit: Option<u64>,
    secrets: &[String],
    scored: bool,
    winner: Option<&str>,
) -> Result<Value> {
    let mut query = tx.prepare(
        "SELECT p.state_ref,p.bytes,length(p.patch),p.sha256,e.event,p.omission,p.source_sequence
         FROM pending_candidates p JOIN events e ON e.run_id=p.run_id
         AND e.source='algorithm' AND e.source_sequence=p.source_sequence
         WHERE p.run_id=?1 AND p.node_id=?2",
    )?;
    let mut rows = query.query([run, node])?;
    let Some(row) = rows.next()? else {
        use rusqlite::OptionalExtension;
        let reason:Option<String> = tx.query_row(
            "SELECT coalesce(json_extract(event,'$.payload.data.reason'),json_extract(event,'$.payload.data.status'))
             FROM events WHERE run_id=?1 AND source IN ('candidate_artifact','candidate_retention')
             AND json_extract(event,'$.payload.data.node_id')=?2
             ORDER BY sequence DESC LIMIT 1",[run,node],|row|row.get(0)).optional()?.flatten();
        return Err(match reason.as_deref() {
            Some("disabled" | "capacity" | "unavailable") if !scored => "candidate already scored",
            Some("capacity") => "scored archive capacity exceeded",
            Some("disabled") => "scored archive disabled",
            Some("retained") => "damaged candidate archive",
            _ => "candidate not captured or unavailable",
        }
        .into());
    };
    if let Some(reason) = row.get::<_, Option<String>>(5)? {
        return Err(match reason.as_str() {
            "size_limit" => "pending patch exceeded export_max_bytes",
            "sensitive" => "pending patch contained sensitive data",
            "cancelled" => "pending capture was cancelled",
            "binary_summary" | "unparseable" => "incomplete product patch",
            "empty" => "pending patch was empty",
            _ => "pending patch could not be captured",
        }
        .into());
    }
    let stored: crate::store::StoredEvent = serde_json::from_str(row.get_ref(4)?.as_str()?)?;
    let event = stored.event;
    let binding = stored
        .candidate
        .ok_or("missing pending candidate binding")?;
    let state: String = row.get(0)?;
    let bytes: u64 = row.get(1)?;
    if event.run_id != run
        || event.source.source != "algorithm"
        || event.source.source_sequence != row.get::<_, u64>(6)?
        || !event.event.matches_candidate(&binding)
        || binding.candidate_id != node
        || binding.state_ref != state
        || binding.status != orchestration_contract::rpc::CandidateStatus::Pending
        || row.get::<_, u64>(2)? != bytes
        || bytes == 0
    {
        return Err("damaged pending candidate".into());
    }
    let pending = event.source.source_sequence;
    let mut history = tx.prepare("SELECT event,source,source_sequence,sequence FROM events WHERE run_id=?1 AND
        (source='algorithm' OR (source IN ('candidate_retention','candidate_artifact') AND source_sequence=?2))
        ORDER BY sequence")?;
    let mut first = None;
    let mut retained = false;
    let mut artifact = false;
    let mut selected = false;
    let mut events = history.query(rusqlite::params![run, pending])?;
    while let Some(raw) = events.next()? {
        let stored: crate::store::StoredEvent = serde_json::from_str(raw.get_ref(0)?.as_str()?)?;
        let item = stored.event;
        let source = item.source;
        if item.run_id != run
            || source.source != raw.get_ref(1)?.as_str()?
            || source.source_sequence != raw.get::<_, u64>(2)?
            || item.sequence != raw.get::<_, u64>(3)?
        {
            return Err("candidate run mismatch".into());
        }
        if source.source == "algorithm" {
            if let orchestration_contract::event::EventPayload::Selection {
                candidate_ids, ..
            } = &item.event
            {
                if (scored && first.is_none())
                    || candidate_ids.iter().any(|id| id == node)
                    || (scored
                        && (candidate_ids.len() != 1
                            || candidate_ids.first().map(String::as_str) != winner))
                {
                    return Err("conflicting final selection".into());
                }
                selected = true;
            }
            if item.event.scored_node() == Some(node)
                || stored.candidate.as_ref().is_some_and(|c| {
                    c.candidate_id == node
                        && c.status == orchestration_contract::rpc::CandidateStatus::Scored
                })
            {
                if item.sequence <= event.sequence
                    || item.event.scored_node() != Some(node)
                    || !stored.candidate.is_some_and(|c| {
                        item.event.matches_candidate(&c)
                            && c.candidate_id == node
                            && c.state_ref == state
                            && c.status == orchestration_contract::rpc::CandidateStatus::Scored
                    })
                {
                    return Err("candidate score mismatch".into());
                }
                first.get_or_insert(source.source_sequence);
            }
            continue;
        }
        let orchestration_contract::event::EventPayload::Extension {
            namespace,
            name,
            data,
            ..
        } = item.event
        else {
            return Err("invalid custody event".into());
        };
        if namespace != "run-manager"
            || source.source != name
            || source.source_sequence != pending
            || data["node_id"] != node
            || data["state_ref"] != state
            || data["pending_source_sequence"] != pending
            || data["bytes"] != bytes
        {
            return Err("candidate custody mismatch".into());
        }
        match name.as_str() {
            "candidate_artifact"
                if data["sha256"] == row.get::<_, String>(3)?
                    && data["complete"] == true
                    && data["pending_sequence"] == event.sequence =>
            {
                artifact = true
            }
            "candidate_retention"
                if data["status"] == "retained"
                    && first.is_some()
                    && data["score_source_sequence"].as_u64() == first =>
            {
                retained = true
            }
            _ => return Err("candidate retention mismatch".into()),
        }
    }
    if (scored && !selected) || !artifact || first.is_some() != scored || retained != scored {
        return Err("candidate scoring status mismatch".into());
    }
    if limit.is_some_and(|max| bytes > max) {
        return Err("pending patch exceeds export_max_bytes".into());
    }
    let patch: Vec<u8> = tx.query_row(
        "SELECT patch FROM pending_candidates WHERE run_id=?1 AND node_id=?2",
        [run, node],
        |r| r.get(0),
    )?;
    let PendingCapture::Patch(patch, sha256) = PendingCapture::check(patch, limit, secrets) else {
        return Err("invalid or sensitive pending patch".into());
    };
    if patch.len() as u64 != bytes || row.get::<_, String>(3)? != sha256 {
        return Err("damaged pending patch".into());
    }
    Ok(
        serde_json::json!({"run_id":run, "node_id":node, "status":if scored {"scored"} else {"unscored"}, "selected":false,
        "bytes":bytes, "sha256":sha256, "patch":String::from_utf8(patch)?}),
    )
}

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
