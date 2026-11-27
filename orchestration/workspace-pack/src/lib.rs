//! Bounded, confirmation-bound snapshots of a Git working tree on Unix.

use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{File, Metadata};
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;

mod git_index;
mod root;
use root::{open_at, Root};
pub use root::{GitMetadataOutsideAllowedRoot, RootIdentity};

pub const MAX_ARCHIVE_BYTES: u64 = 100 * 1024 * 1024;
pub const MAX_CONTENT_BYTES: u64 = 200 * 1024 * 1024;
pub const MAX_FILE_BYTES: u64 = 20 * 1024 * 1024;
pub const MAX_FILES: usize = 10_000;
pub const LARGE_FILE_BYTES: u64 = 5 * 1024 * 1024;
pub const EXTRACT_SCRIPT: &str = include_str!("../scripts/extract.py");

/// Provider identity and a non-secret fingerprint of the selected configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendTarget {
    pub provider: String,
    pub configuration_fingerprint: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRecord {
    pub path: String,
    pub bytes: u64,
    pub executable: bool,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    SensitivePath,
    Deleted,
    SymlinkOrUnsafeAncestor,
    NonRegular,
    Submodule,
    LfsPointer,
    FileTooLarge,
    Binary,
    LargeFile,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Notice {
    pub path: String,
    pub reason: Reason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub policy: String,
    pub target: BackendTarget,
    pub file_count: usize,
    pub content_bytes: u64,
    pub archive_bytes: u64,
    pub archive_sha256: String,
    pub files: Vec<FileRecord>,
    pub excluded: Vec<Notice>,
    pub warnings: Vec<Notice>,
}

/// Persist this only after displaying the complete manifest and obtaining consent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Confirmation {
    pub binding_sha256: String,
}

/// Owns immutable archive bytes; dropping it releases the package without disk residue.
pub struct PreparedPack {
    root: Root,
    manifest: Manifest,
    archive: Vec<u8>,
    inventory: BTreeMap<String, Entry>,
}

impl PreparedPack {
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn root_identity(&self) -> &RootIdentity {
        self.root.identity()
    }

    /// Archive produced by this invocation. The caller verifies its signed manifest
    /// before transferring these bytes.
    pub fn archive(&self) -> &[u8] {
        &self.archive
    }

    /// A canonical digest of the complete manifest, including archive digest and target.
    pub fn binding_sha256(&self) -> Result<String> {
        Ok(digest(&serde_json::to_vec(&self.manifest)?))
    }

    /// Revalidate immediately before upload; use the returned bytes directly.
    /// The caller must stop workspace writers while preparing and confirming a pack.
    pub fn validated_bytes(
        &self,
        confirmation: &Confirmation,
        target: &BackendTarget,
    ) -> Result<&[u8]> {
        ensure!(
            target == &self.manifest.target,
            "backend changed; confirm again"
        );
        ensure!(
            confirmation.binding_sha256 == self.binding_sha256()?,
            "confirmation does not match package"
        );
        ensure!(
            digest(&self.archive) == self.manifest.archive_sha256,
            "archive changed; confirm again"
        );
        ensure!(
            inventory(&self.root)? == self.inventory,
            "workspace changed; package and confirm again"
        );
        Ok(&self.archive)
    }
}

/// Prepare a package from the repository root. Git must be installed.
/// Sensitive and unsupported files are omitted and reported, never silently included.
pub fn prepare(root: &Path, target: BackendTarget) -> Result<PreparedPack> {
    prepare_inner(root, target, || {})
}

/// Check both the deployment root and repository identity before Git enumeration.
pub fn prepare_scoped(
    allowed: &Path,
    repository: &Path,
    expected: Option<&RootIdentity>,
    target: BackendTarget,
) -> Result<PreparedPack> {
    pack(Root::open(allowed, repository, expected)?, target, || {})
}

/// Allow linked worktree metadata under any explicitly approved deployment root.
pub fn prepare_scoped_with_git_roots(
    allowed: &Path,
    repository: &Path,
    expected: Option<&RootIdentity>,
    target: BackendTarget,
    git_roots: &[PathBuf],
) -> Result<PreparedPack> {
    pack(
        Root::open(allowed, repository, expected)?.with_git_roots(git_roots),
        target,
        || {},
    )
}

fn prepare_inner(
    root: &Path,
    target: BackendTarget,
    after_write: impl FnOnce(),
) -> Result<PreparedPack> {
    let root = std::path::absolute(root)?;
    pack(Root::open(&root, &root, None)?, target, after_write)
}

fn pack(root: Root, target: BackendTarget, after_write: impl FnOnce()) -> Result<PreparedPack> {
    ensure!(
        !target.provider.trim().is_empty() && !target.configuration_fingerprint.trim().is_empty(),
        "provider identity and configuration fingerprint are required"
    );
    let initial = inventory(&root)?;
    let mut files = Vec::new();
    let mut excluded = Vec::new();
    let mut warnings = Vec::new();
    let mut content_bytes = 0;
    let mut builder = tar::Builder::new(BoundedArchive(Vec::new()));
    root.recheck()?;
    for (path, entry) in &initial {
        match entry {
            Entry::File { record, .. } => {
                let (bytes, stamp) = read_file(&root.directory, path)?
                    .context("file disappeared during packaging")?;
                ensure!(
                    &classify(path, &bytes, stamp) == entry,
                    "workspace changed; package and confirm again"
                );
                let mut header = tar::Header::new_ustar();
                header.set_size(record.bytes);
                header.set_mode(if record.executable { 0o755 } else { 0o644 });
                header.set_cksum();
                builder.append_data(&mut header, path, bytes.as_slice())?;
                content_bytes += record.bytes;
                files.push(record.clone());
                if bytes.contains(&0) {
                    warnings.push(Notice {
                        path: path.clone(),
                        reason: Reason::Binary,
                    });
                }
                if record.bytes > LARGE_FILE_BYTES {
                    warnings.push(Notice {
                        path: path.clone(),
                        reason: Reason::LargeFile,
                    });
                }
            }
            Entry::Excluded(reason) => excluded.push(Notice {
                path: path.clone(),
                reason: reason.clone(),
            }),
        }
    }
    let archive = builder.into_inner()?.0;
    after_write();
    ensure!(
        inventory(&root)? == initial,
        "workspace changed; package and confirm again"
    );
    let manifest = Manifest {
        policy: "workspace-v1".into(),
        target,
        file_count: files.len(),
        content_bytes,
        archive_bytes: archive.len() as u64,
        archive_sha256: digest(&archive),
        files,
        excluded,
        warnings,
    };
    Ok(PreparedPack {
        root,
        manifest,
        archive,
        inventory: initial,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Stamp {
    dev: u64,
    ino: u64,
    bytes: u64,
    mode: u32,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

impl From<Metadata> for Stamp {
    fn from(m: Metadata) -> Self {
        Self {
            dev: m.dev(),
            ino: m.ino(),
            bytes: m.len(),
            mode: m.mode(),
            mtime: (m.mtime(), m.mtime_nsec()),
            ctime: (m.ctime(), m.ctime_nsec()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Entry {
    File { record: FileRecord, stamp: Stamp },
    Excluded(Reason),
}

fn git(root: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let output = Command::new("git")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()?;
    ensure!(
        output.status.success(),
        "git failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output.stdout)
}

fn inventory(root: &Root) -> Result<BTreeMap<String, Entry>> {
    root.recheck()?;
    let index = git_index::snapshot(root)?;
    let staged = git(index.path(), &["ls-files", "--stage", "-z"])?;
    let modules: BTreeSet<&str> = staged
        .split(|b| *b == 0)
        .filter(|s| s.starts_with(b"160000 "))
        .map(|s| -> Result<&str> {
            Ok(std::str::from_utf8(
                s.splitn(2, |b| *b == b'\t')
                    .nth(1)
                    .context("invalid index entry")?,
            )?)
        })
        .collect::<Result<_>>()?;
    let listed = git(
        index.path(),
        &["ls-files", "-c", "-o", "--exclude-standard", "-z"],
    )?;
    let names = listed
        .split(|b| *b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| std::str::from_utf8(s).context("non-UTF-8 workspace path is unsupported"))
        .collect::<Result<BTreeSet<_>>>()?;
    let mut result = BTreeMap::new();
    let (mut count, mut total) = (0, 0);
    root.recheck()?;
    for name in names {
        ensure!(safe_path(name), "unsafe workspace path: {name}");
        let entry = if sensitive(name) {
            Entry::Excluded(Reason::SensitivePath)
        } else if modules
            .iter()
            .any(|m| name == *m || name.starts_with(&format!("{m}/")))
        {
            Entry::Excluded(Reason::Submodule)
        } else {
            match read_file(&root.directory, name) {
                Ok(Some((bytes, stamp))) => classify(name, &bytes, stamp),
                Ok(None) => Entry::Excluded(Reason::Deleted),
                Err(error) => {
                    if let Some(reason) = error.downcast_ref::<Blocked>() {
                        Entry::Excluded(reason.0.clone())
                    } else {
                        return Err(error);
                    }
                }
            }
        };
        if let Entry::File { record, .. } = &entry {
            count += 1;
            total += record.bytes;
            ensure!(
                count <= MAX_FILES,
                "workspace exceeds the {MAX_FILES}-file delivery limit; reduce scope"
            );
            ensure!(
                total <= MAX_CONTENT_BYTES,
                "workspace expanded-byte limit exceeded; reduce scope"
            );
        }
        result.insert(name.to_owned(), entry);
    }
    Ok(result)
}

fn classify(path: &str, bytes: &[u8], stamp: Stamp) -> Entry {
    if bytes.starts_with(b"version https://git-lfs.github.com/spec/v1\n") {
        Entry::Excluded(Reason::LfsPointer)
    } else {
        Entry::File {
            record: FileRecord {
                path: path.into(),
                bytes: bytes.len() as u64,
                executable: stamp.mode & 0o111 != 0,
                sha256: digest(bytes),
            },
            stamp,
        }
    }
}

fn safe_path(path: &str) -> bool {
    !path.starts_with('/')
        && !path.contains('\\')
        && path
            .split('/')
            .all(|p| !["", ".", "..", ".git"].contains(&p))
}

fn sensitive(path: &str) -> bool {
    let parts: Vec<_> = path.split('/').collect();
    let name = *parts.last().unwrap_or(&"");
    name == ".env"
        || name.starts_with(".env.")
        || [
            "id_rsa",
            "id_ed25519",
            "credentials",
            "credentials.json",
            "application_default_credentials.json",
        ]
        .contains(&name)
        || ["pem", "key", "p12", "pfx"].contains(
            &name
                .rsplit('.')
                .next()
                .unwrap_or("")
                .to_ascii_lowercase()
                .as_str(),
        )
        || parts
            .iter()
            .any(|p| [".ssh", ".aws", ".azure", ".gcloud"].contains(p))
        || path == ".config/gcloud"
        || path.starts_with(".config/gcloud/")
}

#[derive(Debug)]
struct Blocked(Reason);
impl std::fmt::Display for Blocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "blocked: {:?}", self.0)
    }
}
impl std::error::Error for Blocked {}

/// Never follows a workspace symlink, including intermediate directory components.
fn read_file(root: &File, path: &str) -> Result<Option<(Vec<u8>, Stamp)>> {
    let mut directory = root.try_clone()?;
    let mut parts = path.split('/').peekable();
    let mut file = None;
    while let Some(part) = parts.next() {
        let final_part = parts.peek().is_none();
        let flags = if final_part {
            libc::O_NONBLOCK
        } else {
            libc::O_DIRECTORY
        };
        let opened = match open_at(&directory, OsStr::new(part), flags) {
            Ok(opened) => opened,
            Err(error) => {
                return match error.raw_os_error() {
                    Some(libc::ENOENT) => Ok(None),
                    Some(libc::ELOOP) | Some(libc::ENOTDIR) => {
                        Err(Blocked(Reason::SymlinkOrUnsafeAncestor).into())
                    }
                    _ => Err(error).with_context(|| format!("read workspace file {path}")),
                }
            }
        };
        if final_part {
            file = Some(opened);
        } else {
            directory = opened;
        }
    }
    let mut file = file.context("empty path")?;
    let before = file.metadata()?;
    if !before.is_file() {
        bail!(Blocked(Reason::NonRegular));
    }
    if before.len() > MAX_FILE_BYTES {
        bail!(Blocked(Reason::FileTooLarge));
    }
    let stamp = Stamp::from(before);
    let mut bytes = Vec::new();
    (&mut file)
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        Stamp::from(file.metadata()?) == stamp && bytes.len() as u64 == stamp.bytes,
        "workspace file changed while reading: {path}"
    );
    Ok(Some((bytes, stamp)))
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct BoundedArchive(Vec<u8>);
impl Write for BoundedArchive {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.0.len() as u64 + bytes.len() as u64 > MAX_ARCHIVE_BYTES {
            return Err(std::io::Error::other(
                "archive exceeds 100 MiB; reduce scope",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;

/// Validate a transported package against the complete confirmed manifest.
/// This checks the archive itself, independently of the originating working tree.
pub fn validate_package(
    bytes: &[u8],
    manifest: &Manifest,
    confirmation: &Confirmation,
) -> Result<()> {
    ensure!(
        bytes.len() as u64 <= MAX_ARCHIVE_BYTES,
        "archive limit exceeded"
    );
    ensure!(
        manifest.policy == "workspace-v1",
        "unsupported package policy"
    );
    ensure!(
        digest(&serde_json::to_vec(manifest)?) == confirmation.binding_sha256,
        "confirmation does not match manifest"
    );
    ensure!(
        digest(bytes) == manifest.archive_sha256 && bytes.len() as u64 == manifest.archive_bytes,
        "archive does not match manifest"
    );
    ensure!(
        manifest.file_count == manifest.files.len()
            && manifest.file_count <= MAX_FILES
            && manifest.content_bytes <= MAX_CONTENT_BYTES,
        "manifest limits exceeded"
    );
    let expected: BTreeMap<_, _> = manifest
        .files
        .iter()
        .map(|f| (f.path.as_str(), f))
        .collect();
    ensure!(
        expected.len() == manifest.files.len(),
        "duplicate manifest path"
    );
    let mut seen = BTreeSet::new();
    let mut total = 0u64;
    let mut archive = tar::Archive::new(bytes);
    for entry in archive.entries()? {
        let mut entry = entry?;
        ensure!(
            entry.header().entry_type().is_file(),
            "nonregular archive member"
        );
        let path = entry
            .path()?
            .to_str()
            .context("non-UTF-8 archive path")?
            .to_owned();
        ensure!(
            safe_path(&path) && !sensitive(&path) && seen.insert(path.clone()),
            "unsafe archive path"
        );
        let expected = expected
            .get(path.as_str())
            .context("archive file missing from manifest")?;
        ensure!(
            entry.size() == expected.bytes && entry.size() <= MAX_FILE_BYTES,
            "archive file size differs"
        );
        ensure!(
            (entry.header().mode()? & 0o111 != 0) == expected.executable,
            "archive mode differs"
        );
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        ensure!(
            digest(&data) == expected.sha256,
            "archive file digest differs"
        );
        total = total
            .checked_add(data.len() as u64)
            .context("content size overflow")?;
    }
    ensure!(
        seen.len() == manifest.file_count && total == manifest.content_bytes,
        "archive manifest differs"
    );
    Ok(())
}
