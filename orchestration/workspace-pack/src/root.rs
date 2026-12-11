use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    ffi::{CString, OsStr},
    fs::File,
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::{Component, Path, PathBuf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryId {
    device: u64,
    inode: u64,
}

impl DirectoryId {
    fn of(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootIdentity {
    allowed: DirectoryId,
    repository: DirectoryId,
}

#[derive(Debug)]
pub struct GitMetadataOutsideAllowedRoot;

impl std::fmt::Display for GitMetadataOutsideAllowedRoot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(
            "Git metadata is outside the allowed workspace roots; add the main repository root to XG_GO_WORKSPACE_ROOTS",
        )
    }
}

impl std::error::Error for GitMetadataOutsideAllowedRoot {}

pub(crate) struct Root {
    allowed: PathBuf,
    repository: PathBuf,
    identity: RootIdentity,
    anchor: File,
    git_roots: Vec<PathBuf>,
    pub(crate) directory: File,
}

impl Root {
    pub(crate) fn open(
        allowed: &Path,
        repository: &Path,
        expected: Option<&RootIdentity>,
    ) -> Result<Self> {
        ensure!(
            allowed.is_absolute() && repository.is_absolute(),
            "absolute workspace required"
        );
        let relative = repository
            .strip_prefix(allowed)
            .context("workspace is outside allowed root")?;
        let anchor = descend(File::open("/")?, allowed.components().skip(1))?;
        let allowed_id = DirectoryId::of(&anchor)?;
        ensure!(
            expected.is_none_or(|identity| identity.allowed == allowed_id),
            "allowed root changed"
        );
        let directory = descend(anchor.try_clone()?, relative.components())?;
        let identity = RootIdentity {
            allowed: allowed_id,
            repository: DirectoryId::of(&directory)?,
        };
        ensure!(
            expected.is_none_or(|expected| expected == &identity),
            "repository root changed"
        );
        Ok(Self {
            allowed: allowed.into(),
            repository: repository.into(),
            identity,
            anchor,
            git_roots: Vec::new(),
            directory,
        })
    }

    pub(crate) fn repository(&self) -> &Path {
        &self.repository
    }

    pub(crate) fn checkout_directory(&self, relative: &Path) -> Result<File> {
        descend(self.directory.try_clone()?, relative.components())
    }

    pub(crate) fn with_git_roots(mut self, roots: &[PathBuf]) -> Self {
        self.git_roots = roots.to_vec();
        self
    }

    pub(crate) fn git_directory(&self, base: &Path, target: &Path) -> Result<(PathBuf, File)> {
        let path = self.scoped_path(base, target)?;
        let allowed = self.git_root(&path).ok_or(GitMetadataOutsideAllowedRoot)?;
        let anchor = if allowed == self.allowed {
            self.anchor.try_clone()?
        } else {
            descend(File::open("/")?, allowed.components().skip(1))?
        };
        let opened = descend(anchor, path.strip_prefix(allowed)?.components())?;
        Ok((path, opened))
    }

    fn git_root(&self, path: &Path) -> Option<&Path> {
        std::iter::once(self.allowed.as_path())
            .chain(self.git_roots.iter().map(PathBuf::as_path))
            .filter(|root| root.is_absolute() && path.starts_with(root))
            .max_by_key(|root| root.components().count())
    }

    pub(crate) fn scoped_path(&self, base: &Path, target: &Path) -> Result<PathBuf> {
        let path = if target.is_absolute() {
            target.to_owned()
        } else {
            base.join(target)
        };
        let mut clean = PathBuf::from("/");
        for part in path.components().skip(1) {
            match part {
                Component::Normal(name) => clean.push(name),
                Component::CurDir => {}
                Component::ParentDir if clean.pop() => {}
                _ => return Err(GitMetadataOutsideAllowedRoot.into()),
            }
        }
        if self.git_root(&clean).is_none() {
            return Err(GitMetadataOutsideAllowedRoot.into());
        }
        Ok(clean)
    }

    pub(crate) fn identity(&self) -> &RootIdentity {
        &self.identity
    }

    pub(crate) fn recheck(&self) -> Result<()> {
        Self::open(&self.allowed, &self.repository, Some(&self.identity)).map(|_| ())
    }
}

fn descend<'a>(
    mut directory: File,
    components: impl Iterator<Item = Component<'a>>,
) -> Result<File> {
    for component in components {
        let Component::Normal(name) = component else {
            anyhow::bail!("workspace path must not contain parent components");
        };
        directory = open_at(&directory, name, libc::O_DIRECTORY)?;
    }
    Ok(directory)
}

pub(crate) fn open_at(directory: &File, name: &OsStr, flags: i32) -> io::Result<File> {
    let name = CString::new(name.as_bytes())?;
    // The name is a single path component and every successful fd has one owner.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | flags,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

pub(crate) fn entries(
    directory: &File,
) -> io::Result<impl Iterator<Item = io::Result<std::ffi::OsString>>> {
    let entries = rustix::fs::Dir::read_from(directory)?;
    Ok(entries.filter_map(|entry| match entry {
        Ok(entry) => match entry.file_name().to_bytes() {
            b"." | b".." => None,
            name => Some(Ok(OsStr::from_bytes(name).to_owned())),
        },
        Err(error) => Some(Err(error.into())),
    }))
}
