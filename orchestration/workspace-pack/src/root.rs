use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    ffi::{CString, OsStr},
    fs::{self, File},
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

pub(crate) struct Root {
    allowed: PathBuf,
    repository: PathBuf,
    identity: RootIdentity,
    anchor: File,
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
            directory,
        })
    }

    pub(crate) fn repository(&self) -> &Path {
        &self.repository
    }

    pub(crate) fn git_directory(&self, base: &Path, target: &Path) -> Result<(PathBuf, File)> {
        let path = self.scoped_path(base, target)?;
        let relative = path.strip_prefix(&self.allowed)?;
        let opened = descend(self.anchor.try_clone()?, relative.components())?;
        Ok((path, opened))
    }

    pub(crate) fn scoped_path(&self, base: &Path, target: &Path) -> Result<PathBuf> {
        let path = if target.is_absolute() {
            target.to_owned()
        } else {
            base.join(target)
        };
        let relative = path
            .strip_prefix(&self.allowed)
            .context("Git metadata is outside the allowed workspace root")?;
        let mut clean = PathBuf::new();
        for part in relative.components() {
            match part {
                Component::Normal(name) => clean.push(name),
                Component::CurDir => {}
                Component::ParentDir if clean.pop() => {}
                _ => anyhow::bail!("Git metadata is outside the allowed workspace root"),
            }
        }
        Ok(self.allowed.join(clean))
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

pub(crate) fn entries(directory: &File) -> io::Result<fs::ReadDir> {
    // Open the already-validated directory handle, independent of its current name.
    fs::read_dir(format!("/proc/self/fd/{}", directory.as_raw_fd()))
}
