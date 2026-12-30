//! Resolve link text against the tree that will be restored. Never ask the
//! kernel to follow a symlink, or pass it a parent component.
use super::{
    baseline::descend, check_path, check_repository_boundary, directory, invalid, io,
    EnvironmentEntry as Entry, EnvironmentRoots, ProtectedFiles, Result,
};
use rustix::fs::{readlinkat, statat, AtFlags, FileType};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};

pub(super) type Checkout = BTreeMap<PathBuf, Entry>;

pub(super) fn captured(
    workspace: &File,
    roots: &EnvironmentRoots,
    entries: &BTreeMap<PathBuf, Entry>,
    protected: Option<&ProtectedFiles>,
) -> Result<Checkout> {
    // Materializing a present root also creates its parent directories.
    let parents: BTreeSet<_> = roots
        .0
        .iter()
        .filter(|root| entries.contains_key(*root))
        .flat_map(|root| root.ancestors().skip(1))
        .collect();
    let mut checkout = Checkout::new();
    for (link, entry) in entries {
        let Entry::Symlink(target) = entry else {
            continue;
        };
        validate(link, target, |path| {
            if let Some(entry) = entries.get(path) {
                return Ok(entry.clone());
            }
            if path.ancestors().any(|p| roots.contains(p)) {
                return Err(invalid("dangling environment symlink"));
            }
            if parents.contains(path) {
                return Ok(Entry::Directory);
            }
            if let Some(entry) = checkout.get(path) {
                return Ok(entry.clone());
            }
            let entry = read_entry(workspace, path, protected)?;
            checkout.insert(path.to_owned(), entry.clone());
            Ok(entry)
        })?;
    }
    Ok(checkout)
}

// A replacement can redirect an unchanged link. Recheck the complete tree
// after both the baseline and any changes have been materialized.
pub(super) fn restored(workspace: &File, links: &[PathBuf]) -> Result<()> {
    for path in links {
        let Entry::Symlink(target) = read_entry(workspace, path, None)? else {
            return Err(invalid("expected restored environment symlink"));
        };
        validate(path, &target, |path| read_entry(workspace, path, None))?;
    }
    Ok(())
}

fn read_entry(workspace: &File, path: &Path, protected: Option<&ProtectedFiles>) -> Result<Entry> {
    let parent = descend(workspace, path.parent().unwrap(), false)?;
    let name = path.file_name().unwrap();
    let stat = statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|_| invalid("cannot resolve environment symlink"))?;
    if let Some(protected) = protected {
        protected.check(&stat)?;
    }
    let kind = FileType::from_raw_mode(stat.st_mode);
    check_path(path, kind.is_dir())?;
    match kind {
        FileType::Directory => {
            check_repository_boundary(&directory(&parent, Path::new(name))?)?;
            Ok(Entry::Directory)
        }
        FileType::RegularFile => Ok(Entry::File {
            bytes: stat.st_size as u64,
        }),
        FileType::Symlink => Ok(Entry::Symlink(
            readlinkat(&parent, name, Vec::new())
                .map_err(io)?
                .into_string()
                .map_err(|_| invalid("invalid environment symlink encoding"))?,
        )),
        _ => Err(invalid("unsupported environment symlink target")),
    }
}

fn validate(
    link: &Path,
    target: &str,
    mut lookup: impl FnMut(&Path) -> Result<Entry>,
) -> Result<()> {
    let mut path = link.parent().unwrap().to_owned();
    resolve(&mut path, target, &mut 40, &mut lookup)?;
    if link.starts_with(path) {
        return Err(invalid("cyclic environment symlink"));
    }
    Ok(())
}

// Process '..' after expanding any preceding links. The remaining depth is
// shared across the entire walk, including links in intermediate components.
fn resolve(
    path: &mut PathBuf,
    target: &str,
    remaining: &mut usize,
    lookup: &mut impl FnMut(&Path) -> Result<Entry>,
) -> Result<bool> {
    if target.starts_with('/') {
        return Err(invalid("absolute environment symlink"));
    }
    *remaining = remaining
        .checked_sub(1)
        .ok_or_else(|| invalid("cyclic or too deep environment symlink"))?;
    let mut directory = true;
    for part in target.split('/') {
        if !directory {
            return Err(invalid("invalid environment symlink ancestor"));
        }
        match part {
            "" | "." => continue,
            ".." => {
                if !path.pop() {
                    return Err(invalid("environment symlink leaves workspace"));
                }
            }
            name if name.eq_ignore_ascii_case(".git") => {
                return Err(invalid("private path in environment"))
            }
            name => {
                path.push(name);
                directory = match lookup(path)? {
                    Entry::Directory => true,
                    Entry::File { .. } => false,
                    Entry::Symlink(next) => {
                        path.pop();
                        resolve(path, &next, remaining, lookup)?
                    }
                };
            }
        }
    }
    Ok(directory)
}
