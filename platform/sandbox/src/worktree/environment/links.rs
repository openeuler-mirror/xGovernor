//! Resolve link text against the tree that will be restored. Never ask the
//! kernel to follow a symlink, or pass it a parent component.
use super::{
    baseline::descend, check_entry, check_path, check_repository_boundary, directory, invalid, io,
    Bwrap, Checkout, EnvironmentEntry as Entry, EnvironmentRoots, ProtectedFiles, Result,
};
use crate::worktree::git::Repository;
use rustix::fs::{readlinkat, statat, unlinkat, AtFlags, FileType, CWD};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};

pub(super) fn captured(
    workspace: &File,
    roots: &EnvironmentRoots,
    entries: &BTreeMap<PathBuf, Entry>,
    protected: Option<&ProtectedFiles>,
    bwrap: Option<&Bwrap>,
) -> Result<Checkout> {
    // Materializing a present root also creates its parent directories.
    let parents: BTreeSet<_> = roots
        .0
        .iter()
        .filter(|root| entries.contains_key(*root))
        .flat_map(|root| root.ancestors().skip(1))
        .collect();
    let mut checkout = Checkout::new();
    let removed = BTreeSet::new();
    for (link, entry) in entries {
        let Entry::Symlink(target) = entry else {
            continue;
        };
        validate(link, target, bwrap, &removed, |path| {
            if let Some(entry) = entries.get(path) {
                return Ok(Some(entry.clone()));
            }
            if roots.root_of(path).is_some() {
                return Err(invalid("dangling environment symlink"));
            }
            if parents.contains(path) {
                return Ok(Some(Entry::Directory));
            }
            if let Some((entry, _)) = checkout.get(path) {
                return Ok(entry.clone());
            }
            let entry = read_entry(workspace, path, protected, false)?
                .ok_or_else(|| invalid("dangling checkout target"))?;
            checkout.insert(path.to_owned(), (Some(entry.clone()), roots.location(link)));
            Ok(Some(entry))
        })
        .map_err(roots.context(link))?;
    }
    Ok(checkout)
}

// Resolve all links before omitting any of them, so dependent links see
// the same tree. Only independent evaluation may omit a deleted source.
pub(super) fn restored(
    workspace: &File,
    links: &[PathBuf],
    roots: &EnvironmentRoots,
    bwrap: Option<&Bwrap>,
    original: Option<(&Repository, &str, &str)>,
) -> Result<()> {
    if links.is_empty() {
        return Ok(());
    }
    let removed = match original {
        Some((repo, base, candidate)) if base != candidate => {
            repo.removed_directories(base, candidate)?
        }
        _ => BTreeSet::new(),
    };
    let mut omitted = Vec::new();
    let mut verify = Checkout::new();
    for link in links {
        let mut source = Checkout::new();
        let mut check = || {
            let Some(Entry::Symlink(target)) = read_entry(workspace, link, None, true)? else {
                return Err(invalid("expected restored environment symlink"));
            };
            validate(link, &target, bwrap, &removed, |path| {
                let asset = roots.root_of(path).is_some();
                let entry = read_entry(workspace, path, None, asset)?;
                if entry.is_none() && (asset || original.is_none()) {
                    return Err(invalid("dangling environment symlink"));
                }
                if original.is_some() && !asset && matches!(entry, None | Some(Entry::Symlink(_))) {
                    source.insert(path.to_owned(), (entry.clone(), roots.location(link)));
                }
                Ok(entry)
            })
        };
        if check().map_err(roots.context(link))? == Destination::Missing {
            verify.extend(source);
            omitted.push(link);
        }
    }
    if let Some((repo, commit, _)) = original {
        repo.verify_link_paths(commit, verify)?;
        for link in omitted {
            let parent = descend(workspace, link.parent().unwrap(), false)?;
            unlinkat(&parent, link.file_name().unwrap(), AtFlags::empty())
                .map_err(io)
                .map_err(roots.context(link))?;
            tracing::warn!(path = %roots.location(link), "omitted baseline link to removed checkout target");
        }
    }
    Ok(())
}

fn read_entry(
    workspace: &File,
    path: &Path,
    protected: Option<&ProtectedFiles>,
    asset: bool,
) -> Result<Option<Entry>> {
    let parent = descend(workspace, path.parent().unwrap(), false)?;
    let name = path.file_name().unwrap();
    let stat = match statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(_) => return Err(invalid("cannot resolve environment symlink")),
    };
    if let Some(protected) = protected {
        protected.check(&stat)?;
    }
    let kind = FileType::from_raw_mode(stat.st_mode);
    if asset {
        check_entry(path, kind)?;
    } else {
        check_path(path, kind.is_dir())?;
    }
    Ok(Some(match kind {
        FileType::Directory => {
            check_repository_boundary(&directory(&parent, Path::new(name))?)?;
            Entry::Directory
        }
        FileType::RegularFile => Entry::File {
            bytes: stat.st_size as u64,
        },
        FileType::Symlink => {
            let target = readlinkat(&parent, name, Vec::new())
                .map_err(io)?
                .into_string()
                .map_err(|_| invalid("invalid environment symlink encoding"))?;
            if !asset && target.starts_with('/') {
                return Err(invalid("absolute checkout symlink"));
            }
            Entry::Symlink(target)
        }
        _ => return Err(invalid("unsupported environment symlink target")),
    }))
}

#[derive(PartialEq)]
enum Destination {
    Directory,
    File,
    Tool,
    Missing,
}

fn validate(
    link: &Path,
    target: &str,
    bwrap: Option<&Bwrap>,
    removed: &BTreeSet<PathBuf>,
    mut lookup: impl FnMut(&Path) -> Result<Option<Entry>>,
) -> Result<Destination> {
    let mut path = link.parent().unwrap().to_owned();
    let dest = resolve(&mut path, target, &mut 40, bwrap, removed, &mut lookup)?;
    if dest == Destination::Directory && link.starts_with(&path) {
        return Err(invalid("cyclic environment symlink"));
    }
    // A recreated parent may still lead to an installed child. Only omit
    // the link when it names the deleted package directory itself.
    if dest == Destination::Directory && removed.contains(&path) {
        return Ok(Destination::Missing);
    }
    Ok(dest)
}

fn follow(remaining: &mut usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(1)
        .ok_or_else(|| invalid("cyclic or too deep environment symlink"))?;
    Ok(())
}

// Process '..' after expanding preceding links, with one shared depth budget.
fn resolve(
    path: &mut PathBuf,
    target: &str,
    remaining: &mut usize,
    bwrap: Option<&Bwrap>,
    removed: &BTreeSet<PathBuf>,
    lookup: &mut impl FnMut(&Path) -> Result<Option<Entry>>,
) -> Result<Destination> {
    follow(remaining)?;
    if target.starts_with('/') {
        return tool(target, bwrap, remaining);
    }
    let mut dest = Destination::Directory;
    for part in target.split('/') {
        if dest == Destination::File && removed.contains(path.as_path()) {
            // The candidate replaced a source directory with a regular file.
            // A link ending at the file is valid, but its children are gone.
            return Ok(Destination::Missing);
        }
        if dest != Destination::Directory {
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
                dest = match lookup(path)? {
                    None => return Ok(Destination::Missing),
                    Some(Entry::Directory) => Destination::Directory,
                    Some(Entry::File { .. }) => Destination::File,
                    Some(Entry::Symlink(next)) => {
                        path.pop();
                        let result = resolve(path, &next, remaining, bwrap, removed, lookup)?;
                        // A link removed at the end of this pass must not
                        // leave a dangling chain through a recreated parent.
                        if result == Destination::Missing
                            || (result == Destination::Directory
                                && removed.contains(path.as_path()))
                        {
                            return Ok(Destination::Missing);
                        }
                        result
                    }
                };
            }
        }
    }
    Ok(dest)
}

// Only executable leaves are eligible. A system interpreter often names
// a versioned sibling. Directory redirects and cross-mount hops are ambiguous.
fn tool(target: &str, bwrap: Option<&Bwrap>, remaining: &mut usize) -> Result<Destination> {
    let denied = || {
        invalid("absolute environment symlink requires a bwrap read-only executable; mount an external venv with read_only_paths")
    };
    let policy = bwrap.ok_or_else(denied)?;
    let mut path = PathBuf::from(target);
    if target[1..].split('/').any(|s| matches!(s, "" | "." | "..")) || !policy.allows_tool(&path) {
        return Err(denied());
    }
    let mut dir = directory(CWD, Path::new("/"))?;
    let mut prefix = PathBuf::from("/");
    for part in path.parent().unwrap().iter().skip(1) {
        if part == "credentials" {
            return Err(denied());
        }
        prefix.push(part);
        check_path(&prefix, true).map_err(|_| denied())?;
        dir = directory(&dir, Path::new(part)).map_err(|_| denied())?;
    }
    loop {
        if !policy.allows_tool(&path) {
            return Err(denied());
        }
        check_path(&path, false).map_err(|_| denied())?;
        let name = path.file_name().ok_or_else(denied)?;
        let stat = statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(|_| denied())?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile if stat.st_mode & 0o111 != 0 => {
                if policy.protected_alias(&stat).map_err(|_| denied())? {
                    return Err(denied());
                }
                return Ok(Destination::Tool);
            }
            FileType::Symlink => {
                follow(remaining)?;
                let next = readlinkat(&dir, name, Vec::new())
                    .map_err(|_| denied())?
                    .into_string()
                    .map_err(|_| denied())?;
                if next.contains('/') || matches!(next.as_str(), "" | "." | "..") {
                    return Err(denied());
                }
                path.set_file_name(next);
            }
            _ => return Err(denied()),
        }
    }
}
