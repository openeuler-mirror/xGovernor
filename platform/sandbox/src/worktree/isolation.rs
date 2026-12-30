//! Per-command Linux mount namespace for a single worktree.
use std::path::{Path, PathBuf};
use std::process::Command;

use super::{ensure_directory, failure, invalid, io, overlaps, Result, WorktreeIsolation};

pub(super) const PYTHON: &str = "/usr/bin/python3";
pub(super) const HOST_PATH: &str = "/usr/bin:/bin";
pub(super) const TMP: &str = "/tmp";
pub(super) const BWRAP: &str = "/usr/bin/bwrap";
const HOME: &str = "/home/xg";

const TOOLCHAIN: &str = "/usr";

// Mount certificate stores separately from private keys.
const SYSTEM: &[&str] = &[
    TOOLCHAIN,
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/etc/alternatives",
    "/etc/ld.so.cache",
    "/etc/ld.so.conf",
    "/etc/ld.so.conf.d",
    "/etc/pki/ca-trust",
    "/etc/pki/tls/certs",
    "/etc/pki/tls/cert.pem",
    "/etc/pki/tls/openssl.cnf",
    "/etc/ssl/certs",
    "/etc/ssl/openssl.cnf",
    "/etc/ca-certificates",
    "/etc/nsswitch.conf",
    "/etc/hosts",
    "/etc/passwd",
    "/etc/group",
    "/etc/localtime",
    "/etc/resolv.conf",
    "/var/lib/rpm",
    "/var/lib/dpkg",
];

impl WorktreeIsolation {
    pub fn validate_read_only_paths(self, paths: &[PathBuf]) -> Result<()> {
        if self == Self::None && !paths.is_empty() {
            return Err(invalid("worktree.read_only_paths requires bwrap isolation"));
        }
        Ok(())
    }

    pub fn resolve_read_only_paths(self, paths: &[PathBuf]) -> Result<Vec<PathBuf>> {
        self.validate_read_only_paths(paths)?;
        paths
            .iter()
            .map(|path| {
                let expanded = match path.strip_prefix("~") {
                    Ok(rest) => std::env::home_dir()
                        .ok_or_else(|| invalid("read_only_paths: cannot resolve HOME"))?
                        .join(rest),
                    Err(_) => path.clone(),
                };
                if !expanded.is_absolute() {
                    return Err(invalid(
                        "read_only_paths requires absolute paths or ~/ paths",
                    ));
                }
                expanded
                    .canonicalize()
                    .map_err(|e| invalid(format!("read_only_paths: {}: {e}", path.display())))
            })
            .collect()
    }
}

pub(super) struct Bwrap {
    read_only: Vec<PathBuf>,
    protected_dirs: Vec<PathBuf>,
    runs: PathBuf,
    pub(super) host_home: Option<PathBuf>,
    host_roots: Vec<PathBuf>,
    protected: Vec<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    ReadOnly,
    PackageDatabase,
    Alias,
    Private,
    External,
}

struct Mount {
    kind: Kind,
    source: PathBuf,
    target: PathBuf,
}

fn argument(path: &Path) -> Result<String> {
    path.to_str()
        .map(String::from)
        .ok_or_else(|| invalid("non-UTF-8 worktree mount path"))
}

fn system_mounts() -> Result<Vec<Mount>> {
    let mut mounts = Vec::new();
    let mut aliases = Vec::new();
    for &name in SYSTEM {
        let target = Path::new(name);
        if !target.try_exists().map_err(io)? {
            continue;
        }
        let source = target.canonicalize().map_err(io)?;
        if source != target {
            aliases.push(Mount {
                kind: Kind::Alias,
                source,
                target: target.into(),
            });
        } else {
            mounts.push(Mount {
                kind: if name.starts_with("/var/lib/") {
                    Kind::PackageDatabase
                } else {
                    Kind::ReadOnly
                },
                source,
                target: target.into(),
            });
        }
    }
    // Recreate merged-/usr links only into the verified read-only view.
    for alias in &aliases {
        if mounts.iter().any(|m| alias.source.starts_with(&m.source)) {
            continue;
        }
        if alias.target != Path::new("/etc/resolv.conf")
            || !alias.source.starts_with("/run")
            || !alias.source.is_file()
        {
            return Err(invalid(format!(
                "unexpected system mount alias: {}",
                alias.target.display()
            )));
        }
        mounts.push(Mount {
            kind: Kind::ReadOnly,
            source: alias.source.clone(),
            target: alias.source.clone(),
        });
    }
    mounts.extend(aliases);
    Ok(mounts)
}

fn existing_path(path: PathBuf) -> Result<Option<PathBuf>> {
    if path.try_exists().map_err(io)? {
        Ok(Some(path.canonicalize().map_err(io)?))
    } else {
        Ok(None)
    }
}

// A configured credential directory may not exist until its first use.
// Resolve the existing prefix so its ancestors cannot be exposed in advance.
pub(super) fn protected_directory(path: &Path) -> Result<PathBuf> {
    for parent in path.ancestors() {
        if let Some(root) = existing_path(parent.into())? {
            return Ok(root.join(path.strip_prefix(parent).unwrap()));
        }
    }
    Err(invalid("missing protected directory root"))
}

impl Bwrap {
    pub(super) fn new(runs: &Path, protected: &[PathBuf], read_only: &[PathBuf]) -> Result<Self> {
        let mut paths = Vec::new();
        let mut protected_dirs = Vec::new();
        for path in protected {
            let resolved = existing_path(path.clone())?;
            // Protect siblings of both a configured file and its symlink target.
            if !read_only.is_empty() && !path.is_dir() {
                for parent in [Some(path), resolved.as_ref()]
                    .into_iter()
                    .flatten()
                    .filter_map(|p| p.parent())
                {
                    protected_dirs.push(protected_directory(parent)?);
                }
            }
            paths.extend(resolved);
        }
        if !read_only.is_empty() {
            if let Some(cargo) = std::env::var_os("CARGO_HOME").filter(|v| !v.is_empty()) {
                protected_dirs.push(protected_directory(
                    &std::path::absolute(cargo).map_err(io)?,
                )?);
            }
        }
        let host_home = std::env::home_dir()
            .map(existing_path)
            .transpose()?
            .flatten();
        let mut host_roots = Vec::new();
        if let Some(home) = &host_home {
            if !read_only.is_empty() {
                for name in [".cargo", ".netrc", ".docker"] {
                    protected_dirs.push(protected_directory(&home.join(name))?);
                }
            }
            host_roots.push(protected_directory(&home.join(".xgovernor"))?);
            for name in [".ssh", ".aws", ".gnupg"] {
                paths.push(protected_directory(&home.join(name))?);
            }
        }
        // Some clients still use HOME even when another client honors XDG.
        let roots = |variable: &str, default: &str| {
            host_home
                .as_ref()
                .map(|home| home.join(default))
                .into_iter()
                .chain(
                    std::env::var_os(variable)
                        .map(PathBuf::from)
                        .filter(|path| path.is_absolute()),
                )
        };
        for config in roots("XDG_CONFIG_HOME", ".config") {
            host_roots.push(protected_directory(&config.join("xg-go"))?);
            for name in ["xg-go/credentials", "xiaoo", "opencode"] {
                paths.push(protected_directory(&config.join(name))?);
            }
        }
        for data in roots("XDG_DATA_HOME", ".local/share") {
            host_roots.push(protected_directory(&data.join("xg-go"))?);
            paths.push(protected_directory(&data.join("opencode"))?);
        }
        if let Some(data) = std::env::var_os("XGOVERNOR_DATA_DIR").filter(|v| !v.is_empty()) {
            host_roots.push(protected_directory(
                &std::path::absolute(data).map_err(io)?,
            )?);
        }
        let runs = runs.canonicalize().map_err(io)?;
        if host_roots.contains(&runs) || host_home.as_ref() == Some(&runs) {
            return Err(invalid(
                "runs directory must be separate from host data and configuration roots",
            ));
        }
        Ok(Self {
            runs,
            protected: paths,
            protected_dirs,
            read_only: read_only.to_vec(),
            host_home,
            host_roots,
        })
    }

    // Only the toolchain tree and explicitly authorized inputs are eligible.
    // Other system mounts include configuration, databases and runtime state.
    pub(super) fn allows_tool(&self, path: &Path) -> bool {
        (path.starts_with(TOOLCHAIN) || self.read_only.iter().any(|root| path.starts_with(root)))
            && !self
                .protected
                .iter()
                .chain(&self.protected_dirs)
                .chain(&self.host_roots)
                .any(|p| overlaps(path, p))
            && !overlaps(path, &self.runs)
    }

    pub(super) fn protected_alias(&self, stat: &rustix::fs::Stat) -> Result<bool> {
        use std::os::unix::fs::MetadataExt;
        for path in &self.protected {
            match path.metadata() {
                Ok(m) if (m.dev(), m.ino()) == (stat.st_dev as u64, stat.st_ino) => {
                    return Ok(true)
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io(e)),
            }
        }
        Ok(false)
    }

    pub(super) fn probe(&self, state: &Path) -> Result<()> {
        self.probe_with(state, Path::new(BWRAP))
    }

    pub(super) fn probe_with(&self, state: &Path, executable: &Path) -> Result<()> {
        let probe = tempfile::tempdir_in(state).map_err(io)?;
        let scratch = probe.path();
        let root = scratch.join("workspace");
        for dir in [&root, &scratch.join("tmp"), &scratch.join("home")] {
            ensure_directory(dir)?;
        }
        let args = self.arguments(&root, scratch, &root, vec![])?;
        let output = Command::new(executable)
            .env_clear()
            .env("PATH", HOST_PATH)
            .args(args)
            .arg("/bin/true")
            .output()
            .map_err(|e| failure(format!(
                "Cannot start {BWRAP}. Install bubblewrap or explicitly set worktree.isolation to \"none\" for trusted code: {e}"
            )))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let message = stderr.to_ascii_lowercase();
            let hint = if [
                "unknown option",
                "unrecognized option",
                "invalid option",
                "unknown argument",
                "unexpected argument",
            ]
            .iter()
            .any(|part| message.contains(part))
            {
                "Upgrade bubblewrap for --die-with-parent, --share-net and --remount-ro support."
            } else if [
                "namespace",
                "operation not permitted",
                "permission denied",
                "eperm",
                "userns",
            ]
            .iter()
            .any(|part| message.contains(part))
            {
                "Check user.max_user_namespaces, kernel.unprivileged_userns_clone and AppArmor userns policy. For trusted code only, explicitly set worktree.isolation to \"none\"."
            } else {
                "Check bubblewrap support and mount permissions."
            };
            return Err(failure(format!(
                "bubblewrap probe failed. {hint} {}",
                stderr.trim()
            )));
        }
        Ok(())
    }

    fn mounts(&self, root: &Path, scratch: &Path) -> Result<Vec<Mount>> {
        let mut mounts = system_mounts()?;
        let tmp = scratch.join("tmp");
        let home = scratch.join("home");
        for (path, target) in [
            (tmp.as_path(), Path::new(TMP)),
            (home.as_path(), Path::new(HOME)),
            (root, root),
        ] {
            let source = path.canonicalize().map_err(io)?;
            if source != path || !source.starts_with(&self.runs) || !source.is_dir() {
                return Err(invalid(format!(
                    "invalid private mount: {}",
                    path.display()
                )));
            }
            mounts.push(Mount {
                kind: Kind::Private,
                source,
                target: target.into(),
            });
        }
        for path in &self.read_only {
            // Recheck pinned names at exec as well as during the probe.
            if path.canonicalize().map_err(io)? != *path || !(path.is_file() || path.is_dir()) {
                return Err(invalid(format!(
                    "invalid read_only_paths entry: {}",
                    path.display()
                )));
            }
            mounts.push(Mount {
                kind: Kind::External,
                source: path.clone(),
                target: path.clone(),
            });
        }
        for (index, mount) in mounts.iter().enumerate() {
            let Mount {
                source,
                target,
                kind,
            } = mount;
            let exposes_host = *kind != Kind::Private
                && (overlaps(source, &self.runs)
                    || self.host_roots.iter().any(|path| overlaps(source, path))
                    || self.host_home.as_ref().is_some_and(|home| {
                        home.starts_with(source)
                            || (*kind != Kind::External && source.starts_with(home))
                    }));
            if *kind == Kind::External && self.protected_dirs.iter().any(|p| overlaps(source, p)) {
                return Err(invalid(format!(
                    "read_only_paths overlaps a configuration or credential directory: {}",
                    source.display()
                )));
            }
            if exposes_host
                || self.protected.iter().any(|path| overlaps(source, path))
                || ["/dev", "/proc", "/sys"]
                    .iter()
                    .any(|p| overlaps(target, Path::new(p)))
            {
                return Err(invalid(format!(
                    "protected worktree mount: {}",
                    source.display()
                )));
            }
            for other in &mounts[..index] {
                let nested_tmp = other.target == Path::new(TMP)
                    && (target == root || *kind == Kind::External)
                    && target != Path::new(TMP);
                if (overlaps(target, &other.target) && !nested_tmp)
                    || (*kind != Kind::Alias
                        && other.kind != Kind::Alias
                        && overlaps(source, &other.source))
                {
                    return Err(invalid(format!(
                        "conflicting worktree mount: {}",
                        target.display()
                    )));
                }
            }
        }
        // A previous command can leave arbitrary entries in the private /tmp.
        // Check every component, including the bind point, under the branch lock.
        for path in std::iter::once(root).chain(self.read_only.iter().map(PathBuf::as_path)) {
            if let Ok(relative) = path.strip_prefix(TMP) {
                let mut dir = tmp.clone();
                let target = tmp.join(relative);
                for component in relative {
                    dir.push(component);
                    if dir == target && path.is_file() {
                        match dir.symlink_metadata() {
                            Ok(meta) if meta.is_file() => {}
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                            _ => return Err(invalid("invalid private /tmp file mount point")),
                        }
                    } else {
                        ensure_directory(&dir)?;
                    }
                }
            }
        }
        Ok(mounts)
    }

    pub(super) fn arguments(
        &self,
        root: &Path,
        scratch: &Path,
        cwd: &Path,
        env: Vec<(String, String)>,
    ) -> Result<Vec<String>> {
        let mut args = vec![
            "--die-with-parent".into(),
            "--unshare-all".into(),
            "--share-net".into(),
        ];
        for mount in self.mounts(root, scratch)? {
            let flag = match mount.kind {
                Kind::ReadOnly | Kind::External => "--ro-bind",
                Kind::PackageDatabase => "--ro-bind-try",
                Kind::Alias => "--symlink",
                Kind::Private => "--bind",
            };
            args.extend([
                flag.into(),
                argument(&mount.source)?,
                argument(&mount.target)?,
            ]);
        }
        args.extend(
            [
                "--dev",
                "/dev",
                "--tmpfs",
                "/dev/shm",
                "--proc",
                "/proc",
                "--remount-ro",
                "/",
                "--clearenv",
                "--setenv",
                "PATH",
                HOST_PATH,
            ]
            .map(String::from),
        );
        for (key, value) in env {
            if key.is_empty() || key.contains('=') {
                return Err(invalid("invalid worktree environment variable name"));
            }
            args.extend(["--setenv".into(), key, value]);
        }
        args.extend(
            [
                "--setenv", "HOME", HOME, "--setenv", "TMPDIR", TMP, "--chdir",
            ]
            .map(String::from),
        );
        args.extend([argument(cwd)?, "--".into()]);
        Ok(args)
    }
}
