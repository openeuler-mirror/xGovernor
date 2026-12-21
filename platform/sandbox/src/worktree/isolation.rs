//! Per-command Linux mount namespace for a single worktree.
use std::path::{Path, PathBuf};
use std::process::Command;

use super::{ensure_directory, failure, invalid, io, overlaps, Result};

pub(super) const PYTHON: &str = "/usr/bin/python3";
pub(super) const HOST_PATH: &str = "/usr/bin:/bin";
pub(super) const TMP: &str = "/tmp";
pub(super) const BWRAP: &str = "/usr/bin/bwrap";
const HOME: &str = "/home/xg";

// Mount certificate stores separately from private keys.
const SYSTEM: &[&str] = &[
    "/usr",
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

pub(super) struct Bwrap {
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

impl Bwrap {
    pub(super) fn new(runs: &Path, protected: &[PathBuf]) -> Result<Self> {
        let mut paths = protected
            .iter()
            .map(|path| path.canonicalize().map_err(io))
            .collect::<Result<Vec<_>>>()?;
        let host_home = std::env::home_dir()
            .map(existing_path)
            .transpose()?
            .flatten();
        let mut host_roots = Vec::new();
        if let Some(home) = &host_home {
            host_roots.push(home.clone());
            for name in [".xgovernor", ".config/xg-go"] {
                host_roots.extend(existing_path(home.join(name))?);
            }
            for name in [
                ".config/xg-go/credentials",
                ".ssh",
                ".aws",
                ".gnupg",
                ".config/xiaoo",
                ".config/opencode",
            ] {
                paths.extend(existing_path(home.join(name))?);
            }
        }
        if let Some(data) = std::env::var_os("XGOVERNOR_DATA_DIR") {
            host_roots.extend(existing_path(data.into())?);
        }
        let runs = runs.canonicalize().map_err(io)?;
        if host_roots.contains(&runs) {
            return Err(invalid(
                "runs directory must be separate from host data and configuration roots",
            ));
        }
        Ok(Self {
            runs,
            protected: paths,
            host_home,
            host_roots,
        })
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
        for (index, mount) in mounts.iter().enumerate() {
            let Mount {
                source,
                target,
                kind,
            } = mount;
            let exposes_host = *kind != Kind::Private
                && (overlaps(source, &self.runs)
                    || self.host_roots.iter().any(|path| overlaps(source, path)));
            if exposes_host
                || self.protected.iter().any(|path| overlaps(source, path))
                || ["/dev", "/proc"]
                    .iter()
                    .any(|p| overlaps(target, Path::new(p)))
            {
                return Err(invalid(format!(
                    "protected worktree mount: {}",
                    source.display()
                )));
            }
            for other in &mounts[..index] {
                let nested_tmp =
                    other.target == Path::new(TMP) && target == root && target != Path::new(TMP);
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
        if let Ok(relative) = root.strip_prefix(TMP) {
            let mut dir = tmp;
            for component in relative {
                dir.push(component);
                ensure_directory(&dir)?;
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
                Kind::ReadOnly => "--ro-bind",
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
