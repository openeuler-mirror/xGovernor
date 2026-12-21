use super::*;
use std::path::{Path, PathBuf};

pub(super) const BOOTSTRAP: &str = "io.xgovernor.bootstrap";
pub(super) const BOOTSTRAP_USER: &str = "0:0";
pub(super) const MOUNTED_SCRIPT: &str = "/opt/xgovernor-bootstrap/bootstrap.py";
const MOUNTED_HELPER: &str = "/opt/xgovernor-bootstrap/helper.py";
const BOOTSTRAP_FILES: [(&str, &str); 3] = [
    ("bootstrap.py", MOUNTED_SCRIPT),
    ("helper.py", MOUNTED_HELPER),
    (
        "command_tree.py",
        "/opt/xgovernor-bootstrap/command_tree.py",
    ),
];

pub(super) fn deployment_bootstrap_dir() -> Result<PathBuf, ProviderControlError> {
    let root = if let Some(value) = std::env::var_os("XGOVERNOR_DOCKER_BOOTSTRAP_DIR") {
        PathBuf::from(value)
    } else {
        let executable = std::env::current_exe().map_err(transport)?;
        executable
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| invalid("Docker bootstrap requires an installation prefix"))?
            .join("share/xgovernor/docker-bootstrap")
    };
    if !root.is_absolute() {
        return Err(invalid("XGOVERNOR_DOCKER_BOOTSTRAP_DIR must be absolute"));
    }
    Ok(root)
}

pub(super) fn mount_sources(
    root: &Path,
) -> Result<[(String, &'static str); 3], ProviderControlError> {
    let installed = root
        .canonicalize()
        .map_err(|_| invalid("Docker bootstrap files are missing from the installation prefix"))?;
    let source = |(name, target): (&str, &'static str)| {
        let path = installed.join(name);
        let metadata = path.symlink_metadata().map_err(|_| {
            invalid("Docker bootstrap files are missing from the installation prefix")
        })?;
        if !metadata.is_file() {
            return Err(invalid("Docker bootstrap requires installed regular files"));
        }
        let path = path
            .to_str()
            .filter(|path| !path.contains([',', '"', '\n', '\r']))
            .ok_or_else(|| invalid("invalid Docker bootstrap installation path"))?;
        Ok((path.to_owned(), target))
    };
    let [bootstrap, helper, command_tree] = BOOTSTRAP_FILES;
    Ok([source(bootstrap)?, source(helper)?, source(command_tree)?])
}

pub(super) fn valid_mounts(mounts: &Value, expected: &[(String, &str)]) -> bool {
    mounts.as_array().is_some_and(|mounts| {
        mounts.len() == expected.len()
            && expected.iter().all(|(source, target)| {
                mounts.iter().any(|mount| {
                    mount["Type"] == "bind"
                        && mount["Source"] == source.as_str()
                        && mount["Destination"] == *target
                        && mount["RW"] == false
                        && mount["Propagation"] == "rprivate"
                })
            })
    })
}

pub(super) fn bootstrapped(value: &Value) -> bool {
    matches!(
        value["Config"]["Labels"][BOOTSTRAP].as_str(),
        Some("v1" | "v2" | "v3")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn bootstrap_mounts_allow_only_two_read_only_installed_files() {
        let prefix = tempfile::tempdir().unwrap();
        for (name, _) in BOOTSTRAP_FILES {
            std::fs::write(prefix.path().join(name), "# packaged fixture").unwrap();
        }
        let sources = mount_sources(prefix.path()).unwrap();
        let mut inspect = serde_json::json!(sources
            .iter()
            .map(|(source, destination)| {
                serde_json::json!({"Type":"bind","Source":source,"Destination":destination,
                "RW":false,"Propagation":"rprivate"})
            })
            .collect::<Vec<_>>());
        assert!(valid_mounts(&inspect, &sources));
        inspect[0]["RW"] = serde_json::json!(true);
        assert!(!valid_mounts(&inspect, &sources));
        inspect[0]["RW"] = serde_json::json!(false);
        inspect[0]["Source"] = serde_json::json!("/other/source");
        assert!(!valid_mounts(&inspect, &sources));

        let path = prefix.path().join("helper.py");
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink("bootstrap.py", path).unwrap();
        assert!(mount_sources(prefix.path()).is_err());
    }

    #[tokio::test]
    async fn bootstrap_executes_the_installed_script_without_stdin() {
        let scratch = tempfile::tempdir().unwrap();
        let cli = scratch.path().join("docker");
        std::fs::write(
            &cli,
            r#"#!/bin/sh
case "$*" in
    *"/bin/sh -c"*) printf /usr/bin/python3 ;;
    *)
        printf '%s\n' "$*" >> "${0%/*}/calls"
        wc -c >> "${0%/*}/bytes"
        case "$*" in *"missing"*) echo "initializer missing" >&2; exit 2;; esac
        ;;
esac
"#,
        )
        .unwrap();
        std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o700)).unwrap();
        let provider = DockerProvider::new(DockerConfig {
            executable: cli.to_string_lossy().into_owned(),
            socket: "/var/run/docker.sock".into(),
            deployment: "test".into(),
            image: "test".into(),
            tool_user: "1000:1000".into(),
            limits: Default::default(),
            state_dir: scratch.path().join("state"),
        })
        .unwrap();
        provider
            .bootstrap_container("valid", "/testbed")
            .await
            .unwrap();
        assert!(provider
            .bootstrap_container("missing", "/testbed")
            .await
            .is_err());
        let calls = std::fs::read_to_string(scratch.path().join("calls")).unwrap();
        assert_eq!(calls.lines().count(), 2);
        // The configured tool user is handed to the script as its second argument.
        assert!(calls.lines().all(|line| line.ends_with(
            "/usr/bin/python3 -I /opt/xgovernor-bootstrap/bootstrap.py /testbed 1000:1000"
        )));
        assert_eq!(
            std::fs::read_to_string(scratch.path().join("bytes")).unwrap(),
            "0\n0\n"
        );
    }
}

impl DockerProvider {
    pub(super) async fn bootstrap_container(
        &self,
        name: &str,
        workspace: &str,
    ) -> Result<(), ProviderControlError> {
        // A root container spec lets Docker exec inherit the configured CHOWN.
        // Tool execs always select the unprivileged user explicitly.
        let probe = self.config.checked(args(&[
            "exec", "--user", BOOTSTRAP_USER, "--workdir", "/", name, "/bin/sh", "-c",
            "for p in /usr/local/bin/python3 /usr/bin/python3 /opt/miniconda3/bin/python; do if test -x \"$p\" && \"$p\" -I -c 'import sys; assert sys.version_info >= (3, 11)' 2>/dev/null; then printf '%s' \"$p\"; exit 0; fi; done; echo 'Docker bootstrap requires Python 3.11+ in the image' >&2; exit 1",
        ])).await?;
        let python = String::from_utf8(probe.stdout).map_err(transport)?;
        if !matches!(
            python.as_str(),
            "/usr/local/bin/python3" | "/usr/bin/python3" | "/opt/miniconda3/bin/python"
        ) {
            return Err(invalid("invalid bootstrap Python interpreter"));
        }
        // The bundled script defaults to the stock owner; pass the configured
        // tool user so an image owned by another uid keeps that owner.
        let output = self
            .config
            .run(
                &args(&[
                    "exec",
                    "--user",
                    BOOTSTRAP_USER,
                    "--workdir",
                    "/",
                    name,
                    &python,
                    "-I",
                    MOUNTED_SCRIPT,
                    workspace,
                    &self.config.tool_user,
                ]),
                None,
                300_000,
            )
            .await?;
        if !output.status.success() {
            return Err(transport(format!(
                "Docker bootstrap failed: {}",
                String::from_utf8_lossy(&output.stderr)
            )));
        }
        Ok(())
    }
}
