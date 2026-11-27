use super::*;

pub(super) const BOOTSTRAP: &str = "io.xgovernor.bootstrap";
pub(super) const BOOTSTRAP_USER: &str = "0:0";
pub(super) const TOOL_USER: &str = "10001:10001";

pub(super) fn bootstrapped(value: &Value) -> bool {
    matches!(
        value["Config"]["Labels"][BOOTSTRAP].as_str(),
        Some("v1" | "v2")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn bootstrap_executes_only_the_image_script_without_stdin() {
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
        assert!(calls.lines().all(|line| line
            .ends_with("/usr/bin/python3 -I /usr/local/lib/xgovernor/bootstrap.py /testbed")));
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
                    "/usr/local/lib/xgovernor/bootstrap.py",
                    workspace,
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
