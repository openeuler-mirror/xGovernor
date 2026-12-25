use async_trait::async_trait;
use platform_agent_acp::{run_standalone, STANDALONE_TIMEOUT};
use platform_agent_support::process::{
    create_private_dir, isolated_command, private_tempdir, run_probe, ControlledChild, ProcessGroup,
};
use platform_contracts_agent::{ExecutableIdentity, ExecutableProbe, RuntimeError};
use platform_deployment::paths::xg_go_data_dir;
use platform_execution::VersionRequirement;
use rustix::fs::{accessat, Access, AtFlags, CWD};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    fs::{DirBuilder, File, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

/// Minimum release supported for ACP and standalone session import/export.
pub const MIN_OPENCODE_VERSION: &str = "2.3.0";

pub struct OpenCodeAgent {
    executable: PathBuf,
    run_directory: Option<PathBuf>,
    wrapper: Option<PathBuf>,
    model: Option<ModelSelection>,
    providers: BTreeSet<String>,
    search_entries: Option<usize>,
}

struct ModelSelection {
    provider: String,
    id: String,
    variant: Option<String>,
}

impl ModelSelection {
    fn config_name(&self) -> String {
        let mut name = format!("{}/{}", self.provider, self.id);
        if let Some(variant) = &self.variant {
            name.push('#');
            name.push_str(variant);
        }
        name
    }
}

const RUNTIME_DIRECTORY_PREFIX: &str = "opencode-";

async fn private_runtime_directory(run: Option<&Path>) -> Result<tempfile::TempDir, RuntimeError> {
    let root = private_tempdir(RUNTIME_DIRECTORY_PREFIX, run)
        .map_err(|_| failure("Cannot create private runtime directory"))?;
    for name in [
        "workspace",
        "home",
        "xdg-config",
        "data",
        "cache",
        "state",
        "tmp",
    ] {
        create_private_dir(&root.path().join(name))
            .await
            .map_err(|_| failure("Cannot prepare private runtime directories"))?;
    }
    Ok(root)
}

fn private_opencode_command(executable: &Path, root: &Path) -> Command {
    // Even --version can initialize OpenCode's log and state directories.
    let mut command = isolated_command(
        executable,
        &root.join("workspace"),
        "/usr/local/bin:/usr/bin:/bin",
    );
    command
        .env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("xdg-config"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("TMPDIR", root.join("tmp"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

async fn lock_user_opencode(data_dir: &Path) -> Result<File, RuntimeError> {
    let directory = data_dir.join("opencode");
    let lock_error = || failure("Cannot lock user OpenCode configuration and credentials");
    tokio::task::spawn_blocking(move || {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)?;
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("auth.lock"))?;
        lock.lock()?;
        Ok::<_, std::io::Error>(lock)
    })
    .await
    .map_err(|_| lock_error())?
    .map_err(|_| lock_error())
}

async fn export_login(
    mut command: Command,
    provider: &str,
    deadline: Instant,
) -> Result<Vec<Value>, RuntimeError> {
    let message = format!("Cannot read OpenCode credentials for provider {provider}");
    let export_error = || failure(&message);
    let (status, output, stderr) = run_standalone(
        command.args(["auth", "export", provider, "--standalone"]),
        None,
        deadline,
    )
    .await?;
    if !status.success() {
        let line = stderr.lines().next().unwrap_or_default().trim();
        if line.is_empty() {
            return Err(export_error());
        }
        // Export can fail before returning the login values needed to redact stderr.
        let missing_integration = format!("Integration not found: {provider}");
        let diagnostic = if line == missing_integration
            || line == "Standalone server exited before reporting readiness"
        {
            line
        } else {
            "[redacted]"
        };
        return Err(failure(&format!("{message}: {diagnostic}")));
    }
    serde_json::from_slice(&output).map_err(|_| export_error())
}

fn key_credential(provider: &str, key: &str) -> Value {
    json!({
        "id": format!("cred_{}", uuid::Uuid::new_v4().simple()),
        "integrationID": provider,
        "label": "OpenCode configuration",
        "active": true,
        "value": {"type": "key", "key": key},
    })
}

async fn import_credentials(
    executable: &Path,
    root: &Path,
    data_dir: &Path,
    selected_provider: Option<&str>,
    providers: &BTreeSet<String>,
) -> Result<Option<PathBuf>, RuntimeError> {
    let user_command = || {
        // OpenCode expands configuration references with the caller's HOME and environment.
        let mut command = Command::new(executable);
        command
            .current_dir(root.join("workspace"))
            .env("OPENCODE_CONFIG_PROJECT_DISABLE", "1")
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("TMPDIR", root.join("tmp"));
        command
    };
    // Standalone reads share the user's OpenCode state across branches and xg-go workers.
    let account_lock = lock_user_opencode(data_dir).await?;
    let deadline = Instant::now() + STANDALONE_TIMEOUT;
    let (status, config, _) = run_standalone(
        user_command().args(["api", "GET", "/api/config", "--standalone"]),
        None,
        deadline,
    )
    .await?;
    let config_error = || failure("Cannot read OpenCode global configuration");
    if !status.success() {
        return Err(config_error());
    }
    let sources: Vec<Value> = serde_json::from_slice(&config).map_err(|_| config_error())?;
    let default_model = sources.iter().rev().find_map(|source| {
        Some((
            PathBuf::from(source["path"].as_str()?),
            source["info"]["model"]["providerID"].as_str()?.to_owned(),
        ))
    });
    let (config, provider) = if let Some(provider) = selected_provider {
        // A signed-in provider can be selected without any global default model.
        let path = sources.iter().rev().find_map(|source| {
            source["info"]["providers"].get(provider)?;
            source["path"].as_str().map(PathBuf::from)
        });
        (
            path.or_else(|| default_model.map(|(path, _)| path)),
            provider.to_owned(),
        )
    } else {
        let (path, provider) =
            default_model.ok_or_else(|| invalid("OpenCode has no default model configured"))?;
        (Some(path), provider)
    };

    let mut credentials = Vec::new();
    for provider in std::iter::once(&provider).chain(providers.iter().filter(|p| *p != &provider)) {
        if provider.is_empty() || provider.starts_with('-') {
            return Err(invalid("Invalid OpenCode provider"));
        }
        let login = export_login(user_command(), provider, deadline).await?;
        if !login.is_empty() {
            credentials.extend(login);
            continue;
        }
        let key = sources
            .iter()
            .rev()
            .find_map(|source| source["info"]["providers"][provider]["settings"]["apiKey"].as_str())
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                invalid(&format!(
                    "OpenCode has no credentials for provider {provider}. Sign in with /connect or set its apiKey in the OpenCode global configuration."
                ))
            })?;
        credentials.push(key_credential(provider, key));
    }
    drop(account_lock);
    let payload = Value::Array(credentials).to_string();

    let (status, _, _) = run_standalone(
        private_opencode_command(executable, root).args(["auth", "import", "--standalone"]),
        Some(payload.as_bytes()),
        deadline,
    )
    .await?;
    if !status.success() {
        return Err(failure(&format!(
            "Cannot import OpenCode credentials for provider {provider}"
        )));
    }
    Ok(config)
}

async fn probe_output_tail(mut pipe: impl AsyncRead + Unpin) -> std::io::Result<(Vec<u8>, bool)> {
    const CAPACITY: usize = 2048;
    let mut tail = Vec::with_capacity(CAPACITY);
    let mut chunk = [0; CAPACITY];
    let mut truncated = false;
    loop {
        let size = pipe.read(&mut chunk).await?;
        if size == 0 {
            return Ok((tail, truncated));
        }
        let discard = (tail.len() + size).saturating_sub(CAPACITY);
        if discard > 0 {
            tail.drain(..discard);
            truncated = true;
        }
        tail.extend_from_slice(&chunk[..size]);
    }
}

async fn read_opencode_version(
    executable: &Path,
    root: &Path,
    deadline: Instant,
) -> Result<String, RuntimeError> {
    let mut command = private_opencode_command(executable, root);
    let mut child =
        ControlledChild::spawn(command.arg("--version"), ProcessGroup::Own).map_err(|error| {
            failure(&format!(
                "Cannot launch OpenCode version probe ({}): check the configured executable",
                error.kind()
            ))
        })?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let result = run_probe(
        &mut child,
        deadline,
        async |child| {
            tokio::try_join!(
                child.wait(),
                probe_output_tail(stdout),
                probe_output_tail(stderr)
            )
        },
        ControlledChild::reap_probe,
    )
    .await?;
    let (status, (stdout, stdout_truncated), _) = result
        .map_err(|_| RuntimeError::DeadlineExceeded {
            message: "OpenCode version probe timed out".into(),
        })?
        .map_err(|error| {
            failure(&format!(
                "Cannot read OpenCode version probe result ({})",
                error.kind()
            ))
        })?;
    if !status.success() {
        return Err(failure("OpenCode version probe failed"));
    }
    let version = std::str::from_utf8(&stdout)
        .ok()
        .and_then(|output| output.trim().strip_prefix("opencode v"))
        .filter(|v| {
            !stdout_truncated
                && !v.is_empty()
                && v.len() <= 128
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
        })
        .ok_or_else(|| failure("Invalid OpenCode version response"))?;
    Ok(version.into())
}

fn failure(message: &str) -> RuntimeError {
    RuntimeError::WorkerUnavailable {
        message: message.into(),
        retryable: false,
    }
}
fn invalid(message: &str) -> RuntimeError {
    RuntimeError::InvalidRequest {
        code: "invalid_opencode_configuration".into(),
        message: message.into(),
    }
}
impl OpenCodeAgent {
    pub fn new(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            run_directory: None,
            wrapper: None,
            model: None,
            providers: BTreeSet::new(),
            search_entries: None,
        }
    }
    pub fn with_wrapper(mut self, path: PathBuf) -> Self {
        self.wrapper = Some(path);
        self
    }

    fn wrapper_executable(&self) -> Result<PathBuf, RuntimeError> {
        let wrapper = match &self.wrapper {
            Some(path) => path.clone(),
            None => std::env::current_exe()
                .map_err(|_| failure("Cannot locate xg-go"))?
                .with_file_name("xg-opencode-acp"),
        };
        if !wrapper.is_absolute()
            || !wrapper.is_file()
            || accessat(CWD, &wrapper, Access::EXEC_OK, AtFlags::EACCESS).is_err()
        {
            return Err(failure(
                "Cannot execute xg-opencode-acp. Check the xg-go installation.",
            ));
        }
        Ok(wrapper)
    }

    pub fn with_model(mut self, provider: &str, id: &str, variant: Option<&str>) -> Self {
        self.model = Some(ModelSelection {
            provider: provider.to_owned(),
            id: id.to_owned(),
            variant: variant.map(str::to_owned),
        });
        self
    }

    pub fn with_role_models<'a>(mut self, models: impl Iterator<Item = &'a str>) -> Self {
        self.providers = models
            .filter_map(|m| m.split_once('/'))
            .map(|(provider, _)| provider.to_owned())
            .collect();
        self
    }

    pub fn with_search_entries(mut self, limit: Option<usize>) -> Self {
        self.search_entries = limit;
        self
    }

    pub fn with_run_directory(mut self, directory: &Path) -> Self {
        self.run_directory = Some(directory.to_path_buf());
        self
    }

    /// Remove private runtime directories once the caller holds the run lock.
    pub fn reap_run_directory(directory: &Path) -> std::io::Result<usize> {
        use std::os::unix::fs::MetadataExt;

        let owner = directory.metadata()?.uid();
        let mut removed = 0;
        for entry in directory.read_dir()? {
            let entry = entry?;
            let name = entry.file_name();
            let owned_name = name
                .to_str()
                .and_then(|name| name.strip_prefix(RUNTIME_DIRECTORY_PREFIX))
                .is_some_and(|suffix| {
                    suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
                });
            if !owned_name {
                continue;
            }
            let metadata = entry.path().symlink_metadata()?;
            if metadata.is_dir() && metadata.uid() == owner && metadata.mode() & 0o777 == 0o700 {
                std::fs::remove_dir_all(entry.path())?;
                removed += 1;
            }
        }
        Ok(removed)
    }
}

#[async_trait]
impl platform_agent_acp::AcpAgent for OpenCodeAgent {
    fn kind(&self) -> &str {
        "opencode"
    }

    fn probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Ok(self)
    }

    fn model_error(data: &Value) -> platform_agent_acp::ModelError<'_> {
        let error = data.get("error").unwrap_or(data);
        let api = error.get("data").unwrap_or(error);
        let header = |name: &str| {
            api["responseHeaders"]
                .as_object()?
                .iter()
                .find_map(|(key, value)| {
                    if key.eq_ignore_ascii_case(name) {
                        value.as_str()
                    } else {
                        None
                    }
                })
        };
        platform_agent_acp::ModelError {
            status: api["statusCode"].as_u64(),
            timeout: error["name"] == "TimeoutError" || api["timedOut"] == true,
            request: api["requestId"]
                .as_str()
                .or_else(|| header("x-request-id"))
                .or_else(|| header("request-id")),
            retryable: api["isRetryable"].as_bool(),
        }
    }

    fn state_transfer(&self) -> Option<platform_agent_acp::AcpStateTransfer> {
        Some(platform_agent_acp::AcpStateTransfer::Standalone)
    }

    async fn prepare(
        &self,
        cwd: &Path,
        _: &str,
        backend: &str,
    ) -> Result<platform_agent_acp::AcpCommand, RuntimeError> {
        let wrapper = self.wrapper_executable()?;
        let executable = self.executable.clone();
        let root = private_runtime_directory(self.run_directory.as_deref()).await?;
        let xdg_data_home = std::env::var_os("XDG_DATA_HOME");
        let data_dir = xg_go_data_dir(
            xdg_data_home.as_deref().map(Path::new),
            std::env::home_dir().as_deref(),
        )
        .ok_or_else(|| failure("Cannot locate user data directory for the OpenCode lock"))?;
        let config = import_credentials(
            &executable,
            root.path(),
            &data_dir,
            self.model.as_ref().map(|model| model.provider.as_str()),
            &self.providers,
        )
        .await?;
        let model = self.model.as_ref().map(ModelSelection::config_name);
        let search_entries = self.search_entries;
        let remote = platform_execution::provider_policy(backend)
            .remote_workspace()
            .then(|| cwd.to_owned());
        // The wrapper binds a Unix socket, even when the run directory has a long path.
        let tmp = private_tempdir("xg-oc-", Some(Path::new("/tmp")))
            .map_err(|_| failure("Cannot prepare OpenCode temporary directory"))?;
        Ok(Box::new(move || {
            let mut command = private_opencode_command(&wrapper, root.path());
            if let Some(limit) = search_entries {
                command.env("XGOVERNOR_AGENT_SEARCH_ENTRIES", limit.to_string());
            }
            if let Some(cwd) = &remote {
                command.env("XG_OPENCODE_REMOTE_ROOT", cwd);
            }
            if let Some(path) = &config {
                command.env("OPENCODE_CONFIG", path);
            }
            if let Some(model) = &model {
                command.env(
                    "OPENCODE_CONFIG_CONTENT",
                    json!({"model": model}).to_string(),
                );
            }
            command
                .env("TMPDIR", tmp.path())
                .env("OPENCODE_EXECUTABLE", &executable);
            command
        }))
    }
}

#[async_trait]
impl ExecutableProbe for OpenCodeAgent {
    fn executable_path(&self) -> &Path {
        &self.executable
    }

    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let directory = private_runtime_directory(None).await?;
        let version = read_opencode_version(&self.executable, directory.path(), deadline).await?;
        if !VersionRequirement::AtLeast(MIN_OPENCODE_VERSION.into()).satisfied_by(&version) {
            return Err(RuntimeError::Conflict {
                code: "executable_version_mismatch".into(),
                message: format!("OpenCode {MIN_OPENCODE_VERSION} or later is required for ACP"),
            });
        }
        self.wrapper_executable()?;
        Ok(ExecutableIdentity {
            version,
            build_commit: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn probe_requires_supported_opencode_and_executable_wrapper() {
        let root = tempfile::tempdir().unwrap();
        let executable = root.path().join("opencode");
        let wrapper = root.path().join("xg-opencode-acp");
        let agent = OpenCodeAgent::new(&executable).with_wrapper(wrapper.clone());
        let deadline = || Instant::now() + platform_execution::EXECUTABLE_PROBE_TIMEOUT;
        let install = |version: &str| {
            std::fs::write(
                &executable,
                format!("#!/bin/sh\necho 'opencode v{version}'\n"),
            )
            .unwrap();
            std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        };
        install(MIN_OPENCODE_VERSION);
        assert!(matches!(
            agent.probe_executable(deadline()).await,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
        std::fs::write(&wrapper, "#!/bin/sh\n").unwrap();
        assert!(matches!(
            agent.probe_executable(deadline()).await,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            agent.probe_executable(deadline()).await.unwrap().version,
            MIN_OPENCODE_VERSION
        );
        install("2.2.6");
        assert!(matches!(
            agent.probe_executable(deadline()).await,
            Err(RuntimeError::Conflict { .. })
        ));
    }

    #[test]
    fn reap_removes_only_owned_runtime_directories() {
        let root = tempfile::tempdir().unwrap();
        let owned = private_tempdir(RUNTIME_DIRECTORY_PREFIX, Some(root.path()))
            .unwrap()
            .keep();
        let other = private_tempdir("unrelated-", Some(root.path()))
            .unwrap()
            .keep();
        let link = root.path().join("opencode-abc123");
        std::os::unix::fs::symlink(&other, &link).unwrap();
        assert_eq!(OpenCodeAgent::reap_run_directory(root.path()).unwrap(), 1);
        assert!(!owned.exists());
        assert!(other.is_dir());
        assert!(link.is_symlink());
    }

    #[test]
    fn message_model_is_optional_and_keeps_the_variant() {
        let agent = OpenCodeAgent::new("opencode");
        assert!(agent.model.is_none());
        let first = agent.with_model("one", "family/alpha", Some("high"));
        let second = OpenCodeAgent::new("opencode").with_model("two", "beta", None);
        assert_eq!(first.model.unwrap().config_name(), "one/family/alpha#high");
        assert_eq!(second.model.unwrap().config_name(), "two/beta");
    }

    async fn imported(selected: Option<&str>, model: &str) -> Result<Value, RuntimeError> {
        let account = tempfile::tempdir().unwrap();
        let command = account.path().join("fake-opencode");
        std::fs::write(&command, r#"#!/bin/sh
set -eu
case "$1 $2" in
  "api GET")
    echo '[{"path":"opencode.json","info":{"model":{"providerID":"primary"},"providers":{"primary":{"settings":{"apiKey":"unused"}},"secondary":{"settings":{"apiKey":"config-key"}}}}}]' ;;
  "auth export")
    if [ "$3" = primary ]; then
      echo '[{"id":"cred_login","integrationID":"primary","active":true,"value":{"type":"key","key":"login-key"}}]'
    else
      echo '[]'
    fi ;;
  "auth import") cat > "$HOME/imported.json" ;;
  *) exit 1 ;;
esac
"#).unwrap();
        std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o700)).unwrap();
        let agent = OpenCodeAgent::new(&command).with_role_models([model].into_iter());
        let root = private_runtime_directory(None).await?;
        import_credentials(
            &command,
            root.path(),
            account.path(),
            selected,
            &agent.providers,
        )
        .await?;
        let payload = std::fs::read(root.path().join("home/imported.json")).unwrap();
        Ok(serde_json::from_slice(&payload).unwrap())
    }

    #[tokio::test]
    async fn imports_login_and_role_provider_config_key_into_private_home() {
        let data = imported(None, "secondary/alternate").await.unwrap();
        let keys: std::collections::BTreeMap<_, _> = data
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                (
                    entry["integrationID"].as_str().unwrap(),
                    &entry["value"]["key"],
                )
            })
            .collect();
        assert_eq!(keys["primary"], "login-key");
        assert_eq!(keys["secondary"], "config-key");
    }

    #[tokio::test]
    async fn message_provider_replaces_the_default_provider() {
        let data = imported(Some("secondary"), "secondary/alternate")
            .await
            .unwrap();
        assert_eq!(data.as_array().unwrap().len(), 1);
        assert_eq!(data[0]["integrationID"], "secondary");
        assert_eq!(data[0]["value"]["key"], "config-key");
    }

    #[tokio::test]
    async fn missing_role_provider_credentials_reject_start() {
        assert!(matches!(
            imported(None, "missing/model").await,
            Err(RuntimeError::InvalidRequest { .. })
        ));
    }
}
