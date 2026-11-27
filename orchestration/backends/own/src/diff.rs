use super::*;
use orchestration_workspace_pack::MAX_FILES;
use platform_contracts_operation::{capability::exec::ExecRequest, OperationBackend};
use sha2::{Digest, Sha256};
use tokio::time::{timeout_at, Instant};

pub(super) const MANIFEST: &str = "diff_manifest";
pub(super) const BASELINE: &str = "diff_baseline";
const MAX_CHANGED_BYTES: u64 = 16 * 1024 * 1024;
const MAX_BATCH_PATH_BYTES: usize = 32 * 1024;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
struct FileDigest {
    sha256: String,
    size: u64,
    // A previous cached manifest has no mode evidence and must be rescanned.
    #[serde(default)]
    executable: Option<bool>,
}

impl FileDigest {
    fn same_content(&self, other: &Self) -> bool {
        self.size == other.size && self.sha256 == other.sha256
    }

    fn mode(&self) -> &'static str {
        if self.executable == Some(true) {
            "100755"
        } else {
            "100644"
        }
    }
}

type Manifest = BTreeMap<String, FileDigest>;
type RestoreGuards = (
    Option<OwnedMutexGuard<()>>,
    tokio::sync::OwnedRwLockReadGuard<()>,
);

impl OwnBackend {
    pub(super) async fn diff_impl(&self, request: DiffRequest) -> BackendResult<Content> {
        self.check(&request.context, Some(Capability::Diff))?;
        let deadline = Instant::now() + Duration::from_millis(request.context.timeout_ms);
        timeout_at(deadline, self.diff_workspace(request, deadline))
            .await
            .map_err(|_| diff_deadline())?
    }

    async fn diff_workspace(
        &self,
        request: DiffRequest,
        deadline: Instant,
    ) -> BackendResult<Content> {
        let _run = self.0.run_gate.read().await;
        self.branch(&request.branch_id)?;
        let _current = self.lock(&request.branch_id)?;
        let snapshot = self.0.snapshots.restoring(&request.base_state_id).await;
        let state = self.state(&request.base_state_id)?;
        let current = self
            .0
            .manager
            .backend_for(&request.branch_id)
            .map_err(internal)?;
        let baseline = id();
        let mut guards = Some((None, snapshot));

        let mut restored = None;
        let base_manifest = async {
            if let Some(saved) = self
                .0
                .store
                .get::<Manifest>(MANIFEST, &request.base_state_id)?
                .filter(|saved| saved.values().all(|file| file.executable.is_some()))
            {
                return Ok(saved);
            }
            let backend = self
                .restore_diff_baseline(&baseline, &state.manifest, &mut guards)
                .await?;
            let manifest = workspace_manifest(backend.as_ref(), deadline).await?;
            self.0
                .store
                .put(MANIFEST, &request.base_state_id, &manifest)?;
            restored = Some(backend);
            Ok(manifest)
        };
        let (base, candidate) = tokio::try_join!(
            base_manifest,
            workspace_manifest(current.as_ref(), deadline)
        )?;
        let old_paths = changed_files(&base, &candidate)?;
        let new_paths = changed_files(&candidate, &base)?;
        let old_files = async {
            if old_paths.is_empty() {
                return Ok(BTreeMap::new());
            }
            let backend = match restored {
                Some(backend) => backend,
                None => {
                    self.restore_diff_baseline(&baseline, &state.manifest, &mut guards)
                        .await?
                }
            };
            read_changed(backend.as_ref(), &old_paths, deadline).await
        };
        let (old, new) = tokio::try_join!(
            old_files,
            read_changed(current.as_ref(), &new_paths, deadline)
        )?;
        // Patch construction has no access to execution resources or their locks.
        let content = tokio::task::spawn_blocking(move || {
            render_workspace_diff(&base, &candidate, &old, &new)
        })
        .await
        .map_err(internal)?;
        Ok(Content { content })
    }

    async fn restore_diff_baseline(
        &self,
        branch: &str,
        manifest: &SnapshotManifest,
        guards: &mut Option<RestoreGuards>,
    ) -> BackendResult<Arc<dyn OperationBackend>> {
        let (_, snapshot) = guards
            .take()
            .ok_or_else(|| internal("baseline restore already in flight"))?;
        let lock = self.branch_lock(branch);
        let held = (Some(lock.clone().lock_owned().await), snapshot);
        // Queue release behind the restore and any reads using the temporary
        // branch. It runs even when the caller times out or drops the query.
        self.spawn_diff_release(branch, lock.lock_owned());
        let backend = self.clone();
        let branch = branch.to_owned();
        let manifest = manifest.clone();
        // Provider admission must settle its quota reservation even if the
        // query is dropped. Only the temporary branch and source snapshot
        // stay pinned here. The caller owns the run and candidate guards.
        let task = tokio::spawn(async move {
            let result = match backend.require_live() {
                Ok(()) => backend.load_diff_baseline(&branch, &manifest).await,
                Err(error) => Err(error),
            };
            (result, held)
        });
        let (result, held) = task.await.map_err(internal)?;
        *guards = Some(held);
        result
    }

    fn spawn_diff_release(
        &self,
        branch: &str,
        lock: impl Future<Output = OwnedMutexGuard<()>> + Send + 'static,
    ) -> tokio::task::JoinHandle<BackendResult<()>> {
        let backend = self.clone();
        let branch = branch.to_owned();
        tokio::spawn(async move {
            let _guard = lock.await;
            if backend.0.store.get::<bool>(BASELINE, &branch)?.is_some() {
                backend.stop_branch(&branch).await?;
            }
            Ok(())
        })
    }

    pub(super) fn reconcile_diff_baselines(&self, blocked: &[String]) -> BackendResult<()> {
        for (branch, _) in self.0.store.list::<bool>(BASELINE)? {
            if blocked.contains(&branch) {
                continue;
            }
            if let Ok(guard) = self.branch_lock(&branch).try_lock_owned() {
                self.spawn_diff_release(&branch, std::future::ready(guard));
            }
        }
        Ok(())
    }

    pub(super) async fn reclaim_diff_baseline(&self, branch: &str) -> BackendResult<()> {
        // Waiting for an earlier attempt is cancellable. Once a new attempt
        // starts, only the waiter inherits the run's reclamation deadline.
        let guard = self.branch_lock(branch).lock_owned().await;
        self.spawn_diff_release(branch, std::future::ready(guard))
            .await
            .map_err(internal)?
    }
}

fn diff_deadline() -> BackendError {
    error(ErrorCode::DeadlineExceeded, "diff deadline expired")
}

async fn workspace_manifest(
    backend: &dyn OperationBackend,
    deadline: Instant,
) -> BackendResult<Manifest> {
    workspace_json(
        backend,
        "manifest",
        [MAX_FILES.to_string().as_str()],
        deadline,
    )
    .await
}

fn changed_files<'a>(
    here: &'a Manifest,
    other: &Manifest,
) -> BackendResult<Vec<(&'a str, &'a FileDigest)>> {
    let mut bytes = 0u64;
    let mut changed = Vec::new();
    for (path, digest) in here {
        if other
            .get(path)
            .is_none_or(|other| !digest.same_content(other))
        {
            bytes = bytes.saturating_add(digest.size);
            if bytes > MAX_CHANGED_BYTES {
                return Err(error(
                    ErrorCode::ExportTooLarge,
                    "diff changed files exceed transfer limit",
                ));
            }
            changed.push((path.as_str(), digest));
        }
    }
    Ok(changed)
}

async fn read_changed(
    backend: &dyn OperationBackend,
    files: &[(&str, &FileDigest)],
    deadline: Instant,
) -> BackendResult<BTreeMap<String, Vec<u8>>> {
    use base64::Engine;

    let mut result = BTreeMap::new();
    let mut rest = files;
    while !rest.is_empty() {
        let mut path_bytes = 0;
        let count = rest
            .iter()
            .take_while(|(path, _)| {
                path_bytes += path.len() + 1;
                path_bytes <= MAX_BATCH_PATH_BYTES
            })
            .count();
        if count == 0 {
            return Err(internal("diff path exceeds transfer limit"));
        }
        let (batch, next) = rest.split_at(count);
        rest = next;
        let mut contents: BTreeMap<String, String> = workspace_json(
            backend,
            "read",
            batch.iter().map(|(path, _)| *path),
            deadline,
        )
        .await?;
        for &(path, expected) in batch {
            let encoded = contents
                .remove(path)
                .ok_or_else(|| internal("missing changed file"))?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(internal)?;
            if bytes.len() as u64 != expected.size
                || format!("{:x}", Sha256::digest(&bytes)) != expected.sha256
            {
                return Err(error(
                    ErrorCode::BranchBusy,
                    "workspace changed during diff",
                ));
            }
            result.insert(path.into(), bytes);
        }
        if !contents.is_empty() {
            return Err(internal("unexpected changed file"));
        }
    }
    Ok(result)
}

async fn workspace_json<'a, T: serde::de::DeserializeOwned>(
    backend: &dyn OperationBackend,
    mode: &str,
    paths: impl IntoIterator<Item = &'a str>,
    deadline: Instant,
) -> BackendResult<T> {
    let timeout_ms = deadline
        .saturating_duration_since(Instant::now())
        .as_millis() as u64;
    if timeout_ms == 0 {
        return Err(diff_deadline());
    }
    let mut args = vec![
        "-I".into(),
        "-B".into(),
        "-c".into(),
        include_str!("workspace_diff.py").into(),
        mode.into(),
    ];
    args.extend(paths.into_iter().map(str::to_owned));
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "python3".into(),
            args,
            cwd: Some(backend.paths().workspace_root().clone()),
            timeout_ms: Some(timeout_ms),
            ..Default::default()
        })
        .await
        .map_err(internal)?;
    if result.timed_out {
        return Err(diff_deadline());
    }
    if mode == "manifest" && result.exit_code == Some(42) {
        return Err(error(
            ErrorCode::ExportTooLarge,
            format!("workspace exceeds the {MAX_FILES}-file delivery limit"),
        ));
    }
    if result.exit_code != Some(0) {
        return Err(internal(format!("workspace diff {mode} failed")));
    }
    serde_json::from_slice(&result.stdout).map_err(internal)
}

fn render_workspace_diff(
    base: &Manifest,
    current: &Manifest,
    old_files: &BTreeMap<String, Vec<u8>>,
    new_files: &BTreeMap<String, Vec<u8>>,
) -> String {
    let paths: BTreeSet<_> = base.keys().chain(current.keys()).collect();
    let mut patch = String::new();
    for path in paths {
        let old = base.get(path);
        let new = current.get(path);
        if old == new {
            continue;
        }
        let a = patch_path('a', path);
        let b = patch_path('b', path);
        let git_header = format!("diff --git {a} {b}\n");
        if let (Some(old), Some(new)) = (old, new) {
            if old.same_content(new) {
                patch.push_str(&git_header);
                patch.push_str(&format!(
                    "old mode {}\nnew mode {}\n",
                    old.mode(),
                    new.mode()
                ));
                continue;
            }
        }
        let from = if old.is_some() { &a } else { "/dev/null" };
        let to = if new.is_some() { &b } else { "/dev/null" };
        let (old_bytes, new_bytes) = (
            old_files.get(path).map(Vec::as_slice).unwrap_or_default(),
            new_files.get(path).map(Vec::as_slice).unwrap_or_default(),
        );
        match (
            std::str::from_utf8(old_bytes),
            std::str::from_utf8(new_bytes),
        ) {
            (Ok(old_text), Ok(new_text)) => {
                patch.push_str(&git_header);
                match (old, new) {
                    (None, Some(new)) => patch.push_str(&format!("new file mode {}\n", new.mode())),
                    (Some(old), None) => {
                        patch.push_str(&format!("deleted file mode {}\n", old.mode()))
                    }
                    (Some(old), Some(new)) if old.mode() != new.mode() => {
                        patch.push_str(&format!(
                            "old mode {}\nnew mode {}\n",
                            old.mode(),
                            new.mode()
                        ));
                    }
                    _ => {}
                }
                patch.push_str(
                    &similar::TextDiff::from_lines(old_text, new_text)
                        .unified_diff()
                        .header(from, to)
                        .to_string(),
                );
            }
            _ => patch.push_str(&format!("Binary files {from} and {to} differ\n")),
        }
    }
    patch
}

#[cfg(test)]
pub(super) fn workspace_diff(
    base: &BTreeMap<String, Vec<u8>>,
    current: &BTreeMap<String, Vec<u8>>,
) -> String {
    let manifest = |files: &BTreeMap<String, Vec<u8>>| -> Manifest {
        files
            .iter()
            .map(|(path, bytes)| {
                (
                    path.clone(),
                    FileDigest {
                        size: bytes.len() as u64,
                        sha256: format!("{:x}", Sha256::digest(bytes)),
                        executable: Some(false),
                    },
                )
            })
            .collect()
    };
    render_workspace_diff(&manifest(base), &manifest(current), base, current)
}

fn patch_path(prefix: char, path: &str) -> String {
    if path
        .bytes()
        .all(|byte| matches!(byte, b'!'..=b'~') && byte != b'"' && byte != b'\\')
    {
        return format!("{prefix}/{path}");
    }
    // Git's quoted paths encode bytes, including UTF-8 and nonprinting characters.
    let mut quoted = format!("\"{prefix}/");
    for byte in path.bytes() {
        match byte {
            b'"' | b'\\' => {
                quoted.push('\\');
                quoted.push(char::from(byte));
            }
            b' '..=b'~' => quoted.push(char::from(byte)),
            _ => quoted.push_str(&format!("\\{byte:03o}")),
        }
    }
    quoted.push('"');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cold_reattachment_preserves_workspace_diff() {
        use platform_contracts_sandbox::{ProviderInstance, ProviderKind};
        use platform_sandbox::{
            e2b::E2bProvider, OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger,
        };
        use std::process::Stdio;
        use tokio::{
            io::{AsyncBufReadExt, BufReader},
            process::Command as ChildCommand,
        };

        // Use a subprocess to give reqwest an isolated loopback proxy for the
        // synthetic envd hostname without changing other tests' environment.
        const ADDRESS: &str = "XGOVERNOR_E2B_DIFF_FIXTURE_ADDRESS";
        const JOURNAL_ROOT: &str = "XGOVERNOR_E2B_DIFF_FIXTURE_ROOT";
        if let Ok(address) = std::env::var(ADDRESS) {
            let root = std::env::var_os(JOURNAL_ROOT).unwrap();
            let journal = Path::new(&root).join("providers.db");
            let provider = || {
                E2bProvider::new().with_cleanup_options(serde_json::json!({
                    "api_base": address,
                    "api_key": "fixture",
                    "domain": "fixture.invalid",
                    "envd_port": 49983,
                    "envd_scheme": "http",
                    "workspace_root": "/deployment/default",
                    "timeout_secs": 60,
                }))
            };
            let instance: ProviderInstance = serde_json::from_value(serde_json::json!({
                "backend_id": "e2b",
                "provider": "e2b",
                "instance_id": "fixture",
                "state": "active",
                "metadata": {"workspace_root": "/custom/repo"},
                "created_at_ms": 1,
                "updated_at_ms": 1,
            }))
            .unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            let warm_root;
            let base = {
                let ledger = SqliteProviderInstanceLedger::open(&journal).unwrap();
                ledger
                    .record_created("branch", "owner", &instance)
                    .await
                    .unwrap();
                let provider = provider();
                let attached = provider.attach(&instance).await.unwrap();
                warm_root = attached.paths().workspace_root().clone();
                let manifest = workspace_manifest(attached.as_ref(), deadline)
                    .await
                    .unwrap();
                let files = changed_files(&manifest, &Manifest::new()).unwrap();
                read_changed(attached.as_ref(), &files, deadline)
                    .await
                    .unwrap()
            };
            let ledger = SqliteProviderInstanceLedger::open(&journal).unwrap();
            let persisted = ledger
                .recorded_instance(&ProviderKind("e2b".into()), "branch")
                .await
                .unwrap()
                .unwrap();
            let provider = provider();
            let cold = provider.attach(&persisted).await.unwrap();
            assert_eq!(cold.paths().workspace_root(), &warm_root);
            let manifest = workspace_manifest(cold.as_ref(), deadline).await.unwrap();
            let files = changed_files(&manifest, &Manifest::new()).unwrap();
            let current = read_changed(cold.as_ref(), &files, deadline).await.unwrap();
            assert_eq!(
                workspace_diff(&base, &current),
                concat!(
                    "diff --git a/tracked.txt b/tracked.txt\n",
                    "--- a/tracked.txt\n",
                    "+++ b/tracked.txt\n",
                    "@@ -1 +1 @@\n",
                    "-before\n",
                    "+after\n",
                )
            );
            return;
        }

        let mut fixture = ChildCommand::new("python3")
            .args([
                "-I",
                "-B",
                "-c",
                include_str!("../tests/fixtures/e2b_diff.py"),
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/workspace_diff.py"))
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(fixture.stdout.take().unwrap()).lines();
        let (address, root) = tokio::time::timeout(Duration::from_secs(5), async {
            (
                lines.next_line().await.unwrap().unwrap(),
                lines.next_line().await.unwrap().unwrap(),
            )
        })
        .await
        .unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(12),
            ChildCommand::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "diff::tests::cold_reattachment_preserves_workspace_diff",
                ])
                .env(ADDRESS, &address)
                .env(JOURNAL_ROOT, &root)
                .env("HTTP_PROXY", &address)
                .env("http_proxy", &address)
                .env("NO_PROXY", "127.0.0.1")
                .env("no_proxy", "127.0.0.1")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        let output = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && output.contains("1 passed"),
            "{output}"
        );
        assert!(tokio::time::timeout(Duration::from_secs(5), fixture.wait())
            .await
            .unwrap()
            .unwrap()
            .success());
    }

    #[test]
    fn reports_binary_files_without_patching_their_contents() {
        let base = BTreeMap::from([("image.bin".into(), vec![0xff])]);
        let changed = BTreeMap::from([("image.bin".into(), vec![0xfe])]);
        assert_eq!(
            workspace_diff(&base, &changed),
            "Binary files a/image.bin and b/image.bin differ\n"
        );
    }

    #[test]
    fn quotes_special_paths_in_git_and_unified_headers() {
        let path = "with space \"quote\".txt";
        let changed = BTreeMap::from([(path.into(), b"added\n".to_vec())]);
        assert_eq!(
            workspace_diff(&BTreeMap::new(), &changed),
            concat!(
                "diff --git \"a/with space \\\"quote\\\".txt\" \"b/with space \\\"quote\\\".txt\"\n",
                "new file mode 100644\n",
                "--- /dev/null\n",
                "+++ \"b/with space \\\"quote\\\".txt\"\n",
                "@@ -0,0 +1 @@\n",
                "+added\n",
            )
        );
    }
}
