use super::*;
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        export::ExportFileRequest,
        filesystem::{
            ReadBytesRequest, TempPathKind, TempPathRequest, WriteBytesRequest, WriteMode,
        },
        path::{ResolveBase, ResolvePathRequest},
        search::{GlobRequest, GrepMode, GrepRequest},
    },
    BackendPath, ExecutionState, OperationError,
};
use std::fs;
use std::process::Command;

fn git_at(directory: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(directory)
        .args([
            "-c",
            "init.defaultBranch=main",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_owned()
}

struct Fixture {
    _root: tempfile::TempDir,
    config: WorktreeConfig,
    commit: String,
}

impl Fixture {
    fn new() -> Self {
        Self::in_directory(tempfile::tempdir().unwrap())
    }

    fn in_directory(root: tempfile::TempDir) -> Self {
        let source = root.path().join("source");
        let state_dir = root.path().join("run");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&state_dir).unwrap();
        git_at(&source, &["init", "-q"]);
        fs::write(source.join(".gitignore"), "ignored.txt\n").unwrap();
        fs::write(source.join("tracked.txt"), "base").unwrap();
        fs::write(source.join("removed.txt"), "delete during the run").unwrap();
        git_at(&source, &["add", "."]);
        git_at(
            &source,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-qm",
                "base",
            ],
        );
        let commit = git_at(&source, &["rev-parse", "HEAD"]);
        Self {
            _root: root,
            config: WorktreeConfig {
                source_repository: source,
                state_dir,
            },
            commit,
        }
    }

    fn provider(&self) -> WorktreeProvider {
        WorktreeProvider::open(self.config.clone(), WorktreeIsolation::None, &[]).unwrap()
    }

    fn create_request(&self) -> ProviderCreateRequest {
        ProviderCreateRequest {
            backend_id: BackendId(KIND.into()),
            owner_ref: "run-owner".into(),
            reason: ProviderLifecycleReason::Acquire,
            resource_limits: Default::default(),
            provider_options: json!({ "commit": self.commit }),
            correlation: json!({ "request_id": "root" }),
        }
    }
}

fn load_request(snapshot: &ProviderSnapshot, request: &str) -> ProviderLoadRequest {
    ProviderLoadRequest {
        backend_id: BackendId(KIND.into()),
        owner_ref: "run-owner".into(),
        source: ProviderLoadSource::Snapshot(snapshot.snapshot_id.clone()),
        reason: ProviderLifecycleReason::Restore,
        resource_limits: Default::default(),
        provider_options: Value::Null,
        correlation: json!({ "request_id": request }),
    }
}

fn workspace(instance: &ProviderInstance) -> PathBuf {
    PathBuf::from(instance.metadata["workspace_root"].as_str().unwrap())
}

async fn make_snapshot(provider: &WorktreeProvider, root: &ProviderInstance) -> ProviderSnapshot {
    provider
        .checkpoint(ProviderCheckpointRequest {
            backend_id: root.backend_id.clone(),
            instance_id: root.instance_id.clone(),
            reason: ProviderLifecycleReason::UserRequested,
            correlation: json!({ "request_id": "capture" }),
        })
        .await
        .unwrap()
}

fn commit_fixture(directory: &Path) -> String {
    git_at(directory, &["add", "--all"]);
    git_at(
        directory,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "fixture",
        ],
    );
    git_at(directory, &["rev-parse", "HEAD"])
}

#[tokio::test]
async fn worktree_expands_checked_out_and_new_nested_repositories() {
    let fixture = Fixture::new();
    let source = &fixture.config.source_repository;
    let submodule = fixture._root.path().join("module");
    let leaf = fixture._root.path().join("leaf");
    for repo in [&submodule, &leaf] {
        fs::create_dir(repo).unwrap();
        git_at(repo, &["init", "-q"]);
        fs::write(repo.join("file.txt"), "initial").unwrap();
        commit_fixture(repo);
    }
    let add = |root: &Path, remote: &Path, name: &str| {
        git_at(
            root,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "-q",
                remote.to_str().unwrap(),
                name,
            ],
        );
    };
    add(&submodule, &leaf, "leaf");
    commit_fixture(&submodule);
    add(source, &submodule, "modules/outer");
    add(source, &leaf, "missing");
    add(source, &leaf, "converted");
    let head = commit_fixture(source);
    git_at(source, &["submodule", "deinit", "-f", "--", "missing"]);
    git_at(
        source,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
            "--recursive",
            "--",
            "modules/outer",
        ],
    );
    git_at(source, &["rm", "-fq", "--", "converted"]);
    fs::write(source.join("converted"), "ordinary replacement").unwrap();
    git_at(source, &["add", "converted"]);
    fs::write(source.join("tracked.txt"), "root worktree edit").unwrap();
    fs::remove_file(source.join("removed.txt")).unwrap();
    fs::write(source.join("new.txt"), "root untracked file").unwrap();
    let module = source.join("modules/outer");
    fs::write(module.join("file.txt"), "user edit").unwrap();
    fs::write(module.join(".gitignore"), "file.txt\nignored.txt\n").unwrap();
    fs::write(module.join("ignored.txt"), "ignored").unwrap();
    let extra = source.join("unregistered");
    fs::create_dir(&extra).unwrap();
    git_at(&extra, &["init", "-q"]);
    fs::write(extra.join("file.txt"), "uncommitted repository").unwrap();
    let provider = fixture.provider();
    assert_eq!(
        WorktreeProvider::uninitialized_submodules(source).unwrap(),
        ["missing"]
    );
    let checkout = provider.snapshot_checkout(head).await.unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({"commit": checkout});
    let root = provider.create(request).await.unwrap();
    let branch = workspace(&root);
    assert_eq!(
        fs::read_to_string(branch.join("tracked.txt")).unwrap(),
        "root worktree edit"
    );
    assert!(!branch.join("removed.txt").exists());
    assert_eq!(
        fs::read_to_string(branch.join("new.txt")).unwrap(),
        "root untracked file"
    );
    assert_eq!(
        fs::read_to_string(branch.join("modules/outer/file.txt")).unwrap(),
        "user edit"
    );
    assert_eq!(
        fs::read_to_string(branch.join("modules/outer/leaf/file.txt")).unwrap(),
        "initial"
    );
    assert!(branch.join("unregistered/file.txt").is_file());
    assert!(branch.join("converted").is_file());
    for path in [
        "missing",
        "modules/outer/.git",
        "modules/outer/ignored.txt",
        "unregistered/.git",
    ] {
        assert!(!branch.join(path).exists(), "{path}");
    }
    fs::write(branch.join("tracked.txt"), "root branch edit").unwrap();
    git_at(&branch, &["clone", "-q", leaf.to_str().unwrap(), "cloned"]);
    let snapshot = make_snapshot(&provider, &root).await;
    let restored = provider
        .load(load_request(&snapshot, "after-clone"))
        .await
        .unwrap();
    let restored = workspace(&restored);
    assert_eq!(
        fs::read_to_string(restored.join("tracked.txt")).unwrap(),
        "root branch edit"
    );
    assert_eq!(
        fs::read_to_string(restored.join("cloned/file.txt")).unwrap(),
        "initial"
    );
    assert!(!restored.join("cloned/.git").exists());
    git_at(
        source,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
        ],
    );
    assert!(WorktreeProvider::uninitialized_submodules(source)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn candidate_snapshot_ignores_nested_git_config_and_gitfiles() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let branch = workspace(&instance);
    let nested = branch.join("nested");
    git_at(&branch, &["init", "-q", "nested"]);
    fs::write(nested.join(".git/config"), "[invalid config").unwrap();
    fs::write(nested.join(".gitignore"), "build/\n").unwrap();
    fs::create_dir(nested.join("build")).unwrap();
    fs::write(nested.join("build/output"), "ignored").unwrap();
    fs::write(nested.join("ordinary"), "content").unwrap();
    fs::create_dir(nested.join("child")).unwrap();
    fs::write(nested.join("child/.git"), "gitdir: ../../missing\n").unwrap();
    fs::write(nested.join("child/data"), "more").unwrap();
    symlink("ordinary", nested.join("link")).unwrap();
    fs::remove_file(branch.join("removed.txt")).unwrap();
    fs::write(branch.join(".gitignore"), "tracked.txt\nignored.txt\n").unwrap();
    fs::write(branch.join("tracked.txt"), "still tracked").unwrap();
    fs::write(nested.join("ignored.txt"), "ignored").unwrap();
    fs::write(branch.join(":literal"), "colon").unwrap();

    let snapshot = make_snapshot(&provider, &instance).await;
    let restored = provider
        .load(load_request(&snapshot, "copy"))
        .await
        .unwrap();
    let copy = workspace(&restored);
    for (path, content) in [
        ("nested/ordinary", "content"),
        ("nested/child/data", "more"),
        ("tracked.txt", "still tracked"),
        (":literal", "colon"),
    ] {
        assert_eq!(fs::read_to_string(copy.join(path)).unwrap(), content);
    }
    assert_eq!(
        fs::read_link(copy.join("nested/link")).unwrap(),
        Path::new("ordinary")
    );
    for path in [
        "nested/.git",
        "nested/child/.git",
        "nested/build",
        "nested/ignored.txt",
        "removed.txt",
    ] {
        assert!(copy.join(path).symlink_metadata().is_err(), "{path}");
    }
    assert_eq!(
        fs::read(nested.join(".git/config")).unwrap(),
        b"[invalid config"
    );
}

#[tokio::test]
async fn candidate_snapshot_rejects_git_rule_links_and_fifos_without_blocking() {
    use std::os::unix::fs::{symlink, OpenOptionsExt};

    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let branch = workspace(&instance);
    let outside = fixture.config.source_repository.join("tracked.txt");
    fs::remove_file(branch.join(".gitignore")).unwrap();
    fs::create_dir(branch.join("nested")).unwrap();
    fs::write(branch.join("nested/data"), "candidate").unwrap();

    for name in [
        ".gitignore",
        ".gitattributes",
        "nested/.gitignore",
        "nested/.gitattributes",
    ] {
        for fifo in [false, true] {
            let path = branch.join(name);
            if fifo {
                let status = Command::new("mkfifo").arg(&path).status().unwrap();
                assert!(status.success());
            } else {
                symlink(&outside, &path).unwrap();
            }
            let capture = provider.checkpoint(ProviderCheckpointRequest {
                backend_id: instance.backend_id.clone(),
                instance_id: instance.instance_id.clone(),
                reason: ProviderLifecycleReason::UserRequested,
                correlation: Value::Null,
            });
            let result = tokio::time::timeout(Duration::from_secs(5), capture).await;
            if fifo && result.is_err() {
                // A timed-out blocking worker still needs EOF to let the runtime exit.
                let _ = fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&path);
            }
            fs::remove_file(&path).unwrap();
            assert!(
                matches!(result, Ok(Err(ProviderControlError::InvalidRequest { .. }))),
                "{name} fifo={fifo}: {result:?}"
            );
        }
    }
    make_snapshot(&provider, &instance).await;
}

#[tokio::test]
async fn branch_git_metadata_is_local_to_the_checkout() {
    use std::os::unix::fs::{symlink, PermissionsExt};

    for kind in ["repository", "gitfile", "symlink"] {
        let fixture = Fixture::new();
        let source = &fixture.config.source_repository;
        let provider = fixture.provider();
        let root = provider.create(fixture.create_request()).await.unwrap();
        let branch = workspace(&root);
        let marker = branch.join(".git");
        let external = source.join(".git");
        let head = fs::read(external.join("HEAD")).unwrap();
        match kind {
            "repository" => {
                git_at(&branch, &["init", "-q"]);
                let objects = marker.join("objects");
                symlink(&external, objects.join("link")).unwrap();
                fs::set_permissions(objects, fs::Permissions::from_mode(0o555)).unwrap();
            }
            "gitfile" => fs::write(&marker, format!("gitdir: {}\n", external.display())).unwrap(),
            _ => symlink(&external, &marker).unwrap(),
        }
        fs::write(branch.join("tracked.txt"), "candidate").unwrap();
        let snapshot = make_snapshot(&provider, &root).await;
        let restored = provider
            .load(load_request(&snapshot, "copy"))
            .await
            .unwrap();
        let copy = workspace(&restored);
        assert_eq!(fs::read(copy.join("tracked.txt")).unwrap(), b"candidate");
        assert_eq!(
            copy.join(".git").symlink_metadata().unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert!(marker.symlink_metadata().is_ok());

        let request = ProviderDeleteRequest {
            backend_id: root.backend_id.clone(),
            instance_id: Some(root.instance_id.clone()),
            snapshot_id: None,
            reason: ProviderLifecycleReason::Release,
            correlation: Value::Null,
        };
        assert!(provider.delete(request.clone()).await.unwrap().deleted);
        assert!(!provider.delete(request).await.unwrap().deleted);
        assert!(!branch.exists());
        assert!(provider
            .repository()
            .worktree_registration(&branch)
            .unwrap()
            .is_none());
        symlink(&external, copy.join(".git")).unwrap();
        assert!(
            WorktreeProvider::cleanup_run(&fixture.config.state_dir, "run-owner")
                .await
                .unwrap()
        );
        assert!(!copy.exists());
        assert_eq!(fs::read(external.join("HEAD")).unwrap(), head);
        assert!(git_at(source, &["status", "--porcelain"]).is_empty());
    }
}

#[tokio::test]
async fn cleanup_requires_the_private_registration_even_with_a_local_repository() {
    let fixture = Fixture::new();
    let provider = fixture.provider();
    let root = provider.create(fixture.create_request()).await.unwrap();
    let branch = workspace(&root);
    git_at(&branch, &["init", "-q"]);
    let registration = provider
        .repository()
        .worktree_registration(&branch)
        .unwrap()
        .unwrap();
    let gitdir = registration.join("gitdir");
    let original = fs::read(&gitdir).unwrap();
    fs::write(&gitdir, b"/other/.git\n").unwrap();
    let run = &fixture.config.state_dir;
    assert!(matches!(
        WorktreeProvider::cleanup_run(run, "run-owner").await,
        Err(ProviderControlError::Conflict { .. })
    ));
    assert!(branch.join("tracked.txt").exists());
    fs::write(gitdir, original).unwrap();
    assert!(WorktreeProvider::cleanup_run(run, "run-owner")
        .await
        .unwrap());
}

#[tokio::test]
async fn run_cleanup_retires_branches_and_snapshots_without_the_source() {
    let fixture = Fixture::new();
    let provider = fixture.provider();
    let root = provider.create(fixture.create_request()).await.unwrap();
    let snapshot = make_snapshot(&provider, &root).await;
    let mut foreign = load_request(&snapshot, "foreign");
    foreign.owner_ref = "other-owner".into();
    assert!(matches!(
        provider.load(foreign).await,
        Err(ProviderControlError::Conflict { .. })
    ));
    let moved = fixture._root.path().join("source-moved");
    fs::rename(&fixture.config.source_repository, moved).unwrap();
    drop(provider);
    let run_dir = &fixture.config.state_dir;
    assert!(WorktreeProvider::cleanup_run(run_dir, "run-owner")
        .await
        .unwrap());
    assert!(!workspace(&root).exists());
    assert!(!run_dir.join("worktree/repository").exists());
    assert!(!WorktreeProvider::cleanup_run(run_dir, "run-owner")
        .await
        .unwrap());
}

#[tokio::test]
async fn open_host_rejects_offline_before_creating_a_worktree() {
    let fixture = Fixture::new();
    let provider = fixture.provider();
    let mut request = fixture.create_request();
    request.provider_options["offline"] = json!(true);
    assert!(matches!(
        provider.create(request).await,
        Err(ProviderControlError::UnsupportedCapability { .. })
    ));
    assert!(provider.list_instances().await.unwrap().is_empty());
}

#[tokio::test]
async fn atomic_edit_follows_workspace_link_and_preserves_script_mode() {
    use std::os::unix::fs::{symlink, PermissionsExt};

    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let backend = provider.attach(&instance).await.unwrap();
    let branch = workspace(&instance);
    let target = branch.join("tracked.txt");
    fs::set_permissions(&target, fs::Permissions::from_mode(0o751)).unwrap();
    fs::create_dir(branch.join("bin")).unwrap();
    let link = branch.join("bin/run");
    symlink("../tracked.txt", &link).unwrap();
    let path = BackendPath("bin/run".into());
    let files = backend.files();
    let mut content = files
        .read_bytes(ReadBytesRequest { path: path.clone() })
        .await
        .unwrap();
    content.extend_from_slice(b"-edited");
    let outcome = files
        .write_bytes(WriteBytesRequest {
            path,
            content,
            mode: WriteMode::AtomicOverwrite,
        })
        .await
        .unwrap();
    assert!(!outcome.created);
    assert_eq!(Path::new(&outcome.path.0), link);
    assert_eq!(fs::read_link(link).unwrap(), Path::new("../tracked.txt"));
    assert_eq!(fs::read(&target).unwrap(), b"base-edited");
    assert_eq!(
        target.metadata().unwrap().permissions().mode() & 0o777,
        0o751
    );
}

#[tokio::test]
async fn file_operations_reject_outside_and_dangling_links() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let backend = provider.attach(&instance).await.unwrap();
    let branch = workspace(&instance);
    let outside = fixture.config.source_repository.join("tracked.txt");
    symlink(&outside, branch.join("outside")).unwrap();
    symlink("missing", branch.join("dangling")).unwrap();
    let files = backend.files();
    for name in ["outside", "dangling"] {
        let path = BackendPath(name.into());
        assert!(files
            .read_bytes(ReadBytesRequest { path: path.clone() })
            .await
            .is_err());
        for mode in [WriteMode::AtomicOverwrite, WriteMode::Overwrite] {
            assert!(files
                .write_bytes(WriteBytesRequest {
                    path: path.clone(),
                    content: b"edited".to_vec(),
                    mode,
                })
                .await
                .is_err());
        }
        assert!(branch.join(name).is_symlink());
    }
    assert_eq!(fs::read(outside).unwrap(), b"base");
    assert!(!branch.join("missing").exists());
}

#[tokio::test]
async fn delayed_export_rechecks_links_and_excludes_commands_through_the_last_reader() {
    use tokio::io::AsyncReadExt;

    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let backend = provider.attach(&instance).await.unwrap();
    let branch = workspace(&instance);
    fs::create_dir(branch.join("dir")).unwrap();
    fs::write(branch.join("dir/tracked.txt"), "inside").unwrap();
    let path = BackendPath("dir/tracked.txt".into());
    let handle = backend
        .export()
        .export_file(ExportFileRequest {
            path: path.clone(),
            preferred_name: None,
        })
        .await
        .unwrap();
    let exec = backend.exec();
    let mut command = ExecRequest {
        command: "/bin/pwd".into(),
        ..Default::default()
    };
    let rejected = |result| {
        matches!(
            result,
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            })
        )
    };
    assert!(rejected(exec.exec(command.clone()).await));
    let mut reader = handle.open_read().await.unwrap();
    fs::rename(branch.join("dir"), branch.join("saved")).unwrap();
    let outside = &fixture.config.source_repository;
    std::os::unix::fs::symlink(outside, branch.join("dir")).unwrap();
    assert!(matches!(
        handle.open_read().await,
        Err(OperationError::PermissionDenied { .. })
    ));
    drop(handle);
    assert!(rejected(exec.exec(command.clone()).await));
    let mut content = String::new();
    reader.read_to_string(&mut content).await.unwrap();
    assert_eq!(content, "inside");
    drop(reader);
    let write = WriteBytesRequest {
        path,
        content: vec![1],
        mode: WriteMode::Overwrite,
    };
    assert!(matches!(
        backend.files().write_bytes(write).await,
        Err(OperationError::PermissionDenied { .. })
    ));
    assert_eq!(fs::read(outside.join("tracked.txt")).unwrap(), b"base");
    fs::remove_file(branch.join("dir")).unwrap();
    fs::rename(branch.join("saved"), branch.join("dir")).unwrap();
    command.cwd = Some(BackendPath("dir".into()));
    let result = exec.exec(command).await.unwrap();
    assert_eq!(result.exit_code, Some(0));
    assert_eq!(
        String::from_utf8(result.stdout).unwrap().trim_end(),
        branch.join("dir").to_str().unwrap()
    );
}

async fn assert_files_busy(backend: &dyn OperationBackend) {
    let path = BackendPath("tracked.txt".into());
    let root = backend.paths().workspace_root().clone();
    let files = backend.files();
    let read = ReadBytesRequest { path: path.clone() };
    let write = WriteBytesRequest {
        path: path.clone(),
        content: vec![1],
        mode: WriteMode::Overwrite,
    };
    let temp = TempPathRequest {
        kind: TempPathKind::File,
        preferred_parent: None,
        prefix: None,
        suffix: None,
    };
    let glob = GlobRequest {
        pattern: "*".into(),
        base_dir: None,
        limit: None,
    };
    let grep = GrepRequest {
        query: "base".into(),
        base_dir: root,
        include: None,
        mode: GrepMode::Content,
        head_limit: None,
    };
    let export = ExportFileRequest {
        path: path.clone(),
        preferred_name: None,
    };
    let errors = [
        backend
            .paths()
            .resolve_path(ResolvePathRequest {
                raw_path: path.0.clone(),
                base: ResolveBase::WorkspaceRoot,
            })
            .await
            .err(),
        files.stat(&path).await.err(),
        files.read_bytes(read).await.err(),
        files.write_bytes(write).await.err(),
        files.create_dir_all(&BackendPath("new".into())).await.err(),
        files.temp_path(temp).await.err(),
        backend.search().glob(glob).await.err(),
        backend.search().grep(grep).await.err(),
        backend.export().export_file(export).await.err(),
    ];
    for error in errors {
        assert!(
            matches!(error, Some(OperationError::ExecutionFailed { .. })),
            "{error:?}"
        );
    }
}

// The inherited lock identifies the whole process family across PID namespaces.
fn descendants(mode: &str) -> ExecRequest {
    ExecRequest {
        command: "python3".into(),
        args: vec![
            "-c".into(),
            r#"import fcntl, os, signal, sys, time
lock = open('family.lock', 'w')
fcntl.flock(lock, fcntl.LOCK_EX)
if os.fork() == 0:
    os.setsid()
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    open('detached', 'w').close()
    time.sleep(60)
elif sys.argv[1] == 'exit':
    while not os.path.exists('detached'):
        time.sleep(.01)
else:
    if sys.argv[1] == 'timeout':
        signal.signal(signal.SIGTERM, lambda *_: None)
    time.sleep(60)
"#
            .into(),
            mode.into(),
            Id::new_v4().to_string(),
        ],
        timeout_ms: Some(if mode == "timeout" { 1500 } else { 15000 }),
        ..Default::default()
    }
}

fn assert_reaped(workspace: &Path) {
    assert!(workspace.join("detached").exists());
    fs::File::open(workspace.join("family.lock"))
        .unwrap()
        .try_lock()
        .unwrap();
}

async fn wait_detached(workspace: &Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !workspace.join("detached").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn foreground_exit_reaps_detached_process_before_unlocking_files() {
    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let backend = provider.attach(&instance).await.unwrap();
    let result = backend.exec().exec(descendants("exit")).await.unwrap();
    assert_eq!(result.exit_code, Some(0));
    assert_reaped(&workspace(&instance));
    let file = backend
        .files()
        .read_bytes(ReadBytesRequest {
            path: BackendPath("tracked.txt".into()),
        })
        .await
        .unwrap();
    assert_eq!(file, b"base");
}

async fn assert_checkpoint_busy(provider: &WorktreeProvider, instance: &ProviderInstance) {
    let capture = provider
        .checkpoint(ProviderCheckpointRequest {
            backend_id: instance.backend_id.clone(),
            instance_id: instance.instance_id.clone(),
            reason: ProviderLifecycleReason::UserRequested,
            correlation: Value::Null,
        })
        .await;
    assert!(matches!(
        capture,
        Err(ProviderControlError::UnsupportedCapability { .. })
    ));
}

async fn tool<F: std::future::Future>(operation: F) -> F::Output {
    crate::execution::OPERATION_CONTEXT
        .scope(
            platform_contracts_operation::OperationContext {
                turn_id: "parallel".into(),
                operation_id: Id::new_v4().to_string(),
            },
            operation,
        )
        .await
}

fn shell(command: &str) -> ExecRequest {
    ExecRequest {
        shell: Some("/bin/sh".into()),
        command: command.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn parallel_tools_share_reads_and_order_mutations() {
    let fixture = Fixture::new();
    check_parallel_tools(&fixture, fixture.provider()).await;
}

async fn check_parallel_tools(fixture: &Fixture, provider: WorktreeProvider) {
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let backend = provider.attach(&instance).await.unwrap();
    let control = backend.execution_control().unwrap();
    control.begin_turn("parallel").await.unwrap();
    let path = BackendPath("tracked.txt".into());
    let run = |cmd| tool(backend.exec().exec(shell(cmd)));
    let request = ReadBytesRequest { path: path.clone() };
    let read = || tool(backend.files().read_bytes(request.clone()));
    let write = tool(backend.files().write_bytes(WriteBytesRequest {
        path: path.clone(),
        content: b"written".to_vec(),
        mode: WriteMode::AtomicOverwrite,
    }));
    let first = run("printf first > tracked.txt");
    let a = read();
    let b = read();
    let second = run("cat tracked.txt && printf second > tracked.txt");
    let last = run("cat tracked.txt");
    // Submit in order without yielding to the spawned supervisor.
    tokio::pin!(first, a, b, second, write, last);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut a).is_pending());
    assert!(futures::poll!(&mut b).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert!(futures::poll!(&mut write).is_pending());
    assert!(futures::poll!(&mut last).is_pending());

    assert_eq!(first.await.unwrap().exit_code, Some(0));
    // No process lock is held between commands. The readers still have priority.
    assert_checkpoint_busy(&provider, &instance).await;
    let delete = ProviderDeleteRequest {
        backend_id: instance.backend_id.clone(),
        instance_id: Some(instance.instance_id.clone()),
        snapshot_id: None,
        reason: ProviderLifecycleReason::Release,
        correlation: Value::Null,
    };
    assert!(matches!(
        provider.delete(delete.clone()).await,
        Err(ProviderControlError::Conflict { .. })
    ));
    let shared = tokio::time::timeout(Duration::from_secs(2), b)
        .await
        .unwrap();
    assert_eq!(shared.unwrap(), b"first");
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(a.await.unwrap(), b"first");
    let result = second.await.unwrap();
    assert_eq!(result.exit_code, Some(0));
    assert_eq!(result.stdout, b"first");
    write.await.unwrap();
    let result = last.await.unwrap();
    assert_eq!(result.exit_code, Some(0));
    assert_eq!(result.stdout, b"written");
    control.finish_turn("parallel").await.unwrap();
    make_snapshot(&provider, &instance).await;
    assert!(provider.delete(delete).await.unwrap().deleted);
}

#[tokio::test]
async fn closing_admission_interrupts_queued_tools_before_command_cleanup() {
    for action in ["block", "cancel", "finish", "shutdown"] {
        let fixture = Fixture::new();
        let provider = fixture.provider();
        let instance = provider.create(fixture.create_request()).await.unwrap();
        let backend = provider.attach(&instance).await.unwrap();
        let control = backend.execution_control().unwrap();
        control.begin_turn("parallel").await.unwrap();
        let active = tool(backend.exec().exec(shell("true")));
        let queued = tool(backend.exec().exec(shell("touch unexpected")));
        let read = tool(backend.files().read_bytes(ReadBytesRequest {
            path: BackendPath("tracked.txt".into()),
        }));
        tokio::pin!(active, queued, read);
        assert!(futures::poll!(&mut active).is_pending());
        assert!(futures::poll!(&mut queued).is_pending());
        assert!(futures::poll!(&mut read).is_pending());

        let close = async {
            match action {
                "block" => control.block_turn("parallel"),
                "cancel" => control.cancel_turn("parallel").await,
                "finish" => control.finish_turn("parallel").await,
                _ => backend.shutdown().await,
            }
        };
        tokio::pin!(close);
        let closing = futures::poll!(&mut close);
        assert!(matches!(
            futures::poll!(&mut queued),
            std::task::Poll::Ready(Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            }))
        ));
        assert!(matches!(
            futures::poll!(&mut read),
            std::task::Poll::Ready(Err(_))
        ));
        match closing {
            std::task::Poll::Ready(result) => result.unwrap(),
            std::task::Poll::Pending => close.await.unwrap(),
        }
        let _ = active.await;
        assert!(!workspace(&instance).join("unexpected").exists());
    }
}

#[tokio::test]
async fn cancelling_exec_waits_for_detached_descendants_before_checkpoint() {
    let fixture = Fixture::new();
    check_cancellation(&fixture, fixture.provider()).await;
}

async fn check_cancellation(fixture: &Fixture, provider: WorktreeProvider) {
    use crate::execution::OPERATION_CONTEXT;
    use platform_contracts_operation::OperationContext;

    let instance = provider.create(fixture.create_request()).await.unwrap();
    let worktree = workspace(&instance);
    let backend = provider.attach(&instance).await.unwrap();
    let control = backend.execution_control().unwrap();
    control.begin_turn("running").await.unwrap();
    let rejected = OPERATION_CONTEXT
        .scope(
            OperationContext {
                turn_id: "running".into(),
                operation_id: "missing-cwd".into(),
            },
            backend.exec().exec(ExecRequest {
                command: "/bin/true".into(),
                cwd: Some(platform_contracts_operation::BackendPath(
                    worktree.join("missing").to_string_lossy().into_owned(),
                )),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(
        rejected,
        Err(platform_contracts_operation::OperationError::NotFound { .. })
    ));
    let command_backend = backend.clone();
    let command = tokio::spawn(async move {
        OPERATION_CONTEXT
            .scope(
                OperationContext {
                    turn_id: "running".into(),
                    operation_id: "exec".into(),
                },
                command_backend.exec().exec(descendants("cancel")),
            )
            .await
    });
    wait_detached(&worktree).await;
    let independent = fixture.provider();
    let other = independent.attach(&instance).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_checkpoint_busy(&independent, &instance).await;
        assert_files_busy(other.as_ref()).await;
        assert!(matches!(
            other.exec().exec(shell("true")).await,
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            })
        ));
    })
    .await
    .unwrap();
    assert_checkpoint_busy(&provider, &instance).await;
    control.cancel_turn("running").await.unwrap();
    assert_eq!(
        command.await.unwrap().unwrap().exit_code,
        Some(128 + libc::SIGTERM)
    );
    control.finish_turn("running").await.unwrap();
    assert_reaped(&worktree);
    make_snapshot(&provider, &instance).await;
}

#[cfg(target_os = "linux")]
mod bwrap {
    use super::*;

    fn open(fixture: &Fixture) -> WorktreeProvider {
        WorktreeProvider::open(fixture.config.clone(), WorktreeIsolation::Bwrap, &[]).unwrap()
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap and Linux namespaces"]
    async fn parallel_tools_share_reads_and_order_mutations() {
        let fixture = Fixture::new();
        check_parallel_tools(&fixture, open(&fixture)).await;
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap and Linux namespaces"]
    async fn data_directory_allows_private_runs_but_not_host_files() {
        use std::os::unix::fs::symlink;

        // Set HOME and the deployment directory only in the child test process.
        const CHILD: &str = "XG_WORKTREE_DATA_LAYOUT_CHILD";
        if std::env::var_os(CHILD).is_none() {
            for missing_home in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let data = root.path().join(".xgovernor");
                let home = if missing_home {
                    root.path().join("absent")
                } else {
                    root.path().to_owned()
                };
                let status = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--ignored",
                        "--exact",
                        "worktree::tests::bwrap::data_directory_allows_private_runs_but_not_host_files",
                    ])
                    .env(CHILD, "1")
                    .env("HOME", home)
                    .env("XGOVERNOR_DATA_DIR", &data)
                    .status()
                    .unwrap();
                assert!(status.success() && data.join("runs/id/worktree").is_dir());
            }
            return;
        }

        let mut fixture = Fixture::new();
        let data = PathBuf::from(std::env::var_os("XGOVERNOR_DATA_DIR").unwrap());
        let run = data.join("runs/id");
        fs::create_dir_all(&run).unwrap();
        fs::write(data.join("marker"), "private").unwrap();
        fixture.config.state_dir = data.join("current");
        symlink(&run, &fixture.config.state_dir).unwrap();
        let provider = open(&fixture);
        let instance = provider.create(fixture.create_request()).await.unwrap();
        let backend = provider.attach(&instance).await.unwrap();
        let script = r#"
test ! -e "$1"
test -f tracked.txt
test "$HOME" = /home/xg
test "$TMPDIR" = /tmp
touch result /tmp/temp "$HOME/cache"
"#;
        let result = backend
            .exec()
            .exec(ExecRequest {
                command: "/bin/sh".into(),
                args: vec![
                    "-ec".into(),
                    script.into(),
                    "check".into(),
                    data.join("marker").display().to_string(),
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            result.exit_code,
            Some(0),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(workspace(&instance).join("result").is_file());

        assert!(isolation::Bwrap::new(&data, &[], &[]).is_err());
        let rejects = |protected: &[PathBuf]| {
            matches!(
                WorktreeProvider::open(fixture.config.clone(), WorktreeIsolation::Bwrap, protected),
                Err(ProviderControlError::InvalidRequest { .. })
            )
        };
        assert!(rejects(&[data]));
        let home = std::env::home_dir().unwrap();
        if home.exists() {
            fs::create_dir(home.join(".rustup")).unwrap();
            let paths = WorktreeIsolation::Bwrap
                .resolve_read_only_paths(&["~/.rustup".into()])
                .unwrap();
            assert_eq!(paths, [home.join(".rustup")]);
            WorktreeProvider::open_with_paths(
                fixture.config.clone(),
                WorktreeIsolation::Bwrap,
                &[],
                &paths,
            )
            .unwrap();
            fs::create_dir(home.join(".config")).unwrap();
            symlink("/usr", home.join(".config/xg-go")).unwrap();
            assert!(rejects(&[]));
            fs::remove_file(home.join(".config/xg-go")).unwrap();
            symlink(&run, home.join(".ssh")).unwrap();
            assert!(rejects(&[]));
        }
    }

    #[tokio::test]
    async fn default_probe_reports_failures_without_blocking_recovery() {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(WorktreeIsolation::default(), WorktreeIsolation::Bwrap);
        let fixture = Fixture::new();
        let instance = fixture
            .provider()
            .create(fixture.create_request())
            .await
            .unwrap();
        let run = &fixture.config.state_dir;
        let probe = isolation::Bwrap::new(fixture._root.path(), &[], &[]).unwrap();
        let binary = run.join("bwrap");
        let failure = || probe.probe_with(run, &binary).unwrap_err().to_string();
        let missing = failure();
        assert!(missing.contains("Install bubblewrap") && missing.contains("worktree.isolation"));
        for (message, hint) in [
            (
                "Creating new namespace failed: Operation not permitted",
                "user.max_user_namespaces",
            ),
            ("Unknown option --remount-ro", "Upgrade bubblewrap"),
        ] {
            fs::write(
                &binary,
                format!("#!/bin/sh\necho '{message}' >&2\nexit 1\n"),
            )
            .unwrap();
            fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
            let error = failure();
            assert!(error.contains(hint) && error.contains(message), "{error}");
        }
        fs::remove_file(&binary).unwrap();
        let recovery = WorktreeProvider::open_for_recovery(run, "run-owner").unwrap();
        assert!(recovery.attach(&instance).await.is_err());
        let branch = workspace(&instance);
        let deleted = recovery
            .delete(ProviderDeleteRequest {
                backend_id: instance.backend_id,
                instance_id: Some(instance.instance_id),
                snapshot_id: None,
                reason: ProviderLifecycleReason::Release,
                correlation: Value::Null,
            })
            .await
            .unwrap();
        assert!(deleted.deleted && !branch.exists());
    }

    #[test]
    fn plan_rejects_aliases_and_redirected_mount_points() {
        use std::os::unix::fs::symlink;

        let fixture = Fixture::in_directory(tempfile::tempdir_in("/tmp").unwrap());
        let runs = fixture._root.path();
        let scratch = &fixture.config.state_dir;
        let workspace = scratch.join("workspace");
        let tmp = scratch.join("tmp");
        for path in [&tmp, &workspace, &scratch.join("home")] {
            fs::create_dir(path).unwrap();
        }
        let alias = runs.join("credentials");
        symlink(&workspace, &alias).unwrap();
        let plan = isolation::Bwrap::new(runs, &[alias], &[]).unwrap();
        assert!(plan
            .arguments(&workspace, scratch, &workspace, vec![])
            .is_err());
        let plan = isolation::Bwrap::new(runs, &[], &[]).unwrap();
        let args = plan
            .arguments(&workspace, scratch, &workspace, vec![])
            .unwrap();
        assert_eq!(args.iter().filter(|s| Path::new(s) == tmp).count(), 1);
        assert!(!args
            .iter()
            .any(|s| matches!(s.as_str(), "/etc" | "/opt" | "/sys")));
        let target = tmp.join(workspace.strip_prefix("/tmp").unwrap());
        fs::remove_dir(&target).unwrap();
        symlink(&workspace, target).unwrap();
        assert!(plan
            .arguments(&workspace, scratch, &workspace, vec![])
            .is_err());
    }

    #[test]
    fn read_only_paths_reject_conflicts_and_redirection() {
        use std::os::unix::fs::symlink;
        let base = tempfile::tempdir_in("/tmp").unwrap();
        let base = base.path();
        let runs = base.join("runs");
        let scratch = runs.join("id/scratch");
        let workspace = runs.join("id/worktrees/current");
        let tmp = scratch.join("tmp");
        let input = base.join("input");
        let key = base.join("credentials/key");
        let alias = base.join("alias");
        for dir in [
            &workspace,
            &tmp,
            &scratch.join("home"),
            &input,
            &base.join("credentials/sub"),
            &runs.join("sibling"),
        ] {
            fs::create_dir_all(dir).unwrap();
        }
        let file = input.join("file");
        fs::write(&file, "text").unwrap();
        fs::write(&key, "private").unwrap();
        symlink(&input, &alias).unwrap();
        symlink(&key, base.join("linked-key")).unwrap();
        symlink(&runs, base.join("linked-runs")).unwrap();
        symlink("cycle", base.join("cycle")).unwrap();

        let mode = WorktreeIsolation::Bwrap;
        let plan = |paths: &[PathBuf]| {
            let paths = mode.resolve_read_only_paths(paths)?;
            isolation::Bwrap::new(&runs, std::slice::from_ref(&key), &paths)?.arguments(
                &workspace,
                &scratch,
                &workspace,
                vec![],
            )
        };
        for path in [
            "".into(),
            ".".into(),
            "relative".into(),
            "~other".into(),
            "~".into(),
            "/".into(),
            "/usr/bin".into(),
            "/proc".into(),
            "/tmp".into(),
            base.to_owned(),
            base.join("missing"),
            base.join("cycle"),
            base.join("linked-key"),
            base.join("credentials"),
            base.join("credentials/sub"),
            base.join("linked-runs/sibling"),
            runs.clone(),
            runs.join("sibling"),
            scratch.clone(),
            tmp.clone(),
            workspace.clone(),
        ] {
            assert!(
                plan(std::slice::from_ref(&path)).is_err(),
                "{}",
                path.display()
            );
        }
        assert!(plan(&[input.clone(), input.clone()]).is_err());
        assert!(plan(&[input.clone(), alias.clone()]).is_err());
        assert!(plan(&[file.clone(), input.clone()]).is_err());
        assert!(plan(&[alias]).is_ok());
        let target = tmp.join(input.strip_prefix("/tmp").unwrap());
        fs::remove_dir(&target).unwrap();
        symlink(&workspace, &target).unwrap();
        assert!(plan(&[input.clone()]).is_err());
        fs::remove_file(&target).unwrap();
        fs::create_dir(&target).unwrap();
        symlink(&workspace, target.join("file")).unwrap();
        assert!(plan(&[file]).is_err());

        let future_key = input.join("credentials/token");
        let future =
            isolation::Bwrap::new(&runs, &[future_key], std::slice::from_ref(&input)).unwrap();
        assert!(future
            .arguments(&workspace, &scratch, &workspace, vec![])
            .is_err());

        let pinned = isolation::Bwrap::new(&runs, &[], std::slice::from_ref(&input)).unwrap();
        fs::rename(&input, base.join("original")).unwrap();
        symlink(&runs, &input).unwrap();
        assert!(pinned
            .arguments(&workspace, &scratch, &workspace, vec![])
            .is_err());
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap, Python venv, rustup, RPM and HTTPS"]
    async fn external_inputs_and_toolchains() {
        let fixture = Fixture::in_directory(tempfile::tempdir_in("/tmp").unwrap());
        let inputs = tempfile::tempdir_in("/tmp").unwrap();
        let patches = inputs.path().join("patches");
        let venv = inputs.path().join("venv");
        let spec = inputs.path().join("check.spec");
        fs::create_dir(&patches).unwrap();
        fs::write(
            patches.join("change.patch"),
            "--- a/sample\n+++ b/sample\n@@ -1 +1 @@\n-old\n+new\n",
        )
        .unwrap();
        fs::write(&spec, "Name: check\nVersion: 1\nRelease: 1\nLicense: MIT\nSummary: test\nBuildRequires: rpm\n%description\ntest\n%prep\ntouch %{_topdir}/prepared\n").unwrap();
        assert!(Command::new(isolation::PYTHON)
            .args(["-m", "venv", "--without-pip"])
            .arg(&venv)
            .status()
            .unwrap()
            .success());
        assert!(Command::new(venv.join("bin/python"))
            .args(["-c", "import site, pathlib; (pathlib.Path(site.getsitepackages()[0]) / 'external.py').write_text('value = 42')"])
            .status().unwrap().success());
        let rustup = PathBuf::from(std::env::var_os("RUSTUP_HOME").unwrap())
            .canonicalize()
            .unwrap();
        let cargo = Command::new("rustup")
            .args(["which", "cargo"])
            .output()
            .unwrap();
        assert!(cargo.status.success());
        let cargo = PathBuf::from(String::from_utf8(cargo.stdout).unwrap().trim())
            .canonicalize()
            .unwrap();
        assert!(cargo.starts_with(&rustup));
        let paths = [patches, venv, spec, rustup];
        let provider = WorktreeProvider::open_with_paths(
            fixture.config.clone(),
            WorktreeIsolation::Bwrap,
            &[],
            &paths,
        )
        .unwrap();
        let instance = provider.create(fixture.create_request()).await.unwrap();
        let backend = provider.attach(&instance).await.unwrap();
        let script = r#"
printf 'old\n' > sample
patch -p1 < "$1/change.patch"
grep -qx new sample
"$2/bin/python" -I - "$@" <<'PYTHON'
import errno, external, os, pathlib, sys
assert sys.prefix == sys.argv[2] and external.value == 42
for name in sys.argv[1:5]:
    path = pathlib.Path(name)
    assert os.statvfs(path).f_flag & os.ST_RDONLY, name
    if name == sys.argv[4]:
        continue  # Only attempt writes against disposable inputs.
    if path.is_dir():
        path /= "unexpected-write"
    try:
        path.open("ab")
    except OSError as exc:
        assert exc.errno == errno.EROFS, exc
    else:
        raise AssertionError(path)
PYTHON
export RUSTUP_HOME="$4" CARGO_HOME="$HOME/.cargo" PATH="$5:$PATH"
test "$(command -v cargo)" = "$5/cargo"
mkdir -p "$CARGO_HOME" src
printf '[package]\nname="sample"\nversion="0.1.0"\nedition="2021"\n' > Cargo.toml
echo 'fn main() {}' > src/main.rs
cargo build --offline
./target/debug/sample
rpm -q --whatprovides rpm
rpmbuild --define "_tmppath $TMPDIR" --define "_topdir $HOME/build" -bp "$3"
test -f "$HOME/build/prepared"
python3 -I - <<'PYTHON'
import http.client, socket, ssl
host = "repo.openeuler.org"
assert socket.getaddrinfo(host, 443)
context = ssl.create_default_context()
assert context.get_ca_certs()
conn = http.client.HTTPSConnection(host, timeout=15, context=context)
conn.request("HEAD", "/")
assert conn.getresponse().status < 500
PYTHON
"#;
        let mut args = vec!["-ec".into(), script.into(), "check".into()];
        args.extend(paths.iter().map(|p| p.display().to_string()));
        args.push(cargo.parent().unwrap().display().to_string());
        let result = backend
            .exec()
            .exec(ExecRequest {
                command: "/bin/sh".into(),
                args,
                timeout_ms: Some(90000),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            result.exit_code,
            Some(0),
            "{}\n{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap and Linux namespaces"]
    async fn confines_files_and_environment_under_tmp() {
        let fixture = Fixture::in_directory(tempfile::tempdir_in("/tmp").unwrap());
        let runs = fixture._root.path();
        git_at(runs, &["init", "-q"]);
        let provider = open(&fixture);
        let instance = provider.create(fixture.create_request()).await.unwrap();
        let mut sibling = fixture.create_request();
        sibling.correlation = Value::Null;
        let other = provider.create(sibling).await.unwrap();
        let backend = provider.attach(&instance).await.unwrap();
        let tmp = provider.temporary_directory(&instance.instance_id).unwrap();
        let scratch = tmp.parent().unwrap();
        let home = tempfile::tempdir_in(std::env::home_dir().unwrap()).unwrap();
        fs::create_dir(runs.join("other-run")).unwrap();
        let markers = [
            scratch.join("marker"),
            tmp.join("marker"),
            workspace(&other).join("marker"),
            runs.join("other-run/marker"),
            home.path().join("marker"),
        ];
        for path in &markers {
            fs::write(path, "private").unwrap();
        }
        let mut request = ExecRequest {
            command: "/usr/bin/python3".into(),
            args: vec![
                "-I".into(),
                "-c".into(),
                r#"
import os, pathlib, sys
assert os.environ['PATH'] == '/missing'
assert os.environ['HOME'] == '/home/xg' and os.environ['TMPDIR'] == '/tmp'
assert os.environ['LD_PRELOAD'] == '/missing/isolated.so'
assert os.statvfs('/').f_flag & os.ST_RDONLY
assert pathlib.Path('tracked.txt').read_text() == 'base'
assert pathlib.Path('/tmp/marker').read_text() == 'private'
for name in sys.argv[1:]:
    path = pathlib.Path(name)
    assert not path.exists(), name
    for action in [lambda: path.write_text('changed'), path.unlink]:
        try:
            action()
        except OSError:
            continue
        raise AssertionError(name)
"#
                .into(),
            ],
            env: Some(vec![
                ("PATH".into(), "/missing".into()),
                ("HOME".into(), "/missing".into()),
                ("TMPDIR".into(), "/missing".into()),
                ("LD_PRELOAD".into(), "/missing/isolated.so".into()),
            ]),
            ..Default::default()
        };
        request
            .args
            .extend(markers.iter().map(|path| path.display().to_string()));
        let result = backend.exec().exec(request).await.unwrap();
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert_eq!(result.exit_code, Some(0), "{stderr}");
        assert_eq!(stderr.matches("isolated.so").count(), 1, "{stderr}");
        for path in &markers {
            assert_eq!(fs::read(path).unwrap(), b"private");
        }
        let result = backend
            .exec()
            .exec(ExecRequest {
                command: "/bin/sh".into(),
                args: vec![
                    "-c".into(),
                    r#"test ! -e "$1" && test ! -e "$2" && test ! -e /etc/shadow &&
                   test ! -e "$3" && command -v git && ! git status"#
                        .into(),
                    "check".into(),
                    provider
                        .config
                        .state_dir
                        .join("ledger.sqlite")
                        .display()
                        .to_string(),
                    format!("/proc/{}/environ", std::process::id()),
                    scratch.join("execution.lock").display().to_string(),
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result.exit_code, Some(0));
        make_snapshot(&provider, &instance).await;
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap, Linux namespaces and GCC"]
    async fn builds_and_checkpoints_with_branch_private_tmp_and_home() {
        let fixture = Fixture::new();
        let provider = open(&fixture);
        let instance = provider.create(fixture.create_request()).await.unwrap();
        let mut sibling = fixture.create_request();
        sibling.correlation = Value::Null;
        let other = provider.create(sibling).await.unwrap();
        let a = provider.attach(&instance).await.unwrap();
        let b = provider.attach(&other).await.unwrap();
        let script = r#"
echo "$1" > /tmp/shared
echo "$1" > "$HOME/cache"
echo 'int main(void){return 0;}' | gcc -x c - -o program
./program
python3 -c 'import sys; assert open("/tmp/shared").read().strip() == open("/home/xg/cache").read().strip() == sys.argv[1]' "$1"
echo "$1" > result
"#;
        let build = |name: &str| ExecRequest {
            command: "/bin/sh".into(),
            args: vec!["-ec".into(), script.into(), "build".into(), name.into()],
            ..Default::default()
        };
        let (a, b) = tokio::join!(a.exec().exec(build("one")), b.exec().exec(build("two")));
        for result in [a.unwrap(), b.unwrap()] {
            assert_eq!(
                result.exit_code,
                Some(0),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
        }
        for (branch, expected) in [(&instance, "one\n"), (&other, "two\n")] {
            let tmp = provider.temporary_directory(&branch.instance_id).unwrap();
            let home = tmp.parent().unwrap().join("home");
            assert_eq!(fs::read_to_string(tmp.join("shared")).unwrap(), expected);
            assert_eq!(fs::read_to_string(home.join("cache")).unwrap(), expected);
        }
        let snapshot = make_snapshot(&provider, &instance).await;
        let restored = provider
            .load(load_request(&snapshot, "restored"))
            .await
            .unwrap();
        assert_eq!(
            fs::read(workspace(&restored).join("result")).unwrap(),
            b"one\n"
        );
        let tmp = provider.temporary_directory(&restored.instance_id).unwrap();
        assert!(!tmp.join("shared").exists());
        assert!(!tmp.parent().unwrap().join("home/cache").exists());
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap and Linux namespaces"]
    async fn reaps_on_exit_timeout_and_cancellation() {
        for mode in ["exit", "timeout"] {
            let fixture = Fixture::new();
            let provider = open(&fixture);
            let instance = provider.create(fixture.create_request()).await.unwrap();
            let backend = provider.attach(&instance).await.unwrap();
            let result = backend.exec().exec(descendants(mode)).await.unwrap();
            assert_eq!(result.timed_out, mode == "timeout");
            if mode == "exit" {
                assert_eq!(result.exit_code, Some(0));
            }
            assert_reaped(&workspace(&instance));
            make_snapshot(&provider, &instance).await;
        }
        let fixture = Fixture::new();
        check_cancellation(&fixture, open(&fixture)).await;
    }

    #[tokio::test]
    #[ignore = "requires bubblewrap and Linux namespaces"]
    async fn guard_death_fences_the_branch_and_stops_descendants() {
        let fixture = Fixture::new();
        let provider = open(&fixture);
        let instance = provider.create(fixture.create_request()).await.unwrap();
        let workspace = workspace(&instance);
        let backend = provider.attach(&instance).await.unwrap();
        let worker = backend.clone();
        let request = descendants("cancel");
        let tag = request.args.last().unwrap().clone();
        let handle = tokio::spawn(async move { worker.exec().exec(request).await });
        wait_detached(&workspace).await;
        // Only signal our own direct child with the matching command token.
        let children = fs::read_to_string("/proc/thread-self/children").unwrap();
        let guard = children
            .split_whitespace()
            .find(|pid| {
                fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|args| {
                    args.starts_with(b"/usr/bin/python3\0")
                        && args.split(|b| *b == 0).any(|arg| arg == tag.as_bytes())
                })
            })
            .unwrap()
            .parse::<i32>()
            .unwrap();
        assert_eq!(unsafe { libc::kill(guard, libc::SIGKILL) }, 0);
        assert!(matches!(
            handle.await.unwrap(),
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::RunningOrCompleted,
                ..
            })
        ));
        assert!(backend
            .files()
            .stat(&BackendPath("tracked.txt".into()))
            .await
            .is_err());
        let lock = fs::File::open(workspace.join("family.lock")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while lock.try_lock().is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}
