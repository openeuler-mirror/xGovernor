use super::*;
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        export::ExportFileRequest,
        filesystem::{
            ReadBytesRequest, TempPathKind, TempPathRequest, WriteBytesRequest, WriteMode,
        },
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
        let root = tempfile::tempdir().unwrap();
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
        WorktreeProvider::open(self.config.clone()).unwrap()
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

#[tokio::test]
async fn foreground_exit_reaps_detached_process_before_unlocking_files() {
    let fixture = Fixture::new();
    let provider = fixture.provider();
    let instance = provider.create(fixture.create_request()).await.unwrap();
    let backend = provider.attach(&instance).await.unwrap();
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "python3".into(),
            args: vec![
                "-c".into(),
                "import subprocess
child = subprocess.Popen(['sleep', '10'], start_new_session=True)
print(child.pid)
"
                .into(),
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, Some(0));
    let pid = String::from_utf8(result.stdout)
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
    let file = backend
        .files()
        .read_bytes(ReadBytesRequest {
            path: BackendPath("tracked.txt".into()),
        })
        .await
        .unwrap();
    assert_eq!(file, b"base");
}

#[tokio::test]
async fn cancelling_exec_waits_for_detached_descendants_before_checkpoint() {
    use crate::execution::OPERATION_CONTEXT;
    use platform_contracts_operation::OperationContext;

    let fixture = Fixture::new();
    let provider = fixture.provider();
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
                command_backend.exec().exec(ExecRequest {
                    command: "python3".into(),
                    args: vec![
                        "-c".into(),
                        "
import os, time
if os.fork() == 0:
    os.setsid()
    with open('child.pid', 'w') as f:
        f.write(str(os.getpid()))
    time.sleep(60)
else:
    time.sleep(60)
"
                        .into(),
                    ],
                    ..Default::default()
                }),
            )
            .await
    });
    let process = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(value) = fs::read_to_string(worktree.join("child.pid")) {
                if let Ok(pid) = value.parse::<i32>() {
                    break pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let other = fixture.provider().attach(&instance).await.unwrap();
    assert_files_busy(other.as_ref()).await;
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
    control.cancel_turn("running").await.unwrap();
    assert_eq!(
        command.await.unwrap().unwrap().exit_code,
        Some(128 + libc::SIGTERM)
    );
    control.finish_turn("running").await.unwrap();
    assert_eq!(unsafe { libc::kill(process, 0) }, -1);
    make_snapshot(&provider, &instance).await;
}
