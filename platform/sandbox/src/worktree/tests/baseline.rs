use super::*;
use std::os::unix::fs::{symlink, PermissionsExt};

pub(super) const ROOT: &str = "app/assets";

pub(super) fn checkout() -> Fixture {
    let fixture = Fixture::new();
    let source = &fixture.config.source_repository;
    fs::write(source.join(".gitignore"), "/app/assets/\n").unwrap();
    let assets = source.join(ROOT);
    fs::create_dir_all(&assets).unwrap();
    fs::write(assets.join("payload"), "installed bytes").unwrap();
    fixture
}

async fn capture(
    fixture: &Fixture,
    provider: &WorktreeProvider,
    root: &str,
) -> Result<(String, SourceIndex)> {
    provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec![root.into()],
            EnvironmentLimits::default(),
            vec![],
        )
        .await
}

pub(super) async fn freeze(
    fixture: &Fixture,
    provider: &WorktreeProvider,
) -> ProviderCreateRequest {
    let (commit, index) = capture(fixture, provider, &format!("{ROOT}/"))
        .await
        .unwrap();
    assert!(index.environment_roots.contains(Path::new(ROOT)));
    let mut request = fixture.create_request();
    request.provider_options = json!({ "commit": commit });
    request
}

pub(super) fn private_blobs(provider: &WorktreeProvider) -> std::collections::BTreeSet<String> {
    let repo = provider.repository().directory;
    git_at(
        &repo,
        &[
            "cat-file",
            "--batch-all-objects",
            "--batch-check=%(objecttype) %(objectname)",
        ],
    )
    .lines()
    .filter_map(|s| s.strip_prefix("blob ").map(str::to_owned))
    .collect::<std::collections::BTreeSet<_>>()
}

#[tokio::test]
async fn branches_reuse_the_frozen_tree_after_source_replacement_and_removal() {
    let fixture = checkout();
    let provider = fixture.provider();
    let request = freeze(&fixture, &provider).await;
    let source = &fixture.config.source_repository;
    fs::write(source.join(ROOT).join("payload"), "replacement").unwrap();
    let first = provider.create(request.clone()).await.unwrap();
    fs::remove_dir_all(source).unwrap();
    let mut next = request;
    next.correlation = json!({"request_id": "new"});
    let second = fixture.provider().create(next).await.unwrap();
    for instance in [first, second] {
        assert_eq!(
            fs::read(workspace(&instance).join(ROOT).join("payload")).unwrap(),
            b"installed bytes"
        );
    }
}

#[tokio::test]
async fn branch_writes_deletions_and_additions_are_private() {
    let fixture = checkout();
    let source = fixture.config.source_repository.join(ROOT);
    fs::write(source.join("keep"), "keep").unwrap();
    let provider = fixture.provider();
    let request = freeze(&fixture, &provider).await;
    let first = provider.create(request).await.unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let second = provider
        .load(load_request(&snapshot, "next"))
        .await
        .unwrap();
    let a = workspace(&first).join(ROOT);
    let b = workspace(&second).join(ROOT);
    let frozen = provider
        .config
        .state_dir
        .join("environment/baseline")
        .join(ROOT);
    let mut identities = std::collections::HashSet::new();
    for path in [&a, &b, &frozen, &source] {
        let meta = path.join("payload").metadata().unwrap();
        assert!(identities.insert((meta.dev(), meta.ino())));
    }
    fs::write(a.join("payload"), "changed").unwrap();
    fs::remove_file(a.join("keep")).unwrap();
    fs::write(a.join("new"), "new").unwrap();
    for path in [b, frozen, source] {
        assert_eq!(fs::read(path.join("payload")).unwrap(), b"installed bytes");
        assert_eq!(fs::read(path.join("keep")).unwrap(), b"keep");
        assert!(!path.join("new").exists());
    }
}

#[tokio::test]
async fn internal_relative_link_executes_the_branch_copy() {
    let fixture = checkout();
    let assets = fixture.config.source_repository.join(ROOT);
    for dir in [".bin", "pkg", "empty"] {
        fs::create_dir(assets.join(dir)).unwrap();
    }
    let script = assets.join("pkg/cli.sh");
    fs::write(&script, "#!/bin/sh\nprintf ready\n").unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o751)).unwrap();
    symlink("../pkg/cli.sh", assets.join(".bin/tool")).unwrap();
    let provider = fixture.provider();
    let request = freeze(&fixture, &provider).await;
    let branch = workspace(&provider.create(request).await.unwrap()).join(ROOT);
    assert!(branch.join("empty").is_dir());
    assert_eq!(
        branch.join("pkg/cli.sh").metadata().unwrap().mode() & 0o777,
        0o751
    );
    let tool = branch.join(".bin/tool");
    assert_eq!(fs::read_link(&tool).unwrap(), Path::new("../pkg/cli.sh"));
    assert_eq!(Command::new(tool).output().unwrap().stdout, b"ready");
}

#[tokio::test]
async fn protected_file_aliases_block_capture_and_leave_no_staging_tree() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let protected = fixture._root.path().join("approval");
    let asset = source.join(ROOT).join("payload");
    symlink(&asset, &protected).unwrap();
    let provider = WorktreeProvider::open(
        fixture.config.clone(),
        WorktreeIsolation::None,
        std::slice::from_ref(&protected),
    )
    .unwrap();
    let env = provider.config.state_dir.join("environment");
    assert!(capture(&fixture, &provider, ROOT).await.is_err());
    assert!(!env.exists());

    fs::remove_file(&protected).unwrap();
    fs::hard_link(&asset, &protected).unwrap();
    assert!(capture(&fixture, &provider, ROOT).await.is_err());
    assert!(!env.exists());
    assert!(provider.repository().resolve(SOURCE_REF).unwrap().is_none());

    fs::remove_file(&protected).unwrap();
    fs::write(&protected, [0xff; 32]).unwrap();
    freeze(&fixture, &provider).await;
}

#[tokio::test]
async fn failed_admission_discards_the_partial_tree_and_allows_retry() {
    let fixture = checkout();
    let provider = fixture.provider();
    let state = &provider.config.state_dir;
    let children = || {
        fs::read_dir(state)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = children();
    let extra = fixture.config.source_repository.join(ROOT).join("extra");
    fs::write(&extra, "second file").unwrap();
    let result = provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec![ROOT.into()],
            EnvironmentLimits {
                files: Some(1),
                ..Default::default()
            },
            vec![],
        )
        .await;
    assert!(result.is_err());
    assert_eq!(children(), before);
    freeze(&fixture, &provider).await;
}

#[tokio::test]
async fn source_import_and_checkpoint_never_store_installed_blobs() {
    let mut fixture = checkout();
    let source = &fixture.config.source_repository;
    let path = "app/assets/payload";
    // HEAD still tracks an old version, while the current index excludes it.
    git_at(source, &["add", "-f", path]);
    fixture.commit = commit_fixture(source);
    git_at(source, &["rm", "--cached", path]);
    fs::write(source.join(path), "fresh ignored installation").unwrap();
    symlink("payload", source.join(ROOT).join("link")).unwrap();
    let oid = git_at(source, &["hash-object", path]);
    let provider = fixture.provider();
    let instance = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    assert_eq!(
        fs::read(workspace(&instance).join(path)).unwrap(),
        b"fresh ignored installation"
    );
    let blobs = || private_blobs(&provider);
    let before = blobs();
    assert!(!before.contains(&oid));
    make_snapshot(&provider, &instance).await;
    assert_eq!(blobs(), before);
    let env = provider.config.state_dir.join("environment");
    assert!(!env.join("deltas").exists());
    assert!(!env.join("staging").exists());
}

#[tokio::test]
async fn checkpoint_rejects_redirected_environment_ancestors() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let outside = tempfile::tempdir().unwrap();
    let app = workspace(&first).join("app");
    fs::remove_dir_all(&app).unwrap();
    symlink(outside.path(), app).unwrap();
    let err = provider
        .checkpoint(super::delta::checkpoint(&first))
        .await
        .unwrap_err();
    assert!(err
        .to_string()
        .contains("redirected environment root ancestor"));
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 0);
    assert_eq!(provider.list_instances().await.unwrap().len(), 1);
}

#[tokio::test]
async fn empty_selection_keeps_ignored_candidate_files_without_environment_state() {
    let fixture = checkout();
    let provider = fixture.provider();
    let (commit, _) = provider
        .snapshot_checkout(fixture.commit.clone())
        .await
        .unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({ "commit": commit });
    let first = provider.create(request).await.unwrap();
    let assets = workspace(&first).join(ROOT);
    assert!(!assets.exists());
    fs::create_dir_all(&assets).unwrap();
    fs::write(assets.join("payload"), "candidate").unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let second = provider
        .load(load_request(&snapshot, "next"))
        .await
        .unwrap();
    assert_eq!(
        fs::read(workspace(&second).join(ROOT).join("payload")).unwrap(),
        b"candidate"
    );
    assert!(!provider.config.state_dir.join("environment").exists());
}

#[tokio::test]
async fn cross_device_clone_falls_back_to_an_independent_complete_copy() {
    let fixture = checkout();
    let provider = fixture.provider();
    let bytes = [0xfe; 131_073];
    let name = "app/assets/pkg/binary";
    let source = fixture.config.source_repository.join(name);
    fs::create_dir(source.parent().unwrap()).unwrap();
    fs::write(source, bytes).unwrap();
    freeze(&fixture, &provider).await;
    let state = &provider.config.state_dir;
    let branch = tempfile::tempdir().unwrap();
    Baseline::open(state)
        .unwrap()
        .unwrap()
        .materialize_with(branch.path(), &Default::default(), |_, _| {
            Err(rustix::io::Errno::XDEV)
        })
        .unwrap();
    let file = branch.path().join(name);
    assert_eq!(fs::read(&file).unwrap(), bytes);
    fs::write(file, "branch edit").unwrap();
    assert_eq!(
        fs::read(state.join("environment/baseline").join(name)).unwrap(),
        bytes
    );
}

#[test]
fn redirected_checkout_link_prevents_baseline_publication() {
    let fixture = checkout();
    let provider = fixture.provider();
    let state = &provider.config.state_dir;
    let source = &fixture.config.source_repository;
    let alias = source.join("alias");
    symlink("tracked.txt", &alias).unwrap();
    symlink("../../alias", source.join(ROOT).join("entry")).unwrap();
    let pending = Baseline::stage(
        state,
        source,
        &[ROOT.into()],
        EnvironmentLimits::default(),
        CapturePolicy::default(),
    )
    .unwrap()
    .unwrap();

    fs::remove_file(&alias).unwrap();
    symlink("../outside", &alias).unwrap();
    let commit = commit_fixture(source);
    provider.repository().import(source, &commit).unwrap();
    assert!(pending.publish(source, &commit, || Ok(())).is_err());
    assert!(!state.join("environment").exists());
}

#[test]
fn changed_input_prevents_publication() {
    let fixture = checkout();
    let provider = fixture.provider();
    let state = &provider.config.state_dir;
    let source = &fixture.config.source_repository;
    let pending = Baseline::stage(
        state,
        source,
        &[ROOT.into()],
        EnvironmentLimits::default(),
        CapturePolicy::default(),
    )
    .unwrap()
    .unwrap();
    fs::write(source.join(ROOT).join("payload"), "changed").unwrap();
    assert!(pending.publish(source, &fixture.commit, || Ok(())).is_err());
    assert!(!state.join("environment").exists());
}

#[tokio::test]
async fn selected_roots_do_not_hide_adjacent_source_changes() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::remove_file(source.join("removed.txt")).unwrap();
    fs::create_dir(source.join("removed.txt")).unwrap();
    fs::write(source.join("removed.txt/new"), "replacement").unwrap();
    fs::write(source.join("app/source"), "untracked").unwrap();
    fs::write(source.join("tracked.txt"), "modified").unwrap();
    let provider = fixture.provider();
    let request = freeze(&fixture, &provider).await;
    let branch = workspace(&provider.create(request).await.unwrap());
    for (name, bytes) in [
        ("removed.txt/new", "replacement"),
        ("app/source", "untracked"),
        ("tracked.txt", "modified"),
    ] {
        assert_eq!(fs::read_to_string(branch.join(name)).unwrap(), bytes);
    }
}

#[tokio::test]
async fn frozen_paths_use_the_spelling_returned_by_the_filesystem() {
    let mut fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::write(source.join("app/main"), "code").unwrap();
    fixture.commit = commit_fixture(source);
    let provider = fixture.provider();
    for alias in ["App/assets", "app/Assets"] {
        assert!(capture(&fixture, &provider, alias).await.is_err());
    }
    let payload = git_at(source, &["hash-object", "app/assets/payload"]);
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let branch = workspace(&first);
    let sibling = branch.join("App");
    let distinct = !sibling.exists();
    if !distinct {
        // Rename through a third spelling so case-preserving filesystems
        // update the actual directory entry.
        fs::rename(branch.join("app"), branch.join("temporary")).unwrap();
        fs::rename(branch.join("temporary"), &sibling).unwrap();
        assert!(provider
            .checkpoint(ProviderCheckpointRequest {
                backend_id: first.backend_id.clone(),
                instance_id: first.instance_id.clone(),
                reason: ProviderLifecycleReason::UserRequested,
                correlation: Value::Null,
            })
            .await
            .is_err());
        fs::rename(&sibling, branch.join("temporary")).unwrap();
        fs::rename(branch.join("temporary"), branch.join("app")).unwrap();
    } else {
        fs::create_dir_all(sibling.join("assets")).unwrap();
        fs::write(sibling.join("assets/code"), "distinct").unwrap();
    }
    let snapshot = make_snapshot(&provider, &first).await;
    assert!(!private_blobs(&provider).contains(&payload));
    let restored = workspace(
        &provider
            .load(load_request(&snapshot, "restored"))
            .await
            .unwrap(),
    );
    assert_eq!(
        fs::read(restored.join("app/assets/payload")).unwrap(),
        b"installed bytes"
    );
    if distinct {
        assert_eq!(
            fs::read(restored.join("App/assets/code")).unwrap(),
            b"distinct"
        );
    }
}

#[tokio::test]
async fn a_seed_path_cannot_index_an_installed_file_through_an_alias() {
    let mut fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::rename(source.join("app"), source.join("temporary")).unwrap();
    fs::rename(source.join("temporary"), source.join("App")).unwrap();
    git_at(source, &["add", "-f", "App/assets/payload"]);
    fixture.commit = commit_fixture(source);
    git_at(source, &["rm", "--cached", "App/assets/payload"]);
    fs::rename(source.join("App"), source.join("temporary")).unwrap();
    fs::rename(source.join("temporary"), source.join("app")).unwrap();
    fs::write(source.join("app/assets/payload"), "new installation").unwrap();
    let oid = git_at(source, &["hash-object", "app/assets/payload"]);
    let provider = fixture.provider();
    let result = capture(&fixture, &provider, ROOT).await;
    assert_eq!(result.is_err(), source.join("App/assets").exists());
    assert!(!private_blobs(&provider).contains(&oid));
}

#[tokio::test]
async fn interrupted_capture_is_reclaimed_by_run_cleanup() {
    let fixture = interrupt_capture(false);
    let run = &fixture.config.state_dir;
    let env = run.join("worktree/environment");
    assert!(env.join("staging/app/assets/payload").is_file());
    assert!(WorktreeProvider::cleanup_run(run, "run-owner")
        .await
        .unwrap());
    assert!(!env.exists());
}

#[tokio::test]
async fn retry_recaptures_staging_and_uncommitted_baselines() {
    for (published, stale_ref) in [(false, false), (true, false), (true, true)] {
        let fixture = interrupt_capture(published);
        let provider = fixture.provider();
        let state = &provider.config.state_dir;
        if stale_ref {
            let repo = provider.repository();
            repo.import(&fixture.config.source_repository, &fixture.commit)
                .unwrap();
            repo.publish(SOURCE_REF, &fixture.commit).unwrap();
        }
        assert!(provider.create(fixture.create_request()).await.is_err());
        fs::write(
            fixture.config.source_repository.join(ROOT).join("payload"),
            "reinstalled",
        )
        .unwrap();
        let request = freeze(&fixture, &provider).await;
        assert!(capture(&fixture, &provider, ROOT).await.is_err());
        let branch = workspace(&provider.create(request).await.unwrap());
        assert_eq!(
            fs::read(branch.join(ROOT).join("payload")).unwrap(),
            b"reinstalled"
        );
        assert!(!state.join("environment/staging").exists());
    }
}

fn interrupt_capture(published: bool) -> Fixture {
    const CHILD: &str = "XG_TEST_INTERRUPT_CAPTURE";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let state = root.join("run/worktree");
        let source = root.join("source");
        let _lock = Ledger::open(&state).unwrap();
        let pending = Baseline::stage(
            &state,
            &source,
            &[ROOT.into()],
            EnvironmentLimits::default(),
            CapturePolicy::default(),
        )
        .unwrap()
        .unwrap();
        if std::env::var_os("XG_TEST_AFTER_RENAME").is_some() {
            fs::write(source.join("tracked.txt"), "updated source").unwrap();
            let commit = commit_fixture(&source);
            pending
                .publish(&source, &commit, || std::process::exit(0))
                .unwrap();
            unreachable!();
        }
        // Exit without unwinding, leaving the on-disk state for a new provider.
        std::process::exit(0);
    }
    let fixture = checkout();
    drop(fixture.provider());
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", std::thread::current().name().unwrap()])
        .env(CHILD, fixture._root.path())
        .env_remove("XG_TEST_AFTER_RENAME");
    if published {
        child.env("XG_TEST_AFTER_RENAME", "1");
    }
    assert!(child.status().unwrap().success());
    fixture
}

#[tokio::test]
async fn interrupted_freeze_can_retry_after_an_unchanged_import_in_the_same_second() {
    // The provider clears GIT_* variables. Pin Git's clock in an isolated
    // test process so the result does not depend on crossing a second.
    const ORIGINAL_PATH: &str = "XG_TEST_FIXED_GIT_DATE_PATH";
    if std::env::var_os(ORIGINAL_PATH).is_none() {
        let bin = tempfile::tempdir().unwrap();
        let git = bin.path().join("git");
        fs::write(
            &git,
            r#"#!/bin/sh
export GIT_AUTHOR_DATE="2025-01-01T00:00:00Z"
export GIT_COMMITTER_DATE="$GIT_AUTHOR_DATE"
PATH="$XG_TEST_FIXED_GIT_DATE_PATH" exec git "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(git, fs::Permissions::from_mode(0o700)).unwrap();
        let path = std::env::var_os("PATH").unwrap();
        let search = std::iter::once(bin.path().to_owned()).chain(std::env::split_paths(&path));
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", std::thread::current().name().unwrap()])
            .env(ORIGINAL_PATH, &path)
            .env("PATH", std::env::join_paths(search).unwrap())
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }

    let fixture = checkout();
    let provider = fixture.provider();
    let (old, _) = provider
        .snapshot_checkout(fixture.commit.clone())
        .await
        .unwrap();
    let (interrupted, _) = capture(&fixture, &provider, ROOT).await.unwrap();
    // Recreate the state after the baseline rename but before the ref update.
    provider
        .repository()
        .update_ref(SOURCE_REF, &old, Some(&interrupted))
        .unwrap();
    drop(provider);

    fs::write(
        fixture.config.source_repository.join(ROOT).join("payload"),
        "reinstalled",
    )
    .unwrap();
    let provider = fixture.provider();
    let request = freeze(&fixture, &provider).await;
    assert_ne!(request.provider_options["commit"], interrupted);
    let branch = workspace(&provider.create(request).await.unwrap());
    assert_eq!(
        fs::read(branch.join(ROOT).join("payload")).unwrap(),
        b"reinstalled"
    );
}

#[tokio::test]
async fn a_source_ref_without_assets_does_not_block_recapture() {
    let fixture = checkout();
    let provider = fixture.provider();
    provider
        .snapshot_checkout(fixture.commit.clone())
        .await
        .unwrap();
    fs::write(
        fixture.config.source_repository.join("tracked.txt"),
        "new code",
    )
    .unwrap();
    let request = freeze(&fixture, &provider).await;
    fs::remove_dir_all(&fixture.config.source_repository).unwrap();
    let branch = workspace(&provider.create(request).await.unwrap());
    assert_eq!(fs::read(branch.join("tracked.txt")).unwrap(), b"new code");
    assert_eq!(
        fs::read(branch.join(ROOT).join("payload")).unwrap(),
        b"installed bytes"
    );
}

#[tokio::test]
async fn existing_branch_or_snapshot_keeps_its_original_ignored_files() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider.create(fixture.create_request()).await.unwrap();
    fs::write(workspace(&first).join(".gitignore"), "/app/assets/\n").unwrap();
    let assets = workspace(&first).join(ROOT);
    fs::create_dir_all(&assets).unwrap();
    fs::write(assets.join("payload"), "branch state").unwrap();
    assert!(capture(&fixture, &provider, ROOT).await.is_err());
    let snapshot = make_snapshot(&provider, &first).await;
    provider
        .delete(ProviderDeleteRequest {
            backend_id: first.backend_id,
            instance_id: Some(first.instance_id),
            snapshot_id: None,
            reason: ProviderLifecycleReason::Release,
            correlation: Value::Null,
        })
        .await
        .unwrap();
    assert!(capture(&fixture, &provider, ROOT).await.is_err());
    let restored = workspace(
        &provider
            .load(load_request(&snapshot, "restore"))
            .await
            .unwrap(),
    );
    assert_eq!(
        fs::read(restored.join(ROOT).join("payload")).unwrap(),
        b"branch state"
    );
    assert!(!provider.config.state_dir.join("environment").exists());
}
