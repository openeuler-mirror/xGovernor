use super::baseline::{checkout, freeze, private_blobs, ROOT};
use super::*;
use std::os::unix::fs::{symlink, PermissionsExt};

pub(super) fn checkpoint(branch: &ProviderInstance) -> ProviderCheckpointRequest {
    ProviderCheckpointRequest {
        backend_id: branch.backend_id.clone(),
        instance_id: branch.instance_id.clone(),
        reason: ProviderLifecycleReason::UserRequested,
        correlation: Value::Null,
    }
}

#[tokio::test]
async fn pnpm_links_survive_baseline_checkpoint_restore_and_cleanup() {
    let fixture = Fixture::new();
    let source = &fixture.config.source_repository;
    let modules = "packages/core/node_modules";
    let store = "node_modules/.pnpm/vitest/node_modules/vitest";
    let tool = "../../../node_modules/.pnpm/vitest/node_modules/vitest";
    fs::write(source.join(".gitignore"), "node_modules/\n").unwrap();
    fs::create_dir_all(source.join(modules).join("@koota")).unwrap();
    fs::create_dir_all(source.join(store)).unwrap();
    fs::create_dir_all(source.join("packages/react")).unwrap();
    fs::write(source.join(store).join("cli"), "installed").unwrap();
    fs::write(source.join("packages/react/index.js"), "source").unwrap();
    symlink(tool, source.join(modules).join("vitest")).unwrap();
    symlink("../../../react", source.join(modules).join("@koota/react")).unwrap();

    let provider = fixture.provider();
    let (commit, _) = provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec![modules.into(), "node_modules".into()],
            Default::default(),
            vec![],
        )
        .await
        .unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({"commit": commit});
    let first = provider.create(request).await.unwrap();
    let branch = workspace(&first);
    let deps = branch.join(modules);
    assert_eq!(fs::read(deps.join("vitest/cli")).unwrap(), b"installed");
    assert_eq!(
        fs::read(deps.join("@koota/react/index.js")).unwrap(),
        b"source"
    );
    fs::write(deps.join("vitest/cli"), "updated").unwrap();
    fs::write(deps.join("@koota/react/index.js"), "edited").unwrap();
    symlink("react", branch.join("packages/current")).unwrap();
    symlink("../../current/index.js", deps.join("entry")).unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let restored = provider
        .load(load_request(&snapshot, "next"))
        .await
        .unwrap();
    let copy = workspace(&restored).join(modules);
    for (name, target) in [
        ("vitest", tool),
        ("@koota/react", "../../../react"),
        ("entry", "../../current/index.js"),
    ] {
        assert_eq!(fs::read_link(copy.join(name)).unwrap(), Path::new(target));
    }
    assert_eq!(fs::read(copy.join("vitest/cli")).unwrap(), b"updated");
    assert_eq!(fs::read(copy.join("entry")).unwrap(), b"edited");
    let mut request = load_request(&snapshot, "score");
    request.provider_options = json!({"environment_restore":"baseline"});
    let score = workspace(&provider.load(request).await.unwrap()).join(modules);
    assert_eq!(fs::read(score.join("vitest/cli")).unwrap(), b"installed");
    assert_eq!(
        fs::read(score.join("@koota/react/index.js")).unwrap(),
        b"edited"
    );
    assert!(!score.join("entry").is_symlink());
    drop(provider);
    assert!(
        WorktreeProvider::cleanup_run(&fixture.config.state_dir, "run-owner")
            .await
            .unwrap()
    );
    assert!(!copy.exists());
    assert_eq!(
        fs::read(source.join(store).join("cli")).unwrap(),
        b"installed"
    );
    assert_eq!(
        fs::read(source.join("packages/react/index.js")).unwrap(),
        b"source"
    );
}

#[tokio::test]
async fn restored_environment_replays_changes_without_sharing_files() {
    let fixture = checkout();
    let source = fixture.config.source_repository.join(ROOT);
    for name in ["tool", "removed", "file"] {
        fs::write(source.join(name), name).unwrap();
    }
    fs::create_dir(source.join("dir")).unwrap();
    fs::write(source.join("dir/child"), "old").unwrap();
    symlink("tool", source.join("link")).unwrap();
    let provider = fixture.provider();
    let mut request = freeze(&fixture, &provider).await;
    let first = provider.create(request.clone()).await.unwrap();
    request.correlation = Value::Null;
    let other = workspace(&provider.create(request).await.unwrap()).join(ROOT);
    let a = workspace(&first).join(ROOT);
    let before = private_blobs(&provider);
    let payload = a.join("payload");
    let modified = payload.metadata().unwrap().modified().unwrap();
    fs::write(&payload, "different bytes").unwrap();
    fs::File::open(payload)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    fs::create_dir_all(a.join("new/empty")).unwrap();
    fs::write(a.join("new/data"), "added").unwrap();
    fs::remove_file(a.join("removed")).unwrap();
    fs::set_permissions(a.join("tool"), fs::Permissions::from_mode(0o751)).unwrap();
    fs::remove_file(a.join("link")).unwrap();
    symlink("new/data", a.join("link")).unwrap();
    fs::remove_file(a.join("file")).unwrap();
    fs::create_dir(a.join("file")).unwrap();
    fs::write(a.join("file/child"), "child").unwrap();
    fs::remove_dir_all(a.join("dir")).unwrap();
    fs::write(a.join("dir"), "now a file").unwrap();

    let snapshot = make_snapshot(&provider, &first).await;
    assert_eq!(private_blobs(&provider), before);
    fs::remove_dir_all(&fixture.config.source_repository).unwrap();
    let restored = fixture
        .provider()
        .load(load_request(&snapshot, "next"))
        .await
        .unwrap();
    let b = workspace(&restored).join(ROOT);
    assert!(b.join("new/empty").is_dir());
    assert_eq!(fs::read(b.join("payload")).unwrap(), b"different bytes");
    assert_eq!(fs::read(b.join("new/data")).unwrap(), b"added");
    assert!(!b.join("removed").exists());
    assert_eq!(b.join("tool").metadata().unwrap().mode() & 0o777, 0o751);
    assert_eq!(
        fs::read_link(b.join("link")).unwrap(),
        Path::new("new/data")
    );
    assert_eq!(fs::read(b.join("file/child")).unwrap(), b"child");
    assert_eq!(fs::read(b.join("dir")).unwrap(), b"now a file");
    fs::write(b.join("payload"), "local").unwrap();
    assert_eq!(fs::read(a.join("payload")).unwrap(), b"different bytes");
    let frozen = provider
        .config
        .state_dir
        .join("environment/baseline")
        .join(ROOT);
    for untouched in [other, frozen] {
        assert_eq!(
            fs::read(untouched.join("payload")).unwrap(),
            b"installed bytes"
        );
        assert_eq!(fs::read(untouched.join("removed")).unwrap(), b"removed");
        assert_eq!(
            fs::read_link(untouched.join("link")).unwrap(),
            Path::new("tool")
        );
        assert_eq!(untouched.join("tool").metadata().unwrap().mode() & 0o111, 0);
        assert!(untouched.join("file").is_file());
        assert!(untouched.join("dir/child").is_file());
        assert!(!untouched.join("new").exists());
    }
}

#[tokio::test]
async fn product_only_restore_omits_assets_and_cannot_replace_an_execution_snapshot() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let path = workspace(&first);
    fs::write(path.join(ROOT).join("extra"), "candidate").unwrap();
    fs::write(path.join("answer"), "product").unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let mut request = load_request(&snapshot, "product");
    request.provider_options = json!({"environment_restore":"none"});
    let product = provider.load(request.clone()).await.unwrap();
    assert!(!workspace(&product).join(ROOT).exists());
    assert_eq!(
        fs::read(workspace(&product).join("answer")).unwrap(),
        b"product"
    );
    assert!(provider.checkpoint(checkpoint(&product)).await.is_err());
    request.provider_options = json!({"environment_restore":"full"});
    assert!(provider.load(request).await.is_err());
}

#[tokio::test]
async fn deleted_and_replaced_roots_round_trip_without_git_blobs() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let roots = ["app/assets", "cache", "deps"];
    fs::write(source.join(".gitignore"), "/app/assets/\n/cache/\n/deps/\n").unwrap();
    for root in &roots[1..] {
        fs::create_dir(source.join(root)).unwrap();
        fs::write(source.join(root).join("old"), "old").unwrap();
    }
    let provider = fixture.provider();
    let (commit, _) = provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            roots.map(String::from).into(),
            Default::default(),
            vec![],
        )
        .await
        .unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({"commit":commit});
    let first = provider.create(request).await.unwrap();
    let a = workspace(&first);
    let before = private_blobs(&provider);
    for root in roots {
        fs::remove_dir_all(a.join(root)).unwrap();
    }
    fs::write(a.join("cache"), "candidate cache").unwrap();
    symlink("tracked.txt", a.join("deps")).unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    assert_eq!(private_blobs(&provider), before);
    let b = workspace(
        &provider
            .load(load_request(&snapshot, "copy"))
            .await
            .unwrap(),
    );
    assert!(b.join(ROOT).symlink_metadata().is_err());
    assert_eq!(fs::read(b.join("cache")).unwrap(), b"candidate cache");
    assert_eq!(
        fs::read_link(b.join("deps")).unwrap(),
        Path::new("tracked.txt")
    );
}

#[tokio::test]
async fn exceeded_delta_budget_leaves_no_payload_and_can_retry() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let a = workspace(&first).join(ROOT);
    fs::write(a.join("one"), "a").unwrap();
    fs::write(a.join("two"), "b").unwrap();
    let env = provider.config.state_dir.join("environment");
    for (total_bytes, files) in [(Some(1), None), (None, Some(1))] {
        let limited = provider
            .clone()
            .with_environment_delta_limits(EnvironmentLimits {
                total_bytes,
                files,
                ..Default::default()
            });
        assert!(matches!(
            limited.checkpoint(checkpoint(&first)).await,
            Err(ProviderControlError::InvalidRequest { .. })
        ));
        for dir in ["deltas", "staging"] {
            let path = env.join(dir);
            assert!(!path.exists() || fs::read_dir(path).unwrap().next().is_none());
        }
    }
    fs::remove_file(a.join("two")).unwrap();
    let limited = provider.with_environment_delta_limits(EnvironmentLimits {
        files: Some(1),
        total_bytes: Some(1),
        ..Default::default()
    });
    make_snapshot(&limited, &first).await;
}

#[tokio::test]
async fn deleting_parent_snapshot_leaves_descendant_self_contained() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    fs::write(workspace(&first).join(ROOT).join("payload"), "changed").unwrap();
    let parent = make_snapshot(&provider, &first).await;
    let next = provider.load(load_request(&parent, "next")).await.unwrap();
    let child = provider.checkpoint(checkpoint(&next)).await.unwrap();
    let deltas = provider.config.state_dir.join("environment/deltas");
    for (snapshot, count) in [(&parent, 1), (&child, 0)] {
        let restored = provider
            .load(load_request(snapshot, &snapshot.snapshot_id.0))
            .await
            .unwrap();
        let payload = workspace(&restored).join(ROOT).join("payload");
        provider
            .delete(ProviderDeleteRequest {
                backend_id: first.backend_id.clone(),
                instance_id: None,
                snapshot_id: Some(snapshot.snapshot_id.clone()),
                reason: ProviderLifecycleReason::Release,
                correlation: Value::Null,
            })
            .await
            .unwrap();
        assert_eq!(fs::read_dir(&deltas).unwrap().count(), count);
        assert_eq!(fs::read(payload).unwrap(), b"changed");
    }
}

#[tokio::test]
async fn environment_links_cannot_escape_through_a_checkout_link() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let a = workspace(&first);
    symlink("../outside", a.join("redirect")).unwrap();
    symlink("../../redirect/file", a.join(ROOT).join("link")).unwrap();
    assert!(provider.checkpoint(checkpoint(&first)).await.is_err());
}

#[tokio::test]
async fn failed_environment_cleanup_retains_ownership_for_retry() {
    let fixture = checkout();
    let provider = fixture.provider();
    freeze(&fixture, &provider).await;
    let env = provider.config.state_dir.join("environment");
    let saved = env.with_file_name("saved");
    fs::rename(&env, &saved).unwrap();
    symlink(&saved, &env).unwrap();
    let run = provider.run_directory();
    assert!(WorktreeProvider::cleanup_run(run, "run-owner")
        .await
        .is_err());
    assert!(saved.join("baseline").is_dir());
    fs::remove_file(&env).unwrap();
    fs::rename(saved, &env).unwrap();
    assert!(WorktreeProvider::cleanup_run(run, "other-owner")
        .await
        .is_err());
    assert!(WorktreeProvider::cleanup_run(run, "run-owner")
        .await
        .unwrap());
    assert!(!env.exists());
}

#[tokio::test]
async fn checkout_file_replacing_an_environment_ancestor_survives_restore() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let parent = workspace(&first).join("app");
    fs::remove_dir_all(&parent).unwrap();
    fs::write(parent, "standalone").unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    for mode in ["full", "baseline"] {
        let mut request = load_request(&snapshot, mode);
        request.provider_options = json!({"environment_restore":mode});
        let next = provider.load(request).await.unwrap();
        assert_eq!(
            fs::read(workspace(&next).join("app")).unwrap(),
            b"standalone"
        );
    }
}

#[tokio::test]
async fn unchanged_link_cannot_escape_after_an_intermediate_directory_is_replaced() {
    let fixture = checkout();
    let source = fixture.config.source_repository.join(ROOT);
    fs::create_dir(source.join("pkg")).unwrap();
    symlink("pkg/../payload", source.join("link")).unwrap();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let pkg = workspace(&first).join(ROOT).join("pkg");
    fs::remove_dir(&pkg).unwrap();
    // The new link alone stays inside the workspace. The original link
    // now walks one directory above it.
    symlink("../..", pkg).unwrap();
    assert!(provider.checkpoint(checkpoint(&first)).await.is_err());
}

#[tokio::test]
async fn protected_host_file_cannot_be_linked_into_an_environment_delta() {
    let fixture = checkout();
    let protected = fixture._root.path().join("approval");
    fs::write(&protected, [0xff; 32]).unwrap();
    let provider = WorktreeProvider::open(
        fixture.config.clone(),
        WorktreeIsolation::None,
        std::slice::from_ref(&protected),
    )
    .unwrap();
    let request = freeze(&fixture, &provider).await;
    let branch = provider.create(request).await.unwrap();
    let alias = workspace(&branch).join(ROOT).join("data");
    fs::hard_link(&protected, &alias).unwrap();
    assert!(provider.checkpoint(checkpoint(&branch)).await.is_err());
    fs::remove_file(alias).unwrap();
    make_snapshot(&provider, &branch).await;
}

#[tokio::test]
async fn sensitive_candidate_assets_are_rejected_before_publication() {
    let fixture = checkout();
    let provider = fixture.provider();
    let secret = "fixture-private-value";
    let (commit, _) = provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec![ROOT.into()],
            Default::default(),
            vec![secret.into()],
        )
        .await
        .unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({"commit": commit});
    let first = provider.create(request).await.unwrap();
    let assets = workspace(&first).join(ROOT);
    for (name, value) in [
        (".npmrc", "registry=local"),
        (".env.test", "setting=value"),
        (".env.example", "PASSWORD=do-not-publish"),
        ("bundle.pem", "-----BEGIN PRIVATE KEY-----"),
        ("payload", "-----BEGIN OPENSSH PRIVATE KEY-----"),
        ("new", secret),
    ] {
        let path = assets.join(name);
        fs::write(&path, value).unwrap();
        let error = provider.checkpoint(checkpoint(&first)).await.unwrap_err();
        assert!(!error.to_string().contains(value));
        fs::remove_file(path).unwrap();
    }
    // Reopening cannot silently drop the original content checks.
    fs::write(assets.join("new"), secret).unwrap();
    assert!(fixture
        .provider()
        .checkpoint(checkpoint(&first))
        .await
        .is_err());
    let env = provider.config.state_dir.join("environment");
    for dir in ["deltas", "staging"] {
        let path = env.join(dir);
        assert!(!path.exists() || fs::read_dir(path).unwrap().next().is_none());
    }
}

#[tokio::test]
async fn equal_length_delta_corruption_rolls_back_the_checkout() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    fs::write(workspace(&first).join(ROOT).join("payload"), "candidate").unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let state = &provider.config.state_dir;
    let delta = state
        .join("environment/deltas")
        .join(&snapshot.snapshot_id.0);
    let payload = fs::read_dir(delta)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| fs::read(p).unwrap() == b"candidate")
        .unwrap();
    fs::write(&payload, "corrupted").unwrap();
    let request = load_request(&snapshot, "restore");
    assert!(provider.load(request.clone()).await.is_err());
    assert_eq!(provider.list_instances().await.unwrap().len(), 1);
    assert_eq!(fs::read_dir(state.join("worktrees")).unwrap().count(), 1);
    fs::write(payload, "candidate").unwrap();
    provider.load(request).await.unwrap();
}

#[tokio::test]
async fn interrupted_delta_publication_is_reclaimed_by_request_after_reopen() {
    use std::os::unix::process::ExitStatusExt;
    const RUN: &str = "XG_TEST_DELTA_RUN";
    if let Some(root) = std::env::var_os(RUN) {
        let root = PathBuf::from(root);
        let provider = WorktreeProvider::open(
            WorktreeConfig {
                state_dir: root.join("run"),
                source_repository: root.join("source"),
            },
            WorktreeIsolation::None,
            &[],
        )
        .unwrap();
        let first = provider.list_instances().await.unwrap().pop().unwrap();
        let git = root.join("git");
        // Interrupt only this test subprocess, after the delta rename and
        // before Git publishes the snapshot ref.
        fs::write(
            &git,
            format!(
                r#"#!/bin/sh
case " $* " in
    *" update-ref refs/xgovernor/snapshots/"*)
        [ "$PPID" = "{}" ] && kill -KILL "$PPID"
        exit 1 ;;
esac
PATH="$XG_TEST_GIT_PATH" exec git "$@"
"#,
                std::process::id()
            ),
        )
        .unwrap();
        fs::set_permissions(git, fs::Permissions::from_mode(0o700)).unwrap();
        make_snapshot(&provider, &first).await;
        unreachable!();
    }
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    fs::write(workspace(&first).join(ROOT).join("payload"), "changed").unwrap();
    drop(provider);
    let root = fixture._root.path();
    let path = std::env::var_os("PATH").unwrap();
    let search = std::iter::once(root.to_owned()).chain(std::env::split_paths(&path));
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", std::thread::current().name().unwrap()])
        .env(RUN, root)
        .env("XG_TEST_GIT_PATH", &path)
        .env("PATH", std::env::join_paths(search).unwrap())
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    let run = &fixture.config.state_dir;
    let deltas = run.join("worktree/environment/deltas");
    assert_eq!(fs::read_dir(&deltas).unwrap().count(), 1);
    let provider = WorktreeProvider::open_for_recovery(run, "run-owner").unwrap();
    let result = provider
        .delete(ProviderDeleteRequest {
            backend_id: first.backend_id,
            instance_id: None,
            snapshot_id: Some(ProviderSnapshotId("request:capture".into())),
            reason: ProviderLifecycleReason::Release,
            correlation: Value::Null,
        })
        .await
        .unwrap();
    assert!(result.deleted);
    assert_eq!(fs::read_dir(deltas).unwrap().count(), 0);
    assert_eq!(provider.list_instances().await.unwrap().len(), 1);
}

#[tokio::test]
async fn link_to_unsaved_checkout_directory_is_rejected_before_publication() {
    let fixture = checkout();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let branch = workspace(&first);
    let target = branch.join("cache");
    fs::create_dir(&target).unwrap();
    symlink("../../cache", branch.join(ROOT).join("link")).unwrap();
    let error = provider
        .checkpoint(checkpoint(&first))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("root=") && error.contains("relative=") && error.contains("unsaved"));

    // A file gives Git a tree to restore at the same path.
    fs::write(target.join("data"), "saved").unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let next = provider
        .load(load_request(&snapshot, "next"))
        .await
        .unwrap();
    assert_eq!(
        fs::read(workspace(&next).join(ROOT).join("link/data")).unwrap(),
        b"saved"
    );
}

#[tokio::test]
async fn reopened_provider_rejects_link_payloads_but_keeps_metadata_changes() {
    let fixture = checkout();
    let provider = fixture.provider();
    let source = fixture.config.source_repository.join(ROOT);
    symlink("payload", source.join("link")).unwrap();
    let (commit, _) = provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec![ROOT.into()],
            Default::default(),
            vec!["fixture-private-value".into()],
        )
        .await
        .unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({"commit": commit});
    let first = provider.create(request).await.unwrap();
    let assets = workspace(&first).join(ROOT);
    let reopened = fixture.provider();
    symlink("payload", assets.join("new")).unwrap();
    assert!(reopened.checkpoint(checkpoint(&first)).await.is_err());
    fs::remove_file(assets.join("new")).unwrap();
    fs::remove_file(assets.join("link")).unwrap();
    symlink("./payload", assets.join("link")).unwrap();
    assert!(reopened.checkpoint(checkpoint(&first)).await.is_err());

    let saved = make_snapshot(&provider, &first).await;
    let copy = reopened.load(load_request(&saved, "copy")).await.unwrap();
    let restored = workspace(&copy).join(ROOT);
    assert_eq!(
        fs::read_link(restored.join("link")).unwrap(),
        Path::new("./payload")
    );
    fs::remove_file(restored.join("link")).unwrap();
    fs::set_permissions(restored.join("payload"), fs::Permissions::from_mode(0o751)).unwrap();
    let metadata = reopened.checkpoint(checkpoint(&copy)).await.unwrap();
    let next = reopened
        .load(load_request(&metadata, "next"))
        .await
        .unwrap();
    let tree = workspace(&next).join(ROOT);
    assert!(!tree.join("link").is_symlink());
    assert_eq!(
        tree.join("payload").metadata().unwrap().mode() & 0o777,
        0o751
    );
    WorktreeProvider::cleanup_run(reopened.run_directory(), "run-owner")
        .await
        .unwrap();
}

#[tokio::test]
async fn baseline_omits_links_to_a_renamed_package_without_importing_candidate_assets() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir(source.join("react")).unwrap();
    fs::write(source.join("react/index.js"), "source").unwrap();
    symlink("../../react", source.join(ROOT).join("pkg")).unwrap();
    symlink("pkg/index.js", source.join(ROOT).join("entry")).unwrap();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let branch = workspace(&first);
    fs::rename(branch.join("react"), branch.join("ui")).unwrap();
    let assets = branch.join(ROOT);
    fs::write(assets.join("payload"), "candidate").unwrap();
    fs::remove_file(assets.join("pkg")).unwrap();
    symlink("../../ui", assets.join("pkg")).unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let full = provider
        .load(load_request(&snapshot, "continue"))
        .await
        .unwrap();
    assert_eq!(
        fs::read(workspace(&full).join(ROOT).join("entry")).unwrap(),
        b"source"
    );
    let mut request = load_request(&snapshot, "score");
    request.provider_options = json!({"environment_restore":"baseline"});
    let score = workspace(&provider.load(request).await.unwrap());
    assert_eq!(fs::read(score.join("ui/index.js")).unwrap(), b"source");
    assert_eq!(
        fs::read(score.join(ROOT).join("payload")).unwrap(),
        b"installed bytes"
    );
    for link in ["pkg", "entry"] {
        assert!(!score.join(ROOT).join(link).is_symlink());
    }

    symlink("../outside", branch.join("react")).unwrap();
    let unsafe_snapshot = provider.checkpoint(checkpoint(&first)).await.unwrap();
    let mut request = load_request(&unsafe_snapshot, "unsafe");
    request.provider_options = json!({"environment_restore":"baseline"});
    let error = provider.load(request).await.unwrap_err().to_string();
    assert!(error.contains("relative=") && error.contains("leaves workspace"));
}

#[tokio::test]
async fn scoring_omits_children_of_a_source_directory_replaced_by_a_file() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir_all(source.join("tools/build")).unwrap();
    fs::write(source.join("tools/build/cli"), "original").unwrap();
    symlink("../../tools/build/cli", source.join(ROOT).join("cli")).unwrap();
    let provider = fixture.provider();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let branch = workspace(&first);
    fs::remove_dir_all(branch.join("tools/build")).unwrap();
    fs::write(branch.join("tools/build"), "standalone").unwrap();
    assert!(provider.checkpoint(checkpoint(&first)).await.is_err());

    let cli = branch.join(ROOT).join("cli");
    fs::remove_file(&cli).unwrap();
    symlink("../../tools/build", &cli).unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let full = provider
        .load(load_request(&snapshot, "full"))
        .await
        .unwrap();
    assert_eq!(
        fs::read(workspace(&full).join(ROOT).join("cli")).unwrap(),
        b"standalone"
    );
    let mut request = load_request(&snapshot, "score");
    request.provider_options = json!({"environment_restore":"baseline"});
    let score = workspace(&provider.load(request).await.unwrap());
    assert_eq!(fs::read(score.join("tools/build")).unwrap(), b"standalone");
    assert!(!score.join(ROOT).join("cli").is_symlink());
}

#[tokio::test]
async fn restoring_nested_dependencies_does_not_revive_a_deleted_package() {
    let fixture = Fixture::new();
    let source = &fixture.config.source_repository;
    let nested = "packages/react/node_modules";
    fs::write(source.join(".gitignore"), "node_modules/\n").unwrap();
    fs::create_dir(source.join("node_modules")).unwrap();
    fs::create_dir_all(source.join(nested)).unwrap();
    fs::write(source.join("packages/react/index.js"), "source").unwrap();
    fs::write(source.join(nested).join("tool"), "installed").unwrap();
    symlink("../packages/react", source.join("node_modules/react")).unwrap();
    symlink("react/node_modules/tool", source.join("node_modules/alias")).unwrap();
    symlink(
        "../packages/react/node_modules/tool",
        source.join("node_modules/direct"),
    )
    .unwrap();
    let provider = fixture.provider();
    let (commit, _) = provider
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec!["node_modules".into(), nested.into()],
            Default::default(),
            vec![],
        )
        .await
        .unwrap();
    let mut request = fixture.create_request();
    request.provider_options = json!({"commit": commit});
    let first = provider.create(request).await.unwrap();
    let branch = workspace(&first);
    fs::remove_dir_all(branch.join("packages/react")).unwrap();
    fs::remove_dir_all(branch.join("node_modules")).unwrap();
    let snapshot = make_snapshot(&provider, &first).await;
    let mut request = load_request(&snapshot, "score");
    request.provider_options = json!({"environment_restore":"baseline"});
    let score = workspace(&provider.load(request).await.unwrap());
    assert_eq!(
        fs::read(score.join("node_modules/direct")).unwrap(),
        b"installed"
    );
    assert!(!score.join("node_modules/react").is_symlink());
    assert!(!score.join("node_modules/alias").is_symlink());
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires bubblewrap and Linux namespaces"]
async fn absolute_tools_require_a_read_only_mount_for_capture_and_restore() {
    let fixture = checkout();
    let link = fixture.config.source_repository.join(ROOT).join("python");
    symlink("/usr/bin/python3", &link).unwrap();
    let plain = fixture.provider();
    let error = plain
        .snapshot_checkout_with_environment(
            fixture.commit.clone(),
            vec![ROOT.into()],
            Default::default(),
            vec![],
        )
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("read_only_paths") && !error.contains("/usr/bin"));
    let tools = tempfile::tempdir_in("/tmp").unwrap();
    let exe = tools.path().join("tool");
    fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();
    symlink(&exe, link.with_file_name("tool")).unwrap();
    let sensitive = tools.path().join(".env");
    fs::write(&sensitive, "secret").unwrap();
    fs::set_permissions(&sensitive, fs::Permissions::from_mode(0o755)).unwrap();
    let provider = WorktreeProvider::open_with_paths(
        fixture.config.clone(),
        WorktreeIsolation::Bwrap,
        &[],
        &[tools.path().to_owned()],
    )
    .unwrap();
    let first = provider
        .create(freeze(&fixture, &provider).await)
        .await
        .unwrap();
    let backend = provider.attach(&first).await.unwrap();
    let result = backend
        .exec()
        .exec(shell("app/assets/python -V && app/assets/tool"))
        .await
        .unwrap();
    assert_eq!(result.exit_code, Some(0));
    let snapshot = make_snapshot(&provider, &first).await;
    let next = provider
        .load(load_request(&snapshot, "next"))
        .await
        .unwrap();
    assert_eq!(
        fs::read_link(workspace(&next).join(ROOT).join("tool")).unwrap(),
        exe
    );
    assert!(plain.load(load_request(&snapshot, "plain")).await.is_err());
    let bad = workspace(&first).join(ROOT).join("bad");
    symlink("/usr/bin/python3", tools.path().join("redirect")).unwrap();
    for target in [
        sensitive,
        PathBuf::from("/etc/passwd"),
        PathBuf::from("/usr/bin"),
        PathBuf::from("/usr/../usr/bin/python3"),
        tools.path().join("redirect"),
    ] {
        symlink(target, &bad).unwrap();
        assert!(provider.checkpoint(checkpoint(&first)).await.is_err());
        fs::remove_file(&bad).unwrap();
    }
}
