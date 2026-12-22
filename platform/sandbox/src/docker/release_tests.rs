use super::*;
use std::time::Duration;

fn config(path: &std::path::Path) -> DockerConfig {
    DockerConfig {
        executable: "docker".into(),
        socket: "/var/run/docker.sock".into(),
        image: "ubuntu:24.04".into(),
        deployment: format!("release-test-{}", std::process::id()),
        tool_user: DEFAULT_TOOL_USER.into(),
        state_dir: path.into(),
        limits: DockerLimits::default(),
    }
}

fn request(id: &str) -> ProviderDeleteRequest {
    ProviderDeleteRequest {
        backend_id: BackendId("docker".into()),
        instance_id: Some(ProviderInstanceId(id.into())),
        snapshot_id: None,
        reason: ProviderLifecycleReason::ErrorCleanup,
        correlation: Value::Null,
    }
}

fn fixture(dir: &std::path::Path) -> DockerProvider {
    use std::os::unix::fs::PermissionsExt;
    let mut cfg = config(dir);
    let cli = dir.join("docker");
    cfg.executable = cli.to_string_lossy().into_owned();
    std::fs::write(
        dir.join("inspect"),
        json!([{"Id":"test","Config":{"Labels":{(LABEL):cfg.deployment}}}]).to_string(),
    )
    .unwrap();
    std::fs::write(
        &cli,
        r#"#!/bin/sh
set -eu
cd "$(dirname "$0")"
shift 2
case "$1" in
  info) echo / ;;
  container)
    if test -f gone; then echo "No such container: test" >&2; exit 1; fi
    cat inspect
    if test -f removing; then touch gone; fi ;;
  rm)
    echo rm >> calls
    case "$(cat mode)" in
      ok) touch gone; exit 0 ;;
      busy) touch removing; echo "removal of container test is already in progress" >&2 ;;
      missing) touch gone; echo "No such container: test" >&2 ;;
      denied) echo "permission denied" >&2 ;;
    esac
    exit 1 ;;
  *) exit 2 ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o700)).unwrap();
    DockerProvider::new(cfg).unwrap()
}

#[tokio::test]
async fn concurrent_removal_requires_confirmed_absence() {
    for mode in ["busy", "missing", "ok"] {
        let dir = tempfile::tempdir().unwrap();
        let p = fixture(dir.path());
        std::fs::write(dir.path().join("mode"), mode).unwrap();
        let (a, b) = tokio::join!(p.delete(request("test")), p.delete(request("test")));
        assert_ne!(a.unwrap().deleted, b.unwrap().deleted);
        assert_eq!(p.control("test").unwrap().state().unwrap(), "closed");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("calls"))
                .unwrap()
                .lines()
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn failed_release_stays_recoverable_by_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let p = fixture(dir.path());
    let control = p.control("test").unwrap();
    let instance = p.instance(&p.raw_inspect("test").await.unwrap()).unwrap();
    std::fs::write(dir.path().join("mode"), "denied").unwrap();
    assert!(matches!(p.delete(request("test")).await,
        Err(ProviderControlError::Transport{message}) if message.contains("permission denied")));
    assert!(matches!(
        p.wait_removed("test", Duration::from_millis(100)).await,
        Err(ProviderControlError::Timeout { .. })
    ));
    assert_eq!(control.state().unwrap(), "closing");
    std::fs::write(dir.path().join("mode"), "ok").unwrap();
    let guard = control.gate.lock().await;
    tokio::time::timeout(
        Duration::from_secs(3),
        p.maintain_instances(vec![instance.clone()]),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!dir.path().join("gone").exists());
    drop(guard);
    p.maintain_instances(vec![instance.clone()]).await.unwrap();
    assert_eq!(control.state().unwrap(), "closed");
    assert!(dir.path().join("gone").exists());
    p.maintain_instances(vec![instance]).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        2
    );
}

#[tokio::test]
#[ignore = "requires local Docker and ubuntu:24.04"]
async fn maintenance_skips_live_release_on_docker() {
    let dir = tempfile::tempdir().unwrap();
    let p = DockerProvider::new(config(dir.path())).unwrap();
    let out = p
        .config
        .checked(args(&[
            "create",
            "--pull=never",
            "--network=none",
            "--label",
            &format!("{LABEL}={}", p.config.deployment),
            &p.config.image,
            "true",
        ]))
        .await
        .unwrap();
    let id = String::from_utf8(out.stdout).unwrap();
    let id = id.trim();
    let instance = p.instance(&p.raw_inspect(id).await.unwrap()).unwrap();
    let control = p.control(id).unwrap();
    let guard = control.gate.lock().await;
    let release = p.delete(request(id));
    tokio::pin!(release);
    assert!(futures::poll!(&mut release).is_pending());
    assert_eq!(control.state().unwrap(), "closing");
    let sweep =
        tokio::time::timeout(Duration::from_secs(5), p.maintain_instances(vec![instance])).await;
    let present = p.raw_inspect(id).await;
    drop(guard);
    let removed = release.await.unwrap();
    sweep.unwrap().unwrap();
    present.unwrap();
    assert!(removed.deleted);
    assert!(matches!(
        p.raw_inspect(id).await,
        Err(ProviderControlError::NotFound { .. })
    ));
}
