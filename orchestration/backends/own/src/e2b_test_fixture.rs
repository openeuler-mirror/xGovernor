use super::*;
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command as ChildCommand,
};

pub(super) const ADDRESS: &str = "XGOVERNOR_E2B_FIXTURE_ADDRESS";
pub(super) const JOURNAL_ROOT: &str = "XGOVERNOR_E2B_FIXTURE_ROOT";

// Give only the test subprocess a loopback proxy for synthetic envd hostnames.
pub(super) async fn run(test: &str, fixture_source: &str, timeout: Duration) {
    let mut fixture = ChildCommand::new("python3")
        .args(["-I", "-B", "-c", fixture_source])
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
        timeout,
        ChildCommand::new(std::env::current_exe().unwrap())
            .args(["--exact", test])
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
        "{output}\n{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(tokio::time::timeout(Duration::from_secs(5), fixture.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
}
