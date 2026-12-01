use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};

const PREFIX: &[u8] = b"\0private-ready\0";
async fn start(argv: &[&str]) -> (Child, BufReader<ChildStdout>) {
    start_with_timeout(argv, 0).await
}
async fn start_with_timeout(argv: &[&str], timeout_ms: u64) -> (Child, BufReader<ChildStdout>) {
    let prefix: String = PREFIX.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut child = Command::new("python3")
        .args([
            "-u",
            "-c",
            super::exec::PROCESS_GUARD,
            &prefix,
            &timeout_ms.to_string(),
            &crate::process_group::TERMINATION_GRACE
                .as_millis()
                .to_string(),
            "",
            "0",
        ])
        .args(argv)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut ready = vec![0; PREFIX.len()];
    tokio::time::timeout(Duration::from_secs(5), output.read_exact(&mut ready))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ready, PREFIX);
    (child, output)
}
async fn pid(path: &std::path::Path) -> u32 {
    for _ in 0..100 {
        if let Ok(text) = tokio::fs::read_to_string(path).await {
            if let Ok(pid) = text.trim().parse() {
                return pid;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("owned child did not start");
}
async fn stop(child: &mut Child, output: &mut BufReader<ChildStdout>) {
    let mut stdout = Vec::new();
    let result = unsafe { libc::kill(child.id().unwrap() as i32, libc::SIGTERM) };
    assert_eq!(result, 0);
    let (status, read) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(child.wait(), output.read_to_end(&mut stdout))
    })
    .await
    .unwrap();
    assert!(status.unwrap().success());
    read.unwrap();
    assert_eq!(
        take_receipt(&mut stdout),
        (Some(-libc::SIGTERM), false, 0, 0, true)
    );
}
fn take_receipt(bytes: &mut Vec<u8>) -> (Option<i32>, bool, usize, usize, bool) {
    let mut prefix = PREFIX.to_vec();
    prefix[0] = 1;
    let pos = bytes
        .windows(prefix.len())
        .rposition(|window| window == prefix)
        .unwrap();
    let receipt = serde_json::from_slice(&bytes[pos + prefix.len()..bytes.len() - 1]).unwrap();
    bytes.truncate(pos);
    receipt
}

#[tokio::test]
async fn cancellation_reaps_child_and_detached_grandchild_without_touching_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pid");
    let detached = dir.path().join("detached");
    let script = format!("sleep 8 & echo $! > {}; setsid sh -c 'trap \"\" TERM; sleep 8 & echo $! > {}; wait' & wait", path.display(), detached.display());
    let (mut sibling, mut sibling_output) = start(&["sleep", "8"]).await;
    let (mut child, mut output) = start(&["/bin/sh", "-c", &script]).await;
    let owned = pid(&path).await;
    let escaped = pid(&detached).await;
    stop(&mut child, &mut output).await;
    assert!(!std::path::Path::new(&format!("/proc/{owned}")).exists());
    assert!(!std::path::Path::new(&format!("/proc/{escaped}")).exists());
    assert!(sibling.try_wait().unwrap().is_none());
    stop(&mut sibling, &mut sibling_output).await;
}
#[tokio::test]
async fn completed_command_keeps_binary_output_stderr_and_exit_code() {
    let script =
        "import os,sys;os.write(1,bytes(range(256)));os.write(2,b'diagnostic');sys.exit(7)";
    let (mut child, mut output) = start(&["python3", "-c", script]).await;
    let mut stdout = Vec::new();
    output.read_to_end(&mut stdout).await.unwrap();
    let mut stderr = Vec::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_end(&mut stderr)
        .await
        .unwrap();
    assert!(child.wait().await.unwrap().success());
    let receipt = take_receipt(&mut stdout);
    assert_eq!(receipt, (Some(7), false, 256, 10, false));
    assert_eq!(stdout, (0..=255).collect::<Vec<u8>>());
    assert_eq!(stderr, b"diagnostic");
}
#[tokio::test]
async fn normal_exit_does_not_wait_for_or_stop_background_children() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pid");
    let script = format!("sleep 8 & echo $! > {}; exit 0", path.display());
    let (mut child, mut output) = start(&["/bin/sh", "-c", &script]).await;
    let mut stdout = Vec::new();
    let (status, read) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(child.wait(), output.read_to_end(&mut stdout))
    })
    .await
    .unwrap();
    assert!(status.unwrap().success());
    read.unwrap();
    assert_eq!(take_receipt(&mut stdout), (Some(0), false, 0, 0, false));
    let owned = pid(&path).await;
    assert_eq!(unsafe { libc::kill(owned as i32, libc::SIGTERM) }, 0);
}
#[tokio::test]
async fn hard_timeout_reaps_term_ignoring_child_and_keeps_timeout_status() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pid");
    let script = format!(
        "sh -c 'trap \"\" TERM; sleep 8' & echo $! > {}; wait",
        path.display()
    );
    let (mut child, mut output) = start_with_timeout(&["/bin/sh", "-c", &script], 200).await;
    let owned = pid(&path).await;
    let status = tokio::time::timeout(Duration::from_secs(8), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
    let mut stdout = Vec::new();
    output.read_to_end(&mut stdout).await.unwrap();
    assert!(take_receipt(&mut stdout).1);
    assert!(!std::path::Path::new(&format!("/proc/{owned}")).exists());
}

#[tokio::test]
async fn deadline_allows_an_owned_command_to_handle_term() {
    let root = tempfile::tempdir().unwrap();
    let marker = root.path().join("terminated");
    let script = format!(
        "trap 'touch {}; exit 0' TERM; while :; do sleep 1; done",
        marker.display()
    );
    let (mut child, mut output) = start_with_timeout(&["sh", "-c", &script], 200).await;
    let mut stdout = Vec::new();
    output.read_to_end(&mut stdout).await.unwrap();
    assert!(child.wait().await.unwrap().success());
    assert_eq!(take_receipt(&mut stdout).0, Some(0));
    assert!(marker.exists());
}
