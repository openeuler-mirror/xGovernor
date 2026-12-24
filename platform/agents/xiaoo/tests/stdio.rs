use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::{ExecutableProbe, RuntimeError};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    time::{Duration, Instant},
};

#[tokio::test]
async fn missing_capability_does_not_write_a_user_log() {
    let dir = tempfile::tempdir().unwrap();
    if std::env::var_os("XG_TEST_ACP_HOME").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "missing_capability_does_not_write_a_user_log"])
            .env("XG_TEST_ACP_HOME", "1")
            .env("HOME", dir.path())
            .env_remove("XGOVERNOR_DATA_DIR")
            .status()
            .unwrap();
        assert!(status.success());
        assert!(!dir.path().join(".xgovernor").exists());
        return;
    }
    let binary = dir.path().join("xiaoo");
    fs::write(
        &binary,
        r#"#!/usr/bin/python3
import json, sys
request = json.loads(sys.stdin.readline())
print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": {
    "protocolVersion": 1, "agentCapabilities": {"_meta": {"org.openeuler.xiaoo/acp": {
        "mode": "controlled-coding",
        "state": {"format": "xiaoo-acp-conversation", "readVersions": [1], "writeVersions": []}
    }}}
}}))
"#,
    )
    .unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let result = XiaooRuntime::with_executable(binary)
        .probe_executable(Instant::now() + Duration::from_secs(5))
        .await;
    assert!(matches!(
        result,
        Err(RuntimeError::WorkerUnavailable { .. })
    ));
}
