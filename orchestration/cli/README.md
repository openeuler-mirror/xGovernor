# xg-go command

Build `cargo build -p orchestration-cli`. Use `xg-go --config /path/config.json`
with `run --request request.json`, `status <run_id> [--after-sequence N]`,
`cancel <run_id>`, `result <run_id>` or `list`. Responses are JSON. `run` accepts
the contract's StartRequest, including exact budget approval and effective
network policy. It returns after durable acceptance and worker launch; closing
the entry process leaves the worker running. Repeated starts return the same ID.

Select an installed algorithm with `xg-go run --algorithm <name> --request request.json`
(`-a <name>` for short). If the request also supplies `config.algorithm`, its
`namespace` must match the flag and its version, schema and parameters are
preserved. With neither selection, the CLI uses MCTS with its default search
settings. Admission rejects an algorithm without an entry point under
`algorithms_dir`.

For a generic task on a local Git working tree, set
`"code_source": {"kind": "local_repository", "path": "/path/to/repo"}`
and use task mode `generic` in the algorithm parameters. E2B receives
the included files and extracts them at `/home/user/workspace/repo` in
its `base` template. See the [package rules](../workspace-pack/README.md)
for exclusions and limits.

With terminal input, `run` displays the manifest and asks for confirmation.
With redirected input, it returns `workspace_confirmation_required` and the
manifest as JSON. After reviewing it, repeat the command with
`--confirm-workspace <workspace_approval.manifest_ref>`. A change to the
workspace contents or the upload target requires fresh confirmation.

`xg-go mcp` serves the same actions over stdio. Without `--config`, the file is
`~/.config/xg-go/config.json`, allowing the OpenCode plugin's `xg-go mcp` command
to use this application directly. No old configuration variables are read.
`xg-go install --target opencode [--config-dir DIR] [--uninstall]` invokes the
bundled OpenCode installer under the configuration's `package_directory`, which
contains `plugins/opencode` and `skills/xg-go`.

For a user-directory bundle including the private Python environment, plugin
assets and configuration, follow the [installation guide](../README.md).

## Export and view run records

```sh
xg-go export <run_id> --output run-record.json
xg-go view --port 8765
```

Export accepts active and terminal runs. It creates a new JSON file with
mode `0600` and refuses to overwrite an existing path. See the
[run record format](../run-manager/README.md#portable-run-records).

The installed distribution includes the viewer. `view` starts it in the
foreground with the configured `python_executable` and `runs_dir`, and serves
the run list on `127.0.0.1`. Omit `--port` to use the viewer's default. Open
the loopback URL in a browser to browse runs and replay events.

## Docker backend

Add the following entry to `backends` in the host configuration. Use an image
already installed on the local Docker daemon. The image must contain the
configured task's Git repository, base commit, and dependencies when running
offline. Use an immutable local image ID for a reproducible deployment.

```json
{
  "kind": "docker",
  "driver": "own",
  "docker": {
    "image": "sha256:<local-image-id>",
    "socket": "/var/run/docker.sock",
    "model": "solver",
    "opencode_executable": "/usr/local/bin/opencode"
  }
}
```

In the start request, set `config.backend` to
`{"selection":"explicit","backend":"docker"}` and
`config.requirements.isolation` to `"container"` if the task accepts a shared
kernel. The backend declares `Container` isolation. The local image is fixed by
the Docker descriptor for all tasks using that configuration. Task entries
supply the Git repository, commit and working directory. Use a separate host
configuration when a task needs a different Docker image.

The Docker daemon must be reachable by the account that runs `xg-go`.
`network_policy: "offline"` uses Docker's `none` network. With
`"allow_internet"`, the default bridge must disable inter-container communication
(ICC). Startup checks the selected daemon, image and effective network policy.
Workspace-package upload from a local working tree is available for the E2B
backend. Docker supports image-backed Git roots.

### Schedule Docker expiry cleanup

Each run stores its Docker journal in `<runs_dir>/<run_id>/docker-state` and
labels its resources with deployment `xg-go-<run_id>`. Schedule the expiry sweep
under the same host account and Docker socket as the CLI. Copy
[`reap_expired.py`](../../platform/sandbox/src/docker/reap_expired.py) from the
matching source release to `/usr/local/libexec/xg-go/reap_expired.py`. Install the
following example as `/usr/local/libexec/xg-go/reap-docker-runs` and make it
executable. Substitute the configured absolute runs directory, socket and Docker
CLI path.

```bash
#!/bin/bash
set -u
runs_dir=/srv/xg-go/runs
socket=/var/run/docker.sock
exit_status=0
for state_dir in "$runs_dir"/*/docker-state; do
    [[ -d "$state_dir" ]] || continue
    run_id=${state_dir%/docker-state}
    run_id=${run_id##*/}
    [[ "$run_id" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || continue
    deployment="xg-go-$run_id"
    [[ -f "$state_dir/$deployment.sqlite" && -f "$state_dir/$deployment-snapshots.sqlite" ]] || continue
    /usr/bin/python3 /usr/local/libexec/xg-go/reap_expired.py \
        --state-dir "$state_dir" --deployment "$deployment" \
        --socket "$socket" --cli /usr/bin/docker || exit_status=1
done
exit "$exit_status"
```

Save these units as `/etc/systemd/system/xg-go-docker-reap.service` and
`/etc/systemd/system/xg-go-docker-reap.timer`. Set `User` to the run account and
grant that account access to the configured Docker socket.

```ini
[Unit]
Description=Reap expired xg-go Docker resources
After=docker.service

[Service]
Type=oneshot
User=xg-go
ExecStart=/usr/local/libexec/xg-go/reap-docker-runs
```

```ini
[Unit]
Description=Schedule xg-go Docker expiry cleanup

[Timer]
OnCalendar=*:0/5
Persistent=true

[Install]
WantedBy=timers.target
```

Run `systemctl daemon-reload` and
`systemctl enable --now xg-go-docker-reap.timer` after placing the files. Keep the
run journals available until their resources have been reclaimed.

## Schedule E2B expiry cleanup

Schedule `xg-go --config /etc/xg-go/config.json reap` on the worker host. Use
the same run account, `runs_dir`, `XGOVERNOR_DATA_DIR` and E2B account as the
worker. The command resolves the E2B credential from the descriptor's existing
`credential_ref`. It does not load model credentials or start an Agent. For an
environment credential reference, set the variable in the timer service's
protected environment file.

The command skips workers that hold their execution lock and leases that
remain valid. It reopens expired or already-reclaiming own E2B run journals,
reclaims their sandboxes and snapshots, and settles the corresponding
deployment reservations. It keeps inconclusive requests for the next pass.
The JSON output reports each attempted run, including unresolved identities.
Keep the run directories and their original E2B account configuration until
cleanup completes. During upgrade, stop or drain workers that predate the
execution lock before enabling the timer.

Save the following as `/etc/systemd/system/xg-go-e2b-reap.service`.

```ini
[Unit]
Description=Reap expired xg-go E2B resources
After=network-online.target

[Service]
Type=oneshot
User=xg-go
Environment=XGOVERNOR_DATA_DIR=/var/lib/xgovernor
EnvironmentFile=-/etc/xg-go/e2b.env
ExecStart=/usr/local/bin/xg-go --config /etc/xg-go/config.json reap
TimeoutStartSec=4min
```

Save the following as `/etc/systemd/system/xg-go-e2b-reap.timer`.

```ini
[Unit]
Description=Schedule xg-go E2B expiry cleanup

[Timer]
OnCalendar=*:0/5
Persistent=true

[Install]
WantedBy=timers.target
```

Run `systemctl daemon-reload` and
`systemctl enable --now xg-go-e2b-reap.timer` after placing both units.
