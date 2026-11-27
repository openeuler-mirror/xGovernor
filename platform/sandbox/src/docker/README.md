# Docker provider

Use E2B in production. Docker is experimental. See the
[installation guide](../../../../docs/install.md#实验后端) for deployment
options.

## Supported features

Each branch has a separate container. Run code comes from a Git repository
in the image. Uploads from a local workspace require E2B. With snapshots
enabled, branches can restore the same filesystem image into separate
writable layers.

## Requirements and limits

Use a local Linux Docker daemon with cgroup v2 and CPU, memory, swap and PID
limits. Docker shares the host kernel. The provider uses an unprivileged tool
user and publishes no ports. Use only trusted local images.

Templates with `bootstrap: true` use the bundled `bootstrap.py` and `helper.py`
from `share/xgovernor/docker-bootstrap` under the installation prefix. The
provider binds only those two files into the container as read-only mounts.
The image supplies Python 3.11 or later. The bootstrap exec has only CHOWN
under seccomp and no-new-privileges and prepares ownership before exposing
tools. Tool execs select UID/GID 10001 explicitly. Restored containers use
that default user and an empty capability bounding set.

Build the bundled tool image from this directory's `image/` build context.

```sh
docker build -t xgovernor-tool-prototype:v2 platform/sandbox/src/docker/image
```

For xg-server, set `XGOVERNOR_DOCKER_TEMPLATES` to the deployment template
file. Set `XGOVERNOR_DOCKER_BOOTSTRAP_DIR` for an installation that keeps the
two helpers at another deployment-owned absolute path. Set
`XGOVERNOR_DOCKER_TOOL_FILE_BYTES` to change the provider file limit
(default 4 MiB). The HTTP body limit is configured separately. Set
`XGOVERNOR_DOCKER_SNAPSHOT_ENABLED=1` to enable filesystem snapshots.
Set the network policy in the backend configuration. The policy is fixed
for runs using that backend. Use `network_mode: "none"` for offline
operation. A network-enabled backend requires inter-container
communication to be disabled on the host's Docker bridge.

A snapshot stops the source container to quiesce filesystem writes, commits
its writable layer, and restarts the source for checkpoints. A resumed or
restored container starts with fresh processes. Each restored container has
its own writable layer backed by the immutable snapshot. Keep the source and
snapshot images locally available until their references are released.

## Resource expiry

Use a distinct `XGOVERNOR_DOCKER_DEPLOYMENT` and a durable, host-only
`XGOVERNOR_DOCKER_STATE_DIR` for each deployment. Use its name and labels to
identify resources in Docker. Container and snapshot lifetimes are fixed
at creation by `XGOVERNOR_DOCKER_RESOURCE_TTL_SECS` and
`XGOVERNOR_DOCKER_SNAPSHOT_TTL_SECS`, defaulting to 24 hours each. Set the
container lifetime to cover the expected branch execution time.

Set up a periodic job to run the expiry sweep independently of xGovernor.
Use the same deployment ID, state directory, local Docker socket and CLI
as the provider.

```sh
python3 platform/sandbox/src/docker/reap_expired.py \
  --state-dir /var/lib/xgovernor/docker-state --deployment my-deployment
```

The sweep checks Docker labels against the deployment records. It skips
images with known dependencies. Resources without usable ownership or expiry
information can remain on disk.

## Known issues

- Using xiaoO as the solver on Docker is unverified.
- A service crash can leave containers or snapshot images behind. An
  interrupted restore can also leave a snapshot reference or reservation
  outstanding. A missing container in one listing gives an incomplete view
  of the original request. Keep the run or session record and check Docker
  before attempting the restore again.
- Automatic expiry can miss unrecorded containers or snapshots that were
  being created. If the first configured template image is missing, periodic
  maintenance can also skip the remaining templates. Check the service log
  and verify the configured images are present.
- A slow Docker Engine can serialize restore creation and snapshot operations.
  Check the service log for cleanup errors even when a maintenance pass returns.
- Docker SWE-bench runs use the deployment's bootstrap files. See the
  [batch runner setup](../../../../tools/swebench/README.md#依赖与配置) for
  configuring their location when running a server built from source.

To check a failed run or session, first stop the affected worker or session
service. Set `DEPLOYMENT` to its deployment label and use the same Docker
socket as xGovernor. For example, on the default local socket:

```sh
docker container ls -a --no-trunc \
  --filter "label=io.xgovernor.docker-prototype=$DEPLOYMENT"
docker image ls -a --no-trunc \
  --filter "label=io.xgovernor.docker-prototype=$DEPLOYMENT"
```

Inspect the full IDs and labels with `docker container inspect` and
`docker image inspect`. Compare them with the affected run or session.
Remove a verified stopped container with `docker container rm ID`.
Use `docker image rm ID` only after checking that no container or retained
snapshot uses that image. Keep resources with uncertain ownership, along with
the related quota records, for administrator review.
