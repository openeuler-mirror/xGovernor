# Docker provider

Use a local Linux Docker daemon with cgroup v2 and CPU, memory, swap and PID
limits. Docker shares the host kernel. The provider uses an unprivileged tool
user and publishes no ports or host mounts. Use only trusted local images.
Image bootstrap uses a root exec with only CHOWN under seccomp and
no-new-privileges to prepare ownership before exposing tools. It requires
Python 3.11 or later. Tool execs select UID/GID 10001 explicitly. Restored
containers use that default user and an empty capability bounding set.

Build the bundled tool image from this directory's `image/` build context.

```sh
docker build -t xgovernor-tool-prototype:v2 platform/sandbox/src/docker/image
```

Set `XGOVERNOR_DOCKER_IMAGE` to select the host default image and set
`XGOVERNOR_DOCKER_SNAPSHOT_ENABLED=1` to enable filesystem snapshots. Use
`network_mode: "none"` for offline branches. All other modes require Docker's
default bridge to have inter-container communication disabled.

A snapshot stops the source container to quiesce filesystem writes, commits
its writable layer, and restarts the source for checkpoints. A resumed or
restored container starts with fresh processes. Each restored container has
its own writable layer backed by the immutable snapshot. Keep the source and
snapshot images locally available until their references are released.

## Resource expiry

Use a distinct `XGOVERNOR_DOCKER_DEPLOYMENT` and a durable, host-only
`XGOVERNOR_DOCKER_STATE_DIR` for each deployment. The provider journals
creates before contacting Docker. Container and snapshot lifetimes are fixed
at creation by `XGOVERNOR_DOCKER_RESOURCE_TTL_SECS` and
`XGOVERNOR_DOCKER_SNAPSHOT_TTL_SECS`, defaulting to 24 hours each. Set the
container lifetime to cover the expected branch execution time.

Schedule the host-side expiry sweep periodically under your host service
manager so it runs independently of the xGovernor process. Use the same
deployment ID, state directory, local Docker socket and CLI as the provider.

```sh
python3 platform/sandbox/src/docker/reap_expired.py \
  --state-dir /var/lib/xgovernor/docker-state --deployment my-deployment
```

The sweep verifies Docker labels against the durable records before removal.
A snapshot with an unresolved restore, a surviving child or an image reference
stays protected. The provider's normal maintenance reconciles interrupted
operations and retries pending deletions. Resources created before expiry
labels were introduced remain subject to their existing lifecycle.
