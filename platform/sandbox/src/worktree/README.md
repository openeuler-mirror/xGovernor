# Worktree provider

Use E2B when you need offline execution or stronger isolation. The
[deployment guide](../../../../docs/deploy.md#实验后端) describes
the available backends.

## Supported features

- Create branches in a run-private Git repository from a fixed source commit.
- Save an idle branch's files and Agent state, then restore them into a new
  worktree. Each restored branch has its own writable files.
- Run cleanup removes the private Git repository, branch checkouts and
  temporary files. Use `xg-go reap` to retry cleanup after an interruption.

## Requirements and limits

The xg-go installer enables worktree by default for local Git repositories.
Use a Linux or macOS host with Git and a locally
accessible source repository. The run directory must be outside the source
checkout and its Git directory. Commands start in the branch checkout with
the host user's permissions, network and home directory, and a private
temporary directory. Worktree rejects offline requests. File operations
resolve relative paths against the checkout and are limited to the checkout.
Worktree provides no per-branch resource limits. On macOS each command runs in a
per-user launchd job so cancellation can also reach detached processes.

A branch must be idle to take a snapshot. The worktree snapshot only
contains content Git can record. Untracked files that Git ignores, such as
build output or virtual environments, are excluded. A nested Git
repository or submodule causes capture to fail. Running processes and
environment variables are discarded when restoring.

## Known issues

Worktree currently cannot use xiaoO as the solver. The adapter rejects
this combination at startup.

A crash can leave a worktree, a Git registration or a private reference behind.
A missing run ledger, unreadable lease or mismatched Git reference can
prevent automatic cleanup. Check the result of `xg-go reap` and keep the
original run directory while investigating. Once the worker has stopped,
compare the affected directory with the private Git repository using
the `gitdir` registration under `$RUN_DIRECTORY/worktree/repository/worktrees`.
An administrator should remove only verified run-owned registrations and
files. Preserve anything whose owner or active lease is uncertain.
