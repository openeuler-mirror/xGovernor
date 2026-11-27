# Worktree provider

Use E2B in production. Worktree is experimental. The
[installation guide](../../../../docs/install.md#实验后端) describes when
to use the experimental backends.

## Supported features

- Create branches in a run-private Git repository from a fixed source commit.
- Save an idle branch's files and Agent state, then restore them into a new
  worktree. Each restored branch has its own writable files.
- Run `xg-go reap` to inspect expired worktrees from the configured run
  directory. The sweep checks ownership, private Git records and active
  leases before removing resources.

## Requirements and limits

Worktree is available through host integrations. The distributed xg-go
does not wire up this backend. Use a Linux host with Git and a locally
accessible source repository. The run directory must be outside the source
checkout and its Git directory. Commands run on the host. Give untrusted
tasks an outer sandbox that enforces their filesystem and network
restrictions. Worktree provides no per-branch CPU, memory or disk limits.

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
`git --git-dir "$RUN_DIRECTORY/worktree/repository" worktree list --porcelain`.
An administrator should remove only verified run-owned registrations and
files. Preserve anything whose owner or active lease is uncertain.
