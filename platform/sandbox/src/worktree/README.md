# Worktree provider

For local Git tasks, `xg-go` creates a private Git repository for each run.
Each branch gets a separate checkout. See [local runs and submodules](../../../../docs/usage.md#处理子模块).

## Requirements and limits

Use a trusted repository on Linux with Git installed. Keep the run directory
outside both the source checkout and its Git directory.

Commands run with your permissions, home directory and network access.
Each branch has its own temporary directory. Worktrees do not support
offline execution or enforce per-branch resource limits.

## Supported features

Take a snapshot when the branch is idle. Git excludes ignored, untracked
files such as build output. Restoring a snapshot creates a new checkout
with its own writable files.

## Known issues

After an interruption, [retry cleanup](../../../../docs/usage.md#取消与清理).
Keep the original run directory if cleanup reports an error or leftover
resources. A missing ledger, an unreadable lease or a mismatched Git
registration can block cleanup.

Once the worker has stopped, compare the leftover checkout with the
`gitdir` entries under `worktree/repository/worktrees/` in the run directory.
Only remove files and registrations that an administrator has verified
belong to this run and are no longer in use.
