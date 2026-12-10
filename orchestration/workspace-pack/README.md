# Workspace packages

`orchestration-workspace-pack` prepares a bounded snapshot of a Git working tree on Linux. It is a library; callers supply the repository root and a `BackendTarget` identifying the provider and its non-secret configuration fingerprint. It does not upload files or start runs.

`prepare` includes tracked files' current contents and nonignored untracked files. It omits Git history and `.git`, preserves executable bits, and emits an uncompressed tar. Deleted tracked files are reported as omitted. Git must be installed. Inventory supports SHA-1 and SHA-256 indexes. It uses the repository index,
`.git/info/exclude` and working-tree `.gitignore` rules in a private temporary
directory. It does not use host-wide Git configuration or excludes. Paths
must be UTF-8 and representable in USTAR. Unsupported paths fail preparation, without returning a partial package.

The immutable `PreparedPack` owns its archive in memory. `manifest()` exposes structured file records, byte totals, excluded paths with reasons, warnings, target and archive SHA-256. Present the complete manifest, including exclusions and the fact that a remote provider receives the code. Only after explicit consent, store `Confirmation { binding_sha256: pack.binding_sha256()? }`. This digest binds the complete manifest, archive SHA-256 and target. It is a content binding, not an authentication token or a consent UI.

Immediately before sending, call `validated_bytes(&confirmation, &target)` and upload the returned byte slice directly. A changed target, manifest, archive or working tree invalidates confirmation. Repackage and ask again; do not automatically accept changes. Writers must stop during packaging and confirmation: before/after scans and descriptor metadata checks detect ordinary changes but cannot guarantee an atomic repository-wide snapshot against an adversarial writer. Dropping the package releases its memory; the caller owns any copies it makes.

For a deployment-scoped upload, use `prepare_scoped` with an absolute allowed
root and repository path. Save the returned `RootIdentity` with the preview
and pass it back on confirmation and in the worker. Both directories must
have the same device and inode before inventory and content reads begin. For
a linked Git worktree, choose an allowed root that contains both the checkout
and its Git administration directories.

## Rules and bounds

| Input | Handling |
| --- | --- |
| Ignored untracked file | Omit; tracked files remain candidates even if ignored |
| Sensitive path | Block and report; ordinary confirmation cannot include it |
| Any symlink, including outside, absolute or cyclic targets | Block without dereferencing; intermediate directories also use `O_NOFOLLOW` |
| Submodule/gitlink | Include checked-out files recursively under the same rules; report uninitialized paths for confirmation |
| LFS pointer | Block; no automatic download |
| Binary containing NUL | Include unchanged and warn; this is a heuristic, not a complete binary classifier |
| File larger than 5 MiB | Include and warn |
| Configured file, content, archive, or file-count limit exceeded | Reject the package and report the parameter, limit, and actual size or count |

Workspace quotas are optional and default to unlimited. Configure
`workspace.file_max_bytes`, `workspace.content_max_bytes`,
`workspace.archive_max_bytes` or `workspace.max_files` to set a packaging quota.

Sensitive rules match `.env`, `.env.*`, `id_rsa`, `id_ed25519`, `credentials`, `credentials.json`, `application_default_credentials.json` at any depth; any `.ssh`, `.aws`, `.azure`, `.gcloud` directory and root `.config/gcloud`; extensions `.pem`, `.key`, `.p12`, `.pfx` without case sensitivity. These rules also block benign examples such as `.env.example`. Prepare a safe replacement rather than bypassing the rule. Missing required files make the resulting snapshot unsuitable for the task, even when the user accepts the displayed exclusions.

Path rules **do not replace content secret scanning**. Omitting history removes historical-only secrets; secrets in current files, patches, backups and logs with innocuous names can still leave the machine. No content scanner or guarantee of secret-free output is provided.

## Sandbox extraction

`EXTRACT_SCRIPT` embeds [scripts/extract.py](scripts/extract.py). On Linux with Python 3.11+ and libc `renameat2`, execute:

```text
python3 extract.py <archive.tar> <new-destination> <expected-archive-sha256>
```

Pass arguments as separate process arguments. The destination's parent must already exist and be controlled by the caller. The destination must not exist. The expected digest must come from the confirmed manifest. The script reads a bounded regular archive without following a symlink, verifies its digest, validates all members, writes a fresh private sibling directory, then atomically publishes it with `RENAME_NOREPLACE`. It rejects absolute/parent paths, links, special files, duplicate paths, file/ancestor collisions and the same count/byte caps. It uses directory descriptors and `O_NOFOLLOW` for every output path; modes are reduced to 0644/0755, with no ownership or special-mode restoration. On failure it removes its staging directory and preserves any existing destination. If atomic no-replace publication is unavailable, it fails instead of using a weaker fallback.

The archive and script are not deleted by the extraction library. Their retention and transport belong to the caller. Do not run concurrently with hostile processes sharing the same operating-system user; filesystem permissions cannot isolate that identity.
