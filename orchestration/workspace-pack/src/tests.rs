use super::*;
use std::fs;
use std::os::unix::fs::symlink;

fn fixture() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    git(temp.path(), &["init", "-q"]).unwrap();
    git(temp.path(), &["config", "user.name", "Fixture"]).unwrap();
    git(
        temp.path(),
        &["config", "user.email", "fixture@example.invalid"],
    )
    .unwrap();
    temp
}

fn target() -> BackendTarget {
    BackendTarget {
        provider: "e2b".into(),
        configuration_fingerprint: "non-secret-project".into(),
    }
}

#[test]
fn upload_file_count_is_optional() -> Result<()> {
    let repo = fixture();
    let count = 10_001;
    for index in 0..count {
        fs::write(repo.path().join(format!("file-{index}")), "")?;
    }
    let pack = prepare_scoped(repo.path(), repo.path(), None, target())?;
    assert_eq!(pack.manifest().file_count, count);
    let limits = WorkspaceLimits {
        max_files: Some(count - 1),
        ..Default::default()
    };
    let error = prepare_with_limits(repo.path(), repo.path(), None, target(), &[], limits)
        .err()
        .expect("oversized workspace must be refused before upload");
    assert_eq!(
        error.to_string(),
        format!("workspace.max_files={}, actual={count}", count - 1)
    );
    Ok(())
}

#[test]
fn packages_sha256_git_indexes_and_linked_worktrees() -> Result<()> {
    let allowed = tempfile::tempdir()?;
    let main = allowed.path().join("main");
    let linked = allowed.path().join("linked");
    fs::create_dir(&main)?;
    git(&main, &["init", "-q", "--object-format=sha256"])?;
    fs::write(main.join("tracked.txt"), "tracked")?;
    git(&main, &["add", "."])?;
    git(
        &main,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "initial",
        ],
    )?;
    git(&main, &["worktree", "add", "--detach", "../linked", "HEAD"])?;
    fs::write(main.join(".git/info/exclude"), "ignored.txt\n")?;
    fs::write(linked.join("tracked.txt"), "changed")?;
    fs::write(linked.join("ignored.txt"), "ignored")?;
    fs::write(linked.join("untracked.txt"), "untracked")?;

    for (repo, expected) in [
        (&main, &["tracked.txt"][..]),
        (&linked, &["tracked.txt", "untracked.txt"][..]),
    ] {
        use std::os::unix::fs::PermissionsExt;
        let root = Root::open(allowed.path(), repo, None)?;
        let (mirror, _) = crate::git_index::snapshot(&root, WorkspaceLimits::default())?;
        assert_eq!(
            mirror.path().metadata()?.permissions().mode() & 0o777,
            0o700
        );
        let pack = prepare_scoped(allowed.path(), repo, None, target())?;
        let files: Vec<_> = pack
            .manifest()
            .files
            .iter()
            .map(|record| record.path.as_str())
            .collect();
        assert_eq!(files, expected);
    }

    assert!(prepare_scoped(&linked, &linked, None, target())
        .err()
        .unwrap()
        .to_string()
        .contains("Git metadata is outside the allowed workspace root"));
    let linked_pack = prepare_scoped_with_git_roots(&linked, &linked, None, target(), &[main])?;
    assert_eq!(
        linked_pack
            .manifest()
            .files
            .iter()
            .map(|record| record.path.as_str())
            .collect::<Vec<_>>(),
        ["tracked.txt", "untracked.txt"],
    );
    Ok(())
}

#[test]
fn working_tree_policy_and_confirmation() -> Result<()> {
    let temp = fixture();
    let root = temp.path();
    for (path, content) in [
        (".gitignore", "ignored\n"),
        ("source", "committed"),
        ("history-only", "SYNTHETIC_HISTORY_SECRET"),
        ("deleted", "removed"),
        (".env", "synthetic"),
        ("id_rsa", "synthetic"),
        ("notes", "SYNTHETIC_CURRENT_SECRET"),
    ] {
        fs::write(root.join(path), content)?;
    }
    fs::create_dir(root.join(".aws"))?;
    fs::write(root.join(".aws/credentials"), "synthetic")?;
    git(root, &["add", "."])?;
    git(root, &["commit", "-qm", "Add fixture"])?;
    let commit = String::from_utf8(git(root, &["rev-parse", "HEAD"])?)?;
    git(root, &["rm", "-q", "history-only"])?;
    git(root, &["commit", "-qm", "Remove historical fixture"])?;
    git(
        root,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{},vendor/module", commit.trim()),
        ],
    )?;
    fs::remove_file(root.join("deleted"))?;
    fs::write(root.join("source"), "uncommitted")?;
    fs::write(root.join("new"), "new content")?;
    fs::write(root.join("ignored"), "ignored content")?;
    fs::write(root.join("binary"), b"\0binary")?;
    fs::write(
        root.join("large"),
        vec![b'x'; LARGE_FILE_BYTES as usize + 1],
    )?;
    let file_limit = 20 * 1024 * 1024;
    File::create(root.join("oversize"))?.set_len(file_limit + 1)?;
    fs::write(
        root.join("asset"),
        b"version https://git-lfs.github.com/spec/v1\noid sha256:synthetic\nsize 123\n",
    )?;
    symlink("../outside", root.join("external"))?;
    symlink("/etc/passwd", root.join("absolute"))?;
    symlink("cycle", root.join("cycle"))?;
    let unlimited =
        prepare_with_limits(root, root, None, target(), &[], WorkspaceLimits::default())?;
    assert!(unlimited
        .manifest()
        .files
        .iter()
        .any(|file| file.path == "oversize"));
    drop(unlimited);
    let limits = WorkspaceLimits {
        file_max_bytes: Some(file_limit),
        ..Default::default()
    };
    let mut pack = prepare_with_limits(root, root, None, target(), &[], limits)?;
    let exclusions: BTreeMap<_, _> = pack
        .manifest()
        .excluded
        .iter()
        .map(|n| (n.path.as_str(), &n.reason))
        .collect();
    for path in [".env", "id_rsa", ".aws/credentials"] {
        assert_eq!(exclusions[path], &Reason::SensitivePath);
    }
    for path in ["external", "absolute", "cycle"] {
        assert_eq!(exclusions[path], &Reason::SymlinkOrUnsafeAncestor);
    }
    assert_eq!(pack.manifest().uninitialized_submodules, ["vendor/module"]);
    assert_eq!(exclusions["asset"], &Reason::LfsPointer);
    assert_eq!(exclusions["oversize"], &Reason::FileTooLarge);
    assert_eq!(exclusions["deleted"], &Reason::Deleted);
    assert_eq!(
        pack.manifest().warnings,
        vec![
            Notice {
                path: "binary".into(),
                reason: Reason::Binary
            },
            Notice {
                path: "large".into(),
                reason: Reason::LargeFile
            }
        ]
    );
    let confirmation = Confirmation {
        binding_sha256: pack.binding_sha256()?,
    };
    let bytes = pack.validated_bytes(&confirmation, &target())?;
    let mut archive = tar::Archive::new(bytes);
    let mut contents = BTreeMap::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let name = entry.path()?.to_string_lossy().into_owned();
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        contents.insert(name, data);
    }
    assert_eq!(contents["source"], b"uncommitted");
    assert_eq!(contents["new"], b"new content");
    assert_eq!(contents["notes"], b"SYNTHETIC_CURRENT_SECRET");
    assert!(!contents.contains_key("ignored") && !contents.contains_key("history-only"));
    assert!(!contents.keys().any(|p| p.starts_with(".git/")));
    let mut different = target();
    different.provider = "worktree".into();
    assert!(pack.validated_bytes(&confirmation, &different).is_err());
    pack.manifest.warnings.clear();
    assert!(pack.validated_bytes(&confirmation, &target()).is_err());
    let confirmation = Confirmation {
        binding_sha256: pack.binding_sha256()?,
    };
    pack.archive[0] ^= 1;
    assert!(pack.validated_bytes(&confirmation, &target()).is_err());
    pack.archive[0] ^= 1;
    fs::write(root.join("source"), "changed after confirmation")?;
    assert!(pack.validated_bytes(&confirmation, &target()).is_err());
    Ok(())
}

#[test]
fn rejects_change_during_packaging() -> Result<()> {
    let temp = fixture();
    fs::write(temp.path().join("source"), "before")?;
    let error = prepare_inner(temp.path(), target(), || {
        fs::write(temp.path().join("source"), "after").unwrap();
    })
    .err()
    .expect("concurrent edit must reject package");
    assert!(error.to_string().contains("workspace changed"));
    Ok(())
}

#[test]
fn rejects_replaced_allowed_root_even_if_the_repository_inode_is_unchanged() -> Result<()> {
    let checkout = fixture();
    let scope = tempfile::tempdir()?;
    let allowed = scope.path().join("allowed");
    let old = scope.path().join("old");
    let repository = allowed.join("checkout");
    fs::create_dir(&allowed)?;
    fs::rename(checkout.path(), &repository)?;
    fs::write(repository.join("source"), "fixture")?;
    let pack = prepare_scoped(&allowed, &repository, None, target())?;
    fs::rename(&allowed, &old)?;
    fs::create_dir(&allowed)?;
    fs::rename(old.join("checkout"), &repository)?;
    let error = prepare_scoped(&allowed, &repository, Some(pack.root_identity()), target())
        .err()
        .context("replaced root must be rejected")?;
    assert_eq!(error.to_string(), "allowed root changed");
    Ok(())
}

#[cfg(target_os = "linux")] // Exercises the Linux sandbox extractor.
#[test]
fn safe_extraction_rejects_dangers_and_publishes_atomically() -> Result<()> {
    let temp = fixture();
    fs::write(temp.path().join("file"), "payload")?;
    let pack = prepare(temp.path(), target())?;
    let input = temp.path().join("package.tar");
    fs::write(&input, &pack.archive)?;
    let script = temp.path().join("extract.py");
    fs::write(&script, EXTRACT_SCRIPT)?;
    let driver = r#"
import hashlib, importlib.util, io, pathlib, sys, tarfile
spec = importlib.util.spec_from_file_location('extract', sys.argv[1])
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
root = pathlib.Path(sys.argv[1]).parent
payload = (root/'package.tar').read_bytes()
digest = hashlib.sha256(payload).hexdigest()
real_publish = m.publish
def inspect_publish(parent, stage, name):
    assert not (root/name).exists()
    assert (root/stage/'file').read_text() == 'payload'
    real_publish(parent, stage, name)
m.publish = inspect_publish
m.extract(root/'package.tar', root/'published', digest)
assert (root/'published/file').read_text() == 'payload'
assert (root/'published').stat().st_mode & 0o777 == 0o700
# Force a publication failure after staging; existing destination must survive.
m.publish = real_publish
try:
    m.extract(root/'package.tar', root/'published', digest)
    raise AssertionError('existing target replaced')
except FileExistsError:
    assert (root/'published/file').read_text() == 'payload'
for label, name, kind in [('absolute', '/escaped', 'file'), ('parent', '../escaped', 'file'),
                          ('symlink', 'link', 'symlink'), ('size', 'file', 'file'), ('count', 'file', 'file')]:
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode='w') as archive:
        info = tarfile.TarInfo(name)
        if kind == 'symlink':
            info.type, info.linkname = tarfile.SYMTYPE, '/'
            archive.addfile(info)
        else:
            info.size = 1; archive.addfile(info, io.BytesIO(b'x'))
    data = stream.getvalue(); (root/'bad.tar').write_bytes(data)
    limits = {'content_max_bytes': 0} if label == 'size' else {'max_files': 0} if label == 'count' else {}
    try:
        m.extract(root/'bad.tar', root/'rejected', hashlib.sha256(data).hexdigest(), limits)
        raise AssertionError('unsafe archive accepted: '+label)
    except ValueError: pass
    assert not (root/'rejected').exists()
assert not list(root.glob('.workspace-pack-*'))
print('five dangerous input categories rejected; atomic publication and cleanup verified')
"#;
    let output = Command::new("python3")
        .args(["-B", "-c", driver])
        .arg(script)
        .output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn packages_checked_out_submodules_under_the_same_path_rules() -> Result<()> {
    let repo = fixture();
    let module = fixture();
    let leaf = fixture();
    fs::write(leaf.path().join("file.txt"), "nested source")?;
    git(leaf.path(), &["add", "."])?;
    git(leaf.path(), &["commit", "-qm", "leaf"])?;
    git(
        module.path(),
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            leaf.path().to_str().unwrap(),
            "leaf",
        ],
    )?;
    fs::write(module.path().join("file.txt"), "committed")?;
    git(module.path(), &["add", "."])?;
    git(module.path(), &["commit", "-qm", "module"])?;
    git(
        repo.path(),
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            module.path().to_str().unwrap(),
            "vendor",
        ],
    )?;
    git(
        repo.path(),
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
            "--recursive",
        ],
    )?;
    fs::write(repo.path().join("vendor/file.txt"), "uncommitted")?;
    fs::write(repo.path().join("vendor/.env"), "fixture secret")?;
    fs::write(repo.path().join("vendor/.gitignore"), "ignored.txt\n")?;
    fs::write(repo.path().join("vendor/ignored.txt"), "ignored")?;
    let pack = prepare(repo.path(), target())?;
    let manifest = pack.manifest();
    assert_eq!(
        manifest.excluded,
        [Notice {
            path: "vendor/.env".into(),
            reason: Reason::SensitivePath
        }]
    );
    let files: BTreeMap<_, _> = manifest
        .files
        .iter()
        .map(|file| (file.path.as_str(), file.sha256.clone()))
        .collect();
    assert_eq!(files["vendor/file.txt"], digest(b"uncommitted"));
    assert_eq!(files["vendor/leaf/file.txt"], digest(b"nested source"));
    assert!(!files
        .keys()
        .any(|path| path.ends_with("/.git") || path.ends_with("/ignored.txt")));
    assert!(manifest.uninitialized_submodules.is_empty());
    Ok(())
}
