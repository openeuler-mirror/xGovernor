use super::*;
use std::fs;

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
fn rejects_change_during_packaging() -> Result<()> {
    let temp = fixture();
    fs::write(temp.path().join("source"), "before")?;
    assert!(prepare_inner(temp.path(), target(), || {
        fs::write(temp.path().join("source"), "after").unwrap();
    })
    .is_err());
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
    assert!(prepare_scoped(&allowed, &repository, Some(pack.root_identity()), target()).is_err());
    Ok(())
}

#[cfg(target_os = "linux")] // Exercises the Linux sandbox extractor.
#[test]
fn safe_extraction_rejects_dangers_and_publishes_atomically() -> Result<()> {
    let temp = fixture();
    fs::write(temp.path().join("file"), "payload")?;
    let script = temp.path().join("extract.py");
    fs::write(&script, EXTRACT_SCRIPT)?;
    let driver = r#"
import hashlib, importlib.util, io, pathlib, sys, tarfile

script = pathlib.Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("extract", script)
extractor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(extractor)
root = script.parent
archive = root / "bad.tar"
with tarfile.open(archive, "w") as bundle:
    for name in ("ordinary", "../escaped"):
        member = tarfile.TarInfo(name)
        member.size = 1
        bundle.addfile(member, io.BytesIO(b"x"))
target = root / "published"
try:
    extractor.extract(archive, target, hashlib.sha256(archive.read_bytes()).hexdigest())
except ValueError:
    assert not target.exists()
    assert not (root / "escaped").exists()
    assert not list(root.glob(".workspace-pack-*"))
else:
    raise AssertionError("unsafe archive accepted")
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
