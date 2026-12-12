use crate::Result;
use orchestration_contract::run::{FileStat, PatchApplication};
use std::{path::Path, process::Command};

pub(crate) fn apply(root: &Path, patch: &Path, secrets: &[String]) -> Option<PatchApplication> {
    let redact = |path: &Path| crate::redaction::text(path.display().to_string(), secrets);
    match apply_patch(root, patch) {
        Ok(true) => Some(PatchApplication::Applied {
            repository: redact(root),
        }),
        Ok(false) => None,
        Err(error) => Some(PatchApplication::Failed {
            reason: crate::redaction::text(error.to_string(), secrets),
            patch: redact(patch),
        }),
    }
}

fn git() -> Command {
    let mut git = Command::new("git");
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            git.env_remove(key);
        }
    }
    git
}

pub(crate) fn statistics(patch: &Path) -> Option<Vec<FileStat>> {
    if patch.metadata().ok()?.len() == 0 {
        return Some(vec![]);
    }
    let output = git()
        .current_dir(patch.parent()?)
        .env("GIT_CEILING_DIRECTORIES", patch.parent()?.parent()?)
        .args(["apply", "--numstat", "-z", "--"])
        .arg(patch.file_name()?)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    std::str::from_utf8(&output.stdout)
        .ok()?
        .split_terminator('\0')
        .map(|row| {
            let mut fields = row.splitn(3, '\t');
            let added = fields.next()?.parse().ok();
            let deleted = fields.next()?.parse().ok();
            Some(FileStat {
                path: fields.next()?.into(),
                added,
                deleted,
            })
        })
        .collect()
}

pub(crate) fn check_checkout_root(root: &Path) -> Result<()> {
    let (checkout, _) = platform_sandbox::worktree::WorktreeProvider::source_checkout(root)?;
    if checkout != root {
        return Err("the original Git checkout is unavailable".into());
    }
    Ok(())
}

fn apply_patch(root: &Path, patch: &Path) -> Result<bool> {
    if patch.metadata()?.len() == 0 {
        return Ok(false);
    }
    check_checkout_root(root)?;
    for options in [&["--check"][..], &[]] {
        let output = git()
            .current_dir(root)
            .env("LC_ALL", "C")
            .arg("apply")
            .args(options)
            .arg("--")
            .arg(patch)
            .output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr)
                .trim()
                .to_owned()
                .into());
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn applies_root_and_submodule_changes_without_committing() -> Result<()> {
        let fixture = tempfile::tempdir()?;
        let root = fixture.path().join("root");
        let child = fixture.path().join("child");
        let git = |directory: &Path, args: &[&str]| -> Result<String> {
            let output = Command::new("git")
                .current_dir(directory)
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "-c",
                    "protocol.file.allow=always",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .args(args)
                .output()?;
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            Ok(String::from_utf8(output.stdout)?)
        };
        for repo in [&root, &child] {
            std::fs::create_dir(repo)?;
            git(repo, &["init", "-q"])?;
            std::fs::write(repo.join("file.txt"), "original\n")?;
            git(repo, &["add", "file.txt"])?;
            git(repo, &["commit", "-qm", "base"])?;
        }
        git(
            &root,
            &["submodule", "add", "-q", child.to_str().unwrap(), "module"],
        )?;
        git(&root, &["commit", "-qm", "register submodule"])?;
        let module = root.join("module");
        let root_head = git(&root, &["rev-parse", "HEAD"])?;
        let module_head = git(&module, &["rev-parse", "HEAD"])?;
        let gitlink = git(&root, &["ls-files", "--stage", "module"])?;
        let patch = fixture.path().join("selected.patch");
        for (edit_root, edit_module) in [(true, false), (false, true), (true, true)] {
            std::fs::write(root.join("file.txt"), "original\n")?;
            std::fs::write(module.join("file.txt"), "user edit\n")?;
            let mut content = String::new();
            for (include, path, before) in [
                (edit_root, "file.txt", "original"),
                (edit_module, "module/file.txt", "user edit"),
            ] {
                if include {
                    content.push_str(&format!(
                        "diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-{before}\n+updated\n"
                    ));
                }
            }
            std::fs::write(&patch, content)?;
            assert!(apply_patch(&root, &patch)?);
            assert_eq!(
                std::fs::read_to_string(root.join("file.txt"))?,
                if edit_root { "updated\n" } else { "original\n" }
            );
            assert_eq!(
                std::fs::read_to_string(module.join("file.txt"))?,
                if edit_module {
                    "updated\n"
                } else {
                    "user edit\n"
                }
            );
            assert_eq!(git(&root, &["rev-parse", "HEAD"])?, root_head);
            assert_eq!(git(&module, &["rev-parse", "HEAD"])?, module_head);
            assert_eq!(git(&root, &["ls-files", "--stage", "module"])?, gitlink);
        }
        Ok(())
    }

    #[test]
    fn records_conflict_without_partial_changes_then_applies_after_resolution() -> Result<()> {
        let root = tempfile::tempdir()?;
        let git = |args: &[&str]| -> Result<()> {
            let status = Command::new("git")
                .current_dir(root.path())
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .status()?;
            assert!(status.success());
            Ok(())
        };
        git(&["init", "--quiet"])?;
        git(&["commit", "--quiet", "--allow-empty", "-m", "baseline"])?;
        std::fs::write(root.path().join("a"), "before\n")?;
        std::fs::write(root.path().join("b"), "conflict\n")?;
        let patch = root.path().join("selected.patch");
        std::fs::write(
            &patch,
            "\
diff --git a/a b/a
--- a/a
+++ b/a
@@ -1 +1 @@
-before
+after
diff --git a/b b/b
--- a/b
+++ b/b
@@ -1 +1 @@
-before
+after
",
        )?;
        use PatchApplication::{Applied, Failed};
        let attempt = || apply(root.path(), &patch, &[]);
        assert!(
            matches!(attempt(), Some(Failed { reason, patch: saved }) if !reason.is_empty() && Path::new(&saved) == patch)
        );
        assert_eq!(std::fs::read_to_string(root.path().join("a"))?, "before\n");
        assert_eq!(
            std::fs::read_to_string(root.path().join("b"))?,
            "conflict\n"
        );
        std::fs::write(root.path().join("b"), "before\n")?;
        assert!(
            matches!(attempt(), Some(Applied { repository }) if Path::new(&repository) == root.path())
        );
        let files = statistics(&patch).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(
            (&*files[0].path, files[0].added, files[0].deleted),
            ("a", Some(1), Some(1))
        );
        Ok(())
    }
}
