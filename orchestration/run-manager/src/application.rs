use crate::Result;
use std::{path::Path, process::Command};

pub(crate) fn apply(root: &Path, patch: &Path) -> Option<String> {
    match apply_patch(root, patch) {
        Ok(true) => Some(format!("Applied patch: {}", patch.display())),
        Ok(false) => None,
        Err(error) => Some(format!(
            "Patch could not be applied: {error}. Patch: {}",
            patch.display()
        )),
    }
}

fn apply_patch(root: &Path, patch: &Path) -> Result<bool> {
    if patch.metadata()?.len() == 0 {
        return Ok(false);
    }
    let (checkout, _) = platform_sandbox::worktree::WorktreeProvider::source_checkout(root)?;
    if checkout != root {
        return Err("the original Git checkout is unavailable".into());
    }
    for options in [&["--check"][..], &[]] {
        let mut git = Command::new("git");
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_") {
                git.env_remove(key);
            }
        }
        let output = git
            .current_dir(root)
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
    fn conflicting_patch_leaves_the_checkout_unchanged() -> Result<()> {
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
        let message = apply(root.path(), &patch).unwrap();
        assert!(message.contains("patch does not apply"));
        assert!(message.contains(patch.to_str().unwrap()));
        assert_eq!(std::fs::read_to_string(root.path().join("a"))?, "before\n");
        assert_eq!(
            std::fs::read_to_string(root.path().join("b"))?,
            "conflict\n"
        );
        Ok(())
    }
}
