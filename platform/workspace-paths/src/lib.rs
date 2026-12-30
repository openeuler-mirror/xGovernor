//! Sensitive paths shared by workspace ingestion and packaging.

fn leaf(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or_default()
}

/// Name and subtree rules apply before descending into a directory.
pub fn sensitive_directory(path: &str) -> bool {
    restricted_directory(path) || leaf(path) == "credentials"
}

fn restricted_directory(path: &str) -> bool {
    let name = leaf(path);
    name == ".env"
        || name.starts_with(".env.")
        || matches!(
            name,
            "id_rsa" | "id_ed25519" | "credentials.json" | "application_default_credentials.json"
        )
        || path
            .split('/')
            .any(|part| matches!(part, ".ssh" | ".aws" | ".azure" | ".gcloud"))
        || path == ".config/gcloud"
        || path.starts_with(".config/gcloud/")
}

/// Product files and workspace packages also reserve the four bare key names.
pub fn sensitive(path: &str) -> bool {
    let name = leaf(path).to_ascii_lowercase();
    sensitive_directory(path)
        || matches!(name.as_str(), "pem" | "key" | "p12" | "pfx")
        || name.ends_with(".pem")
        || name.ends_with(".key")
        || name.ends_with(".p12")
        || name.ends_with(".pfx")
}

/// Only scanned regular files qualify for these exceptions. A link, a
/// checkout target or an external mount cannot use its name as proof.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum EnvironmentContent {
    Certificate,
    Template,
}

pub fn environment_content(path: &str) -> Option<EnvironmentContent> {
    let name = leaf(path);
    if matches!(name, ".env.example" | ".env.sample" | ".env.template") {
        return Some(EnvironmentContent::Template);
    }
    if !name.starts_with(".env.")
        && name.rsplit_once('.').is_some_and(|(stem, ext)| {
            !stem.is_empty()
                && matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "crt" | "cer" | "der" | "pem"
                )
        })
    {
        return Some(EnvironmentContent::Certificate);
    }
    None
}

/// Environment assets may include entire home or package-manager directories.
pub fn sensitive_environment(path: &str, directory: bool) -> bool {
    if path.ends_with("/.config/gcloud") || path.contains("/.config/gcloud/") {
        return true;
    }
    if directory {
        return restricted_directory(path);
    }
    let name = leaf(path);
    sensitive(path)
        || matches!(
            name,
            "id_dsa" | "id_ecdsa" | ".npmrc" | ".pypirc" | ".netrc" | "_netrc" | ".git-credentials"
        )
        || name.rsplit_once('.').is_some_and(|(stem, ext)| {
            !stem.is_empty() && matches!(ext.to_ascii_lowercase().as_str(), "crt" | "cer" | "der")
        })
}

#[test]
fn sensitive_workspace_paths() {
    for line in include_str!("../../../tests/fixtures/sensitive-paths.tsv").lines() {
        let [product, environment, path]: [&str; 3] =
            line.split('\t').collect::<Vec<_>>().try_into().unwrap();
        assert_eq!(sensitive(path), product == "deny", "product {path}");
        assert_eq!(
            sensitive_environment(path, false),
            environment == "deny",
            "environment {path}"
        );
    }
}
