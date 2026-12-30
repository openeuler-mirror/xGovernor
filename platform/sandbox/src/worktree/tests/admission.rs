use super::*;
use crate::worktree::environment::{
    admit_environment, AdmittedEnvironment, EnvironmentEntry, EnvironmentLimits,
};
use std::os::unix::{fs::symlink, net::UnixListener};

fn checkout() -> Fixture {
    let fixture = Fixture::new();
    let source = &fixture.config.source_repository;
    fs::write(source.join(".gitignore"), "assets/\nother/\n").unwrap();
    fs::create_dir(source.join("assets")).unwrap();
    fixture
}

fn admit(source: &Path, roots: &[&str]) -> Result<AdmittedEnvironment> {
    let roots = roots
        .iter()
        .map(|root| root.to_string())
        .collect::<Vec<_>>();
    admit_environment(source, &roots, EnvironmentLimits::default(), &[])
}

#[test]
fn ignored_tree_preserves_internal_relative_links_and_empty_directories() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let assets = source.join("assets");
    fs::create_dir_all(assets.join("node_modules/.bin")).unwrap();
    fs::create_dir(assets.join("empty")).unwrap();
    fs::write(assets.join("tool"), [0xff, 0, 1]).unwrap();
    symlink("../tool", assets.join("node_modules/tool")).unwrap();
    symlink("../tool", assets.join("node_modules/.bin/run")).unwrap();
    let admitted = admit(source, &["assets/"]).unwrap();
    assert!(matches!(
        admitted.entries[Path::new("assets/tool")],
        EnvironmentEntry::File { bytes: 3 }
    ));
    assert!(matches!(
        admitted.entries[Path::new("assets/empty")],
        EnvironmentEntry::Directory
    ));
    assert!(
        matches!(&admitted.entries[Path::new("assets/node_modules/.bin/run")],
        EnvironmentEntry::Symlink(target) if target == "../tool")
    );
}

#[test]
fn declarations_are_literal_disjoint_relative_directories() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir(source.join("assets/sub")).unwrap();
    symlink("assets", source.join("other")).unwrap();
    for root in [
        "",
        ".",
        "..",
        "/",
        "/assets",
        "./assets",
        "assets/./sub",
        "assets//sub",
        "assets/../assets",
        "assets/*",
        "assets/?",
        "assets/[ab]",
        "C:/assets",
        "missing",
        "tracked.txt",
        "other",
        "other/sub",
        ".git",
    ] {
        assert!(admit(source, &[root]).is_err(), "{root}");
    }
    for roots in [["assets", "assets"], ["assets/sub", "assets"]] {
        assert!(admit(source, &roots).is_err());
    }
}

#[test]
fn directory_must_be_ignored_and_clear_of_index_entries_even_when_deleted() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir(source.join("visible")).unwrap();
    assert!(admit(source, &["visible"])
        .unwrap_err()
        .to_string()
        .contains("not ignored"));
    fs::write(source.join("assets/runtime"), "generated").unwrap();
    fs::write(source.join("assets/tracked"), "product").unwrap();
    git_at(source, &["add", "-f", "assets/tracked"]);
    fs::remove_file(source.join("assets/tracked")).unwrap();
    assert!(admit(source, &["assets"])
        .unwrap_err()
        .to_string()
        .contains("tracked"));
}

#[test]
fn private_and_sensitive_entries_reject_the_entire_tree() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir(source.join("assets/nested")).unwrap();
    for name in [
        ".git",
        ".GIT",
        ".mcts",
        ".xgovernor",
        "mcts-verify.Ab1234",
        ".npmrc",
        "public.crt",
        ".env.test",
        ".ssh",
    ] {
        let path = source.join("assets/nested").join(name);
        fs::write(&path, "fixture").unwrap();
        assert!(admit(source, &["assets"]).is_err(), "{name}");
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn only_file_extensions_mark_certificates() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let files = [
        "tools/crt",
        "tools/cer",
        "tools/der",
        "crt/source.c",
        "lib.crt/source.c",
        "lib.key/source.c",
    ];
    for name in files {
        let path = source.join("assets").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, "source").unwrap();
    }
    let admitted = admit(source, &["assets"]).unwrap();
    for name in files {
        assert!(
            admitted
                .entries
                .contains_key(&Path::new("assets").join(name)),
            "{name}"
        );
    }
}

#[test]
fn bare_repository_metadata_is_not_an_asset() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    git_at(source, &["init", "-q", "--bare", "assets/mirror"]);
    assert!(admit(source, &["assets"]).is_err());
    assert!(admit(source, &["assets/mirror/objects"]).is_err());
}

#[test]
fn binary_stream_rejects_split_keys_and_credentials_without_disclosing_them() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let secret = "known-private-value".to_owned();
    for value in [
        "-----BEGIN OPENSSH PRIVATE KEY-----",
        &secret,
        &format!("ghp_{}", "a".repeat(36)),
        &format!("npm_{}", "A1b".repeat(12)),
    ] {
        let mut bytes = vec![0xff; 65536 - 5];
        bytes.extend_from_slice(value.as_bytes());
        fs::write(source.join("assets/private-filename"), bytes).unwrap();
        let error = admit_environment(
            source,
            &["assets".into()],
            EnvironmentLimits::default(),
            std::slice::from_ref(&secret),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("credential")
                && !error.contains(value)
                && !error.contains("private-filename")
        );
    }
}

#[test]
fn source_identifiers_are_safe_at_stream_boundaries() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let identifier = format!("npm_{}", "a".repeat(36));
    let javascript = format!(
        "process.env.npm_package_devDependencies_eslint_config_prettier; obj.{identifier}; {identifier}_suffix"
    );
    fs::write(source.join("assets/config.js"), javascript).unwrap();
    // Shift the start of "sk-" through the read boundary and the entire
    // overlap, including the position where its preceding 'a' falls out.
    let mut css = Vec::new();
    for offset in 0..=96 {
        css.resize((offset + 1) * 65536 - offset - 2, b' ');
        css.extend_from_slice(b"mask-image-linear-gradient-transparent-black");
    }
    css.extend_from_slice(&[b' '; 128]);
    fs::write(source.join("assets/style.css"), css).unwrap();
    admit(source, &["assets"]).unwrap();
}

#[test]
fn fixed_width_credentials_require_a_right_boundary_across_reads() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let mut bytes = vec![b' '; 65536 - 40];
    bytes.extend_from_slice(format!("npm_{}", "a".repeat(36)).as_bytes());
    bytes.push(b'_');
    let file = source.join("assets/input");
    fs::write(&file, &bytes).unwrap();
    admit(source, &["assets"]).unwrap();
    *bytes.last_mut().unwrap() = b'\n';
    fs::write(file, bytes).unwrap();
    assert!(admit(source, &["assets"]).is_err());
}

#[test]
fn cross_root_links_resolve_in_both_directions_regardless_of_declaration_order() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir(source.join("other")).unwrap();
    symlink("../other/tool", source.join("assets/run")).unwrap();
    symlink("../assets/alias", source.join("other/tool")).unwrap();
    symlink("../tracked.txt", source.join("assets/alias")).unwrap();
    for roots in [["assets", "other"], ["other", "assets"]] {
        let admitted = admit(source, &roots).unwrap();
        assert!(!admitted.entries.contains_key(Path::new("tracked.txt")));
    }
    fs::remove_file(source.join("assets/alias")).unwrap();
    symlink("run", source.join("assets/alias")).unwrap();
    assert!(admit(source, &["assets", "other"]).is_err());
}

#[test]
fn symlinks_reject_checkout_escapes_git_metadata_and_cycles() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let assets = source.join("assets");
    symlink("..", source.join("redirect")).unwrap();
    symlink(".git", source.join("metadata")).unwrap();
    symlink("run", assets.join("alias")).unwrap();
    fs::create_dir_all(source.join(".GiT")).unwrap();
    for target in [
        "../../source/tracked.txt",
        "../redirect",
        "../redirect/source/tracked.txt",
        "../.git/HEAD",
        "../.GiT/../tracked.txt",
        "../metadata/HEAD",
        "../tracked.txt/..",
        "/",
        "alias",
        ".",
        "missing",
    ] {
        let link = assets.join("run");
        symlink(target, &link).unwrap();
        assert!(admit(source, &["assets"]).is_err(), "{target}");
        fs::remove_file(link).unwrap();
    }
}

#[test]
fn link_depth_includes_checkout_links() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    symlink("../link1", source.join("assets/run")).unwrap();
    for i in 1..40 {
        symlink(format!("link{}", i + 1), source.join(format!("link{i}"))).unwrap();
    }
    fs::write(source.join("link40"), "target").unwrap();
    admit(source, &["assets"]).unwrap();
    fs::remove_file(source.join("link40")).unwrap();
    symlink("tracked.txt", source.join("link40")).unwrap();
    assert!(admit(source, &["assets"]).is_err());
}

#[test]
fn special_files_are_rejected_without_opening_them() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let path = source.join("assets/endpoint");
    let _socket = UnixListener::bind(&path).unwrap();
    assert!(admit(source, &["assets"]).is_err());
    fs::remove_file(&path).unwrap();
    assert!(Command::new("mkfifo").arg(path).status().unwrap().success());
    assert!(admit(source, &["assets"]).is_err());
}

#[test]
fn limits_are_inclusive_and_aggregate_across_roots() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    fs::create_dir(source.join("other")).unwrap();
    fs::write(source.join("assets/a"), "abc").unwrap();
    fs::write(source.join("other/b"), "de").unwrap();
    let check = |files, total, single| {
        admit_environment(
            source,
            &["assets".into(), "other".into()],
            EnvironmentLimits {
                files: Some(files),
                total_bytes: Some(total),
                file_bytes: Some(single),
            },
            &[],
        )
    };
    check(2, 5, 3).unwrap();
    assert!(check(1, 5, 3).is_err());
    assert!(check(2, 4, 3).is_err());
    assert!(check(2, 5, 2).is_err());
}

#[test]
fn candidate_never_indexes_environment_roots_or_writes_their_blobs() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let roots = admit(source, &["assets"]).unwrap().roots;
    let repository = fixture.provider().repository();
    repository.import(source, &fixture.commit).unwrap();
    let index = fixture.config.state_dir.join("index");
    let assets = source.join("assets");
    fs::write(assets.join("payload"), "unique runtime bytes").unwrap();
    let blob = git_at(source, &["hash-object", "assets/payload"]);
    let target = "tracked.txt";
    fs::write(assets.join("link-text"), target).unwrap();
    let link_blob = git_at(source, &["hash-object", "assets/link-text"]);
    fs::remove_file(assets.join("link-text")).unwrap();
    // This entry would reject a checkpoint if enumeration descended into assets.
    symlink("payload", assets.join(".gitattributes")).unwrap();
    for kind in ["tree", "file", "link", "deleted"] {
        match kind {
            "file" => {
                fs::remove_dir_all(&assets).unwrap();
                fs::write(&assets, "unique runtime bytes").unwrap();
            }
            "link" => {
                fs::remove_file(&assets).unwrap();
                symlink(target, &assets).unwrap();
            }
            "deleted" => fs::remove_file(&assets).unwrap(),
            _ => {}
        }
        let (commit, _) = repository
            .commit(
                source,
                &index,
                &fixture.commit,
                git::SnapshotInput::Candidate(Some(&roots)),
            )
            .unwrap();
        let paths = git_at(
            &repository.directory,
            &["ls-tree", "-r", "--name-only", &commit],
        );
        assert_eq!(paths, ".gitignore\nremoved.txt\ntracked.txt");
        let assert_absent = |oid: &str| {
            let result = Command::new("git")
                .current_dir(&repository.directory)
                .args(["cat-file", "-e", oid])
                .status()
                .unwrap();
            assert_eq!(result.code(), Some(1), "{kind}: unexpected blob {oid}");
        };
        assert_absent(&blob);
        if kind == "link" {
            assert_absent(&link_blob);
        }
    }
}

#[test]
fn public_dependencies_require_safe_content_and_keep_errors_private() {
    const CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBODCB66ADAgECAhReOVSFIzBHsAlk4h1NU/xfGzKNIzAFBgMrZXAwEjEQMA4G
A1UEAwwHZml4dHVyZTAeFw0yNjEyMzAwODEzMTdaFw0yNzAxMjkwODEzMTdaMBIx
EDAOBgNVBAMMB2ZpeHR1cmUwKjAFBgMrZXADIQA8YwFSOvw+3pH7qZHagktRDHWv
Ugh+eZ3M9sir82Ome6NTMFEwHQYDVR0OBBYEFLH5OPWFCfpQsStOWdTxywTHg0wR
MB8GA1UdIwQYMBaAFLH5OPWFCfpQsStOWdTxywTHg0wRMA8GA1UdEwEB/wQFMAMB
Af8wBQYDK2VwA0EAVozr7INBJ4SRmcqEFXdciIxyDQ5GL++Zy/FMAFuPRCmxhBd1
LQWXNN0W5dTPip9pBZNOghiaDMU5TGVUVZEGBQ==
-----END CERTIFICATE-----
";
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let deps = source.join("assets/credentials");
    fs::create_dir(&deps).unwrap();
    fs::write(deps.join("index.js"), "export const user = null").unwrap();
    fs::write(deps.join("root.crt"), CERT).unwrap();
    fs::write(
        deps.join("bundle.pem"),
        format!("# Issuer: CN=fixture\n# Serial Number: 0123456789012345678901234567890123456789\n{CERT}{CERT}"),
    )
    .unwrap();
    for name in [".env.example", ".env.sample", ".env.template"] {
        fs::write(deps.join(name), "PORT=8080\nAPI_TOKEN=").unwrap();
    }
    admit(source, &["assets"]).unwrap();
    for (name, value) in [
        ("private-name.key", "key material"),
        ("config.json", r#"{"db":{"password":"private-value"}}"#),
        (".env", "PORT=8080"),
        (".env.example", "API_TOKEN=private-value"),
        ("private-name.pem", "-----BEGIN PRIVATE KEY-----"),
        ("private-name.crt", "unrecognized data"),
    ] {
        fs::write(deps.join(name), value).unwrap();
        let error = admit(source, &["assets"]).unwrap_err().to_string();
        assert!(
            error.contains("root=") && error.contains("relative=credentials/"),
            "{error}"
        );
        assert!(!error.contains("private-name") && !error.contains(value));
        fs::remove_file(deps.join(name)).unwrap();
    }
}

#[test]
fn checkout_special_files_are_not_valid_link_targets() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let _socket = UnixListener::bind(source.join("endpoint")).unwrap();
    symlink("../endpoint", source.join("assets/endpoint")).unwrap();
    let error = admit(source, &["assets"]).unwrap_err().to_string();
    assert!(error.contains("unsupported environment symlink target"));
}

#[test]
fn credential_checks_distinguish_package_metadata_and_endpoints_from_secrets() {
    let fixture = checkout();
    let source = &fixture.config.source_repository;
    let package = source.join("assets/credentials");
    fs::create_dir(&package).unwrap();
    let json = package.join("package.json");
    fs::write(&json, r#"{"author":"Alice <alice@example.org> (https://example.org)","keywords":["monkey"],"monkey":"public","authUrl":"https://example.org"}"#).unwrap();
    let example = source.join("assets/.env.example");
    fs::write(
        &example,
        "AUTH_URL=http://localhost:8080\nTOKEN_ENDPOINT=https://example.org/auth\nAPI_KEY=",
    )
    .unwrap();
    admit(source, &["assets"]).unwrap();
    for key in [
        "API_KEY",
        "ACCESS_TOKEN",
        "APP_SECRET",
        "DB_PASSWORD",
        "AUTHORIZATION",
    ] {
        fs::write(&example, format!("{key}=private-value")).unwrap();
        assert!(admit(source, &["assets"]).is_err(), "{key}");
    }
    for value in [
        "https://example.org/?token=private-value",
        "https://user:private-value@example.org",
        "0fr6j8SzVPApRs3cB9oHt2DyXuFw5Qlm",
    ] {
        fs::write(&example, format!("AUTH_URL={value}")).unwrap();
        assert!(admit(source, &["assets"]).is_err());
    }
    fs::remove_file(example).unwrap();
    fs::write(json, r#"{"accessToken":"private-value"}"#).unwrap();
    assert!(admit(source, &["assets"]).is_err());
}
