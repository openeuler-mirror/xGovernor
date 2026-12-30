//! Bounded binary scanning, including signatures split across reads.

use super::{invalid, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use memchr::memmem;
use platform_workspace_paths::{environment_content, EnvironmentContent};
use sha2::{Digest, Sha256};
use std::fs::{File, Metadata};
use std::io::{BufRead, BufReader, Read, Seek};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

const CHUNK: usize = 64 * 1024;
const SIGNATURE_WINDOW: usize = 96;

pub(super) struct Scanner<'a> {
    secrets: Vec<&'a [u8]>,
    overlap: usize,
    buffer: Vec<u8>,
}

impl<'a> Scanner<'a> {
    pub(super) fn new(known_secrets: &'a [String]) -> Self {
        let secrets: Vec<_> = known_secrets
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| s.as_bytes())
            .collect();
        let overlap = secrets
            .iter()
            .map(|s| s.len())
            .max()
            .unwrap_or(0)
            .max(SIGNATURE_WINDOW)
            - 1;
        Self {
            secrets,
            overlap,
            buffer: vec![0; CHUNK + overlap],
        }
    }

    pub(super) fn scan(
        &mut self,
        path: &Path,
        file: &mut File,
        before: &Metadata,
    ) -> Result<String> {
        let rule = environment_content(path.to_str().unwrap_or_default());
        let extension = path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default();
        let config = path.iter().any(|p| p == "credentials")
            && matches!(
                extension.to_ascii_lowercase().as_str(),
                "" | "json" | "ini" | "toml" | "conf" | "yaml" | "yml" | "properties"
            );
        let inspect = rule.is_some() || config;
        let mut digest = Sha256::new();
        let failed = |_| invalid("cannot read environment file");
        let changed = || invalid("environment file changed during admission");
        let mut retained = 0;
        let mut size = 0;
        loop {
            let read = file
                .read(&mut self.buffer[retained..retained + CHUNK])
                .map_err(failed)?;
            if read == 0 {
                break;
            }
            size += read as u64;
            if size > before.len() {
                return Err(changed());
            }
            let end = retained + read;
            let bytes = &self.buffer[..end];
            if self
                .secrets
                .iter()
                .any(|secret| memmem::find(bytes, secret).is_some())
                || has_signature(bytes, size == end as u64, size == before.len())
                || (inspect && memmem::find(bytes, b"PRIVATE KEY").is_some())
            {
                return Err(invalid("private key or credential in environment file"));
            }
            digest.update(&bytes[retained..]);
            retained = self.overlap.min(end);
            self.buffer.copy_within(end - retained..end, 0);
        }
        if inspect {
            // Parse only the already scanned descriptor. Keep the second pass
            // inside the same size and identity check, even for raw admission.
            file.rewind().map_err(failed)?;
            let mut input = BufReader::new(file.take(size));
            match rule {
                Some(EnvironmentContent::Certificate) => {
                    if !certificates(&mut input) {
                        return Err(invalid("expected public certificates only"));
                    }
                }
                None if extension.eq_ignore_ascii_case("json") => {
                    if !serde_json::from_reader(&mut input).is_ok_and(|json| public_json(&json)) {
                        return Err(invalid("possible credential in environment configuration"));
                    }
                }
                _ => {
                    let kind = if rule == Some(EnvironmentContent::Template) {
                        Line::Template
                    } else {
                        Line::Config
                    };
                    if !input
                        .lines()
                        .all(|line| line.is_ok_and(|s| public_line(&s, kind)))
                    {
                        return Err(invalid("possible credential in environment configuration"));
                    }
                }
            }
        }
        let after = file.metadata().map_err(failed)?;
        if size != before.len()
            || after.len() != size
            || (before.ctime(), before.ctime_nsec()) != (after.ctime(), after.ctime_nsec())
        {
            return Err(changed());
        }
        Ok(format!("{:x}", digest.finalize()))
    }
}

fn identifier(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'$')
}

fn has_signature(bytes: &[u8], at_start: bool, at_end: bool) -> bool {
    for start in memmem::find_iter(bytes, b"-----BEGIN ") {
        let header = &bytes[start..bytes.len().min(start + SIGNATURE_WINDOW)];
        if memmem::find(header, b"PRIVATE KEY-----").is_some()
            || header.starts_with(b"-----BEGIN PGP PRIVATE KEY BLOCK-----")
        {
            return true;
        }
    }
    // Require a provider-specific prefix and a substantial token body. Generic
    // variable names (e.g. password or token) are common in installed sources.
    for (prefix, length) in [
        ("AKIA", 16),
        ("ASIA", 16),
        ("ghp_", 36),
        ("gho_", 36),
        ("ghu_", 36),
        ("ghs_", 36),
        ("ghr_", 36),
        ("github_pat_", 32),
        ("npm_", 36),
        ("AIza", 35),
        ("sk-", 32),
        ("glpat-", 20),
    ] {
        for start in memmem::find_iter(bytes, prefix.as_bytes()) {
            // A prefix at the start of the overlap was already checked with
            // its left context. Only the real start of the file is a boundary.
            if start == 0 && !at_start
                || start > 0 && (identifier(bytes[start - 1]) || bytes[start - 1] == b'.')
            {
                continue;
            }
            let body = start + prefix.len();
            let end = body + length;
            let Some(token) = bytes.get(body..end) else {
                continue;
            };
            let variable = matches!(prefix, "github_pat_" | "sk-" | "glpat-");
            // A fixed-width token needs a delimiter or EOF. If the read ends
            // here the overlap includes the prefix and both boundaries.
            if !variable
                && (end == bytes.len() && !at_end || bytes.get(end).is_some_and(|&b| identifier(b)))
            {
                continue;
            }
            if token.iter().all(|&b| match prefix {
                "AKIA" | "ASIA" => b.is_ascii_uppercase() || b.is_ascii_digit(),
                "AIza" | "sk-" | "github_pat_" | "glpat-" => {
                    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')
                }
                _ => b.is_ascii_alphanumeric(),
            }) {
                return true;
            }
        }
    }
    false
}

// Parse the entire input. A PEM reader that silently skips other blocks
// could accept a bundle containing both a certificate and a private key.
fn certificates(input: &mut impl BufRead) -> bool {
    let valid = |der: &[u8]| webpki::anchor_from_trusted_cert(&der.into()).is_ok();
    if input.fill_buf().is_ok_and(|b| b.first() == Some(&0x30)) {
        let mut der = Vec::new();
        return input.read_to_end(&mut der).is_ok() && valid(&der);
    }
    let mut count = 0;
    let mut block = None;
    for line in input.lines() {
        let Ok(line) = line else { return false };
        let line = line.trim();
        match (&mut block, line) {
            (None, "-----BEGIN CERTIFICATE-----") => block = Some(String::new()),
            (Some(data), "-----END CERTIFICATE-----") => {
                if !STANDARD
                    .decode(data.as_bytes())
                    .is_ok_and(|der| valid(&der))
                {
                    return false;
                }
                count += 1;
                block = None;
            }
            (Some(data), _) => data.push_str(line),
            (None, "") => {}
            // Certificate serials and fingerprints can look like opaque tokens.
            // Keep checking assignments and the scanner's credential signatures.
            (None, comment)
                if comment.starts_with('#') && public_line(comment, Line::Certificate) => {}
            _ => return false,
        }
    }
    count > 0 && block.is_none()
}

// Match words in configuration names, including camelCase and APIKey.
// An endpoint describes where to authenticate, not the credential itself.
fn credential_field(key: &str) -> bool {
    let mut words = String::with_capacity(key.len());
    let bytes = key.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b.is_ascii_uppercase()
            && i > 0
            && (bytes[i - 1].is_ascii_lowercase()
                || bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase))
        {
            words.push('_');
        }
        words.push(if b.is_ascii_alphanumeric() {
            b.to_ascii_lowercase() as char
        } else {
            '_'
        });
    }
    let mut parts = words.split('_').filter(|s| !s.is_empty()).rev();
    let Some(last) = parts.next() else {
        return false;
    };
    if matches!(last, "url" | "uri" | "endpoint") {
        return false;
    }
    std::iter::once(last).chain(parts).any(|word| {
        matches!(
            word,
            "secret"
                | "password"
                | "passwd"
                | "token"
                | "key"
                | "auth"
                | "authorization"
                | "credential"
                | "credentials"
                | "pwd"
                | "apikey"
                | "accesskey"
                | "privatekey"
                | "accesstoken"
                | "refreshtoken"
                | "clientsecret"
        )
    })
}

// Check values independently of their labels, including URL parameters.
// Restrict the entropy heuristic to long opaque tokens, not prose or URLs.
fn opaque_token(value: &str) -> bool {
    if value.len() < 32
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'_' | b'-' | b'='))
    {
        return false;
    }
    let mut counts = [0usize; 128];
    for b in value.bytes() {
        counts[b as usize] += 1;
    }
    let entropy: f64 = counts
        .into_iter()
        .filter(|&n| n != 0)
        .map(|n| {
            let p = n as f64 / value.len() as f64;
            -p * p.log2()
        })
        .sum();
    entropy >= 4.0 || (entropy >= 3.0 && value.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn public_value(value: &str) -> bool {
    let mut words = value.split_whitespace();
    if words
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("bearer") || w.eq_ignore_ascii_case("basic"))
        && words.next().is_some()
    {
        return false;
    }
    if let Some((_, query)) = value.split_once('?') {
        for pair in query.split(['&', '#']) {
            if let Some((key, value)) = pair.split_once('=') {
                if credential_field(key) && !placeholder(value) {
                    return false;
                }
            }
        }
    }
    if let Some((_, url)) = value.split_once("://") {
        return !url.split(['/', '?', '&', '#', '=']).any(opaque_token);
    }
    !value.split(['?', '&', '#', '=']).any(opaque_token)
}

fn placeholder(value: &str) -> bool {
    matches!(value, "" | "changeme" | "example" | "placeholder")
        || value
            .strip_prefix("${")
            .and_then(|v| v.strip_suffix('}'))
            .is_some_and(|v| {
                !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
}

fn public_json(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Object(fields) => fields.iter().all(|(key, value)| {
            if credential_field(key) {
                value.is_null() || value.as_str().is_some_and(placeholder)
            } else {
                public_json(value)
            }
        }),
        Value::Array(values) => values.iter().all(public_json),
        Value::String(text) => public_value(text.trim()) && public_line(text, Line::Config),
        _ => true,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Line {
    Template,
    Config,
    Certificate,
}

fn public_line(line: &str, kind: Line) -> bool {
    let line = line.trim();
    if line.contains('\0')
        || line.split("://").skip(1).any(|url| {
            url.split(['/', '?', '#'])
                .next()
                .is_some_and(|authority| authority.contains('@'))
        })
    {
        return false;
    }
    if line.is_empty() {
        return true;
    }
    if kind == Line::Template && !line.starts_with('#') {
        let Some((key, value)) = line.split_once('=') else {
            return false;
        };
        let key = key.strip_prefix("export ").unwrap_or(key).trim();
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return false;
        }
        return public_assignment(key, value, kind);
    }
    line.split(',').all(|pair| {
        let Some((key, value)) = pair.split_once(['=', ':']) else {
            return true;
        };
        public_assignment(key, value, kind)
    })
}

fn public_assignment(key: &str, value: &str, kind: Line) -> bool {
    let value = value.trim().trim_matches(['"', '\'']);
    placeholder(value)
        || (!credential_field(key) && (kind == Line::Certificate || public_value(value)))
}
