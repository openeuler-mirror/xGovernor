use platform_contracts_agent::ModelCredential;
use std::{fmt, path::Path};

const CREDENTIAL_LIMIT: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug)]
pub enum CredentialPurpose {
    Model,
    E2b,
}

#[derive(Debug)]
pub enum CredentialRef<'a> {
    Env(&'a str),
    File(&'a Path),
}

#[derive(Debug)]
pub struct CredentialError {
    purpose: Option<CredentialPurpose>,
    reason: &'static str,
    file: bool,
}

impl CredentialError {
    fn new(reason: &'static str) -> Self {
        Self {
            purpose: None,
            reason,
            file: false,
        }
    }
}

impl fmt::Display for CredentialError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(purpose) = self.purpose {
            let name = match purpose {
                CredentialPurpose::Model => "model",
                CredentialPurpose::E2b => "E2B",
            };
            let separator = if self.file { ": " } else { " " };
            write!(formatter, "configured {name} credential{separator}")?;
        }
        formatter.write_str(self.reason)
    }
}

impl std::error::Error for CredentialError {}

pub fn parse_credential_ref(reference: &str) -> Result<CredentialRef<'_>, CredentialError> {
    if let Some((scheme, value)) = reference.split_once(':') {
        match scheme {
            "file" if Path::new(value).is_absolute() => {
                return Ok(CredentialRef::File(Path::new(value)));
            }
            "env" => {
                let mut bytes = value.bytes();
                if matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'_'))
                    && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                {
                    return Ok(CredentialRef::Env(value));
                }
            }
            _ => {}
        }
    }
    Err(CredentialError::new(
        "must use env:NAME or file:/absolute/path",
    ))
}

pub fn resolve_credential_ref(
    reference: &str,
    purpose: CredentialPurpose,
) -> Result<ModelCredential, CredentialError> {
    let read = || match parse_credential_ref(reference)? {
        CredentialRef::Env(name) => {
            let value = std::env::var(name).map_err(|_| CredentialError::new("is unavailable"))?;
            normalize(value.into_bytes(), "is unavailable")
        }
        CredentialRef::File(path) => read_private_file(path, CREDENTIAL_LIMIT)
            .and_then(|bytes| normalize(bytes, "credential file is empty"))
            .map_err(|mut error| {
                error.file = true;
                error
            }),
    };
    read().map_err(|mut error| {
        error.purpose = Some(purpose);
        error
    })
}

/// Normalize an inline deployment credential under the text rules used for references.
pub fn normalize_inline_credential(value: &str) -> Result<ModelCredential, CredentialError> {
    normalize(value.as_bytes().to_vec(), "credential is empty")
}

fn normalize(
    mut bytes: Vec<u8>,
    empty_reason: &'static str,
) -> Result<ModelCredential, CredentialError> {
    let end = bytes.trim_ascii_end().len();
    let start = end - bytes[..end].trim_ascii_start().len();
    let value = &bytes[start..end];
    if value.is_empty() {
        return Err(CredentialError::new(empty_reason));
    }
    if value.contains(&0) || std::str::from_utf8(value).is_err() {
        return Err(CredentialError::new(
            "must contain UTF-8 text without NUL bytes",
        ));
    }
    bytes.copy_within(start..end, 0);
    let len = end - start;
    for byte in &mut bytes[len..] {
        // SAFETY: each byte is initialized and exclusively borrowed.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
    bytes.truncate(len);
    Ok(ModelCredential::new(bytes))
}

#[cfg(unix)]
pub fn read_private_file(path: &Path, max_len: u64) -> Result<Vec<u8>, CredentialError> {
    use std::fs::File;
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    if !path.is_absolute() {
        return Err(CredentialError::new("file path must be absolute"));
    }
    let unavailable = |_| CredentialError::new("file is unavailable");
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(unavailable)?;
    let metadata = file.metadata().map_err(unavailable)?;
    // SAFETY: geteuid has no arguments or memory requirements.
    let uid = unsafe { libc::geteuid() };
    if !metadata.is_file()
        || !matches!(metadata.mode() & 0o7777, 0o600 | 0o400)
        || metadata.uid() != uid
    {
        return Err(CredentialError::new(
            "file must be a regular file owned by the effective user with mode 0600 or 0400",
        ));
    }
    let too_large = || CredentialError::new("file exceeds the size limit");
    if metadata.len() > max_len {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    file.take(max_len.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(unavailable)?;
    if bytes.len() as u64 > max_len {
        return Err(too_large());
    }
    Ok(bytes)
}

#[cfg(not(unix))]
pub fn read_private_file(_path: &Path, _max_len: u64) -> Result<Vec<u8>, CredentialError> {
    Err(CredentialError::new(
        "file ownership and permissions cannot be verified on this platform",
    ))
}
