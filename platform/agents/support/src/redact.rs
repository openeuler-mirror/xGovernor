use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

/// Redacts credentials even when a read or protocol delta splits a match.
pub struct StreamingRedactor {
    secrets: Vec<Vec<u8>>,
    pending: Vec<u8>,
}

impl StreamingRedactor {
    pub fn new(secrets: &[&str]) -> Self {
        let mut secrets: Vec<_> = secrets
            .iter()
            .filter(|secret| !secret.is_empty())
            .map(|secret| secret.as_bytes().to_vec())
            .collect();
        secrets.sort_unstable_by_key(|secret| std::cmp::Reverse(secret.len()));
        Self {
            secrets,
            pending: Vec::new(),
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.pending.extend_from_slice(chunk);
        self.redact(false)
    }

    pub fn finish(&mut self) -> Vec<u8> {
        self.redact(true)
    }

    fn redact(&mut self, eof: bool) -> Vec<u8> {
        let mut position = 0;
        let mut output = Vec::new();
        while position < self.pending.len() {
            let remaining = &self.pending[position..];
            let matched = self.secrets.iter().find(|secret| {
                remaining.starts_with(secret) || (!eof && secret.starts_with(remaining))
            });
            match matched {
                Some(secret) if remaining.len() < secret.len() => break,
                Some(secret) => {
                    output.extend_from_slice(b"[redacted]");
                    position += secret.len();
                }
                None => {
                    output.push(remaining[0]);
                    position += 1;
                }
            }
        }
        self.pending.drain(..position);
        output
    }
}

/// Drain stderr to prevent pipe backpressure, retaining only a bounded,
/// redacted prefix for diagnostics.
pub async fn read_stderr(
    mut reader: impl AsyncRead + Unpin,
    secrets: &[&str],
) -> io::Result<String> {
    const MAX_RETAINED: usize = 8 * 1024;
    let mut redactor = StreamingRedactor::new(secrets);
    let mut prefix = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        let bytes = reader.read(&mut chunk).await?;
        let available = MAX_RETAINED - prefix.len();
        let redacted = if bytes == 0 {
            redactor.finish()
        } else {
            redactor.push(&chunk[..bytes])
        };
        prefix.extend(redacted.into_iter().take(available));
        if bytes == 0 {
            return Ok(String::from_utf8_lossy(&prefix).into_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn stderr_redaction_spans_reads_and_drains_past_the_capture_limit() {
        let (mut stderr, pipe) = tokio::io::duplex(4096);
        let emit = async {
            stderr.write_all(&vec![b'x'; 4090]).await.unwrap();
            stderr.write_all(b"secret-model-key").await.unwrap();
            stderr.write_all(&vec![b'y'; 100_000]).await.unwrap();
            stderr.shutdown().await.unwrap();
        };
        let (_, captured) = tokio::join!(emit, read_stderr(pipe, &["secret-model-key"]));
        let captured = captured.unwrap();
        assert_eq!(captured.len(), 8192);
        assert!(captured.contains("[redacted]"));
        assert!(!captured.contains("secret-model-key"));
    }
}
