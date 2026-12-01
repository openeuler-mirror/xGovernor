//! Private NDJSON transport for the bundled algorithm and event validator.
use std::{io, time::Duration};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

const FRAME_BYTES: usize = 1024 * 1024;
const CONTINUE: u8 = b'+';
const LAST: u8 = b'=';

pub(crate) struct Writer<W> {
    stream: W,
    idle: Duration,
}

impl<W: AsyncWrite + Unpin> Writer<W> {
    pub(crate) fn new(stream: W, idle: Duration) -> Self {
        Self { stream, idle }
    }

    pub(crate) async fn send(&mut self, value: &serde_json::Value) -> crate::Result<()> {
        let payload = serde_json::to_vec(value)?;
        let identity = value.get("method").or_else(|| value.get("id"));
        let mut sent = 0;
        let fragmented = payload.len() >= FRAME_BYTES;
        let mut parts = payload
            .chunks(if fragmented {
                FRAME_BYTES - 2
            } else {
                FRAME_BYTES - 1
            })
            .peekable();
        while let Some(part) = parts.next() {
            let mut frame = Vec::with_capacity(part.len() + 2);
            if fragmented {
                frame.push(if parts.peek().is_some() {
                    CONTINUE
                } else {
                    LAST
                });
            }
            frame.extend_from_slice(part);
            frame.push(b'\n');
            let mut offset = 0;
            while offset < frame.len() {
                let count = tokio::time::timeout(self.idle, self.stream.write(&frame[offset..]))
                    .await
                    .map_err(|_| format!("stdio write stalled for {identity:?} after {sent} encoded bytes (frame_bytes={FRAME_BYTES})"))?
                    .map_err(|error| format!("stdio write failed for {identity:?} after {sent} encoded bytes: {error}"))?;
                if count == 0 {
                    return Err(format!(
                        "stdio write closed for {identity:?} after {sent} encoded bytes"
                    )
                    .into());
                }
                offset += count;
                sent += count;
            }
        }
        Ok(())
    }
}

pub(crate) async fn receive(
    stream: &mut (impl AsyncBufRead + Unpin),
    idle: Duration,
) -> io::Result<Option<Vec<u8>>> {
    let mut payload = Vec::new();
    let mut frame = Vec::new();
    loop {
        let pending = !payload.is_empty() || !frame.is_empty();
        let buffer = if pending {
            tokio::time::timeout(idle, stream.fill_buf())
                .await
                .map_err(|_| {
                    io::Error::other(format!(
                        "stdio read stalled after {} encoded bytes (frame_bytes={FRAME_BYTES})",
                        payload.len() + frame.len()
                    ))
                })??
        } else {
            stream.fill_buf().await?
        };
        if buffer.is_empty() {
            return if pending {
                Err(io::Error::other(format!(
                    "stdio read EOF mid-message after {} encoded bytes",
                    payload.len() + frame.len()
                )))
            } else {
                Ok(None)
            };
        }
        let newline = buffer.iter().position(|&byte| byte == b'\n');
        let count = newline.map_or(buffer.len(), |position| position + 1);
        if frame.len() + count > FRAME_BYTES {
            return Err(io::Error::other(format!(
                "stdio frame received at least {} encoded bytes (frame_bytes={FRAME_BYTES})",
                frame.len() + count
            )));
        }
        frame.extend_from_slice(&buffer[..count]);
        stream.consume(count);
        if newline.is_none() {
            continue;
        }
        frame.pop();
        match frame.first() {
            Some(&CONTINUE) if frame.len() > 1 => payload.extend_from_slice(&frame[1..]),
            Some(&LAST) if !payload.is_empty() && frame.len() > 1 => {
                payload.extend_from_slice(&frame[1..]);
                return Ok(Some(payload));
            }
            Some(&CONTINUE | &LAST) => return Err(io::Error::other("invalid stdio fragment")),
            _ if payload.is_empty() => return Ok(Some(frame)),
            _ => {
                return Err(io::Error::other(
                    "stdio message interrupted by an unframed message",
                ))
            }
        }
        frame.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{duplex, BufReader};

    #[tokio::test]
    async fn incomplete_message_exposes_stall_and_eof() {
        for close in [false, true] {
            let (mut writer, reader) = duplex(64);
            writer.write_all(b"+first part\n").await.unwrap();
            let writer = if close {
                drop(writer);
                None
            } else {
                Some(writer)
            };
            let error = receive(&mut BufReader::new(reader), Duration::from_millis(20))
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(if close { "EOF mid-message" } else { "stalled" }));
            drop(writer);
        }
    }
}
