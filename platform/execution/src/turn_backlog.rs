use serde::{de::DeserializeOwned, Serialize};
use std::io::{self, SeekFrom};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

/// Transient, ordered delivery for a live subscriber that has filled its channel.
pub(crate) struct TurnBacklog {
    file: File,
    read: u64,
    written: u64,
}

impl TurnBacklog {
    pub(crate) async fn push(queue: &mut Option<Self>, event: &impl Serialize) -> io::Result<()> {
        if queue.is_none() {
            let file =
                tokio::task::spawn_blocking(platform_sandbox::execution::temporary_file).await??;
            *queue = Some(Self {
                file: File::from_std(file),
                read: 0,
                written: 0,
            });
        }
        let backlog = queue.as_mut().expect("open turn backlog");
        let result = backlog.append(event).await;
        if backlog.is_empty() {
            *queue = None;
        }
        result
    }

    async fn append(&mut self, event: &impl Serialize) -> io::Result<()> {
        let data = serde_json::to_vec(event).map_err(io::Error::other)?;
        self.file.seek(SeekFrom::Start(self.written)).await?;
        self.file.write_u64(data.len() as u64).await?;
        self.file.write_all(&data).await?;
        self.file.flush().await?;
        self.written += (size_of::<u64>() + data.len()) as u64;
        Ok(())
    }

    pub(crate) async fn pop<Event: DeserializeOwned>(&mut self) -> io::Result<Event> {
        self.file.seek(SeekFrom::Start(self.read)).await?;
        let len = self.file.read_u64().await? as usize;
        let mut data = vec![0; len];
        self.file.read_exact(&mut data).await?;
        self.read += (size_of::<u64>() + len) as u64;
        serde_json::from_slice(&data).map_err(io::Error::other)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.read == self.written
    }
}
