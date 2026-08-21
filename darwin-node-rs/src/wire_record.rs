use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use crate::protocol::Message;
use crate::zmq::{Context, ZmqError, ZMQ_PULL, ZMQ_PUSH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PatchU16 {
    pub offset: usize,
    pub from: u16,
    pub to: u16,
}

#[derive(Debug)]
pub enum ProxyError {
    Io(io::Error),
    Zmq(ZmqError),
}

impl std::fmt::Display for ProxyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "wire recorder I/O failed: {error}"),
            Self::Zmq(error) => write!(f, "wire recorder ZeroMQ failed: {error}"),
        }
    }
}

impl std::error::Error for ProxyError {}

impl From<io::Error> for ProxyError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<ZmqError> for ProxyError {
    fn from(value: ZmqError) -> Self {
        Self::Zmq(value)
    }
}

pub fn run_proxy(
    listen: &str,
    forward: &str,
    output_dir: &Path,
    patch: Option<PatchU16>,
) -> Result<(), ProxyError> {
    fs::create_dir_all(output_dir)?;
    let context = Context::new()?;
    let inbound = context.socket(ZMQ_PULL)?;
    let outbound = context.socket(ZMQ_PUSH)?;
    inbound.bind(listen)?;
    outbound.connect(forward)?;
    println!("record-proxy ready: {listen} -> {forward}");

    for sequence in 0_u64.. {
        let mut bytes = inbound.recv()?;
        let path = message_path(output_dir, sequence, &bytes);
        fs::write(&path, &bytes)?;
        if let Some(patch) = patch {
            apply_u16_patch(&mut bytes, patch);
        }
        outbound.send(&bytes)?;
        println!("recorded {} bytes to {}", bytes.len(), path.display());
    }
    unreachable!()
}

pub fn send_messages(endpoint: &str, messages: &[Vec<u8>]) -> Result<(), ProxyError> {
    let context = Context::new()?;
    let socket = context.socket(ZMQ_PUSH)?;
    socket.connect(endpoint)?;
    thread::sleep(Duration::from_millis(250));
    for bytes in messages {
        socket.send(bytes)?;
        println!("sent {} bytes to {endpoint}", bytes.len());
    }
    thread::sleep(Duration::from_millis(250));
    Ok(())
}

fn apply_u16_patch(bytes: &mut [u8], patch: PatchU16) {
    let Some(field) = bytes.get_mut(patch.offset..patch.offset.saturating_add(2)) else {
        return;
    };
    let current = u16::from_le_bytes([field[0], field[1]]);
    if current == patch.from {
        field.copy_from_slice(&patch.to.to_le_bytes());
    }
}

fn message_path(output_dir: &Path, sequence: u64, bytes: &[u8]) -> PathBuf {
    let detail = Message::parse(bytes)
        .map(|message| {
            format!(
                "cmd{:02}-task{}-req{:016x}",
                message.header.cmd_type as u32,
                message
                    .task_id()
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_string()),
                message.request_id().unwrap_or_default()
            )
        })
        .unwrap_or_else(|_| "unparsed".to_string());
    output_dir.join(format!("{sequence:06}-{detail}.bin"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patch_changes_only_matching_u16() {
        let mut bytes = vec![0xaa, 0x11, 0x4b, 0xbb];
        apply_u16_patch(
            &mut bytes,
            PatchU16 {
                offset: 1,
                from: 19_217,
                to: 9_217,
            },
        );
        assert_eq!(bytes, [0xaa, 0x01, 0x24, 0xbb]);
    }
}
