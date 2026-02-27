#![forbid(unsafe_code)]

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use consensus_lab_core::{ClusterEvent, JournalCursor, NodeId, NodeSnapshot};
use crc32fast::Hasher;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SparseIndexEntry {
    pub sequence: u64,
    pub byte_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SparseIndex {
    pub stride: u64,
    pub entries: Vec<SparseIndexEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredFrame<T> {
    pub sequence: u64,
    pub crc32: u32,
    pub payload_len: usize,
    pub payload: T,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub node_id: NodeId,
    pub cursor: JournalCursor,
    pub state: NodeSnapshot,
}

#[derive(Debug, Error)]
pub enum JournalError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("crc mismatch for sequence {sequence}: expected {expected}, got {actual}")]
    CrcMismatch {
        sequence: u64,
        expected: u32,
        actual: u32,
    },
}

pub struct ClusterJournal {
    path: PathBuf,
    writer: BufWriter<File>,
    pub index: SparseIndex,
    next_sequence: u64,
    current_offset: u64,
}

pub struct NodeJournal {
    path: PathBuf,
    writer: BufWriter<File>,
    pub node_id: NodeId,
    pub index: SparseIndex,
    next_sequence: u64,
    current_offset: u64,
}

impl ClusterJournal {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().create(true).append(true).read(true).open(&path)?;
        let metadata_len = file.metadata()?.len();
        let mut journal = Self {
            path,
            writer: BufWriter::new(file),
            index: SparseIndex {
                stride: 64,
                entries: Vec::new(),
            },
            next_sequence: 0,
            current_offset: metadata_len,
        };
        if metadata_len > 0 {
            journal.next_sequence = Self::read_all(&journal.path)?.len() as u64;
        }
        Ok(journal)
    }

    pub fn append(&mut self, event: &ClusterEvent) -> Result<JournalCursor, JournalError> {
        let cursor = self.append_frame(event)?;
        if cursor.sequence % self.index.stride == 0 {
            self.index.entries.push(SparseIndexEntry {
                sequence: cursor.sequence,
                byte_offset: cursor.byte_offset,
            });
        }
        Ok(cursor)
    }

    pub fn flush(&mut self) -> Result<(), JournalError> {
        self.writer.flush()?;
        Ok(())
    }

    pub fn read_all(path: impl AsRef<Path>) -> Result<Vec<StoredFrame<ClusterEvent>>, JournalError> {
        read_frames(path)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn append_frame<T: Serialize>(&mut self, value: &T) -> Result<JournalCursor, JournalError> {
        let payload = serde_json::to_vec(value)?;
        let crc32 = crc32(&payload);
        let frame = StoredFrame {
            sequence: self.next_sequence,
            crc32,
            payload_len: payload.len(),
            payload,
        };
        let encoded = serde_json::to_vec(&frame)?;
        self.writer.write_all(&encoded)?;
        self.writer.write_all(b"\n")?;
        let cursor = JournalCursor {
            sequence: self.next_sequence,
            byte_offset: self.current_offset,
        };
        self.next_sequence += 1;
        self.current_offset += encoded.len() as u64 + 1;
        Ok(cursor)
    }
}

impl NodeJournal {
    pub fn open(node_id: NodeId, path: impl AsRef<Path>) -> Result<Self, JournalError> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().create(true).append(true).read(true).open(&path)?;
        let metadata_len = file.metadata()?.len();
        let mut journal = Self {
            path,
            writer: BufWriter::new(file),
            node_id,
            index: SparseIndex {
                stride: 32,
                entries: Vec::new(),
            },
            next_sequence: 0,
            current_offset: metadata_len,
        };
        if metadata_len > 0 {
            journal.next_sequence = Self::read_all(&journal.path)?.len() as u64;
        }
        Ok(journal)
    }

    pub fn append(&mut self, snapshot: &NodeSnapshot) -> Result<JournalCursor, JournalError> {
        let cursor = self.append_frame(snapshot)?;
        if cursor.sequence % self.index.stride == 0 {
            self.index.entries.push(SparseIndexEntry {
                sequence: cursor.sequence,
                byte_offset: cursor.byte_offset,
            });
        }
        Ok(cursor)
    }

    pub fn flush(&mut self) -> Result<(), JournalError> {
        self.writer.flush()?;
        Ok(())
    }

    pub fn read_all(path: impl AsRef<Path>) -> Result<Vec<StoredFrame<NodeSnapshot>>, JournalError> {
        read_frames(path)
    }

    pub fn write_snapshot(
        &mut self,
        snapshot_path: impl AsRef<Path>,
        state: &NodeSnapshot,
    ) -> Result<SnapshotManifest, JournalError> {
        let cursor = self.append(state)?;
        self.flush()?;
        let manifest = SnapshotManifest {
            node_id: self.node_id,
            cursor,
            state: state.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        std::fs::write(snapshot_path, bytes)?;
        Ok(manifest)
    }

    pub fn load_snapshot(path: impl AsRef<Path>) -> Result<SnapshotManifest, JournalError> {
        let data = std::fs::read(path)?;
        Ok(serde_json::from_slice(&data)?)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn append_frame<T: Serialize>(&mut self, value: &T) -> Result<JournalCursor, JournalError> {
        let payload = serde_json::to_vec(value)?;
        let crc32 = crc32(&payload);
        let frame = StoredFrame {
            sequence: self.next_sequence,
            crc32,
            payload_len: payload.len(),
            payload,
        };
        let encoded = serde_json::to_vec(&frame)?;
        self.writer.write_all(&encoded)?;
        self.writer.write_all(b"\n")?;
        let cursor = JournalCursor {
            sequence: self.next_sequence,
            byte_offset: self.current_offset,
        };
        self.next_sequence += 1;
        self.current_offset += encoded.len() as u64 + 1;
        Ok(cursor)
    }
}

pub struct JournalCodec;

impl JournalCodec {
    pub fn encode<T: Serialize>(value: &T) -> Result<Bytes, JournalError> {
        Ok(Bytes::from(serde_json::to_vec(value)?))
    }

    pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, JournalError> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

fn read_frames<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<Vec<StoredFrame<T>>, JournalError> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut frames = Vec::new();

    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let raw_frame: StoredFrame<Vec<u8>> = serde_json::from_str(&line)?;
        let actual = crc32(&raw_frame.payload);
        if actual != raw_frame.crc32 {
            return Err(JournalError::CrcMismatch {
                sequence: raw_frame.sequence,
                expected: raw_frame.crc32,
                actual,
            });
        }
        let payload = serde_json::from_slice(&raw_frame.payload)?;
        frames.push(StoredFrame {
            sequence: raw_frame.sequence,
            crc32: raw_frame.crc32,
            payload_len: raw_frame.payload_len,
            payload,
        });
    }

    Ok(frames)
}

fn crc32(payload: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(payload);
    hasher.finalize()
}
