//! The piece store: data a node keeps for the network.
//!
//! Anything larger than an event (a result archive, a checkpoint, a starting
//! model) is an *object*: a file cut into pieces of equal size, each named
//! by the SHA-256 of its contents. An event that refers to an object lists
//! its pieces, so a piece can be fetched from anyone and checked on arrival,
//! and the pieces of one object can live on different nodes.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Smallest piece a node will normally cut, and the most pieces per object.
pub const DEFAULT_MIN_PIECE: u64 = 1 << 20;
pub const MAX_PIECES: usize = 64;
const SMALLEST_PIECE: u64 = 4096;

/// An object as events describe it: its size, the size of every piece but
/// the last, and the pieces in order.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct ObjectRef {
    pub size: u64,
    pub piece: u64,
    pub pieces: Vec<String>,
}

impl ObjectRef {
    pub fn check(&self, max_size: u64) -> Result<(), String> {
        if self.size == 0 || self.size > max_size {
            return Err(format!("an object must hold between 1 and {max_size} bytes"));
        }
        if self.piece < SMALLEST_PIECE || !self.piece.is_power_of_two() {
            return Err("piece size must be a power of two of at least 4096".into());
        }
        if self.pieces.len() > MAX_PIECES || self.pieces.len() as u64 != self.size.div_ceil(self.piece) {
            return Err("the number of pieces does not match the object's size".into());
        }
        if self.pieces.iter().any(|p| crate::crypto::parse_hex32(p).is_none()) {
            return Err("a piece is named by 64 hex characters".into());
        }
        Ok(())
    }

    /// Each piece's name and length.
    pub fn parts(&self) -> impl Iterator<Item = (&str, u64)> {
        let last = self.pieces.len().saturating_sub(1);
        self.pieces.iter().enumerate().map(move |(i, name)| {
            let len = if i == last { self.size - self.piece * last as u64 } else { self.piece };
            (name.as_str(), len)
        })
    }
}

/// The piece size for an object: the smallest power of two, not below
/// `min_piece`, that needs no more than `MAX_PIECES` pieces.
pub fn piece_size_for(size: u64, min_piece: u64) -> u64 {
    let mut piece = min_piece.max(SMALLEST_PIECE).next_power_of_two();
    while size.div_ceil(piece) > MAX_PIECES as u64 {
        piece *= 2;
    }
    piece
}

pub struct PieceStore {
    dir: PathBuf,
    /// Most bytes this node offers to keep.
    pub capacity: u64,
    pub min_piece: u64,
    have: Mutex<HashMap<String, u64>>,
    /// Pieces just made here that no event refers to yet. They must not be
    /// tidied away in the moment between being written and being announced.
    pinned: Mutex<HashSet<String>>,
}

fn hash_reader(mut reader: impl Read, mut sink: Option<&mut dyn Write>) -> Result<(String, u64)> {
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 16];
    let mut size = 0u64;
    loop {
        let n = reader.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        if let Some(sink) = sink.as_mut() {
            sink.write_all(&buffer[..n])?;
        }
        size += n as u64;
    }
    Ok((hex::encode(hasher.finalize()), size))
}

fn is_piece_name(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl PieceStore {
    pub fn open(dir: &Path, capacity: u64, min_piece: u64) -> Result<PieceStore> {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let mut have = HashMap::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_piece_name(&name) {
                have.insert(name, entry.metadata()?.len());
            } else {
                // Left over from an interrupted transfer.
                let _ = std::fs::remove_file(entry.path());
            }
        }
        Ok(PieceStore { dir: dir.to_path_buf(), capacity, min_piece, have: Mutex::new(have), pinned: Mutex::default() })
    }

    pub fn path(&self, piece: &str) -> PathBuf {
        self.dir.join(piece)
    }

    pub fn has(&self, piece: &str) -> bool {
        self.have.lock().unwrap().contains_key(piece)
    }

    pub fn held_size(&self, piece: &str) -> Option<u64> {
        self.have.lock().unwrap().get(piece).copied()
    }

    pub fn held(&self) -> Vec<(String, u64)> {
        self.have.lock().unwrap().iter().map(|(name, size)| (name.clone(), *size)).collect()
    }

    pub fn used(&self) -> u64 {
        self.have.lock().unwrap().values().sum()
    }

    pub fn free(&self) -> u64 {
        self.capacity.saturating_sub(self.used())
    }

    /// Is there room to keep the results of another run? A node with less
    /// than a twentieth of its storage (or 256 MiB) free stops taking work.
    pub fn has_room(&self) -> bool {
        self.free() >= (self.capacity / 20).min(256 << 20)
    }

    pub fn temp_path(&self) -> PathBuf {
        self.dir.join(format!("incoming-{:016x}", rand::random::<u64>()))
    }

    /// Move a finished download into the store if it is the piece it claims
    /// to be. The temporary file is consumed either way.
    pub fn commit(&self, temp: &Path, piece: &str, size: u64) -> Result<()> {
        let checked = std::fs::File::open(temp).map_err(anyhow::Error::from).and_then(|f| hash_reader(f, None));
        match checked {
            Ok((digest, len)) if digest == piece && len == size => {
                std::fs::rename(temp, self.path(piece))?;
                self.have.lock().unwrap().insert(piece.to_string(), size);
                Ok(())
            }
            Ok((digest, len)) => {
                let _ = std::fs::remove_file(temp);
                bail!("received {len} bytes with digest {digest}, expected {size} bytes of {piece}")
            }
            Err(error) => {
                let _ = std::fs::remove_file(temp);
                Err(error)
            }
        }
    }

    /// Cut a file into pieces, keep them, and describe the object. The
    /// pieces are protected from `remove_unpinned` until `release` is called,
    /// which the caller does once an event refers to them.
    pub fn add_file(&self, file: &Path) -> Result<ObjectRef> {
        let mut source = std::fs::File::open(file).with_context(|| format!("opening {}", file.display()))?;
        let size = source.metadata()?.len();
        if size == 0 {
            bail!("{} is empty", file.display());
        }
        let piece = piece_size_for(size, self.min_piece);
        let mut pieces = Vec::new();
        let mut left = size;
        while left > 0 {
            let len = left.min(piece);
            let temp = self.temp_path();
            let mut out = std::fs::File::create(&temp)?;
            let (digest, copied) = hash_reader((&mut source).take(len), Some(&mut out))?;
            out.sync_all()?;
            if copied != len {
                let _ = std::fs::remove_file(&temp);
                bail!("{} changed while it was being read", file.display());
            }
            std::fs::rename(&temp, self.path(&digest))?;
            self.pinned.lock().unwrap().insert(digest.clone());
            self.have.lock().unwrap().insert(digest.clone(), len);
            pieces.push(digest);
            left -= len;
        }
        Ok(ObjectRef { size, piece, pieces })
    }

    /// Join an object's pieces into `dest`, checking each one again.
    pub fn assemble(&self, object: &ObjectRef, dest: &Path) -> Result<()> {
        let partial = dest.with_extension("partial");
        let mut out = std::fs::File::create(&partial).with_context(|| format!("creating {}", partial.display()))?;
        for (piece, len) in object.parts() {
            let source = std::fs::File::open(self.path(piece)).with_context(|| format!("piece {piece} is missing"))?;
            let (digest, copied) = hash_reader(source, Some(&mut out))?;
            if digest != piece || copied != len {
                let _ = std::fs::remove_file(&partial);
                bail!("piece {piece} is damaged");
            }
        }
        out.sync_all()?;
        std::fs::rename(&partial, dest)?;
        Ok(())
    }

    /// Stop protecting an object's pieces: from now on they are kept only
    /// while the ledger wants them.
    pub fn release(&self, object: &ObjectRef) {
        let mut pinned = self.pinned.lock().unwrap();
        for piece in &object.pieces {
            pinned.remove(piece);
        }
    }

    /// Delete a piece unless it is protected; returns the bytes freed.
    pub fn remove_unpinned(&self, piece: &str) -> u64 {
        if self.pinned.lock().unwrap().contains(piece) {
            return 0;
        }
        self.remove(piece)
    }

    /// Delete a piece; returns the bytes freed.
    pub fn remove(&self, piece: &str) -> u64 {
        let Some(size) = self.have.lock().unwrap().remove(piece) else {
            return 0;
        };
        let _ = std::fs::remove_file(self.path(piece));
        size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn piece_sizes_keep_objects_to_a_bounded_number_of_pieces() {
        assert_eq!(piece_size_for(1, DEFAULT_MIN_PIECE), 1 << 20);
        assert_eq!(piece_size_for(64 << 20, DEFAULT_MIN_PIECE), 1 << 20);
        assert_eq!(piece_size_for((64 << 20) + 1, DEFAULT_MIN_PIECE), 2 << 20);
        assert_eq!(piece_size_for(50 << 30, DEFAULT_MIN_PIECE), 1 << 30);
        assert_eq!(piece_size_for(10_000, 4096), 4096);
    }

    #[test]
    fn a_file_is_cut_checked_and_joined_again() {
        let dir = tempfile::tempdir().unwrap();
        let store = PieceStore::open(&dir.path().join("pieces"), 1 << 30, 4096).unwrap();
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        let file = dir.path().join("archive");
        std::fs::write(&file, &data).unwrap();

        let object = store.add_file(&file).unwrap();
        assert_eq!((object.size, object.piece, object.pieces.len()), (10_000, 4096, 3));
        assert_eq!(object.parts().map(|(_, len)| len).collect::<Vec<_>>(), [4096, 4096, 1808]);
        assert_eq!(object.check(1 << 20), Ok(()));
        assert!(object.check(5000).is_err());
        assert!(object.pieces.iter().all(|p| store.has(p)));
        assert_eq!(store.used(), 10_000);

        let copy = dir.path().join("copy");
        store.assemble(&object, &copy).unwrap();
        assert_eq!(std::fs::read(&copy).unwrap(), data);

        // A damaged piece is noticed; a missing one too.
        std::fs::write(store.path(&object.pieces[1]), vec![0u8; 4096]).unwrap();
        assert!(store.assemble(&object, &copy).is_err());
        // Fresh pieces survive tidying until they are released.
        assert_eq!(store.remove_unpinned(&object.pieces[1]), 0);
        store.release(&object);
        assert_eq!(store.remove_unpinned(&object.pieces[1]), 4096);
        assert!(!store.has(&object.pieces[1]));
        assert!(store.assemble(&object, &copy).is_err());
    }

    #[test]
    fn only_the_named_piece_is_committed_and_the_store_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let store = PieceStore::open(dir.path(), 100, 4096).unwrap();
        let good = hex::encode(Sha256::digest(b"hello"));
        let temp = store.temp_path();
        std::fs::write(&temp, b"hello").unwrap();
        store.commit(&temp, &good, 5).unwrap();
        let temp = store.temp_path();
        std::fs::write(&temp, b"other").unwrap();
        assert!(store.commit(&temp, &good, 5).is_err());
        assert!(!temp.exists());
        assert_eq!(store.free(), 95);

        std::fs::write(dir.path().join("incoming-junk"), b"x").unwrap();
        let reopened = PieceStore::open(dir.path(), 100, 4096).unwrap();
        assert!(reopened.has(&good));
        assert_eq!(reopened.held(), [(good, 5)]);
        assert!(!dir.path().join("incoming-junk").exists());
    }

    #[test]
    fn malformed_object_descriptions_are_refused() {
        let piece = "ab".repeat(32);
        let object = |size, piece_size, n: usize| ObjectRef { size, piece: piece_size, pieces: vec![piece.clone(); n] };
        assert_eq!(object(5000, 4096, 2).check(1 << 20), Ok(()));
        assert!(object(5000, 4096, 1).check(1 << 20).is_err());
        assert!(object(5000, 5000, 1).check(1 << 20).is_err());
        assert!(object(0, 4096, 0).check(1 << 20).is_err());
        let mut bad = object(100, 4096, 1);
        bad.pieces[0] = "xyz".into();
        assert!(bad.check(1 << 20).is_err());
    }
}
