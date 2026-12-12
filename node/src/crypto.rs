//! Keys, signatures and hashes.
//!
//! There are two kinds of Ed25519 key. An **account** key is a person's
//! credential: it can be carried to any machine, and all it ever signs is
//! permission for a device to act for the account. A **device** key belongs
//! to one node or one installation of the requester tool, never leaves it,
//! and signs that device's events.
//!
//! An event's id is a SHA-256 over a domain tag, the author's public key and
//! the exact payload text; the signature is made over that id. Nothing is
//! ever re-serialised before hashing, so two implementations cannot disagree
//! about what was signed.

use anyhow::{bail, Context, Result};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::path::Path;

pub type Id = [u8; 32];
pub type PubKey = [u8; 32];

const EVENT_DOMAIN: &[u8] = b"starsathome-event-v1\0";
const DEVICE_DOMAIN: &[u8] = b"starsathome-device-v1\0";
const RECORD_DOMAIN: &[u8] = b"starsathome-node-v1\0";
/// What an account credential looks like when written down.
pub const CREDENTIAL_PREFIX: &str = "sah_";

pub fn sha256(parts: &[&[u8]]) -> Id {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

pub fn event_id(author: &PubKey, payload: &str) -> Id {
    sha256(&[EVENT_DOMAIN, author, payload.as_bytes()])
}

/// What an account signs to let `device` act for it on network `net_id`.
pub fn device_message(net_id: &str, device: &PubKey) -> Id {
    sha256(&[DEVICE_DOMAIN, net_id.as_bytes(), b"\0", device])
}

/// What a node signs when it tells peers where it is and how much it stores.
pub fn record_id(author: &PubKey, payload: &str) -> Id {
    sha256(&[RECORD_DOMAIN, author, payload.as_bytes()])
}

pub fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    let mut out = [0u8; 32];
    (text.len() == 64 && hex::decode_to_slice(text, &mut out).is_ok()).then_some(out)
}

pub fn parse_hex64(text: &str) -> Option<[u8; 64]> {
    let mut out = [0u8; 64];
    (text.len() == 128 && hex::decode_to_slice(text, &mut out).is_ok()).then_some(out)
}

pub fn verify(key: &PubKey, message: &[u8], signature: &[u8; 64]) -> bool {
    let Ok(key) = VerifyingKey::from_bytes(key) else {
        return false;
    };
    key.verify_strict(message, &Signature::from_bytes(signature)).is_ok()
}

pub struct Keypair {
    key: SigningKey,
}

impl Keypair {
    pub fn generate() -> Result<Self> {
        let mut seed = [0u8; 32];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut seed))
            .context("reading /dev/urandom")?;
        Ok(Self::from_seed(seed))
    }

    pub fn from_seed(seed: [u8; 32]) -> Self {
        Self { key: SigningKey::from_bytes(&seed) }
    }

    pub fn public(&self) -> PubKey {
        self.key.verifying_key().to_bytes()
    }

    pub fn public_hex(&self) -> String {
        hex::encode(self.public())
    }

    pub fn seed(&self) -> [u8; 32] {
        self.key.to_bytes()
    }

    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        self.key.sign(message).to_bytes()
    }

    /// The account credential: `sah_` and the seed in hex. Whoever has it
    /// is the account.
    pub fn credential(&self) -> String {
        format!("{CREDENTIAL_PREFIX}{}", hex::encode(self.key.to_bytes()))
    }

    pub fn from_credential(text: &str) -> Result<Self> {
        let seed = text.trim().strip_prefix(CREDENTIAL_PREFIX).and_then(parse_hex32);
        match seed {
            Some(seed) => Ok(Self::from_seed(seed)),
            None => bail!("that is not an account credential (expected {CREDENTIAL_PREFIX} and 64 hex characters)"),
        }
    }

    /// Permission for `device` to act for this account.
    pub fn certify(&self, net_id: &str, device: &PubKey) -> String {
        hex::encode(self.sign(&device_message(net_id, device)))
    }

    /// A key file is the 32-byte seed in hex (an account's may carry the
    /// credential prefix), readable only by its owner.
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading key file {}", path.display()))?;
        let text = text.trim();
        match parse_hex32(text.strip_prefix(CREDENTIAL_PREFIX).unwrap_or(text)) {
            Some(seed) => Ok(Self::from_seed(seed)),
            None => bail!("{} is not a key file (expected 64 hex characters)", path.display()),
        }
    }

    pub fn save_new(&self, path: &Path) -> Result<()> {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("creating key file {}", path.display()))?;
        writeln!(file, "{}", hex::encode(self.key.to_bytes()))?;
        file.sync_all()?;
        Ok(())
    }

    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.exists() {
            return Self::load(path);
        }
        let key = Self::generate()?;
        key.save_new(path)?;
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_verify_only_for_the_signed_message_and_key() {
        let key = Keypair::from_seed([7; 32]);
        let other = Keypair::from_seed([8; 32]);
        let id = event_id(&key.public(), "{\"x\":1}");
        let sig = key.sign(&id);
        assert!(verify(&key.public(), &id, &sig));
        assert!(!verify(&other.public(), &id, &sig));
        assert!(!verify(&key.public(), &event_id(&key.public(), "{\"x\":2}"), &sig));
        // The author is part of the id, so an event cannot be re-attributed.
        assert_ne!(id, event_id(&other.public(), "{\"x\":1}"));
    }

    #[test]
    fn a_credential_is_the_account_and_certifies_devices_for_one_network() {
        let account = Keypair::from_seed([5; 32]);
        let again = Keypair::from_credential(&account.credential()).unwrap();
        assert_eq!(account.public(), again.public());
        assert!(Keypair::from_credential("sah_1234").is_err());
        assert!(Keypair::from_credential(&hex::encode([5; 32])).is_err());

        let device = Keypair::from_seed([6; 32]).public();
        let cert = parse_hex64(&account.certify("net-a", &device)).unwrap();
        assert!(verify(&account.public(), &device_message("net-a", &device), &cert));
        assert!(!verify(&account.public(), &device_message("net-b", &device), &cert));
        assert!(!verify(&account.public(), &device_message("net-a", &[9; 32]), &cert));
    }

    #[test]
    fn key_files_round_trip_and_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.key");
        let made = Keypair::load_or_create(&path).unwrap();
        let again = Keypair::load_or_create(&path).unwrap();
        assert_eq!(made.public(), again.public());
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        std::fs::write(&path, "not a key").unwrap();
        assert!(Keypair::load(&path).is_err());
    }
}
