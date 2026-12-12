//! State shared by a node's peer connections, its storage and its workers.

use crate::crypto::{Keypair, PubKey};
use crate::event::{Body, Envelope, Event};
use crate::ledger::{Ledger, Reject, WantedPiece};
use crate::net::Net;
use crate::store::PieceStore;
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

pub const AGENT: &str = concat!("starsathome-node/", env!("CARGO_PKG_VERSION"));

/// A node that has not been heard from for this long is not counted on.
pub const RECORD_LIFE_S: u64 = 300;

pub fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn utc_stamp(secs: u64) -> String {
    // Days since 1970-01-01 to a civil date (Howard Hinnant's algorithm).
    let days = (secs / 86400) as i64 + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 { month_index + 3 } else { month_index - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    let rest = secs % 86400;
    format!("{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}Z", rest / 3600, rest % 3600 / 60, rest % 60)
}

pub type WantedPieces = HashMap<String, WantedPiece>;

static LOG_TO_STDERR: AtomicBool = AtomicBool::new(false);

/// The requester's tool prints its answer on standard output, so anything
/// said along the way must go elsewhere.
pub fn log_to_stderr() {
    LOG_TO_STDERR.store(true, Ordering::SeqCst);
}

pub fn log(message: impl AsRef<str>) {
    if LOG_TO_STDERR.load(Ordering::SeqCst) {
        eprintln!("{}", message.as_ref());
    } else {
        println!("{} {}", utc_stamp(now()), message.as_ref());
    }
}

pub struct Options {
    pub sync_interval: Duration,
    /// How long a new claim waits for a competing claim to show up.
    pub settle: Duration,
    /// How often stored data is checked against what the network wants kept.
    pub store_interval: Duration,
    /// Nodes keep data for others and tell peers about themselves; a
    /// requester's tool does neither.
    pub is_node: bool,
}

#[derive(Default)]
pub struct PeerState {
    pub failures: u32,
    pub skip_until: Option<Instant>,
}

/// What a node last said about itself: where it is and how much it stores.
#[derive(Clone, Debug)]
pub struct NodeRecord {
    pub ts: u64,
    pub address: String,
    pub capacity: u64,
    pub free: u64,
    pub envelope: Envelope,
}

pub struct Node {
    /// This device's key, which signs its events and is its network identity.
    pub key: Keypair,
    pub id: PubKey,
    pub ledger: Mutex<Ledger>,
    pub store: PieceStore,
    pub net: Net,
    pub opts: Options,
    pub data_dir: PathBuf,
    /// Nodes we were told about when joining, with their addresses.
    pub bootstrap: Mutex<Vec<(PubKey, String)>>,
    pub peers: Mutex<HashMap<PubKey, PeerState>>,
    /// Peers an exchange is under way with.
    pub in_flight: Mutex<std::collections::HashSet<PubKey>>,
    /// The latest record from every node we have heard of, ourselves included.
    pub records: Mutex<HashMap<PubKey, NodeRecord>>,
    /// What the ledger said should be kept, when last worked out.
    wanted: Mutex<Option<(Instant, Arc<WantedPieces>)>>,
    /// Pieces no node had when asked, and when to ask again.
    pub retry_after: Mutex<HashMap<String, Instant>>,
    /// Signalled when we have something new to tell peers.
    pub wake_sync: Notify,
    /// Signalled when the ledger gained events.
    pub news: Notify,
    stopping: AtomicBool,
}

impl Node {
    pub fn new(
        key: Keypair,
        ledger: Ledger,
        store: PieceStore,
        net: Net,
        opts: Options,
        data_dir: PathBuf,
    ) -> Arc<Node> {
        Arc::new(Node {
            id: key.public(),
            key,
            ledger: Mutex::new(ledger),
            store,
            net,
            opts,
            data_dir,
            bootstrap: Mutex::new(Vec::new()),
            peers: Mutex::new(HashMap::new()),
            in_flight: Mutex::new(Default::default()),
            records: Mutex::new(HashMap::new()),
            wanted: Mutex::new(None),
            retry_after: Mutex::new(HashMap::new()),
            wake_sync: Notify::new(),
            news: Notify::new(),
            stopping: AtomicBool::new(false),
        })
    }

    /// Sign an event, add it to our ledger and schedule it for peers.
    pub fn publish(&self, body: Body) -> Result<Arc<Event>> {
        let event = self.ledger.lock().unwrap().publish(&self.key, &body, now()).map_err(|reject| match reject {
            Reject::Retry(reason) | Reject::Invalid(reason) => anyhow!("{reason}"),
        })?;
        self.wake_sync.notify_one();
        Ok(event)
    }

    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.news.notify_waiters();
        self.wake_sync.notify_one();
    }

    pub fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    /// Remember a peer named in a join code, so we can find the network again.
    pub fn add_bootstrap(&self, address: &str) -> Result<PubKey> {
        let id = self.net.learn(address)?;
        let mut bootstrap = self.bootstrap.lock().unwrap();
        if id != self.id && !bootstrap.iter().any(|(known, _)| *known == id) {
            bootstrap.push((id, address.trim().to_string()));
        }
        Ok(id)
    }

    /// The pieces the network should be keeping, recomputed when the last
    /// answer is older than `max_age` or lacks the piece being asked about.
    pub fn wanted(&self, max_age: Duration, must_have: Option<&str>) -> Arc<WantedPieces> {
        let cached = self.wanted.lock().unwrap().clone();
        if let Some((at, wanted)) = cached {
            if at.elapsed() <= max_age && must_have.is_none_or(|piece| wanted.contains_key(piece)) {
                return wanted;
            }
        }
        let wanted = Arc::new(self.ledger.lock().unwrap().wanted_pieces(now()));
        *self.wanted.lock().unwrap() = Some((Instant::now(), wanted.clone()));
        wanted
    }

    /// Nodes whose records are recent enough to count on.
    pub fn live_nodes(&self) -> Vec<(PubKey, NodeRecord)> {
        let oldest = now().saturating_sub(RECORD_LIFE_S);
        let records = self.records.lock().unwrap();
        records.iter().filter(|(_, r)| r.ts >= oldest).map(|(id, r)| (*id, r.clone())).collect()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn timestamps_are_civil_utc() {
        assert_eq!(super::utc_stamp(0), "1970-01-01 00:00:00Z");
        assert_eq!(super::utc_stamp(951_782_400), "2000-02-29 00:00:00Z");
        assert_eq!(super::utc_stamp(1_795_765_459), "2026-11-27 07:44:19Z");
    }
}
