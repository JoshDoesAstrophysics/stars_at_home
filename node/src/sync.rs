//! Keeping in step with peers: events, node records and stored pieces.
//!
//! Every few seconds a node contacts some of the nodes it knows. The two
//! compare how much they hold of each author's chain and exchange what the
//! other lacks, so an event published anywhere spreads to everyone. They
//! also pass on *node records*: short signed notes in which each node says
//! where it can be reached and how much storage it offers. Records are not
//! part of the ledger; only the newest one per node is kept.
//!
//! Separately, each node keeps comparing what it stores with what the ledger
//! says the network should be keeping, fetches the pieces that are its to
//! keep, and deletes what nobody needs any more.

use crate::crypto::{parse_hex32, parse_hex64, record_id, verify, PubKey};
use crate::event::Envelope;
use crate::genesis::Network;
use crate::ledger::{Accepted, WantedPiece, MAX_FUTURE_S};
use crate::net::{parse_address, read_frame, receive_file, send_file, write_frame, Net, Relay, Reply, Request};
use crate::node::{log, now, Node, NodeRecord, RECORD_LIFE_S};
use crate::store::ObjectRef;
use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_SYNC_EVENTS: usize = 2000;
const MAX_SYNC_BYTES: usize = 4 << 20;
const MAX_PEERS_PER_ROUND: usize = 8;
/// Pieces fetched in one pass over the store, so one pass stays short.
const FETCHES_PER_PASS: usize = 64;
const JOIN_PREFIX: &str = "sahnet_";

// ------------------------------------------------------------ join codes

/// A join code names a network and one node of it: `sahnet_<id>_<address>`.
pub fn join_code(network_id: &str, address: &str) -> String {
    format!("{JOIN_PREFIX}{network_id}_{address}")
}

pub fn parse_join_code(text: &str) -> Result<(String, String)> {
    let parts = text.trim().strip_prefix(JOIN_PREFIX).and_then(|rest| rest.split_once('_'));
    match parts {
        Some((network, address)) if parse_hex32(network).is_some() && parse_address(address).is_ok() => {
            Ok((network.to_string(), address.to_string()))
        }
        _ => bail!("that is not a join code (it starts with {JOIN_PREFIX} and is given out by a running node)"),
    }
}

/// Ask the peers of a join code for the network's rules, and check that
/// they are the rules the code names.
pub async fn fetch_genesis(net: &Net, network_id: &str, peers: &[PubKey]) -> Result<Network> {
    let mut problems = Vec::new();
    for peer in peers {
        match net.call(peer, &Request::Genesis, None).await {
            Ok((Reply::Genesis { raw }, _)) => match Network::from_raw(raw) {
                Ok(network) if network.id == network_id => return Ok(network),
                Ok(_) => problems.push("a node answered for a different network".to_string()),
                Err(error) => problems.push(format!("{error}")),
            },
            Ok(_) => problems.push("unexpected answer".to_string()),
            Err(error) => problems.push(format!("{error}")),
        }
    }
    bail!("could not reach the network: {}", problems.join("; "))
}

// ---------------------------------------------------------- node records

#[derive(Serialize, Deserialize)]
struct RecordPayload {
    net: String,
    ts: u64,
    address: String,
    capacity: u64,
    free: u64,
}

/// Sign a fresh record about ourselves if the last one is getting old.
pub fn refresh_own_record(node: &Node) {
    if !node.opts.is_node {
        return;
    }
    let address = node.net.address();
    let current = node.records.lock().unwrap().get(&node.id).map(|r| (r.ts, r.address.clone()));
    if current.is_some_and(|(ts, known)| now() < ts + 15 && known == address) {
        return;
    }
    let net = node.ledger.lock().unwrap().network.short.clone();
    let (capacity, free) = (node.store.capacity, node.store.free());
    let payload = RecordPayload { net, ts: now(), address: address.clone(), capacity, free };
    let p = serde_json::to_string(&payload).expect("records serialise");
    let s = hex::encode(node.key.sign(&record_id(&node.id, &p)));
    let envelope = Envelope { a: hex::encode(node.id), p, s };
    let record = NodeRecord { ts: payload.ts, address, capacity, free, envelope };
    node.records.lock().unwrap().insert(node.id, record);
}

/// Take in a record a peer passed on. Only nodes known to the ledger are
/// believed, and only about themselves.
fn accept_record(node: &Node, envelope: &Envelope) -> bool {
    let (Some(author), Some(signature)) = (parse_hex32(&envelope.a), parse_hex64(&envelope.s)) else {
        return false;
    };
    if author == node.id || envelope.p.len() > 4096 || !verify(&author, &record_id(&author, &envelope.p), &signature) {
        return false;
    }
    let Ok(payload) = serde_json::from_str::<RecordPayload>(&envelope.p) else {
        return false;
    };
    let time = now();
    if payload.ts > time + MAX_FUTURE_S || payload.ts + RECORD_LIFE_S < time {
        return false;
    }
    let known = {
        let ledger = node.ledger.lock().unwrap();
        payload.net == ledger.network.short && ledger.devices.get(&author).is_some_and(|d| d.is_node)
    };
    if !known || !parse_address(&payload.address).is_ok_and(|(id, _)| id == author) {
        return false;
    }
    let mut records = node.records.lock().unwrap();
    if records.get(&author).is_some_and(|have| have.ts >= payload.ts) {
        return false;
    }
    let _ = node.net.learn(&payload.address);
    let record = NodeRecord {
        ts: payload.ts,
        address: payload.address,
        capacity: payload.capacity,
        free: payload.free,
        envelope: envelope.clone(),
    };
    records.insert(author, record);
    true
}

fn records_to_share(node: &Node) -> Vec<Envelope> {
    node.live_nodes().into_iter().map(|(_, record)| record.envelope).collect()
}

#[derive(Serialize, Deserialize, Default)]
struct SavedPeers {
    addresses: Vec<String>,
    /// Peers that did not answer, and when (so the next run skips them at first).
    #[serde(default)]
    silent: HashMap<String, u64>,
}

/// Remember the nodes we know between runs, so that a restart finds the
/// network again without a join code.
pub fn save_peers(node: &Node) {
    let addresses = node.bootstrap.lock().unwrap().iter().map(|(_, a)| a.clone()).collect();
    let mut saved = SavedPeers { addresses, silent: HashMap::new() };
    for (id, record) in node.live_nodes() {
        if id != node.id && !saved.addresses.contains(&record.address) {
            saved.addresses.push(record.address);
        }
    }
    saved.addresses.truncate(64);
    for (id, state) in node.peers.lock().unwrap().iter() {
        if state.failures > 0 {
            saved.silent.insert(hex::encode(id), now());
        }
    }
    let path = node.data_dir.join("peers.json");
    let _ = std::fs::write(path, serde_json::to_string_pretty(&saved).unwrap_or_default());
}

pub fn load_peers(node: &Node) {
    let text = std::fs::read_to_string(node.data_dir.join("peers.json")).ok();
    let saved: SavedPeers = text.and_then(|text| serde_json::from_str(&text).ok()).unwrap_or_default();
    for address in &saved.addresses {
        let _ = node.add_bootstrap(address);
    }
    for (id, at) in &saved.silent {
        if let Some(id) = parse_hex32(id).filter(|_| at + 60 > now()) {
            node.net.mark_unreachable(&id);
        }
    }
}

// ---------------------------------------------------------------- serving

fn refuse(reason: impl Into<String>) -> Reply {
    Reply::No { reason: reason.into() }
}

async fn answer(
    node: &Arc<Node>,
    request: Request,
    send: &mut iroh::endpoint::SendStream,
    recv: &mut iroh::endpoint::RecvStream,
) -> Result<()> {
    let short = node.ledger.lock().unwrap().network.short.clone();
    let reply = match request {
        Request::Genesis => Reply::Genesis { raw: node.ledger.lock().unwrap().network.raw.clone() },
        Request::Sync { net, .. } | Request::Push { net, .. } if net != short => refuse("different network"),
        Request::Sync { heads, records, .. } => {
            for record in &records {
                accept_record(node, record);
            }
            let ledger = node.ledger.lock().unwrap();
            let events = ledger.missing_for(&heads, MAX_SYNC_EVENTS, MAX_SYNC_BYTES);
            let heads = ledger.heads();
            drop(ledger);
            Reply::Sync { events, heads, records: records_to_share(node) }
        }
        Request::Push { events, .. } => {
            let results = node.ledger.lock().unwrap().accept_many(&events, now());
            let accepted = results.iter().filter(|r| matches!(r, Ok(Accepted::New(_)))).count() as u32;
            let refused: Vec<String> =
                results.iter().filter_map(|r| r.as_ref().err().map(|e| format!("{e:?}"))).collect();
            if accepted > 0 {
                node.news.notify_waiters();
                node.wake_sync.notify_one();
            }
            Reply::Push { accepted, refused }
        }
        Request::Have { pieces } => Reply::Have { have: pieces.iter().map(|p| node.store.has(p)).collect() },
        Request::Get { piece } => {
            let size = node.store.held_size(&piece);
            let Some(size) = size else {
                return write_frame(send, &refuse("not here")).await;
            };
            write_frame(send, &Reply::Data { size }).await?;
            return send_file(send, &node.store.path(&piece)).await;
        }
        Request::Put { piece, size } => {
            let wanted = node.wanted(Duration::from_secs(5), Some(&piece));
            if !node.opts.is_node || !wanted.get(&piece).is_some_and(|w| w.size == size) {
                refuse("no event this node knows refers to that piece")
            } else if node.store.has(&piece) {
                Reply::Done
            } else if node.store.free() < size {
                refuse("this node's storage is full")
            } else {
                let temp = node.store.temp_path();
                receive_file(recv, size, &temp).await?;
                let (store, name) = (node.clone(), piece.clone());
                let stored = tokio::task::spawn_blocking(move || store.store.commit(&temp, &name, size)).await?;
                match stored {
                    Ok(()) => Reply::Done,
                    Err(error) => refuse(format!("{error}")),
                }
            }
        }
    };
    write_frame(send, &reply).await
}

/// Answer peers until the endpoint closes.
pub async fn serve(node: Arc<Node>) {
    while let Some(incoming) = node.net.endpoint.accept().await {
        let node = node.clone();
        tokio::spawn(async move {
            let Ok(connection) = incoming.await else {
                return;
            };
            while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                let node = node.clone();
                tokio::spawn(async move {
                    let work = async {
                        let request: Request = read_frame(&mut recv).await?;
                        answer(&node, request, &mut send, &mut recv).await?;
                        send.finish().map_err(|e| anyhow!("{e}"))
                    };
                    // A stalled peer must not hold a stream open for ever.
                    let _ = tokio::time::timeout(Duration::from_secs(600), work).await;
                });
            }
        });
    }
}

// ---------------------------------------------------------------- syncing

/// Exchange events and node records with one peer until neither has news.
pub async fn sync_peer(node: &Node, peer: &PubKey) -> Result<()> {
    for _ in 0..10_000 {
        let (net, heads) = {
            let ledger = node.ledger.lock().unwrap();
            (ledger.network.short.clone(), ledger.heads().into_iter().collect())
        };
        let request = Request::Sync { net: net.clone(), heads, records: records_to_share(node) };
        let (events, theirs, records) = match node.net.call(peer, &request, None).await?.0 {
            Reply::Sync { events, heads, records } => (events, heads, records),
            Reply::No { reason } => bail!("the peer refused: {reason}"),
            _ => bail!("unexpected answer"),
        };
        for record in &records {
            accept_record(node, record);
        }
        let results = node.ledger.lock().unwrap().accept_many(&events, now());
        let new = results.iter().filter(|r| matches!(r, Ok(Accepted::New(_)))).count();
        if new > 0 {
            node.news.notify_waiters();
        }
        let theirs: HashMap<String, u64> = theirs.into_iter().collect();
        let mine = node.ledger.lock().unwrap().missing_for(&theirs, MAX_SYNC_EVENTS, MAX_SYNC_BYTES);
        let sent = mine.len();
        if sent > 0 {
            match node.net.call(peer, &Request::Push { net, events: mine }, None).await?.0 {
                Reply::Push { .. } => {}
                Reply::No { reason } => bail!("the peer refused: {reason}"),
                _ => bail!("unexpected answer"),
            }
        }
        if new == 0 && sent < MAX_SYNC_EVENTS {
            break;
        }
    }
    Ok(())
}

/// The peers worth contacting now: those we were told about, those whose
/// records we hold and, where an address lookup exists, other recent nodes.
fn peers_to_contact(node: &Node) -> Vec<PubKey> {
    let mut peers: Vec<PubKey> = node.bootstrap.lock().unwrap().iter().map(|(id, _)| *id).collect();
    peers.extend(node.live_nodes().into_iter().map(|(id, _)| id));
    if node.net.relay == Relay::Public {
        let recent = now().saturating_sub(3600);
        let ledger = node.ledger.lock().unwrap();
        peers.extend(ledger.devices.iter().filter(|(_, d)| d.is_node && d.last_ts >= recent).map(|(id, _)| *id));
    }
    let mut seen = HashSet::from([node.id]);
    peers.retain(|id| seen.insert(*id));
    let time = Instant::now();
    let state = node.peers.lock().unwrap();
    peers.retain(|id| !state.get(id).and_then(|s| s.skip_until).is_some_and(|until| until > time));
    drop(state);
    if peers.iter().any(|id| !node.net.is_unreachable(id)) {
        peers.retain(|id| !node.net.is_unreachable(id));
    }
    if peers.len() > MAX_PEERS_PER_ROUND {
        for i in 0..MAX_PEERS_PER_ROUND {
            let j = rand::random_range(i..peers.len());
            peers.swap(i, j);
        }
        peers.truncate(MAX_PEERS_PER_ROUND);
    }
    peers
}

fn note_outcome(node: &Node, peer: PubKey, outcome: &Result<()>) {
    let mut peers = node.peers.lock().unwrap();
    let state = peers.entry(peer).or_default();
    match outcome {
        Ok(()) => {
            if state.failures > 0 {
                log(format!("peer {} is reachable again", &hex::encode(peer)[..12]));
            }
            *state = Default::default();
        }
        Err(error) => {
            state.failures += 1;
            let wait = node.opts.sync_interval.saturating_mul(1 << state.failures.min(8));
            state.skip_until = Some(Instant::now() + wait.min(Duration::from_secs(300)));
            if state.failures == 1 {
                log(format!("peer {} is unavailable ({error}); will keep trying", &hex::encode(peer)[..12]));
            }
        }
    }
}

/// Start a round with every chosen peer at once and return the peers that
/// answered within `patience`, or within `grace` of the first answer. An
/// unreachable peer takes a long time to give up on, so exchanges that are
/// still going carry on in the background rather than hold everyone up.
pub async fn sync_all(node: &Arc<Node>, patience: Duration, grace: Duration) -> Vec<PubKey> {
    refresh_own_record(node);
    let (report, mut reports) = tokio::sync::mpsc::unbounded_channel();
    let mut started = 0;
    for peer in peers_to_contact(node) {
        if !node.in_flight.lock().unwrap().insert(peer) {
            continue;
        }
        started += 1;
        let (node, report) = (node.clone(), report.clone());
        tokio::spawn(async move {
            let outcome = sync_peer(&node, &peer).await;
            node.in_flight.lock().unwrap().remove(&peer);
            note_outcome(&node, peer, &outcome);
            let _ = report.send((peer, outcome.is_ok()));
        });
    }
    drop(report);
    let deadline = Instant::now() + patience;
    let mut limit = deadline;
    let mut reached = Vec::new();
    for _ in 0..started {
        match tokio::time::timeout_at(limit.into(), reports.recv()).await {
            Ok(Some((peer, true))) => {
                if reached.is_empty() {
                    limit = deadline.min(Instant::now() + grace);
                }
                reached.push(peer);
            }
            Ok(Some((_, false))) => {}
            _ => break,
        }
    }
    reached
}

/// Sync until told to stop.
pub async fn run(node: Arc<Node>) {
    let mut saved = Instant::now();
    while !node.stopping() {
        let interval = node.opts.sync_interval;
        sync_all(&node, interval, interval).await;
        if saved.elapsed() > Duration::from_secs(60) {
            saved = Instant::now();
            save_peers(&node);
        }
        tokio::select! {
            _ = node.wake_sync.notified() => {}
            _ = tokio::time::sleep(node.opts.sync_interval) => {}
        }
    }
    save_peers(&node);
}

// ---------------------------------------------------------------- storage

/// A node as far as storing a piece is concerned.
#[derive(Clone, Debug)]
pub struct StorageNode {
    pub id: PubKey,
    pub capacity: u64,
    pub free: u64,
}

/// Which nodes should keep a piece: the `copies` best-ranked nodes that
/// have room for it. The ranking is a fixed pseudo-random order for each
/// piece, weighted by the storage each node offers, so every node works out
/// the same answer, big nodes take proportionally more, and little moves
/// when a node comes or goes.
pub fn placement(piece: &str, size: u64, nodes: &[StorageNode], copies: usize) -> Vec<PubKey> {
    let mut ranked: Vec<(f64, PubKey)> = nodes
        .iter()
        .filter(|n| n.capacity > 0 && n.free >= size)
        .map(|n| {
            let digest = Sha256::new().chain_update(piece.as_bytes()).chain_update(n.id).finalize();
            let draw = u64::from_be_bytes(digest[..8].try_into().expect("eight bytes"));
            let uniform = (draw as f64 + 1.0) / (u64::MAX as f64 + 2.0);
            (-uniform.ln() / n.capacity as f64, n.id)
        })
        .collect();
    ranked.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    ranked.into_iter().take(copies).map(|(_, id)| id).collect()
}

/// Every live node other than this one, as storage.
fn other_storage(node: &Node) -> Vec<StorageNode> {
    let live = node.live_nodes().into_iter().filter(|(id, _)| *id != node.id);
    live.map(|(id, r)| StorageNode { id, capacity: r.capacity, free: r.free }).collect()
}

/// Download one piece from the first source that has it.
pub async fn fetch_piece(node: &Arc<Node>, piece: &str, size: u64, sources: &[PubKey]) -> bool {
    let mut tried = HashSet::from([node.id]);
    for source in sources.iter().filter(|id| tried.insert(**id)) {
        let request = Request::Get { piece: piece.to_string() };
        let Ok((Reply::Data { size: offered }, mut stream)) = node.net.call(source, &request, None).await else {
            continue;
        };
        if offered != size {
            continue;
        }
        let temp = node.store.temp_path();
        if receive_file(&mut stream, size, &temp).await.is_err() {
            let _ = std::fs::remove_file(&temp);
            continue;
        }
        let (store, name) = (node.clone(), piece.to_string());
        let stored = tokio::task::spawn_blocking(move || store.store.commit(&temp, &name, size)).await;
        if matches!(stored, Ok(Ok(()))) {
            return true;
        }
    }
    false
}

/// Where a piece is most likely to be: whoever made it, then the nodes
/// that should be keeping it, then everyone else we know.
fn likely_holders(node: &Node, piece: &str, size: u64, producer: Option<PubKey>, copies: usize) -> Vec<PubKey> {
    let others = other_storage(node);
    let mut sources: Vec<PubKey> = producer.into_iter().collect();
    sources.extend(placement(piece, size, &others, copies));
    sources.extend(others.iter().map(|n| n.id));
    sources.extend(node.bootstrap.lock().unwrap().iter().map(|(id, _)| *id));
    // Ask the nodes that have been answering before the ones that have not.
    sources.sort_by_key(|id| node.net.is_unreachable(id));
    sources
}

/// Make sure every piece of an object is in our store.
pub async fn ensure_object(node: &Arc<Node>, object: &ObjectRef, producer: Option<PubKey>) -> Result<()> {
    let copies = node.ledger.lock().unwrap().network.genesis.storage_copies as usize;
    for (piece, size) in object.parts() {
        if node.store.has(piece) {
            continue;
        }
        let sources = likely_holders(node, piece, size, producer, copies);
        if !fetch_piece(node, piece, size, &sources).await {
            bail!("piece {} is not on any of the {} node(s) reachable now", &piece[..12], sources.len());
        }
    }
    Ok(())
}

/// Hand an object's pieces to the nodes that should keep them. Returns the
/// smallest number of copies any piece ended up with.
pub async fn push_object(node: &Arc<Node>, object: &ObjectRef, reachable: &[PubKey]) -> Result<usize> {
    let copies = node.ledger.lock().unwrap().network.genesis.storage_copies as usize;
    let others: Vec<StorageNode> = other_storage(node).into_iter().filter(|n| reachable.contains(&n.id)).collect();
    let mut fewest = usize::MAX;
    for (piece, size) in object.parts() {
        let mut stored = 0;
        let mut problems = Vec::new();
        let chosen = placement(piece, size, &others, others.len());
        for target in chosen {
            if stored >= copies {
                break;
            }
            let request = Request::Put { piece: piece.to_string(), size };
            match node.net.call(&target, &request, Some(&node.store.path(piece))).await {
                Ok((Reply::Done, _)) => stored += 1,
                Ok((Reply::No { reason }, _)) => problems.push(reason),
                Ok(_) => problems.push("unexpected answer".into()),
                Err(error) => problems.push(format!("{error}")),
            }
        }
        if stored == 0 {
            bail!(
                "no node took the data ({})",
                if problems.is_empty() { "none has room".into() } else { problems.join("; ") }
            );
        }
        fewest = fewest.min(stored);
    }
    Ok(fewest)
}

/// One pass over the store: drop what the network no longer wants, fetch
/// what is ours to keep, and when short of room hand our surplus to others.
pub async fn maintain_store(node: &Arc<Node>) {
    let wanted = node.wanted(Duration::ZERO, None);
    let mut freed = 0u64;
    for (piece, _) in node.store.held() {
        if !wanted.contains_key(&piece) {
            freed += node.store.remove_unpinned(&piece);
        }
    }
    if freed > 0 {
        log(format!("deleted {} of data that was collected, superseded or expired", human(freed)));
    }
    if !node.opts.is_node {
        return;
    }
    let copies = node.ledger.lock().unwrap().network.genesis.storage_copies as usize;
    let others = other_storage(node);

    // Fetch the pieces this node is one of the keepers of.
    let mut everyone = others.clone();
    everyone.push(StorageNode { id: node.id, capacity: node.store.capacity, free: node.store.free() });
    let mut missing: Vec<(&String, &WantedPiece)> = wanted.iter().filter(|(piece, _)| !node.store.has(piece)).collect();
    missing.sort_by_key(|(piece, _)| *piece);
    let time = Instant::now();
    let (mut fetched, mut bytes) = (0, 0u64);
    for (piece, info) in missing {
        if fetched >= FETCHES_PER_PASS || node.stopping() {
            break;
        }
        everyone.last_mut().expect("we are in the list").free = node.store.free();
        if !placement(piece, info.size, &everyone, copies).contains(&node.id) {
            continue;
        }
        if node.retry_after.lock().unwrap().get(piece).is_some_and(|at| *at > time) {
            continue;
        }
        let sources = likely_holders(node, piece, info.size, Some(info.producer), copies);
        if fetch_piece(node, piece, info.size, &sources).await {
            fetched += 1;
            bytes += info.size;
        } else {
            let wait = node.opts.store_interval.saturating_mul(4).min(Duration::from_secs(600));
            node.retry_after.lock().unwrap().insert(piece.clone(), time + wait);
        }
    }
    if fetched > 0 {
        log(format!("now keeping {fetched} more piece(s) for the network ({})", human(bytes)));
    }
    node.retry_after.lock().unwrap().retain(|piece, _| wanted.contains_key(piece));

    // Short of room: let go of pieces that enough other nodes hold.
    let high_water = node.store.capacity / 10 * 9;
    if node.store.used() <= high_water || others.is_empty() {
        return;
    }
    let mut ask: HashMap<PubKey, Vec<String>> = HashMap::new();
    let mut keepers: HashMap<String, Vec<PubKey>> = HashMap::new();
    for (piece, size) in node.store.held() {
        let assigned = placement(&piece, size, &others, copies);
        for keeper in &assigned {
            ask.entry(*keeper).or_default().push(piece.clone());
        }
        keepers.insert(piece, assigned);
    }
    let mut confirmed: HashMap<String, usize> = HashMap::new();
    for (keeper, pieces) in ask {
        if let Ok((Reply::Have { have }, _)) =
            node.net.call(&keeper, &Request::Have { pieces: pieces.clone() }, None).await
        {
            for (piece, _) in pieces.into_iter().zip(have).filter(|(_, has)| *has) {
                *confirmed.entry(piece).or_default() += 1;
            }
        }
    }
    let low_water = node.store.capacity / 10 * 8;
    let (mut moved, mut bytes) = (0, 0u64);
    for (piece, assigned) in keepers {
        if node.store.used() <= low_water {
            break;
        }
        let enough = !assigned.is_empty() && confirmed.get(&piece).copied().unwrap_or(0) >= assigned.len().min(copies);
        if enough {
            let freed = node.store.remove_unpinned(&piece);
            bytes += freed;
            moved += usize::from(freed > 0);
        }
    }
    if moved > 0 {
        log(format!("storage is nearly full: let go of {moved} piece(s) ({}) that other nodes now keep", human(bytes)));
    }
}

pub async fn run_store(node: Arc<Node>) {
    while !node.stopping() {
        maintain_store(&node).await;
        tokio::time::sleep(node.opts.store_interval).await;
    }
}

pub fn human(bytes: u64) -> String {
    match bytes {
        0..=1023 => format!("{bytes} B"),
        1024..=1_048_575 => format!("{:.1} KiB", bytes as f64 / 1024.0),
        1_048_576..=1_073_741_823 => format!("{:.1} MiB", bytes as f64 / 1_048_576.0),
        _ => format!("{:.1} GiB", bytes as f64 / 1_073_741_824.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(sizes: &[u64]) -> Vec<StorageNode> {
        let gib = 1u64 << 30;
        sizes
            .iter()
            .enumerate()
            .map(|(i, s)| StorageNode { id: [i as u8 + 1; 32], capacity: s * gib, free: s * gib })
            .collect()
    }

    fn piece(n: u32) -> String {
        hex::encode(Sha256::digest(n.to_be_bytes()))
    }

    #[test]
    fn join_codes_round_trip_and_reject_noise() {
        let address = "endpointacfiry65oqe7dfp5klns2pf2lvzmuzyjx4ozieq36n2iqanub5xvyaibab7qaaabthxqe";
        let code = join_code(&"ab".repeat(32), address);
        assert_eq!(parse_join_code(&format!("  {code}\n")).unwrap(), ("ab".repeat(32), address.to_string()));
        for bad in ["", "sahnet_", "sahnet_abcd_xyz", &format!("sahnet_{}_nonsense", "ab".repeat(32)), address] {
            assert!(parse_join_code(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn pieces_go_to_distinct_nodes_in_proportion_to_what_they_offer() {
        let all = nodes(&[10, 10, 40, 100, 0]);
        let mut held = [0usize; 5];
        for n in 0..4000 {
            let keepers = placement(&piece(n), 1 << 20, &all, 2);
            assert_eq!(keepers.len(), 2);
            assert_ne!(keepers[0], keepers[1]);
            for keeper in keepers {
                held[keeper[0] as usize - 1] += 1;
            }
        }
        assert_eq!(held[4], 0, "a node offering nothing keeps nothing");
        assert!(held[3] > held[2] && held[2] > 2 * held[0], "{held:?}");
        assert!((held[0] as f64 / held[1] as f64 - 1.0).abs() < 0.25, "{held:?}");
    }

    #[test]
    fn placement_is_stable_and_skips_full_nodes() {
        let mut all = nodes(&[50, 50, 50, 50, 50]);
        let before: Vec<Vec<PubKey>> = (0..500).map(|n| placement(&piece(n), 1 << 20, &all, 2)).collect();
        // The order nodes are listed in does not matter.
        all.reverse();
        assert!((0..500).all(|n| placement(&piece(n), 1 << 20, &all, 2) == before[n as usize]));
        // A node that fills up loses its pieces to others; nothing else moves.
        all.iter_mut().find(|n| n.id == [3; 32]).unwrap().free = 0;
        let mut moved = 0;
        for n in 0..500u32 {
            let after = placement(&piece(n), 1 << 20, &all, 2);
            assert!(!after.contains(&[3; 32]));
            let kept: Vec<&PubKey> = before[n as usize].iter().filter(|id| **id != [3; 32]).collect();
            assert!(kept.iter().all(|id| after.contains(id)), "survivors keep their pieces");
            moved += usize::from(after != before[n as usize]);
        }
        assert!((100..300).contains(&moved), "{moved} of 500 placements changed");
        // With fewer nodes than copies wanted, everyone keeps everything.
        assert_eq!(placement(&piece(1), 1, &nodes(&[5]), 3).len(), 1);
    }
}
