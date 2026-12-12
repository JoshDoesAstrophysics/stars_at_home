//! How nodes reach each other: QUIC connections between Ed25519 identities.
//!
//! A device's signing key is also its network identity, so a connection to a
//! peer is encrypted and proves who is at the other end. Nodes behind home
//! routers reach each other by hole punching, helped by a relay server that
//! both can reach; if that fails the (still encrypted) traffic goes through
//! the relay. Nothing needs a port to be opened.
//!
//! On top of a connection the protocol is one request and one reply per
//! stream: a length-prefixed JSON message, optionally followed by raw bytes.

use crate::crypto::PubKey;
use crate::event::Envelope;
use anyhow::{anyhow, bail, Context, Result};
use iroh::address_lookup::MemoryLookup;
use iroh::endpoint::{presets, Connection, QuicTransportConfig, RecvStream, SendStream, VarInt};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey};
use iroh_tickets::endpoint::EndpointTicket;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;

pub const ALPN: &[u8] = b"starsathome/1";
const MAX_FRAME: usize = 32 << 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// After a failed connection the peer is not tried again for this long.
const GIVE_UP_FOR: Duration = Duration::from_secs(15);
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Which relay servers help nodes find each other.
#[derive(Clone, Debug, PartialEq)]
pub enum Relay {
    /// The public relays and address lookup run by the iroh project.
    Public,
    /// None: peers must be reachable at the addresses in their join codes.
    Disabled,
    /// One relay server of your own.
    Custom(String),
}

impl Relay {
    pub fn parse(text: &str) -> Result<Relay> {
        match text.trim() {
            "" | "default" | "public" => Ok(Relay::Public),
            "disabled" | "none" | "off" => Ok(Relay::Disabled),
            url if url.starts_with("https://") || url.starts_with("http://") => Ok(Relay::Custom(url.to_string())),
            other => bail!("--relay must be default, disabled or the URL of a relay server (got {other:?})"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "q")]
pub enum Request {
    /// The rules of the network the peer belongs to.
    Genesis,
    /// "Here is how much I have of each author, and the nodes I know; send
    /// me what I lack."
    Sync {
        net: String,
        heads: HashMap<String, u64>,
        records: Vec<Envelope>,
    },
    Push {
        net: String,
        events: Vec<Envelope>,
    },
    /// Which of these pieces do you hold?
    Have {
        pieces: Vec<String>,
    },
    Get {
        piece: String,
    },
    /// The request is followed by the piece itself.
    Put {
        piece: String,
        size: u64,
    },
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "r")]
pub enum Reply {
    Genesis {
        raw: String,
    },
    Sync {
        events: Vec<Envelope>,
        heads: BTreeMap<String, u64>,
        records: Vec<Envelope>,
    },
    Push {
        accepted: u32,
        refused: Vec<String>,
    },
    Have {
        have: Vec<bool>,
    },
    /// The reply is followed by this many bytes.
    Data {
        size: u64,
    },
    Done,
    No {
        reason: String,
    },
}

pub async fn read_frame<T: serde::de::DeserializeOwned>(recv: &mut RecvStream) -> Result<T> {
    let mut len = [0u8; 4];
    recv.read_exact(&mut len).await.context("reading a message")?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        bail!("message of {len} bytes is too large");
    }
    let mut body = vec![0u8; len];
    recv.read_exact(&mut body).await.context("reading a message")?;
    serde_json::from_slice(&body).context("message is not understood")
}

pub async fn write_frame<T: Serialize>(send: &mut SendStream, message: &T) -> Result<()> {
    let body = serde_json::to_vec(message)?;
    if body.len() > MAX_FRAME {
        bail!("message of {} bytes is too large to send", body.len());
    }
    send.write_all(&(body.len() as u32).to_be_bytes()).await?;
    send.write_all(&body).await?;
    Ok(())
}

/// Copy exactly `size` bytes from a stream into a new file.
pub async fn receive_file(recv: &mut RecvStream, size: u64, dest: &Path) -> Result<()> {
    let mut file = tokio::fs::File::create(dest).await?;
    let copied = tokio::io::copy(&mut recv.take(size), &mut file).await?;
    file.sync_all().await?;
    if copied != size {
        let _ = tokio::fs::remove_file(dest).await;
        bail!("the transfer stopped after {copied} of {size} bytes");
    }
    Ok(())
}

pub async fn send_file(send: &mut SendStream, source: &Path) -> Result<()> {
    let mut file = tokio::fs::File::open(source).await?;
    tokio::io::copy(&mut file, send).await?;
    Ok(())
}

pub fn endpoint_id(key: &PubKey) -> Result<EndpointId> {
    EndpointId::from_bytes(key).map_err(|_| anyhow!("{} is not a usable public key", hex::encode(key)))
}

/// A peer's address as passed around in join codes and node records.
pub fn parse_address(text: &str) -> Result<(PubKey, EndpointAddr)> {
    let ticket: EndpointTicket = text.trim().parse().map_err(|_| anyhow!("{text:?} is not a node address"))?;
    let addr: EndpointAddr = ticket.into();
    Ok((*addr.id.as_bytes(), addr))
}

pub struct Net {
    pub endpoint: Endpoint,
    memory: MemoryLookup,
    connections: Mutex<HashMap<PubKey, Connection>>,
    /// Peers that did not answer lately, and when to try them again.
    unreachable: Mutex<HashMap<PubKey, Instant>>,
    pub relay: Relay,
}

impl Net {
    /// Open this device's endpoint. `bind` fixes the UDP address; without it
    /// the system chooses a port. Only nodes `accept` connections.
    pub async fn bind(seed: [u8; 32], bind: Option<SocketAddr>, relay: &Relay, accept: bool) -> Result<Net> {
        let transport = QuicTransportConfig::builder()
            .max_idle_timeout(Some(Duration::from_secs(60).try_into()?))
            .keep_alive_interval(Duration::from_secs(15))
            .max_concurrent_bidi_streams(VarInt::from_u32(256))
            .build();
        let mut builder = match relay {
            Relay::Public => Endpoint::builder(presets::N0),
            Relay::Disabled => Endpoint::builder(presets::Minimal),
            Relay::Custom(url) => {
                let url: RelayUrl = url.parse().map_err(|_| anyhow!("{url:?} is not a relay URL"))?;
                Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([url]))
            }
        };
        builder = builder.secret_key(SecretKey::from_bytes(&seed)).transport_config(transport);
        if accept {
            builder = builder.alpns(vec![ALPN.to_vec()]);
        }
        if let Some(addr) = bind {
            builder = builder.clear_ip_transports().bind_addr(addr).map_err(|e| anyhow!("cannot use {addr}: {e}"))?;
        }
        let endpoint = builder.bind().await.map_err(|e| anyhow!("cannot open the network endpoint: {e}"))?;
        let memory = MemoryLookup::new();
        endpoint.address_lookup().map_err(|e| anyhow!("{e}"))?.add(memory.clone());
        Ok(Net {
            endpoint,
            memory,
            connections: Mutex::new(HashMap::new()),
            unreachable: Mutex::new(HashMap::new()),
            relay: relay.clone(),
        })
    }

    pub fn id(&self) -> PubKey {
        *self.endpoint.id().as_bytes()
    }

    /// Wait until a relay knows us (so that peers behind routers can reach
    /// us), but not for ever: without internet access there is none.
    pub async fn wait_online(&self, limit: Duration) -> bool {
        self.relay == Relay::Disabled || tokio::time::timeout(limit, self.endpoint.online()).await.is_ok()
    }

    /// Our own address, for join codes and node records.
    pub fn address(&self) -> String {
        EndpointTicket::new(self.endpoint.addr()).to_string()
    }

    /// The UDP sockets we are bound to.
    pub fn sockets(&self) -> Vec<SocketAddr> {
        self.endpoint.bound_sockets()
    }

    /// Remember where a peer can be reached.
    pub fn learn(&self, address: &str) -> Result<PubKey> {
        let (id, addr) = parse_address(address)?;
        if id != self.id() {
            self.memory.add_endpoint_info(addr);
        }
        Ok(id)
    }

    async fn connection(&self, peer: &PubKey) -> Result<Connection> {
        let cached = self.connections.lock().unwrap().get(peer).cloned();
        if let Some(connection) = cached {
            if connection.close_reason().is_none() {
                return Ok(connection);
            }
        }
        if self.unreachable.lock().unwrap().get(peer).is_some_and(|until| *until > Instant::now()) {
            bail!("cannot connect: it did not answer a moment ago");
        }
        let target = EndpointAddr::new(endpoint_id(peer)?);
        let connecting = self.endpoint.connect(target, ALPN);
        let failure = match tokio::time::timeout(CONNECT_TIMEOUT, connecting).await {
            Ok(Ok(connection)) => {
                self.unreachable.lock().unwrap().remove(peer);
                self.connections.lock().unwrap().insert(*peer, connection.clone());
                return Ok(connection);
            }
            Ok(Err(error)) => format!("{error}"),
            Err(_) => format!("no answer within {}s", CONNECT_TIMEOUT.as_secs()),
        };
        self.unreachable.lock().unwrap().insert(*peer, Instant::now() + GIVE_UP_FOR);
        bail!("cannot connect: {failure}")
    }

    /// Did this peer fail to answer a moment ago?
    pub fn is_unreachable(&self, peer: &PubKey) -> bool {
        self.unreachable.lock().unwrap().get(peer).is_some_and(|until| *until > Instant::now())
    }

    /// Note that a peer did not answer when we last ran.
    pub fn mark_unreachable(&self, peer: &PubKey) {
        self.unreachable.lock().unwrap().insert(*peer, Instant::now() + GIVE_UP_FOR);
    }

    pub fn forget(&self, peer: &PubKey) {
        self.connections.lock().unwrap().remove(peer);
    }

    /// Send a request, optionally followed by a file, and read the reply.
    /// The stream is returned so that a `Reply::Data` can be read from it.
    pub async fn call(&self, peer: &PubKey, request: &Request, body: Option<&Path>) -> Result<(Reply, RecvStream)> {
        let exchange = async {
            let connection = self.connection(peer).await?;
            let (mut send, mut recv) = connection.open_bi().await.map_err(|e| anyhow!("connection lost: {e}"))?;
            write_frame(&mut send, request).await?;
            if let Some(path) = body {
                send_file(&mut send, path).await?;
            }
            send.finish().map_err(|e| anyhow!("connection lost: {e}"))?;
            let reply: Reply = read_frame(&mut recv).await?;
            Ok::<_, anyhow::Error>((reply, recv))
        };
        let outcome = match tokio::time::timeout(REQUEST_TIMEOUT, exchange).await {
            Ok(outcome) => outcome,
            Err(_) => Err(anyhow!("no reply within {}s", REQUEST_TIMEOUT.as_secs())),
        };
        if outcome.is_err() {
            self.forget(peer);
        }
        outcome
    }

    /// Say goodbye to every peer and release the sockets. Winding down
    /// relay connections can take seconds; peers see the goodbye at once, so
    /// a short-lived program need not wait for the rest.
    pub async fn close(&self, patience: Duration) {
        let connections: Vec<Connection> = self.connections.lock().unwrap().drain().map(|(_, c)| c).collect();
        for connection in connections {
            connection.close(0u32.into(), b"bye");
        }
        let _ = tokio::time::timeout(patience, self.endpoint.close()).await;
    }
}
