//! The requester's side: short-lived operations run for the `starsathome`
//! command line tool.
//!
//! A requester's machine is a device of the network like any other, except
//! that it only runs while a command does. It keeps its own validated copy
//! of the ledger, so it trusts no node for what it is told, catches up with
//! a few nodes at the start of each operation and passes on what it signed
//! at the end. Every operation prints one JSON document.

use crate::catalog::Catalog;
use crate::crypto::{parse_hex32, Keypair, PubKey};
use crate::event::Body;
use crate::genesis::Network;
use crate::ledger::Ledger;
use crate::net::{Net, Relay, Reply, Request};
use crate::node::{log, log_to_stderr, now, Node, Options, AGENT};
use crate::spec::{BatchSpec, StartFile};
use crate::store::{ObjectRef, PieceStore};
use crate::sync;
use anyhow::{anyhow, bail, Context, Result};
use clap::{Args, Subcommand};
use serde_json::{json, Value};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// How long an operation waits for the first node to answer, and how much
/// longer for the others once one has.
const PATIENCE: Duration = Duration::from_secs(20);
const GRACE: Duration = Duration::from_millis(700);
const HANG_UP: Duration = Duration::from_millis(300);

#[derive(Args)]
pub struct ToolArgs {
    /// Where this machine keeps its account, device key and ledger copy.
    #[arg(long, env = "STARSATHOME_CONFIG_DIR")]
    dir: PathBuf,
    /// Relay servers used to reach nodes: default, disabled, or a URL.
    #[arg(long, env = "STARSATHOME_RELAY", default_value = "default")]
    relay: String,
    #[command(subcommand)]
    op: Op,
}

#[derive(Subcommand)]
enum Op {
    /// Create an account credential on this machine.
    AccountCreate,
    /// Use an existing credential on this machine.
    AccountImport {
        credential: String,
    },
    /// Print this machine's account credential.
    AccountExport,
    /// Show an account's devices, contribution and use.
    Account {
        id: Option<String>,
    },
    /// Join the network a join code names.
    Join {
        code: String,
    },
    /// Print the catalog of controls a batch may set.
    Catalog,
    /// Check the batch given on standard input.
    Check,
    /// Print the inlist of one model of the batch given on standard input.
    Render {
        idx: u32,
    },
    /// Sign and publish the batch given on standard input.
    Submit,
    /// Sign and publish the event body given on standard input.
    Publish,
    Status,
    Batches {
        #[arg(long)]
        all: bool,
    },
    Batch {
        id: String,
    },
    Tasks {
        id: String,
        #[arg(long)]
        state: Option<String>,
    },
    /// Download the agreed result archives of a batch.
    Fetch {
        id: String,
        #[arg(long)]
        out: PathBuf,
    },
    /// (testing) Sign the event on standard input without checking it and
    /// offer it to nodes, to see them refuse.
    #[command(hide = true)]
    OfferUnchecked {
        #[arg(long)]
        bad_signature: bool,
    },
    /// (testing) Offer nodes a file nobody asked them to keep.
    #[command(hide = true)]
    OfferPiece {
        file: PathBuf,
    },
}

fn read_stdin() -> Result<Value> {
    let mut text = String::new();
    std::io::stdin().read_to_string(&mut text)?;
    serde_json::from_str(&text).context("standard input is not JSON")
}

fn account_path(dir: &Path) -> PathBuf {
    dir.join("account.key")
}

fn load_account(dir: &Path) -> Result<Keypair> {
    let path = account_path(dir);
    if !path.exists() {
        bail!("this machine has no account yet; run `starsathome join CODE`, or `starsathome account create`");
    }
    Keypair::load(&path)
}

fn save_account(dir: &Path, account: &Keypair) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let path = account_path(dir);
    if path.exists() {
        let have = Keypair::load(&path)?;
        if have.public() == account.public() {
            return Ok(());
        }
        bail!(
            "this machine already uses account {}. A machine acts for one account; to switch, move {} away first",
            have.public_hex(),
            dir.display()
        );
    }
    account.save_new(&path)
}

fn load_network(dir: &Path) -> Result<Network> {
    let path = dir.join("genesis.json");
    if !path.exists() {
        bail!("this machine has not joined a network; run `starsathome join CODE` with a join code from someone in it");
    }
    Network::from_raw(std::fs::read_to_string(path)?)
}

/// The batch as the tool sends it: the wire form, except that a starting
/// file is still a path on this machine.
fn read_spec(store: &PieceStore) -> Result<BatchSpec> {
    let mut doc = read_stdin()?;
    let start = doc.get_mut("start").map(Value::take).filter(|v| !v.is_null());
    if let Some(map) = doc.as_object_mut() {
        map.remove("start");
    }
    let mut spec: BatchSpec = serde_json::from_value(doc).context("the batch is malformed")?;
    if let Some(start) = start {
        let kind = start["kind"].as_str().unwrap_or_default().to_string();
        let path = start["path"].as_str().ok_or_else(|| anyhow!("the starting file has no path"))?;
        spec.start = Some(StartFile { kind, object: store.add_file(Path::new(path))? });
    }
    Ok(spec)
}

fn forget_object(store: &PieceStore, object: &ObjectRef) {
    for piece in &object.pieces {
        store.remove(piece);
    }
}

struct Session {
    node: Arc<Node>,
    account: Keypair,
    reached: Vec<PubKey>,
    _lock: std::fs::File,
}

/// One operation at a time per directory: two would sign the same event number.
fn lock_dir(dir: &Path) -> Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    std::fs::create_dir_all(dir)?;
    let file = std::fs::File::create(dir.join(".lock"))?;
    // SAFETY: flock on a file descriptor we own.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } != 0 {
        bail!("cannot lock {}", dir.display());
    }
    Ok(file)
}

async fn open(dir: &Path, relay: &Relay, network: Network, extra_peers: &[String]) -> Result<Session> {
    let lock = lock_dir(dir)?;
    let account = load_account(dir)?;
    let key = Keypair::load_or_create(&dir.join("device.key"))?;
    let network_id = network.id.clone();
    let mesa = network.genesis.mesa_version.clone();
    let ledger = Ledger::open(&dir.join("ledger.jsonl"), network)?;
    let store = PieceStore::open(&dir.join("pieces"), u64::MAX, crate::store::DEFAULT_MIN_PIECE)?;
    let net = Net::bind(key.seed(), None, relay, false).await?;
    let opts = Options {
        sync_interval: Duration::from_secs(1),
        settle: Duration::ZERO,
        store_interval: Duration::from_secs(3600),
        is_node: false,
    };
    let node = Node::new(key, ledger, store, net, opts, dir.to_path_buf());
    sync::load_peers(&node);
    for address in extra_peers {
        node.add_bootstrap(address)?;
    }
    let known = node.bootstrap.lock().unwrap().len();
    let mut reached = sync::sync_all(&node, PATIENCE, GRACE).await;
    if reached.is_empty() && known > 0 {
        // A relay may need a moment before the first connection succeeds.
        node.net.wait_online(Duration::from_secs(10)).await;
        node.peers.lock().unwrap().clear();
        reached = sync::sync_all(&node, PATIENCE, GRACE).await;
    }
    if reached.is_empty() {
        node.net.close(HANG_UP).await;
        bail!("could not reach any of the {known} node(s) this machine knows; is the network up, and is this machine online?");
    }
    // Learn of the rest of the network through the first nodes, once.
    reached.extend(sync::sync_all(&node, PATIENCE, GRACE).await);
    reached.sort();
    reached.dedup();

    let said_hello = node.ledger.lock().unwrap().my_hello(&node.id).map(|d| d.account);
    match said_hello {
        Some(known) if known == account.public() => {}
        Some(known) => bail!(
            "this machine's device key already acts for account {}; a device cannot change account",
            hex::encode(known)
        ),
        None => {
            let name = std::env::var("STARSATHOME_NAME").unwrap_or_else(|_| "requester".into());
            node.publish(Body::Hello {
                account: account.public_hex(),
                cert: account.certify(&network_id, &node.id),
                role: "tool".into(),
                name,
                threads: 1,
                mesa,
                agent: AGENT.into(),
            })?;
        }
    }
    Ok(Session { node, account, reached, _lock: lock })
}

impl Session {
    /// Pass on what we signed, remember the nodes we met, and hang up.
    async fn close(self) {
        sync::sync_all(&self.node, PATIENCE, GRACE).await;
        sync::save_peers(&self.node);
        self.node.net.close(HANG_UP).await;
    }

    fn batch_id(&self, text: &str) -> Result<[u8; 32]> {
        self.node.ledger.lock().unwrap().find_batch(text).map(|b| b.id).map_err(|e| anyhow!(e))
    }

    fn tasks(&self, batch: &[u8; 32], state: Option<&str>) -> Vec<Value> {
        let ledger = self.node.ledger.lock().unwrap();
        let batch = &ledger.batches[batch];
        let mut all = Vec::new();
        loop {
            let page = ledger.task_views(batch, state, all.len(), 1000, now());
            let last = page.len() < 1000;
            all.extend(page);
            if last {
                return all;
            }
        }
    }
}

async fn join(dir: &Path, relay: &Relay, code: &str) -> Result<Value> {
    let (network_id, address) = sync::parse_join_code(code)?;
    let created_account = !account_path(dir).exists();
    if created_account {
        save_account(dir, &Keypair::generate()?)?;
    }
    let genesis_path = dir.join("genesis.json");
    let network = if genesis_path.exists() {
        let network = load_network(dir)?;
        if network.id != network_id {
            bail!(
                "this machine already belongs to network {:?} ({}). Set STARSATHOME_CONFIG_DIR to another directory to join a second one",
                network.genesis.name,
                &network.id[..16]
            );
        }
        network
    } else {
        let key = Keypair::load_or_create(&dir.join("device.key"))?;
        let net = Net::bind(key.seed(), None, relay, false).await?;
        let peer = net.learn(&address)?;
        net.wait_online(Duration::from_secs(10)).await;
        let fetched = sync::fetch_genesis(&net, &network_id, &[peer]).await;
        net.close(HANG_UP).await;
        let network = fetched?;
        std::fs::write(&genesis_path, &network.raw)?;
        network
    };
    let genesis = network.genesis.clone();
    let session = open(dir, relay, network, &[address]).await?;
    let out = json!({
        "network": network_id, "name": genesis.name, "mesa_version": genesis.mesa_version,
        "min_grid_size": genesis.min_grid_size, "account": session.account.public_hex(),
        "device": hex::encode(session.node.id), "created_account": created_account,
        "nodes_reached": session.reached.len(),
    });
    session.close().await;
    Ok(out)
}

async fn fetch(session: &Session, batch: [u8; 32], out: &Path) -> Result<Value> {
    let have: std::collections::HashMap<String, u64> = match read_stdin() {
        Ok(doc) => serde_json::from_value(doc["have"].clone()).unwrap_or_default(),
        Err(_) => Default::default(),
    };
    let archives = out.join(".archives");
    std::fs::create_dir_all(&archives)?;
    let mut tasks = session.tasks(&batch, None);
    let total: usize = tasks.iter().map(|t| t["archives"].as_array().map_or(0, Vec::len)).sum();
    let (mut done, mut missing, mut reported) = (0usize, 0usize, std::time::Instant::now());
    for task in &mut tasks {
        let idx = task["idx"].as_u64().unwrap_or(0);
        let skip = have.get(&idx.to_string()).copied().unwrap_or(0);
        let mut files = Vec::new();
        let listed = task["archives"].as_array().cloned().unwrap_or_default();
        for (seg, entry) in listed.iter().enumerate() {
            done += 1;
            if (seg as u64) < skip {
                continue;
            }
            let object: ObjectRef = serde_json::from_value(entry["object"].clone())?;
            let producer = entry["worker"].as_str().and_then(parse_hex32);
            let target = archives.join(format!("model_{idx:06}_seg{seg:04}.tar.gz"));
            if let Err(error) = sync::ensure_object(&session.node, &object, producer).await {
                log(format!("model {idx} segment {seg}: {error}"));
                missing += listed.len() - seg;
                break;
            }
            let (node, object, path) = (session.node.clone(), object.clone(), target.clone());
            tokio::task::spawn_blocking(move || {
                let joined = node.store.assemble(&object, &path);
                forget_object(&node.store, &object);
                joined
            })
            .await??;
            files.push(json!({"seg": seg, "path": target}));
            if reported.elapsed() > Duration::from_secs(5) {
                reported = std::time::Instant::now();
                log(format!("fetched {done} of {total} archives"));
            }
        }
        task["files"] = json!(files);
    }
    Ok(json!({"tasks": tasks, "missing": missing}))
}

async fn with_session(args: &ToolArgs, relay: &Relay) -> Result<Value> {
    let network = load_network(&args.dir)?;
    let session = open(&args.dir, relay, network, &[]).await?;
    let node = &session.node;
    let work = async {
        Ok::<Value, anyhow::Error>(match &args.op {
            Op::Status => {
                let mut status = node.ledger.lock().unwrap().status_view(now());
                let live = node.live_nodes();
                status["storage"] = json!({
                    "nodes": live.len(),
                    "capacity": live.iter().map(|(_, r)| r.capacity).sum::<u64>(),
                    "free": live.iter().map(|(_, r)| r.free).sum::<u64>(),
                });
                status["nodes_reached"] = json!(session.reached.len());
                status
            }
            Op::Batches { all } => {
                let owner = session.account.public();
                json!(node.ledger.lock().unwrap().batch_views((!all).then_some(&owner), now()))
            }
            Op::Batch { id } => {
                let ledger = node.ledger.lock().unwrap();
                let batch = ledger.find_batch(id).map_err(|e| anyhow!(e))?;
                ledger.batch_view(batch, now())
            }
            Op::Tasks { id, state } => json!(session.tasks(&session.batch_id(id)?, state.as_deref())),
            Op::Account { id } => {
                let who = match id {
                    Some(id) => parse_hex32(id).ok_or_else(|| anyhow!("an account id is 64 hex characters"))?,
                    None => session.account.public(),
                };
                node.ledger.lock().unwrap().account_view(&who, now())
            }
            Op::Submit => {
                let spec = read_spec(&node.store)?;
                let start = spec.start.clone();
                let published = node.publish(Body::Submit { spec: spec.clone() });
                let event = match published {
                    Ok(event) => event,
                    Err(error) => {
                        if let Some(start) = &start {
                            forget_object(&node.store, &start.object);
                        }
                        return Err(error);
                    }
                };
                let mut out = json!({"id": event.id_hex(), "n_tasks": spec.n_tasks()});
                if let Some(start) = &start {
                    // Nodes accept the file once they know the batch.
                    sync::sync_all(node, PATIENCE, GRACE).await;
                    let copies = sync::push_object(node, &start.object, &session.reached).await;
                    forget_object(&node.store, &start.object);
                    match copies {
                        Ok(copies) => out["start_copies"] = json!(copies),
                        Err(error) => {
                            let cancel = Body::Cancel { batch: event.id_hex() };
                            let _ = node.publish(cancel);
                            bail!("the batch was withdrawn because its starting file could not be stored: {error}");
                        }
                    }
                }
                out
            }
            Op::Publish => {
                let body: Body = serde_json::from_value(read_stdin()?).context("that is not an event")?;
                if !matches!(body, Body::Cancel { .. } | Body::ReleaseResults { .. }) {
                    bail!("only cancelling and releasing are published this way");
                }
                json!({"id": node.publish(body)?.id_hex()})
            }
            Op::Fetch { id, out } => fetch(&session, session.batch_id(id)?, out).await?,
            Op::OfferUnchecked { bad_signature } => {
                let body: Body = serde_json::from_value(read_stdin()?).context("that is not an event")?;
                let mut envelope = {
                    let ledger = node.ledger.lock().unwrap();
                    let (seq, last) = ledger.head_of(&node.id);
                    crate::event::Event::create(&node.key, &ledger.network.short, seq + 1, last.as_ref(), now(), &body)
                };
                if *bad_signature {
                    envelope.s = "00".repeat(64);
                }
                let request =
                    Request::Push { net: node.ledger.lock().unwrap().network.short.clone(), events: vec![envelope] };
                let mut replies = Vec::new();
                for peer in &session.reached {
                    replies.push(match node.net.call(peer, &request, None).await?.0 {
                        Reply::Push { accepted, refused } => json!({"accepted": accepted, "refused": refused}),
                        other => json!({"unexpected": format!("{other:?}")}),
                    });
                }
                json!({"replies": replies})
            }
            Op::OfferPiece { file } => {
                let object = node.store.add_file(file)?;
                let mut replies = Vec::new();
                for (piece, size) in object.parts() {
                    let request = Request::Put { piece: piece.to_string(), size };
                    for peer in &session.reached {
                        let reply = node.net.call(peer, &request, Some(&node.store.path(piece))).await?.0;
                        replies.push(format!("{reply:?}"));
                    }
                }
                forget_object(&node.store, &object);
                json!({"replies": replies})
            }
            _ => unreachable!("handled without a session"),
        })
    };
    let outcome = work.await;
    session.close().await;
    outcome
}

pub async fn main(args: ToolArgs) -> Result<()> {
    log_to_stderr();
    let relay = Relay::parse(&args.relay)?;
    let out = match &args.op {
        Op::AccountCreate => {
            let account = Keypair::generate()?;
            save_account(&args.dir, &account)?;
            json!({"id": account.public_hex()})
        }
        Op::AccountImport { credential } => {
            let account = Keypair::from_credential(credential)?;
            save_account(&args.dir, &account)?;
            json!({"id": account.public_hex()})
        }
        Op::AccountExport => {
            let account = load_account(&args.dir)?;
            json!({"id": account.public_hex(), "credential": account.credential()})
        }
        Op::Catalog => serde_json::from_str(&Catalog::embedded().raw)?,
        Op::Check | Op::Render { .. } => {
            let network = load_network(&args.dir)?;
            let store = PieceStore::open(&args.dir.join("pieces"), u64::MAX, crate::store::DEFAULT_MIN_PIECE)?;
            let spec = read_spec(&store)?;
            if let Some(start) = &spec.start {
                forget_object(&store, &start.object);
            }
            let n = spec.validate(Catalog::embedded(), &network.genesis).map_err(|e| anyhow!(e))?;
            match &args.op {
                Op::Render { idx } if *idx >= n => bail!("the batch has models 0 to {}", n - 1),
                Op::Render { idx } => json!({"inlist": spec.render_inlist(*idx, &spec.first_plan(*idx))}),
                _ => json!({"n_tasks": n}),
            }
        }
        Op::Join { code } => join(&args.dir, &relay, code).await?,
        _ => with_session(&args, &relay).await?,
    };
    println!("{}", serde_json::to_string(&out)?);
    Ok(())
}
