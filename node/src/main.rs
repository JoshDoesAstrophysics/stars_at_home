//! `starsathome-node`: one binary that is a full participant in a Stars@Home
//! network. It keeps and validates the shared ledger, passes it on to other
//! nodes, stores results for the network and, unless told otherwise, runs
//! models. The requester's command line tool uses the same binary, through
//! its `tool` subcommand, to talk to the network.

mod catalog;
mod crypto;
mod event;
mod genesis;
mod ledger;
mod net;
mod node;
mod runner;
mod sandbox;
mod spec;
mod store;
mod sync;
mod tool;
mod worker;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use crypto::Keypair;
use event::Body;
use node::{log, Node, Options, AGENT};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The UDP port a node uses unless told otherwise or it is taken.
const DEFAULT_PORT: u16 = 7878;

#[derive(Parser)]
#[command(name = "starsathome-node", version, about = "A node of a Stars@Home volunteer computing network")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Take part in a network: keep the ledger, store results and run MESA models.
    Run(Box<RunArgs>),
    /// Found a new network: write its rules into this node's data directory.
    Found(FoundArgs),
    /// Print a new account credential. Give it to nodes (STARSATHOME_ACCOUNT)
    /// and to the requester tool to make them all one account.
    NewAccount,
    /// Print the account credential this node works for.
    ShowAccount {
        #[arg(long, env = "STARSATHOME_DATA_DIR", default_value = "./starsathome-data")]
        data_dir: PathBuf,
    },
    /// Print the code others use to join this node's network.
    JoinCode {
        #[arg(long, env = "STARSATHOME_DATA_DIR", default_value = "./starsathome-data")]
        data_dir: PathBuf,
    },
    /// Print the control catalog generated from a MESA source tree.
    MakeCatalog {
        #[arg(long, env = "MESA_DIR")]
        mesa_dir: PathBuf,
        #[arg(long, default_value = "26.04.1")]
        version: String,
    },
    /// Run the reference model and print its output digest.
    Selftest(MesaArgs),
    /// One operation for the requester's command line tool; prints JSON.
    Tool(tool::ToolArgs),
    /// Confine and start a program (used internally to launch MESA).
    #[command(hide = true)]
    SandboxExec(sandbox::SandboxArgs),
}

#[derive(Args, Clone)]
struct MesaArgs {
    /// MESA installation: must contain data/ (the runtime tree's mesa/ directory).
    #[arg(long, env = "MESA_DIR")]
    mesa_dir: Option<PathBuf>,
    /// The prebuilt star executable [default: MESA_DIR/../bin/star].
    #[arg(long, env = "STARSATHOME_STAR_EXE")]
    star_exe: Option<PathBuf>,
    /// Where MESA keeps its caches [default: DATA_DIR/caches].
    #[arg(long, env = "MESA_CACHES_DIR")]
    caches_dir: Option<PathBuf>,
    /// CPU threads per model [default: up to 4].
    #[arg(long, env = "STARSATHOME_THREADS")]
    threads: Option<u32>,
    /// Confinement of MESA: auto (use what the kernel offers), require, or off.
    #[arg(long, env = "STARSATHOME_SANDBOX", default_value = "auto")]
    sandbox: String,
    /// Stop a model whose output grows beyond this many MiB.
    #[arg(long, env = "STARSATHOME_MAX_RUN_MB", default_value_t = 4096)]
    max_run_mb: u64,
    /// Directory for the node's keys, ledger, stored data and scratch files.
    #[arg(long, env = "STARSATHOME_DATA_DIR", default_value = "./starsathome-data")]
    data_dir: PathBuf,
}

#[derive(Args)]
struct RunArgs {
    #[command(flatten)]
    mesa: MesaArgs,
    /// Join code from a node already in the network (repeatable, or comma
    /// separated). Needed the first time only.
    #[arg(long = "join", env = "STARSATHOME_JOIN", value_delimiter = ',')]
    join: Vec<String>,
    /// A file to read join codes from, waiting for it to appear: for
    /// several nodes started together, where one writes the code the others
    /// need (see --share-join-code).
    #[arg(long, env = "STARSATHOME_JOIN_FILE")]
    join_file: Option<PathBuf>,
    /// Also write this node's join code to this file.
    #[arg(long, env = "STARSATHOME_SHARE_JOIN_CODE")]
    share_join_code: Option<PathBuf>,
    /// Account credential (sah_...) this node works for. Without one the
    /// node makes its own and keeps it in its data directory.
    #[arg(long, env = "STARSATHOME_ACCOUNT", hide_env_values = true)]
    account: Option<String>,
    /// UDP address to use [default: port 7878 on every interface, or any
    /// free port if that one is taken].
    #[arg(long, env = "STARSATHOME_BIND")]
    bind: Option<String>,
    /// Relay servers that help nodes behind routers find each other:
    /// default (public ones), disabled, or the URL of your own.
    #[arg(long, env = "STARSATHOME_RELAY", default_value = "default")]
    relay: String,
    /// Disk space offered to the network for keeping results, in GB.
    #[arg(long, env = "STARSATHOME_STORAGE_GB", default_value_t = 50.0)]
    storage_gb: f64,
    /// Name shown on the contributor list.
    #[arg(long, env = "STARSATHOME_NAME", default_value = "anonymous")]
    name: String,
    /// Models to run at once.
    #[arg(long, env = "STARSATHOME_SLOTS", default_value_t = 1)]
    slots: usize,
    /// Keep the ledger and store results but do not run models.
    #[arg(long, env = "STARSATHOME_NO_WORK")]
    no_work: bool,
    /// Exit after this many seconds without work (default: wait forever).
    #[arg(long, env = "STARSATHOME_EXIT_WHEN_IDLE")]
    exit_when_idle: Option<f64>,
    /// Exit after this many models.
    #[arg(long, env = "STARSATHOME_MAX_TASKS")]
    max_tasks: Option<u64>,
    /// Only take models that fit in this much time, then exit.
    #[arg(long, env = "STARSATHOME_MAX_RUNTIME_MINUTES")]
    max_runtime_minutes: Option<f64>,
    /// Seconds between contacts with each peer.
    #[arg(long, env = "STARSATHOME_SYNC_SECONDS", default_value_t = 5.0)]
    sync_seconds: f64,
    /// Seconds a fresh claim waits for a competing claim before MESA starts.
    #[arg(long, env = "STARSATHOME_SETTLE_SECONDS")]
    settle_seconds: Option<f64>,
    /// Seconds between checks of what this node should be storing.
    #[arg(long, env = "STARSATHOME_STORE_SECONDS", default_value_t = 30.0)]
    store_seconds: f64,
    /// With --storage-gb 0: seconds to wait, before exiting, for other
    /// nodes to take over what this node computed.
    #[arg(long, env = "STARSATHOME_DRAIN_SECONDS", default_value_t = 300.0)]
    drain_seconds: f64,
    /// Smallest piece results are cut into, in KiB (testing only).
    #[arg(long, env = "STARSATHOME_MIN_PIECE_KB", default_value_t = 1024, hide = true)]
    min_piece_kb: u64,
    /// Skip the reference model at start-up (testing only).
    #[arg(long, env = "STARSATHOME_SKIP_SELFTEST")]
    skip_selftest: bool,
}

#[derive(Args)]
struct FoundArgs {
    /// Name of the network.
    #[arg(long, env = "STARSATHOME_NETWORK_NAME")]
    name: String,
    /// The data directory of the node that will be the network's first.
    #[arg(long, env = "STARSATHOME_DATA_DIR", default_value = "./starsathome-data")]
    data_dir: PathBuf,
    #[arg(long, default_value = "26.04.1")]
    mesa_version: String,
    /// Smallest batch requesters may submit.
    #[arg(long, default_value_t = 50)]
    min_grid_size: u32,
    /// Seconds a claim holds a model without renewal.
    #[arg(long, default_value_t = 600)]
    lease_seconds: u32,
    /// How many nodes, besides the one that computed it, keep each result.
    #[arg(long, default_value_t = 2)]
    storage_copies: u32,
    /// Days results are kept if their requester never collects them.
    #[arg(long, default_value_t = 14)]
    retention_days: u32,
    /// Output digest the self-test must reproduce (see `starsathome-node selftest`).
    #[arg(long)]
    selftest_out: Option<String>,
}

fn runner_config(mesa: &MesaArgs) -> Result<runner::RunnerConfig> {
    let Some(mesa_dir) = &mesa.mesa_dir else {
        bail!("MESA_DIR is not set (or pass --mesa-dir); use --no-work to run a node without MESA");
    };
    let mesa_dir = mesa_dir.canonicalize().with_context(|| format!("MESA_DIR {}", mesa_dir.display()))?;
    let star_exe = mesa.star_exe.clone().unwrap_or_else(|| mesa_dir.join("../bin/star"));
    let star_exe = star_exe.canonicalize().with_context(|| format!("star executable {}", star_exe.display()))?;
    if !matches!(mesa.sandbox.as_str(), "off" | "auto" | "require") {
        bail!("--sandbox must be off, auto or require");
    }
    std::fs::create_dir_all(&mesa.data_dir)?;
    let data_dir = mesa.data_dir.canonicalize()?;
    let version = genesis::normalize_version(&mesa_version(&mesa_dir)?);
    let caches = mesa.caches_dir.clone().unwrap_or_else(|| data_dir.join("caches"));
    std::fs::create_dir_all(&caches)?;
    let threads =
        mesa.threads.unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get() as u32).min(4));
    if threads == 0 || threads > 1024 {
        bail!("--threads must be between 1 and 1024");
    }
    Ok(runner::RunnerConfig {
        mesa_dir,
        star_exe,
        // MESA's caches are only valid for the release that wrote them.
        caches_dir: caches.canonicalize()?.join(format!("mesa-{version}")),
        runs_dir: data_dir.join("runs"),
        threads,
        sandbox: mesa.sandbox.clone(),
        max_run_bytes: mesa.max_run_mb << 20,
    })
}

fn mesa_version(mesa_dir: &Path) -> Result<String> {
    let path = mesa_dir.join("data/version_number");
    Ok(std::fs::read_to_string(&path)
        .with_context(|| format!("reading {} (is MESA_DIR right?)", path.display()))?
        .trim()
        .to_string())
}

fn found(args: FoundArgs) -> Result<()> {
    std::fs::create_dir_all(&args.data_dir)?;
    let path = args.data_dir.join("genesis.json");
    if path.exists() {
        bail!("{} already exists: this data directory already belongs to a network", path.display());
    }
    let mut doc = serde_json::json!({
        "name": args.name, "created": node::now(), "nonce": format!("{:032x}", rand::random::<u128>()),
        "mesa_version": args.mesa_version, "min_grid_size": args.min_grid_size, "lease_s": args.lease_seconds,
        "storage_copies": args.storage_copies, "result_retention_days": args.retention_days,
    });
    if let Some(out) = &args.selftest_out {
        doc["selftest_out"] = serde_json::json!(out);
    }
    let raw = serde_json::to_string_pretty(&doc)? + "\n";
    let network = genesis::Network::from_raw(raw.clone())?;
    std::fs::write(&path, raw)?;
    println!("Founded network {:?}: {}", network.genesis.name, network.id);
    println!(
        "Its rules are in {}. Start the node with `run`; it prints the join code to give to others.",
        path.display()
    );
    Ok(())
}

async fn selftest(mesa: MesaArgs) -> Result<()> {
    let cfg = runner_config(&mesa)?;
    let test = runner::selftest(&cfg).await?;
    eprintln!("self-test passed in {:.0}s; sandbox: {}", test.wall_s, test.sandbox);
    println!("{}", test.out);
    Ok(())
}

/// The account a node works for: the one it is given, else the one it was
/// given or made before, else a new one.
fn node_account(data_dir: &Path, given: Option<&str>) -> Result<Keypair> {
    let path = data_dir.join("account.key");
    let saved = if path.exists() { Some(Keypair::load(&path)?) } else { None };
    match (given, saved) {
        (Some(credential), saved) => {
            let account = Keypair::from_credential(credential)?;
            if saved.is_none_or(|s| s.public() != account.public()) {
                let _ = std::fs::remove_file(&path);
                account.save_new(&path)?;
            }
            Ok(account)
        }
        (None, Some(saved)) => Ok(saved),
        (None, None) => {
            let account = Keypair::generate()?;
            account.save_new(&path)?;
            log("made a new account for this node; `starsathome-node show-account` prints its credential");
            Ok(account)
        }
    }
}

async fn open_endpoint(args: &RunArgs, key: &Keypair, relay: &net::Relay) -> Result<net::Net> {
    if let Some(text) = &args.bind {
        let addr: SocketAddr =
            text.parse().with_context(|| format!("--bind {text:?} is not an address like 0.0.0.0:7878"))?;
        return net::Net::bind(key.seed(), Some(addr), relay, true).await;
    }
    // Hole punching works from any port; a fixed one only matters to people
    // who forward it, so fall back quietly when another node here has it.
    let preferred = SocketAddr::from(([0, 0, 0, 0], DEFAULT_PORT));
    match net::Net::bind(key.seed(), Some(preferred), relay, true).await {
        Ok(net) => Ok(net),
        Err(_) => net::Net::bind(key.seed(), None, relay, true).await,
    }
}

async fn run(mut args: RunArgs) -> Result<i32> {
    // Compose files and service managers pass unset options as empty strings.
    for option in [&mut args.account, &mut args.bind] {
        if option.as_deref().is_some_and(|value| value.trim().is_empty()) {
            *option = None;
        }
    }
    for option in [&mut args.join_file, &mut args.share_join_code] {
        if option.as_deref().is_some_and(|path| path.as_os_str().is_empty()) {
            *option = None;
        }
    }
    args.join.retain(|code| !code.trim().is_empty());
    std::fs::create_dir_all(&args.mesa.data_dir)?;
    let data_dir = args.mesa.data_dir.canonicalize()?;
    if let Some(file) = &args.join_file {
        // Only a node that has no network yet needs to wait for the code.
        let must_have = !data_dir.join("genesis.json").exists() && args.join.is_empty();
        let mut told = false;
        while must_have && !file.exists() {
            if !told {
                log(format!("waiting for a join code to appear in {}", file.display()));
                told = true;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let text = std::fs::read_to_string(file).unwrap_or_default();
        args.join.extend(text.split_whitespace().map(String::from));
    }
    let key = Keypair::load_or_create(&data_dir.join("device.key"))?;
    let account = node_account(&data_dir, args.account.as_deref())?;
    let relay = net::Relay::parse(&args.relay)?;
    if !(0.0..=1e9).contains(&args.storage_gb) {
        bail!("--storage-gb must not be negative");
    }
    let runner_cfg = if args.no_work { None } else { Some(Arc::new(runner_config(&args.mesa)?)) };
    let net = open_endpoint(&args, &key, &relay).await?;

    // Which network? The one this data directory already belongs to, else
    // the one the join code names.
    let mut codes = Vec::new();
    for code in &args.join {
        codes.push(sync::parse_join_code(code)?);
    }
    let genesis_path = data_dir.join("genesis.json");
    let network = if genesis_path.exists() {
        genesis::Network::from_raw(std::fs::read_to_string(&genesis_path)?)?
    } else {
        let Some((network_id, _)) = codes.first().cloned() else {
            bail!("this node belongs to no network yet: give it a join code (--join or STARSATHOME_JOIN), or found a network first with `starsathome-node found`");
        };
        let mut peers = Vec::new();
        for (_, address) in &codes {
            peers.push(net.learn(address)?);
        }
        if !net.wait_online(Duration::from_secs(20)).await {
            log("no relay server answered; trying the addresses in the join code directly");
        }
        let network = loop {
            match sync::fetch_genesis(&net, &network_id, &peers).await {
                Ok(network) => break network,
                Err(error) => log(format!("cannot join yet ({error}); retrying in 10s")),
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        };
        std::fs::write(&genesis_path, &network.raw)?;
        network
    };
    if let Some((other, _)) = codes.iter().find(|(id, _)| *id != network.id) {
        bail!("this node belongs to network {}, but a join code names network {other}; use a fresh data directory to join another network", network.id);
    }
    if let Some(cfg) = &runner_cfg {
        let have = mesa_version(&cfg.mesa_dir)?;
        if genesis::normalize_version(&have) != genesis::normalize_version(&network.genesis.mesa_version) {
            bail!("this network runs MESA {} but MESA_DIR holds {have}", network.genesis.mesa_version);
        }
    }
    let lease = network.genesis.lease_s;
    let selftest_out = network.genesis.selftest_out.clone();
    let (network_id, mesa) = (network.id.clone(), network.genesis.mesa_version.clone());
    log(format!(
        "{AGENT}: node {} of account {} on network {:?} ({})",
        &key.public_hex()[..12],
        &account.public_hex()[..12],
        network.genesis.name,
        &network.id[..16]
    ));

    let ledger = ledger::Ledger::open(&data_dir.join("ledger.jsonl"), network)?;
    let capacity = (args.storage_gb * (1u64 << 30) as f64) as u64;
    let store = store::PieceStore::open(&data_dir.join("pieces"), capacity, args.min_piece_kb.max(4) << 10)?;
    let sync_interval = Duration::from_secs_f64(args.sync_seconds.max(0.05));
    let opts = Options {
        sync_interval,
        settle: Duration::from_secs_f64(args.settle_seconds.unwrap_or(2.0 * args.sync_seconds).max(0.0)),
        store_interval: Duration::from_secs_f64(args.store_seconds.max(0.05)),
        is_node: true,
    };
    let node = Node::new(key, ledger, store, net, opts, data_dir.clone());
    sync::load_peers(&node);
    for (_, address) in &codes {
        node.add_bootstrap(address)?;
    }
    let sockets: Vec<String> = node.net.sockets().iter().map(|s| s.to_string()).collect();
    log(format!(
        "listening on UDP {}; relays: {}; offering {} of storage ({} in use)",
        sockets.join(", "),
        args.relay,
        sync::human(capacity),
        sync::human(node.store.used())
    ));
    let server = tokio::spawn(sync::serve(node.clone()));
    let online = node.net.wait_online(Duration::from_secs(20)).await;
    if !online {
        log("no relay server answered: nodes on other networks cannot reach this one until one does");
    }

    // Catch up before publishing anything: if this node lost recent events
    // of its own in a crash, its peers still have them.
    let known = node.bootstrap.lock().unwrap().len();
    let reached = sync::sync_all(&node, Duration::from_secs(10), Duration::from_secs(2)).await.len();
    // Take each lock in its own statement: a guard created inside a larger
    // expression lives until that expression ends.
    let events = node.ledger.lock().unwrap().len();
    log(format!("ledger has {events} events; {reached} of {known} known nodes reachable"));

    let threads = runner_cfg.as_ref().map_or(1, |c| c.threads);
    let said = node.ledger.lock().unwrap().my_hello(&node.id).map(|d| (d.account, d.name.clone(), d.threads));
    match said {
        Some((known, _, _)) if known != account.public() => bail!(
            "this data directory's node already works for account {}; a node cannot change account. Use a fresh data directory (or volume) for the new account",
            hex::encode(known)
        ),
        Some((_, name, said_threads)) if name == args.name && said_threads == threads => {}
        _ => {
            node.publish(Body::Hello {
                account: account.public_hex(),
                cert: account.certify(&network_id, &node.id),
                role: "node".into(),
                name: args.name.clone(),
                threads,
                mesa,
                agent: AGENT.into(),
            })?;
        }
    }

    // Keep the join code on disk current: our address changes when the
    // machine moves or a relay changes.
    let code_node = node.clone();
    let code_id = network_id.clone();
    let shared = args.share_join_code.clone();
    tokio::spawn(async move {
        let path = code_node.data_dir.join("join-code");
        let mut last = String::new();
        while !code_node.stopping() {
            let code = sync::join_code(&code_id, &code_node.net.address());
            if code != last {
                if last.is_empty() {
                    log(format!("others can join this network with the join code:\n  {code}"));
                }
                let _ = std::fs::write(&path, format!("{code}\n"));
                if let Some(shared) = &shared {
                    let _ = std::fs::write(shared, format!("{code}\n"));
                }
                last = code;
            }
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    });

    let syncer = tokio::spawn(sync::run(node.clone()));
    let keeper = tokio::spawn(sync::run_store(node.clone()));
    let signal_node = node.clone();
    tokio::spawn(async move {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        log("stopping: handing unfinished models back");
        signal_node.stop();
    });

    let mut exit_code = 0;
    match runner_cfg {
        None => {
            log("not running models (--no-work); keeping the ledger and storing results");
            while !node.stopping() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        Some(cfg) => {
            let mut ready = true;
            if !args.skip_selftest {
                log("running the reference model (the first run also builds MESA's caches; this can take minutes)");
                match runner::selftest(&cfg).await {
                    Ok(test) => {
                        log(format!("reference model ok in {:.0}s; sandbox: {}", test.wall_s, test.sandbox));
                        if selftest_out.as_ref().is_some_and(|want| *want != test.out) {
                            log("this MESA build does not reproduce the network's reference output; not taking work");
                            ready = false;
                        }
                    }
                    Err(error) => {
                        log(format!("{error:#}"));
                        ready = false;
                    }
                }
            }
            if !ready {
                exit_code = 2;
            } else {
                let work = Arc::new(worker::WorkOptions {
                    slots: args.slots.max(1),
                    exit_when_idle: args.exit_when_idle.map(Duration::from_secs_f64),
                    max_tasks: args.max_tasks,
                    max_runtime: args.max_runtime_minutes.map(|m| Duration::from_secs_f64(m * 60.0)),
                    name: args.name.clone(),
                });
                let state = Arc::new(worker::WorkState {
                    started: Instant::now(),
                    taken: AtomicU64::new(0),
                    finished: AtomicU64::new(0),
                });
                log(format!(
                    "ready: {} slot(s) of {} thread(s); claims renew every {}s",
                    work.slots,
                    cfg.threads,
                    lease / 3
                ));
                let slots: Vec<_> = (0..work.slots)
                    .map(|i| tokio::spawn(worker::slot(node.clone(), cfg.clone(), work.clone(), state.clone(), i)))
                    .collect();
                for slot in slots {
                    if let Err(error) = slot.await? {
                        log(format!("{error:#}"));
                        exit_code = 2;
                        node.stop();
                    }
                }
                log(format!("finished {} run(s)", state.finished.load(std::sync::atomic::Ordering::SeqCst)));
            }
        }
    }
    // A node that offers no storage is about to take what it computed with
    // it. Give the others time to fetch it first (not when told to stop:
    // then there is no time, and the data stays on this disk).
    if !node.stopping() && capacity == 0 && node.store.used() > 0 {
        log(format!("waiting for other nodes to take over {} of results", sync::human(node.store.used())));
        let deadline = Instant::now() + Duration::from_secs_f64(args.drain_seconds);
        while !node.stopping() && node.store.used() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        if node.store.used() > 0 {
            log(format!(
                "{} of results were not taken over; they stay in {}",
                sync::human(node.store.used()),
                data_dir.display()
            ));
        }
    }
    // Tell the peers what we did last (results, or models handed back).
    node.stop();
    let _ = syncer.await;
    sync::sync_all(&node, Duration::from_secs(5), Duration::from_secs(1)).await;
    keeper.abort();
    server.abort();
    node.net.close(Duration::from_secs(3)).await;
    Ok(exit_code)
}

fn read_secret_file(data_dir: &Path, name: &str, hint: &str) -> Result<String> {
    let path = data_dir.join(name);
    std::fs::read_to_string(&path).with_context(|| format!("reading {} ({hint})", path.display()))
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let runtime = || tokio::runtime::Builder::new_multi_thread().enable_all().build();
    match cli.command {
        Command::SandboxExec(args) => sandbox::exec(args),
        Command::Found(args) => found(args),
        Command::NewAccount => {
            println!("{}", Keypair::generate()?.credential());
            Ok(())
        }
        Command::ShowAccount { data_dir } => {
            let account = Keypair::load(&data_dir.join("account.key"))
                .context("this data directory has no account yet; it gets one the first time the node runs")?;
            eprintln!("account id: {}", account.public_hex());
            eprintln!("The line below is the credential. Whoever has it is this account; keep it private.");
            println!("{}", account.credential());
            Ok(())
        }
        Command::JoinCode { data_dir } => {
            print!("{}", read_secret_file(&data_dir, "join-code", "the node writes it once it is running")?);
            Ok(())
        }
        Command::MakeCatalog { mesa_dir, version } => {
            print!("{}", catalog::format_catalog(&catalog::build_catalog(&mesa_dir, &version)?));
            Ok(())
        }
        Command::Selftest(mesa) => runtime()?.block_on(selftest(mesa)),
        Command::Tool(args) => {
            let rt = runtime()?;
            let outcome = rt.block_on(tool::main(args));
            // Do not wait for relay connections to wind down.
            rt.shutdown_timeout(Duration::from_millis(200));
            if let Err(error) = outcome {
                eprintln!("error: {error:#}");
                std::process::exit(1);
            }
            Ok(())
        }
        Command::Run(args) => {
            let code = runtime()?.block_on(run(*args))?;
            std::process::exit(code);
        }
    }
}
