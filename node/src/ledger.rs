//! The ledger: every node's validated copy of the shared event log, and the
//! queue state derived from it.
//!
//! There is no leader and no global order. Each node accepts an event only
//! if it is correctly signed, extends its author's chain, and everything it
//! depends on is already present; rules of acceptance only ever depend on
//! events that exist, never on events that are absent, so all nodes converge
//! on the same set. The queue (who holds which model, what is finished,
//! whose turn it is, which data must be kept) is then a pure function of
//! that set and the clock, with deterministic tie-breaks, so nodes that hold
//! the same events agree.

use crate::catalog::Catalog;
use crate::crypto::{device_message, parse_hex32, parse_hex64, verify, Id, Keypair, PubKey};
use crate::event::{Body, Envelope, Event};
use crate::genesis::Network;
use crate::spec::BatchSpec;
use crate::store::ObjectRef;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::Arc;

/// How far ahead of our clock an event's timestamp may be.
pub const MAX_FUTURE_S: u64 = 120;
/// How many claimable models a worker chooses between at random, which
/// keeps workers that ask at the same moment from colliding.
const PICK_WINDOW: usize = 8;

#[derive(Debug, PartialEq)]
pub enum Reject {
    /// Not acceptable yet (a dependency is missing); offer it again later.
    Retry(String),
    /// Never acceptable.
    Invalid(String),
}

#[derive(Debug)]
pub enum Accepted {
    New(Arc<Event>),
    Duplicate,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Outcome {
    Done,
    /// The segment ended at its model-number limit; the model carries on.
    Checkpoint,
    TimedOut,
    Failed,
}

impl Outcome {
    pub fn parse(text: &str) -> Option<Outcome> {
        match text {
            "done" => Some(Outcome::Done),
            "checkpoint" => Some(Outcome::Checkpoint),
            "timed_out" => Some(Outcome::TimedOut),
            "failed" => Some(Outcome::Failed),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TaskState {
    Queued,
    Running,
    Done,
    TimedOut,
    Failed,
    Cancelled,
}

impl TaskState {
    pub const ALL: [TaskState; 6] = [
        TaskState::Queued,
        TaskState::Running,
        TaskState::Done,
        TaskState::TimedOut,
        TaskState::Failed,
        TaskState::Cancelled,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            TaskState::Queued => "queued",
            TaskState::Running => "running",
            TaskState::Done => "done",
            TaskState::TimedOut => "timed_out",
            TaskState::Failed => "failed",
            TaskState::Cancelled => "cancelled",
        }
    }
}

/// One device's attempt at a segment; renewals extend `expires`.
#[derive(Debug)]
pub struct Run {
    pub worker: PubKey,
    pub run: u64,
    pub first_ts: u64,
    pub first_id: Id,
    pub expires: u64,
    pub released: bool,
}

#[derive(Debug)]
pub struct ResultFact {
    pub worker: PubKey,
    /// The account the worker acts for; results agree across accounts.
    pub account: PubKey,
    pub ts: u64,
    pub id: Id,
    pub outcome: Outcome,
    pub code: String,
    pub model: u64,
    pub out: String,
    pub from: String,
    pub archive: ObjectRef,
    pub checkpoint: Option<ObjectRef>,
    pub wall_s: u32,
    pub threads: u32,
    pub detail: String,
}

impl ResultFact {
    /// Results agree when they ended the same way with the same output.
    /// Partial output at a time limit depends on machine speed, so timed-out
    /// and failed runs agree on the outcome alone.
    fn agreement_key(&self) -> (Outcome, &str) {
        match self.outcome {
            Outcome::Done | Outcome::Checkpoint => (self.outcome, self.out.as_str()),
            _ => (self.outcome, ""),
        }
    }
}

/// What is known about one segment of one model.
#[derive(Default, Debug)]
pub struct SegFacts {
    pub runs: Vec<Run>,
    /// At most one result per device.
    pub results: Vec<ResultFact>,
}

#[derive(Default, Debug)]
pub struct TaskFacts {
    pub segs: BTreeMap<u32, SegFacts>,
}

pub struct TaskStatus<'a> {
    pub state: TaskState,
    /// The segment being worked on, or the one that ended the model.
    pub seg: u32,
    /// The agreed checkpoints so far, one per completed segment.
    pub chain: Vec<&'a ResultFact>,
    /// The agreed result of the last segment, once the model has ended.
    pub canonical: Option<&'a ResultFact>,
    pub agree: u32,
    pub attempts: u32,
    /// Runs entitled to keep working on the current segment, earliest first.
    pub holders: Vec<&'a Run>,
    active: usize,
    slots: usize,
    pub note: &'static str,
}

impl TaskStatus<'_> {
    pub fn is_final(&self) -> bool {
        self.canonical.is_some()
    }
}

struct SegStatus<'a> {
    best: Option<(&'a ResultFact, usize)>,
    finished: bool,
    holders: Vec<&'a Run>,
    active: usize,
    slots: usize,
    abandoned: bool,
    no_agreement: bool,
}

/// Where one segment stands. Only results that started from the agreed
/// checkpoint `from` count, and an account counts once however many of its
/// devices report.
fn seg_status<'a>(
    seg: Option<&'a SegFacts>,
    from: &str,
    replication: usize,
    max_attempts: usize,
    live: bool,
    now: u64,
) -> SegStatus<'a> {
    let Some(seg) = seg else {
        return SegStatus {
            best: None,
            finished: false,
            holders: Vec::new(),
            active: 0,
            slots: if live { replication } else { 0 },
            abandoned: false,
            no_agreement: false,
        };
    };
    let results: Vec<&ResultFact> = seg.results.iter().filter(|r| r.from == from).collect();
    // The largest group of agreeing results; ties go to the earliest result.
    let mut best: Option<(&ResultFact, usize)> = None;
    for result in &results {
        let group = || results.iter().filter(|r| r.agreement_key() == result.agreement_key());
        let size = group().map(|r| r.account).collect::<HashSet<PubKey>>().len();
        let first = *group().min_by_key(|r| (r.ts, r.id)).expect("group is not empty");
        let better = match best {
            None => true,
            Some((cur, cur_size)) => size > cur_size || (size == cur_size && (first.ts, first.id) < (cur.ts, cur.id)),
        };
        if better {
            best = Some((first, size));
        }
    }
    let agree = best.map_or(0, |b| b.1);
    let finished = agree >= replication;
    let has_result = |worker: &PubKey| seg.results.iter().any(|r| r.worker == *worker);
    let pending = |run: &&Run| !run.released && !has_result(&run.worker);
    let abandoned = seg.runs.iter().filter(pending).filter(|r| r.expires <= now).count();
    let mut holders: Vec<&Run> = seg.runs.iter().filter(pending).filter(|r| r.expires > now).collect();
    holders.sort_by_key(|r| (r.first_ts, r.first_id));
    let active = holders.len();
    let no_agreement = results.len() >= replication + max_attempts;
    let gave_up = !finished && (abandoned >= max_attempts || no_agreement);
    let slots = if finished || gave_up || !live { 0 } else { replication - agree };
    holders.truncate(slots);
    SegStatus { best, finished, holders, active, slots, abandoned: gave_up && !no_agreement, no_agreement }
}

/// Derive a model's state from the facts recorded about it: follow the
/// agreed checkpoints from the first segment to the one in progress.
pub fn task_status(
    facts: Option<&TaskFacts>,
    replication: u32,
    max_attempts: u32,
    max_segments: u32,
    live: bool,
    now: u64,
) -> TaskStatus<'_> {
    let replication = replication.max(1) as usize;
    let attempts = facts.map_or(0, |f| f.segs.values().map(|s| s.runs.len()).sum::<usize>()) as u32;
    let mut chain: Vec<&ResultFact> = Vec::new();
    let mut seg = 0u32;
    loop {
        let from = chain.last().map_or("", |r| r.out.as_str());
        let facts = facts.and_then(|f| f.segs.get(&seg));
        let status = seg_status(facts, from, replication, max_attempts as usize, live, now);
        let agree = status.best.map_or(0, |b| b.1) as u32;
        let ended = move |state, note, canonical, chain| TaskStatus {
            state,
            seg,
            chain,
            canonical,
            agree,
            attempts,
            holders: Vec::new(),
            active: 0,
            slots: 0,
            note,
        };
        if status.finished {
            let result = status.best.expect("finished implies a result").0;
            return match result.outcome {
                Outcome::Checkpoint => {
                    chain.push(result);
                    if seg + 1 < max_segments {
                        seg += 1;
                        continue;
                    }
                    ended(TaskState::Failed, "the model needs more segments than this network allows", None, chain)
                }
                Outcome::Done => ended(TaskState::Done, "", Some(result), chain),
                Outcome::TimedOut => {
                    ended(TaskState::TimedOut, "reached the batch wall-time limit", Some(result), chain)
                }
                Outcome::Failed => ended(TaskState::Failed, "", Some(result), chain),
            };
        }
        let (state, note) = if !live {
            (TaskState::Cancelled, "")
        } else if status.no_agreement {
            (TaskState::Failed, "workers returned different results and never agreed")
        } else if status.abandoned {
            (TaskState::Failed, "abandoned: workers repeatedly took this model and went silent")
        } else if !status.holders.is_empty() {
            (TaskState::Running, "")
        } else {
            (TaskState::Queued, "")
        };
        return TaskStatus {
            state,
            seg,
            chain,
            canonical: None,
            agree,
            attempts,
            holders: status.holders,
            active: status.active,
            slots: status.slots,
            note,
        };
    }
}

pub struct Batch {
    pub id: Id,
    /// The device that submitted the batch, and the account it acts for.
    pub author: PubKey,
    pub owner: PubKey,
    /// Position of the submission in its author's chain.
    seq: u64,
    pub ts: u64,
    pub spec: BatchSpec,
    pub n: u32,
    pub cancelled: bool,
    /// The requester has collected the results.
    pub released: bool,
    pub tasks: HashMap<u32, TaskFacts>,
    /// Every model below this index is finished; lets scans skip them.
    scan_from: u32,
}

/// A device that has introduced itself.
pub struct DeviceInfo {
    pub account: PubKey,
    /// Nodes keep data and may run models; tools only make requests.
    pub is_node: bool,
    pub name: String,
    pub threads: u32,
    pub last_ts: u64,
}

/// Core-seconds given and received by one account.
#[derive(Default)]
pub struct Account {
    pub contributed_s: f64,
    pub consumed_s: f64,
    pub runs_done: u64,
    pub runs_received: u64,
    contributed_by_hour: BTreeMap<u64, f64>,
    consumed_by_hour: BTreeMap<u64, f64>,
}

fn decayed(by_hour: &BTreeMap<u64, f64>, now: u64, half_life: f64) -> f64 {
    by_hour
        .iter()
        .map(|(hour, amount)| {
            let age = now.saturating_sub(hour * 3600 + 1800) as f64;
            amount * 0.5f64.powf(age / half_life)
        })
        .sum()
}

/// A piece of data the network should be keeping.
#[derive(Clone, Debug, PartialEq)]
pub struct WantedPiece {
    pub size: u64,
    /// The device that made it, which has it unless it ran out of room.
    pub producer: PubKey,
}

/// A checkpoint a segment can start from: the output digest and model
/// number it stands for, the data, and the device that made it.
pub struct Checkpoint {
    pub out: String,
    pub model: u64,
    pub object: ObjectRef,
    pub producer: PubKey,
}

/// What a worker needs to know to run the next segment of a model.
pub struct SegmentStart {
    pub seg: u32,
    /// The checkpoints of every result that agreed on the segment before;
    /// empty for the first segment. They stand for the same model, but each
    /// was written by a different worker.
    pub from: Vec<Checkpoint>,
}

pub struct Ledger {
    pub network: Network,
    log: Option<File>,
    chains: HashMap<PubKey, Vec<Arc<Event>>>,
    count: usize,
    pub devices: HashMap<PubKey, DeviceInfo>,
    pub batches: HashMap<Id, Batch>,
    accounts: HashMap<PubKey, Account>,
}

fn printable(text: &str, max: usize) -> bool {
    text.len() <= max && !text.chars().any(char::is_control)
}

impl Ledger {
    pub fn in_memory(network: Network) -> Ledger {
        Ledger {
            network,
            log: None,
            chains: HashMap::new(),
            count: 0,
            devices: HashMap::new(),
            batches: HashMap::new(),
            accounts: HashMap::new(),
        }
    }

    /// Open the on-disk log, replaying whatever is there.
    pub fn open(path: &Path, network: Network) -> anyhow::Result<Ledger> {
        let mut ledger = Ledger::in_memory(network);
        if path.exists() {
            for (number, line) in BufReader::new(File::open(path)?).lines().enumerate() {
                let line = line?;
                // A crash can leave a partial last line; anything lost is
                // fetched again from peers.
                let Ok(envelope) = serde_json::from_str::<Envelope>(&line) else {
                    eprintln!("ledger: ignoring unreadable line {} of {}", number + 1, path.display());
                    continue;
                };
                if let Err(reason) = ledger.accept_inner(&envelope, u64::MAX, true) {
                    eprintln!("ledger: ignoring line {} of {}: {reason:?}", number + 1, path.display());
                }
            }
        }
        let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() > 0 {
            // Make sure the next event starts on a fresh line.
            let text = std::fs::read(path)?;
            if text.last() != Some(&b'\n') {
                file.write_all(b"\n")?;
            }
        }
        ledger.log = Some(file);
        Ok(ledger)
    }

    pub fn len(&self) -> usize {
        self.count
    }

    /// Validate an event from the network and add it to the log.
    pub fn accept(&mut self, envelope: &Envelope, now: u64) -> Result<Accepted, Reject> {
        self.accept_inner(envelope, now, false)
    }

    fn accept_inner(&mut self, envelope: &Envelope, now: u64, replay: bool) -> Result<Accepted, Reject> {
        let event = Event::parse(envelope, replay).map_err(Reject::Invalid)?;
        if event.net != self.network.short {
            return Err(Reject::Invalid("event belongs to a different network".into()));
        }
        let chain = self.chains.get(&event.author);
        let have = chain.map_or(0, |c| c.len() as u64);
        if event.seq <= have {
            let known = &chain.expect("chain exists")[(event.seq - 1) as usize];
            return if known.id == event.id {
                Ok(Accepted::Duplicate)
            } else {
                Err(Reject::Invalid("the author already published a different event with this number".into()))
            };
        }
        if event.seq != have + 1 {
            return Err(Reject::Retry(format!("earlier events of this author are missing (have {have})")));
        }
        let last = chain.and_then(|c| c.last());
        if event.prev != last.map(|e| e.id) {
            return Err(Reject::Invalid("prev does not name the author's previous event".into()));
        }
        if last.is_some_and(|last| event.ts < last.ts) {
            return Err(Reject::Invalid("timestamp is earlier than the author's previous event".into()));
        }
        if event.ts > now.saturating_add(MAX_FUTURE_S) {
            return Err(Reject::Retry("timestamp is in the future; check this machine's clock".into()));
        }
        self.check(&event)?;

        if !replay {
            if let Some(log) = &mut self.log {
                let mut line = serde_json::to_string(&event.envelope).expect("envelopes serialise");
                line.push('\n');
                log.write_all(line.as_bytes()).map_err(|e| Reject::Retry(format!("cannot write the ledger: {e}")))?;
            }
        }
        let event = Arc::new(event);
        self.apply(&event);
        self.chains.entry(event.author).or_default().push(event.clone());
        self.count += 1;
        Ok(Accepted::New(event))
    }

    /// Accept a group of events from a peer. Events that depend on others in
    /// the same group (a claim and the batch it names, say) are retried
    /// until nothing more can be accepted.
    pub fn accept_many(&mut self, envelopes: &[Envelope], now: u64) -> Vec<Result<Accepted, Reject>> {
        let mut results: Vec<Option<Result<Accepted, Reject>>> = envelopes.iter().map(|_| None).collect();
        loop {
            let mut progress = false;
            for (envelope, slot) in envelopes.iter().zip(results.iter_mut()) {
                if matches!(slot, None | Some(Err(Reject::Retry(_)))) {
                    let outcome = self.accept(envelope, now);
                    progress |= outcome.is_ok();
                    *slot = Some(outcome);
                }
            }
            if !progress {
                break;
            }
        }
        results.into_iter().map(|r| r.expect("every event was tried")).collect()
    }

    fn batch_ref(&self, id: &str) -> Result<&Batch, Reject> {
        let id = parse_hex32(id).ok_or_else(|| Reject::Invalid("batch is not an event id".into()))?;
        self.batches.get(&id).ok_or_else(|| Reject::Retry("unknown batch (its submission has not arrived yet)".into()))
    }

    fn has_run(&self, batch: &Batch, idx: u32, seg: u32, worker: &PubKey, run: u64) -> bool {
        let seg = batch.tasks.get(&idx).and_then(|t| t.segs.get(&seg));
        seg.is_some_and(|s| s.runs.iter().any(|r| r.worker == *worker && r.run == run))
    }

    pub fn account_of(&self, device: &PubKey) -> Option<PubKey> {
        self.devices.get(device).map(|d| d.account)
    }

    /// The rules for each kind of event. Everything checked here is either
    /// inside the event or in events it depends on.
    fn check(&self, event: &Event) -> Result<(), Reject> {
        let invalid = |message: &str| Err(Reject::Invalid(message.to_string()));
        let author = &event.author;
        let Body::Hello { account, cert, role, name, threads, mesa, agent } = &event.body else {
            let Some(device) = self.devices.get(author) else {
                return invalid("a device must say hello before anything else");
            };
            return self.check_work(event, device);
        };
        let (Some(account), Some(cert)) = (parse_hex32(account), parse_hex64(cert)) else {
            return invalid("malformed hello");
        };
        let fields_ok = !name.trim().is_empty()
            && printable(name, 64)
            && printable(mesa, 32)
            && printable(agent, 48)
            && (1..=1024).contains(threads)
            && matches!(role.as_str(), "node" | "tool");
        if !fields_ok {
            return invalid("malformed hello");
        }
        if !verify(&account, &device_message(&self.network.id, author), &cert) {
            return invalid("the account did not authorise this device");
        }
        if self.devices.get(author).is_some_and(|known| known.account != account) {
            return invalid("a device cannot move to another account");
        }
        Ok(())
    }

    fn check_work(&self, event: &Event, device: &DeviceInfo) -> Result<(), Reject> {
        let invalid = |message: &str| Err(Reject::Invalid(message.to_string()));
        let author = &event.author;
        let genesis = &self.network.genesis;
        match &event.body {
            Body::Hello { .. } => {}
            Body::Submit { spec } => {
                spec.validate(Catalog::embedded(), genesis).map_err(Reject::Invalid)?;
            }
            Body::Cancel { batch } => {
                if self.batch_ref(batch)?.owner != device.account {
                    return invalid("only the requester may cancel a batch");
                }
            }
            Body::ReleaseResults { batch } => {
                if self.batch_ref(batch)?.owner != device.account {
                    return invalid("only the requester may release a batch's results");
                }
            }
            Body::Claim { batch, idx, seg, expires, .. } => {
                if !device.is_node {
                    return invalid("only nodes claim work");
                }
                let batch = self.batch_ref(batch)?;
                let longest = event.ts + 2 * genesis.lease_s as u64;
                let seg_ok = *seg == 0 || (batch.spec.checkpoint_every > 0 && *seg < genesis.max_segments);
                if *idx >= batch.n || !seg_ok || *expires <= event.ts || *expires > longest {
                    return invalid("claim is out of range");
                }
            }
            Body::Release { batch, idx, seg, run } => {
                if !self.has_run(self.batch_ref(batch)?, *idx, *seg, author, *run) {
                    return invalid("release without a matching claim");
                }
            }
            Body::TaskResult {
                batch,
                idx,
                seg,
                run,
                outcome,
                code,
                model,
                out,
                from,
                archive,
                checkpoint,
                wall_s,
                threads,
                detail,
            } => {
                let batch = self.batch_ref(batch)?;
                if !self.has_run(batch, *idx, *seg, author, *run) {
                    return invalid("result without a matching claim");
                }
                let Some(outcome) = Outcome::parse(outcome) else {
                    return invalid("malformed result");
                };
                let is_checkpoint = outcome == Outcome::Checkpoint;
                let digest_ok = |text: &String, needed: bool| match text.as_str() {
                    "" => !needed,
                    other => parse_hex32(other).is_some(),
                };
                let fields_ok = digest_ok(out, is_checkpoint)
                    && digest_ok(from, *seg > 0)
                    && (*seg > 0 || from.is_empty())
                    && is_checkpoint == checkpoint.is_some()
                    && (!is_checkpoint || batch.spec.checkpoint_every > 0)
                    && *model <= i32::MAX as u64
                    && printable(code, 100)
                    && printable(detail, 600)
                    && (1..=1024).contains(threads)
                    && *wall_s <= batch.spec.max_wall_s + 3600;
                if !fields_ok {
                    return invalid("malformed result");
                }
                for object in std::iter::once(archive).chain(checkpoint) {
                    object
                        .check(genesis.max_result_bytes)
                        .map_err(|e| Reject::Invalid(format!("malformed result: {e}")))?;
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, event: &Arc<Event>) {
        let author = event.author;
        let batch_of = |id: &String| parse_hex32(id).expect("checked");
        match &event.body {
            Body::Hello { account, role, name, threads, .. } => {
                self.devices.insert(
                    author,
                    DeviceInfo {
                        account: parse_hex32(account).expect("checked"),
                        is_node: role == "node",
                        name: name.clone(),
                        threads: *threads,
                        last_ts: event.ts,
                    },
                );
            }
            Body::Submit { spec } => {
                let n = spec.n_tasks() as u32;
                self.batches.insert(
                    event.id,
                    Batch {
                        id: event.id,
                        author,
                        owner: self.account_of(&author).expect("checked"),
                        seq: event.seq,
                        ts: event.ts,
                        spec: spec.clone(),
                        n,
                        cancelled: false,
                        released: false,
                        tasks: HashMap::new(),
                        scan_from: 0,
                    },
                );
            }
            Body::Cancel { batch } => {
                if let Some(batch) = self.batches.get_mut(&batch_of(batch)) {
                    batch.cancelled = true;
                }
            }
            Body::ReleaseResults { batch } => {
                if let Some(batch) = self.batches.get_mut(&batch_of(batch)) {
                    batch.released = true;
                }
            }
            Body::Claim { batch, idx, seg, run, expires } => {
                let batch = self.batches.get_mut(&batch_of(batch)).expect("checked");
                let facts = batch.tasks.entry(*idx).or_default().segs.entry(*seg).or_default();
                match facts.runs.iter_mut().find(|r| r.worker == author && r.run == *run) {
                    Some(existing) => existing.expires = existing.expires.max(*expires),
                    None => facts.runs.push(Run {
                        worker: author,
                        run: *run,
                        first_ts: event.ts,
                        first_id: event.id,
                        expires: *expires,
                        released: false,
                    }),
                }
            }
            Body::Release { batch, idx, seg, run } => {
                let batch = self.batches.get_mut(&batch_of(batch)).expect("checked");
                if let Some(facts) = batch.tasks.get_mut(idx).and_then(|t| t.segs.get_mut(seg)) {
                    for existing in facts.runs.iter_mut().filter(|r| r.worker == author && r.run == *run) {
                        existing.released = true;
                    }
                }
            }
            Body::TaskResult {
                batch,
                idx,
                seg,
                outcome,
                code,
                model,
                out,
                from,
                archive,
                checkpoint,
                wall_s,
                threads,
                detail,
                ..
            } => {
                let account = self.account_of(&author).expect("checked");
                let batch = self.batches.get_mut(&batch_of(batch)).expect("checked");
                let requester = batch.owner;
                let facts = batch.tasks.entry(*idx).or_default().segs.entry(*seg).or_default();
                if !facts.results.iter().any(|r| r.worker == author) {
                    facts.results.push(ResultFact {
                        worker: author,
                        account,
                        ts: event.ts,
                        id: event.id,
                        outcome: Outcome::parse(outcome).expect("checked"),
                        code: code.clone(),
                        model: *model,
                        out: out.clone(),
                        from: from.clone(),
                        archive: archive.clone(),
                        checkpoint: checkpoint.clone(),
                        wall_s: *wall_s,
                        threads: *threads,
                        detail: detail.clone(),
                    });
                    let core_s = *wall_s as f64 * *threads as f64;
                    let hour = event.ts / 3600;
                    let giver = self.accounts.entry(account).or_default();
                    giver.contributed_s += core_s;
                    giver.runs_done += 1;
                    *giver.contributed_by_hour.entry(hour).or_default() += core_s;
                    let taker = self.accounts.entry(requester).or_default();
                    taker.consumed_s += core_s;
                    taker.runs_received += 1;
                    *taker.consumed_by_hour.entry(hour).or_default() += core_s;
                }
            }
        }
        if let Some(device) = self.devices.get_mut(&author) {
            device.last_ts = event.ts;
        }
    }

    /// Sign and add the next event of our own chain.
    pub fn publish(&mut self, key: &Keypair, body: &Body, now: u64) -> Result<Arc<Event>, Reject> {
        let author = key.public();
        let last = self.chains.get(&author).and_then(|c| c.last());
        let seq = last.map_or(1, |e| e.seq + 1);
        let ts = last.map_or(now, |e| now.max(e.ts));
        let envelope = Event::create(key, &self.network.short, seq, last.map(|e| &e.id), ts, body);
        match self.accept(&envelope, now)? {
            Accepted::New(event) => {
                if let Some(log) = &self.log {
                    // Our own events must survive a crash, or we would later
                    // reuse a sequence number and fork our chain.
                    let _ = log.sync_data();
                }
                Ok(event)
            }
            Accepted::Duplicate => Err(Reject::Invalid("duplicate of our own event".into())),
        }
    }

    // ------------------------------------------------------------ syncing

    /// How many events we hold from each author.
    pub fn heads(&self) -> BTreeMap<String, u64> {
        self.chains.iter().map(|(author, chain)| (hex::encode(author), chain.len() as u64)).collect()
    }

    pub fn head_of(&self, author: &PubKey) -> (u64, Option<Id>) {
        let last = self.chains.get(author).and_then(|c| c.last());
        (last.map_or(0, |e| e.seq), last.map(|e| e.id))
    }

    /// The event by another author that `event` cannot be accepted without.
    fn dependency(&self, event: &Event) -> Option<(PubKey, u64)> {
        match &event.body {
            Body::Cancel { batch: id }
            | Body::ReleaseResults { batch: id }
            | Body::Claim { batch: id, .. }
            | Body::Release { batch: id, .. }
            | Body::TaskResult { batch: id, .. } => {
                let batch = self.batches.get(&parse_hex32(id)?)?;
                Some((batch.author, batch.seq))
            }
            _ => None,
        }
    }

    /// Events a peer with the given heads lacks, in an order the peer can
    /// accept one by one: each author's events in sequence, oldest first,
    /// and never before the event they depend on.
    pub fn missing_for(&self, heads: &HashMap<String, u64>, max_events: usize, max_bytes: usize) -> Vec<Envelope> {
        let mut sent: HashMap<PubKey, u64> = HashMap::new();
        let mut waiting: Vec<&Arc<Event>> = Vec::new();
        for (author, chain) in &self.chains {
            let have = heads.get(&hex::encode(author)).copied().unwrap_or(0);
            sent.insert(*author, have);
            if let Some(next) = chain.get(have as usize) {
                waiting.push(next);
            }
        }
        let mut out = Vec::new();
        let mut bytes = 0;
        while out.len() < max_events {
            let ready = waiting
                .iter()
                .enumerate()
                .filter(|(_, event)| {
                    self.dependency(event).is_none_or(|(author, seq)| sent.get(&author).copied().unwrap_or(0) >= seq)
                })
                .min_by_key(|(_, event)| (event.ts, event.author));
            let Some((at, event)) = ready.map(|(at, event)| (at, *event)) else {
                break;
            };
            bytes += event.envelope.p.len() + 256;
            if bytes > max_bytes && !out.is_empty() {
                break;
            }
            out.push(event.envelope.clone());
            sent.insert(event.author, event.seq);
            match self.chains[&event.author].get(event.seq as usize) {
                Some(next) => waiting[at] = next,
                None => {
                    waiting.swap_remove(at);
                }
            }
        }
        out
    }

    // -------------------------------------------------------------- views

    fn status_of<'a>(&self, batch: &'a Batch, idx: u32, now: u64) -> TaskStatus<'a> {
        let genesis = &self.network.genesis;
        let facts = batch.tasks.get(&idx);
        task_status(facts, batch.spec.replication, genesis.max_attempts, genesis.max_segments, !batch.cancelled, now)
    }

    /// Does `worker`'s run still hold this segment? False once the batch is
    /// cancelled, the segment is finished, or an earlier claim wins.
    pub fn holds(&self, batch: &Id, idx: u32, seg: u32, worker: &PubKey, run: u64, now: u64) -> bool {
        let Some(batch) = self.batches.get(batch) else {
            return false;
        };
        let status = self.status_of(batch, idx, now);
        status.seg == seg && status.holders.iter().any(|r| r.worker == *worker && r.run == run)
    }

    /// The results that agree with the agreed result of a finished segment.
    fn agreeing<'a>(
        batch: &'a Batch,
        idx: u32,
        seg: u32,
        agreed: &'a ResultFact,
    ) -> impl Iterator<Item = &'a ResultFact> {
        let results = batch.tasks.get(&idx).and_then(|t| t.segs.get(&seg)).into_iter().flat_map(|s| &s.results);
        results.filter(move |r| r.from == agreed.from && r.agreement_key() == agreed.agreement_key())
    }

    /// Where the next segment of a model starts from.
    pub fn segment_start(&self, batch: &Id, idx: u32, now: u64) -> Option<SegmentStart> {
        let batch = self.batches.get(batch)?;
        let status = self.status_of(batch, idx, now);
        let mut from = Vec::new();
        if let Some(agreed) = status.chain.last() {
            let seg = status.chain.len() as u32 - 1;
            let mut results: Vec<&ResultFact> = Self::agreeing(batch, idx, seg, agreed).collect();
            results.sort_by_key(|r| (r.ts, r.id));
            for result in results {
                if let Some(object) = &result.checkpoint {
                    let (out, model, producer) = (result.out.clone(), result.model, result.worker);
                    from.push(Checkpoint { out, model, object: object.clone(), producer });
                }
            }
        }
        Some(SegmentStart { seg: status.seg, from })
    }

    fn net_usage(&self, account: &PubKey, now: u64) -> f64 {
        let half_life = self.network.genesis.fairshare_half_life_s as f64;
        self.accounts.get(account).map_or(0.0, |a| {
            decayed(&a.consumed_by_hour, now, half_life) - decayed(&a.contributed_by_hour, now, half_life)
        })
    }

    /// Choose the segment `me` should run next, or `None` if nothing suits.
    ///
    /// The requester served is the one with the least recent net use
    /// (compute received minus compute contributed, both fading with a
    /// half-life, plus what is reserved by models running right now).
    pub fn pick(&mut self, me: &PubKey, now: u64, time_left: Option<u64>) -> Option<(Id, u32, u32)> {
        let my_account = self.account_of(me)?;
        let lease = self.network.genesis.lease_s as f64;
        let mut reserved: HashMap<PubKey, f64> = HashMap::new();
        // Per batch with something to run: owner, age, id, (model, segment) choices.
        type Candidate = (PubKey, u64, Id, Vec<(u32, u32)>);
        let mut candidates: Vec<Candidate> = Vec::new();
        let mut cursors: Vec<(Id, u32)> = Vec::new();

        for batch in self.batches.values() {
            if batch.cancelled {
                continue;
            }
            for (idx, facts) in &batch.tasks {
                let busy = facts.segs.values().any(|s| s.runs.iter().any(|r| !r.released && r.expires > now));
                if !busy {
                    continue;
                }
                for run in self.status_of(batch, *idx, now).holders {
                    let threads = self.devices.get(&run.worker).map_or(1, |w| w.threads);
                    *reserved.entry(batch.owner).or_default() += lease * threads as f64;
                }
            }
            if time_left.is_some_and(|left| batch.spec.max_wall_s as u64 > left) {
                continue;
            }
            let mut options = Vec::new();
            let mut cursor = batch.scan_from;
            let mut contiguous = true;
            for idx in batch.scan_from..batch.n {
                let status = self.status_of(batch, idx, now);
                if contiguous && status.is_final() {
                    cursor = idx + 1;
                    continue;
                }
                contiguous = false;
                // One account cannot confirm its own result, and one device
                // does not take the same segment twice.
                let facts = batch.tasks.get(&idx).and_then(|t| t.segs.get(&status.seg));
                let mine = facts.is_some_and(|f| {
                    f.results.iter().any(|r| r.account == my_account)
                        || f.runs.iter().any(|r| r.worker == *me && !r.released && r.expires > now)
                });
                if !mine && status.active < status.slots {
                    options.push((idx, status.seg));
                    if options.len() == PICK_WINDOW {
                        break;
                    }
                }
            }
            cursors.push((batch.id, cursor));
            if !options.is_empty() {
                candidates.push((batch.owner, batch.ts, batch.id, options));
            }
        }
        for (id, cursor) in cursors {
            if let Some(batch) = self.batches.get_mut(&id) {
                batch.scan_from = cursor;
            }
        }
        let usage = |who: &PubKey| self.net_usage(who, now) + reserved.get(who).copied().unwrap_or(0.0);
        let (_, _, id, options) = candidates
            .iter()
            .min_by(|a, b| usage(&a.0).total_cmp(&usage(&b.0)).then_with(|| (a.1, a.2).cmp(&(b.1, b.2))))?;
        let (idx, seg) = options[rand::random_range(0..options.len())];
        Some((*id, idx, seg))
    }

    /// Resolve a full batch id or a unique prefix of one.
    pub fn find_batch(&self, text: &str) -> Result<&Batch, String> {
        let text = text.to_ascii_lowercase();
        if text.len() < 6 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("a batch is named by at least 6 characters of its id".into());
        }
        let mut found = self.batches.values().filter(|b| hex::encode(b.id).starts_with(&text));
        match (found.next(), found.next()) {
            (Some(batch), None) => Ok(batch),
            (None, _) => Err(format!("no batch with an id starting {text}")),
            (Some(_), Some(_)) => Err(format!("more than one batch has an id starting {text}; use more characters")),
        }
    }

    fn counts(&self, batch: &Batch, now: u64) -> BTreeMap<&'static str, u32> {
        let mut counts: BTreeMap<&'static str, u32> = TaskState::ALL.iter().map(|s| (s.as_str(), 0)).collect();
        for idx in batch.tasks.keys() {
            *counts.get_mut(self.status_of(batch, *idx, now).state.as_str()).expect("state") += 1;
        }
        let untouched = batch.n - batch.tasks.len() as u32;
        *counts.get_mut(if batch.cancelled { "cancelled" } else { "queued" }).expect("state") += untouched;
        counts
    }

    fn name_of(&self, device: &PubKey) -> &str {
        self.devices.get(device).map_or("", |d| d.name.as_str())
    }

    pub fn batch_view(&self, batch: &Batch, now: u64) -> Value {
        let counts = self.counts(batch, now);
        let state = if batch.cancelled {
            "cancelled"
        } else if counts["queued"] + counts["running"] == 0 {
            "completed"
        } else {
            "active"
        };
        json!({
            "id": hex::encode(batch.id), "owner": hex::encode(batch.owner),
            "name": batch.spec.name, "description": batch.spec.description,
            "state": state, "mesa": batch.spec.mesa, "max_wall_s": batch.spec.max_wall_s,
            "replication": batch.spec.replication, "checkpoint_every": batch.spec.checkpoint_every,
            "start": batch.spec.start.as_ref().map(|s| s.kind.as_str()),
            "n_tasks": batch.n, "created": batch.ts,
            "results_released": batch.released, "counts": counts,
        })
    }

    pub fn batch_views(&self, owner: Option<&PubKey>, now: u64) -> Vec<Value> {
        let mut batches: Vec<&Batch> = self.batches.values().filter(|b| owner.is_none_or(|a| b.owner == *a)).collect();
        batches.sort_by_key(|b| (b.ts, b.id));
        batches.into_iter().map(|b| self.batch_view(b, now)).collect()
    }

    pub fn task_views(&self, batch: &Batch, state: Option<&str>, offset: usize, limit: usize, now: u64) -> Vec<Value> {
        let mut out = Vec::new();
        let mut skipped = 0;
        for idx in 0..batch.n {
            let status = self.status_of(batch, idx, now);
            if state.is_some_and(|wanted| wanted != status.state.as_str()) {
                continue;
            }
            if skipped < offset {
                skipped += 1;
                continue;
            }
            let set: BTreeMap<String, &str> = batch
                .spec
                .varied(idx)
                .into_iter()
                .map(|(var, token)| (format!("{}.{}", var.ns, var.name), token))
                .collect();
            // Everything agreed so far, which is what a requester can collect.
            let agreed: Vec<&ResultFact> = status.chain.iter().copied().chain(status.canonical).collect();
            let archives: Vec<Value> = agreed
                .iter()
                .enumerate()
                .map(|(seg, r)| json!({"seg": seg, "object": r.archive, "worker": hex::encode(r.worker)}))
                .collect();
            let mut view = json!({
                "idx": idx, "state": status.state.as_str(), "attempts": status.attempts,
                "detail": status.note, "set": set, "seg": status.seg,
                "agreeing_results": status.agree,
                "verified": status.is_final() && batch.spec.replication > 1,
                "archives": archives,
                "wall_s": agreed.iter().map(|r| r.wall_s as u64).sum::<u64>(),
                "size": agreed.iter().map(|r| r.archive.size).sum::<u64>(),
            });
            if let Some(last) = agreed.last() {
                view["model"] = json!(last.model);
                view["threads"] = json!(last.threads);
                view["worker"] = json!(self.name_of(&last.worker));
            }
            if let Some(result) = status.canonical {
                view["code"] = json!(result.code);
                view["out"] = json!(result.out);
                if !result.detail.is_empty() {
                    view["detail"] = json!(result.detail);
                }
            } else if let Some(run) = status.holders.first() {
                view["worker"] = json!(self.name_of(&run.worker));
            }
            out.push(view);
            if out.len() >= limit {
                break;
            }
        }
        out
    }

    pub fn account_view(&self, account: &PubKey, now: u64) -> Value {
        let empty = Account::default();
        let totals = self.accounts.get(account).unwrap_or(&empty);
        let ratio = (totals.consumed_s > 0.0).then(|| totals.contributed_s / totals.consumed_s);
        let mut devices: Vec<(&PubKey, &DeviceInfo)> =
            self.devices.iter().filter(|(_, d)| d.account == *account).collect();
        devices.sort_by_key(|(id, _)| **id);
        let devices: Vec<Value> = devices
            .into_iter()
            .map(|(id, d)| {
                json!({
                    "id": hex::encode(id), "role": if d.is_node { "node" } else { "tool" },
                    "name": d.name, "threads": d.threads, "last_seen": d.last_ts,
                })
            })
            .collect();
        json!({
            "id": hex::encode(account), "devices": devices,
            "batches": self.batches.values().filter(|b| b.owner == *account).count(),
            "contributed_core_hours": totals.contributed_s / 3600.0,
            "consumed_core_hours": totals.consumed_s / 3600.0,
            "runs_done": totals.runs_done, "runs_received": totals.runs_received,
            "ratio": ratio, "queue_position_core_hours": self.net_usage(account, now) / 3600.0,
        })
    }

    /// The public picture: queue totals, nodes, and who has given what.
    pub fn status_view(&self, now: u64) -> Value {
        let mut totals: BTreeMap<&'static str, u64> = TaskState::ALL.iter().map(|s| (s.as_str(), 0)).collect();
        for batch in self.batches.values() {
            for (state, n) in self.counts(batch, now) {
                *totals.get_mut(state).expect("state") += n as u64;
            }
        }
        let recent = now.saturating_sub(3 * self.network.genesis.lease_s as u64);
        let nodes: Vec<&DeviceInfo> = self.devices.values().filter(|d| d.is_node).collect();
        let active: Vec<&&DeviceInfo> = nodes.iter().filter(|d| d.last_ts >= recent).collect();
        let mut names: HashMap<PubKey, (u64, &str)> = HashMap::new();
        for device in &nodes {
            let entry = names.entry(device.account).or_insert((0, ""));
            if (device.last_ts, device.name.as_str()) > *entry {
                *entry = (device.last_ts, device.name.as_str());
            }
        }
        let mut board: Vec<(&PubKey, &Account)> = self.accounts.iter().filter(|(_, a)| a.runs_done > 0).collect();
        board.sort_by(|a, b| b.1.contributed_s.total_cmp(&a.1.contributed_s).then_with(|| a.0.cmp(b.0)));
        let board: Vec<Value> = board
            .into_iter()
            .take(100)
            .map(|(who, account)| {
                json!({
                    "id": hex::encode(who),
                    "name": names.get(who).map_or("", |n| n.1),
                    "runs_done": account.runs_done,
                    "contributed_core_hours": account.contributed_s / 3600.0,
                    "consumed_core_hours": account.consumed_s / 3600.0,
                })
            })
            .collect();
        json!({
            "network": self.network.genesis.name, "network_id": self.network.id,
            "tasks": totals, "batches": self.batches.len(), "events": self.count,
            "accounts": self.devices.values().map(|d| d.account).collect::<HashSet<_>>().len(),
            "nodes_known": nodes.len(), "nodes_recently_active": active.len(),
            "threads_recently_active": active.iter().map(|d| d.threads as u64).sum::<u64>(),
            "leaderboard": board,
        })
    }

    pub fn my_hello(&self, who: &PubKey) -> Option<&DeviceInfo> {
        self.devices.get(who)
    }

    // --------------------------------------------------------------- data

    /// The pieces worth keeping: starting files of batches still running,
    /// agreed results nobody has collected yet, results still waiting to be
    /// confirmed, and the newest checkpoint of every unfinished model.
    pub fn wanted_pieces(&self, now: u64) -> HashMap<String, WantedPiece> {
        let keep_for = self.network.genesis.result_retention_days as u64 * 86400;
        let mut wanted = HashMap::new();
        let mut want = |object: &ObjectRef, producer: PubKey, ts: u64| {
            if ts + keep_for > now {
                for (piece, size) in object.parts() {
                    wanted.entry(piece.to_string()).or_insert(WantedPiece { size, producer });
                }
            }
        };
        for batch in self.batches.values().filter(|b| !b.released) {
            let mut unfinished = batch.tasks.len() < batch.n as usize;
            for idx in batch.tasks.keys() {
                let status = self.status_of(batch, *idx, now);
                for result in status.chain.iter().copied().chain(status.canonical) {
                    want(&result.archive, result.worker, result.ts);
                }
                if matches!(status.state, TaskState::Queued | TaskState::Running) {
                    unfinished = true;
                    if let Some(agreed) = status.chain.last() {
                        let seg = status.chain.len() as u32 - 1;
                        for result in Self::agreeing(batch, *idx, seg, agreed) {
                            if let Some(checkpoint) = &result.checkpoint {
                                want(checkpoint, result.worker, now);
                            }
                        }
                    }
                    // Results of the segment in progress, not yet confirmed.
                    let from = status.chain.last().map_or("", |r| r.out.as_str());
                    let pending = batch.tasks[idx].segs.get(&status.seg).into_iter().flat_map(|s| &s.results);
                    for result in pending.filter(|r| r.from == from) {
                        want(&result.archive, result.worker, result.ts);
                        if let Some(checkpoint) = &result.checkpoint {
                            want(checkpoint, result.worker, result.ts);
                        }
                    }
                }
            }
            if let (Some(start), true) = (&batch.spec.start, unfinished && !batch.cancelled) {
                want(&start.object, batch.author, now);
            }
        }
        wanted
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::genesis::test_network;
    use crate::spec::test_spec;

    pub const T0: u64 = 2_000_000;

    pub struct World {
        pub ledger: Ledger,
        pub now: u64,
    }

    pub fn key(n: u8) -> Keypair {
        Keypair::from_seed([n; 32])
    }

    pub fn object(fill: u8) -> ObjectRef {
        ObjectRef { size: 1000, piece: 4096, pieces: vec![hex::encode([fill; 32])] }
    }

    impl World {
        pub fn new() -> World {
            World { ledger: Ledger::in_memory(test_network(4)), now: T0 }
        }

        pub fn hello(&self, device: &Keypair, account: &Keypair, role: &str, threads: u32) -> Body {
            Body::Hello {
                account: account.public_hex(),
                cert: account.certify(&self.ledger.network.id, &device.public()),
                role: role.into(),
                name: format!("{role}-{}", &device.public_hex()[..4]),
                threads,
                mesa: "26.04.1".into(),
                agent: "test".into(),
            }
        }

        /// Publish as `who`, introducing it first as a tool that is its own account.
        pub fn try_publish(&mut self, who: &Keypair, body: Body) -> Result<Arc<Event>, Reject> {
            if self.ledger.my_hello(&who.public()).is_none() && !matches!(body, Body::Hello { .. }) {
                let hello = self.hello(who, who, "tool", 1);
                self.ledger.publish(who, &hello, self.now)?;
            }
            self.ledger.publish(who, &body, self.now)
        }

        pub fn publish(&mut self, who: &Keypair, body: Body) -> Arc<Event> {
            self.try_publish(who, body).unwrap_or_else(|e| panic!("rejected: {e:?}"))
        }

        /// A node that is its own account.
        pub fn worker(&mut self, seed: u8, threads: u32) -> Keypair {
            let worker = key(seed);
            let hello = self.hello(&worker, &worker, "node", threads);
            self.publish(&worker, hello);
            worker
        }

        pub fn submit(&mut self, who: &Keypair, n: usize, replication: u32) -> Id {
            let mut spec = test_spec(n);
            spec.replication = replication;
            self.publish(who, Body::Submit { spec }).id
        }

        pub fn claim_seg(&mut self, worker: &Keypair, batch: &Id, idx: u32, seg: u32, run: u64) -> Arc<Event> {
            let expires = self.now + 600;
            self.publish(worker, Body::Claim { batch: hex::encode(batch), idx, seg, run, expires })
        }

        pub fn claim(&mut self, worker: &Keypair, batch: &Id, idx: u32, run: u64) -> Arc<Event> {
            self.claim_seg(worker, batch, idx, 0, run)
        }

        #[allow(clippy::too_many_arguments)]
        pub fn result_body(batch: &Id, idx: u32, seg: u32, run: u64, outcome: &str, out: u8, from: Option<u8>) -> Body {
            Body::TaskResult {
                batch: hex::encode(batch),
                idx,
                seg,
                run,
                outcome: outcome.into(),
                code: if outcome == "done" { "max_age".into() } else { String::new() },
                model: 100 * (seg as u64 + 1),
                out: hex::encode([out; 32]),
                from: from.map(|f| hex::encode([f; 32])).unwrap_or_default(),
                archive: object(out),
                checkpoint: (outcome == "checkpoint").then(|| object(out + 100)),
                wall_s: 100,
                threads: 2,
                detail: String::new(),
            }
        }

        pub fn result(
            &mut self,
            worker: &Keypair,
            batch: &Id,
            idx: u32,
            run: u64,
            outcome: &str,
            out: u8,
        ) -> Arc<Event> {
            self.publish(worker, Self::result_body(batch, idx, 0, run, outcome, out, None))
        }

        pub fn view(&self, batch: &Id, idx: u32) -> Value {
            let batch = &self.ledger.batches[batch];
            self.ledger.task_views(batch, None, idx as usize, 1, self.now)[0].clone()
        }

        pub fn state(&self, batch: &Id, idx: u32) -> &'static str {
            let view = self.view(batch, idx);
            TaskState::ALL.iter().map(|s| s.as_str()).find(|s| *s == view["state"]).unwrap()
        }

        pub fn counts(&self, batch: &Id) -> Value {
            self.ledger.batch_view(&self.ledger.batches[batch], self.now)["counts"].clone()
        }
    }

    fn invalid(result: Result<Arc<Event>, Reject>, fragment: &str) {
        match result {
            Err(Reject::Invalid(message)) => assert!(message.contains(fragment), "{message}"),
            other => panic!("expected an invalid event mentioning {fragment:?}, got {other:?}"),
        }
    }

    #[test]
    fn chains_must_be_gapless_unforked_and_ordered_in_time() {
        let mut w = World::new();
        let worker = key(5);
        let hello = |threads: u32| w.hello(&worker, &worker, "node", threads);
        let net = w.ledger.network.short.clone();
        let first = Event::create(&worker, &net, 1, None, T0, &hello(1));
        let first_id = Event::parse(&first, false).unwrap().id;
        let second = Event::create(&worker, &net, 2, Some(&first_id), T0 + 1, &hello(2));
        let fork = Event::create(&worker, &net, 2, Some(&first_id), T0 + 2, &hello(3));
        let second_id = Event::parse(&second, false).unwrap().id;
        let wrong_prev = Event::create(&worker, &net, 3, Some(&first_id), T0 + 2, &hello(4));
        let backwards = Event::create(&worker, &net, 3, Some(&second_id), T0, &hello(4));
        let future = Event::create(&worker, &net, 3, Some(&second_id), T0 + 5000, &hello(4));
        let other_net = Event::create(&key(6), "ffffffffffffffff", 1, None, T0, &w.hello(&key(6), &key(6), "node", 1));

        assert!(matches!(w.ledger.accept(&second, T0 + 5), Err(Reject::Retry(_))), "gap");
        assert!(matches!(w.ledger.accept(&first, T0 + 5), Ok(Accepted::New(_))));
        assert!(matches!(w.ledger.accept(&first, T0 + 5), Ok(Accepted::Duplicate)));
        assert!(matches!(w.ledger.accept(&second, T0 + 5), Ok(Accepted::New(_))));
        assert!(matches!(w.ledger.accept(&fork, T0 + 5), Err(Reject::Invalid(m)) if m.contains("different event")));
        assert!(matches!(w.ledger.accept(&wrong_prev, T0 + 5), Err(Reject::Invalid(m)) if m.contains("prev")));
        assert!(matches!(w.ledger.accept(&backwards, T0 + 5), Err(Reject::Invalid(m)) if m.contains("earlier")));
        assert!(matches!(w.ledger.accept(&future, T0 + 5), Err(Reject::Retry(m)) if m.contains("future")));
        assert!(
            matches!(w.ledger.accept(&other_net, T0 + 5), Err(Reject::Invalid(m)) if m.contains("different network"))
        );
        assert_eq!(w.ledger.len(), 2);
    }

    #[test]
    fn a_device_acts_for_an_account_only_with_that_accounts_signature() {
        let mut w = World::new();
        let (alice, mallory) = (key(10), key(11));
        let (laptop, desktop) = (key(30), key(31));

        // Nothing is accepted from a device that has not introduced itself.
        let spec = test_spec(6);
        let first = w.ledger.publish(&laptop, &Body::Submit { spec: spec.clone() }, w.now);
        invalid(first, "say hello");
        // Mallory cannot attach her device to Alice's account.
        let mut forged = w.hello(&laptop, &mallory, "tool", 1);
        if let Body::Hello { account, .. } = &mut forged {
            *account = alice.public_hex();
        }
        invalid(w.ledger.publish(&laptop, &forged, w.now), "did not authorise");

        for device in [&laptop, &desktop] {
            let hello = w.hello(device, &alice, "tool", 1);
            w.publish(device, hello);
        }
        let moved = w.hello(&laptop, &mallory, "tool", 1);
        invalid(w.try_publish(&laptop, moved), "another account");

        // Alice's devices are interchangeable; nobody else's will do.
        let batch = w.publish(&laptop, Body::Submit { spec }).id;
        assert_eq!(w.ledger.batches[&batch].owner, alice.public());
        invalid(w.try_publish(&mallory, Body::Cancel { batch: hex::encode(batch) }), "only the requester");
        w.publish(&desktop, Body::Cancel { batch: hex::encode(batch) });
        assert!(w.ledger.batches[&batch].cancelled);
        let account = w.ledger.account_view(&alice.public(), w.now);
        assert_eq!(account["devices"].as_array().unwrap().len(), 2);
        assert_eq!(account["batches"], 1);
    }

    #[test]
    fn a_model_goes_from_queued_to_running_to_done() {
        let mut w = World::new();
        let alice = key(10);
        let batch = w.submit(&alice, 6, 1);
        let worker = w.worker(20, 2);
        assert_eq!(w.state(&batch, 0), "queued");
        invalid(
            w.try_publish(&worker, World::result_body(&batch, 0, 0, 7, "done", 1, None)),
            "without a matching claim",
        );
        w.claim(&worker, &batch, 0, 7);
        assert_eq!(w.state(&batch, 0), "running");
        assert!(w.ledger.holds(&batch, 0, 0, &worker.public(), 7, w.now));
        w.now += 100;
        w.result(&worker, &batch, 0, 7, "done", 9);
        assert_eq!(w.state(&batch, 0), "done");
        assert!(!w.ledger.holds(&batch, 0, 0, &worker.public(), 7, w.now));

        let view = &w.ledger.task_views(&w.ledger.batches[&batch], Some("done"), 0, 10, w.now)[0];
        assert_eq!(view["code"], "max_age");
        assert_eq!(view["worker"], "node-2082");
        assert_eq!(view["set"]["controls.initial_mass"], "1.0d0");
        assert_eq!(view["verified"], false);
        assert_eq!(view["archives"][0]["object"]["pieces"][0], hex::encode([9; 32]));
        assert_eq!(
            w.counts(&batch),
            json!({"queued": 5, "running": 0, "done": 1, "timed_out": 0, "failed": 0, "cancelled": 0})
        );
        // 100 s on 2 threads, credited to the worker and charged to alice.
        assert_eq!(w.ledger.account_view(&worker.public(), w.now)["contributed_core_hours"], 200.0 / 3600.0);
        assert_eq!(w.ledger.account_view(&alice.public(), w.now)["consumed_core_hours"], 200.0 / 3600.0);
        assert_eq!(w.ledger.account_view(&alice.public(), w.now)["ratio"], 0.0);
    }

    #[test]
    fn events_out_of_range_are_refused() {
        let mut w = World::new();
        let alice = key(10);
        let batch = w.submit(&alice, 6, 1);
        let worker = w.worker(20, 2);
        let claim = |idx, seg, expires| Body::Claim { batch: hex::encode(batch), idx, seg, run: 1, expires };
        invalid(w.try_publish(&alice, claim(0, 0, T0 + 60)), "only nodes");
        invalid(w.try_publish(&worker, claim(6, 0, T0 + 60)), "out of range");
        invalid(w.try_publish(&worker, claim(0, 0, T0)), "out of range");
        invalid(w.try_publish(&worker, claim(0, 0, T0 + 100_000)), "out of range");
        invalid(w.try_publish(&worker, claim(0, 1, T0 + 60)), "out of range");
        invalid(
            w.try_publish(&worker, Body::Release { batch: hex::encode(batch), idx: 0, seg: 0, run: 1 }),
            "without a matching claim",
        );
        assert!(matches!(
            w.try_publish(
                &worker,
                Body::Claim { batch: hex::encode([7; 32]), idx: 0, seg: 0, run: 1, expires: T0 + 60 }
            ),
            Err(Reject::Retry(_))
        ));
        w.claim(&worker, &batch, 0, 1);
        let tweak = |change: &dyn Fn(&mut Body)| {
            let mut body = World::result_body(&batch, 0, 0, 1, "done", 1, None);
            change(&mut body);
            body
        };
        let cases: [&dyn Fn(&mut Body); 6] = [
            &|b| {
                if let Body::TaskResult { outcome, .. } = b {
                    *outcome = "great".into()
                }
            },
            &|b| {
                if let Body::TaskResult { wall_s, .. } = b {
                    *wall_s = 1_000_000
                }
            },
            &|b| {
                if let Body::TaskResult { archive, .. } = b {
                    archive.pieces.clear()
                }
            },
            &|b| {
                if let Body::TaskResult { archive, .. } = b {
                    archive.size = u64::MAX
                }
            },
            &|b| {
                if let Body::TaskResult { from, .. } = b {
                    *from = hex::encode([1; 32])
                }
            },
            &|b| {
                if let Body::TaskResult { checkpoint, .. } = b {
                    *checkpoint = Some(object(3))
                }
            },
        ];
        for case in cases {
            invalid(w.try_publish(&worker, tweak(case)), "malformed result");
        }
        // This batch is not split into segments, so nothing may checkpoint.
        invalid(w.try_publish(&worker, World::result_body(&batch, 0, 0, 1, "checkpoint", 1, None)), "malformed result");
    }

    #[test]
    fn when_two_workers_claim_one_model_the_earlier_claim_holds() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 6, 1);
        let (a, b) = (w.worker(20, 1), w.worker(21, 1));
        w.claim(&a, &batch, 3, 1);
        w.now += 2;
        w.claim(&b, &batch, 3, 2);
        assert!(w.ledger.holds(&batch, 3, 0, &a.public(), 1, w.now));
        assert!(!w.ledger.holds(&batch, 3, 0, &b.public(), 2, w.now));
        // When the holder gives the model back, the other claim takes over.
        w.publish(&a, Body::Release { batch: hex::encode(batch), idx: 3, seg: 0, run: 1 });
        assert!(w.ledger.holds(&batch, 3, 0, &b.public(), 2, w.now));
    }

    #[test]
    fn nodes_that_receive_events_in_different_orders_agree() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 6, 2);
        let workers = [w.worker(20, 1), w.worker(21, 2), w.worker(22, 4)];
        for (i, worker) in workers.iter().enumerate() {
            w.claim(worker, &batch, 0, i as u64);
            w.claim(worker, &batch, 1, 10 + i as u64);
        }
        w.now += 50;
        w.result(&workers[0], &batch, 0, 0, "done", 1);
        w.result(&workers[1], &batch, 0, 1, "done", 2);
        w.result(&workers[2], &batch, 0, 2, "done", 2);
        w.result(&workers[2], &batch, 1, 12, "failed", 0);
        w.publish(&workers[1], Body::Release { batch: hex::encode(batch), idx: 1, seg: 0, run: 11 });

        // Replay into a second node author by author, in reverse author
        // order, retrying whatever is not acceptable yet.
        let mut other = Ledger::in_memory(w.ledger.network.clone());
        let mut pending = w.ledger.missing_for(&HashMap::new(), usize::MAX, usize::MAX);
        pending.sort_by(|x, y| y.a.cmp(&x.a));
        let mut rounds = 0;
        while !pending.is_empty() {
            pending.retain(|envelope| match other.accept(envelope, w.now) {
                Ok(_) => false,
                Err(Reject::Retry(_)) => true,
                Err(Reject::Invalid(reason)) => panic!("{reason}"),
            });
            rounds += 1;
            assert!(rounds < 50, "replay does not converge");
        }
        assert!(rounds > 1, "the test should exercise retries");
        assert_eq!(other.len(), w.ledger.len());
        let views = |ledger: &Ledger| {
            let batch = &ledger.batches[&batch];
            (
                ledger.batch_view(batch, w.now),
                ledger.task_views(batch, None, 0, 10, w.now),
                ledger.status_view(w.now),
                ledger.wanted_pieces(w.now),
            )
        };
        assert_eq!(views(&other), views(&w.ledger));
        assert_eq!(other.heads(), w.ledger.heads());
    }

    #[test]
    fn a_silent_worker_loses_its_model_and_repeat_offences_fail_it() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 6, 1);
        let workers = [w.worker(20, 1), w.worker(21, 1), w.worker(22, 1)];
        w.claim(&workers[0], &batch, 0, 1);
        // Renewing keeps the model.
        w.now += 500;
        w.claim(&workers[0], &batch, 0, 1);
        w.now += 500;
        assert_eq!(w.state(&batch, 0), "running");
        w.now += 200;
        assert_eq!(w.state(&batch, 0), "queued");
        for worker in &workers[1..] {
            w.claim(worker, &batch, 0, 1);
            w.now += 601;
        }
        assert_eq!(w.state(&batch, 0), "failed");
        let view = w.view(&batch, 0);
        assert!(view["detail"].as_str().unwrap().contains("abandoned"));
        assert_eq!(view["attempts"], 3);
        // A result that turns up late still counts.
        w.result(&workers[2], &batch, 0, 1, "done", 5);
        assert_eq!(w.state(&batch, 0), "done");
    }

    #[test]
    fn replication_needs_agreeing_results_from_different_accounts() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 6, 2);
        let workers = [w.worker(20, 1), w.worker(21, 1), w.worker(22, 1)];
        let me = |i: usize| workers[i].public();

        // Two workers may hold the model at once; a third may not.
        for (i, worker) in workers.iter().enumerate() {
            w.claim(worker, &batch, 0, i as u64);
            w.now += 1;
        }
        assert!(w.ledger.holds(&batch, 0, 0, &me(0), 0, w.now) && w.ledger.holds(&batch, 0, 0, &me(1), 1, w.now));
        assert!(!w.ledger.holds(&batch, 0, 0, &me(2), 2, w.now));
        w.publish(&workers[2], Body::Release { batch: hex::encode(batch), idx: 0, seg: 0, run: 2 });

        w.result(&workers[0], &batch, 0, 0, "done", 1);
        assert_eq!(w.state(&batch, 0), "running");
        // The first worker cannot confirm its own result...
        assert!(!(0..40).any(|_| w.ledger.pick(&me(0), w.now, None) == Some((batch, 0, 0))));
        // ...and neither can another node of the same account.
        let sibling = key(40);
        let hello = w.hello(&sibling, &workers[0], "node", 1);
        w.publish(&sibling, hello);
        assert!(!(0..40).any(|_| w.ledger.pick(&sibling.public(), w.now, None) == Some((batch, 0, 0))));
        w.claim(&sibling, &batch, 0, 9);
        w.result(&sibling, &batch, 0, 9, "done", 1);
        assert_eq!(w.view(&batch, 0)["agreeing_results"], 1);
        // A different answer does not settle it either...
        w.result(&workers[1], &batch, 0, 1, "done", 2);
        assert_eq!(w.state(&batch, 0), "queued");
        // ...so a third account breaks the tie.
        w.claim(&workers[2], &batch, 0, 3);
        w.result(&workers[2], &batch, 0, 3, "done", 2);
        assert_eq!(w.state(&batch, 0), "done");
        let view = w.view(&batch, 0);
        assert_eq!(view["out"], hex::encode([2; 32]));
        assert_eq!(view["verified"], true);
    }

    #[test]
    fn a_long_model_advances_through_checkpointed_segments() {
        let mut w = World::new();
        let mut spec = test_spec(6);
        spec.checkpoint_every = 100;
        spec.replication = 2;
        let batch = w.publish(&key(10), Body::Submit { spec }).id;
        let (a, b, c) = (w.worker(20, 1), w.worker(21, 1), w.worker(22, 1));
        let hex_batch = hex::encode(batch);

        // Segment 0: both workers reach the same checkpoint.
        for (worker, run) in [(&a, 1), (&b, 2)] {
            assert_eq!(w.ledger.pick(&worker.public(), w.now, None).map(|p| p.2), Some(0));
            w.claim(worker, &batch, 0, run);
        }
        // A claim on the next segment is recorded but holds nothing yet.
        w.claim_seg(&c, &batch, 0, 1, 3);
        assert!(!w.ledger.holds(&batch, 0, 1, &c.public(), 3, w.now));
        w.publish(&a, World::result_body(&batch, 0, 0, 1, "checkpoint", 5, None));
        assert_eq!(w.view(&batch, 0)["seg"], 0);
        w.now += 1;
        w.publish(&b, World::result_body(&batch, 0, 0, 2, "checkpoint", 5, None));

        // Now segment 1 is open, starting from the agreed checkpoint.
        let view = w.view(&batch, 0);
        assert_eq!(
            (view["state"].as_str(), view["seg"].as_u64(), view["model"].as_u64()),
            (Some("running"), Some(1), Some(100))
        );
        assert!(w.ledger.holds(&batch, 0, 1, &c.public(), 3, w.now));
        let start = w.ledger.segment_start(&batch, 0, w.now).unwrap();
        assert_eq!(start.seg, 1);
        // Both agreeing workers' checkpoints are on offer, the earlier first.
        assert_eq!(start.from.len(), 2);
        let first = &start.from[0];
        assert_eq!((first.out.clone(), first.model, &first.object), (hex::encode([5; 32]), 100, &object(105)));
        assert_eq!((first.producer, start.from[1].producer), (a.public(), b.public()));
        let wanted = w.ledger.wanted_pieces(w.now);
        assert!(wanted.contains_key(&object(105).pieces[0]), "the newest checkpoint is kept");
        assert!(wanted.contains_key(&object(5).pieces[0]), "and so is the first segment's output");

        // A result that started somewhere else does not count.
        w.publish(&c, World::result_body(&batch, 0, 1, 3, "done", 7, Some(99)));
        assert_eq!(w.view(&batch, 0)["agreeing_results"], 0);
        // Segment 1 ends the model once two accounts agree on it.
        w.claim_seg(&a, &batch, 0, 1, 4);
        w.claim_seg(&b, &batch, 0, 1, 5);
        w.publish(&a, World::result_body(&batch, 0, 1, 4, "done", 8, Some(5)));
        assert_eq!(w.state(&batch, 0), "running");
        w.publish(&b, World::result_body(&batch, 0, 1, 5, "done", 8, Some(5)));
        let view = w.view(&batch, 0);
        assert_eq!((view["state"].as_str(), view["verified"].as_bool()), (Some("done"), Some(true)));
        assert_eq!(view["archives"].as_array().unwrap().len(), 2);
        assert_eq!((view["wall_s"].as_u64(), view["model"].as_u64()), (Some(200), Some(200)));

        // Finished: the checkpoint can go, both segments' outputs stay.
        let wanted = w.ledger.wanted_pieces(w.now);
        assert!(!wanted.contains_key(&object(105).pieces[0]));
        assert!(wanted.contains_key(&object(5).pieces[0]) && wanted.contains_key(&object(8).pieces[0]));
        assert!(!wanted.contains_key(&object(7).pieces[0]), "the stray result is not kept");
        w.publish(&key(10), Body::ReleaseResults { batch: hex_batch });
        assert!(w.ledger.wanted_pieces(w.now).is_empty());
    }

    #[test]
    fn the_requester_with_least_recent_net_use_goes_first() {
        let mut w = World::new();
        let (alice, bob) = (key(10), key(11));
        let big = w.submit(&alice, 40, 1);
        let worker = w.worker(20, 4);
        for run in 0..10 {
            let (batch, idx, _) = w.ledger.pick(&worker.public(), w.now, None).unwrap();
            w.claim(&worker, &batch, idx, run);
            w.now += 100;
            w.result(&worker, &batch, idx, run, "done", 1);
        }
        w.now += 10;
        let small = w.submit(&bob, 4, 1);
        for run in 100..104 {
            let (batch, idx, _) = w.ledger.pick(&worker.public(), w.now, None).unwrap();
            assert_eq!(batch, small, "the newcomer is served first");
            w.claim(&worker, &batch, idx, run);
            w.result(&worker, &batch, idx, run, "done", 1);
        }
        assert_eq!(w.ledger.pick(&worker.public(), w.now, None).unwrap().0, big);
        // Long ago is forgiven: after many half-lives nothing is left of it.
        assert!(w.ledger.net_usage(&alice.public(), w.now) > 1000.0);
        assert!(w.ledger.net_usage(&alice.public(), w.now + 30 * 86400) < 1e-3);
    }

    #[test]
    fn running_models_count_against_their_requester_so_claims_spread() {
        let mut w = World::new();
        let a = w.submit(&key(10), 20, 1);
        w.now += 1;
        let b = w.submit(&key(11), 20, 1);
        let mut served = Vec::new();
        for seed in 20..28 {
            let worker = w.worker(seed, 1);
            let (batch, idx, _) = w.ledger.pick(&worker.public(), w.now, None).unwrap();
            w.claim(&worker, &batch, idx, 1);
            served.push(batch);
        }
        assert_eq!(served.iter().filter(|x| **x == a).count(), 4);
        assert_eq!(served.iter().filter(|x| **x == b).count(), 4);
    }

    #[test]
    fn contributing_compute_moves_a_requester_up_the_queue() {
        let mut w = World::new();
        let (alice, bob, carol) = (key(10), key(11), key(12));
        // Bob's node works on Carol's batch, crediting Bob's account.
        let bobs_node = key(30);
        let hello = w.hello(&bobs_node, &bob, "node", 4);
        w.publish(&bobs_node, hello);
        let carols = w.submit(&carol, 4, 1);
        w.claim(&bobs_node, &carols, 0, 1);
        w.now += 100;
        w.result(&bobs_node, &carols, 0, 1, "done", 1);
        assert_eq!(w.ledger.account_view(&bob.public(), w.now)["runs_done"], 1);

        // Alice submitted first, but Bob has given more than he has taken.
        let alices = w.submit(&alice, 4, 1);
        w.now += 1;
        let bobs_laptop = key(31);
        let hello = w.hello(&bobs_laptop, &bob, "tool", 1);
        w.publish(&bobs_laptop, hello);
        let bobs = w.submit(&bobs_laptop, 4, 1);
        let worker = w.worker(20, 1);
        let mut order = Vec::new();
        for run in 0..3 {
            let (batch, idx, _) = w.ledger.pick(&worker.public(), w.now, None).unwrap();
            w.claim(&worker, &batch, idx, run);
            w.result(&worker, &batch, idx, run, "done", 1);
            order.push(batch);
        }
        assert_eq!(order[0], bobs);
        assert!(order.contains(&alices) || order.iter().all(|b| *b == bobs));
        assert_ne!(order[0], carols);
    }

    #[test]
    fn cancelling_stops_everything_unfinished() {
        let mut w = World::new();
        let alice = key(10);
        let batch = w.submit(&alice, 6, 1);
        let worker = w.worker(20, 1);
        w.claim(&worker, &batch, 0, 1);
        w.result(&worker, &batch, 0, 1, "done", 1);
        w.claim(&worker, &batch, 1, 2);
        w.publish(&alice, Body::Cancel { batch: hex::encode(batch) });
        assert!(!w.ledger.holds(&batch, 1, 0, &worker.public(), 2, w.now));
        assert!(w.ledger.pick(&worker.public(), w.now, None).is_none());
        assert_eq!(w.counts(&batch)["cancelled"], 5);
        assert_eq!(w.counts(&batch)["done"], 1);
        assert_eq!(w.ledger.batch_view(&w.ledger.batches[&batch], w.now)["state"], "cancelled");
    }

    #[test]
    fn a_worker_short_of_time_skips_batches_that_would_not_fit() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 6, 1);
        let worker = w.worker(20, 1);
        assert!(w.ledger.pick(&worker.public(), w.now, Some(600)).is_none());
        assert_eq!(w.ledger.pick(&worker.public(), w.now, Some(7200)).unwrap().0, batch);
    }

    #[test]
    fn picking_skips_finished_and_held_models() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 30, 1);
        let (a, b) = (w.worker(20, 1), w.worker(21, 1));
        let mut seen = HashSet::new();
        for run in 0..30u64 {
            let worker = if run % 2 == 0 { &a } else { &b };
            let (_, idx, _) = w.ledger.pick(&worker.public(), w.now, None).unwrap();
            assert!(seen.insert(idx), "model {idx} was handed out twice");
            w.claim(worker, &batch, idx, run);
            if run % 3 != 0 {
                w.result(worker, &batch, idx, run, "done", 1);
            }
        }
        assert!(w.ledger.pick(&a.public(), w.now, None).is_none());
        assert_eq!(w.counts(&batch)["running"], 10);
    }

    #[test]
    fn collected_and_old_results_are_no_longer_wanted() {
        let mut w = World::new();
        let alice = key(10);
        let (one, two) = (w.submit(&alice, 6, 1), w.submit(&alice, 5, 1));
        let worker = w.worker(20, 1);
        w.claim(&worker, &one, 0, 1);
        w.result(&worker, &one, 0, 1, "done", 1);
        w.claim(&worker, &two, 0, 2);
        w.result(&worker, &two, 0, 2, "done", 2);
        let wanted = w.ledger.wanted_pieces(w.now);
        let piece = |fill: u8| object(fill).pieces[0].clone();
        assert_eq!(wanted[&piece(1)], WantedPiece { size: 1000, producer: worker.public() });
        assert_eq!(wanted.len(), 2);
        w.publish(&alice, Body::ReleaseResults { batch: hex::encode(one) });
        assert_eq!(w.ledger.wanted_pieces(w.now).keys().collect::<Vec<_>>(), [&piece(2)]);
        assert!(w.ledger.wanted_pieces(w.now + 15 * 86400).is_empty(), "uncollected results expire");
    }

    #[test]
    fn a_starting_file_is_kept_while_the_batch_has_work_left() {
        let mut w = World::new();
        let alice = key(10);
        let mut spec = test_spec(4);
        spec.start = Some(crate::spec::StartFile { kind: "model".into(), object: object(77) });
        let batch = w.publish(&alice, Body::Submit { spec }).id;
        let laptop = w.ledger.batches[&batch].author;
        let piece = object(77).pieces[0].clone();
        assert_eq!(w.ledger.wanted_pieces(w.now)[&piece].producer, laptop);
        let worker = w.worker(20, 1);
        for idx in 0..4 {
            w.claim(&worker, &batch, idx, idx as u64);
            w.result(&worker, &batch, idx, idx as u64, "done", 1);
        }
        assert!(!w.ledger.wanted_pieces(w.now).contains_key(&piece));
    }

    #[test]
    fn the_log_survives_a_restart_and_a_torn_last_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.jsonl");
        let network = test_network(4);
        let mut w = World { ledger: Ledger::open(&path, network.clone()).unwrap(), now: T0 };
        let batch = w.submit(&key(10), 6, 1);
        let worker = w.worker(20, 1);
        w.claim(&worker, &batch, 2, 1);
        let events = w.ledger.len();
        drop(w);

        // A crash in the middle of a write leaves half a line behind.
        let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"a\":\"12").unwrap();
        drop(file);
        let mut w = World { ledger: Ledger::open(&path, network.clone()).unwrap(), now: T0 };
        assert_eq!(w.ledger.len(), events);
        assert_eq!(w.state(&batch, 2), "running");
        w.result(&worker, &batch, 2, 1, "done", 1);
        drop(w);
        let w = World { ledger: Ledger::open(&path, network).unwrap(), now: T0 };
        assert_eq!(w.ledger.len(), events + 1);
        assert_eq!(w.state(&batch, 2), "done");
    }

    #[test]
    fn sync_batches_respect_limits_and_keep_each_authors_order() {
        let mut w = World::new();
        let batch = w.submit(&key(10), 6, 1);
        let worker = w.worker(20, 1);
        for idx in 0..6 {
            w.claim(&worker, &batch, idx, idx as u64);
        }
        let total = w.ledger.len();
        let mut other = Ledger::in_memory(w.ledger.network.clone());
        let mut rounds = 0;
        while other.len() < total {
            let heads: HashMap<String, u64> = other.heads().into_iter().collect();
            let part = w.ledger.missing_for(&heads, 3, usize::MAX);
            assert!(!part.is_empty() && part.len() <= 3);
            for result in other.accept_many(&part, w.now) {
                assert!(matches!(result, Ok(Accepted::New(_))), "{result:?}");
            }
            rounds += 1;
        }
        assert_eq!(rounds, total.div_ceil(3));
        let nothing = w.ledger.missing_for(&other.heads().into_iter().collect(), 100, usize::MAX);
        assert!(nothing.is_empty());
        let one = w.ledger.missing_for(&HashMap::new(), 100, 1);
        assert_eq!(one.len(), 1, "a byte limit still lets one event through");
    }
}
