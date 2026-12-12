//! The work loop: claim a model (or the next segment of one), run MESA,
//! publish the result, repeat.
//!
//! There is nobody to ask for work. Each worker reads the shared ledger,
//! applies the same fair-share rule as everyone else, and publishes a claim.
//! If another node claimed the same model at the same moment, the earlier
//! claim holds and the other worker lets go.

use crate::crypto::Id;
use crate::event::Body;
use crate::node::{log, now, Node, AGENT};
use crate::runner::{self, RunEnd, RunnerConfig};
use crate::spec::{BatchSpec, RunPlan, RESTART_PHOTO, START_MODEL};
use crate::store::ObjectRef;
use crate::sync;
use anyhow::{bail, Result};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct WorkOptions {
    pub slots: usize,
    pub exit_when_idle: Option<Duration>,
    pub max_tasks: Option<u64>,
    pub max_runtime: Option<Duration>,
    pub name: String,
}

pub struct WorkState {
    pub started: Instant,
    pub taken: AtomicU64,
    pub finished: AtomicU64,
}

struct Claimed {
    batch: Id,
    idx: u32,
    seg: u32,
    run: u64,
}

fn duration(seconds: f64) -> String {
    let s = seconds as u64;
    match s {
        0..=59 => format!("{s}s"),
        60..=3599 => format!("{}m{:02}s", s / 60, s % 60),
        _ => format!("{}h{:02}m", s / 3600, s % 3600 / 60),
    }
}

/// Choose a segment and claim it in one step, so two slots of this node
/// cannot choose the same one.
fn claim_next(node: &Node, time_left: Option<u64>) -> Result<Option<Claimed>> {
    let mut ledger = node.ledger.lock().unwrap();
    let Some((batch, idx, seg)) = ledger.pick(&node.id, now(), time_left) else {
        return Ok(None);
    };
    let run: u64 = rand::random();
    let expires = now() + ledger.network.genesis.lease_s as u64;
    let body = Body::Claim { batch: hex::encode(batch), idx, seg, run, expires };
    ledger.publish(&node.key, &body, now()).map_err(|e| anyhow::anyhow!("claim refused: {e:?}"))?;
    drop(ledger);
    node.wake_sync.notify_one();
    Ok(Some(Claimed { batch, idx, seg, run }))
}

fn release(node: &Node, claim: &Claimed) {
    let body = Body::Release { batch: hex::encode(claim.batch), idx: claim.idx, seg: claim.seg, run: claim.run };
    if let Err(error) = node.publish(body) {
        log(format!("could not give a model back: {error:#}"));
    }
}

/// What a run starts from, fetched and laid out in its directory.
struct Prepared {
    plan: RunPlan,
    /// Output digest of the checkpoint the run continues, if any.
    from: String,
}

/// Fetch the checkpoint or starting file a segment needs and put it where
/// MESA will find it.
async fn prepare(node: &Arc<Node>, spec: &BatchSpec, claim: &Claimed, run_dir: &Path) -> Result<Prepared> {
    let start = node.ledger.lock().unwrap().segment_start(&claim.batch, claim.idx, now());
    let Some(start) = start.filter(|s| s.seg == claim.seg) else {
        bail!("the model has moved on");
    };
    runner::fresh_dir(run_dir)?;
    let scratch = run_dir.with_extension("start");
    let place = |object: ObjectRef, dest: PathBuf| {
        let node = node.clone();
        tokio::task::spawn_blocking(move || node.store.assemble(&object, &dest))
    };
    if claim.seg > 0 {
        // Every worker that agreed on the last segment left a checkpoint.
        // They stand for the same model; taking one at random means a
        // doctored checkpoint does not reach every worker of this segment.
        if start.from.is_empty() {
            bail!("the last segment left no checkpoint");
        }
        let chosen = &start.from[(claim.run % start.from.len() as u64) as usize];
        sync::ensure_object(node, &chosen.object, Some(chosen.producer)).await?;
        place(chosen.object.clone(), scratch.clone()).await??;
        let unpacked = runner::unpack_checkpoint(&scratch, run_dir);
        let _ = std::fs::remove_file(&scratch);
        unpacked?;
        return Ok(Prepared { plan: spec.plan(claim.idx, claim.seg, chosen.model), from: chosen.out.clone() });
    }
    let mut begins_at = 0;
    if let Some(file) = &spec.start {
        sync::ensure_object(node, &file.object, None).await?;
        let name = if file.kind == "photo" { RESTART_PHOTO } else { START_MODEL };
        place(file.object.clone(), run_dir.join(name)).await??;
        if file.kind == "photo" {
            begins_at = runner::photo_model_number(&run_dir.join(name)).unwrap_or(0);
        }
    }
    Ok(Prepared { plan: spec.plan(claim.idx, 0, begins_at), from: String::new() })
}

/// Run one claimed segment. `Ok(true)` if a result was published.
async fn run_claimed(
    node: &Arc<Node>,
    cfg: &RunnerConfig,
    opts: &WorkOptions,
    slot: usize,
    claim: &Claimed,
) -> Result<bool> {
    let batch_hex = hex::encode(claim.batch);
    let part = if claim.seg > 0 { format!(" segment {}", claim.seg) } else { String::new() };
    let label = format!("batch {} model {}{part}", &batch_hex[..10], claim.idx);
    let holds = || node.ledger.lock().unwrap().holds(&claim.batch, claim.idx, claim.seg, &node.id, claim.run, now());

    // Give a competing claim time to arrive before spending any CPU.
    tokio::time::sleep(node.opts.settle).await;
    if node.stopping() {
        release(node, claim);
        return Ok(false);
    }
    if !holds() {
        log(format!("{label}: not ours after all (another node claimed it first, or it was cancelled); letting go"));
        release(node, claim);
        return Ok(false);
    }
    let (spec, lease, mesa_version) = {
        let ledger = node.ledger.lock().unwrap();
        let genesis = &ledger.network.genesis;
        (ledger.batches[&claim.batch].spec.clone(), genesis.lease_s as u64, genesis.mesa_version.clone())
    };
    let set: std::collections::BTreeMap<String, String> = spec
        .varied(claim.idx)
        .into_iter()
        .map(|(var, token)| (format!("{}.{}", var.ns, var.name), token.to_string()))
        .collect();
    let max_wall = spec.max_wall_s as u64;
    let run_dir = cfg.runs_dir.join(format!("slot-{slot}"));
    let prepared = match prepare(node, &spec, claim, &run_dir).await {
        Ok(prepared) => prepared,
        Err(error) => {
            // Usually the data has not reached a node we can see yet.
            log(format!("{label}: cannot start ({error}); handing it back"));
            release(node, claim);
            let _ = std::fs::remove_dir_all(&run_dir);
            tokio::time::sleep(node.opts.sync_interval * 4).await;
            return Ok(false);
        }
    };
    let inlist = spec.render_inlist(claim.idx, &prepared.plan);
    let until = prepared.plan.stop_at.map(|n| format!(", to model {n}")).unwrap_or_default();
    log(format!("{label}: starting (limit {}{until})", duration(max_wall as f64)));

    let mut renewed = Instant::now();
    let mut lost = false;
    let finished = runner::run_star(cfg, &run_dir, &inlist, Duration::from_secs(max_wall), || {
        if node.stopping() {
            return false;
        }
        if !holds() {
            lost = true;
            return false;
        }
        if renewed.elapsed() > Duration::from_secs(lease / 3) {
            renewed = Instant::now();
            let expires = now() + lease;
            let body =
                Body::Claim { batch: batch_hex.clone(), idx: claim.idx, seg: claim.seg, run: claim.run, expires };
            if let Err(error) = node.publish(body) {
                log(format!("{label}: could not renew the claim: {error:#}"));
            }
        }
        true
    })
    .await?;

    let reached = runner::model_reached(&run_dir).unwrap_or(0);
    let (mut outcome, code, mut detail) = match &finished.end {
        RunEnd::Stopped => {
            if lost {
                log(format!("{label}: no longer ours (cancelled, finished elsewhere, or claimed earlier); stopped"));
            } else {
                log(format!("{label}: shutting down; handing the model back"));
            }
            release(node, claim);
            let _ = std::fs::remove_dir_all(&run_dir);
            return Ok(false);
        }
        RunEnd::Done { code } if spec.is_segment_end(claim.idx, code, reached) => {
            ("checkpoint", code.clone(), String::new())
        }
        RunEnd::Done { code } => ("done", code.clone(), String::new()),
        RunEnd::TimedOut => ("timed_out", String::new(), String::new()),
        RunEnd::Failed { detail } => ("failed", String::new(), detail.clone()),
    };
    let wall_s = finished.wall_s.round() as u32;
    let (store, dir) = (node.clone(), run_dir.clone());
    let mut checkpoint = None;
    if outcome == "checkpoint" {
        match tokio::task::spawn_blocking(move || runner::package_checkpoint(&dir, &store.store)).await? {
            Ok(object) => checkpoint = Some(object),
            Err(error) => (outcome, detail) = ("failed", format!("{error}")),
        }
    }
    let meta = json!({
        "batch": batch_hex, "idx": claim.idx, "segment": claim.seg, "set": set, "outcome": outcome,
        "termination_code": code, "model_number": reached,
        "wall_seconds": wall_s, "threads": cfg.threads, "worker": opts.name,
        "worker_id": hex::encode(node.id), "agent": AGENT,
        "mesa_version": mesa_version,
    });
    let (store, dir) = (node.clone(), run_dir.clone());
    let packed = tokio::task::spawn_blocking(move || runner::package(&dir, &meta, &store.store)).await??;
    let _ = std::fs::remove_dir_all(&run_dir);
    let made: Vec<ObjectRef> = std::iter::once(packed.archive.clone()).chain(checkpoint.clone()).collect();
    let published = node.publish(Body::TaskResult {
        batch: batch_hex,
        idx: claim.idx,
        seg: claim.seg,
        run: claim.run,
        outcome: outcome.into(),
        code: code.clone(),
        model: reached.min(i32::MAX as u64),
        out: packed.out,
        from: prepared.from,
        archive: packed.archive,
        checkpoint,
        wall_s: wall_s.min(max_wall as u32 + 3600),
        threads: cfg.threads,
        detail: detail.clone(),
    });
    // From here on the ledger decides how long the data is kept.
    for object in &made {
        node.store.release(object);
    }
    published?;
    let summary = match outcome {
        "done" => code,
        "checkpoint" => format!("reached model {reached}; another volunteer can carry on"),
        "timed_out" => "time limit".to_string(),
        _ => detail,
    };
    log(format!("{label}: {outcome} ({summary}) after {}", duration(finished.wall_s)));
    if outcome == "failed" {
        // MESA gave up without saying why. If the reference model still
        // runs, the fault is the model's; if not, this machine is broken
        // and must stop taking work.
        runner::selftest(cfg).await?;
    }
    Ok(true)
}

/// One worker slot. Returns when asked to stop or when its limits are reached.
pub async fn slot(
    node: Arc<Node>,
    cfg: Arc<RunnerConfig>,
    opts: Arc<WorkOptions>,
    state: Arc<WorkState>,
    slot: usize,
) -> Result<()> {
    let mut idle_since = Instant::now();
    let mut waiting_for_room = false;
    loop {
        if node.stopping() {
            return Ok(());
        }
        let time_left = opts.max_runtime.map(|limit| limit.saturating_sub(state.started.elapsed()).as_secs());
        if time_left.is_some_and(|left| left < 60) {
            log(format!("slot {slot}: run-time limit reached"));
            return Ok(());
        }
        if opts.max_tasks.is_some_and(|max| state.taken.load(Ordering::SeqCst) >= max) {
            return Ok(());
        }
        // Results stay here until other nodes have copies; with no room
        // for another, wait for them rather than compute something that
        // cannot be kept.
        if !node.store.has_room() {
            if !waiting_for_room {
                log(format!("slot {slot}: storage is full; waiting for other nodes to take over stored results"));
                waiting_for_room = true;
            }
            tokio::time::sleep(node.opts.store_interval).await;
            continue;
        }
        waiting_for_room = false;
        let Some(claim) = claim_next(&node, time_left)? else {
            if opts.exit_when_idle.is_some_and(|limit| idle_since.elapsed() >= limit) {
                log(format!("slot {slot}: no work for {}; stopping", duration(idle_since.elapsed().as_secs_f64())));
                return Ok(());
            }
            let nap = opts
                .exit_when_idle
                .map_or(node.opts.sync_interval, |limit| limit.min(node.opts.sync_interval))
                .max(Duration::from_millis(100));
            tokio::select! {
                _ = node.news.notified() => {}
                _ = tokio::time::sleep(nap) => {}
            }
            continue;
        };
        state.taken.fetch_add(1, Ordering::SeqCst);
        match run_claimed(&node, &cfg, &opts, slot, &claim).await {
            Ok(true) => {
                state.finished.fetch_add(1, Ordering::SeqCst);
            }
            Ok(false) => {
                state.taken.fetch_sub(1, Ordering::SeqCst);
            }
            Err(error) => {
                release(&node, &claim);
                bail!("slot {slot} cannot run models: {error:#}");
            }
        }
        idle_since = Instant::now();
    }
}
