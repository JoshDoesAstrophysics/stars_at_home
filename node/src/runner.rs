//! Run one MESA model in its own directory and package what it produced.

use crate::spec::{RESTART_PHOTO, SEGMENT_PHOTO};
use crate::store::{ObjectRef, PieceStore};
use anyhow::{bail, Context, Result};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

pub const ARCHIVE_MEMBERS: [&str; 5] = ["LOGS", "final.mod", "inlist", "star.log", "task.json"];
const LOG_TAIL_BYTES: u64 = 64 * 1024;

#[derive(Clone, Debug)]
pub struct RunnerConfig {
    pub mesa_dir: PathBuf,
    pub star_exe: PathBuf,
    pub caches_dir: PathBuf,
    pub runs_dir: PathBuf,
    pub threads: u32,
    /// off, auto or require; see `sandbox`.
    pub sandbox: String,
    /// A run directory larger than this ends the model.
    pub max_run_bytes: u64,
}

#[derive(Debug, PartialEq)]
pub enum RunEnd {
    /// MESA stopped by itself and said why.
    Done {
        code: String,
    },
    TimedOut,
    /// MESA ended without a termination code, or broke a limit.
    Failed {
        detail: String,
    },
    /// We were told to stop.
    Stopped,
}

#[derive(Debug)]
pub struct Finished {
    pub end: RunEnd,
    pub wall_s: f64,
    pub sandbox: String,
}

pub struct Packaged {
    pub archive: ObjectRef,
    pub out: String,
}

/// What travels from one segment to the next besides the photo: the logs
/// MESA appends to, so the next worker's output continues the same files.
const CARRIED_LOGS: [&str; 2] = ["LOGS/history.data", "LOGS/profiles.index"];
/// A checkpoint larger than this is not unpacked.
const MAX_CHECKPOINT_BYTES: u64 = 4 << 30;

fn dir_size(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.file_type() {
            Ok(kind) if kind.is_dir() => dir_size(&entry.path()),
            Ok(kind) if kind.is_file() => entry.metadata().map_or(0, |m| m.len()),
            _ => 0,
        })
        .sum()
}

fn read_tail(path: &Path, bytes: u64) -> String {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut file) = std::fs::File::open(path) else {
        return String::new();
    };
    let len = file.metadata().map_or(0, |m| m.len());
    let _ = file.seek(SeekFrom::Start(len.saturating_sub(bytes)));
    let mut buffer = Vec::new();
    let _ = file.read_to_end(&mut buffer);
    String::from_utf8_lossy(&buffer).into_owned()
}

fn termination_code(log: &str) -> Option<String> {
    log.lines().rev().find_map(|line| {
        let rest = line.trim_start().strip_prefix("termination code:")?;
        let code = rest.split_whitespace().next()?;
        let plain = code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        (plain && code.len() <= 100).then(|| code.to_string())
    })
}

/// The last few lines of the log, safe to publish: ASCII only, with this
/// machine's directories replaced by placeholders.
fn failure_detail(cfg: &RunnerConfig, run_dir: &Path, log: &str, exit: &str) -> String {
    let scrubbed = scrub_paths(cfg, run_dir, log);
    let lines: Vec<&str> = scrubbed.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
    let tail = lines[lines.len().saturating_sub(4)..].join(" | ");
    let text: String = format!("MESA ended without a termination code ({exit}): {tail}")
        .chars()
        .map(|c| if c.is_ascii() && !c.is_ascii_control() { c } else { '?' })
        .collect();
    text.chars().take(500).collect()
}

fn scrub_paths(cfg: &RunnerConfig, run_dir: &Path, text: &str) -> String {
    let mut text = text.to_string();
    let star_dir = cfg.star_exe.parent().unwrap_or(Path::new("/nonexistent"));
    let places = [
        (run_dir, "."),
        (cfg.caches_dir.as_path(), "$MESA_CACHES_DIR"),
        (cfg.mesa_dir.as_path(), "$MESA_DIR"),
        (star_dir, "$MESA_BIN"),
    ];
    for (path, name) in places {
        text = text.replace(&*path.to_string_lossy(), name);
    }
    text
}

fn kill_group(pid: u32, signal: i32) {
    // SAFETY: signalling a process group we created.
    unsafe {
        libc::killpg(pid as i32, signal);
    }
}

/// An empty directory to run one model in.
pub fn fresh_dir(run_dir: &Path) -> Result<()> {
    let _ = std::fs::remove_dir_all(run_dir);
    std::fs::create_dir_all(run_dir).with_context(|| format!("creating {}", run_dir.display()))
}

/// Run `star` on `inlist` in `run_dir`, which may already hold a starting
/// model or a checkpoint, until it ends, runs out of time, or `keep_going`
/// (asked about once a second) says to stop.
pub async fn run_star(
    cfg: &RunnerConfig,
    run_dir: &Path,
    inlist: &str,
    max_wall: Duration,
    mut keep_going: impl FnMut() -> bool,
) -> Result<Finished> {
    std::fs::create_dir_all(run_dir).with_context(|| format!("creating {}", run_dir.display()))?;
    std::fs::create_dir_all(&cfg.caches_dir)?;
    std::fs::write(run_dir.join("inlist"), inlist)?;
    let log_path = run_dir.join("star.log");
    let log = std::fs::File::create(&log_path)?;

    // The launcher is this program again. Go through /proc so that it is
    // still found after the file on disk has been replaced by an upgrade.
    let this_program = Path::new("/proc/self/exe");
    let launcher = if this_program.exists() { this_program.to_path_buf() } else { std::env::current_exe()? };
    let mut command = tokio::process::Command::new(launcher);
    command
        .arg("sandbox-exec")
        .arg("--mode")
        .arg(&cfg.sandbox)
        .arg("--max-file-bytes")
        .arg(cfg.max_run_bytes.to_string());
    let library_path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
    let mut read_only: Vec<PathBuf> =
        ["/usr", "/lib", "/lib64", "/bin", "/etc", "/proc", "/sys", "/dev"].iter().map(PathBuf::from).collect();
    read_only.push(cfg.mesa_dir.clone());
    read_only.extend(cfg.star_exe.parent().map(Path::to_path_buf));
    read_only.extend(std::env::split_paths(&library_path));
    for path in read_only.into_iter().filter(|p| !p.as_os_str().is_empty()) {
        command.arg("--ro").arg(path);
    }
    for path in [run_dir, cfg.caches_dir.as_path(), Path::new("/dev/null")] {
        command.arg("--rw").arg(path);
    }
    command.arg("--").arg(&cfg.star_exe);
    command
        .current_dir(run_dir)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", run_dir)
        .env("MESA_DIR", &cfg.mesa_dir)
        .env("MESA_CACHES_DIR", &cfg.caches_dir)
        .env("OMP_NUM_THREADS", cfg.threads.to_string())
        .env("LD_LIBRARY_PATH", &library_path)
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .process_group(0)
        .kill_on_drop(true);
    let mut child = command.spawn().context("starting MESA")?;
    let pid = child.id().context("MESA has no process id")?;

    let started = Instant::now();
    let mut last_size_check = Instant::now();
    let mut interrupted: Option<RunEnd> = None;
    let status = loop {
        tokio::select! {
            status = child.wait() => break status?,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        if !keep_going() {
            interrupted = Some(RunEnd::Stopped);
        } else if started.elapsed() > max_wall {
            interrupted = Some(RunEnd::TimedOut);
        } else if last_size_check.elapsed() > Duration::from_secs(15) {
            last_size_check = Instant::now();
            let dir = run_dir.to_path_buf();
            let used = tokio::task::spawn_blocking(move || dir_size(&dir)).await?;
            if used > cfg.max_run_bytes {
                interrupted = Some(RunEnd::Failed {
                    detail: format!("output exceeded the {} MiB disk limit", cfg.max_run_bytes >> 20),
                });
            }
        }
        if interrupted.is_some() {
            kill_group(pid, libc::SIGTERM);
            if tokio::time::timeout(Duration::from_secs(10), child.wait()).await.is_err() {
                kill_group(pid, libc::SIGKILL);
            }
            break child.wait().await?;
        }
    };
    // Anything MESA left running in the background goes too.
    kill_group(pid, libc::SIGKILL);

    let tail = read_tail(&log_path, LOG_TAIL_BYTES);
    let sandbox = std::fs::read_to_string(&log_path)
        .ok()
        .and_then(|text| text.lines().next().and_then(|l| l.strip_prefix("starsathome sandbox: ")).map(String::from))
        .unwrap_or_else(|| "unknown".into());
    let end = match interrupted {
        Some(end) => end,
        None => match termination_code(&tail) {
            Some(code) => RunEnd::Done { code },
            None => RunEnd::Failed { detail: failure_detail(cfg, run_dir, &tail, &status.to_string()) },
        },
    };
    // The log travels to the requester; keep this machine's paths out of it.
    if let Ok(text) = std::fs::read_to_string(&log_path) {
        let _ = std::fs::write(&log_path, scrub_paths(cfg, run_dir, &text));
    }
    Ok(Finished { end, wall_s: started.elapsed().as_secs_f64(), sandbox })
}

/// A fingerprint of the science output that is identical on every machine
/// running the same MESA build, whatever its thread count: the history rows
/// (without the header block, which records the date) and the final model.
pub fn output_digest(run_dir: &Path) -> String {
    let mut hasher = Sha256::new();
    match std::fs::read(run_dir.join("LOGS/history.data")) {
        Ok(history) => {
            // Skip the header block: everything up to the first blank line.
            let mut lines = history.split(|b| *b == b'\n');
            for line in lines.by_ref() {
                if line.iter().all(u8::is_ascii_whitespace) {
                    break;
                }
            }
            hasher.update(b"history\n");
            for line in lines {
                hasher.update(line);
                hasher.update(b"\n");
            }
        }
        Err(_) => hasher.update(b"no history\n"),
    }
    match std::fs::read(run_dir.join("final.mod")) {
        Ok(model) => {
            hasher.update(b"model\n");
            hasher.update(&model);
        }
        Err(_) => hasher.update(b"no model\n"),
    }
    hex::encode(hasher.finalize())
}

fn add_tree(tar: &mut tar::Builder<impl std::io::Write>, path: &Path, name: &str) -> Result<()> {
    let kind = std::fs::symlink_metadata(path)?.file_type();
    if kind.is_file() {
        tar.append_path_with_name(path, name)?;
    } else if kind.is_dir() {
        tar.append_dir(name, path)?;
        let mut children: Vec<_> = std::fs::read_dir(path)?.flatten().map(|e| e.file_name()).collect();
        children.sort();
        for child in children {
            let child_name = format!("{name}/{}", child.to_string_lossy());
            add_tree(tar, &path.join(&child), &child_name)?;
        }
    }
    // Anything else (links, devices) is left out on purpose.
    Ok(())
}

fn write_tar(out: impl std::io::Write, run_dir: &Path, members: &[&str]) -> Result<()> {
    let mut tar = tar::Builder::new(out);
    tar.mode(tar::HeaderMode::Deterministic);
    tar.follow_symlinks(false);
    for member in members {
        let path = run_dir.join(member);
        if path.exists() {
            add_tree(&mut tar, &path, member)?;
        }
    }
    tar.into_inner()?.flush()?;
    Ok(())
}

/// Write `task.json`, pack the run's outputs and put the archive in the store.
pub fn package(run_dir: &Path, meta: &serde_json::Value, store: &PieceStore) -> Result<Packaged> {
    std::fs::write(run_dir.join("task.json"), serde_json::to_string_pretty(meta)? + "\n")?;
    let out = output_digest(run_dir);
    let temp = run_dir.with_extension("tar.gz");
    let file = std::fs::File::create(&temp)?;
    let mut gz = flate2::write::GzEncoder::new(file, flate2::Compression::new(6));
    write_tar(&mut gz, run_dir, &ARCHIVE_MEMBERS)?;
    gz.finish()?.sync_all()?;
    let archive = store.add_file(&temp);
    let _ = std::fs::remove_file(&temp);
    Ok(Packaged { archive: archive?, out })
}

/// Pack what the next segment needs: the photo MESA wrote when it stopped
/// and the logs it will append to.
pub fn package_checkpoint(run_dir: &Path, store: &PieceStore) -> Result<ObjectRef> {
    if !run_dir.join(SEGMENT_PHOTO).is_file() {
        bail!("MESA left no photo to carry on from");
    }
    let temp = run_dir.with_extension("checkpoint");
    let file = std::fs::File::create(&temp)?;
    let members: Vec<&str> = std::iter::once(SEGMENT_PHOTO).chain(CARRIED_LOGS).collect();
    write_tar(&file, run_dir, &members)?;
    file.sync_all()?;
    let object = store.add_file(&temp);
    let _ = std::fs::remove_file(&temp);
    object
}

/// Lay a checkpoint out in a fresh run directory so that MESA restarts from
/// it. The archive was made on another volunteer's machine, so only the
/// files a checkpoint consists of are taken from it.
pub fn unpack_checkpoint(archive: &Path, run_dir: &Path) -> Result<()> {
    let mut tar = tar::Archive::new(std::fs::File::open(archive)?);
    let mut total = 0u64;
    let mut have_photo = false;
    std::fs::create_dir_all(run_dir.join("LOGS"))?;
    for entry in tar.entries()? {
        let mut entry = entry?;
        let name = entry.path()?.to_string_lossy().into_owned();
        let target = match name.as_str() {
            SEGMENT_PHOTO => RESTART_PHOTO,
            other if CARRIED_LOGS.contains(&other) => other,
            _ => continue,
        };
        total += entry.header().size()?;
        if !entry.header().entry_type().is_file() || total > MAX_CHECKPOINT_BYTES {
            bail!("the checkpoint is not what a worker writes");
        }
        let mut out = std::fs::File::create(run_dir.join(target))?;
        std::io::copy(&mut entry, &mut out)?;
        have_photo |= target == RESTART_PHOTO;
    }
    if !have_photo {
        bail!("the checkpoint holds no photo");
    }
    Ok(())
}

/// The number of the last model a finished run computed.
pub fn model_reached(run_dir: &Path) -> Option<u64> {
    // MESA writes a history row for the last model whenever it stops normally.
    let history = read_tail(&run_dir.join("LOGS/history.data"), 256 * 1024);
    let last = history.lines().rev().find(|line| !line.trim().is_empty())?;
    last.split_whitespace().next()?.parse().ok()
}

/// The model number stored in a MESA 26.04 photo: a 32-bit integer in the
/// first record, after the version and the sizes that precede it.
pub fn photo_model_number(photo: &Path) -> Option<u64> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(photo).ok()?;
    file.seek(SeekFrom::Start(108)).ok()?;
    let mut raw = [0u8; 4];
    file.read_exact(&mut raw).ok()?;
    u64::try_from(i32::from_le_bytes(raw)).ok()
}

/// The reference model every worker runs before taking work: a solar-mass
/// star from MESA's own zero-age main sequence for a few steps. It proves
/// MESA works here and, because output is bit-reproducible, that this build
/// matches the network's.
pub fn selftest_inlist() -> String {
    use crate::spec::{AxisVar, BatchSpec};
    use std::collections::BTreeMap;
    let table = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    };
    let spec = BatchSpec {
        name: "selftest".into(),
        description: String::new(),
        mesa: String::new(),
        max_wall_s: 0,
        replication: 1,
        checkpoint_every: 0,
        start: None,
        base: BTreeMap::from([
            ("kap".to_string(), table(&[("zbase", "0.02d0")])),
            ("controls".to_string(), table(&[("initial_z", "0.02d0"), ("max_model_number", "5")])),
        ]),
        axes: vec![vec![AxisVar { ns: "controls".into(), name: "initial_mass".into(), values: vec!["1.0d0".into()] }]],
    };
    spec.render_inlist(0, &spec.first_plan(0))
}

pub struct SelfTest {
    pub out: String,
    pub sandbox: String,
    pub wall_s: f64,
}

pub async fn selftest(cfg: &RunnerConfig) -> Result<SelfTest> {
    let run_dir = cfg.runs_dir.join("selftest");
    fresh_dir(&run_dir)?;
    let finished = run_star(cfg, &run_dir, &selftest_inlist(), Duration::from_secs(3600), || true).await?;
    let result = match &finished.end {
        RunEnd::Done { code } if code == "max_model_number" => {
            Ok(SelfTest { out: output_digest(&run_dir), sandbox: finished.sandbox.clone(), wall_s: finished.wall_s })
        }
        RunEnd::Done { code } => Err(format!("it stopped with {code} instead of max_model_number")),
        RunEnd::Failed { detail } => Err(detail.clone()),
        RunEnd::TimedOut | RunEnd::Stopped => Err("it did not finish".to_string()),
    };
    let _ = std::fs::remove_dir_all(&run_dir);
    match result {
        Ok(test) => Ok(test),
        Err(reason) => bail!("MESA self-test failed: {reason}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn termination_code_is_the_last_one_and_must_be_plain() {
        let log = "step 1\n termination code: first\nmore\ntermination code: xa_central_lower_limit\n\n";
        assert_eq!(termination_code(log).as_deref(), Some("xa_central_lower_limit"));
        assert_eq!(termination_code("no code here\n"), None);
        assert_eq!(termination_code("termination code: bad;rm\n"), None);
    }

    #[test]
    fn output_digest_ignores_the_header_block_but_not_the_data() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("LOGS")).unwrap();
        let write = |header: &str, rows: &str| {
            std::fs::write(
                dir.path().join("LOGS/history.data"),
                format!("1 2\nversion date\n{header}\n\n1 2\nmodel age\n{rows}"),
            )
            .unwrap();
            output_digest(dir.path())
        };
        let base = write("r26 20261127", "1 0.0\n2 1.5\n");
        assert_eq!(base, write("r26 20261128", "1 0.0\n2 1.5\n"), "the date in the header does not matter");
        assert_ne!(base, write("r26 20261127", "1 0.0\n2 1.6\n"));
        std::fs::write(dir.path().join("final.mod"), "model").unwrap();
        assert_ne!(base, output_digest(dir.path()));
    }

    #[test]
    fn archives_hold_only_files_and_directories() {
        let dir = tempfile::tempdir().unwrap();
        let run = dir.path().join("run");
        std::fs::create_dir_all(run.join("LOGS")).unwrap();
        std::fs::write(run.join("LOGS/history.data"), "h\n\nrow\n").unwrap();
        std::fs::write(run.join("inlist"), "&controls\n/\n").unwrap();
        std::fs::write(run.join("secret"), "not packed").unwrap();
        std::os::unix::fs::symlink("/etc/passwd", run.join("LOGS/link")).unwrap();
        let store = PieceStore::open(&dir.path().join("pieces"), 1 << 30, 4096).unwrap();
        let packed = package(&run, &serde_json::json!({"idx": 3}), &store).unwrap();
        assert!(!dir.path().join("run.tar.gz").exists());

        let joined = dir.path().join("joined.tar.gz");
        store.assemble(&packed.archive, &joined).unwrap();
        let file = std::fs::File::open(&joined).unwrap();
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
        let mut names: Vec<String> =
            archive.entries().unwrap().map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned()).collect();
        names.sort();
        assert_eq!(names, ["LOGS", "LOGS/history.data", "inlist", "task.json"]);
        assert_eq!(packed.out, output_digest(&run));
    }

    #[test]
    fn a_checkpoint_carries_the_photo_and_logs_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let run = dir.path().join("run");
        std::fs::create_dir_all(run.join("LOGS")).unwrap();
        std::fs::write(run.join("LOGS/history.data"), "h\n\n      100  1.5\n      200  2.5\n").unwrap();
        std::fs::write(run.join("LOGS/profiles.index"), "1 model\n").unwrap();
        std::fs::write(run.join("LOGS/profile1.data"), "big").unwrap();
        std::fs::write(run.join("final.mod"), "model").unwrap();
        let store = PieceStore::open(&dir.path().join("pieces"), 1 << 30, 4096).unwrap();
        assert!(package_checkpoint(&run, &store).unwrap_err().to_string().contains("no photo"));
        let mut photo = vec![7u8; 200];
        photo[108..112].copy_from_slice(&200i32.to_le_bytes());
        std::fs::write(run.join(SEGMENT_PHOTO), &photo).unwrap();
        assert_eq!(model_reached(&run), Some(200));
        assert_eq!(photo_model_number(&run.join(SEGMENT_PHOTO)), Some(200));

        let object = package_checkpoint(&run, &store).unwrap();
        let archive = dir.path().join("checkpoint.tar");
        store.assemble(&object, &archive).unwrap();
        let next = dir.path().join("next");
        fresh_dir(&next).unwrap();
        unpack_checkpoint(&archive, &next).unwrap();
        assert_eq!(std::fs::read(next.join(RESTART_PHOTO)).unwrap(), photo);
        assert_eq!(
            std::fs::read(next.join("LOGS/history.data")).unwrap(),
            std::fs::read(run.join("LOGS/history.data")).unwrap()
        );
        let mut names: Vec<String> = std::fs::read_dir(next.join("LOGS"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["history.data", "profiles.index"]);
        assert!(!next.join("final.mod").exists() && !next.join(SEGMENT_PHOTO).exists());

        // An archive of anything else is not a checkpoint.
        let stray = dir.path().join("stray.tar");
        write_tar(std::fs::File::create(&stray).unwrap(), &run, &["final.mod"]).unwrap();
        assert!(unpack_checkpoint(&stray, &next).is_err());
    }

    #[test]
    fn selftest_inlist_passes_the_same_checks_as_a_batch() {
        let text = selftest_inlist();
        assert!(text.contains("initial_mass = 1.0d0") && text.contains("max_model_number = 5"));
        let cat = crate::catalog::Catalog::embedded();
        assert_eq!(cat.check("controls", "max_model_number", "5"), Ok(()));
    }
}
