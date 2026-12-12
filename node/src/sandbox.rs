//! The launcher that confines MESA before it starts.
//!
//! The node runs `starsathome-node sandbox-exec ... -- star`. This small,
//! single-threaded process lowers its priority, limits file sizes, restricts
//! itself and then becomes `star`, so MESA inherits the restrictions and
//! cannot undo them:
//!
//! * Landlock: read-only access to MESA and system libraries, read-write
//!   only to the run directory and the cache directory. The node's key and
//!   the rest of the volunteer's files are out of reach.
//! * seccomp: no network sockets, no tracing other processes, no mounting.
//!
//! Inlists are already limited to safe tokens; this is the second line of
//! defence in case a control does something unexpected.

use anyhow::{bail, Context, Result};
use landlock::{path_beneath_rules, Access, AccessFs, Ruleset, RulesetAttr, RulesetCreatedAttr, RulesetStatus, ABI};
use seccompiler::{apply_filter, BpfProgram, SeccompAction, SeccompFilter};
use std::collections::BTreeMap;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;

#[derive(clap::Args, Debug)]
pub struct SandboxArgs {
    /// Directory or file the program may read and execute.
    #[arg(long)]
    pub ro: Vec<PathBuf>,
    /// Directory or file the program may also write.
    #[arg(long)]
    pub rw: Vec<PathBuf>,
    /// off, auto (use what the kernel offers) or require.
    #[arg(long, default_value = "auto")]
    pub mode: String,
    #[arg(long, default_value_t = 10)]
    pub nice: i32,
    #[arg(long)]
    pub max_file_bytes: Option<u64>,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

fn restrict_filesystem(ro: &[PathBuf], rw: &[PathBuf]) -> Result<bool> {
    let abi = ABI::V2;
    let existing = |paths: &[PathBuf]| paths.iter().filter(|p| p.exists()).cloned().collect::<Vec<_>>();
    let status = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))?
        .create()?
        .add_rules(path_beneath_rules(existing(ro), AccessFs::from_read(abi)))?
        .add_rules(path_beneath_rules(existing(rw), AccessFs::from_all(abi)))?
        .restrict_self()?;
    Ok(status.ruleset != RulesetStatus::NotEnforced)
}

fn restrict_syscalls() -> Result<()> {
    let denied = [
        libc::SYS_socket,
        libc::SYS_connect,
        libc::SYS_bind,
        libc::SYS_listen,
        libc::SYS_accept,
        libc::SYS_accept4,
        libc::SYS_ptrace,
        libc::SYS_process_vm_readv,
        libc::SYS_process_vm_writev,
        libc::SYS_mount,
        libc::SYS_umount2,
        libc::SYS_unshare,
        libc::SYS_setns,
        libc::SYS_pivot_root,
        libc::SYS_chroot,
        libc::SYS_kexec_load,
        libc::SYS_bpf,
        libc::SYS_perf_event_open,
        libc::SYS_init_module,
        libc::SYS_finit_module,
        libc::SYS_delete_module,
        libc::SYS_reboot,
        libc::SYS_swapon,
        libc::SYS_swapoff,
        libc::SYS_keyctl,
        libc::SYS_add_key,
        libc::SYS_request_key,
        libc::SYS_userfaultfd,
        libc::SYS_io_uring_setup,
        libc::SYS_open_by_handle_at,
        libc::SYS_sethostname,
        libc::SYS_setdomainname,
        libc::SYS_settimeofday,
        libc::SYS_clock_settime,
    ];
    let rules: BTreeMap<i64, Vec<seccompiler::SeccompRule>> = denied.iter().map(|n| (*n, Vec::new())).collect();
    let arch = std::env::consts::ARCH.try_into().map_err(|_| anyhow::anyhow!("unsupported CPU architecture"))?;
    let filter = SeccompFilter::new(rules, SeccompAction::Allow, SeccompAction::Errno(libc::EPERM as u32), arch)?;
    let program: BpfProgram = filter.try_into()?;
    // SAFETY: plain prctl call with constant arguments.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        bail!("cannot set no_new_privs");
    }
    apply_filter(&program)?;
    Ok(())
}

/// Apply the restrictions and replace this process with the command.
pub fn exec(args: SandboxArgs) -> Result<()> {
    // SAFETY: nice and setrlimit only change this process's own limits.
    unsafe {
        libc::nice(args.nice);
        let no_core = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        libc::setrlimit(libc::RLIMIT_CORE, &no_core);
        if let Some(bytes) = args.max_file_bytes {
            let limit = libc::rlimit { rlim_cur: bytes, rlim_max: bytes };
            libc::setrlimit(libc::RLIMIT_FSIZE, &limit);
        }
    }
    let (filesystem, syscalls) = match args.mode.as_str() {
        "off" => ("off".to_string(), "off".to_string()),
        "auto" | "require" => {
            let filesystem = match restrict_filesystem(&args.ro, &args.rw) {
                Ok(true) => "confined".to_string(),
                Ok(false) => "unavailable (kernel has no Landlock)".to_string(),
                Err(error) => format!("unavailable ({error})"),
            };
            let syscalls = match restrict_syscalls() {
                Ok(()) => "filtered".to_string(),
                Err(error) => format!("unavailable ({error})"),
            };
            (filesystem, syscalls)
        }
        other => bail!("unknown sandbox mode {other:?}"),
    };
    eprintln!("starsathome sandbox: filesystem {filesystem}; system calls {syscalls}");
    if args.mode == "require" && (filesystem != "confined" || syscalls != "filtered") {
        bail!("the sandbox is required but could not be fully applied");
    }
    let error = std::process::Command::new(&args.command[0]).args(&args.command[1..]).exec();
    Err(error).with_context(|| format!("starting {}", args.command[0]))
}
