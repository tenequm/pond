use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local, Utc};
use clap::Subcommand;
use croner::Cron;
use pond::config::Config;
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::{OutputFormat, StorageUrl, new_table, output, resolve_storage_location, syncstate};

const RUN_LIMIT: Duration = Duration::from_secs(3600);
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_secs(2);
const LOG_LIMIT: u64 = 10 * 1024 * 1024;

#[derive(Debug, Subcommand)]
pub(crate) enum DreamCmd {
    /// Dispatch due dreams, or run one named dream in the foreground.
    Run {
        /// Dream key to run now. Omit to dispatch due dreams.
        key: Option<String>,
        #[arg(long, hide = true, requires = "key")]
        claimed_at: Option<DateTime<Utc>>,
        /// Output format for the results.
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        format: OutputFormat,
    },
    /// Show schedules, next slots and last outcomes.
    List {
        /// Output format for the results.
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        format: OutputFormat,
    },
}

impl DreamCmd {
    pub(crate) fn format(&self) -> OutputFormat {
        match self {
            Self::Run { format, .. } | Self::List { format } => *format,
        }
    }
}

fn validate_key(key: &str) -> Result<()> {
    ensure!(
        (1..=64).contains(&key.len())
            && key
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-')),
        "rename dream {key:?}: use 1-64 lowercase ASCII letters, digits, hyphens or underscores, starting with a letter or digit"
    );
    Ok(())
}

fn schedule(spec: &str) -> Result<Cron> {
    ensure!(
        spec.split_whitespace().count() == 5,
        "set schedule to a five-field cron expression"
    );
    spec.parse()
        .context("set schedule to a valid five-field cron expression")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DreamConfig {
    name: Option<String>,
    description: Option<String>,
    schedule: String,
    command: PathBuf,
}

fn parse_job(key: &str, value: &serde_json::Value) -> Result<DreamConfig> {
    validate_key(key)?;
    DreamConfig::deserialize(value)
        .with_context(|| format!("fix [dreams.{key}] in the config file"))
}

fn executable(job: &DreamConfig, config: &Path) -> Result<PathBuf> {
    let path = config
        .parent()
        .context("config has no parent directory")?
        .join(pond::adapter::expand_home(job.command.clone()));
    #[cfg(windows)]
    let runnable = path.is_file()
        && path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("exe") || ext.eq_ignore_ascii_case("com"));
    #[cfg(unix)]
    let runnable = crate::is_executable(&path);
    ensure!(
        runnable,
        "set command to an executable file{}; check {}",
        if cfg!(windows) { " (.exe or .com)" } else { "" },
        path.display()
    );
    Ok(path)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Outcome {
    Ok,
    ExitCode {
        code: i32,
    },
    #[cfg(unix)]
    Signal {
        signal: i32,
    },
    TimedOut,
    Interrupted,
    FailedToStart {
        error: String,
    },
    SupervisionFailed {
        error: String,
    },
}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ok => f.write_str("ok"),
            Self::ExitCode { code } => write!(f, "exit {code}"),
            #[cfg(unix)]
            Self::Signal { signal } => write!(f, "signal {signal}"),
            Self::Interrupted => f.write_str("interrupted"),
            Self::TimedOut => f.write_str("timed out"),
            Self::SupervisionFailed { error } => write!(f, "supervision failed: {error}"),
            Self::FailedToStart { error } => write!(f, "failed to start: {error}"),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    first_seen_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clock_reset_at: Option<DateTime<Utc>>,
    last_dispatched_at: Option<DateTime<Utc>>,
    last_started_at: Option<DateTime<Utc>>,
    last_finished_at: Option<DateTime<Utc>>,
    outcome: Option<Outcome>,
    duration_secs: Option<f64>,
}

impl Record {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            first_seen_at: now,
            clock_reset_at: None,
            last_dispatched_at: None,
            last_started_at: None,
            last_finished_at: None,
            outcome: None,
            duration_secs: None,
        }
    }

    fn schedule_since(&self) -> DateTime<Utc> {
        self.clock_reset_at
            .or(self
                .last_dispatched_at
                .max(self.last_started_at)
                .max(self.last_finished_at))
            .unwrap_or(self.first_seen_at)
    }

    fn into_last_run(self) -> Option<LastRun> {
        Some(LastRun {
            last_started_at: self.last_started_at?,
            last_finished_at: self.last_finished_at,
            outcome: self.outcome,
            duration_secs: self.duration_secs,
        })
    }
}

#[derive(Serialize)]
struct LastRun {
    last_started_at: DateTime<Utc>,
    last_finished_at: Option<DateTime<Utc>>,
    outcome: Option<Outcome>,
    duration_secs: Option<f64>,
}

impl LastRun {
    fn summary(&self, with_age: bool) -> String {
        use pond::output::{paint, red};
        match (&self.outcome, self.last_finished_at) {
            (Some(outcome), Some(finish)) => {
                let elapsed = crate::brief_duration(
                    Duration::try_from_secs_f64(self.duration_secs.unwrap_or_default())
                        .unwrap_or_default(),
                );
                let label = if matches!(outcome, Outcome::Ok) {
                    outcome.to_string()
                } else {
                    format!("{}: {outcome}", paint("FAILED", red()))
                };
                let result = format!("{label} in {elapsed}");
                if with_age {
                    format!("{} ago - {result}", crate::ago(finish))
                } else {
                    result
                }
            }
            _ => "started, not finished".into(),
        }
    }
}

fn state_path(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("dream-{key}.json"))
}

fn log_path(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("dream-{key}.log"))
}

fn read_record(dir: &Path, key: &str) -> Result<Option<Record>> {
    validate_key(key)?;
    let path = state_path(dir, key);
    match fs::read(&path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes).with_context(|| {
            format!("repair invalid state in {}", path.display())
        })?)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("cannot read {}", path.display())),
    }
}

struct Lock(File);

impl Drop for Lock {
    fn drop(&mut self) {
        // Release the open-file-description lock even if a concurrent fork still has a copy.
        let _ = self.0.unlock();
    }
}

fn lock_file(dir: &Path, key: &str, suffix: &str) -> Result<File> {
    validate_key(key)?;
    fs::create_dir_all(dir)?;
    let path = dir.join(format!("dream-{key}.{suffix}"));
    File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("cannot open {}", path.display()))
}

const LOCK_HINT: &str =
    "dreams require file locks; use a writable local filesystem for XDG_STATE_HOME or --state-dir";

fn admission_lock(dir: &Path, key: &str) -> Result<Lock> {
    let file = lock_file(dir, key, "dispatch.lock")?;
    file.lock().context(LOCK_HINT)?;
    Ok(Lock(file))
}

fn try_run_lock(dir: &Path, key: &str) -> Result<Option<Lock>> {
    let file = lock_file(dir, key, "lock")?;
    match file.try_lock() {
        Ok(()) => Ok(Some(Lock(file))),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => Err(error).context(LOCK_HINT),
    }
}

fn due(cron: &Cron, state: &Record, now: DateTime<Local>) -> Result<bool> {
    let since = state.schedule_since().with_timezone(&Local);
    Ok(cron
        .find_next_occurrence(&since, false)
        .context("check schedule for a reachable fire time")?
        <= now)
}

#[cfg(unix)]
fn signal_group(pid: i32, signal: i32) -> std::io::Result<()> {
    // SAFETY: pid is the positive ID of the process group created for this command.
    #[expect(unsafe_code, reason = "std cannot signal a Unix process group")]
    if unsafe { libc::kill(-pid, signal) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn interruption() -> Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    let (mut stop, mut interrupt, mut hangup, mut quit) = {
        use tokio::signal::unix::{SignalKind, signal};
        (
            signal(SignalKind::terminate())?,
            signal(SignalKind::interrupt())?,
            signal(SignalKind::hangup())?,
            signal(SignalKind::quit())?,
        )
    };
    #[cfg(windows)]
    let (mut stop, mut interrupt) = (
        tokio::signal::windows::ctrl_break()?,
        tokio::signal::windows::ctrl_c()?,
    );
    Ok(async move {
        #[cfg(unix)]
        tokio::select! { _ = stop.recv() => (), _ = interrupt.recv() => (), _ = hangup.recv() => (), _ = quit.recv() => () }
        #[cfg(windows)]
        tokio::select! { _ = stop.recv() => (), _ = interrupt.recv() => () }
    })
}

async fn wait_for_child(
    mut child: tokio::process::Child,
    limit: Duration,
    interrupted: impl Future<Output = ()>,
) -> Result<Outcome> {
    #[cfg(unix)]
    let pid = i32::try_from(child.id().context("missing dream process group")?)?;
    let outcome = tokio::select! {
        biased;
        _ = interrupted => Ok(Outcome::Interrupted),
        result = tokio::time::timeout(limit, child.wait()) => match result {
            Ok(Ok(status)) if status.success() => Ok(Outcome::Ok),
            Ok(Ok(status)) => {
                #[cfg(unix)]
                use std::os::unix::process::ExitStatusExt;
                match status.code() {
                    Some(code) => Ok(Outcome::ExitCode { code }),
                    #[cfg(unix)]
                    None => status.signal().map(|signal| Outcome::Signal { signal }).context("missing dream exit signal"),
                    #[cfg(windows)]
                    None => Err(anyhow::anyhow!("missing dream exit code")),
                }
            }
            Ok(Err(error)) => Err(error).context("waiting for dream process"),
            Err(_) => Ok(Outcome::TimedOut),
        }
    };
    #[cfg(unix)]
    {
        let terminated = if child.id().is_some() {
            let result = signal_group(pid, libc::SIGTERM);
            tokio::time::sleep(TERM_GRACE).await;
            result
        } else {
            // The leader is reaped. Sweep its remaining group immediately, before
            // the PGID can be recycled during a grace period.
            Ok(())
        };
        let killed = signal_group(pid, libc::SIGKILL);
        child.wait().await.context("reaping dream")?;
        // Darwin can return EPERM for a group containing only the zombie leader.
        if let Err(error) = terminated.and(killed)
            && error.raw_os_error() != Some(libc::ESRCH)
            && !signal_group(pid, 0).is_err_and(|e| e.raw_os_error() == Some(libc::ESRCH))
        {
            return Err(error).context("terminating dream process group");
        }
    }
    #[cfg(windows)]
    if child.id().is_some() {
        let killed = child.start_kill();
        child.wait().await.context("reaping dream")?;
        killed.context("terminating dream")?;
    }
    outcome
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows pipe inheritance is a per-handle flag")]
fn keep_tick_pipes_local() -> std::io::Result<()> {
    use std::io;
    use std::os::windows::io::{AsRawHandle, RawHandle};

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileType(handle: RawHandle) -> u32;
        fn SetHandleInformation(handle: RawHandle, mask: u32, flags: u32) -> i32;
    }
    const FILE_TYPE_PIPE: u32 = 3;
    const HANDLE_FLAG_INHERIT: u32 = 1;
    // Redirecting supervisor stdio still lets Windows inherit other open pipe handles.
    for handle in [
        io::stdin().as_raw_handle(),
        io::stdout().as_raw_handle(),
        io::stderr().as_raw_handle(),
    ] {
        // SAFETY: These process-owned handles remain open during the query and flag change.
        unsafe {
            if GetFileType(handle) == FILE_TYPE_PIPE
                && SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) == 0
            {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

struct Tick<'a> {
    dir: &'a Path,
    config: &'a Path,
    storage: &'a str,
}

impl Tick<'_> {
    fn dispatch_one(&self, key: &str, job: &DreamConfig) -> Result<Run> {
        let _admission = admission_lock(self.dir, key)?;
        let Some(_run) = try_run_lock(self.dir, key)? else {
            return Ok(Run::StillRunning);
        };
        let cron = schedule(&job.schedule)?;
        executable(job, self.config)?;
        let now = Utc::now();
        let path = state_path(self.dir, key);
        let Some(mut record) = read_record(self.dir, key)? else {
            syncstate::write_json_atomic(self.dir, &path, &Record::new(now))?;
            return Ok(Run::NotDue);
        };
        if record.schedule_since() > now {
            // Persist the new baseline once so later ticks advance without
            // changing the claim token or run history.
            record.clock_reset_at = Some(now);
            syncstate::write_json_atomic(self.dir, &path, &record)?;
        }
        if !due(&cron, &record, now.with_timezone(&Local))? {
            return Ok(Run::NotDue);
        }
        let log = self.rotate_and_open_log(key)?;
        let mut supervisor = std::process::Command::new(std::env::current_exe()?);
        supervisor
            .arg("--state-dir")
            .arg(std::path::absolute(syncstate::state_root())?)
            .args(["dream", "run", key, "--claimed-at"])
            .arg(now.to_rfc3339())
            .env("POND_CONFIG_FILE", self.config)
            .env("POND_STORAGE_PATH", self.storage)
            .stdin(Stdio::null())
            .stderr(log.try_clone()?)
            .stdout(log);
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut supervisor, 0);
        #[cfg(windows)]
        {
            const DETACHED_PROCESS: u32 = 0x8;
            const CREATE_NEW_PROCESS_GROUP: u32 = 0x200;
            keep_tick_pipes_local().context("protecting tick pipes from inheritance")?;
            std::os::windows::process::CommandExt::creation_flags(
                &mut supervisor,
                DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP,
            );
        }
        self.claim_and_spawn(&path, record, now, supervisor)
    }

    fn claim_and_spawn(
        &self,
        path: &Path,
        mut record: Record,
        now: DateTime<Utc>,
        mut supervisor: std::process::Command,
    ) -> Result<Run> {
        let previous_claim = record.last_dispatched_at.replace(now);
        // Keep any clock correction effective until the supervisor replaces the old run history.
        let previous_reset = record.clock_reset_at;
        if previous_reset.is_some() {
            record.clock_reset_at = Some(now);
        }
        syncstate::write_json_atomic(self.dir, path, &record)?;
        // The OS adopts the detached supervisor when this one-shot dispatcher exits.
        if let Err(error) = supervisor.spawn() {
            record.last_dispatched_at = previous_claim;
            record.clock_reset_at = previous_reset;
            syncstate::write_json_atomic(self.dir, path, &record).with_context(|| {
                format!(
                    "starting dream supervisor failed ({error}), then restoring its claim failed"
                )
            })?;
            return Err(error).context("starting dream supervisor");
        }
        Ok(Run::Dispatched)
    }

    async fn run_one(
        &self,
        key: &str,
        job: &DreamConfig,
        claim: Option<DateTime<Utc>>,
    ) -> Result<Run> {
        // A supervisor can arrive while the tick still holds the run lock for spawn rollback.
        // Waiting on admission lets it cross that handoff without queueing behind a live run.
        let admission = admission_lock(self.dir, key)?;
        let Some(_run) = try_run_lock(self.dir, key)? else {
            return Ok(Run::StillRunning);
        };
        let record = read_record(self.dir, key)?.unwrap_or_else(|| Record::new(Utc::now()));
        if claim.is_some() && claim != record.last_dispatched_at {
            return Ok(Run::NotDue);
        }
        // Hold admission through the claim check so a stale supervisor cannot
        // turn away the current claim's supervisor.
        drop(admission);
        #[cfg(unix)]
        let interrupted = interruption()?;
        #[cfg(windows)]
        let interrupted = if claim.is_some() {
            // DETACHED_PROCESS has no console to deliver control events.
            futures::future::Either::Left(std::future::pending())
        } else {
            futures::future::Either::Right(interruption()?)
        };
        let now = Utc::now();
        let mut record = Record {
            last_started_at: Some(now),
            ..Record::new(record.first_seen_at)
        };
        let path = state_path(self.dir, key);
        syncstate::write_json_atomic(self.dir, &path, &record)?;
        let started = Instant::now();
        // The tick already rotated the log and redirected the claimed supervisor to it.
        let log = if claim.is_some() {
            Self::open_log(&log_path(self.dir, key))
        } else {
            self.rotate_and_open_log(key)
        };
        let outcome = match log.and_then(|log| self.spawn(key, job, now, log)) {
            Ok(child) => wait_for_child(child, RUN_LIMIT, interrupted)
                .await
                .unwrap_or_else(|error| Outcome::SupervisionFailed {
                    error: format!("{error:#}"),
                }),
            Err(error) => Outcome::FailedToStart {
                error: format!("{error:#}"),
            },
        };
        record.last_finished_at = Some(Utc::now());
        record.duration_secs = Some(started.elapsed().as_secs_f64());
        let ended = outcome.to_string();
        record.outcome = Some(outcome);
        syncstate::write_json_atomic(self.dir, &path, &record)
            .with_context(|| format!("dream ended ({ended}) but recording its outcome failed"))?;
        Ok(Run::Finished(LastRun {
            last_started_at: now,
            last_finished_at: record.last_finished_at,
            outcome: record.outcome,
            duration_secs: record.duration_secs,
        }))
    }

    fn rotate_and_open_log(&self, key: &str) -> Result<File> {
        let path = log_path(self.dir, key);
        match fs::metadata(&path) {
            Ok(meta) if meta.len() > LOG_LIMIT => {
                fs::rename(&path, path.with_extension("log.1"))
                    .with_context(|| format!("rotate {}", path.display()))?;
            }
            Err(error) if error.kind() != ErrorKind::NotFound => {
                return Err(error).with_context(|| format!("inspect {}", path.display()));
            }
            _ => {}
        }
        Self::open_log(&path)
    }

    fn open_log(path: &Path) -> Result<File> {
        let mut options = File::options();
        options.create(true).append(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options
            .open(path)
            .with_context(|| format!("check write access to {}", path.display()))
    }

    fn spawn(
        &self,
        key: &str,
        job: &DreamConfig,
        now: DateTime<Utc>,
        mut log: File,
    ) -> Result<tokio::process::Child> {
        if log.metadata()?.len() > 0 {
            // The previous command may have ended without a newline.
            writeln!(log)?;
        }
        writeln!(log, "=== {} ===", now.to_rfc3339())?;
        let path = executable(job, self.config)?;
        let stderr = log.try_clone()?;
        let mut command = Command::new(&path);
        command
            .env(
                "XDG_STATE_HOME",
                std::path::absolute(syncstate::state_root())?,
            )
            .env("POND_DREAM", key)
            .env("POND_CONFIG_FILE", self.config)
            .env("POND_STORAGE_PATH", self.storage)
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(stderr)
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            command.creation_flags(CREATE_NO_WINDOW);
        }
        command
            .spawn()
            .with_context(|| format!("check that {} can execute", path.display()))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "detail")]
enum Run {
    StillRunning,
    Dispatched,
    NotDue,
    Finished(LastRun),
    Error { error: String },
}

impl Run {
    fn failed(&self, foreground: bool) -> bool {
        matches!(self, Self::Error { .. })
            || (foreground && matches!(self, Self::StillRunning))
            || matches!(self, Self::Finished(run) if !matches!(run.outcome, Some(Outcome::Ok)))
    }

    fn summary(&self) -> String {
        match self {
            Self::Dispatched => "dispatched".into(),
            Self::StillRunning => "still running".into(),
            Self::NotDue => "not due".into(),
            Self::Finished(run) => run.summary(false),
            Self::Error { error } => error.clone(),
        }
    }
}

fn failure_hint(log: Option<&Path>) -> String {
    match log.filter(|path| path.is_file()) {
        Some(path) => format!("see pond dream list and {}", path.display()),
        None => "see pond dream list".into(),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Activity {
    Dispatched,
    Running,
    Abandoned,
}

#[derive(Serialize)]
pub(crate) struct Listing {
    key: String,
    name: String,
    description: Option<String>,
    schedule: Option<String>,
    next_slot: Option<DateTime<Utc>>,
    last_run: Option<LastRun>,
    activity: Option<Activity>,
    log: Option<PathBuf>,
    problems: Vec<String>,
}

impl Listing {
    fn summary(&self) -> String {
        match self.activity {
            Some(Activity::Running) => "running".into(),
            Some(Activity::Abandoned) => "abandoned".into(),
            Some(Activity::Dispatched) => match self.log.as_deref().filter(|path| path.is_file()) {
                Some(path) => format!("dispatched, never started (see {})", path.display()),
                None => "dispatched, never started".into(),
            },
            None => self
                .last_run
                .as_ref()
                .map(|run| run.summary(true))
                .unwrap_or_else(|| "never run".into()),
        }
    }

    pub(crate) fn status_line(&self) -> String {
        let mut line = self.summary();
        if self.activity.is_none()
            && let Some(run) = &self.last_run
            && run.last_finished_at.is_some()
            && matches!(&run.outcome, Some(outcome) if !matches!(outcome, Outcome::Ok))
        {
            line.push_str("; ");
            line.push_str(&failure_hint(self.log.as_deref()));
        }
        for problem in &self.problems {
            line.push_str(" - ");
            line.push_str(problem);
        }
        line
    }
}

fn inspect_state(dir: &Path, key: &str) -> Result<(Option<Record>, Option<Activity>)> {
    let mut record = read_record(dir, key)?;
    let unfinished = |r: &Record| r.last_started_at.is_some() && r.last_finished_at.is_none();
    let mut activity = None;
    if record.as_ref().is_some_and(unfinished) {
        // A probe must not briefly take the run lock out from under an arriving supervisor.
        let _admission = admission_lock(dir, key)?;
        let available = try_run_lock(dir, key)?;
        record = read_record(dir, key)?;
        if record.as_ref().is_some_and(unfinished) {
            activity = Some(if available.is_some() {
                Activity::Abandoned
            } else {
                Activity::Running
            });
        }
    }
    if record.as_ref().is_some_and(|r| {
        r.last_dispatched_at
            .is_some_and(|claim| Some(claim) > r.last_started_at || Some(claim) == r.clock_reset_at)
    }) {
        activity = Some(Activity::Dispatched);
    }
    Ok((record, activity))
}

pub(crate) fn listings(config: &Config, file: &Path, dir: &Path) -> BTreeMap<String, Listing> {
    let now = Local::now();
    config
        .dreams
        .iter()
        .map(|(key, value)| {
            let mut row = Listing {
                key: key.clone(),
                name: key.clone(),
                description: None,
                schedule: None,
                next_slot: None,
                last_run: None,
                activity: None,
                log: None,
                problems: Vec::new(),
            };
            match parse_job(key, value) {
                Ok(job) => {
                    match schedule(&job.schedule).and_then(|cron| {
                        cron.find_next_occurrence(&now, false)
                            .context("check schedule for a reachable fire time")
                    }) {
                        Ok(next) => row.next_slot = Some(next.to_utc()),
                        Err(error) => row.problems.push(format!("{error:#}")),
                    }
                    if let Err(error) = executable(&job, file) {
                        row.problems.push(format!("{error:#}"));
                    }
                    row.name = job.name.unwrap_or_else(|| key.clone());
                    row.description = job.description;
                    row.schedule = Some(job.schedule);
                }
                Err(error) => row.problems.push(format!("{error:#}")),
            }
            if validate_key(key).is_ok() {
                row.log = Some(log_path(dir, key));
                match inspect_state(dir, key) {
                    Ok((record, activity)) => {
                        row.last_run = record.and_then(Record::into_last_run);
                        row.activity = activity;
                    }
                    Err(error) => row.problems.push(format!("{error:#}")),
                }
            }
            (key.clone(), row)
        })
        .collect()
}

fn list(config: &Config, file: &Path, dir: &Path, format: OutputFormat) -> Result<()> {
    let rows = listings(config, file, dir);
    if matches!(format, OutputFormat::Json) {
        return output(&serde_json::to_string_pretty(
            &serde_json::json!({"dreams": rows}),
        )?);
    }
    if rows.is_empty() {
        return output("No dreams configured. Add [dreams.<key>] to config.toml.");
    }
    let mut table = new_table();
    table.set_header(
        [
            "key",
            "name",
            "schedule",
            "next (local)",
            "last run",
            "description / problems",
        ]
        .map(crate::header_cell),
    );
    for row in rows.into_values() {
        let details = row
            .description
            .as_deref()
            .into_iter()
            .chain(row.problems.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        table.add_row([
            &row.key,
            &row.name,
            row.schedule.as_deref().unwrap_or_default(),
            &row.next_slot
                .map(|t| t.with_timezone(&Local).to_rfc3339())
                .unwrap_or_default(),
            &row.summary(),
            &details,
        ]);
    }
    output(&table.to_string())
}

pub(crate) async fn dispatch(
    command: DreamCmd,
    file: PathBuf,
    storage: Option<StorageUrl>,
) -> Result<bool> {
    let file = std::path::absolute(file)?;
    let config = Config::load(&file)?;
    let dir = syncstate::pond_state_dir();
    let DreamCmd::Run {
        key: wanted,
        format,
        claimed_at,
    } = command
    else {
        list(&config, &file, &dir, command.format())?;
        return Ok(true);
    };
    if let Some(key) = &wanted
        && !config.dreams.contains_key(key)
    {
        let keys = config.dreams.keys().cloned().collect::<Vec<_>>().join(", ");
        bail!("unknown dream {key:?}; configured keys: [{keys}]");
    }
    let storage = resolve_storage_location(storage, &config)
        .context("fix [storage].path or pass --storage-path")
        .map(|url| url.connection_url());
    let foreground = wanted.is_some() && claimed_at.is_none();
    let mut runs = BTreeMap::new();
    for (key, value) in &config.dreams {
        if wanted.as_ref().is_some_and(|wanted| wanted != key) {
            continue;
        }
        let result: Result<Run> = async {
            let url = storage
                .as_ref()
                .map_err(|error| anyhow::anyhow!("{error:#}"))?;
            let job = parse_job(key, value)?;
            let tick = Tick {
                dir: &dir,
                config: &file,
                storage: url.as_str(),
            };
            if wanted.is_some() {
                schedule(&job.schedule)?;
                tick.run_one(key, &job, claimed_at).await
            } else {
                tick.dispatch_one(key, &job)
            }
        }
        .await;
        let run = result.unwrap_or_else(|e| Run::Error {
            error: format!("{e:#}"),
        });
        runs.insert(key, run);
    }

    let mut ok = true;
    for (key, run) in &runs {
        if run.failed(foreground) {
            ok = false;
            let log = (!matches!(run, Run::Error { .. })).then(|| log_path(&dir, key));
            let _ = writeln!(
                std::io::stderr().lock(),
                "{key}: {}; {}",
                run.summary(),
                failure_hint(log.as_deref())
            );
        }
    }
    // After a dream failure, output errors are dropped so the exit status keeps that failure;
    // otherwise a broken pipe ends the command successfully, as for any other output.
    let write_result = |line: &str| {
        if ok {
            output(line)
        } else {
            let _ = writeln!(std::io::stdout().lock(), "{line}");
            Ok(())
        }
    };
    match format {
        OutputFormat::Json => {
            write_result(&serde_json::to_string_pretty(
                &serde_json::json!({"dreams": runs}),
            )?)?;
        }
        OutputFormat::Text => {
            for (key, run) in runs {
                if !run.failed(foreground) && (wanted.is_some() || matches!(run, Run::Dispatched)) {
                    write_result(&format!("{key}: {}", run.summary()))?;
                }
            }
        }
    }
    Ok(ok)
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, reason = "tests fail by panicking")]

    use super::*;
    use chrono::TimeZone;

    #[test]
    fn run_json_omits_dispatch_detail_and_tags_supervisor_outcomes() {
        use serde_json::{json, to_value};
        assert_eq!(
            to_value(Run::Dispatched).unwrap(),
            json!({"status": "dispatched"})
        );
        assert_eq!(
            to_value(Outcome::TimedOut).unwrap(),
            json!({"kind": "timed_out"})
        );
        let failure = Outcome::SupervisionFailed {
            error: "wait failed".into(),
        };
        assert_eq!(
            to_value(failure).unwrap(),
            json!({"kind": "supervision_failed", "error": "wait failed"})
        );
    }

    #[test]
    fn due_is_exclusive_at_start_and_coalesces_missed_slots() {
        let now = Local
            .with_ymd_and_hms(2025, 1, 15, 12, 0, 0)
            .single()
            .unwrap();
        let cron = schedule("*/15 * * * *").unwrap();
        let mut state = Record::new(now.to_utc());
        assert!(!due(&cron, &state, now).unwrap());
        assert!(!due(&cron, &state, now + chrono::Duration::minutes(14)).unwrap());
        assert!(due(&cron, &state, now + chrono::Duration::minutes(15)).unwrap());
        let late = now + chrono::Duration::minutes(59);
        assert!(due(&cron, &state, late).unwrap());
        // A second tick sees the reservation even before the supervisor writes its start.
        state.last_dispatched_at = Some(late.to_utc());
        assert!(!due(&cron, &state, late).unwrap());
        state.last_dispatched_at = None;
        state.last_started_at = Some(late.to_utc());
        assert!(!due(&cron, &state, late).unwrap());
        let next_hour = now + chrono::Duration::hours(1);
        assert!(due(&cron, &state, next_hour).unwrap());
        state.last_finished_at = Some(next_hour.to_utc());
        assert!(!due(&cron, &state, next_hour).unwrap());
    }

    #[tokio::test]
    async fn stale_supervisor_and_failed_spawn_preserve_the_claim() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let tick = Tick {
            dir,
            config: dir,
            storage: "local",
        };
        let path = state_path(dir, "test");
        let job = DreamConfig {
            schedule: "* * * * *".into(),
            command: "missing".into(),
            name: None,
            description: None,
        };
        let now = Utc::now();
        let mut record = Record::new(now);
        let previous = now - chrono::Duration::minutes(2);
        record.last_dispatched_at = Some(previous);
        syncstate::write_json_atomic(dir, &path, &record).unwrap();
        let before = fs::read(&path).unwrap();
        assert!(matches!(
            tick.run_one("test", &job, Some(now)).await.unwrap(),
            Run::NotDue
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(
            tick.claim_and_spawn(
                &path,
                record,
                now,
                std::process::Command::new(dir.join("missing-supervisor"))
            )
            .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn backwards_clock_rebases_once_and_preserves_history() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let tick = Tick {
            dir,
            config: dir,
            storage: "local",
        };
        let job = DreamConfig {
            schedule: "* * * * *".into(),
            command: std::env::current_exe().unwrap(),
            name: None,
            description: None,
        };
        let future = Utc::now() + chrono::Duration::days(30);
        let mut record = Record::new(future);
        record.last_finished_at = Some(future);
        syncstate::write_json_atomic(dir, &state_path(dir, "test"), &record).unwrap();
        assert!(matches!(
            tick.dispatch_one("test", &job).unwrap(),
            Run::NotDue
        ));
        let record = read_record(dir, "test").unwrap().unwrap();
        assert_eq!(record.last_finished_at, Some(future));
        assert!(
            due(
                &schedule(&job.schedule).unwrap(),
                &record,
                Local::now() + chrono::Duration::minutes(1)
            )
            .unwrap()
        );
    }

    #[test]
    fn cron_accepts_standard_ranges_lists_and_steps() {
        let cron = schedule("*/30 9-22 * * 1,3-5").unwrap();
        let at = Utc.with_ymd_and_hms(2025, 1, 13, 9, 0, 0).unwrap();
        assert_eq!(
            cron.find_next_occurrence(&at, false).unwrap(),
            at + chrono::Duration::minutes(30)
        );
        for bad in ["@daily", "* * * *", "0 * * * * *", "x * * * *"] {
            assert!(schedule(bad).is_err());
        }
    }

    #[test]
    fn keys_are_portable_single_file_components() {
        for valid in ["a", "log-1", "3_x", "con"] {
            assert!(validate_key(valid).is_ok());
        }
        for bad in [
            "",
            "A",
            "-a",
            "../a",
            "a.b",
            "a/b",
            "a\\b",
            "é",
            &"a".repeat(65),
        ] {
            assert!(validate_key(bad).is_err());
        }
    }

    #[test]
    fn state_round_trip_and_lock_skip() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let held = try_run_lock(dir, "test").unwrap().unwrap();
        assert!(try_run_lock(dir, "test").unwrap().is_none());
        assert!(try_run_lock(dir, "another").unwrap().is_some());
        assert!(read_record(dir, "test").unwrap().is_none());
        let now = Utc::now();
        syncstate::write_json_atomic(dir, &state_path(dir, "test"), &Record::new(now)).unwrap();
        assert_eq!(
            read_record(dir, "test").unwrap().unwrap().first_seen_at,
            now
        );
        let duplicate = held.0.try_clone().unwrap();
        drop(held);
        assert!(try_run_lock(dir, "test").unwrap().is_some());
        drop(duplicate);
    }

    #[tokio::test]
    async fn claimed_run_keeps_the_log_opened_by_the_tick() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let tick = Tick {
            dir,
            config: dir,
            storage: "local",
        };
        let claim = Utc::now();
        let mut record = Record::new(claim);
        record.last_dispatched_at = Some(claim);
        syncstate::write_json_atomic(dir, &state_path(dir, "test"), &record).unwrap();
        let log = tick.rotate_and_open_log("test").unwrap();
        File::options()
            .write(true)
            .open(log_path(dir, "test"))
            .unwrap()
            .set_len(LOG_LIMIT + 1)
            .unwrap();
        let job = DreamConfig {
            schedule: "* * * * *".into(),
            command: "missing".into(),
            name: None,
            description: None,
        };
        let run = tick.run_one("test", &job, Some(claim)).await.unwrap();
        assert!(matches!(
            run,
            Run::Finished(LastRun {
                outcome: Some(Outcome::FailedToStart { .. }),
                ..
            })
        ));
        assert!(log.metadata().unwrap().len() > LOG_LIMIT + 1);
        assert!(!dir.join("dream-test.log.1").exists());
    }

    #[test]
    fn oversized_log_replaces_one_backup() {
        let tmp = tempfile::tempdir().unwrap();
        let tick = Tick {
            dir: tmp.path(),
            config: tmp.path(),
            storage: "local",
        };
        let backup = tmp.path().join("dream-x.log.1");
        fs::write(&backup, "previous").unwrap();
        File::create(tmp.path().join("dream-x.log"))
            .unwrap()
            .set_len(LOG_LIMIT + 1)
            .unwrap();
        let log = tick.rotate_and_open_log("x").unwrap();
        assert_eq!(log.metadata().unwrap().len(), 0);
        assert_eq!(fs::metadata(backup).unwrap().len(), LOG_LIMIT + 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn normal_exit_cleans_up_background_children() {
        use tokio::io::AsyncReadExt;
        let mut child = Command::new("/bin/sh")
            .args(["-c", "trap '' TERM; sleep 120 & exit 13"])
            .process_group(0)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut pipe = child.stdout.take().unwrap();
        assert!(matches!(
            wait_for_child(child, RUN_LIMIT, std::future::pending())
                .await
                .unwrap(),
            Outcome::ExitCode { code: 13 }
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(30), pipe.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_the_process_group_and_reaps_the_child() {
        use tokio::io::AsyncReadExt;
        // A surviving grandchild would keep the pipe open after the shell was reaped.
        let mut child = Command::new("/bin/sh")
            .args(["-c", "trap '' TERM; sleep 120 & echo ready; wait"])
            .process_group(0)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut pipe = child.stdout.take().unwrap();
        let mut ready = [0; 6];
        pipe.read_exact(&mut ready).await.unwrap();
        assert_eq!(&ready, b"ready\n");
        assert!(matches!(
            wait_for_child(child, Duration::from_millis(10), std::future::pending())
                .await
                .unwrap(),
            Outcome::TimedOut
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(30), pipe.read(&mut ready))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}
