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
use pond::config::{Config, DreamConfig};
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::{OutputFormat, StorageUrl, new_table, output, resolve_storage_location, syncstate};

const RUN_LIMIT: Duration = Duration::from_secs(3600);

#[derive(Debug, Subcommand)]
pub(crate) enum DreamCmd {
    /// Start all due dreams, or run one named dream immediately.
    Run {
        key: Option<String>,
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        format: OutputFormat,
    },
    /// Show schedules, next slots and last outcomes.
    List {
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

fn executable(job: &DreamConfig, config: &Path) -> Result<PathBuf> {
    let path = if let Ok(tail) = job.command.strip_prefix("~") {
        pond::config::home_dir()
            .context("cannot expand ~; set command to an absolute path")?
            .join(tail)
    } else {
        config
            .parent()
            .context("config has no parent directory")?
            .join(&job.command)
    };
    ensure!(
        path.is_absolute(),
        "set command to an absolute path or a path relative to the config file"
    );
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
#[serde(rename_all = "snake_case")]
enum Outcome {
    Ok,
    ExitCode(i32),
    #[cfg(unix)]
    Signal(i32),
    TimedOut,
    FailedToStart(String),
}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ok => f.write_str("ok"),
            Self::ExitCode(code) => write!(f, "exit {code}"),
            #[cfg(unix)]
            Self::Signal(signal) => write!(f, "signal {signal}"),
            Self::TimedOut => f.write_str("timed out"),
            Self::FailedToStart(error) => write!(f, "failed to start: {error}"),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    first_seen_at: DateTime<Utc>,
    last_started_at: Option<DateTime<Utc>>,
    last_finished_at: Option<DateTime<Utc>>,
    outcome: Option<Outcome>,
    duration_ms: Option<u64>,
}

impl Record {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            first_seen_at: now,
            last_started_at: None,
            last_finished_at: None,
            outcome: None,
            duration_ms: None,
        }
    }

    fn summary(&self) -> String {
        match (&self.outcome, self.last_started_at) {
            (Some(outcome), Some(start)) => format!(
                "{}  {outcome}  {} ms",
                start.with_timezone(&Local).to_rfc3339(),
                self.duration_ms.unwrap_or_default()
            ),
            (_, Some(start)) => format!("{}  unfinished", start.with_timezone(&Local).to_rfc3339()),
            _ => "never run".into(),
        }
    }
}

fn state_path(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("dream-{key}.json"))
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

pub(crate) fn last_outcomes(config: &Config) -> BTreeMap<String, String> {
    let dir = syncstate::pond_state_dir();
    config
        .dreams
        .keys()
        .map(|key| {
            let summary = match read_record(&dir, key) {
                Ok(Some(record)) => record.summary(),
                Ok(None) => "never run".into(),
                Err(error) => format!("{error:#}"),
            };
            (key.clone(), summary)
        })
        .collect()
}

struct Lock(File);

impl Drop for Lock {
    fn drop(&mut self) {
        // Release the open-file-description lock even if a concurrent fork still has a copy.
        let _ = self.0.unlock();
    }
}

fn try_lock(dir: &Path, key: &str) -> Result<Option<Lock>> {
    validate_key(key)?;
    fs::create_dir_all(dir)?;
    let path = dir.join(format!("dream-{key}.lock"));
    let file = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("cannot open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(Lock(file))),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => {
            Err(error).with_context(|| format!("cannot lock {}", path.display()))
        }
    }
}

fn due(cron: &Cron, state: Option<&Record>, now: DateTime<Local>) -> Result<bool> {
    let Some(state) = state else { return Ok(false) };
    let since = state
        .last_started_at
        .unwrap_or(state.first_seen_at)
        .with_timezone(&Local);
    Ok(cron
        .find_next_occurrence(&since, false)
        .context("check schedule for a reachable fire time")?
        <= now)
}

async fn wait_for_child(mut child: tokio::process::Child, limit: Duration) -> Result<Outcome> {
    if let Ok(status) = tokio::time::timeout(limit, child.wait()).await {
        let status = status.context("waiting for dream process")?;
        if status.success() {
            return Ok(Outcome::Ok);
        }
        #[cfg(unix)]
        if let Some(signal) = std::os::unix::process::ExitStatusExt::signal(&status) {
            return Ok(Outcome::Signal(signal));
        }
        return Ok(Outcome::ExitCode(
            status.code().context("child has no exit code")?,
        ));
    }
    #[cfg(unix)]
    {
        let pid = child.id().context("missing dream process group")? as i32;
        // SAFETY: the unreaped child leads a private process group with its pid as pgid.
        #[expect(unsafe_code, reason = "std cannot signal a Unix process group")]
        if unsafe { libc::kill(-pid, libc::SIGKILL) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error).context("killing timed-out dream process group");
            }
        }
    }
    #[cfg(windows)]
    child.start_kill()?;
    child.wait().await.context("reaping timed-out dream")?;
    Ok(Outcome::TimedOut)
}

struct Tick<'a> {
    dir: &'a Path,
    config: &'a Path,
    storage: &'a str,
    manual: bool,
}

impl Tick<'_> {
    async fn run_one(&self, key: &str, job: &DreamConfig) -> Result<Run> {
        let Some(_lock) = try_lock(self.dir, key)? else {
            return Ok(Run::StillRunning);
        };
        let now = Utc::now();
        let state = read_record(self.dir, key)?;
        let path = state_path(self.dir, key);
        if !self.manual {
            let cron = schedule(&job.schedule)?;
            if !due(&cron, state.as_ref(), now.with_timezone(&Local))? {
                if state.is_none() {
                    syncstate::write_json_atomic(self.dir, &path, &Record::new(now))?;
                }
                executable(job, self.config)?;
                return Ok(Run::NotDue);
            }
        }
        let mut record = Record::new(state.map_or(now, |r| r.first_seen_at));
        record.last_started_at = Some(now);
        syncstate::write_json_atomic(self.dir, &path, &record)?;
        let started = Instant::now();
        let spawn = self.spawn(key, job, now);
        let outcome = match spawn {
            Ok(child) => wait_for_child(child, RUN_LIMIT).await?,
            Err(error) => Outcome::FailedToStart(format!("{error:#}")),
        };
        record.last_finished_at = Some(Utc::now());
        record.duration_ms = Some(started.elapsed().as_millis() as u64);
        record.outcome = Some(outcome);
        syncstate::write_json_atomic(self.dir, &path, &record)?;
        Ok(Run::Finished(record))
    }

    fn spawn(
        &self,
        key: &str,
        job: &DreamConfig,
        now: DateTime<Utc>,
    ) -> Result<tokio::process::Child> {
        let log_path = self.dir.join(format!("dream-{key}.log"));
        let mut options = File::options();
        options.create(true).append(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut log = options
            .open(&log_path)
            .with_context(|| format!("check write access to {}", log_path.display()))?;
        if log.metadata()?.len() > 0 {
            // The previous command may have ended without a newline.
            writeln!(log)?;
        }
        writeln!(log, "=== {} ===", now.to_rfc3339())?;
        let path = executable(job, self.config)?;
        let stderr = log.try_clone()?;
        let mut command = Command::new(&path);
        command
            .env("POND_DREAM", key)
            .env("POND_CONFIG_FILE", self.config)
            .env("POND_STORAGE_PATH", self.storage)
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(stderr)
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        command
            .spawn()
            .with_context(|| format!("check that {} can execute", path.display()))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "detail")]
enum Run {
    StillRunning,
    NotDue,
    Finished(Record),
    Error(String),
}

impl Run {
    fn failed(&self, manual: bool) -> bool {
        match self {
            Self::Error(_) => true,
            Self::Finished(record) => {
                matches!(record.outcome, Some(Outcome::FailedToStart(_)))
                    || (manual && !matches!(record.outcome, Some(Outcome::Ok)))
            }
            _ => false,
        }
    }

    fn summary(&self) -> String {
        match self {
            Self::StillRunning => "still running".into(),
            Self::NotDue => "not due".into(),
            Self::Finished(record) => record.summary(),
            Self::Error(reason) => reason.clone(),
        }
    }
}

#[derive(Serialize)]
struct Listing<'a> {
    key: &'a str,
    name: &'a str,
    description: Option<&'a str>,
    schedule: &'a str,
    next_slot: Option<DateTime<Local>>,
    last_run: Option<Record>,
    problems: Vec<String>,
}

fn list(config: &Config, file: &Path, dir: &Path, format: OutputFormat) -> Result<()> {
    let mut rows = Vec::new();
    let now = Local::now();
    for (key, job) in &config.dreams {
        let mut problems = Vec::new();
        let next = schedule(&job.schedule).and_then(|cron| {
            cron.find_next_occurrence(&now, false)
                .context("check schedule for a reachable fire time")
        });
        let next_slot = next.map_err(|e| problems.push(format!("{e:#}"))).ok();
        if let Err(e) = executable(job, file) {
            problems.push(format!("{e:#}"));
        }
        let last_run = read_record(dir, key).unwrap_or_else(|e| {
            problems.push(format!("{e:#}"));
            None
        });
        rows.push(Listing {
            key,
            name: job.name.as_deref().unwrap_or(key),
            description: job.description.as_deref(),
            schedule: &job.schedule,
            next_slot,
            last_run,
            problems,
        });
    }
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
        .map(|h| {
            comfy_table::Cell::new(h).add_attributes(vec![
                comfy_table::Attribute::Dim,
                comfy_table::Attribute::Bold,
            ])
        }),
    );
    for row in rows {
        let details = row
            .description
            .into_iter()
            .chain(row.problems.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        table.add_row([
            row.key,
            row.name,
            row.schedule,
            &row.next_slot.map(|t| t.to_rfc3339()).unwrap_or_default(),
            &row.last_run
                .as_ref()
                .map(Record::summary)
                .unwrap_or_else(|| "never run".into()),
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
    let DreamCmd::Run { key, format } = command else {
        list(&config, &file, &dir, command.format())?;
        return Ok(true);
    };
    if let Some(key) = &key
        && !config.dreams.contains_key(key)
    {
        let keys = config.dreams.keys().cloned().collect::<Vec<_>>().join(", ");
        bail!("unknown dream {key:?}; configured keys: [{keys}]");
    }
    let url = resolve_storage_location(storage, &config)?.connection_url();
    let tick = Tick {
        dir: &dir,
        config: &file,
        storage: url.as_str(),
        manual: key.is_some(),
    };
    let runs = futures::future::join_all(
        config
            .dreams
            .iter()
            .filter(|(k, _)| key.as_ref().is_none_or(|wanted| wanted == *k))
            .map(|(key, job)| {
                let tick = &tick;
                async move {
                    let run = tick
                        .run_one(key, job)
                        .await
                        .unwrap_or_else(|e| Run::Error(format!("{e:#}")));
                    (key, run)
                }
            }),
    )
    .await;
    let ok = runs.iter().all(|(_, run)| !run.failed(tick.manual));
    match format {
        OutputFormat::Json => {
            let dreams = runs.into_iter().collect::<BTreeMap<_, _>>();
            output(&serde_json::to_string_pretty(
                &serde_json::json!({"dreams": dreams}),
            )?)?;
        }
        OutputFormat::Text => {
            for (key, run) in runs {
                output(&format!("{key}: {}", run.summary()))?;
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
    fn due_is_exclusive_at_start_and_coalesces_missed_slots() {
        let now = Local
            .with_ymd_and_hms(2025, 1, 15, 12, 0, 0)
            .single()
            .unwrap();
        let cron = schedule("*/15 * * * *").unwrap();
        assert!(!due(&cron, None, now).unwrap());
        let mut state = Record::new(now.to_utc());
        assert!(!due(&cron, Some(&state), now).unwrap());
        assert!(!due(&cron, Some(&state), now + chrono::Duration::minutes(14)).unwrap());
        assert!(due(&cron, Some(&state), now + chrono::Duration::minutes(15)).unwrap());
        let late = now + chrono::Duration::minutes(59);
        assert!(due(&cron, Some(&state), late).unwrap());
        state.last_started_at = Some(late.to_utc());
        assert!(!due(&cron, Some(&state), late).unwrap());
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
        let held = try_lock(dir, "test").unwrap().unwrap();
        assert!(try_lock(dir, "test").unwrap().is_none());
        assert!(try_lock(dir, "another").unwrap().is_some());
        assert!(read_record(dir, "test").unwrap().is_none());
        let now = Utc::now();
        syncstate::write_json_atomic(dir, &state_path(dir, "test"), &Record::new(now)).unwrap();
        assert_eq!(
            read_record(dir, "test").unwrap().unwrap().first_seen_at,
            now
        );
        drop(held);
        assert!(try_lock(dir, "test").unwrap().is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_the_process_group_and_reaps_the_child() {
        use tokio::io::AsyncReadExt;
        // A surviving grandchild would keep the pipe open after the shell was reaped.
        let mut child = Command::new("/bin/sh")
            .args(["-c", "sleep 30 & echo ready; wait"])
            .process_group(0)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut pipe = child.stdout.take().unwrap();
        let mut ready = [0; 6];
        pipe.read_exact(&mut ready).await.unwrap();
        assert_eq!(&ready, b"ready\n");
        assert!(matches!(
            wait_for_child(child, Duration::from_millis(10))
                .await
                .unwrap(),
            Outcome::TimedOut
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), pipe.read(&mut ready))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}
