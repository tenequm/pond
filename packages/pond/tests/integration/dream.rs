#![expect(clippy::unwrap_used, reason = "tests fail by panicking")]

use std::{
    fs,
    process::Command,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tempfile::tempdir;

use crate::support::sandboxed_pond;

fn assert_no_scheduling_fields(doc: &Value) {
    let json = doc.to_string();
    for field in ["first_seen_at", "clock_reset_at", "last_dispatched_at"] {
        assert!(!json.contains(&format!(r#""{field}":"#)), "{json}");
    }
}

#[test]
fn binary_runs_operator_executable_and_records_each_outcome() {
    let temp = tempdir().unwrap();
    let dir = temp.path();
    let file = dir.join("config.toml");
    let source = dir.join("fixture.rs");
    let exe = format!("fixture with space{}", std::env::consts::EXE_SUFFIX);
    fs::write(
        &source,
        r#"
        fn main() {
            use std::{env, io::Read};
            assert_eq!(env::args_os().count(), 1);
            assert_eq!(std::io::stdin().read(&mut [0]).unwrap(), 0);
            let key = env::var("POND_DREAM").unwrap();
            let dir = env::current_exe().unwrap().parent().unwrap().to_owned();
            std::fs::write(dir.join(&key), "").unwrap();
            let peer = if key == "success" { "failure" } else { "success" };
            let started = std::time::Instant::now();
            while !dir.join(peer).exists() || !dir.join("release").exists() {
                assert!(started.elapsed().as_secs() < 180, "due dreams must run concurrently");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            println!("key={key}");
            println!("storage={}", env::var("POND_STORAGE_PATH").unwrap());
            println!("state={}", env::var("XDG_STATE_HOME").unwrap());
            println!("config={}", env::var("POND_CONFIG_FILE").unwrap());
            eprintln!("stderr={}", env::var("DREAM_FIXTURE").unwrap());
            if key == "failure" { std::process::exit(13); }
        }
    "#,
    )
    .unwrap();
    assert!(
        Command::new("rustc")
            .arg(source)
            .arg("-o")
            .arg(dir.join(&exe))
            .status()
            .unwrap()
            .success()
    );
    let jobs = ["success", "failure"]
        .map(|key| format!("[dreams.{key}]\nschedule = '* * * * *'\ncommand = '{exe}'\n"))
        .join("");
    fs::write(&file, &jobs).unwrap();
    let root = dir.join("pinned");
    let state = if cfg!(windows) {
        root.clone()
    } else {
        root.join("pond")
    };
    let storage = "s3+https://unused.invalid/bucket/test?creds=work";
    let dream = || {
        let mut cmd = sandboxed_pond(&temp);
        cmd.arg("--state-dir")
            .arg(&root)
            .arg("--config-file")
            .arg(&file)
            .arg("--storage-path")
            .arg(storage)
            .arg("dream")
            .env("TZ", "America/New_York")
            .env("DREAM_FIXTURE", "inherited");
        cmd
    };
    let run = |args: &[&str], ok: bool| -> Value {
        let out = dream()
            .args(args)
            .args(["--format", "json"])
            .output()
            .unwrap();
        assert_eq!(
            out.status.success(),
            ok,
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let doc = serde_json::from_slice(&out.stdout).unwrap();
        assert_no_scheduling_fields(&doc);
        doc
    };
    let initial = run(&["list"], true);
    let rows = initial["dreams"].as_object().unwrap();
    assert_eq!(rows.len(), 2);
    for key in ["success", "failure"] {
        assert_eq!(rows[key]["key"], key);
        assert!(rows[key]["next_slot"].as_str().unwrap().ends_with('Z'));
    }
    assert!(!state.exists());
    let first = run(&["run"], true);
    let baseline = run(&["list"], true);
    for key in ["success", "failure"] {
        assert_eq!(first["dreams"][key], json!({"status":"not_due"}));
        assert_eq!(baseline["dreams"][key].get("last_run"), Some(&Value::Null));
        let p = state.join(format!("dream-{key}.json"));
        let mut record: Value = serde_json::from_slice(&fs::read(&p).unwrap()).unwrap();
        assert!(record["last_started_at"].is_null());
        record["first_seen_at"] = "2024-01-01T00:00:00Z".into();
        if key == "failure" {
            // A dead supervisor left a start but no outcome or live lock.
            record["last_started_at"] = "2024-01-01T00:01:00Z".into();
        }
        fs::write(p, serde_json::to_vec(&record).unwrap()).unwrap();
    }
    let lock = fs::File::options()
        .read(true)
        .write(true)
        .open(state.join("dream-success.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    assert_eq!(
        run(&["run", "success"], false)["dreams"]["success"]["status"],
        "still_running"
    );
    drop(lock);
    assert_eq!(
        run(&["list"], true)["dreams"]["failure"]["activity"],
        "abandoned"
    );
    let ticks = std::thread::scope(|scope| {
        let other = scope.spawn(|| run(&["run"], true));
        [run(&["run"], true), other.join().unwrap()]
    });
    let deadline = Instant::now() + Duration::from_secs(120);
    for key in ["success", "failure"] {
        assert_eq!(
            ticks
                .iter()
                .filter(|tick| tick["dreams"][key]["status"] == "dispatched")
                .count(),
            1
        );
        while !dir.join(key).exists() {
            assert!(Instant::now() < deadline, "missing {key} readiness");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let busy = run(&["run"], true);
    for key in ["success", "failure"] {
        assert_eq!(busy["dreams"][key], json!({"status":"still_running"}));
    }
    let busy_text = dream().arg("run").output().unwrap();
    assert!(busy_text.status.success());
    assert!(busy_text.stdout.is_empty() && busy_text.stderr.is_empty());
    let running = run(&["list"], true);
    let row = &running["dreams"]["failure"];
    assert_eq!(row["activity"], "running");
    assert!(row["last_run"]["last_started_at"].is_string());
    assert_eq!(row["last_run"].get("last_finished_at"), Some(&Value::Null));
    fs::write(dir.join("release"), "").unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let listing = run(&["list"], true);
        let rows = listing["dreams"].as_object().unwrap();
        if rows
            .values()
            .all(|row| row["last_run"]["last_finished_at"].is_string())
        {
            assert_eq!(
                rows["failure"]["last_run"]["outcome"],
                json!({"kind":"exit_code","code":13})
            );
            assert_eq!(rows["success"]["last_run"]["outcome"], json!({"kind":"ok"}));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "missing supervisor completion: {listing}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let run_result = run(&["run", "failure"], false);
    let finished = &run_result["dreams"]["failure"];
    assert_eq!(finished["status"], "finished");
    let detail = &finished["detail"];
    assert!(detail["last_started_at"].is_string());
    assert!(detail["last_finished_at"].is_string());
    assert_eq!(detail["outcome"], json!({"kind":"exit_code","code":13}));
    assert!(detail["duration_secs"].is_f64());
    assert_eq!(detail.as_object().unwrap().len(), 4);
    let record: Value =
        serde_json::from_slice(&fs::read(state.join("dream-failure.json")).unwrap()).unwrap();
    assert_eq!(record["outcome"], detail["outcome"]);
    assert_eq!(record["duration_secs"], detail["duration_secs"]);
    let mut status_cmd = sandboxed_pond(&temp);
    status_cmd
        .arg("--state-dir")
        .arg(&root)
        .arg("--config-file")
        .arg(&file)
        .arg("status");
    let status = status_cmd.output().unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let text = String::from_utf8(status.stdout).unwrap();
    let failure_log = state.join("dream-failure.log");
    assert!(
        text.lines().any(|line| {
            line.contains("failure:")
                && line.contains(" ago - FAILED: exit 13")
                && line.contains("pond dream list")
                && line.contains(failure_log.to_str().unwrap())
        }),
        "{text}"
    );
    let status = status_cmd.args(["--format", "json"]).output().unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_no_scheduling_fields(&status);
    let failure = &status["local"]["dreams"]["failure"];
    assert_eq!(&failure["last_run"], detail);
    assert_eq!(failure["problems"], serde_json::json!([]));
    assert_eq!(failure["key"], "failure");
    assert_eq!(failure["schedule"], "* * * * *");
    assert_eq!(
        failure["last_run"],
        run(&["list"], true)["dreams"]["failure"]["last_run"]
    );
    let log = fs::read_to_string(&failure_log).unwrap();
    assert_eq!(log.lines().filter(|l| l.starts_with("=== ")).count(), 2);
    for expected in [
        "key=failure",
        "stderr=inherited",
        &format!("config={}", file.display()),
        &format!("storage={storage}"),
        &format!("state={}", root.display()),
    ] {
        assert_eq!(
            log.lines().filter(|l| *l == expected).count(),
            2,
            "{expected}"
        );
    }
    let listed = dream().arg("list").output().unwrap();
    assert!(
        String::from_utf8(listed.stdout)
            .unwrap()
            .contains(" ago - ok in ")
    );
    let success = dream().args(["run", "success"]).output().unwrap();
    assert!(success.status.success());
    assert!(
        String::from_utf8(success.stdout)
            .unwrap()
            .starts_with("success: ok in ")
    );
    let failed = dream().args(["run", "failure"]).output().unwrap();
    assert_eq!(failed.status.code(), Some(1));
    assert!(failed.stdout.is_empty());
    let stderr = String::from_utf8(failed.stderr).unwrap();
    assert_eq!(stderr.matches("failure:").count(), 1, "{stderr}");
    assert!(
        stderr
            .lines()
            .any(|line| line.starts_with("failure: FAILED: exit 13 in ")
                && line.contains("pond dream list")
                && line.contains(failure_log.to_str().unwrap()))
    );
    assert!(stderr.contains("one or more dreams did not complete"));
    fs::write(
        &file,
        format!(
            "{}[dreams.broken]\nschedule = 'broken'\ncommand = 'missing'\n",
            jobs.replace("* * * * *", "0 0 1 1 *")
        ),
    )
    .unwrap();
    let list = run(&["list"], true);
    assert_eq!(
        list["dreams"]["broken"]["problems"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let tick = run(&["run"], false);
    assert_eq!(
        tick["dreams"]["broken"],
        json!({"status": "error", "detail": {"error": "set schedule to a five-field cron expression"}})
    );
    assert!(tick["dreams"]["success"].is_object());
    assert_eq!(
        run(&["run", "broken"], false)["dreams"]["broken"]["status"],
        "error"
    );
    fs::write(
        &file,
        "[dreams.broken]\nschedule = '* * * * *'\ncommand = 'missing'",
    )
    .unwrap();
    let run_result = run(&["run", "broken"], false);
    let outcome = &run_result["dreams"]["broken"]["detail"]["outcome"];
    assert_eq!(outcome["kind"], "failed_to_start");
    assert!(outcome["error"].is_string());
    assert!(
        run(&["run", "unknown"], false)["error"]
            .as_str()
            .unwrap()
            .contains("broken")
    );
}

#[test]
fn broken_tick_output_preserves_failure_and_later_dispatch() {
    use std::process::Stdio;

    let closed_pipe = || {
        let (_, writer) = std::io::pipe().unwrap();
        Stdio::from(writer)
    };
    let read_only = fs::File::open(std::env::current_exe().unwrap()).unwrap();
    for (format, stdout, stderr) in [
        ("text", Stdio::piped(), closed_pipe()),
        ("json", closed_pipe(), Stdio::piped()),
        ("text", Stdio::piped(), Stdio::from(read_only)),
    ] {
        let temp = tempdir().unwrap();
        let dir = temp.path();
        let config = dir.join("config.toml");
        let state = if cfg!(windows) {
            dir.join("state")
        } else {
            dir.join("state/pond")
        };
        fs::create_dir_all(&state).unwrap();
        let record = state.join("dream-later.json");
        fs::write(&record, r#"{"first_seen_at":"2020-01-01T00:00:00Z"}"#).unwrap();
        fs::write(
            &config,
            format!(
                "[dreams.bad]\nschedule='invalid'\ncommand='missing'\n[dreams.later]\nschedule='* * * * *'\ncommand='{}'",
                crate::support::pond_bin().display()
            ),
        ).unwrap();
        let out = sandboxed_pond(&temp)
            .arg("--config-file")
            .arg(&config)
            .args(["dream", "run", "--format", format])
            .stdout(stdout)
            .stderr(stderr)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1));
        if format == "text" {
            let stdout = String::from_utf8(out.stdout).unwrap();
            assert!(stdout.contains("later: dispatched"), "{stdout}");
        } else {
            let stderr = String::from_utf8(out.stderr).unwrap();
            assert_eq!(stderr.matches("bad:").count(), 1, "{stderr}");
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let state: Value = serde_json::from_slice(&fs::read(&record).unwrap()).unwrap();
            if state["last_finished_at"].is_string() {
                assert!(state["outcome"].is_object());
                break;
            }
            assert!(
                Instant::now() < deadline,
                "later dream did not finish: {state}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.toml");
    fs::write(&config, "[dreams\n").unwrap();
    let out = sandboxed_pond(&temp)
        .arg("--config-file")
        .arg(&config)
        .args(["dream", "run", "--format", "json"])
        .stdout(closed_pipe())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
}

#[test]
fn malformed_entries_and_unstarted_claim_are_visible_per_dream() {
    let temp = tempdir().unwrap();
    let dir = temp.path();
    let file = dir.join("config.toml");
    let state = if cfg!(windows) {
        dir.join("state")
    } else {
        dir.join("state/pond")
    };
    let text_tick = || {
        sandboxed_pond(&temp)
            .arg("--config-file")
            .arg(&file)
            .args(["dream", "run"])
            .output()
            .unwrap()
    };
    let exe = std::env::current_exe().unwrap();
    fs::write(
        &file,
        format!(
            "[dreams.idle]\nschedule='0 0 1 1 *'\ncommand='{}'",
            exe.display()
        ),
    )
    .unwrap();
    let idle = text_tick();
    assert!(idle.status.success());
    assert!(idle.stdout.is_empty() && idle.stderr.is_empty());
    fs::write(
        &file,
        "[dreams.missing]\nschedule='* * * * *'\ncommand='absent-executable'",
    )
    .unwrap();
    let tick = text_tick();
    assert_eq!(tick.status.code(), Some(1));
    assert!(tick.stdout.is_empty());
    let error = String::from_utf8(tick.stderr).unwrap();
    assert!(
        error.lines().any(|line| {
            line.contains("missing:")
                && line.contains(dir.join("absent-executable").to_str().unwrap())
                && line.contains("pond dream list")
        }),
        "{error}"
    );
    assert_eq!(error.lines().count(), 2, "{error}");
    assert!(
        error
            .lines()
            .last()
            .unwrap()
            .contains("one or more dreams did not complete")
    );
    assert!(!error.contains("dream-missing.log"), "{error}");
    assert!(!state.join("dream-missing.log").exists());
    assert!(!state.join("dream-missing.json").exists());
    fs::create_dir_all(&state).unwrap();
    fs::write(state.join("dream-claimed.json"), r#"{"first_seen_at":"2020-01-01T00:00:00Z","last_dispatched_at":"2024-01-01T00:00:00Z","last_started_at":"2023-01-01T00:00:00Z","last_finished_at":"2023-01-01T00:01:00Z","outcome":{"kind":"ok"}}"#).unwrap();
    let jobs = r#"
[dreams.claimed]
schedule = "* * * * *"
command = "missing"
[dreams.extra]
command = "missing"
schedule = "* * * * *"
args = []
[dreams.typed]
command = "missing"
schedule = 5
[dreams."../bad"]
schedule = "* * * * *"
command = "missing"
[dreams.absent]
schedule = "* * * * *"
"#;
    fs::write(&file, jobs).unwrap();
    let invoke = |args: &[&str], ok: bool| {
        let out = sandboxed_pond(&temp)
            .arg("--config-file")
            .arg(&file)
            .args(args)
            .output()
            .unwrap();
        assert_eq!(
            out.status.success(),
            ok,
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    for args in [vec!["dream", "list"], vec!["status"]] {
        let text = invoke(&args, true);
        assert!(text.contains("dispatched, never started"));
        assert!(!text.contains("dream-claimed.log"), "{text}");
        let log = state.join("dream-claimed.log");
        fs::write(&log, "").unwrap();
        let text = invoke(&args, true);
        assert!(text.contains("dispatched, never started"), "{text}");
        assert!(text.contains("dream-claimed.log"), "{text}");
        fs::remove_file(log).unwrap();
        let mut args = args;
        args.extend(["--format", "json"]);
        let doc: Value = serde_json::from_str(&invoke(&args, true)).unwrap();
        assert_no_scheduling_fields(&doc);
        for (key, problem) in [
            ("extra", "unknown field"),
            ("typed", "invalid type"),
            ("../bad", "rename dream"),
            ("absent", "missing field"),
        ] {
            let row = if args[0] == "status" {
                &doc["local"]["dreams"][key]
            } else {
                &doc["dreams"][key]
            };
            assert!(
                row["problems"][0].as_str().unwrap().contains(problem),
                "{row}"
            );
            assert!(row["last_run"].is_null());
        }
    }
    fs::write(
        &file,
        format!(
            "{jobs}\n[adapters.claude-code]\nenabled = true\npath = {:?}\n",
            dir.join("absent-source").display().to_string()
        ),
    )
    .unwrap();
    invoke(&["sync", "--dry-run", "--format", "json"], true);
    fs::write(
        &file,
        format!("{jobs}\n[storage]\npath = 'ftp://invalid/bucket'"),
    )
    .unwrap();
    let tick: Value =
        serde_json::from_str(&invoke(&["dream", "run", "--format", "json"], false)).unwrap();
    for key in ["claimed", "extra", "typed", "../bad", "absent"] {
        assert!(
            tick["dreams"][key]["detail"]["error"]
                .as_str()
                .unwrap()
                .contains("[storage].path"),
            "{tick}"
        );
    }
}

#[cfg(unix)]
#[test]
fn foreground_supervisor_records_interruptions_and_child_signals() {
    use crate::support::ChildGuard;
    use std::{os::unix::fs::PermissionsExt, process::Stdio};

    let temp = tempdir().unwrap();
    let dir = temp.path();
    let file = dir.join("config.toml");
    let script = dir.join("command");
    let state = dir.join("state/pond/dream-test.json");
    fs::write(
        &file,
        "[dreams.test]\nschedule='* * * * *'\ncommand='command'\n",
    )
    .unwrap();
    fs::write(&script, "#!/bin/sh\ntrap 'echo terminated > terminated; exit 0' TERM\necho ready > ready\nfor i in 1 2 3 4 5 6 7 8 9 10; do /bin/sleep 1; done\n").unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
    let run = || {
        let mut command = sandboxed_pond(&temp);
        command
            .current_dir(dir)
            .arg("--config-file")
            .arg(&file)
            .args(["dream", "run", "test", "--format", "json"])
            .stdout(Stdio::piped());
        command
    };
    for signal in ["-TERM", "-INT", "-HUP", "-QUIT"] {
        let mut supervisor = ChildGuard(run().spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dir.join("ready").exists() {
            assert!(supervisor.0.try_wait().unwrap().is_none());
            assert!(Instant::now() < deadline, "fixture did not start");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            Command::new("/bin/kill")
                .arg(signal)
                .arg(supervisor.0.id().to_string())
                .status()
                .unwrap()
                .success()
        );
        assert!(!supervisor.0.wait().unwrap().success());
        assert!(
            dir.join("terminated").exists(),
            "child missed its TERM grace period"
        );
        let record: Value = serde_json::from_slice(&fs::read(&state).unwrap()).unwrap();
        assert_eq!(record["outcome"], json!({"kind":"interrupted"}));
        assert!(record["last_finished_at"].is_string());
        fs::remove_file(dir.join("ready")).unwrap();
        fs::remove_file(dir.join("terminated")).unwrap();
    }

    fs::write(&script, "#!/bin/sh\nkill -TERM $$\n").unwrap();
    let exit = run().output().unwrap();
    assert!(!exit.status.success());
    let record: Value = serde_json::from_slice(&fs::read(state).unwrap()).unwrap();
    assert_eq!(
        record["outcome"],
        json!({"kind":"signal","signal":libc::SIGTERM})
    );
}
