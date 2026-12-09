#![expect(clippy::unwrap_used, reason = "tests fail by panicking")]

use std::{
    fs,
    process::Command,
    time::{Duration, Instant},
};

use serde_json::Value;
use tempfile::tempdir;

use crate::support::sandboxed_pond;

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
    let state = dir.join("state");
    let state = if cfg!(windows) {
        state
    } else {
        state.join("pond")
    };
    let storage = "s3+https://unused.invalid/bucket/test?creds=work";
    let run = |args: &[&str], ok: bool| -> Value {
        let out = sandboxed_pond(&temp)
            .arg("--config-file")
            .arg(&file)
            .arg("--storage-path")
            .arg(storage)
            .arg("dream")
            .args(args)
            .args(["--format", "json"])
            .env("DREAM_FIXTURE", "inherited")
            .output()
            .unwrap();
        assert_eq!(
            out.status.success(),
            ok,
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };
    assert_eq!(run(&["list"], true)["dreams"].as_array().unwrap().len(), 2);
    assert!(!state.exists());
    let first = run(&["run"], true);
    for key in ["success", "failure"] {
        assert_eq!(first["dreams"][key]["status"], "not_due");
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
        run(&["run", "success"], true)["dreams"]["success"]["status"],
        "still_running"
    );
    drop(lock);
    let tick = run(&["run"], true);
    for key in ["success", "failure"] {
        assert_eq!(tick["dreams"][key]["status"], "dispatched");
    }
    fs::write(dir.join("release"), "").unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let listing = run(&["list"], true);
        let rows = listing["dreams"].as_array().unwrap();
        if rows
            .iter()
            .all(|row| row["last_run"]["last_finished_at"].is_string())
        {
            assert_eq!(rows[0]["last_run"]["outcome"]["exit_code"], 13);
            assert_eq!(rows[1]["last_run"]["outcome"], "ok");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "missing supervisor completion: {listing}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    run(&["run", "failure"], false);
    let status = sandboxed_pond(&temp)
        .arg("--config-file")
        .arg(&file)
        .args(["status", "--format", "json"])
        .output()
        .unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert!(
        status["local"]["dreams"]["failure"]
            .as_str()
            .unwrap()
            .contains("exit 13")
    );
    let log = fs::read_to_string(state.join("dream-failure.log")).unwrap();
    assert_eq!(log.lines().filter(|l| l.starts_with("=== ")).count(), 2);
    for expected in [
        "key=failure",
        "stderr=inherited",
        &format!("config={}", file.display()),
        &format!("storage={storage}"),
    ] {
        assert_eq!(
            log.lines().filter(|l| *l == expected).count(),
            2,
            "{expected}"
        );
    }
    fs::write(
        &file,
        format!(
            "{}[dreams.broken]\nschedule = 'broken'\ncommand = 'missing'\n",
            jobs.replace("* * * * *", "0 0 1 1 *")
        ),
    )
    .unwrap();
    let list = run(&["list"], true);
    assert_eq!(list["dreams"][0]["problems"].as_array().unwrap().len(), 2);
    let tick = run(&["run"], false);
    assert_eq!(tick["dreams"]["broken"]["status"], "error");
    assert!(tick["dreams"]["success"].is_object());
    assert!(
        run(&["run", "broken"], false)["dreams"]["broken"]["detail"]["outcome"]["failed_to_start"]
            .is_string()
    );
    assert!(
        run(&["run", "unknown"], false)["error"]
            .as_str()
            .unwrap()
            .contains("success")
    );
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
        assert_eq!(record["outcome"], "interrupted");
        assert!(record["last_finished_at"].is_string());
        fs::remove_file(dir.join("ready")).unwrap();
        fs::remove_file(dir.join("terminated")).unwrap();
    }

    fs::write(&script, "#!/bin/sh\nkill -TERM $$\n").unwrap();
    let exit = run().output().unwrap();
    assert!(!exit.status.success());
    let record: Value = serde_json::from_slice(&fs::read(state).unwrap()).unwrap();
    assert_eq!(record["outcome"]["signal"], libc::SIGTERM);
}
