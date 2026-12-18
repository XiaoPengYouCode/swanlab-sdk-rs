//! Stream an existing or actively growing JSONL training log (such as `training.jsonl`)
//! into SwanLab in real time.
//!
//! Usage:
//! ```bash
//! SWANLAB_API_KEY=... cargo run --example tail_jsonl -- \
//!   --file /path/to/training.jsonl \
//!   --project surprise-mimic \
//!   --name g1-unitree43-10k \
//!   --follow
//! ```

use serde_json::Value;
use std::env;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::thread;
use std::time::Duration;
use swanlab_sdk::{LogLevel, RunMode, init};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let mut file_path: Option<PathBuf> = None;
    let mut project = String::from("surprise-mimic");
    let mut name: Option<String> = None;
    let mut mode = RunMode::Cloud;
    let mut follow = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => file_path = args.next().map(PathBuf::from),
            "--project" => {
                if let Some(v) = args.next() {
                    project = v;
                }
            }
            "--name" => name = args.next(),
            "--mode" => {
                if let Some(v) = args.next() {
                    mode = v.parse()?;
                }
            }
            "--follow" => follow = true,
            other => {
                return Err(format!("unknown flag: {other}").into());
            }
        }
    }

    let path = file_path.ok_or("missing required --file <path/to/training.jsonl>")?;
    let mut builder = init(project).mode(mode).job_type("train");
    if let Some(exp_name) = name {
        builder = builder.experiment_name(exp_name);
    }
    if let Some(run_json_path) = path.parent().map(|dir| dir.join("run.json"))
        && let Ok(text) = std::fs::read_to_string(&run_json_path)
        && let Ok(cfg) = serde_json::from_str::<Value>(&text)
    {
        builder = builder.config(cfg);
    }
    let run = builder.start()?;
    if let Some(url) = run.web_url() {
        eprintln!("SwanLab dashboard: {url}");
    }

    let file = File::open(&path)?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut count = 0usize;

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            if !follow {
                break;
            }
            thread::sleep(Duration::from_secs(2));
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(row) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let step = row
            .get("update")
            .and_then(Value::as_i64)
            .unwrap_or(count as i64);

        let mut scalars: Vec<(String, f64)> = Vec::new();
        for (field, key) in [
            ("reward", "train/reward"),
            ("loss", "train/loss"),
            ("actor_loss", "train/actor_loss"),
            ("critic_loss", "train/critic_loss"),
            ("done_frac", "train/done_frac"),
            ("step_s", "perf/step_s"),
            ("forward_s", "perf/forward_s"),
            ("backward_s", "perf/backward_s"),
            ("optimizer_s", "perf/optimizer_s"),
            ("elapsed_s", "perf/elapsed_s"),
            ("env_steps", "train/env_steps"),
        ] {
            if let Some(v) = row.get(field).and_then(Value::as_f64) {
                scalars.push((key.to_owned(), v));
            }
        }
        if let Some(metrics) = row.get("metrics").and_then(Value::as_object) {
            for (k, v) in metrics {
                if let Some(num) = v.as_f64() {
                    scalars.push((k.clone(), num));
                }
            }
        }
        if let Some(curr) = row.get("curriculum").and_then(Value::as_object) {
            for (k, v) in curr {
                if let Some(num) = v.as_f64() {
                    scalars.push((format!("curriculum/{k}"), num));
                }
            }
        }
        run.log(step, scalars)?;
        if count == 0 || (count + 1).is_multiple_of(50) {
            let rew = row.get("reward").and_then(Value::as_f64).unwrap_or(0.0);
            let loss = row.get("loss").and_then(Value::as_f64).unwrap_or(0.0);
            let done = row.get("done_frac").and_then(Value::as_f64).unwrap_or(0.0);
            let step_s = row.get("step_s").and_then(Value::as_f64).unwrap_or(0.0);
            run.log_console(
                LogLevel::Info,
                step,
                format!("upd {step} rew={rew:+.4} loss={loss:+.4} done={done:.3} ({step_s:.2}s)"),
            )?;
        }
        count += 1;
    }

    run.finish()?;
    eprintln!("Synced {count} updates to SwanLab.");
    Ok(())
}
