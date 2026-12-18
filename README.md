# swanlab-sdk-rs

Native Rust SDK for [SwanLab](https://swanlab.cn) experiment tracking—pure synchronous Rust (`ureq`), zero Python or async runtime required, wire-compatible with SwanLab Cloud and self-hosted backends.

## Features

- **Wire-compatible SwanLab REST protocol**:
  - Dual-mode auth: `GET /api/auth/verify` (`Authorization: ApiKey <key>`) with automatic fallback to legacy `POST /api/login/api_key` (`sid` cookie + 7-day proactive refresh).
  - Credential discovery via `InitBuilder::api_key`, `SWANLAB_API_KEY`, `~/.swanlab/.netrc`, or `~/.netrc`.
  - Automatic project lookup/creation, experiment creation/resume, config & host metadata upload, `/` auto-sectioned series registration, batched `/api/house/metrics` scalar & console log ingestion, 30s session heartbeats, and final `FINISHED` / `CRASHED` / `ABORTED` reporting.
- **Non-blocking hot path**: `Run::log` enqueues onto a bounded `mpsc::sync_channel` and flushes in batches on a dedicated background thread with retry/backoff, never stalling your training loop.
- **Three modes**: `RunMode::Cloud`, `RunMode::Offline` (local JSONL backup), and `RunMode::Disabled` (zero-overhead no-op).
- **Live JSONL tailer example**: Stream an already-running `training.jsonl` into SwanLab via `cargo run --example tail_jsonl`.

## Quick Start

```rust
use serde_json::json;
use swanlab_sdk::{RunMode, init};

fn main() -> swanlab_sdk::Result<()> {
    let run = init("surprise-mimic")
        .experiment_name("g1-mimic-10k")
        .tags(["g1", "grounded"])
        .config(json!({ "worlds": 2048, "horizon": 64 }))
        .mode(RunMode::Cloud) // reads SWANLAB_API_KEY or ~/.swanlab/.netrc
        .start()?;

    if let Some(url) = run.web_url() {
        println!("Track run at: {url}");
    }

    for step in 0..100 {
        run.log(step, [
            ("train/reward", 0.08 + step as f64 * 1e-4),
            ("train/loss", -10.0 - step as f64 * 0.02),
            ("reward/foot_pos", 0.013),
        ])?;
    }

    run.finish()?;
    Ok(())
}
```

## Streaming an Existing `training.jsonl`

```bash
SWANLAB_API_KEY=<your-key> cargo run --release --example tail_jsonl -- \
  --file /path/to/training.jsonl \
  --project surprise-mimic \
  --name g1-mimic-10k \
  --follow
```

## Environment Variables

| Variable | Meaning |
|---|---|
| `SWANLAB_API_KEY` | SwanLab Cloud / self-hosted API key |
| `SWANLAB_API_HOST` | Override API base host (default `https://api.swanlab.cn`) |
| `SWANLAB_WEB_HOST` | Override dashboard host (default `https://swanlab.cn`) |
| `SWANLAB_MODE` | Default mode: `cloud` / `offline` / `disabled` |
| `SWANLAB_LOG_DIR` | Offline log output root (default `./swanlog`) |

## License

Dual-licensed under MIT or Apache-2.0.
