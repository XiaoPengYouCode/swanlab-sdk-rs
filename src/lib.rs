//! Native Rust SDK for [SwanLab](https://swanlab.cn) experiment tracking.
//!
//! `swanlab-sdk` speaks SwanLab's native HTTP REST protocol directly—no Python runtime or async
//! executor required. Metric logging is non-blocking and batched on a dedicated background thread
//! with periodic session heartbeats and automatic retry on transient failures.
//!
//! # Quick Start
//!
//! ```no_run
//! use serde_json::json;
//! use swanlab_sdk::{RunMode, init};
//!
//! let run = init("my-rl-project")
//!     .experiment_name("g1-mimic-10k")
//!     .tags(["g1", "grounded"])
//!     .config(json!({ "worlds": 2048, "horizon": 64 }))
//!     .mode(RunMode::Offline)
//!     .start()?;
//!
//! run.log(0, [("train/loss", -3.48), ("train/reward", 0.061)])?;
//! run.finish()?;
//! # Ok::<(), swanlab_sdk::Error>(())
//! ```

pub mod api;
pub mod credentials;
pub mod error;
pub mod run;
pub mod types;

pub use error::{Error, Result};
pub use run::{InitBuilder, Run};
pub use types::{
    ApiKey, ColumnType, DEFAULT_API_HOST, DEFAULT_WEB_HOST, HostUrl, LogLevel, ResumeMode, RunInfo,
    RunMode, RunState,
};

/// Creates a new [`InitBuilder`] for configuring and starting a SwanLab experiment run.
#[must_use]
pub fn init(project: impl Into<String>) -> InitBuilder {
    InitBuilder::new(project)
}
