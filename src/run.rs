//! Non-blocking SwanLab experiment run handle with background batch uploader and offline backup.

use crate::api::{
    ApiClient, ColumnUpload, CreateExperimentParams, LogMetricDto, ProfileKind, ScalarMetricDto,
};
use crate::credentials::{resolve_api_host, resolve_api_key, resolve_mode, resolve_web_host};
use crate::error::{Error, Result};
use crate::types::{
    ApiKey, ColumnType, LogLevel, ResumeMode, RunInfo, RunMode, RunState, auto_section_name,
    default_color, default_experiment_name, format_utc_timestamp,
};
use chrono::Utc;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const CHANNEL_CAPACITY: usize = 4096;
const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_BATCH_SIZE: usize = 128;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(600);

/// Builder for configuring and launching a SwanLab [`Run`].
#[derive(Clone, Debug)]
pub struct InitBuilder {
    project: String,
    workspace: Option<String>,
    experiment_name: Option<String>,
    description: Option<String>,
    tags: Vec<String>,
    group: Option<String>,
    job_type: Option<String>,
    config: Value,
    public: bool,
    mode: Option<RunMode>,
    api_key: Option<String>,
    api_host: Option<String>,
    web_host: Option<String>,
    log_dir: Option<PathBuf>,
    run_id: Option<String>,
    resume: ResumeMode,
    flush_interval: Duration,
    batch_size: usize,
    http_timeout: Duration,
}

impl InitBuilder {
    /// Starts configuring a SwanLab run for `project`.
    #[must_use]
    pub fn new(project: impl Into<String>) -> Self {
        Self {
            project: project.into(),
            workspace: None,
            experiment_name: None,
            description: None,
            tags: Vec::new(),
            group: None,
            job_type: None,
            config: Value::Object(Map::new()),
            public: false,
            mode: None,
            api_key: None,
            api_host: None,
            web_host: None,
            log_dir: None,
            run_id: None,
            resume: ResumeMode::Never,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
            batch_size: DEFAULT_BATCH_SIZE,
            http_timeout: DEFAULT_HTTP_TIMEOUT,
        }
    }

    /// Sets the target workspace/organization username (defaults to authenticated user).
    #[must_use]
    pub fn workspace(mut self, workspace: impl Into<String>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }

    /// Sets the experiment display name (auto-generated from SwanLab's palette if omitted).
    #[must_use]
    pub fn experiment_name(mut self, name: impl Into<String>) -> Self {
        self.experiment_name = Some(name.into());
        self
    }

    /// Sets a human-readable experiment description.
    #[must_use]
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Adds a single experiment tag.
    #[must_use]
    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        let t = tag.into();
        if !t.trim().is_empty() {
            self.tags.push(t);
        }
        self
    }

    /// Replaces the experiment tag list.
    #[must_use]
    pub fn tags<I, S>(mut self, tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tags = tags
            .into_iter()
            .map(Into::into)
            .filter(|s| !s.trim().is_empty())
            .collect();
        self
    }

    /// Sets the experiment group (`cluster` in SwanLab).
    #[must_use]
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Sets the job type (`job` in SwanLab, e.g. `"train"`, `"eval"`).
    #[must_use]
    pub fn job_type(mut self, job_type: impl Into<String>) -> Self {
        self.job_type = Some(job_type.into());
        self
    }

    /// Attaches structured hyperparameters/configuration as JSON (must be a JSON object or value).
    #[must_use]
    pub fn config(mut self, config: Value) -> Self {
        self.config = config;
        self
    }

    /// Sets project visibility when creating a new project (`false` = private by default).
    #[must_use]
    pub const fn public(mut self, public: bool) -> Self {
        self.public = public;
        self
    }

    /// Sets the run mode (`Cloud`, `Offline`, or `Disabled`). Overrides `SWANLAB_MODE`.
    #[must_use]
    pub const fn mode(mut self, mode: RunMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// Sets an explicit API key (overrides `SWANLAB_API_KEY` and `~/.swanlab/.netrc`).
    #[must_use]
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Sets the SwanLab REST API host (defaults to `SWANLAB_API_HOST` or `https://api.swanlab.cn`).
    #[must_use]
    pub fn api_host(mut self, api_host: impl Into<String>) -> Self {
        self.api_host = Some(api_host.into());
        self
    }

    /// Sets the SwanLab web host used to build dashboard links (defaults to `https://swanlab.cn`).
    #[must_use]
    pub fn web_host(mut self, web_host: impl Into<String>) -> Self {
        self.web_host = Some(web_host.into());
        self
    }

    /// Sets the directory for offline local backups (defaults to `SWANLAB_LOG_DIR` or `./swanlog`).
    #[must_use]
    pub fn log_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.log_dir = Some(dir.into());
        self
    }

    /// Sets an explicit experiment ID for resuming a previous run.
    #[must_use]
    pub fn resume(mut self, run_id: impl Into<String>, mode: ResumeMode) -> Self {
        self.run_id = Some(run_id.into());
        self.resume = mode;
        self
    }

    /// Configures how frequently buffered metrics are flushed by the background thread.
    #[must_use]
    pub const fn flush_interval(mut self, interval: Duration) -> Self {
        self.flush_interval = interval;
        self
    }

    /// Configures the scalar batch threshold that triggers an immediate flush.
    #[must_use]
    pub const fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Configures the per-request HTTP timeout.
    #[must_use]
    pub const fn http_timeout(mut self, timeout: Duration) -> Self {
        self.http_timeout = timeout;
        self
    }

    /// Initializes the SwanLab run and spawns the background uploader when active.
    pub fn start(self) -> Result<Run> {
        let project = self.project.trim().to_owned();
        if project.is_empty() {
            return Err(Error::InvalidConfig {
                field: "project",
                reason: "project name must not be empty".into(),
            });
        }
        let batch_size = self.batch_size.max(1);
        let flush_interval = if self.flush_interval.is_zero() {
            DEFAULT_FLUSH_INTERVAL
        } else {
            self.flush_interval
        };
        let mode = resolve_mode(self.mode)?;

        match mode {
            RunMode::Disabled => {
                let info = RunInfo {
                    mode,
                    username: self.workspace.unwrap_or_else(|| "local".into()),
                    project,
                    project_id: String::new(),
                    experiment_id: format!("disabled-{}", Utc::now().timestamp_millis()),
                    experiment_name: self
                        .experiment_name
                        .unwrap_or_else(|| default_experiment_name(0)),
                    slug: String::new(),
                    created_at: format_utc_timestamp(Utc::now()),
                    web_url: None,
                };
                Ok(Run {
                    info,
                    backend: RunBackend::Disabled,
                    finished: true,
                })
            }
            RunMode::Offline => {
                let base_dir = self
                    .log_dir
                    .or_else(|| std::env::var_os("SWANLAB_LOG_DIR").map(PathBuf::from))
                    .unwrap_or_else(|| PathBuf::from("swanlog"));
                let now = Utc::now();
                let exp_id = self
                    .run_id
                    .unwrap_or_else(|| format!("run-{}", now.format("%Y%m%d_%H%M%S")));
                let exp_name = self.experiment_name.unwrap_or_else(|| exp_id.clone());
                let run_dir = base_dir.join(&exp_id);
                fs::create_dir_all(&run_dir).map_err(|source| Error::Io {
                    path: run_dir.clone(),
                    source,
                })?;
                let info = RunInfo {
                    mode,
                    username: self.workspace.unwrap_or_else(|| "offline".into()),
                    project,
                    project_id: String::new(),
                    experiment_id: exp_id.clone(),
                    experiment_name: exp_name,
                    slug: exp_id,
                    created_at: format_utc_timestamp(now),
                    web_url: None,
                };
                write_json_file(&run_dir.join("meta.json"), &json!(info))?;
                write_json_file(&run_dir.join("config.json"), &self.config)?;
                let metrics_path = run_dir.join("metrics.jsonl");
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&metrics_path)
                    .map_err(|source| Error::Io {
                        path: metrics_path.clone(),
                        source,
                    })?;

                let (tx, rx) = mpsc::sync_channel(CHANNEL_CAPACITY);
                let worker = thread::Builder::new()
                    .name("swanlab-offline".into())
                    .spawn(move || {
                        run_offline_worker(rx, BufWriter::new(file), run_dir, flush_interval);
                    })
                    .map_err(|source| Error::Io {
                        path: metrics_path,
                        source,
                    })?;

                Ok(Run {
                    info,
                    backend: RunBackend::Active {
                        tx,
                        worker: Some(worker),
                    },
                    finished: false,
                })
            }
            RunMode::Cloud => {
                let api_host = resolve_api_host(self.api_host.as_deref())?;
                let web_host = resolve_web_host(self.web_host.as_deref())?;
                let explicit_key = match self.api_key {
                    Some(raw) => Some(ApiKey::new(raw)?),
                    None => None,
                };
                let api_key = resolve_api_key(explicit_key, &api_host)?;
                let client = ApiClient::connect(&api_host, api_key, self.http_timeout)?;
                let project_dto =
                    client.get_or_create_project(self.workspace.as_deref(), &project, self.public)?;

                let owner = if !project_dto.group.username.is_empty() {
                    project_dto.group.username.clone()
                } else {
                    self.workspace
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| client.username())
                };
                let exp_index = project_dto.count.experiments;
                let exp_name = self
                    .experiment_name
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| default_experiment_name(exp_index));
                let color = default_color(exp_index).to_owned();

                let (exp_dto, _is_new) =
                    client.create_or_resume_experiment(&CreateExperimentParams {
                        username: owner.clone(),
                        project: project.clone(),
                        name: exp_name,
                        description: self.description,
                        color,
                        job_type: self.job_type,
                        group: self.group,
                        tags: self.tags,
                        run_id: self.run_id,
                        resume: self.resume,
                    })?;

                let web_url = format!(
                    "{}/@{}/{}/runs/{}",
                    web_host.as_str(),
                    owner,
                    project,
                    exp_dto.cuid
                );

                // Best-effort initial config + system metadata upload.
                if !is_empty_object(&self.config) {
                    let config_payload = wrap_config_for_swanlab(&self.config);
                    if let Err(err) = client.upload_profile(
                        &owner,
                        &project,
                        &exp_dto.cuid,
                        ProfileKind::Config,
                        &config_payload,
                    ) {
                        eprintln!("swanlab-sdk warning: failed uploading config: {err}");
                    }
                }
                let metadata = collect_host_metadata();
                if let Err(err) = client.upload_profile(
                    &owner,
                    &project,
                    &exp_dto.cuid,
                    ProfileKind::Metadata,
                    &metadata,
                ) {
                    eprintln!("swanlab-sdk warning: failed uploading host metadata: {err}");
                }

                let info = RunInfo {
                    mode,
                    username: owner.clone(),
                    project: project.clone(),
                    project_id: project_dto.cuid.clone(),
                    experiment_id: exp_dto.cuid.clone(),
                    experiment_name: exp_dto.name,
                    slug: exp_dto.slug,
                    created_at: exp_dto.created_at,
                    web_url: Some(web_url),
                };

                let (tx, rx) = mpsc::sync_channel(CHANNEL_CAPACITY);
                let worker_ctx = CloudWorkerCtx {
                    client,
                    username: owner,
                    project,
                    project_id: project_dto.cuid,
                    experiment_id: exp_dto.cuid,
                    flush_interval,
                    batch_size,
                };
                let worker = thread::Builder::new()
                    .name("swanlab-uploader".into())
                    .spawn(move || run_cloud_worker(rx, worker_ctx))
                    .map_err(|source| Error::Io {
                        path: PathBuf::from("swanlab-uploader"),
                        source,
                    })?;

                Ok(Run {
                    info,
                    backend: RunBackend::Active {
                        tx,
                        worker: Some(worker),
                    },
                    finished: false,
                })
            }
        }
    }
}

enum WorkerMsg {
    Scalars(Vec<ScalarMetricDto>),
    Log(LogMetricDto),
    Config(Value),
    Flush(SyncSender<()>),
    Finish(RunState),
}

enum RunBackend {
    Disabled,
    Active {
        tx: SyncSender<WorkerMsg>,
        worker: Option<JoinHandle<()>>,
    },
}

/// Live handle to an active SwanLab experiment.
///
/// Metric logging methods enqueue onto a bounded background channel and return immediately so
/// network jitter never stalls training loops. Dropping a [`Run`] without calling [`Self::finish`]
/// flushes pending metrics and marks the run as [`RunState::Aborted`].
pub struct Run {
    info: RunInfo,
    backend: RunBackend,
    finished: bool,
}

impl Run {
    /// Returns immutable metadata (project/experiment CUIDs, web URL, etc.) for this run.
    #[must_use]
    pub const fn info(&self) -> &RunInfo {
        &self.info
    }

    /// Returns the SwanLab Cloud web dashboard URL, if running in `Cloud` mode.
    #[must_use]
    pub fn web_url(&self) -> Option<&str> {
        self.info.web_url.as_deref()
    }

    /// Logs a batch of named scalar metrics at `step` (non-blocking).
    pub fn log<K, I>(&self, step: i64, metrics: I) -> Result<()>
    where
        K: Into<String>,
        I: IntoIterator<Item = (K, f64)>,
    {
        let RunBackend::Active { tx, .. } = &self.backend else {
            return Ok(());
        };
        let now = Utc::now();
        let batch: Vec<ScalarMetricDto> = metrics
            .into_iter()
            .map(|(k, v)| ScalarMetricDto::new(k, step, v, now))
            .collect();
        if batch.is_empty() {
            return Ok(());
        }
        tx.send(WorkerMsg::Scalars(batch))
            .map_err(|_| Error::UploaderClosed)
    }

    /// Logs a single scalar metric at `step` (non-blocking).
    pub fn log_scalar(&self, key: impl Into<String>, step: i64, value: f64) -> Result<()> {
        self.log(step, std::iter::once((key, value)))
    }

    /// Logs a structured `BTreeMap<String, f64>` of metrics at `step` (non-blocking).
    pub fn log_map(&self, step: i64, metrics: &BTreeMap<String, f64>) -> Result<()> {
        self.log(step, metrics.iter().map(|(k, &v)| (k.as_str(), v)))
    }

    /// Uploads a console log line at `step` (non-blocking).
    pub fn log_console(&self, level: LogLevel, step: i64, message: impl Into<String>) -> Result<()> {
        let RunBackend::Active { tx, .. } = &self.backend else {
            return Ok(());
        };
        tx.send(WorkerMsg::Log(LogMetricDto::new(
            level,
            step,
            message,
            Utc::now(),
        )))
        .map_err(|_| Error::UploaderClosed)
    }

    /// Updates experiment config hyperparameters on the server (non-blocking).
    pub fn update_config(&self, config: Value) -> Result<()> {
        let RunBackend::Active { tx, .. } = &self.backend else {
            return Ok(());
        };
        tx.send(WorkerMsg::Config(config))
            .map_err(|_| Error::UploaderClosed)
    }

    /// Blocks until all previously queued metrics and logs have been flushed.
    pub fn flush(&self) -> Result<()> {
        let RunBackend::Active { tx, .. } = &self.backend else {
            return Ok(());
        };
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        tx.send(WorkerMsg::Flush(ack_tx))
            .map_err(|_| Error::UploaderClosed)?;
        ack_rx.recv().map_err(|_| Error::UploaderClosed)
    }

    /// Flushes all pending metrics and marks the run as [`RunState::Finished`].
    pub fn finish(self) -> Result<()> {
        self.finish_with_state(RunState::Finished)
    }

    /// Flushes all pending metrics and marks the run with an explicit [`RunState`].
    pub fn finish_with_state(mut self, state: RunState) -> Result<()> {
        self.shutdown(state);
        Ok(())
    }

    fn shutdown(&mut self, state: RunState) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let RunBackend::Active { tx, worker } = &mut self.backend {
            let _ = tx.send(WorkerMsg::Finish(state));
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        self.shutdown(RunState::Aborted);
    }
}

struct CloudWorkerCtx {
    client: ApiClient,
    username: String,
    project: String,
    project_id: String,
    experiment_id: String,
    flush_interval: Duration,
    batch_size: usize,
}

fn run_cloud_worker(rx: mpsc::Receiver<WorkerMsg>, ctx: CloudWorkerCtx) {
    let mut known_columns: HashSet<String> = HashSet::new();
    let mut pending_columns: Vec<ColumnUpload> = Vec::new();
    let mut pending_scalars: Vec<ScalarMetricDto> = Vec::new();
    let mut pending_logs: Vec<LogMetricDto> = Vec::new();
    let mut last_flush = Instant::now();
    let mut last_heartbeat = Instant::now();

    let flush_all = |known: &mut HashSet<String>,
                     cols: &mut Vec<ColumnUpload>,
                     scalars: &mut Vec<ScalarMetricDto>,
                     logs: &mut Vec<LogMetricDto>| {
        if !cols.is_empty() {
            if let Err(err) = ctx.client.upload_columns(&ctx.username, &ctx.project, cols) {
                eprintln!("swanlab-sdk warning: failed uploading columns: {err}");
                // Keep keys unregistered so we retry on next flush if transient.
                if err.is_retryable() {
                    for c in cols.iter() {
                        known.remove(&c.key);
                    }
                }
            }
            cols.clear();
        }
        if !scalars.is_empty() {
            if let Err(err) = ctx
                .client
                .upload_scalars(&ctx.project_id, &ctx.experiment_id, scalars)
            {
                eprintln!("swanlab-sdk warning: failed uploading {} scalars: {err}", scalars.len());
            }
            scalars.clear();
        }
        if !logs.is_empty() {
            if let Err(err) = ctx
                .client
                .upload_logs(&ctx.project_id, &ctx.experiment_id, logs)
            {
                eprintln!("swanlab-sdk warning: failed uploading {} logs: {err}", logs.len());
            }
            logs.clear();
        }
    };

    loop {
        let wait = ctx
            .flush_interval
            .saturating_sub(last_flush.elapsed())
            .min(HEARTBEAT_INTERVAL.saturating_sub(last_heartbeat.elapsed()))
            .max(Duration::from_millis(50));

        match rx.recv_timeout(wait) {
            Ok(WorkerMsg::Scalars(items)) => {
                for item in items {
                    if known_columns.insert(item.key.clone()) {
                        let kind = if item.key.starts_with("__swanlab__.") {
                            ColumnType::System
                        } else {
                            ColumnType::Float
                        };
                        let section = auto_section_name(&item.key);
                        pending_columns.push(ColumnUpload::new(item.key.clone(), kind, section));
                    }
                    pending_scalars.push(item);
                }
                if pending_scalars.len() >= ctx.batch_size {
                    flush_all(
                        &mut known_columns,
                        &mut pending_columns,
                        &mut pending_scalars,
                        &mut pending_logs,
                    );
                    last_flush = Instant::now();
                }
            }
            Ok(WorkerMsg::Log(entry)) => {
                pending_logs.push(entry);
                if pending_logs.len() >= ctx.batch_size {
                    flush_all(
                        &mut known_columns,
                        &mut pending_columns,
                        &mut pending_scalars,
                        &mut pending_logs,
                    );
                    last_flush = Instant::now();
                }
            }
            Ok(WorkerMsg::Config(cfg)) => {
                let wrapped = wrap_config_for_swanlab(&cfg);
                if let Err(err) = ctx.client.upload_profile(
                    &ctx.username,
                    &ctx.project,
                    &ctx.experiment_id,
                    ProfileKind::Config,
                    &wrapped,
                ) {
                    eprintln!("swanlab-sdk warning: failed updating config: {err}");
                }
            }
            Ok(WorkerMsg::Flush(ack)) => {
                flush_all(
                    &mut known_columns,
                    &mut pending_columns,
                    &mut pending_scalars,
                    &mut pending_logs,
                );
                last_flush = Instant::now();
                let _ = ack.send(());
            }
            Ok(WorkerMsg::Finish(state)) => {
                flush_all(
                    &mut known_columns,
                    &mut pending_columns,
                    &mut pending_scalars,
                    &mut pending_logs,
                );
                if let Err(err) = ctx.client.stop_experiment(
                    &ctx.username,
                    &ctx.project,
                    &ctx.experiment_id,
                    state,
                ) {
                    eprintln!("swanlab-sdk warning: failed reporting final state {state:?}: {err}");
                }
                break;
            }
            Err(RecvTimeoutError::Timeout) => {
                if last_flush.elapsed() >= ctx.flush_interval {
                    flush_all(
                        &mut known_columns,
                        &mut pending_columns,
                        &mut pending_scalars,
                        &mut pending_logs,
                    );
                    last_flush = Instant::now();
                }
                if last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL {
                    if let Err(err) = ctx.client.send_heartbeat(&ctx.experiment_id) {
                        eprintln!("swanlab-sdk warning: heartbeat failed: {err}");
                    }
                    last_heartbeat = Instant::now();
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                flush_all(
                    &mut known_columns,
                    &mut pending_columns,
                    &mut pending_scalars,
                    &mut pending_logs,
                );
                let _ = ctx.client.stop_experiment(
                    &ctx.username,
                    &ctx.project,
                    &ctx.experiment_id,
                    RunState::Aborted,
                );
                break;
            }
        }
    }
}

fn run_offline_worker(
    rx: mpsc::Receiver<WorkerMsg>,
    mut writer: BufWriter<File>,
    run_dir: PathBuf,
    flush_interval: Duration,
) {
    let mut last_flush = Instant::now();
    loop {
        let wait = flush_interval
            .saturating_sub(last_flush.elapsed())
            .max(Duration::from_millis(50));
        match rx.recv_timeout(wait) {
            Ok(WorkerMsg::Scalars(items)) => {
                for item in items {
                    let line = json!({ "type": "scalar", "metric": item });
                    let _ = writeln!(writer, "{line}");
                }
            }
            Ok(WorkerMsg::Log(entry)) => {
                let line = json!({ "type": "log", "metric": entry });
                let _ = writeln!(writer, "{line}");
            }
            Ok(WorkerMsg::Config(cfg)) => {
                let _ = write_json_file(&run_dir.join("config.json"), &cfg);
            }
            Ok(WorkerMsg::Flush(ack)) => {
                let _ = writer.flush();
                last_flush = Instant::now();
                let _ = ack.send(());
            }
            Ok(WorkerMsg::Finish(state)) => {
                let _ = writer.flush();
                let _ = write_json_file(
                    &run_dir.join("state.json"),
                    &json!({
                        "state": state.as_str(),
                        "finishedAt": format_utc_timestamp(Utc::now()),
                    }),
                );
                break;
            }
            Err(RecvTimeoutError::Timeout) => {
                let _ = writer.flush();
                last_flush = Instant::now();
            }
            Err(RecvTimeoutError::Disconnected) => {
                let _ = writer.flush();
                break;
            }
        }
    }
}

fn is_empty_object(v: &Value) -> bool {
    matches!(v, Value::Null) || matches!(v, Value::Object(m) if m.is_empty())
}

/// Formats flat config keys into SwanLab's `{ key: { value, sort, desc } }` profile schema.
///
/// Entries that are already `{ "value": ... }` objects are preserved as-is.
fn wrap_config_for_swanlab(raw: &Value) -> Value {
    let Value::Object(map) = raw else {
        return json!({
            "config": {
                "value": raw,
                "desc": "",
                "sort": 0,
            }
        });
    };
    let mut out = Map::with_capacity(map.len());
    for (idx, (k, v)) in map.iter().enumerate() {
        let already_wrapped = matches!(v, Value::Object(inner) if inner.contains_key("value") && inner.contains_key("sort"));
        if already_wrapped {
            out.insert(k.clone(), v.clone());
        } else {
            out.insert(
                k.clone(),
                json!({
                    "value": v,
                    "desc": "",
                    "sort": idx,
                }),
            );
        }
    }
    Value::Object(out)
}

fn collect_host_metadata() -> Value {
    let cpus = thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    let hostname = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_default();
    json!({
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "hostname": hostname,
        "cpu_cores": cpus,
        "sdk": "swanlab-sdk-rs",
        "sdk_version": env!("CARGO_PKG_VERSION"),
    })
}

fn write_json_file(path: &Path, value: &Value) -> Result<()> {
    let text = serde_json::to_string_pretty(value).map_err(|e| Error::InvalidConfig {
        field: "json",
        reason: e.to_string(),
    })?;
    fs::write(path, format!("{text}\n")).map_err(|source| Error::Io {
        path: path.to_owned(),
        source,
    })
}
