//! Wire-compatible REST client for SwanLab Cloud and self-hosted backends.
//!
//! Mirrors `SwanHubX/SwanLab`'s `core/internal/client/auth.go` and `core/internal/api/api.go`:
//! - Dual-mode auth: probes `GET /api/auth/verify` (`Authorization: ApiKey <key>`) and falls back
//!   on `404` to legacy `POST /api/login/api_key` (`Cookie: sid=<sid>` with 7-day proactive refresh).
//! - Project lookup/creation (`GET /api/project/{owner}/{project}`, `POST /api/projects/{owner}`,
//!   with legacy `POST /api/project` fallback).
//! - Experiment create-or-resume (`POST /api/project/{owner}/{project}/experiment`).
//! - Column registration (`POST /api/projects/{owner}/{project}/series`, chunked at 3000).
//! - Batched metric & log ingestion (`POST /api/house/metrics`, requiring HTTP `200`).
//! - Profile/config upload (`PUT /api/project/{owner}/{project}/runs/{id}/profile`).
//! - Heartbeat (`POST /api/house/experiments/{id}/heartbeat`).
//! - Terminal state update (`PUT /api/project/{owner}/{project}/runs/{id}/state`).

use crate::error::{Error, Result};
use crate::types::{
    ApiKey, ColumnType, HostUrl, LogLevel, ResumeMode, RunState, format_utc_timestamp,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

/// RFC 3986 unreserved characters (`ALPHA / DIGIT / "-" / "." / "_" / "~"`) remain unescaped
/// in URL path segments, matching Go's `url.PathEscape` behavior.
const PATH_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use ureq::Agent;

const API_PREFIX: &str = "/api";
const SDK_VERSION_HEADER: &str = "X-SwanLab-SDK-Version";
const REFRESH_BUFFER_DAYS: i64 = 7;
const COLUMN_CHUNK_SIZE: usize = 3000;
const DEFAULT_MAX_RETRIES: usize = 3;

fn null_as_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Authenticated user profile returned by SwanLab.
#[derive(Clone, Debug, Deserialize)]
pub struct AuthProfile {
    #[serde(default, deserialize_with = "null_as_default")]
    pub uid: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    pub username: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub name: String,
    #[serde(rename = "createdAt", default, deserialize_with = "null_as_default")]
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
struct LoginResponse {
    #[serde(default, deserialize_with = "null_as_default")]
    sid: String,
    #[serde(rename = "expiredAt", default, deserialize_with = "null_as_default")]
    expired_at: String,
    #[serde(rename = "userInfo", default, deserialize_with = "null_as_default")]
    user_info: LoginUserInfo,
}

#[derive(Debug, Default, Deserialize)]
struct LoginUserInfo {
    #[serde(default, deserialize_with = "null_as_default")]
    username: String,
}

/// Project metadata returned by SwanLab.
#[derive(Clone, Debug, Deserialize)]
pub struct ProjectDto {
    #[serde(default, deserialize_with = "null_as_default")]
    pub cuid: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub path: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub visibility: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub version: i32,
    #[serde(rename = "_count", default, deserialize_with = "null_as_default")]
    pub count: ProjectCountDto,
    #[serde(default, deserialize_with = "null_as_default")]
    pub group: ProjectGroupDto,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ProjectCountDto {
    #[serde(default, deserialize_with = "null_as_default")]
    pub experiments: usize,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ProjectGroupDto {
    #[serde(default, deserialize_with = "null_as_default")]
    pub username: String,
}

/// Experiment metadata returned by create-or-resume.
#[derive(Clone, Debug, Deserialize)]
pub struct ExperimentDto {
    #[serde(default, deserialize_with = "null_as_default")]
    pub cuid: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub slug: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub name: String,
    #[serde(rename = "createdAt", default, deserialize_with = "null_as_default")]
    pub created_at: String,
}

/// Parameters for creating or resuming an experiment.
#[derive(Clone, Debug)]
pub struct CreateExperimentParams {
    pub username: String,
    pub project: String,
    pub name: String,
    pub description: Option<String>,
    pub color: String,
    pub job_type: Option<String>,
    pub group: Option<String>,
    pub tags: Vec<String>,
    pub run_id: Option<String>,
    pub resume: ResumeMode,
}

/// Column definition payload for `POST /api/projects/{owner}/{project}/series`.
#[derive(Clone, Debug, Serialize)]
pub struct ColumnUpload {
    pub key: String,
    #[serde(rename = "type")]
    pub column_type: String,
    #[serde(rename = "sectionName", skip_serializing_if = "Option::is_none")]
    pub section_name: Option<String>,
    #[serde(rename = "xAxis", skip_serializing_if = "Option::is_none")]
    pub x_axis: Option<String>,
    #[serde(skip_serializing_if = "is_false")]
    pub hidden: bool,
}

impl ColumnUpload {
    #[must_use]
    pub fn new(key: impl Into<String>, kind: ColumnType, section_name: Option<String>) -> Self {
        Self {
            key: key.into(),
            column_type: kind.as_str().to_owned(),
            section_name,
            x_axis: None,
            hidden: false,
        }
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Single scalar metric point encoded for `POST /api/house/metrics`.
#[derive(Clone, Debug, Serialize)]
pub struct ScalarMetricDto {
    pub key: String,
    pub index: i64,
    pub data: Value,
    pub create_time: String,
}

impl ScalarMetricDto {
    /// Builds a scalar metric DTO, encoding non-finite values (`NaN`/`Inf`) as `"nan"`.
    #[must_use]
    pub fn new(key: impl Into<String>, step: i64, value: f64, at: DateTime<Utc>) -> Self {
        let data = if value.is_finite() {
            json!(value)
        } else {
            Value::String("nan".to_owned())
        };
        Self {
            key: key.into(),
            index: step,
            data,
            create_time: format_utc_timestamp(at),
        }
    }
}

/// Single console log line encoded for `POST /api/house/metrics`.
#[derive(Clone, Debug, Serialize)]
pub struct LogMetricDto {
    pub level: String,
    pub epoch: i64,
    pub message: String,
    pub create_time: String,
}

impl LogMetricDto {
    #[must_use]
    pub fn new(level: LogLevel, step: i64, message: impl Into<String>, at: DateTime<Utc>) -> Self {
        Self {
            level: level.as_str().to_owned(),
            epoch: step,
            message: message.into(),
            create_time: format_utc_timestamp(at),
        }
    }
}

/// Profile metadata section accepted by `PUT /api/project/{owner}/{project}/runs/{id}/profile`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileKind {
    Config,
    Metadata,
    Requirements,
    Conda,
}

impl ProfileKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Config => "config",
            Self::Metadata => "metadata",
            Self::Requirements => "requirements",
            Self::Conda => "conda",
        }
    }
}

enum AuthState {
    ApiKey {
        key: ApiKey,
        profile: AuthProfile,
    },
    Cookie {
        api_key: ApiKey,
        session: Mutex<CookieSession>,
    },
}

struct CookieSession {
    sid: String,
    expired_at: DateTime<Utc>,
    profile: AuthProfile,
}

/// Authenticated REST client targeting a SwanLab API server.
pub struct ApiClient {
    agent: Agent,
    api_base: String,
    sdk_version: String,
    auth: AuthState,
}

impl ApiClient {
    /// Authenticates against `api_host` using `api_key` and constructs a ready [`ApiClient`].
    pub fn connect(api_host: &HostUrl, api_key: ApiKey, timeout: Duration) -> Result<Self> {
        let config = Agent::config_builder()
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            .build();
        let agent: Agent = config.into();
        let api_base = format!("{}{API_PREFIX}", api_host.as_str());
        let sdk_version = format!("rust-{}", env!("CARGO_PKG_VERSION"));
        let auth = authenticate(&agent, &api_base, &sdk_version, api_key)?;
        Ok(Self {
            agent,
            api_base,
            sdk_version,
            auth,
        })
    }

    /// Returns the authenticated user's username.
    #[must_use]
    pub fn username(&self) -> String {
        match &self.auth {
            AuthState::ApiKey { profile, .. } => profile.username.clone(),
            AuthState::Cookie { session, .. } => session
                .lock()
                .map(|g| g.profile.username.clone())
                .unwrap_or_default(),
        }
    }

    /// Resolves an existing project or creates it if absent (`404`).
    pub fn get_or_create_project(
        &self,
        workspace: Option<&str>,
        project: &str,
        public: bool,
    ) -> Result<ProjectDto> {
        let authed = self.username();
        let owner = workspace
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&authed);
        let query_path = project_path(owner, project);

        match self.get_project(&query_path) {
            Ok(proj) => return Ok(proj),
            Err(err) if err.is_not_found() => {}
            Err(err) => return Err(err),
        }

        let visibility = if public { "PUBLIC" } else { "PRIVATE" };
        let create_path = format!("/projects/{}", encode_segment(owner));
        let create_body = json!({ "name": project, "visibility": visibility });
        match self.request_json("POST", &create_path, Some(&create_body), DEFAULT_MAX_RETRIES) {
            Ok(_) => {}
            Err(err) if err.is_not_found() => {
                // Legacy backend fallback (`POST /api/project`), treating 409 Conflict as existing.
                let legacy_body = json!({
                    "name": project,
                    "visibility": visibility,
                    "username": owner,
                });
                match self.request_json("POST", "/project", Some(&legacy_body), DEFAULT_MAX_RETRIES)
                {
                    Ok(_) => {}
                    Err(e) if e.status_code() == Some(409) => {}
                    Err(e) => return Err(e),
                }
            }
            Err(err) if err.status_code() == Some(409) => {}
            Err(err) => return Err(err),
        }

        self.get_project(&query_path)
    }

    fn get_project(&self, path: &str) -> Result<ProjectDto> {
        let (_, body) = self.request_json("GET", path, None, DEFAULT_MAX_RETRIES)?;
        let project: ProjectDto = serde_json::from_str(&body).map_err(|e| Error::Protocol {
            method: "GET",
            endpoint: format!("{}{path}", self.api_base),
            code: "invalid_project",
            message: format!("failed to decode project response: {e}"),
        })?;
        if project.cuid.is_empty() {
            return Err(Error::Protocol {
                method: "GET",
                endpoint: format!("{}{path}", self.api_base),
                code: "invalid_project",
                message: "project response missing cuid".into(),
            });
        }
        Ok(project)
    }

    /// Creates a new experiment or resumes an existing one, returning `(ExperimentDto, is_new)`.
    pub fn create_or_resume_experiment(
        &self,
        params: &CreateExperimentParams,
    ) -> Result<(ExperimentDto, bool)> {
        if params.resume == ResumeMode::Must {
            let run_id = params.run_id.as_deref().ok_or_else(|| Error::InvalidConfig {
                field: "run_id",
                reason: "run_id is required when resume mode is `must`".into(),
            })?;
            let run_path = format!(
                "{}/runs/{}",
                project_path(&params.username, &params.project),
                encode_segment(run_id)
            );
            self.request_json("GET", &run_path, None, DEFAULT_MAX_RETRIES)?;
        }

        let reported_at = format_utc_timestamp(Utc::now());
        let mut payload = serde_json::Map::new();
        payload.insert("name".into(), json!(params.name));
        if let Some(desc) = &params.description
            && !desc.is_empty()
        {
            payload.insert("description".into(), json!(desc));
        }
        payload.insert("createdAt".into(), json!(reported_at));
        payload.insert("colors".into(), json!([params.color, params.color]));
        if !params.tags.is_empty() {
            let labels: Vec<Value> = params.tags.iter().map(|t| json!({ "name": t })).collect();
            payload.insert("labels".into(), Value::Array(labels));
        }
        if let Some(job) = &params.job_type
            && !job.is_empty()
        {
            payload.insert("job".into(), json!(job));
        }
        if let Some(group) = &params.group
            && !group.is_empty()
        {
            payload.insert("cluster".into(), json!(group));
        }
        if let Some(cuid) = &params.run_id
            && !cuid.is_empty()
            && params.resume != ResumeMode::Never
        {
            payload.insert("cuid".into(), json!(cuid));
        }

        let path = format!("{}/experiment", project_path(&params.username, &params.project));
        let (status, body) = self.request_json(
            "POST",
            &path,
            Some(&Value::Object(payload)),
            DEFAULT_MAX_RETRIES,
        )?;
        if status != 200 && status != 201 {
            return Err(Error::Protocol {
                method: "POST",
                endpoint: format!("{}{path}", self.api_base),
                code: "unexpected_status",
                message: format!("experiment create returned unexpected status {status}"),
            });
        }
        let mut exp: ExperimentDto = serde_json::from_str(&body).map_err(|e| Error::Protocol {
            method: "POST",
            endpoint: format!("{}{path}", self.api_base),
            code: "invalid_experiment",
            message: format!("failed to decode experiment response: {e}"),
        })?;
        if exp.cuid.is_empty() {
            return Err(Error::Protocol {
                method: "POST",
                endpoint: format!("{}{path}", self.api_base),
                code: "invalid_experiment",
                message: "experiment response missing cuid".into(),
            });
        }
        let is_new = status == 201;
        if is_new && exp.created_at.is_empty() {
            exp.created_at = reported_at;
        }
        if exp.slug.is_empty() {
            exp.slug = exp.cuid.clone();
        }
        if exp.name.is_empty() {
            exp.name = params.name.clone();
        }
        Ok((exp, is_new))
    }

    /// Uploads experiment profile metadata (`config`, `metadata`, `requirements`, or `conda`).
    pub fn upload_profile(
        &self,
        username: &str,
        project: &str,
        experiment_id: &str,
        kind: ProfileKind,
        content: &Value,
    ) -> Result<()> {
        let path = format!(
            "{}/runs/{}/profile",
            project_path(username, project),
            encode_segment(experiment_id)
        );
        let body = json!({ kind.as_str(): content });
        self.request_json("PUT", &path, Some(&body), DEFAULT_MAX_RETRIES)?;
        Ok(())
    }

    /// Registers metric columns/series in chunks of 3000.
    pub fn upload_columns(
        &self,
        username: &str,
        project: &str,
        columns: &[ColumnUpload],
    ) -> Result<()> {
        if columns.is_empty() {
            return Ok(());
        }
        let path = format!(
            "/projects/{}/{}/series",
            encode_segment(username),
            encode_segment(project)
        );
        for chunk in columns.chunks(COLUMN_CHUNK_SIZE) {
            let body = json!({ "series": chunk });
            self.request_json("POST", &path, Some(&body), DEFAULT_MAX_RETRIES)?;
        }
        Ok(())
    }

    /// Uploads a batch of scalar metrics to `POST /api/house/metrics`.
    pub fn upload_scalars(
        &self,
        project_id: &str,
        experiment_id: &str,
        metrics: &[ScalarMetricDto],
    ) -> Result<()> {
        if metrics.is_empty() {
            return Ok(());
        }
        let body = json!({
            "type": "scalar",
            "projectId": project_id,
            "experimentId": experiment_id,
            "metrics": metrics,
        });
        let (status, resp_body) =
            self.request_json("POST", "/house/metrics", Some(&body), DEFAULT_MAX_RETRIES)?;
        if status != 200 {
            return Err(Error::Protocol {
                method: "POST",
                endpoint: format!("{}/house/metrics", self.api_base),
                code: "session_rejected",
                message: format!("house/metrics returned HTTP {status}: {resp_body}"),
            });
        }
        Ok(())
    }

    /// Uploads a batch of console log lines to `POST /api/house/metrics`.
    pub fn upload_logs(
        &self,
        project_id: &str,
        experiment_id: &str,
        logs: &[LogMetricDto],
    ) -> Result<()> {
        if logs.is_empty() {
            return Ok(());
        }
        let body = json!({
            "type": "log",
            "projectId": project_id,
            "experimentId": experiment_id,
            "metrics": logs,
        });
        let (status, resp_body) =
            self.request_json("POST", "/house/metrics", Some(&body), DEFAULT_MAX_RETRIES)?;
        if status != 200 {
            return Err(Error::Protocol {
                method: "POST",
                endpoint: format!("{}/house/metrics", self.api_base),
                code: "session_rejected",
                message: format!("house/metrics(log) returned HTTP {status}: {resp_body}"),
            });
        }
        Ok(())
    }

    /// Sends a keep-alive session heartbeat to `POST /api/house/experiments/{id}/heartbeat`.
    pub fn send_heartbeat(&self, experiment_id: &str) -> Result<()> {
        let path = format!("/house/experiments/{}/heartbeat", encode_segment(experiment_id));
        let body = json!({ "flagId": "123456" });
        let (status, resp_body) = self.request_json("POST", &path, Some(&body), 1)?;
        if status != 200 {
            return Err(Error::Protocol {
                method: "POST",
                endpoint: format!("{}{path}", self.api_base),
                code: "heartbeat_rejected",
                message: format!("heartbeat returned HTTP {status}: {resp_body}"),
            });
        }
        Ok(())
    }

    /// Reports the final run state (`FINISHED`, `CRASHED`, or `ABORTED`).
    pub fn stop_experiment(
        &self,
        username: &str,
        project: &str,
        experiment_id: &str,
        state: RunState,
    ) -> Result<()> {
        let path = format!(
            "{}/runs/{}/state",
            project_path(username, project),
            encode_segment(experiment_id)
        );
        let body = json!({
            "state": state.as_str(),
            "finishedAt": format_utc_timestamp(Utc::now()),
            "from": "sdk",
        });
        self.request_json("PUT", &path, Some(&body), DEFAULT_MAX_RETRIES)?;
        Ok(())
    }

    fn auth_header(&self) -> Result<(&'static str, String)> {
        match &self.auth {
            AuthState::ApiKey { key, .. } => {
                Ok(("Authorization", format!("ApiKey {}", key.as_str())))
            }
            AuthState::Cookie { api_key, session } => {
                let mut guard = session.lock().map_err(|_| Error::Protocol {
                    method: "POST",
                    endpoint: format!("{}/login/api_key", self.api_base),
                    code: "lock_poisoned",
                    message: "session cookie lock poisoned".into(),
                })?;
                let threshold = Utc::now() + ChronoDuration::days(REFRESH_BUFFER_DAYS);
                if guard.sid.is_empty() || threshold >= guard.expired_at {
                    *guard = login_cookie(&self.agent, &self.api_base, &self.sdk_version, api_key)?;
                }
                Ok(("Cookie", format!("sid={}", guard.sid)))
            }
        }
    }

    fn request_json(
        &self,
        method: &'static str,
        path: &str,
        body: Option<&Value>,
        max_retries: usize,
    ) -> Result<(u16, String)> {
        let endpoint = format!("{}{path}", self.api_base);
        let mut attempt = 0usize;
        loop {
            let (auth_name, auth_value) = self.auth_header()?;
            let res = send_once(
                &self.agent,
                method,
                &endpoint,
                &self.sdk_version,
                auth_name,
                &auth_value,
                body,
            );
            match res {
                Ok((status, text)) if (200..300).contains(&status) => return Ok((status, text)),
                Ok((status, text)) => {
                    let err = if status == 401 || status == 403 {
                        Error::Unauthorized {
                            status,
                            message: text,
                        }
                    } else {
                        Error::HttpStatus {
                            method,
                            endpoint: endpoint.clone(),
                            status,
                            body: text,
                        }
                    };
                    if err.is_retryable() && attempt < max_retries {
                        attempt += 1;
                        thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                    return Err(err);
                }
                Err(err) => {
                    if err.is_retryable() && attempt < max_retries {
                        attempt += 1;
                        thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                    return Err(err);
                }
            }
        }
    }
}

fn backoff_delay(attempt: usize) -> Duration {
    let ms = 250u64.saturating_mul(1u64 << attempt.min(4));
    Duration::from_millis(ms)
}

fn send_once(
    agent: &Agent,
    method: &'static str,
    endpoint: &str,
    sdk_version: &str,
    auth_header: &str,
    auth_value: &str,
    body: Option<&Value>,
) -> Result<(u16, String)> {
    let response = match method {
        "GET" => agent
            .get(endpoint)
            .header(auth_header, auth_value)
            .header(SDK_VERSION_HEADER, sdk_version)
            .call(),
        "POST" => {
            let req = agent
                .post(endpoint)
                .header(auth_header, auth_value)
                .header(SDK_VERSION_HEADER, sdk_version);
            match body {
                Some(v) => {
                    let payload = serde_json::to_vec(v).map_err(|e| Error::Protocol {
                        method,
                        endpoint: endpoint.to_owned(),
                        code: "encode_json",
                        message: e.to_string(),
                    })?;
                    req.header("Content-Type", "application/json")
                        .send(&payload[..])
                }
                None => req.send_empty(),
            }
        }
        "PUT" => {
            let req = agent
                .put(endpoint)
                .header(auth_header, auth_value)
                .header(SDK_VERSION_HEADER, sdk_version);
            match body {
                Some(v) => {
                    let payload = serde_json::to_vec(v).map_err(|e| Error::Protocol {
                        method,
                        endpoint: endpoint.to_owned(),
                        code: "encode_json",
                        message: e.to_string(),
                    })?;
                    req.header("Content-Type", "application/json")
                        .send(&payload[..])
                }
                None => req.send_empty(),
            }
        }
        other => {
            return Err(Error::InvalidConfig {
                field: "method",
                reason: format!("unsupported HTTP method `{other}`"),
            });
        }
    }
    .map_err(|e| Error::Transport {
        method,
        endpoint: endpoint.to_owned(),
        message: e.to_string(),
    })?;

    let status = response.status().as_u16();
    let text = response
        .into_body()
        .read_to_string()
        .map_err(|e| Error::Transport {
            method,
            endpoint: endpoint.to_owned(),
            message: format!("failed reading response body: {e}"),
        })?;
    Ok((status, text))
}

fn authenticate(
    agent: &Agent,
    api_base: &str,
    sdk_version: &str,
    api_key: ApiKey,
) -> Result<AuthState> {
    let verify_endpoint = format!("{api_base}/auth/verify");
    let (status, text) = send_once(
        agent,
        "GET",
        &verify_endpoint,
        sdk_version,
        "Authorization",
        &format!("ApiKey {}", api_key.as_str()),
        None,
    )?;

    if status == 404 {
        let session = login_cookie(agent, api_base, sdk_version, &api_key)?;
        return Ok(AuthState::Cookie {
            api_key,
            session: Mutex::new(session),
        });
    }
    if status == 401 || status == 403 {
        return Err(Error::Unauthorized {
            status,
            message: text,
        });
    }
    if status != 200 {
        return Err(Error::HttpStatus {
            method: "GET",
            endpoint: verify_endpoint,
            status,
            body: text,
        });
    }
    let profile: AuthProfile = serde_json::from_str(&text).map_err(|e| Error::Protocol {
        method: "GET",
        endpoint: verify_endpoint.clone(),
        code: "invalid_auth_profile",
        message: format!("failed decoding /auth/verify response: {e}"),
    })?;
    if profile.uid <= 0 || profile.username.is_empty() {
        return Err(Error::Protocol {
            method: "GET",
            endpoint: verify_endpoint,
            code: "invalid_auth_profile",
            message: "auth profile requires positive uid and non-empty username".into(),
        });
    }
    Ok(AuthState::ApiKey {
        key: api_key,
        profile,
    })
}

fn login_cookie(
    agent: &Agent,
    api_base: &str,
    sdk_version: &str,
    api_key: &ApiKey,
) -> Result<CookieSession> {
    let endpoint = format!("{api_base}/login/api_key");
    let (status, text) = send_once(
        agent,
        "POST",
        &endpoint,
        sdk_version,
        "authorization",
        api_key.as_str(),
        None,
    )?;
    if status == 401 || status == 403 {
        return Err(Error::Unauthorized {
            status,
            message: text,
        });
    }
    if status != 200 {
        return Err(Error::HttpStatus {
            method: "POST",
            endpoint,
            status,
            body: text,
        });
    }
    let parsed: LoginResponse = serde_json::from_str(&text).map_err(|e| Error::Protocol {
        method: "POST",
        endpoint: endpoint.clone(),
        code: "invalid_login_response",
        message: format!("failed decoding login response: {e}"),
    })?;
    if parsed.sid.is_empty() || parsed.user_info.username.is_empty() {
        return Err(Error::Protocol {
            method: "POST",
            endpoint,
            code: "invalid_login_response",
            message: "login response missing sid or userInfo.username".into(),
        });
    }
    let expired_at = parse_expired_at(&parsed.expired_at).ok_or_else(|| Error::Protocol {
        method: "POST",
        endpoint: format!("{api_base}/login/api_key"),
        code: "invalid_login_response",
        message: format!("invalid expiredAt `{}`", parsed.expired_at),
    })?;
    Ok(CookieSession {
        sid: parsed.sid,
        expired_at,
        profile: AuthProfile {
            uid: 0,
            username: parsed.user_info.username,
            name: String::new(),
            created_at: String::new(),
        },
    })
}

fn parse_expired_at(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some(DateTime::from_naive_utc_and_offset(naive, Utc));
        }
    }
    None
}

fn project_path(username: &str, project: &str) -> String {
    format!(
        "/project/{}/{}",
        encode_segment(username),
        encode_segment(project)
    )
}

fn encode_segment(value: &str) -> String {
    utf8_percent_encode(value, PATH_SEGMENT_ENCODE_SET).to_string()
}
