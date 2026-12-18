use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use swanlab_sdk::{LogLevel, RunMode, RunState, init};

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

struct MockServer {
    base_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    _handle: thread::JoinHandle<()>,
}

impl MockServer {
    fn start(legacy_cookie_auth: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let req_log = Arc::clone(&requests);

        let handle = thread::spawn(move || {
            let mut project_created = false;
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else {
                    break;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let Some(req) = read_http_request(&mut stream) else {
                    continue;
                };
                let (status, resp_body) = match (req.method.as_str(), req.path.as_str()) {
                    ("GET", "/api/auth/verify") => {
                        if legacy_cookie_auth {
                            (404, r#"{"error":"not found"}"#.to_owned())
                        } else {
                            (
                                200,
                                r#"{"uid":42,"username":"alice","name":"Alice","createdAt":"2026-01-01T00:00:00Z"}"#
                                    .to_owned(),
                            )
                        }
                    }
                    ("POST", "/api/login/api_key") => (
                        200,
                        r#"{"sid":"sid_test_123","expiredAt":"2099-01-01T00:00:00Z","userInfo":{"username":"alice"}}"#
                            .to_owned(),
                    ),
                    ("GET", "/api/project/alice/demo-proj") => {
                        if project_created {
                            (
                                200,
                                r#"{"cuid":"proj_cuid_1","name":"demo-proj","path":"demo-proj","visibility":"PRIVATE","version":2,"_count":{"experiments":3},"group":{"username":"alice"}}"#
                                    .to_owned(),
                            )
                        } else {
                            (404, r#"{"error":"project not found"}"#.to_owned())
                        }
                    }
                    ("POST", "/api/projects/alice") => {
                        project_created = true;
                        (201, r#"{"cuid":"proj_cuid_1"}"#.to_owned())
                    }
                    ("POST", "/api/project/alice/demo-proj/experiment") => (
                        201,
                        r#"{"cuid":"exp_cuid_7","slug":null,"name":"g1-run","createdAt":null}"#
                            .to_owned(),
                    ),
                    ("PUT", "/api/project/alice/demo-proj/runs/exp_cuid_7/profile") => {
                        (200, r#"{"ok":true}"#.to_owned())
                    }
                    ("POST", "/api/projects/alice/demo-proj/series") => {
                        (201, r#"{"ok":true}"#.to_owned())
                    }
                    ("POST", "/api/house/metrics") => (200, r#"{"ok":true}"#.to_owned()),
                    ("POST", "/api/house/experiments/exp_cuid_7/heartbeat") => {
                        (200, r#"{"ok":true}"#.to_owned())
                    }
                    ("PUT", "/api/project/alice/demo-proj/runs/exp_cuid_7/state") => {
                        (200, r#"{"ok":true}"#.to_owned())
                    }
                    _ => (404, format!(r#"{{"unexpected":"{} {}"}}"#, req.method, req.path)),
                };
                req_log.lock().unwrap().push(req);
                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
                let _ = stream.flush();
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            requests,
            _handle: handle,
        }
    }

    fn snapshot(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn read_http_request(stream: &mut std::net::TcpStream) -> Option<RecordedRequest> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut first_line = String::new();
    if reader.read_line(&mut first_line).ok()? == 0 {
        return None;
    }
    let mut parts = first_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let path = parts.next()?.to_owned();

    let mut headers = Vec::new();
    let mut content_len = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let k_low = k.trim().to_ascii_lowercase();
            let v_trim = v.trim().to_owned();
            if k_low == "content-length" {
                content_len = v_trim.parse().unwrap_or(0);
            }
            headers.push((k_low, v_trim));
        }
    }
    let mut body_buf = vec![0u8; content_len];
    if content_len > 0 {
        reader.read_exact(&mut body_buf).ok()?;
    }
    Some(RecordedRequest {
        method,
        path,
        headers,
        body: String::from_utf8_lossy(&body_buf).into_owned(),
    })
}

fn header_val<'a>(req: &'a RecordedRequest, name: &str) -> Option<&'a str> {
    req.headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

#[test]
fn cloud_lifecycle_with_apikey_auth_matches_wire_protocol() {
    let server = MockServer::start(false);
    let run = init("demo-proj")
        .experiment_name("g1-run")
        .description("G1 10k mimic")
        .tags(["g1", "grounded"])
        .group("unitree43")
        .job_type("train")
        .config(json!({ "worlds": 2048, "horizon": 64 }))
        .mode(RunMode::Cloud)
        .api_host(&server.base_url)
        .web_host("https://swanlab.cn")
        .api_key("secret_test_key_123456")
        .flush_interval(Duration::from_millis(100))
        .start()
        .expect("start cloud run");

    assert_eq!(run.info().project_id, "proj_cuid_1");
    assert_eq!(run.info().experiment_id, "exp_cuid_7");
    assert_eq!(
        run.web_url(),
        Some("https://swanlab.cn/@alice/demo-proj/runs/exp_cuid_7")
    );

    run.log(
        1,
        [
            ("train/loss", -3.5),
            ("reward/foot_pos", 0.013),
            ("train/nan_probe", f64::NAN),
        ],
    )
    .expect("log scalars");
    run.log_console(LogLevel::Info, 1, "upd 1/10000 rew=+0.0605")
        .expect("log console");
    run.flush().expect("flush");
    run.finish_with_state(RunState::Finished).expect("finish");

    let reqs = server.snapshot();
    assert!(reqs.iter().any(|r| {
        r.method == "GET"
            && r.path == "/api/auth/verify"
            && header_val(r, "authorization") == Some("ApiKey secret_test_key_123456")
    }));
    assert!(reqs.iter().any(|r| {
        r.method == "POST" && r.path == "/api/projects/alice"
    }));

    // Verify column registration auto-section splitting
    let series_req = reqs
        .iter()
        .find(|r| r.method == "POST" && r.path == "/api/projects/alice/demo-proj/series")
        .expect("series upload");
    let series_json: Value = serde_json::from_str(&series_req.body).unwrap();
    let cols = series_json["series"].as_array().unwrap();
    assert_eq!(cols.len(), 3);
    assert!(cols.iter().any(|c| {
        c["key"] == "reward/foot_pos" && c["type"] == "FLOAT" && c["sectionName"] == "reward"
    }));

    // Verify scalar upload envelope and NaN -> "nan"
    let scalar_json = reqs
        .iter()
        .filter(|r| r.method == "POST" && r.path == "/api/house/metrics")
        .filter_map(|r| serde_json::from_str::<Value>(&r.body).ok())
        .find(|v| v["type"] == "scalar")
        .unwrap_or_else(|| panic!("scalar metrics upload missing; recorded: {reqs:#?}"));
    assert_eq!(scalar_json["projectId"], "proj_cuid_1");
    assert_eq!(scalar_json["experimentId"], "exp_cuid_7");
    let metrics = scalar_json["metrics"].as_array().unwrap();
    assert_eq!(metrics.len(), 3);
    assert!(metrics.iter().any(|m| m["key"] == "train/nan_probe" && m["data"] == "nan"));

    // Verify log upload
    let log_json = reqs
        .iter()
        .filter(|r| r.method == "POST" && r.path == "/api/house/metrics")
        .filter_map(|r| serde_json::from_str::<Value>(&r.body).ok())
        .find(|v| v["type"] == "log")
        .expect("log metrics upload");
    assert!(
        log_json["metrics"][0]["message"]
            .as_str()
            .is_some_and(|s| s.contains("upd 1/10000"))
    );

    // Verify terminal state
    let stop_req = reqs
        .iter()
        .find(|r| r.method == "PUT" && r.path == "/api/project/alice/demo-proj/runs/exp_cuid_7/state")
        .expect("stop state request");
    let stop_json: Value = serde_json::from_str(&stop_req.body).unwrap();
    assert_eq!(stop_json["state"], "FINISHED");
    assert_eq!(stop_json["from"], "sdk");
}

#[test]
fn cloud_falls_back_to_legacy_cookie_auth_on_404() {
    let server = MockServer::start(true);
    let run = init("demo-proj")
        .experiment_name("legacy-run")
        .mode(RunMode::Cloud)
        .api_host(&server.base_url)
        .api_key("legacy_key_999")
        .start()
        .expect("start legacy cookie run");
    run.log_scalar("loss", 0, 1.25).unwrap();
    run.finish().unwrap();

    let reqs = server.snapshot();
    assert!(reqs.iter().any(|r| {
        r.method == "POST"
            && r.path == "/api/login/api_key"
            && header_val(r, "authorization") == Some("legacy_key_999")
    }));
    assert!(reqs.iter().any(|r| {
        r.path == "/api/house/metrics" && header_val(r, "cookie") == Some("sid=sid_test_123")
    }));
}

#[test]
fn offline_and_disabled_modes_work_without_network() {
    let dir = tempfile::tempdir().unwrap();
    let run = init("offline-proj")
        .experiment_name("local-test")
        .config(json!({ "lr": 6e-4 }))
        .mode(RunMode::Offline)
        .log_dir(dir.path())
        .start()
        .unwrap();
    let exp_id = run.info().experiment_id.clone();
    run.log(10, [("train/reward", 0.09), ("train/loss", -12.3)])
        .unwrap();
    run.finish().unwrap();

    let run_dir = dir.path().join(&exp_id);
    assert!(run_dir.join("meta.json").is_file());
    assert!(run_dir.join("config.json").is_file());
    assert!(run_dir.join("state.json").is_file());
    let metrics_text = std::fs::read_to_string(run_dir.join("metrics.jsonl")).unwrap();
    assert!(metrics_text.contains("train/reward"));
    assert!(metrics_text.contains("train/loss"));

    let disabled = init("disabled-proj")
        .mode(RunMode::Disabled)
        .start()
        .unwrap();
    disabled.log_scalar("loss", 0, 1.0).unwrap();
    disabled.finish().unwrap();
}
