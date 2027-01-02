//! Smoke tests for the HTTP API. These drive the router directly via
//! `tower::ServiceExt::oneshot` (no socket bind). They cover the pure
//! static-analysis endpoints (/health, /plan, /assets) and the 404 path, which
//! do not require a Python execution environment.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use barca_server::{ServeConfig, app};
use std::io::Write;
use tower::ServiceExt; // for `oneshot`

mod common;

const FIXTURE: &str = r#"
from barca import asset

@asset()
def first() -> dict:
    return {"n": 1}

@asset(inputs={"first": first})
def second(first: dict) -> dict:
    return {"n": first["n"] + 1}
"#;

/// Write the fixture module to a temp dir and build a config pointing at it.
fn fixture_config(dir: &std::path::Path) -> ServeConfig {
    common::leave_source_tree();
    // The tests of this binary are threads of one process, each the one server of its own
    // database: without this they share the connections a process keeps to its databases,
    // and a run in one test (its `gc` walk closes every kept connection) folded the log of
    // another test's database into its main file while that test compared the file's bytes
    // (`runs_inspection_survives_server_restart_and_never_mutates_history`, #1357). As
    // `AppState::new` does for the crate's unit tests.
    barca_service::db::isolate_thread();
    let path = dir.join("pipeline.py");
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(FIXTURE.as_bytes()).unwrap();
    ServeConfig {
        files: vec![path.display().to_string()],
        host: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        port: 0,
        watch: false,
        schedule: false,
        timezone: "local".to_string(),
        python: barca_service::commands::find_python(),
        resolved: barca_service::config::resolve_in(None, dir).unwrap(),
        read_only: false,
    }
}

/// Like [`fixture_config`], with the DB pointed into the temp dir so tests can
/// assert whether it was created.
fn isolated_config(dir: &std::path::Path, read_only: bool) -> ServeConfig {
    let mut config = fixture_config(dir);
    config.resolved.db_path = dir.join("metadata.db").display().to_string();
    config.resolved.artifact_root = dir.join("artifacts").display().to_string();
    config.read_only = read_only;
    config
}

async fn body_json(resp: axum::response::Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn health_reports_ok_and_version() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["status"], "ok");
    assert!(json["version"].is_string());
}

#[tokio::test]
async fn state_targets_select_only_the_requested_upstream_cone() {
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), true);
    std::fs::write(
        &config.files[0],
        format!("{FIXTURE}\n@asset()\ndef unrelated():\n    return 3\n"),
    )
    .unwrap();
    let router = app(config);
    let (status, first) = send(&router, "GET", "/state?targets=first").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first.as_array().unwrap().len(), 1);
    assert_eq!(first[0]["name"], "first");
    let (status, second) = send(&router, "GET", "/state?targets=second").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second.as_array().unwrap().len(), 2);
    assert!(
        second
            .as_array()
            .unwrap()
            .iter()
            .all(|n| n["name"] != "unrelated")
    );
    let (_, repeated) = send(&router, "GET", "/state?targets=first,first").await;
    // `gap_seconds` is the time from `stale_since` to the request, rounded to the minute: it is
    // 60 more when a minute ends between the two requests, which failed this test on a merge
    // group (#1360). Everything else in a row is the same at any time.
    let timeless = |mut rows: serde_json::Value| {
        for row in rows.as_array_mut().unwrap() {
            assert!(row.as_object_mut().unwrap().remove("gap_seconds").is_some());
        }
        rows
    };
    assert_eq!(
        timeless(repeated),
        timeless(first),
        "a targeted request does not reuse another cone"
    );
    for route in ["/state", "/state?targets="] {
        assert_eq!(
            send(&router, "GET", route)
                .await
                .1
                .as_array()
                .unwrap()
                .len(),
            3
        );
    }
    assert_eq!(
        send(&router, "GET", "/state?targets=missing").await.0,
        StatusCode::NOT_FOUND
    );
    assert!(!dir.path().join("metadata.db").exists());
}

#[tokio::test]
async fn state_targets_take_groups_and_files_in_place_of_their_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), true);
    let file = config.files[0].clone();
    std::fs::write(
        &file,
        format!(
            "from barca import group\n{FIXTURE}\n@asset()\ndef unrelated():\n    return 3\n\n\
             inner = group('Inner', members=[first], output=first)\n\
             outer = group('Outer', members=[inner, second], output=second)\n"
        ),
    )
    .unwrap();
    let router = app(config);
    let names = |rows: &serde_json::Value| -> Vec<String> {
        let mut v: Vec<String> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["name"].as_str().unwrap().to_owned())
            .collect();
        v.sort();
        v
    };
    let group = |name: &str| format!("group:{file}:{name}");
    let (status, inner) = send(
        &router,
        "GET",
        &format!("/state?targets={}", group("inner")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&inner), ["first"]);
    let (_, outer) = send(
        &router,
        "GET",
        &format!("/state?targets={}", group("outer")),
    )
    .await;
    assert_eq!(names(&outer), ["first", "second"], "nested groups count");
    let (_, by_file) = send(&router, "GET", &format!("/state?files={file}")).await;
    assert_eq!(names(&by_file), ["first", "second", "unrelated"]);
    assert_eq!(
        send(&router, "GET", &format!("/state?targets={}", group("nope")))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&router, "GET", "/state?files=elsewhere.py").await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn schedule_endpoint_returns_json_array() {
    // `app()` does not spawn the scheduler, so the registry is empty — this
    // asserts the route is wired and returns a well-formed (empty) array.
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/schedule")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert!(json.is_array());
    assert_eq!(json.as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn assets_lists_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/assets")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    let assets = json.as_array().expect("array of assets");
    assert_eq!(assets.len(), 2);
    let ids: Vec<&str> = assets.iter().filter_map(|a| a["id"].as_str()).collect();
    assert!(ids.iter().any(|id| id.ends_with(":first")));
    assert!(ids.iter().any(|id| id.ends_with(":second")));
    // `second` depends on `first`.
    let second = assets
        .iter()
        .find(|a| a["id"].as_str().unwrap().ends_with(":second"))
        .unwrap();
    assert_eq!(second["inputs"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn plan_returns_phases() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(Request::builder().uri("/plan").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["total_steps"], 2);
    // Plan warnings (`barca docs contract`): always an array, empty for this pipeline.
    assert_eq!(json["warnings"], serde_json::json!([]));
    assert!(json["phases"].is_array());
}

/// Invalid source is isolated from inspection, with its actual diagnostic on health.
#[tokio::test]
async fn an_unknown_decorator_argument_is_reported_without_fake_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let config = fixture_config(dir.path());
    std::fs::write(
        &config.files[0],
        "from barca import asset\n\n@asset(after=None)\ndef first(): return {}\n",
    )
    .unwrap();
    let app = app(config);
    let (status, assets) = send(&app, "GET", "/assets").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(assets, serde_json::json!([]));
    let (status, plan) = send(&app, "GET", "/plan").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(plan["total_steps"], 0);
    let (_, health) = send(&app, "GET", "/health").await;
    assert!(
        health["load_errors"][0]["error"]
            .as_str()
            .unwrap()
            .contains("first (line 3): `after` is not an argument of @asset")
    );
    assert_eq!(
        health["load_errors"][0]["affected_nodes"],
        serde_json::json!([])
    );
}

#[tokio::test]
async fn unknown_asset_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/assets/does_not_exist")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

/// An asset that sleeps far longer than the test is allowed to take — the only
/// way the test finishes quickly is if cancellation genuinely stops the run.
const SLOW_FIXTURE: &str = r#"
import time
from barca import asset

@asset()
def slow_one() -> dict:
    time.sleep(120)
    return {"done": True}
"#;

/// Send a request to a clone of the router and return (status, parsed body).
async fn send(app: &axum::Router, method: &str, uri: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, json)
}

/// Count live `barca._worker` processes whose environment carries `marker`
/// (this test's unique artifact root), so concurrent tests can't interfere.
#[cfg(target_os = "linux")]
fn workers_running(marker: &str) -> usize {
    let mut n = 0;
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return 0;
    };
    for e in entries.flatten() {
        let pid = e.file_name();
        let Some(pid) = pid
            .to_str()
            .filter(|p| p.bytes().all(|c| c.is_ascii_digit()))
        else {
            continue;
        };
        let environ = std::fs::read(format!("/proc/{pid}/environ")).unwrap_or_default();
        if !environ
            .windows(marker.len())
            .any(|w| w == marker.as_bytes())
        {
            continue;
        }
        let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
        let needle = b"barca._worker";
        if cmdline.windows(needle.len()).any(|w| w == needle) {
            n += 1;
        }
    }
    n
}

/// The review-critical path for #79: a run started over HTTP must be
/// cancellable mid-flight — status transitions to `cancelled` long before the
/// asset's sleep elapses, and the run's worker process is terminated.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn delete_cancels_in_flight_run() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let slow = dir.path().join("slow.py");
    std::fs::write(&slow, SLOW_FIXTURE).unwrap();

    // Worker children import `barca._worker`; a python wrapper injects the repo
    // checkout's python/ tree so plain `cargo test` works without an installed
    // wheel (CI runs unit tests before building one).
    let py_tree = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python");
    let wrapper = dir.path().join("python");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nPYTHONPATH=\"{}${{PYTHONPATH:+:$PYTHONPATH}}\" exec python3 \"$@\"\n",
            py_tree.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut config = fixture_config(dir.path());
    config.files = vec![slow.display().to_string()];
    config.python = wrapper;
    // Absolute tempdir paths so the run's DB and artifacts never land in the repo.
    config.resolved.db_path = dir.path().join("metadata.db").display().to_string();
    // Both: a local artifact dir and a store root that differ would make the
    // run sync through the transfer helper (and workers would get the local
    // dir, not the marker below).
    config.resolved.artifact_root = dir.path().join("artifacts").display().to_string();
    config.resolved.local_artifact_dir = config.resolved.artifact_root.clone();
    let marker = config.resolved.artifact_root.clone();
    std::fs::create_dir_all(&marker).unwrap();
    let app = app(config);

    let t0 = Instant::now();
    let (status, body) = send(&app, "POST", "/get/slow_one").await;
    assert_eq!(status, StatusCode::OK);
    let handle = body["run_id"].as_str().expect("run handle").to_string();
    let status_uri = format!("/status/{handle}");

    // Wait until the run is executing (and, on Linux, its worker is alive).
    loop {
        // Checked on every pass, the one waiting for the worker included.
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "run never started executing"
        );
        let (_, s) = send(&app, "GET", &status_uri).await;
        match s["run"]["status"].as_str() {
            Some("running") => {
                #[cfg(target_os = "linux")]
                if workers_running(&marker) == 0 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                break;
            }
            Some("pending") => {}
            other => panic!("unexpected status before cancel: {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (status, body) = send(&app, "DELETE", &format!("/run/{handle}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "cancelling");

    loop {
        let (_, s) = send(&app, "GET", &status_uri).await;
        match s["run"]["status"].as_str() {
            Some("cancelled") => {
                assert_eq!(s["run"]["error"], "run cancelled");
                break;
            }
            Some("running" | "pending") => {}
            other => panic!("expected cancelled, got {other:?}"),
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "run did not reach cancelled after DELETE"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The asset sleeps 120s; reaching `cancelled` this fast proves the run was
    // stopped mid-flight rather than left to finish in the background.
    assert!(
        t0.elapsed() < Duration::from_secs(60),
        "cancellation took {:?} — run was not stopped mid-flight",
        t0.elapsed()
    );

    // The run's worker process must be terminated, not orphaned.
    #[cfg(target_os = "linux")]
    {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if workers_running(&marker) == 0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "worker process still alive after cancellation"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    // Cancelling a finished run is a conflict, not a repeat cancel.
    let (status, _) = send(&app, "DELETE", &format!("/run/{handle}")).await;
    assert_eq!(status, StatusCode::CONFLICT);
}

/// A scheduled asset that ticks every second and sleeps far longer than the test takes.
const SLOW_SCHEDULED_FIXTURE: &str = r#"
import time
from barca import asset, Schedule

@asset(freshness=Schedule("* * * * * *"))
def slow_tick() -> dict:
    time.sleep(120)
    return {"done": True}
"#;

/// #432: a run started over HTTP is in flight for the scheduler too. A due tick of the same
/// node is skipped (no second run), and the skip is reported by `GET /schedule` with the
/// handle of the run that caused it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_due_tick_is_skipped_while_a_run_started_over_http_is_in_flight() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("ticks.py");
    std::fs::write(&source, SLOW_SCHEDULED_FIXTURE).unwrap();
    // As in `delete_cancels_in_flight_run`: workers import this checkout's python/ tree.
    let py_tree = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python");
    let wrapper = dir.path().join("python");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nPYTHONPATH=\"{}${{PYTHONPATH:+:$PYTHONPATH}}\" exec python3 \"$@\"\n",
            py_tree.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut config = isolated_config(dir.path(), false);
    config.files = vec![source.display().to_string()];
    config.python = wrapper;
    config.schedule = true;
    config.timezone = "utc".to_string();
    config.resolved.local_artifact_dir = config.resolved.artifact_root.clone();
    std::fs::create_dir_all(&config.resolved.artifact_root).unwrap();
    let (app, start_scheduler) = barca_server::app_with_scheduler(config);

    // The run is started by hand, under the short name, before the scheduler has ever ticked.
    let (status, body) = send(&app, "POST", "/get/slow_tick").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let handle = body["run_id"].as_str().expect("run handle").to_string();
    let scheduler = start_scheduler();

    // The job ticks every second. Wait for a tick to be recorded as skipped.
    let t0 = Instant::now();
    let entry = loop {
        let (_, schedule) = send(&app, "GET", "/schedule").await;
        if let Some(entry) = schedule
            .as_array()
            .and_then(|jobs| jobs.first())
            .filter(|job| !job["last_skipped"].is_null())
        {
            break entry.clone();
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "no tick was skipped: {schedule}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(
        entry["id"].as_str().unwrap().ends_with(":slow_tick"),
        "{entry}"
    );
    assert_eq!(entry["skipped_for"], handle.as_str(), "{entry}");
    assert!(
        entry["last_run"].is_null(),
        "the scheduler started a second run: {entry}"
    );

    // Stop the scheduler before the run, so the next tick cannot start one, then cancel it.
    scheduler.abort();
    let _ = scheduler.await;
    let (status, _) = send(&app, "DELETE", &format!("/run/{handle}")).await;
    assert_eq!(status, StatusCode::OK);
    loop {
        let (_, s) = send(&app, "GET", &format!("/status/{handle}")).await;
        if s["run"]["status"] == "cancelled" {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "run did not stop: {s}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A fixture with an asset, a task and (in a second file) a second asset named like the first.
fn trigger_config(dir: &std::path::Path) -> ServeConfig {
    let mut config = isolated_config(dir, false);
    std::fs::write(
        &config.files[0],
        "from barca import asset, task\n\n\
         @asset()\ndef first() -> int:\n    return 1\n\n\
         @task()\ndef publish() -> None:\n    pass\n",
    )
    .unwrap();
    let other = dir.join("other.py");
    std::fs::write(
        &other,
        "from barca import asset\n\n@asset()\ndef first() -> int:\n    return 2\n",
    )
    .unwrap();
    config.files.push(other.display().to_string());
    config
}

#[tokio::test]
async fn a_trigger_with_a_target_that_cannot_run_is_refused_before_a_run_starts() {
    // These used to answer 200 with a run id; the failure only showed in /status (#289).
    let dir = tempfile::tempdir().unwrap();
    let app = app(trigger_config(dir.path()));
    for (uri, want, says) in [
        (
            "/get/nope",
            StatusCode::NOT_FOUND,
            "Asset 'nope' not found. Available: ",
        ),
        (
            "/run/nope",
            StatusCode::NOT_FOUND,
            "Asset 'nope' not found. Available: ",
        ),
        (
            "/get/first",
            StatusCode::CONFLICT,
            "'first' matches more than one node: ",
        ),
        (
            "/get/publish",
            StatusCode::BAD_REQUEST,
            "'publish' is a task: use POST /run/publish",
        ),
        (
            "/run/other.py:first",
            StatusCode::BAD_REQUEST,
            "'other.py:first' is an asset: use POST /get/other.py:first",
        ),
    ] {
        let (status, body) = send(&app, "POST", uri).await;
        assert_eq!(status, want, "{uri}: {body}");
        let error = body["error"].as_str().expect("an error message");
        assert!(error.starts_with(says), "{uri}: {error}");
        assert!(body.get("run_id").is_none(), "{uri} started a run: {body}");
    }
    // Nothing ran: a run would have created the metadata DB.
    assert!(!dir.path().join("metadata.db").exists());
}

#[tokio::test]
async fn a_trigger_is_checked_against_the_source_as_it_is_now() {
    // The nodes are kept between requests, but only while the source files are unchanged:
    // a run reads the source again, and the check must name what that run would find.
    let dir = tempfile::tempdir().unwrap();
    let config = trigger_config(dir.path());
    let pipeline = config.files[0].clone();
    let app = app(config);
    let (status, _) = send(&app, "POST", "/get/later").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(&app, "POST", "/get/later").await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "the same answer from the kept nodes"
    );

    // A node is added: known at once (and refused for its kind, so nothing runs).
    let mut source = std::fs::read_to_string(&pipeline).unwrap();
    source.push_str("\n@task()\ndef later() -> None:\n    pass\n");
    std::fs::write(&pipeline, &source).unwrap();
    let (status, body) = send(&app, "POST", "/get/later").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // A node is removed: unknown at once.
    let (status, _) = send(&app, "POST", "/get/publish").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    std::fs::write(
        &pipeline,
        source.replace("def publish", "def no_longer_publish"),
    )
    .unwrap();
    let (status, body) = send(&app, "POST", "/get/publish").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(!dir.path().join("metadata.db").exists());
}

#[tokio::test]
async fn a_target_may_contain_a_slash_and_a_missing_one_is_a_json_404() {
    // A full node id of a file in a directory. Unencoded, its `/` used to match no route:
    // 404 with an empty body. So did a trigger with no target at all.
    let dir = tempfile::tempdir().unwrap();
    let app = app(trigger_config(dir.path()));
    for uri in ["/get/sub/other.py:publish", "/get/sub%2Fother.py:publish"] {
        let (status, body) = send(&app, "POST", uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
        let error = body["error"].as_str().expect("an error message");
        assert!(
            error.starts_with("Asset 'sub/other.py:publish' not found. Available: "),
            "{uri}: {error}"
        );
    }
    // A path-suffixed id resolves the same either way (a task on /get: refused, nothing runs).
    let long = format!("{}:publish", dir.path().join("pipeline.py").display());
    let tail: String = long.split('/').skip(2).collect::<Vec<_>>().join("/");
    for target in [tail.clone(), tail.replace('/', "%2F")] {
        let (status, body) = send(&app, "POST", &format!("/get/{target}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{target}: {body}");
    }
    for (method, uri, says) in [
        ("POST", "/get/", "POST /get/{target} needs a target"),
        ("POST", "/run/", "POST /run/{target} needs a target"),
        ("GET", "/nowhere", "no such endpoint: GET /nowhere"),
        ("DELETE", "/run/", "no such endpoint: DELETE /run/"),
    ] {
        let (status, body) = send(&app, method, uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}");
        let error = body["error"].as_str().expect("an error message");
        assert!(error.starts_with(says), "{method} {uri}: {error}");
    }
}

#[tokio::test]
async fn the_wrong_method_on_an_endpoint_is_a_json_405_naming_the_right_ones() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(trigger_config(dir.path()));
    for (method, uri, allowed, says) in [
        (
            "GET",
            "/get/first",
            "POST",
            "GET is not allowed on /get/first: use POST",
        ),
        (
            "GET",
            "/run",
            "POST",
            "GET is not allowed on /run: use POST",
        ),
        (
            "PUT",
            "/run/x",
            "POST, DELETE",
            "PUT is not allowed on /run/x: use POST or DELETE",
        ),
        (
            "POST",
            "/health",
            "GET",
            "POST is not allowed on /health: use GET",
        ),
        (
            "DELETE",
            "/assets/first",
            "GET",
            "DELETE is not allowed on /assets/first: use GET",
        ),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {uri}"
        );
        assert_eq!(resp.headers()["allow"], allowed, "{method} {uri}");
        assert_eq!(body_json(resp).await["error"], says);
    }
}

#[tokio::test]
async fn an_unloaded_target_is_refused_before_run_admission() {
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), false);
    std::fs::write(&config.files[0], "def broken(:\n").unwrap();
    let app = app(config);
    let (status, body) = send(&app, "POST", "/get/first").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(
        send(&app, "GET", "/health").await.1["load_errors"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(body["error"].is_string());
}

#[tokio::test]
async fn cancel_for_unknown_run_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/run/deadbeef")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn status_for_unknown_run_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/status/deadbeef")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn events_for_unknown_run_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/events/deadbeef")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn logs_for_unknown_run_returns_empty() {
    // Unknown run id → empty list, not an error: logs are durable history and
    // "no rows" is a valid answer.
    let dir = tempfile::tempdir().unwrap();
    let app = app(fixture_config(dir.path()));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/logs/deadbeef")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["logs"], serde_json::json!([]));
}

#[tokio::test]
async fn state_reports_the_next_run_in_the_servers_timezone() {
    // `0 5 * * *` in UTC is always 05:00 UTC; in Asia/Kolkata (UTC+5:30, no summer time) it
    // is always 23:30 UTC. The next run used to be computed in the machine's local time
    // whatever the server's `--timezone` (#289).
    for (zone, seconds_into_the_utc_day) in [("utc", 5 * 3600), ("Asia/Kolkata", 23 * 3600 + 1800)]
    {
        let dir = tempfile::tempdir().unwrap();
        let mut config = isolated_config(dir.path(), false);
        std::fs::write(
            &config.files[0],
            "from barca import asset, Schedule\n\n\
             @asset(freshness=Schedule(\"0 5 * * *\"))\ndef daily() -> int:\n    return 1\n",
        )
        .unwrap();
        config.timezone = zone.to_string();
        let (status, json) = send(&app(config), "GET", "/state").await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let next_run = chrono::DateTime::parse_from_rfc3339(
            json[0]["next_run"].as_str().expect("a scheduled node"),
        )
        .unwrap()
        .timestamp();
        assert_eq!(next_run % 86_400, seconds_into_the_utc_day, "{zone}");
    }
}

#[tokio::test]
async fn state_reports_every_node_without_creating_a_db() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), false));
    let (status, json) = send(&app, "GET", "/state").await;
    assert_eq!(status, StatusCode::OK);
    let nodes = json.as_array().expect("array of node states");
    assert_eq!(nodes.len(), 2);
    for n in nodes {
        if n["id"].as_str().is_some_and(|id| id.ends_with(":second")) {
            assert_eq!(n["cache"]["reason"], "cutoff_pending", "{n}");
        } else {
            assert_eq!(n["cache"]["state"], "never_run", "{n}");
        }
        assert!(n["last_materialization"].is_null());
        assert!(n["durations"].is_null());
        assert!(n["next_run"].is_null(), "unscheduled: {n}");
    }
    assert!(
        !dir.path().join("metadata.db").exists(),
        "GET /state created the DB"
    );
}

#[tokio::test]
async fn read_only_rejects_everything_that_runs() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), true));
    for (method, uri) in [
        ("POST", "/run"),
        ("POST", "/run/second"),
        ("POST", "/get/second"),
        ("DELETE", "/run/deadbeef"),
    ] {
        let (status, json) = send(&app, method, uri).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}");
        assert!(
            json["error"].as_str().unwrap_or("").contains("read-only"),
            "{method} {uri}: {json}"
        );
    }
    let (_, health) = send(&app, "GET", "/health").await;
    assert_eq!(health["read_only"], true);
    // A read-only server never schedules, whatever --no-schedule says.
    assert_eq!(health["scheduler"], false);
}

#[tokio::test]
async fn read_only_reads_never_create_or_touch_the_db() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), true));
    for uri in ["/state", "/assets/first", "/logs/deadbeef"] {
        let (status, _) = send(&app, "GET", uri).await;
        assert_eq!(status, StatusCode::OK, "GET {uri}");
    }
    let entries: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("metadata.db"))
        .collect();
    assert!(entries.is_empty(), "read-only reads created {entries:?}");
}

#[tokio::test]
async fn health_reports_writable_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), false));
    let (_, health) = send(&app, "GET", "/health").await;
    assert_eq!(health["read_only"], false);
    // fixture_config sets `schedule: false` (as `--no-schedule` would).
    assert_eq!(health["scheduler"], false);
}

#[tokio::test]
async fn health_reports_the_scheduler_when_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = isolated_config(dir.path(), false);
    config.schedule = true;
    let app = app(config);
    let (_, health) = send(&app, "GET", "/health").await;
    assert_eq!(health["scheduler"], true);
}

#[tokio::test]
async fn the_root_and_ui_redirect_relatively_to_the_ui() {
    // Relative `Location`s keep a reverse-proxy prefix: from /barca/ the
    // browser resolves `ui/` to /barca/ui/.
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), false));
    for uri in ["/", "/ui"] {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert!(
            resp.status().is_redirection(),
            "GET {uri}: {}",
            resp.status()
        );
        assert_eq!(resp.headers()["location"], "ui/", "GET {uri}");
    }
}

#[tokio::test]
async fn ui_page_is_served_or_explains_it_was_not_built() {
    // Whether `ui/dist` was built before this test binary decides which; both
    // are valid, a bare 404 or an API error is not.
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), false));
    let resp = app
        .oneshot(Request::builder().uri("/ui/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let ctype = resp.headers().get("content-type").cloned();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = String::from_utf8_lossy(&body);
    if status == StatusCode::OK {
        assert_eq!(ctype.unwrap(), "text/html; charset=utf-8");
        assert!(body.contains("<div id=\"root\">"), "{body}");
    } else {
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.contains("built without its web UI"), "{body}");
    }
}

#[tokio::test]
async fn run_events_are_not_buffered_by_proxies() {
    // A valid definition that fails in execution still owns a live event channel.
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), false);
    std::fs::write(
        &config.files[0],
        "from barca import asset\n@asset()\ndef broken(): raise RuntimeError('execution failed')\n",
    )
    .unwrap();
    let app = app(config);
    let (status, body) = send(&app, "POST", "/run").await;
    assert_eq!(status, StatusCode::OK);
    let handle = body["run_id"].as_str().unwrap().to_string();
    let resp = app
        .oneshot(
            Request::builder()
                .uri(format!("/events/{handle}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-accel-buffering"], "no");
    assert_eq!(resp.headers()["content-type"], "text/event-stream");
}

#[tokio::test]
async fn schema_reports_the_target_and_direct_inputs_without_creating_a_db() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(isolated_config(dir.path(), true));
    let (status, json) = send(&app, "GET", "/assets/second/schema").await;
    assert_eq!(status, StatusCode::OK);
    let nodes = json.as_array().unwrap();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0]["name"], "first");
    assert_eq!(nodes[1]["name"], "second");
    assert!(nodes.iter().all(|n| n["shape"].is_null()));
    assert!(!dir.path().join("metadata.db").exists());
    let (status, _) = send(&app, "GET", "/assets/missing/schema").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn schema_excludes_indirect_ancestors() {
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), true);
    let mut fixture = FIXTURE.to_string();
    fixture
        .push_str("\n@asset(inputs={\"second\": second})\ndef third(second):\n    return second\n");
    std::fs::write(&config.files[0], fixture).unwrap();
    let app = app(config);
    let (status, json) = send(&app, "GET", "/assets/third/schema").await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<_> = json
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["second", "third"]);
}

#[tokio::test]
async fn schema_reads_materialized_columns_and_reports_missing_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = isolated_config(dir.path(), true);
    // Run the repository's inspector with system Python, without requiring an
    // installed wheel or mutating the process-wide environment in parallel tests.
    let launcher = dir.path().join("inspect-python");
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python");
    std::fs::write(&launcher, format!(
        "#!/usr/bin/env python3\nimport sys, runpy\nsys.path.insert(0, {})\nrunpy.run_module(sys.argv[2], run_name='__main__')\n",
        serde_json::to_string(&source.display().to_string()).unwrap()
    )).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
    config.python = launcher;

    let summaries = barca_service::queries::list_assets(&config.files, &config.python)
        .await
        .unwrap();
    let first = summaries.iter().find(|n| n.id.ends_with(":first")).unwrap();
    let artifact = dir.path().join("rows.json");
    std::fs::write(
        &artifact,
        r#"[{"order_id":1,"region":"East"},{"order_id":2,"region":null}]"#,
    )
    .unwrap();
    barca_service::db::init_db(&config.resolved.db_path)
        .await
        .unwrap();
    let outputs = std::collections::HashMap::from([(
        first.id.clone(),
        barca_service::dispatch::OutputRef {
            path: artifact.display().to_string(),
            format: "json".into(),
            size_bytes: 64,
            elapsed_seconds: None,
            content_hash: None,
        },
    )]);
    barca_service::db::persist_outputs(&config.resolved.db_path, &outputs, &Default::default())
        .await
        .unwrap();
    let object_path = dir.path().join("object.json");
    std::fs::write(&object_path, r#"{"count":4,"enabled":true,"nothing":null}"#).unwrap();
    let second = summaries
        .iter()
        .find(|n| n.id.ends_with(":second"))
        .unwrap();
    let output = barca_service::dispatch::OutputRef {
        path: object_path.display().to_string(),
        format: "json".into(),
        size_bytes: 41,
        elapsed_seconds: None,
        content_hash: None,
    };
    barca_service::db::persist_outputs(
        &config.resolved.db_path,
        &std::collections::HashMap::from([(second.id.clone(), output)]),
        &Default::default(),
    )
    .await
    .unwrap();
    let app = app(config);
    let (status, json) = send(&app, "GET", "/assets/second/schema").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json[1]["shape"]["columns"],
        serde_json::json!([
            {"name":"count","type":"int"}, {"name":"enabled","type":"bool"}, {"name":"nothing","type":"null"}
        ])
    );
    assert_eq!(json[0]["shape"]["rows"], 2);
    assert_eq!(
        json[0]["shape"]["columns"][0],
        serde_json::json!({"name":"order_id","type":"int"})
    );
    assert_eq!(json[0]["shape"]["columns"][1]["type"], "str | null");
    std::fs::remove_file(artifact).unwrap();
    let (_, json) = send(&app, "GET", "/assets/second/schema").await;
    assert_eq!(json[0]["shape"]["note"], "artifact file not found");
}

#[tokio::test]
async fn runs_inspection_survives_server_restart_and_never_mutates_history() {
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), true);
    let path = &config.resolved.db_path;
    barca_service::db::init_db(path).await.unwrap();
    for (id, command, target, status) in [
        ("cli", "get", "first", "success"),
        ("scheduled", "run", "second", "failed"),
    ] {
        barca_service::db::create_run(path, id, command, "[\"old.py\"]", Some(target), Some(2))
            .await
            .unwrap();
        barca_service::db::insert_logs(
            path,
            id,
            &[barca_service::run_logs::RecordedLine {
                node_id: "old.py:first".into(),
                line: format!("from {id}"),
                stream: barca_service::LogStream::Stdout,
                ts: None,
            }],
        )
        .await
        .unwrap();
        barca_service::db::finish_run(path, id, status, 1, 1, 0.25)
            .await
            .unwrap();
    }
    let original = std::fs::read(path).unwrap();
    let modified = std::fs::metadata(path).unwrap().modified().unwrap();
    for _ in 0..2 {
        let router = app(config.clone()); // fresh server state has no polling handles
        let (status, list) = send(&router, "GET", "/runs?limit=1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["total"], 2);
        assert_eq!(list["truncated"], true);
        assert_eq!(list["runs"][0]["run_id"], "scheduled");
        assert!(list["runs"][0].get("handle").is_none());
        assert_eq!(list["runs"][0]["status"], "failed");
        let (status, detail) = send(&router, "GET", "/runs/cli").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["run"]["run_id"], "cli");
        assert_eq!(detail["run"]["files"], serde_json::json!(["old.py"]));
        assert_eq!(detail["run"]["steps_cached"], 1);
        assert_eq!(detail["run"]["triggered_by"], "manual");
        assert!(
            detail["run"]["outcome"].is_null(),
            "a CLI run has no stored outcome"
        );
        assert_eq!(detail["logs"][0]["line"], "from cli");
        assert!(detail["run"]["started_at"].as_str().unwrap().ends_with('Z'));
        assert_eq!(
            send(&router, "GET", "/runs/missing").await.0,
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(std::fs::read(path).unwrap(), original);
    assert_eq!(
        std::fs::metadata(path).unwrap().modified().unwrap(),
        modified
    );
}

#[tokio::test]
async fn runs_inspection_without_a_database_does_not_create_one() {
    let dir = tempfile::tempdir().unwrap();
    for read_only in [false, true] {
        let config = isolated_config(dir.path(), read_only);
        let path = config.resolved.db_path.clone();
        let router = app(config);
        let (status, list) = send(&router, "GET", "/runs").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["runs"], serde_json::json!([]));
        assert_eq!(
            send(&router, "GET", "/runs/missing").await.0,
            StatusCode::NOT_FOUND
        );
        assert!(!std::path::Path::new(&path).exists());
    }
}

#[tokio::test]
async fn groups_are_source_metadata_and_never_execution_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let config = isolated_config(dir.path(), true);
    let path = &config.files[0];
    std::fs::write(path, format!("{FIXTURE}\nfrom barca import group\npreparation = group('Preparation', members=[first], output=first)\ntraining = group('Training', members=[preparation, second], output=second)\n")).unwrap();
    let router = app(config.clone());
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/groups")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let groups = body_json(resp).await;
    assert_eq!(groups.as_array().unwrap().len(), 2);
    assert_eq!(groups[1]["members"][0], format!("group:{path}:preparation"));
    assert_eq!(groups[1]["output"], format!("{path}:second"));
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/assets")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let assets = body_json(resp).await;
    assert_eq!(assets.as_array().unwrap().len(), 2);
    assert!(!std::path::Path::new(&config.resolved.db_path).exists());
    // Fresh metadata on the next request, including invalid declarations.
    std::fs::write(
        path,
        format!(
            "{FIXTURE}\nfrom barca import group\ng = group('g', members=[first], output=second)\n"
        ),
    )
    .unwrap();
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/groups")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await, serde_json::json!([]));
    let (status, health) = send(&router, "GET", "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert!(!health["load_errors"].as_array().unwrap().is_empty());
    let (_, assets) = send(&router, "GET", "/assets").await;
    assert_eq!(assets.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn groups_use_the_healthy_subset_beside_invalid_sources_and_definitions() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = isolated_config(dir.path(), true);
    let path = config.files[0].clone();
    std::fs::write(&path, format!("{FIXTURE}\nfrom barca import group\ng = group('Preparation', members=[first, second], output=second)\n")).unwrap();
    let broken = dir.path().join("broken.py");
    std::fs::write(&broken, "from barca import asset\n@asset\ndef broken(:\n").unwrap();
    config.files.push(broken.display().to_string());
    let router = app(config);
    let (status, groups) = send(&router, "GET", "/groups").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(groups.as_array().unwrap().len(), 1);
    assert_eq!(
        send(&router, "GET", "/assets")
            .await
            .1
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // A valid file can contain an excluded definition too. Its unusable group
    // must disappear, without suppressing the same file's healthy nodes.
    std::fs::write(&path, format!("{FIXTURE}\nfrom barca import group\n@asset(inputs={{'x': missing}})\ndef excluded(x): return x\ng = group('Preparation', members=[first, excluded], output=first)\n")).unwrap();
    let (status, groups) = send(&router, "GET", "/groups").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(groups, serde_json::json!([]));
    assert_eq!(
        send(&router, "GET", "/assets")
            .await
            .1
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(
        send(&router, "GET", "/health").await.1["load_errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|error| error["error"].as_str().unwrap().contains("invalid group"))
    );
}

// ─── the run contract (RFC-0007 §3.4, #393) ─────────────────────────────────

/// A pipeline whose runs need a Python worker: an asset chain, a failing asset, a task that
/// prints a few thousand lines, and a scheduled asset.
const CONTRACT_FIXTURE: &str = r#"
from barca import asset, task, Schedule

@asset()
def first() -> dict:
    return {"n": 1}

@asset(inputs={"first": first})
def second(first: dict) -> dict:
    return {"n": first["n"] + 1}

@asset()
def broken() -> dict:
    raise ValueError("expected failure")

@task()
def chatty() -> None:
    for i in range(3000):
        print("line", i)

@asset(freshness=Schedule("* * * * * *"))
def ticking() -> int:
    return 1
"#;

/// A config whose workers import this checkout's python/ tree, with the DB and artifacts in
/// `dir`.
#[cfg(unix)]
fn runnable_config(dir: &std::path::Path) -> ServeConfig {
    use std::os::unix::fs::PermissionsExt;
    let mut config = isolated_config(dir, false);
    let source = dir.join("pipeline.py");
    std::fs::write(&source, CONTRACT_FIXTURE).unwrap();
    let py_tree = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python");
    let wrapper = dir.join("python");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nPYTHONPATH=\"{}${{PYTHONPATH:+:$PYTHONPATH}}\" exec python3 \"$@\"\n",
            py_tree.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    config.files = vec![source.display().to_string()];
    config.python = wrapper;
    config.timezone = "utc".into();
    config.resolved.local_artifact_dir = config.resolved.artifact_root.clone();
    std::fs::create_dir_all(&config.resolved.artifact_root).unwrap();
    config
}

/// Send `body` as JSON.
async fn send_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    mut body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    if matches!(uri, "/ledger/runs" | "/ledger/refresh") {
        let (_, head) = send_raw_json(
            app,
            "POST",
            "/ledger/lookup",
            serde_json::json!({"hashes":[]}),
        )
        .await;
        let row = if uri == "/ledger/runs" {
            &mut body["run"]
        } else {
            &mut body
        };
        if let Some(row) = row.as_object_mut() {
            row.entry("graph_digest")
                .or_insert_with(|| head["graph_digest"].clone());
        }
    }
    send_raw_json(app, method, uri, body).await
}

async fn send_raw_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, body_json(resp).await)
}

/// Every event of a run's stream, `(id, event)`, reading it to its end. `pause` waits before
/// each read, as a slow client does.
async fn read_events(
    app: &axum::Router,
    uri: &str,
    pause: std::time::Duration,
) -> Vec<(u64, serde_json::Value)> {
    use futures::StreamExt;
    let resp = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    let mut stream = resp.into_body().into_data_stream();
    let mut text = String::new();
    let read = async {
        while let Some(chunk) = stream.next().await {
            if !pause.is_zero() {
                tokio::time::sleep(pause).await;
            }
            text.push_str(std::str::from_utf8(&chunk.unwrap()).unwrap());
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), read)
        .await
        .expect("the stream ends after run_finished");
    text.split("\n\n")
        .filter_map(|frame| {
            let id = frame.lines().find_map(|l| l.strip_prefix("id: "))?;
            let data = frame.lines().find_map(|l| l.strip_prefix("data: "))?;
            let (epoch, sequence) = id.split_once(':').expect("attempt-scoped event cursor");
            assert_eq!(epoch.len(), 32);
            Some((
                sequence.parse::<u64>().unwrap() - 1,
                serde_json::from_str(data).unwrap(),
            ))
        })
        .collect()
}

/// Start `request` with `POST /runs` and return its run id.
async fn start_run(app: &axum::Router, request: serde_json::Value) -> String {
    let (status, body) = send_json(app, "POST", "/runs", request).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    body["run_id"].as_str().expect("a run id").to_string()
}

#[tokio::test]
async fn post_runs_refuses_what_the_cli_refuses_before_anything_starts() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = trigger_config(dir.path());
    let app = app(config.clone());
    let deployed = config.files[0].clone();
    for (body, want, says) in [
        (
            serde_json::json!({"command": "get", "targets": ["nope"]}),
            StatusCode::NOT_FOUND,
            "Asset 'nope' not found",
        ),
        (
            serde_json::json!({"command": "get", "targets": ["first"]}),
            StatusCode::CONFLICT,
            "'first' matches more than one node",
        ),
        (
            serde_json::json!({"command": "get", "targets": ["publish"]}),
            StatusCode::BAD_REQUEST,
            "'publish' is a task",
        ),
        (
            serde_json::json!({"command": "run", "targets": []}),
            StatusCode::BAD_REQUEST,
            "a target task is required",
        ),
        (
            serde_json::json!({"command": "get", "invented": 1}),
            StatusCode::BAD_REQUEST,
            "the request body is not a run request",
        ),
        (
            serde_json::json!({"command": "sql"}),
            StatusCode::BAD_REQUEST,
            "the request body is not a run request",
        ),
        (
            serde_json::json!({"command": "get", "files": ["elsewhere.py"]}),
            StatusCode::BAD_REQUEST,
            "'elsewhere.py' is not one of the deployed files",
        ),
    ] {
        let (status, error) = send_json(&app, "POST", "/runs", body.clone()).await;
        assert_eq!(status, want, "{body}: {error}");
        // The CLI's error envelope, with a kind and the exit code a local command has.
        assert_eq!(error["kind"], "usage", "{error}");
        assert_eq!(error["code"], 2, "{error}");
        assert!(
            error["error"].as_str().unwrap().starts_with(says),
            "{body}: {error}"
        );
        assert!(error.get("remediation").is_some(), "{error}");
    }
    // A request naming a deployed file is accepted as far as the files go.
    let (status, _) = send_json(
        &app,
        "POST",
        "/runs",
        serde_json::json!({"command": "get", "targets": ["nope"], "files": [deployed]}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // A dry run answers at once with the `--dry-run` JSON, and starts nothing.
    let (status, plan) = send_json(
        &app,
        "POST",
        "/runs",
        serde_json::json!({"command": "run", "targets": ["publish"], "dry_run": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{plan}");
    assert!(plan["steps"].is_array(), "{plan}");
    assert!(plan["summary"]["will_run"].is_number(), "{plan}");
    assert!(
        app.clone()
            .oneshot(Request::builder().uri("/runs").body(Body::empty()).unwrap())
            .await
            .is_ok()
    );
    assert!(!dir.path().join("metadata.db").exists(), "nothing ran");
    // A read-only server refuses to run, but still answers a dry run.
    config.read_only = true;
    let read_only = barca_server::app(config);
    let (status, error) = send_json(
        &read_only,
        "POST",
        "/runs",
        serde_json::json!({"command": "run", "targets": ["publish"]}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    let (status, _) = send_json(
        &read_only,
        "POST",
        "/runs",
        serde_json::json!({"command": "run", "targets": ["publish"], "dry_run": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

/// The whole contract on a real run: `POST /runs` answers the database id; the stream carries
/// `run_started`, the progress lines tagged with `when`, step results (cached ones too) and
/// `run_finished` with the outcome; `GET /runs/{id}` and `/output` answer from the DB after a
/// restart.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_run_streams_its_lines_and_outcome_and_is_answered_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let config = runnable_config(dir.path());
    let app = app(config.clone());

    let id = start_run(
        &app,
        serde_json::json!({"command": "get", "targets": ["second"], "agent": true}),
    )
    .await;
    let events = read_events(&app, &format!("/runs/{id}/events"), Default::default()).await;
    let ids: Vec<u64> = events.iter().map(|(n, _)| *n).collect();
    assert_eq!(
        ids,
        (0..events.len() as u64).collect::<Vec<_>>(),
        "numbered from 0"
    );
    assert_eq!(
        events[0].1,
        serde_json::json!({"type": "run_started", "run_id": id})
    );
    let lines: Vec<&serde_json::Value> = events
        .iter()
        .map(|(_, e)| e)
        .filter(|e| e["type"] == "line")
        .collect();
    assert!(
        lines.iter().any(|l| l["when"] == "agent"
            && l["line"].as_str().unwrap().starts_with("[barca] step:")
            && l["line"].as_str().unwrap().contains(":second completed")),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|l| l["when"] == "always" && l["line"].as_str().unwrap().contains("done in")),
        "the end-of-run line: {lines:?}"
    );
    let (_, last) = events.last().unwrap();
    assert_eq!(last["type"], "run_finished");
    assert_eq!(last["ok"], true);
    let outcome = last["outcome"].clone();
    assert_eq!(outcome["status"], "success");
    assert_eq!(
        outcome["run_id"],
        id.as_str(),
        "the run id is the database id"
    );
    // As `barca get --json` prints it: a pointer to the artifact (paths by default, #404).
    let pointer = &outcome["final_output"]["_barca_artifact"];
    assert_eq!(pointer["format"], "json");
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(pointer["path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(value, serde_json::json!({"n": 2}));

    // The same answer from GET /runs/{id}, and the run is in the history as an API run.
    let (status, run) = send(&app, "GET", &format!("/runs/{id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(run["run"]["status"], "success");
    assert_eq!(run["run"]["triggered_by"], "api");
    assert_eq!(run["run"]["outcome"], outcome);
    assert_eq!(run["run"]["target"], "second");
    let (_, history) = send(&app, "GET", "/history").await;
    assert_eq!(history["runs"][0]["run_id"], id.as_str());
    assert_eq!(history["runs"][0]["triggered_by"], "api");

    // A second get serves both steps from cache, and says so in the stream.
    let again = start_run(
        &app,
        serde_json::json!({"command": "get", "targets": ["second"]}),
    )
    .await;
    let events = read_events(&app, &format!("/runs/{again}/events"), Default::default()).await;
    let cached: Vec<_> = events
        .iter()
        .filter(|(_, e)| e["type"] == "step_finished" && e["cached"] == true)
        .collect();
    assert_eq!(cached.len(), 2, "{events:?}");

    // A failed step: the outcome carries the failed-run body and the envelope.
    let failed = start_run(
        &app,
        serde_json::json!({"command": "get", "targets": ["broken"]}),
    )
    .await;
    let events = read_events(&app, &format!("/runs/{failed}/events"), Default::default()).await;
    let outcome = &events.last().unwrap().1["outcome"];
    assert_eq!(outcome["status"], "failed");
    assert!(
        outcome["failed_node"]
            .as_str()
            .unwrap()
            .ends_with(":broken")
    );
    assert_eq!(outcome["envelope"]["kind"], "step_failed");
    assert_eq!(outcome["envelope"]["code"], 1);
    assert!(
        outcome["envelope"]["traceback"]
            .as_str()
            .unwrap()
            .contains("expected failure")
            || outcome["error"]
                .as_str()
                .unwrap()
                .contains("expected failure")
    );
    let (status, _) = send(&app, "DELETE", &format!("/runs/{failed}")).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "a finished run cannot be cancelled"
    );
    let (status, _) = send(&app, "GET", &format!("/runs/{failed}/output")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "a failed run has no output");

    let output = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/runs/{id}/output"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(output.status(), StatusCode::OK);
    assert_eq!(output.headers()["content-type"], "application/json");
    assert_eq!(body_json(output).await, serde_json::json!({"n": 2}));

    // A restart: the in-memory run state is gone, the answers are not.
    let restarted = barca_server::app(config);
    for (run_id, status) in [(&id, "success"), (&failed, "failed")] {
        let (code, run) = send(&restarted, "GET", &format!("/runs/{run_id}")).await;
        assert_eq!(code, StatusCode::OK, "{run}");
        assert_eq!(run["run"]["status"], status, "{run}");
        assert_eq!(run["run"]["triggered_by"], "api");
        assert_eq!(run["run"]["outcome"]["status"], status, "{run}");
        assert!(!run["steps"].as_array().unwrap().is_empty(), "{run}");
    }
    let output = restarted
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/runs/{id}/output"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(output.status(), StatusCode::OK);
    assert_eq!(body_json(output).await, serde_json::json!({"n": 2}));
    let (status, error) = send(&restarted, "GET", &format!("/runs/{id}/events")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    assert!(
        error["remediation"]
            .as_str()
            .unwrap()
            .contains(&format!("GET /runs/{id}"))
    );
}

/// A client that reads slowly receives every event once, in order, and a client that
/// reconnects receives the run again from its first event, every event once.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_and_a_reconnecting_subscriber_receive_every_event_once() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(runnable_config(dir.path()));
    let id = start_run(
        &app,
        serde_json::json!({"command": "run", "targets": ["chatty"]}),
    )
    .await;
    let uri = format!("/runs/{id}/events");
    // Reads one chunk per millisecond while the task prints 3000 lines.
    let slow = read_events(&app, &uri, std::time::Duration::from_millis(1)).await;
    let reconnect = read_events(&app, &uri, Default::default()).await;
    for events in [&slow, &reconnect] {
        let ids: Vec<u64> = events.iter().map(|(n, _)| *n).collect();
        assert_eq!(ids, (0..events.len() as u64).collect::<Vec<_>>());
        let logs: Vec<&str> = events
            .iter()
            .filter(|(_, e)| e["type"] == "log")
            .map(|(_, e)| e["line"].as_str().unwrap())
            .collect();
        assert_eq!(logs.len(), 3000, "every printed line, once");
        assert_eq!(logs[2999], "line 2999");
        assert_eq!(events.last().unwrap().1["type"], "run_finished");
    }
    assert_eq!(slow, reconnect);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn delete_runs_cancels_a_run_and_its_outcome_says_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let config = runnable_config(dir.path());
    std::fs::write(&config.files[0], SLOW_FIXTURE).unwrap();
    let app = app(config);
    let id = start_run(
        &app,
        serde_json::json!({"command": "get", "targets": ["slow_one"]}),
    )
    .await;
    let t0 = std::time::Instant::now();
    loop {
        let (_, run) = send(&app, "GET", &format!("/runs/{id}")).await;
        if run["run"]["status"] == "running" {
            break;
        }
        assert!(t0.elapsed() < std::time::Duration::from_secs(30), "{run}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let (status, body) = send(&app, "DELETE", &format!("/runs/{id}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "cancelling");
    let events = read_events(&app, &format!("/runs/{id}/events"), Default::default()).await;
    let outcome = &events.last().unwrap().1["outcome"];
    assert_eq!(outcome["status"], "cancelled");
    assert_eq!(outcome["envelope"]["code"], 130);
    let (_, run) = send(&app, "GET", &format!("/runs/{id}")).await;
    assert_eq!(run["run"]["status"], "cancelled");
}

/// Inspection in the CLI's shapes: `/list`, `/nodes`, `/history`, `/stats/{name}`,
/// `/project`, and `/health` with the API version, environment and store.
#[tokio::test]
async fn inspection_routes_answer_in_the_cli_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = isolated_config(dir.path(), false);
    config.resolved.local_artifact_dir = config.resolved.artifact_root.clone();
    let app = app(config.clone());
    let (status, list) = send(&app, "GET", "/list").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["total"], 2);
    assert_eq!(list["truncated"], false);
    assert_eq!(list["nodes"][0]["freshness"], "always");
    assert!(list["root"].is_string());
    let (status, nodes) = send(&app, "GET", "/nodes?targets=second").await;
    assert_eq!(status, StatusCode::OK, "{nodes}");
    assert!(
        nodes["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["id"].as_str().unwrap().ends_with(":second"))
    );
    let (status, all) = send(&app, "GET", "/nodes").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all["nodes"].as_array().unwrap().len(), 2);
    let (status, error) = send(&app, "GET", "/nodes?targets=nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    assert_eq!(error["kind"], "usage");
    let (status, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(history["runs"], serde_json::json!([]));
    assert_eq!(history["total"], 0);
    let (status, stats) = send(&app, "GET", "/stats/first").await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    assert!(
        stats["id"].as_str().unwrap().ends_with(":first"),
        "the CLI's `id` key: {stats}"
    );
    assert_eq!(stats["total_runs"], 0);
    let (status, _) = send(&app, "GET", "/stats/nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, project) = send(&app, "GET", "/project").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(project["api_version"], 1);
    assert_eq!(project["env"], config.resolved.env.as_str());
    let files = project["files"].as_array().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["sha256"].as_str().unwrap().len(), 64);
    let (_, health) = send(&app, "GET", "/health").await;
    assert_eq!(health["api_version"], 1);
    assert_eq!(health["env"], config.resolved.env.as_str());
    assert!(health["store_uri"].is_null(), "no separate store: {health}");
    let mut stored = config.clone();
    stored.resolved.artifact_root = "s3://team-bucket/barca/default/artifacts".into();
    let (_, health) = send(&barca_server::app(stored), "GET", "/health").await;
    assert_eq!(
        health["store_uri"],
        "s3://team-bucket/barca/default/artifacts"
    );
    // `/assets` and `/assets/{name}` in the CLI's shapes too.
    let (_, assets) = send(&app, "GET", "/assets").await;
    assert_eq!(assets[0]["freshness"], "always");
    let (_, asset) = send(&app, "GET", "/assets/first").await;
    assert_eq!(asset["asset"]["freshness"], "always");
    assert!(
        asset["stats"]["id"].as_str().unwrap().ends_with(":first"),
        "{asset}"
    );
    assert!(asset["stats"].get("node_id").is_none(), "{asset}");
    assert!(
        !dir.path().join("metadata.db").exists(),
        "inspection created the DB"
    );
}

// ─── pausing a schedule (#435) ──────────────────────────────────────────────

const SCHEDULED_FIXTURE: &str = r#"
from barca import asset, Schedule

@asset(freshness=Schedule("* * * * * *"))
def every_second() -> int:
    return 1

@asset()
def plain() -> int:
    return 2
"#;

/// Wait for `GET /schedule` to show a skipped tick of the only job.
async fn skipped_tick(app: &axum::Router) -> serde_json::Value {
    let t0 = std::time::Instant::now();
    loop {
        let (_, schedule) = send(app, "GET", "/schedule").await;
        if let Some(job) = schedule
            .as_array()
            .and_then(|jobs| jobs.first())
            .filter(|job| !job["last_skipped"].is_null())
        {
            return job.clone();
        }
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(30),
            "{schedule}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_schedule_skips_its_ticks_and_stays_paused_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = isolated_config(dir.path(), false);
    std::fs::write(&config.files[0], SCHEDULED_FIXTURE).unwrap();
    config.schedule = true;
    config.timezone = "utc".into();

    let app = app(config.clone());
    for (uri, want) in [
        ("/schedule/nope/pause", StatusCode::NOT_FOUND),
        ("/schedule/plain/pause", StatusCode::NOT_FOUND),
        (
            "/schedule/every_second/pause?until=tomorrow",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/schedule/every_second/pause?until=2001-01-01T00:00:00Z",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, error) = send(&app, "POST", uri).await;
        assert_eq!(status, want, "{uri}: {error}");
        assert_eq!(error["kind"], "usage", "{error}");
    }
    let (status, job) = send(&app, "POST", "/schedule/every_second/pause").await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(job["paused"], true);
    assert!(job["paused_until"].is_null(), "until resumed");

    // A restart: the scheduler starts with the job paused, and its ticks are skipped.
    let (restarted, start_scheduler) = barca_server::app_with_scheduler(config.clone());
    let scheduler = start_scheduler();
    let job = skipped_tick(&restarted).await;
    assert!(job.get("scheduler_liveness").is_none());
    let (status, summary) = send(&restarted, "GET", "/schedule?include_liveness=true").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(summary["jobs"][0]["id"], job["id"]);
    assert!(summary["scheduler_liveness"]["last_due_slot"].is_i64());
    assert_eq!(summary["scheduler_liveness"]["restart_count"], 0);
    assert_eq!(job["paused"], true, "{job}");
    assert_eq!(job["skip_reason"], "paused", "{job}");
    assert!(
        job["last_run"].is_null(),
        "a paused job started a run: {job}"
    );
    assert!(job["skipped_for"].is_null(), "{job}");

    // Paused until a time: reported, and resumed by hand.
    let until = (chrono::Utc::now() + chrono::Duration::hours(1))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let (status, job) = send(
        &restarted,
        "POST",
        &format!("/schedule/every_second/pause?until={until}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(job["paused"], true);
    let until_epoch = chrono::DateTime::parse_from_rfc3339(&until)
        .unwrap()
        .timestamp();
    assert_eq!(
        job["paused_until"],
        barca_service::time::rfc3339(until_epoch)
    );
    let (status, job) = send(&restarted, "POST", "/schedule/every_second/resume").await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(job["paused"], false);
    assert!(job["paused_until"].is_null());
    scheduler.abort();
    let _ = scheduler.await;

    // Resumed stays resumed across a restart.
    let again = barca_server::app(config.clone());
    let (status, job) = send(&again, "POST", "/schedule/every_second/resume").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(job["paused"], false);
    let (_, schedule) = send(&again, "GET", "/schedule").await;
    assert_eq!(
        schedule,
        serde_json::json!([]),
        "no scheduler started on this one"
    );

    // A read-only server neither pauses nor resumes.
    config.read_only = true;
    let read_only = barca_server::app(config);
    let (status, _) = send(&read_only, "POST", "/schedule/every_second/pause").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn every_error_body_is_the_cli_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(trigger_config(dir.path()));
    for (method, uri, status) in [
        ("GET", "/runs/missing", StatusCode::NOT_FOUND),
        ("GET", "/runs/missing/events", StatusCode::NOT_FOUND),
        ("GET", "/runs/missing/output", StatusCode::NOT_FOUND),
        ("DELETE", "/runs/missing", StatusCode::NOT_FOUND),
        ("GET", "/assets/first", StatusCode::CONFLICT),
        ("GET", "/nowhere", StatusCode::NOT_FOUND),
        ("PUT", "/runs", StatusCode::METHOD_NOT_ALLOWED),
        ("POST", "/get/publish", StatusCode::BAD_REQUEST),
    ] {
        let (got, body) = send(&app, method, uri).await;
        assert_eq!(got, status, "{method} {uri}: {body}");
        assert_eq!(body["kind"], "usage", "{method} {uri}: {body}");
        assert_eq!(body["code"], 2, "{method} {uri}: {body}");
        assert!(body["error"].is_string(), "{method} {uri}: {body}");
        assert!(body.get("remediation").is_some(), "{method} {uri}: {body}");
    }
}

// ─── the ledger (#402) ──────────────────────────────────────────────────────

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    barca_service::hash::hex(&sha2::Sha256::digest(bytes))
}

/// A server whose store is a directory beside its local artifact directory, as a deployment
/// with `[remote] uri` has.
fn ledger_config(dir: &std::path::Path) -> ServeConfig {
    let mut config = runnable_config(dir);
    config.resolved.artifact_root = dir.join("store/default/artifacts").display().to_string();
    config.resolved.local_artifact_dir = dir.join("local").display().to_string();
    config
}

/// Put `bytes` in the store at `{node}/{run_hash}.json` and return its store path.
fn store_object(config: &ServeConfig, node: &str, run_hash: &str, bytes: &[u8]) -> String {
    let dir =
        std::path::Path::new(&config.resolved.artifact_root).join(node.replace([':', '/'], "_"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{run_hash}.json"));
    std::fs::write(&path, bytes).unwrap();
    path.display().to_string()
}

fn ledger_post(
    client_run_id: &str,
    node: &str,
    run_hash: &str,
    path: &str,
    bytes: &[u8],
) -> serde_json::Value {
    serde_json::json!({
        "run": {
            "run_id": client_run_id,
            "command": "get",
            "files": ["pipeline.py"],
            "target": "first",
            "status": "success",
            "steps_total": 1,
            "steps_executed": 1,
            "steps_cached": 0,
            "started_at": "2026-10-20 12:00:00",
            "finished_at": "2026-10-20 12:00:01",
            "elapsed_seconds": 1.0,
            "host": "laptop-a"
        },
        "steps": [{
            "node_id": node,
            "run_hash": run_hash,
            "status": "success",
            "path": path,
            "format": "json",
            "size_bytes": bytes.len(),
            "digest": sha256_hex(bytes),
            "elapsed_seconds": 0.5,
            "attempts": 1
        }]
    })
}

async fn lookup_one(app: &axum::Router, node: &str, run_hash: &str) -> serde_json::Value {
    let (status, body) = send_json(
        app,
        "POST",
        "/ledger/lookup",
        serde_json::json!({"hashes": [{"node_id": node, "run_hash": run_hash}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["results"].as_array().unwrap().len(), 1, "{body}");
    body["results"][0].clone()
}

#[tokio::test]
async fn ledger_rejects_missing_or_stale_graph_before_verifying_objects() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(ledger_config(dir.path()));
    for digest in [None, Some("obsolete")] {
        let mut post = ledger_post("old", "pipeline.py:first", "hash", "missing.json", b"1");
        if let Some(digest) = digest {
            post["run"]["graph_digest"] = digest.into();
        }
        let (status, error) = send_raw_json(&app, "POST", "/ledger/runs", post).await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
        assert!(
            error.to_string().contains("ledger graph mismatch"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn the_ledger_records_only_posts_whose_objects_are_in_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let node = "pipeline.py:first";
    let hash = "a1b2c3d4e5f60718";

    // Nothing recorded yet.
    let miss = lookup_one(&app, node, hash).await;
    assert_eq!(miss["exists"], false, "{miss}");
    assert!(miss.get("path").is_none(), "{miss}");

    // The object is not in the store: 409 naming the node, and nothing recorded.
    let bytes = br#"{"n": 1}"#;
    let path = std::path::Path::new(&config.resolved.artifact_root)
        .join("pipeline.py_first")
        .join(format!("{hash}.json"))
        .display()
        .to_string();
    let (status, error) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-1", node, hash, &path, bytes),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(error["kind"], "usage");
    assert_eq!(error["code"], 2);
    assert!(
        error["error"].as_str().unwrap().starts_with(node),
        "{error}"
    );
    assert!(
        error["error"].as_str().unwrap().contains("no object"),
        "{error}"
    );
    assert!(error["remediation"].is_string(), "{error}");
    assert_eq!(lookup_one(&app, node, hash).await["exists"], false);
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(
        history["total"], 0,
        "a refused post records nothing: {history}"
    );

    // The same post once the object is there: 201, and the ledger has it.
    let path = store_object(&config, node, hash, bytes);
    let (status, accepted) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-1", node, hash, &path, bytes),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{accepted}");
    let run_id = accepted["run_id"].as_str().unwrap().to_string();
    assert_eq!(accepted["bytes_changed"], serde_json::json!([]));
    let hit = lookup_one(&app, node, hash).await;
    assert_eq!(hit["exists"], true, "{hit}");
    assert_eq!(hit["path"], path.as_str());
    assert_eq!(hit["format"], "json");
    assert_eq!(hit["size_bytes"], bytes.len());
    assert_eq!(hit["digest"], sha256_hex(bytes).as_str());

    // The run is in the server's history, posted by a client, under the server's run id.
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 1, "{history}");
    assert_eq!(history["runs"][0]["run_id"], run_id.as_str());
    assert_eq!(history["runs"][0]["triggered_by"], "client");
    assert_eq!(history["runs"][0]["client_run_id"], "c-1");
    assert_eq!(history["runs"][0]["status"], "success");

    // A repeated post of the same run (its answer was lost) is the run already recorded.
    let (status, again) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-1", node, hash, &path, bytes),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(again["run_id"], run_id.as_str());
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 1, "{history}");

    // A second machine posts the same run hash with other bytes: the ledger keeps its row and
    // says so.
    let other = br#"{"n": 2}"#;
    store_object(&config, node, hash, other);
    let (status, changed) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-2", node, hash, &path, other),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{changed}");
    assert_eq!(changed["bytes_changed"], serde_json::json!([node]));
    assert_eq!(
        lookup_one(&app, node, hash).await["digest"],
        sha256_hex(bytes).as_str()
    );

    // A digest that does not match the object is refused.
    let (status, error) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-3", node, hash, &path, bytes),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert!(
        error["error"].as_str().unwrap().contains("digest"),
        "{error}"
    );

    // An object outside the server's store is refused.
    let outside = dir.path().join("elsewhere.json");
    std::fs::write(&outside, bytes).unwrap();
    let (status, error) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-4", node, hash, &outside.display().to_string(), bytes),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("not in this server's artifact store"),
        "{error}"
    );

    // Not a post at all.
    let (status, error) =
        send_json(&app, "POST", "/ledger/runs", serde_json::json!({"run": 1})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["kind"], "usage");
}

/// `ledger_post` for one step, as one request of a run sent in parts (`partial`) or its last.
fn ledger_part(
    client_run_id: &str,
    node: &str,
    path: &str,
    bytes: &[u8],
    partial: bool,
) -> serde_json::Value {
    let mut post = ledger_post(client_run_id, node, "parthash", path, bytes);
    if partial {
        post["partial"] = serde_json::json!(true);
    }
    post["run"]["steps_total"] = serde_json::json!(3);
    post["run"]["steps_executed"] = serde_json::json!(3);
    post
}

/// The node ids of the step rows the run `run_id` has (`GET /runs/{run_id}`).
async fn run_steps(app: &axum::Router, run_id: &str) -> Vec<String> {
    let (status, view) = send(app, "GET", &format!("/runs/{run_id}?all=true")).await;
    assert_eq!(status, StatusCode::OK, "{view}");
    let mut nodes: Vec<String> = view["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["node_id"].as_str().unwrap().to_string())
        .collect();
    nodes.sort();
    nodes
}

/// #1343, `specs/interfaces/server-api.openapi.yaml`: a run sent in several requests. Each request is
/// verified and recorded on its own; the run row is written by the request that is not
/// `partial`; a request sent again adds nothing; and a request the server refuses leaves what
/// the requests before it recorded.
#[tokio::test]
async fn a_run_posted_in_parts_records_each_verified_part_and_the_run_with_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let hash = "parthash";
    let (a, b, c) = ("pipeline.py:a", "pipeline.py:b", "pipeline.py:c");
    let bytes = br#"{"n": 1}"#;
    let path_a = store_object(&config, a, hash, bytes);
    let history_total = |app: axum::Router| async move {
        let (_, history) = send(&app, "GET", "/history?limit=5").await;
        history["total"].as_u64().unwrap()
    };

    // A server that takes a run in parts says so, with the body limit of a request.
    let (_, health) = send(&app, "GET", "/health").await;
    assert_eq!(
        health["capabilities"]["ledger_post_bytes"], 2_097_152,
        "{health}"
    );

    // The first part: its result is in the ledger at once, and there is no run yet.
    let part_a = ledger_part("p-1", a, &path_a, bytes, true);
    let (status, first) = send_json(&app, "POST", "/ledger/runs", part_a.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let run_id = first["run_id"].as_str().unwrap().to_string();
    assert_eq!(lookup_one(&app, a, hash).await["exists"], true);
    assert_eq!(history_total(app.clone()).await, 0);
    let (status, _) = send(&app, "GET", &format!("/runs/{run_id}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The second part names an object that is not in the store: 409, nothing of that part
    // is recorded, and what the first part recorded stays. No reader is told `b` exists.
    let missing = std::path::Path::new(&config.resolved.artifact_root)
        .join("pipeline.py_b")
        .join(format!("{hash}.json"))
        .display()
        .to_string();
    let (status, error) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_part("p-1", b, &missing, bytes, true),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(lookup_one(&app, b, hash).await["exists"], false);
    assert_eq!(lookup_one(&app, a, hash).await["exists"], true);
    assert_eq!(history_total(app.clone()).await, 0);

    // The client sends the run again from its first part: the part already recorded adds
    // nothing, the second is recorded now that its object is there.
    let path_b = store_object(&config, b, hash, bytes);
    for (node, path) in [(a, &path_a), (b, &path_b), (a, &path_a)] {
        let (status, again) = send_json(
            &app,
            "POST",
            "/ledger/runs",
            ledger_part("p-1", node, path, bytes, true),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{again}");
        assert_eq!(again["run_id"], run_id.as_str());
        assert_eq!(again["bytes_changed"], serde_json::json!([]));
    }
    assert_eq!(history_total(app.clone()).await, 0);

    // Another machine posts the same result in a part of its own run meanwhile: with the same
    // bytes it adds nothing, with other bytes the ledger keeps its row and says so.
    let (status, same) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_part("q-1", a, &path_a, bytes, true),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{same}");
    assert_ne!(same["run_id"], run_id.as_str());
    assert_eq!(same["bytes_changed"], serde_json::json!([]));
    let other = br#"{"n": 2}"#;
    let mut differs = ledger_part("q-1", b, &path_b, bytes, true);
    differs["steps"][0]["digest"] = serde_json::json!(sha256_hex(other));
    differs["steps"][0]["size_bytes"] = serde_json::json!(other.len());
    std::fs::write(&path_b, other).unwrap();
    let (status, changed) = send_json(&app, "POST", "/ledger/runs", differs).await;
    assert_eq!(status, StatusCode::CREATED, "{changed}");
    assert_eq!(changed["bytes_changed"], serde_json::json!([b]));
    assert_eq!(
        lookup_one(&app, b, hash).await["digest"],
        sha256_hex(bytes).as_str()
    );
    std::fs::write(&path_b, bytes).unwrap();

    // The last part (not `partial`) records the run, under the id every part answered, with
    // the steps of every part.
    let path_c = store_object(&config, c, hash, bytes);
    let last = ledger_part("p-1", c, &path_c, bytes, false);
    let (status, done) = send_json(&app, "POST", "/ledger/runs", last.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{done}");
    assert_eq!(done["run_id"], run_id.as_str());
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 1, "{history}");
    assert_eq!(history["runs"][0]["run_id"], run_id.as_str());
    assert_eq!(history["runs"][0]["client_run_id"], "p-1");
    assert_eq!(history["runs"][0]["steps_executed"], 3);
    assert_eq!(run_steps(&app, &run_id).await, [a, b, c]);

    // Any request of a run that is recorded, sent again, is that run and adds nothing.
    for again in [part_a, last] {
        let (status, answer) = send_json(&app, "POST", "/ledger/runs", again).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        assert_eq!(answer["run_id"], run_id.as_str());
    }
    assert_eq!(run_steps(&app, &run_id).await, [a, b, c]);
    assert_eq!(history_total(app.clone()).await, 1);
}

/// Two machines send runs with the same results in parts at the same time: every result is
/// recorded once, by whichever request arrived first, and both runs are recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_runs_posted_in_parts_at_once_record_each_shared_result_once() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let bytes = br#"{"n": 1}"#;
    let (parts, each) = (4, 15);
    let node = |i: usize| format!("pipeline.py:wide[k={i:03}]");
    let paths: Vec<String> = (0..parts * each)
        .map(|i| store_object(&config, &node(i), "parthash", bytes))
        .collect();
    let request = |client: &str, part: usize| {
        let mut post = ledger_part(client, "", "", bytes, part + 1 < parts);
        let step = post["steps"][0].clone();
        post["steps"] = (part * each..(part + 1) * each)
            .map(|i| {
                let mut step = step.clone();
                step["node_id"] = serde_json::json!(node(i));
                step["path"] = serde_json::json!(paths[i]);
                step
            })
            .collect();
        post
    };
    let send_run = |client: &'static str| {
        let app = app.clone();
        let requests: Vec<serde_json::Value> = (0..parts).map(|p| request(client, p)).collect();
        tokio::spawn(async move {
            let mut run_id = String::new();
            for post in requests {
                let (status, answer) = send_json(&app, "POST", "/ledger/runs", post).await;
                assert_eq!(status, StatusCode::CREATED, "{answer}");
                assert_eq!(answer["bytes_changed"], serde_json::json!([]));
                run_id = answer["run_id"].as_str().unwrap().to_string();
            }
            run_id
        })
    };
    let (one, two) = tokio::join!(send_run("m-1"), send_run("m-2"));
    let (one, two) = (one.unwrap(), two.unwrap());
    assert_ne!(one, two);
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 2, "{history}");
    let (_, rows) = send(&app, "GET", "/materializations?limit=1").await;
    assert_eq!(rows["total"], parts * each, "one row a result: {rows}");
    let mut recorded = run_steps(&app, &one).await;
    recorded.extend(run_steps(&app, &two).await);
    recorded.sort();
    let all: Vec<String> = (0..parts * each).map(node).collect();
    assert_eq!(recorded, all);
    for i in [0, each, parts * each - 1] {
        assert_eq!(lookup_one(&app, &node(i), "parthash").await["exists"], true);
    }
}

/// #1381: after a refresh, the ledger answers with the digest of the object the store holds,
/// whatever was recorded when. A machine's waiting post is recorded after its refresh command
/// started (the command sends it first), and another machine's run can be recorded between
/// the refresh and the refresh run's post; the refresh overwrites the store's object after
/// both. `accepted_at` is the time the command started, as a client of 0.63.9 sends it: the
/// rows recorded after it used to stay valid.
#[tokio::test]
async fn after_a_refresh_the_ledger_holds_the_digest_of_the_object_in_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let (node, hash) = ("pipeline.py:first", "a1b2c3d4e5f60718");
    let digest_of = |bytes: &[u8]| sha256_hex(bytes);
    let refresh =
        |run: &'static str| serde_json::json!({"run_id": run, "accepted_at": 1.0, "nodes": [node]});

    // The waiting post, then the refresh, then the refresh run's post.
    let waiting = br#"{"n": 1}"#;
    let path = store_object(&config, node, hash, waiting);
    let (status, body) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-1", node, hash, &path, waiting),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = send_json(&app, "POST", "/ledger/refresh", refresh("c-2")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(lookup_one(&app, node, hash).await["exists"], false);
    let refreshed = br#"{"n": 2}"#;
    store_object(&config, node, hash, refreshed);
    let (status, body) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-2", node, hash, &path, refreshed),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["bytes_changed"], serde_json::json!([node]));
    assert_eq!(
        lookup_one(&app, node, hash).await["digest"],
        digest_of(refreshed).as_str()
    );

    // Another machine's run is recorded between a refresh and the refresh run's post.
    let (status, body) = send_json(&app, "POST", "/ledger/refresh", refresh("c-3")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let between = br#"{"n": 3}"#;
    store_object(&config, node, hash, between);
    let (status, body) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-4", node, hash, &path, between),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        lookup_one(&app, node, hash).await["digest"],
        digest_of(between).as_str()
    );
    let last = br#"{"n": 4}"#;
    store_object(&config, node, hash, last);
    let (status, body) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-3", node, hash, &path, last),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["bytes_changed"], serde_json::json!([node]));
    assert_eq!(
        lookup_one(&app, node, hash).await["digest"],
        digest_of(last).as_str()
    );

    // A refresh request of a recorded run, delivered again, invalidates nothing.
    let (status, body) = send_json(&app, "POST", "/ledger/refresh", refresh("c-3")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        lookup_one(&app, node, hash).await["digest"],
        digest_of(last).as_str()
    );
}

/// A body over the limit `GET /health` reports is `413` on every ledger route (#1357:
/// `POST /ledger/refresh` had the default limit and answered in plain text), and one at the
/// limit is read.
#[tokio::test]
async fn a_ledger_request_over_the_reported_limit_is_413() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(ledger_config(dir.path()));
    let limit = barca_service::ledger::POST_MAX_BYTES;
    for route in ["/ledger/runs", "/ledger/lookup", "/ledger/refresh"] {
        for (len, expected) in [
            (limit + 1, StatusCode::PAYLOAD_TOO_LARGE),
            // Not JSON, so `400` once it was read whole.
            (limit, StatusCode::BAD_REQUEST),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(route)
                        .header("content-type", "application/json")
                        .body(Body::from(vec![b' '; len]))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), expected, "{route} with {len} bytes");
            // Either way the body is the error envelope, and a `413` says how to send more.
            let error = body_json(resp).await;
            assert_eq!(error["kind"], "usage", "{error}");
            if expected == StatusCode::PAYLOAD_TOO_LARGE {
                assert!(
                    error["error"].as_str().unwrap().contains("2097152 bytes"),
                    "{error}"
                );
                assert!(
                    error["remediation"]
                        .as_str()
                        .unwrap()
                        .contains("several requests"),
                    "{error}"
                );
            }
        }
    }
}

/// One request of a run in numbered parts: `part` of `client`, with the step rows `steps`.
fn numbered_part(
    config: &ServeConfig,
    client: &str,
    part: u32,
    partial: bool,
    steps: &[(&str, &str, &str)],
) -> serde_json::Value {
    let bytes = br#"{"n": 1}"#;
    let mut post = ledger_part(client, "", "", bytes, partial);
    post["part"] = serde_json::json!(part);
    post["run"]["steps_executed"] = serde_json::json!(5000);
    post["steps"] = steps
        .iter()
        .map(|(node, hash, status)| {
            if *status == "failed" {
                return serde_json::json!({
                    "node_id": node, "run_hash": hash, "status": "failed", "error": "boom"
                });
            }
            let path = store_object(config, node, hash, bytes);
            serde_json::json!({
                "node_id": node, "run_hash": hash, "status": "success", "path": path,
                "format": "json", "size_bytes": bytes.len(), "digest": sha256_hex(bytes),
                "attempts": 1
            })
        })
        .collect();
    post
}

/// #1357: the last request of a run in numbered parts is refused unless the server holds
/// every request before it, so a run is not recorded with a fraction of its steps.
#[tokio::test]
async fn the_last_request_of_a_run_is_refused_without_the_requests_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let step = |node: &'static str| [(node, "h", "success")];

    // The last of three, alone: 409 naming the requests that are missing, and no run.
    let last = numbered_part(&config, "n-1", 3, false, &step("pipeline.py:c"));
    let (status, error) = send_json(&app, "POST", "/ledger/runs", last.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(error["reason"], "ledger_parts_missing", "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("does not hold requests 1, 2 of it"),
        "{error}"
    );
    assert!(
        error["remediation"]
            .as_str()
            .unwrap()
            .contains("from its first request"),
        "{error}"
    );
    assert_eq!(
        lookup_one(&app, "pipeline.py:c", "h").await["exists"],
        false
    );
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 0, "{history}");

    // With one of the two before it: still refused, for the other.
    let first = numbered_part(&config, "n-1", 1, true, &step("pipeline.py:a"));
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", first).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let (status, error) = send_json(&app, "POST", "/ledger/runs", last.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("does not hold request 2 of it"),
        "{error}"
    );

    // With both: recorded, with the steps of all three.
    let second = numbered_part(&config, "n-1", 2, true, &step("pipeline.py:b"));
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", second).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let (status, done) = send_json(&app, "POST", "/ledger/runs", last).await;
    assert_eq!(status, StatusCode::CREATED, "{done}");
    let run_id = done["run_id"].as_str().unwrap();
    assert_eq!(
        run_steps(&app, run_id).await,
        ["pipeline.py:a", "pipeline.py:b", "pipeline.py:c"]
    );

    // A run sent whole, and the requests of a client that does not number them (0.63.7 and
    // earlier), are recorded as before: the server cannot count those.
    let mut unnumbered = numbered_part(&config, "n-2", 1, false, &step("pipeline.py:d"));
    unnumbered.as_object_mut().unwrap().remove("part");
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", unnumbered).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
}

/// #1357: a request naming a run that is already recorded is that run only when the run holds
/// the steps it names. One that would add a step was answered `201` and recorded nothing.
#[tokio::test]
async fn a_request_after_the_last_one_is_refused_when_it_names_a_step_the_run_lacks() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let first = numbered_part(
        &config,
        "d-1",
        1,
        true,
        &[("pipeline.py:a", "h", "success")],
    );
    let last = numbered_part(
        &config,
        "d-1",
        2,
        false,
        &[("pipeline.py:b", "h", "success")],
    );
    for request in [&first, &last] {
        let (status, answer) = send_json(&app, "POST", "/ledger/runs", request.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
    }
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    let run_id = history["runs"][0]["run_id"].as_str().unwrap().to_string();

    for partial in [true, false] {
        let late = numbered_part(
            &config,
            "d-1",
            3,
            partial,
            &[("pipeline.py:late", "h", "success")],
        );
        let (status, error) = send_json(&app, "POST", "/ledger/runs", late).await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
        let message = error["error"].as_str().unwrap();
        assert!(message.contains("is already recorded here"), "{error}");
        assert!(
            message.contains("pipeline.py:late is not one of its steps"),
            "{error}"
        );
    }
    assert_eq!(
        lookup_one(&app, "pipeline.py:late", "h").await["exists"],
        false
    );
    assert_eq!(
        run_steps(&app, &run_id).await,
        ["pipeline.py:a", "pipeline.py:b"]
    );

    // A request of the run sent again (its answer was lost) is still the run, and so is one
    // naming a result another run recorded first, for which the run has no row of its own.
    let other = numbered_part(
        &config,
        "d-2",
        1,
        false,
        &[("pipeline.py:shared", "h", "success")],
    );
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", other).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let shared = numbered_part(
        &config,
        "d-1",
        1,
        true,
        &[("pipeline.py:shared", "h", "success")],
    );
    for again in [first, last, shared] {
        let (status, answer) = send_json(&app, "POST", "/ledger/runs", again).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        assert_eq!(answer["run_id"], run_id.as_str());
    }
}

/// #1357: a second row for a step of the same run that says something else of it is refused.
/// The first row would shadow it: the run kept `failed` for a step posted as `success`.
#[tokio::test]
async fn a_second_outcome_for_a_step_of_the_same_run_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let node = "pipeline.py:x";
    let failed = numbered_part(&config, "s-1", 1, true, &[(node, "h", "failed")]);
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", failed.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");

    let succeeded = numbered_part(
        &config,
        "s-1",
        2,
        false,
        &[("pipeline.py:y", "h", "success"), (node, "h", "success")],
    );
    let (status, error) = send_json(&app, "POST", "/ledger/runs", succeeded).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    let message = error["error"].as_str().unwrap();
    assert!(
        message.contains("pipeline.py:x: run s-1 already recorded this step as failed"),
        "{error}"
    );
    assert!(message.contains("this request says success"), "{error}");
    // Nothing of the refused request: not its other step, and no run.
    assert_eq!(
        lookup_one(&app, "pipeline.py:y", "h").await["exists"],
        false
    );
    assert_eq!(lookup_one(&app, node, "h").await["exists"], false);
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 0, "{history}");

    // Another run hash for the step is refused the same way; the same row again is a repeat.
    let rehashed = numbered_part(&config, "s-1", 2, true, &[(node, "other", "failed")]);
    let (status, error) = send_json(&app, "POST", "/ledger/runs", rehashed).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", failed).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let last = numbered_part(
        &config,
        "s-1",
        2,
        false,
        &[("pipeline.py:y", "h", "success")],
    );
    let (status, done) = send_json(&app, "POST", "/ledger/runs", last).await;
    assert_eq!(status, StatusCode::CREATED, "{done}");
    let (_, view) = send(
        &app,
        "GET",
        &format!("/runs/{}?all=true", done["run_id"].as_str().unwrap()),
    )
    .await;
    let outcomes: Vec<(&str, &str)> = view["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["node_id"].as_str().unwrap(),
                s["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(outcomes.len(), 2, "{view}");
    assert!(outcomes.contains(&(node, "failed")), "{view}");
}

/// #1357: `GET /assets/{name}` lists no execution under a run id that `GET /runs/{id}` does
/// not know: the step rows of a run still being posted appear with the run.
#[tokio::test]
async fn an_asset_lists_a_posted_run_only_once_the_run_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let (_, asset) = send(&app, "GET", "/assets/first").await;
    let node = asset["asset"]["id"].as_str().unwrap().to_string();
    let node = node.as_str();
    // The run ids of `recent_runs`, and `total_runs`: one rule for both.
    let recent = |app: axum::Router| async move {
        let (status, asset) = send(&app, "GET", "/assets/first").await;
        assert_eq!(status, StatusCode::OK, "{asset}");
        let listed = asset["stats"]["recent_runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["run_id"].as_str().unwrap_or_default().to_string())
            .collect::<Vec<_>>();
        assert_eq!(asset["stats"]["total_runs"], listed.len(), "{asset}");
        listed
    };

    let first = numbered_part(&config, "u-1", 1, true, &[(node, "h", "success")]);
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", first).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let run_id = answer["run_id"].as_str().unwrap().to_string();
    // The result is in the ledger; the run is not, and the asset does not name it.
    assert_eq!(lookup_one(&app, node, "h").await["exists"], true);
    let (status, _) = send(&app, "GET", &format!("/runs/{run_id}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(recent(app.clone()).await, Vec::<String>::new());

    let last = numbered_part(
        &config,
        "u-1",
        2,
        false,
        &[("pipeline.py:other", "h", "success")],
    );
    let (status, done) = send_json(&app, "POST", "/ledger/runs", last).await;
    assert_eq!(status, StatusCode::CREATED, "{done}");
    let (status, _) = send(&app, "GET", &format!("/runs/{run_id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(recent(app.clone()).await, [run_id]);
}

/// #1357: `part` is the client's number, so it is checked before anything is read or held
/// for it. One over the limit, the values a review sent (the largest took the server's
/// memory and held every other post up) and 0 are a usage error; the answer is small and
/// immediate, and nothing is recorded.
#[tokio::test]
async fn a_request_number_out_of_range_is_a_usage_error_decided_before_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let database = std::path::Path::new(&config.resolved.db_path);
    let before = database.exists();
    let max = barca_service::ledger::PART_MAX_NUMBER;
    for part in [0, max + 1, 2_000_000, 20_000_000, u32::MAX] {
        for partial in [false, true] {
            let request = numbered_part(
                &config,
                "big-1",
                part,
                partial,
                &[("pipeline.py:x", "h", "failed")],
            );
            let started = std::time::Instant::now();
            let (status, error) = send_json(&app, "POST", "/ledger/runs", request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{part}: {error}");
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "{part}"
            );
            assert_eq!(error["kind"], "usage", "{error}");
            assert!(error.to_string().len() < 1000, "{part}: {error}");
            let message = error["error"].as_str().unwrap();
            assert!(
                message.contains(&format!("\"part\": {part} is not a request number")),
                "{error}"
            );
            assert!(message.contains(&format!("at most {max}")), "{error}");
        }
    }
    assert_eq!(
        database.exists(),
        before,
        "a refused number opens no database"
    );
    let (_, history) = send(&app, "GET", "/history?limit=5").await;
    assert_eq!(history["total"], 0, "{history}");

    // The highest number the server takes, as a last request with nothing before it: the
    // refusal names the first few missing requests and counts the rest.
    let last = numbered_part(
        &config,
        "big-1",
        max,
        false,
        &[("pipeline.py:x", "h", "failed")],
    );
    let held = numbered_part(
        &config,
        "big-1",
        3,
        true,
        &[("pipeline.py:y", "h", "failed")],
    );
    let (status, answer) = send_json(&app, "POST", "/ledger/runs", held).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let started = std::time::Instant::now();
    let (status, error) = send_json(&app, "POST", "/ledger/runs", last).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    assert_eq!(error["reason"], "ledger_parts_missing", "{error}");
    assert!(error.to_string().len() < 1000, "{error}");
    assert!(
        error["error"].as_str().unwrap().contains(&format!(
            "does not hold {} requests (the first are 1, 2, 4, 5, 6) of it",
            max - 2
        )),
        "{error}"
    );
}

/// The refusal of a second outcome for a step is for a run that is not recorded yet. Once the
/// last request recorded the run it takes nothing more: a request naming one of its steps is
/// answered as the run (`201`, its run id), whatever it says of the step, and records
/// nothing. A digest in a row can change after the run is recorded (a machine that finds
/// other bytes in the store records theirs), so a request sent again after a lost answer may
/// differ from the row, and refusing it would leave that client's post waiting for good.
#[tokio::test]
async fn a_request_for_a_recorded_run_is_answered_as_the_run_and_records_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let config = ledger_config(dir.path());
    let app = app(config.clone());
    let node = "pipeline.py:x";
    let first = numbered_part(&config, "f-1", 1, true, &[(node, "h", "failed")]);
    let last = numbered_part(
        &config,
        "f-1",
        2,
        false,
        &[("pipeline.py:y", "h", "success")],
    );
    let mut run_id = String::new();
    for request in [&first, &last] {
        let (status, answer) = send_json(&app, "POST", "/ledger/runs", request.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        run_id = answer["run_id"].as_str().unwrap().to_string();
    }
    let steps = |app: axum::Router, run_id: String| async move {
        let (_, view) = send(&app, "GET", &format!("/runs/{run_id}?all=true")).await;
        let mut steps: Vec<(String, String)> = view["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                (
                    s["node_id"].as_str().unwrap().to_string(),
                    s["status"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        steps.sort();
        steps
    };
    let recorded = steps(app.clone(), run_id.clone()).await;
    assert_eq!(recorded.len(), 2);

    for (hash, status) in [("h", "failed"), ("other", "failed"), ("other", "success")] {
        for partial in [true, false] {
            let again = numbered_part(&config, "f-1", 1, partial, &[(node, hash, status)]);
            let (code, answer) = send_json(&app, "POST", "/ledger/runs", again).await;
            assert_eq!(code, StatusCode::CREATED, "{hash} {status}: {answer}");
            assert_eq!(answer["run_id"], run_id.as_str());
        }
    }
    assert_eq!(steps(app.clone(), run_id).await, recorded);
    assert_eq!(lookup_one(&app, node, "other").await["exists"], false);
}

#[tokio::test]
async fn a_server_without_a_store_or_a_read_only_one_takes_no_posts() {
    let dir = tempfile::tempdir().unwrap();
    let config = runnable_config(dir.path());
    let app = app(config.clone());
    let (status, error) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-1", "pipeline.py:first", "h", "/x.json", b"1"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("no artifact store"),
        "{error}"
    );

    let dir = tempfile::tempdir().unwrap();
    let mut config = ledger_config(dir.path());
    config.read_only = true;
    let app = barca_server::app(config);
    let (status, error) = send_json(
        &app,
        "POST",
        "/ledger/runs",
        ledger_post("c-1", "pipeline.py:first", "h", "/x.json", b"1"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    // A read-only server answers lookups from a snapshot, and creates no database.
    assert_eq!(
        lookup_one(&app, "pipeline.py:first", "h").await["exists"],
        false
    );
    assert!(!dir.path().join("metadata.db").exists());
}

#[tokio::test]
async fn health_reports_whether_the_scheduler_runs_and_no_metadata_error() {
    for (read_only, schedule, enabled) in [
        (false, true, true),
        (false, false, false),
        (true, true, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = isolated_config(dir.path(), read_only);
        config.schedule = schedule;
        let (_, health) = send(&app(config), "GET", "/health").await;
        assert_eq!(
            health["scheduler_enabled"], enabled,
            "{read_only} {schedule}"
        );
        assert_eq!(health["metadata_error"], serde_json::Value::Null);
    }
}

/// A metadata DB barca cannot use is one structured error naming it (`reason`
/// `metadata_unusable`, with a remediation), never a SQL error, on a writer and a read-only
/// server; `/health` reports it until a read succeeds again (#513).
#[tokio::test]
async fn an_unusable_metadata_db_is_a_structured_error_reported_on_health() {
    for read_only in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let config = isolated_config(dir.path(), read_only);
        let db = config.resolved.db_path.clone();
        std::fs::write(&db, "x".repeat(4096)).unwrap();
        let app = app(config);
        for uri in ["/state", "/runs"] {
            let (status, body) = send(&app, "GET", uri).await;
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "GET {uri}: {body}"
            );
            assert_eq!(body["kind"], "infra");
            assert_eq!(body["code"], 3);
            assert_eq!(body["reason"], "metadata_unusable");
            let error = body["error"].as_str().unwrap();
            assert!(error.contains(&db), "{error}");
            assert!(!error.contains("Parse error"), "{error}");
            let fix = body["remediation"].as_str().unwrap();
            assert!(fix.contains("barca state restore"), "{fix}");
            assert!(fix.contains("upgrade barca"), "{fix}");
        }
        let (_, health) = send(&app, "GET", "/health").await;
        let reported = health["metadata_error"].as_str().unwrap();
        assert!(reported.contains(&db), "{reported}");

        // Moved aside: the next read succeeds, and /health clears.
        std::fs::remove_file(&db).unwrap();
        assert_eq!(send(&app, "GET", "/state").await.0, StatusCode::OK);
        let (_, health) = send(&app, "GET", "/health").await;
        assert_eq!(health["metadata_error"], serde_json::Value::Null);
    }
}

#[tokio::test]
async fn a_writer_serve_whose_metadata_db_cannot_be_used_fails_before_binding() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = isolated_config(dir.path(), false);
    config.schedule = true;
    let db = config.resolved.db_path.clone();
    let junk = "not a database at all ".repeat(20);
    std::fs::write(&db, &junk).unwrap();
    let error = barca_server::serve(config).await.unwrap_err();
    let barca_server::ServeError::Metadata(barca_service::BarcaError::MetadataUnusable {
        path,
        why,
    }) = &error
    else {
        panic!("not a metadata error: {error}");
    };
    assert_eq!(path, &db);
    assert!(why.contains("SQLite header"), "{why}");
    assert_eq!(
        std::fs::read_to_string(&db).unwrap(),
        junk,
        "left as it was"
    );
}

/// `GET /state` once more, with the `ETag` of the last answer: `(status, etag, body)`.
async fn state_again(
    app: &axum::Router,
    etag: Option<&str>,
) -> (StatusCode, Option<String>, serde_json::Value) {
    let mut request = Request::builder().uri("/state");
    if let Some(tag) = etag {
        request = request.header("if-none-match", tag);
    }
    let resp = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let tag = resp
        .headers()
        .get("etag")
        .map(|v| v.to_str().unwrap().to_string());
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, tag, body)
}

fn cache_state(nodes: &serde_json::Value, name: &str) -> String {
    nodes
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["name"] == name)
        .map(|n| n["cache"]["state"].as_str().unwrap().to_string())
        .unwrap_or_else(|| panic!("no {name} in {nodes}"))
}

/// The tag of a state that has stopped changing: a read with it is a `304` with no body. The
/// fixture's every-second `ticking` asset may move its slots (`next_run`, `prev_run`,
/// `late_since`, and its `schedule` block, which holds the same) between two reads, which rightly changes the tag, so that alone is read again;
/// any other difference fails.
#[cfg(unix)]
async fn settled_state_tag(
    app: &axum::Router,
    mut tag: String,
    mut nodes: serde_json::Value,
) -> String {
    let without_next_run = |nodes: &serde_json::Value| {
        let mut nodes = nodes.clone();
        for node in nodes.as_array_mut().unwrap() {
            let node = node.as_object_mut().unwrap();
            for slot in ["next_run", "prev_run", "late_since", "schedule"] {
                node.remove(slot);
            }
        }
        nodes
    };
    for _ in 0..3 {
        let (status, next_tag, body) = state_again(app, Some(&tag)).await;
        if status == StatusCode::NOT_MODIFIED {
            assert!(body.is_null(), "a 304 has no body");
            return tag;
        }
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(without_next_run(&nodes), without_next_run(&body));
        tag = next_tag.expect("an ETag");
        nodes = body;
    }
    panic!("the state never settled: {nodes}");
}

/// The read routes keep what they computed until the sources or the database change
/// (`read_cache`): a kept answer must never hide a run that finished or an edit, and an
/// unchanged poll is a `304` with no body.
#[cfg(unix)]
#[tokio::test]
async fn a_kept_state_shows_a_new_run_and_an_edit_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let config = runnable_config(dir.path());
    let source = config.files[0].clone();
    let app = app(config);
    // Sources are trusted once they have been still for a moment.
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;

    let (status, tag, nodes) = state_again(&app, None).await;
    assert_eq!(status, StatusCode::OK, "{nodes}");
    assert_eq!(cache_state(&nodes, "second"), "unknown");
    let tag = settled_state_tag(&app, tag.expect("an ETag"), nodes).await;

    // A run: the next answer has it, with no wait.
    let id = start_run(
        &app,
        serde_json::json!({"command": "get", "targets": ["second"]}),
    )
    .await;
    let events = read_events(&app, &format!("/runs/{id}/events"), Default::default()).await;
    assert_eq!(events.last().unwrap().1["ok"], true, "{events:?}");
    let (status, _, nodes) = state_again(&app, Some(&tag)).await;
    assert_eq!(status, StatusCode::OK, "the run changed the state");
    assert_eq!(cache_state(&nodes, "second"), "cached", "{nodes}");
    assert_eq!(cache_state(&nodes, "first"), "cached");

    // Kept again once the database is still (the run's last writes may land after its last
    // event), and still right.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let (_, after_run, nodes) = state_again(&app, None).await;
    assert_eq!(cache_state(&nodes, "second"), "cached");
    let after_run = Some(settled_state_tag(&app, after_run.expect("an ETag"), nodes).await);

    // An edit to `second`: stale at once.
    let text = std::fs::read_to_string(&source).unwrap();
    std::fs::write(
        &source,
        text.replace("first[\"n\"] + 1", "first[\"n\"] + 2"),
    )
    .unwrap();
    let (status, _, nodes) = state_again(&app, after_run.as_deref()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cache_state(&nodes, "second"), "stale", "{nodes}");
    assert_eq!(cache_state(&nodes, "first"), "cached");
}

/// [`isolated_config`] for a server that offers `ops.py` to submitted graphs.
fn operations_config(dir: &std::path::Path, read_only: bool) -> ServeConfig {
    let mut config = isolated_config(dir, read_only);
    std::fs::write(
        dir.join("ops.py"),
        "def score(delivery=None):\n    return 1\n",
    )
    .unwrap();
    config.resolved.server_operations = vec!["ops.py".into()];
    config
}

fn score_graph(runtime: &str, keys: usize) -> String {
    serde_json::json!({
        "schema_version": 1, "graph_id": "inventory",
        "nodes": [{"id": "score", "kind": "asset", "runtime": runtime,
                   "content": {"source_file": "ops.py", "function_name": "score"},
                   "partitions": {"delivery": {
                       "type": "static", "values": (0..keys).collect::<Vec<_>>()
                   }}}]
    })
    .to_string()
}

async fn submit_graph(router: &axum::Router, document: String) -> (StatusCode, serde_json::Value) {
    let request = Request::post("/dynamic")
        .header("content-type", "application/json")
        .body(Body::from(document))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    (response.status(), body_json(response).await)
}

async fn revision_bytes(router: &axum::Router, revision: &serde_json::Value) -> Vec<u8> {
    let request = Request::get(format!("/dynamic/{}", revision.as_str().unwrap()))
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn dynamic_graph_survives_restart_and_read_only_refuses_writes() {
    let dir = tempfile::tempdir().unwrap();
    let document = score_graph("python", 2);
    let writer = app(operations_config(dir.path(), false));
    let (status, receipt) = submit_graph(&writer, document.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{receipt}");
    assert_eq!(receipt["graph_id"], "inventory");
    assert_eq!(receipt["nodes"], 1);
    let (status, again) = submit_graph(&writer, document.clone()).await;
    assert_eq!((status, &again), (StatusCode::OK, &receipt));

    // Other bytes are another revision, and the first stays what it was.
    let (status, other) = submit_graph(&writer, format!("{document}\n")).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_ne!(other["revision"], receipt["revision"]);

    let reader = app(operations_config(dir.path(), true));
    let (status, _) = submit_graph(&reader, document.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        revision_bytes(&reader, &receipt["revision"]).await,
        document.as_bytes()
    );
    let (_, assets) = send(&reader, "GET", "/assets").await;
    assert!(
        assets
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["id"] == "score"),
        "{assets}"
    );
}

#[tokio::test]
async fn dynamic_refuses_what_it_cannot_run_and_keeps_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(operations_config(dir.path(), false));
    for document in [score_graph("custom", 1), "{}".to_string()] {
        let (status, body) = submit_graph(&router, document).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
    assert!(!dir.path().join(".barca/dynamic").exists());
}

#[tokio::test]
async fn dynamic_accepts_a_hundred_thousand_partition_keys() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(operations_config(dir.path(), false));
    let (status, body) = submit_graph(&router, score_graph("python", 100_000)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
