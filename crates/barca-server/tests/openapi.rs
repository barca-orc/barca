//! Normative current-wire conformance: real app() registration and responses, not mock handlers.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use barca_server::{ServeConfig, app, draining_app};
use futures::StreamExt;
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, sync::OnceLock, time::Duration};
use tower::ServiceExt;

mod common;

fn contract() -> &'static Value {
    static DOC: OnceLock<Value> = OnceLock::new();
    DOC.get_or_init(|| {
        serde_yaml_ng::from_str(include_str!(
            "../../../specs/interfaces/server-api.openapi.yaml"
        ))
        .unwrap()
    })
}
fn validator(schema: &Value) -> jsonschema::Validator {
    jsonschema::validator_for(&json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "components": contract()["components"], "allOf": [schema]
    }))
    .unwrap()
}
fn validate(schema: &Value, body: &Value) {
    let v = validator(schema);
    let errors: Vec<_> = v.iter_errors(body).map(|e| e.to_string()).collect();
    assert!(
        errors.is_empty(),
        "schema mismatch: {errors:?}\nbody: {body}"
    );
}
fn config(dir: &Path, read_only: bool) -> ServeConfig {
    common::leave_source_tree();
    let source = dir.join("pipeline.py");
    std::fs::write(
        &source,
        r#"
from barca import asset, task
@asset()
def first() -> dict:
    return {"n": 1}
@asset(inputs={"first": first})
def second(first: dict) -> dict:
    return {"n": first["n"] + 1}
@asset()
def broken() -> dict:
    raise ValueError("expected contract failure")
@task(inputs={"first": first})
def publish(first: dict) -> None:
    print("published", first["n"])
@task()
def slow() -> None:
    import time
    time.sleep(60)
"#,
    )
    .unwrap();
    let mut resolved = barca_service::config::resolve_in(None, dir).unwrap();
    resolved.db_path = dir.join("metadata.db").display().to_string();
    resolved.artifact_root = dir.join("artifacts").display().to_string();
    resolved.local_artifact_dir = resolved.artifact_root.clone();
    let python = barca_service::commands::find_python();
    // Plain cargo test runs before CI installs a wheel. Follow api.rs's repository
    // launcher convention, scoped to children instead of changing parallel tests' env.
    #[cfg(unix)]
    let python = {
        use std::os::unix::fs::PermissionsExt;
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python");
        let launcher = dir.join("contract-python");
        let source = serde_json::to_string(&source.display().to_string()).unwrap();
        let interpreter = serde_json::to_string(&python.display().to_string()).unwrap();
        std::fs::write(&launcher, format!(
            "#!/usr/bin/env python3\nimport os, sys\nos.environ['PYTHONPATH'] = {source} + (os.pathsep + os.environ['PYTHONPATH'] if os.environ.get('PYTHONPATH') else '')\nos.execvp({interpreter}, [{interpreter}, *sys.argv[1:]])\n"
        )).unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
        launcher
    };
    ServeConfig {
        files: vec![source.display().to_string()],
        host: "127.0.0.1".parse().unwrap(),
        port: 0,
        watch: false,
        schedule: false,
        timezone: "utc".into(),
        python,
        resolved,
        read_only,
    }
}
async fn request(router: &Router, method: &str, path: &str) -> axum::response::Response {
    router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
}
async fn request_json(router: &Router, method: &str, path: &str, body: Value) -> (u16, Value) {
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let bytes = to_bytes(resp.into_body(), 8 * 1024 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
async fn checked(router: &Router, method: &str, url: &str, path: &str, status: u16) -> Value {
    let resp = request(router, method, url).await;
    assert_eq!(resp.status().as_u16(), status, "{method} {url}");
    if status == 405 {
        assert!(
            resp.headers().contains_key("allow"),
            "405 lost Allow header"
        );
    }
    let operation = &contract()["paths"][path][method.to_lowercase()];
    let spec = if operation.is_null() && status == 405 {
        &contract()["x-fallback-responses"]["405"]
    } else {
        &operation["responses"][status.to_string()]
    };
    assert!(!spec.is_null(), "undocumented {method} {path} {status}");
    for (name, header) in spec["headers"].as_object().into_iter().flatten() {
        let actual = resp
            .headers()
            .get(name)
            .unwrap_or_else(|| panic!("missing {name} on {method} {url}"))
            .to_str()
            .unwrap();
        validate(&header["schema"], &json!(actual));
    }
    let content_type = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().split(';').next().unwrap().to_owned());
    let bytes = to_bytes(resp.into_body(), 8 * 1024 * 1024).await.unwrap();
    if method == "HEAD" {
        assert!(bytes.is_empty());
        return Value::Null;
    }
    if let Some(mime) = content_type {
        let schema = &spec["content"][&mime]["schema"];
        assert!(
            !schema.is_null(),
            "undocumented content type {mime} on {method} {url}: {bytes:?}"
        );
        let body = if mime == "application/json" {
            serde_json::from_slice(&bytes).unwrap()
        } else {
            json!(String::from_utf8_lossy(&bytes))
        };
        validate(schema, &body);
        body
    } else {
        assert!(bytes.is_empty());
        Value::Null
    }
}

/// A repeated `GET` of `url` with the `ETag` of the first answer is the documented `304`: no
/// body, the same `ETag`.
async fn not_modified(router: &Router, url: &str, path: &str) {
    let first = request(router, "GET", url).await;
    let tag = first
        .headers()
        .get("etag")
        .unwrap_or_else(|| panic!("no ETag on GET {url}"))
        .clone();
    let again = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(url)
                .header("if-none-match", tag.clone())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(again.status(), StatusCode::NOT_MODIFIED, "GET {url} again");
    let spec = &contract()["paths"][path]["get"]["responses"]["304"];
    assert!(!spec.is_null(), "undocumented GET {path} 304");
    for (name, header) in spec["headers"].as_object().into_iter().flatten() {
        let actual = again
            .headers()
            .get(name)
            .unwrap_or_else(|| panic!("missing {name} on the 304 of {url}"));
        validate(&header["schema"], &json!(actual.to_str().unwrap()));
    }
    assert_eq!(again.headers().get("etag"), Some(&tag));
    assert!(to_bytes(again.into_body(), 1024).await.unwrap().is_empty());
}

#[test]
fn cache_state_enum_matches_the_rust_enum() {
    // `cache.state` is one Rust enum; the contract lists exactly its spellings, in its order.
    let listed: Vec<&str> =
        contract()["components"]["schemas"]["Cache"]["properties"]["state"]["enum"]
            .as_array()
            .expect("Cache.state enum")
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
    let rust: Vec<&str> = barca_service::cache_state::CacheState::ALL
        .iter()
        .map(|s| s.as_str())
        .collect();
    assert_eq!(listed, rust);
}

#[test]
fn spec_matches_router_paths_and_methods_and_all_schemas_compile() {
    let source = include_str!("../src/routes.rs");
    let mut registered = BTreeSet::new();
    for route in source.split(".route(").skip(1) {
        let path = route.split('"').nth(1).unwrap().replace("{*", "{");
        let mut has_method = false;
        for method in [
            "get", "post", "delete", "put", "patch", "head", "options", "trace", "connect",
        ] {
            if route.contains(&format!("{method}(")) {
                has_method = true;
                registered.insert((path.clone(), method.to_string()));
                if method == "get" {
                    registered.insert((path.clone(), "head".into()));
                }
            }
        }
        assert!(
            has_method,
            "unrecognized route wiring for {path}; update contract inventory check"
        );
    }
    let documented: BTreeSet<_> = contract()["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(p, v)| {
            v.as_object()
                .unwrap()
                .keys()
                .map(move |m| (p.clone(), m.clone()))
        })
        .collect();
    assert_eq!(
        registered, documented,
        "route or verb changed without normative contract update"
    );
    assert_eq!(contract()["openapi"], "3.1.0");
    assert_eq!(contract()["security"], json!([{}, {"projectToken": []}]));
    assert_eq!(
        contract()["components"]["securitySchemes"]["projectToken"]["scheme"],
        "bearer"
    );
    let mut operation_ids = BTreeSet::new();
    for methods in contract()["paths"].as_object().unwrap().values() {
        for operation in methods.as_object().unwrap().values() {
            assert!(operation_ids.insert(operation["operationId"].as_str().unwrap()));
        }
    }
    for schema in contract()["components"]["schemas"]
        .as_object()
        .unwrap()
        .values()
    {
        validator(schema);
    }
    // Prove the conformance boundary rejects missing fields, unknown keys and invented states.
    let v = validator(&json!({"$ref":"#/components/schemas/RunView"}));
    assert!(!v.is_valid(&json!({"handle":"r","status":"pending"})));
    assert!(!v.is_valid(&json!({"handle":"r","status":"queued","result":null,"error":null,"started_at":1.0,"finished_at":null})));
    let step = validator(&json!({"$ref":"#/components/schemas/StepReport"}));
    assert!(step.is_valid(&json!({"id":"p.py:a", "kind":"asset", "bytes_changed":true})));
    assert!(!step.is_valid(&json!({"id":"p.py:a", "kind":"asset", "bytes_changed":false})));
    assert!(!step.is_valid(&json!({"id":"p.py:a", "kind":"asset", "bytes_changed":"true"})));
    let uploads = validator(&json!({"$ref":"#/components/schemas/Uploads"}));
    let pending = barca_service::results::UploadsReport {
        pending: 1,
        error: Some("denied".into()),
        nodes: vec!["p.py:a".into()],
    };
    assert!(uploads.is_valid(&serde_json::to_value(&pending).unwrap()));
    assert!(!uploads.is_valid(&json!({"pending":1})));
    let cache = validator(&json!({"$ref":"#/components/schemas/Cache"}));
    assert!(cache.is_valid(&json!({"state":"unsynced","reason":"local_only","detail":"d"})));
    let event = validator(&json!({"$ref":"#/components/schemas/BytesChange"}));
    assert!(event.is_valid(&json!({"node_id":"p.py:a", "run_hash":"h", "content_hash":"digest", "created_at":"2026-10-15 00:00:00"})));
    assert!(!event.is_valid(
        &json!({"node_id":"p.py:a", "run_hash":"h", "created_at":"2026-10-15 00:00:00"})
    ));
    let health = validator(&json!({"$ref":"#/components/schemas/Health"}));
    let ok = json!({"status":"ok","version":"1","api_version":1,"env":"default","store_uri":null,"read_only":false,"scheduler":false,"load_errors":[],"scheduler_enabled":false,"metadata_error":null,"started_at":"2026-10-22T10:00:00.000Z","queue":{"paused":false,"queued":0,"running":0,"max_runs":4,"capacity":null}});
    assert!(health.is_valid(&ok));
    let mut stalled = ok.clone();
    stalled["status"] = json!("degraded");
    stalled["scheduler_liveness"] = json!({
        "heartbeat_at_ms": 3100, "last_due_slot": 123, "last_enqueue": null,
        "operation": "heartbeat", "operation_started_at_ms": 3090, "restart_count": 1,
        "last_exit_reason": "scheduler task panicked", "reason": "scheduler heartbeat is stale"
    });
    assert!(health.is_valid(&stalled));
    let mut shared = ok.clone();
    shared["queue"]["capacity"] = json!({"total": 4, "in_use": 3, "waiting": 1});
    assert!(health.is_valid(&shared));
    let queue = validator(&json!({"$ref":"#/components/schemas/Queue"}));
    let mut view = json!({"paused":false,"paused_at":null,"draining":false,"max_runs":4,"slots":"0 of 4 running","running":[],"queued":[],"capacity":null});
    assert!(queue.is_valid(&view));
    let capacity = barca_service::serve::capacity::SharedCapacity::new(4, "--capacity");
    assert!(capacity.try_acquire("r1", "p.py:a", 3));
    assert!(!capacity.try_acquire("r2", "p.py:b", 2));
    assert!(!capacity.try_acquire_as(
        "r3",
        "p.py:c",
        2,
        barca_service::serve::capacity::Origin::Scheduled
    ));
    view["capacity"] = serde_json::to_value(capacity.snapshot()).unwrap();
    assert!(queue.is_valid(&view), "{view}");
    assert_eq!(view["capacity"]["admission"], "requested_first");
    assert_eq!(view["capacity"]["waiting"][1]["origin"], "scheduled");
    let first_come = barca_service::serve::capacity::SharedCapacity::with_admission(
        4,
        "--capacity",
        barca_service::serve::capacity::Admission::FirstCome,
    );
    view["capacity"] = serde_json::to_value(first_come.snapshot()).unwrap();
    assert!(queue.is_valid(&view), "{view}");
    let mut no_queue = ok.clone();
    no_queue.as_object_mut().unwrap().remove("queue");
    assert!(!health.is_valid(&no_queue));
    let accepted = validator(&json!({"$ref":"#/components/schemas/RunAccepted"}));
    assert!(
        accepted
            .is_valid(&json!({"run_id":"r","status":"pending","position":2,"waiting_for":null}))
    );
    assert!(
        accepted.is_valid(
            &json!({"run_id":"r","status":"pending","position":2,"waiting_for":"restart"})
        )
    );
    assert!(
        accepted
            .is_valid(&json!({"run_id":"r","status":"running","position":null,"waiting_for":null}))
    );
    assert!(
        !accepted
            .is_valid(&json!({"run_id":"r","status":"queued","position":0,"waiting_for":null}))
    );
    assert!(
        !accepted
            .is_valid(&json!({"run_id":"r","status":"pending","position":2,"waiting_for":"drain"}))
    );
    assert!(!accepted.is_valid(&json!({"run_id":"r","status":"pending","position":2})));
    let mut unusable = ok.clone();
    let mut checkpoint = ok.clone();
    checkpoint["metadata_wal"] = json!({"wal_bytes": 80000000, "threshold_bytes": 67108864,
        "over_threshold": true, "measured_at": "2026-11-21T12:00:00.000Z", "busy": true, "frames": 900, "checkpointed": 80,
        "blocker": "blocked by a reader outside this process"});
    assert!(health.is_valid(&checkpoint));
    checkpoint["metadata_wal"]["frames"] = json!("unknown");
    assert!(!health.is_valid(&checkpoint));
    unusable["metadata_error"] = json!("the metadata DB .barca/metadata.db cannot be used: x");
    assert!(health.is_valid(&unusable));
    unusable["metadata_error"] = json!(1);
    assert!(!health.is_valid(&unusable));
    let mut draining = ok.clone();
    draining["status"] = json!("draining");
    assert!(health.is_valid(&draining));
    let mut stopping = ok.clone();
    stopping["status"] = json!("stopping");
    assert!(!health.is_valid(&stopping));
    let mut missing = ok.clone();
    missing.as_object_mut().unwrap().remove("api_version");
    assert!(!health.is_valid(&missing));
    let mut invented = ok.clone();
    invented["invented"] = json!(true);
    assert!(!health.is_valid(&invented));
    // Every error is the CLI envelope: a kind with its exit code.
    let error = validator(&json!({"$ref":"#/components/schemas/Error"}));
    assert!(error.is_valid(&json!({"error":"no","code":2,"kind":"usage","remediation":null})));
    assert!(!error.is_valid(&json!({"error":"no"})));
    assert!(!error.is_valid(&json!({"error":"no","code":2,"kind":"invented","remediation":null})));
    // An outcome is tagged by status; cancelled and error carry the envelope only.
    let outcome = validator(&json!({"$ref":"#/components/schemas/Outcome"}));
    let envelope =
        json!({"error":"run cancelled","code":130,"kind":"cancelled","remediation":null});
    assert!(outcome.is_valid(&json!({"status":"cancelled","envelope":envelope})));
    assert!(!outcome.is_valid(&json!({"status":"cancelled"})));
    assert!(!outcome.is_valid(&json!({"status":"invented","envelope":envelope})));
    let request = validator(&json!({"$ref":"#/components/schemas/RunRequest"}));
    assert!(request.is_valid(&json!({"command":"get","targets":["a"]})));
    assert!(
        request.is_valid(&json!({"command":"get","targets":["a"],"values":true,"partition":"k=a"}))
    );
    assert!(request.is_valid(
        &json!({"command":"get","targets":["a"],"partition":"k=a","with_upstream":true})
    ));
    assert!(!request.is_valid(
        &json!({"command":"get","targets":["a"],"partition":"k=a","with_upstream":"yes"})
    ));
    assert!(request.is_valid(&json!({"command":"run","targets":["task"],"include_manual":true})));
    assert!(!request.is_valid(&json!({"command":"run","include_manual":"yes"})));
    assert!(!request.is_valid(&json!({"command":"sql"})));
    assert!(!request.is_valid(&json!({"command":"get","invented":1})));
    let load_error = validator(&json!({"$ref":"#/components/schemas/LoadError"}));
    assert!(!load_error.is_valid(&json!({"file":"p.py","error":"broken"})));
    assert!(!load_error.is_valid(&json!({"file":"p.py","error":"broken","affected_nodes":[1]})));
    for event in [
        barca_service::RunEvent::RunStarted { run_id: "r".into() },
        barca_service::RunEvent::log(
            "p.py:a".into(),
            "hello".into(),
            barca_service::LogStream::Stderr,
        ),
        barca_service::RunEvent::StepFinished {
            node_id: "p.py:a".into(),
            ok: false,
            cached: false,
            elapsed_seconds: Some(1.0),
            error: Some("failed".into()),
            import_seconds: Some(1.25),
        },
        barca_service::RunEvent::RunFinished {
            run_id: "r".into(),
            ok: false,
            outcome: None,
        },
        barca_service::RunEvent::Line {
            line: "[barca] step:p.py:a cached".into(),
            when: barca_service::lines::LineWhen::Agent,
        },
        barca_service::RunEvent::StepFinished {
            node_id: "p.py:a".into(),
            ok: true,
            cached: true,
            elapsed_seconds: None,
            error: None,
            import_seconds: None,
        },
        barca_service::RunEvent::RunFinished {
            run_id: "r".into(),
            ok: false,
            outcome: Some(
                serde_json::value::RawValue::from_string(
                    json!({"status":"failed","envelope":{"error":"x","code":3,"kind":"infra","remediation":null}}).to_string(),
                )
                .unwrap(),
            ),
        },
    ] {
        validate(
            &contract()["components"]["schemas"]["RunEvent"],
            &serde_json::to_value(event).unwrap(),
        );
    }
}

#[tokio::test]
async fn nested_groups_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), true);
    let source = config.files[0].clone();
    let mut pipeline = std::fs::read_to_string(&source).unwrap();
    pipeline.push_str(
        r#"
from barca import group
preparation = group("Preparation", members=[first], output=first)
modeling = group("Modeling", members=[preparation, second, publish], output=second)
"#,
    );
    std::fs::write(&source, pipeline).unwrap();
    let router = app(config);
    let groups = checked(&router, "GET", "/groups", "/groups", 200).await;
    let groups = groups.as_array().unwrap();
    assert_eq!(groups.len(), 2);
    let preparation = groups.iter().find(|g| g["name"] == "Preparation").unwrap();
    let modeling = groups.iter().find(|g| g["name"] == "Modeling").unwrap();
    assert_eq!(modeling["members"][0], preparation["id"]);
    assert_eq!(preparation["output"], format!("{source}:first"));
    assert_eq!(modeling["output"], format!("{source}:second"));
}

#[tokio::test]
async fn inspection_methods_errors_read_only_and_ui_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), true));
    for (url, path) in [
        ("/health", "/health"),
        ("/plan", "/plan"),
        ("/assets", "/assets"),
        ("/groups", "/groups"),
        ("/assets/first", "/assets/{name}"),
        ("/assets/first/schema", "/assets/{name}/schema"),
        ("/assets/first/partitions", "/assets/{name}/partitions"),
        ("/state", "/state"),
        ("/state?targets=first", "/state"),
        ("/state?targets=second,first", "/state"),
        ("/state/rollup", "/state/rollup"),
        ("/state/rollup?targets=second", "/state/rollup"),
        ("/schedule", "/schedule"),
        ("/runs?limit=0", "/runs"),
        ("/logs/missing", "/logs/{run_id}"),
        ("/project", "/project"),
        ("/project/version", "/project/version"),
        ("/list", "/list"),
        ("/nodes", "/nodes"),
        ("/nodes?targets=first&sample=1", "/nodes"),
        ("/nodes?state=never_run,stale&problems=1", "/nodes"),
        ("/history?limit=5", "/history"),
        ("/history?all=1", "/history"),
        ("/stats/first", "/stats/{name}"),
        ("/sql/views", "/sql/views"),
        ("/sql/views?files=pipeline.py", "/sql/views"),
        ("/materializations", "/materializations"),
        ("/materializations?limit=5&offset=1", "/materializations"),
    ] {
        checked(&router, "GET", url, path, 200).await;
        not_modified(&router, url, path).await;
        checked(&router, "HEAD", url, path, 200).await;
        checked(&router, "PUT", url, path, 405).await;
    }
    checked(&router, "GET", "/state?targets=missing", "/state", 404).await;
    checked(
        &router,
        "GET",
        "/state/rollup?targets=missing",
        "/state/rollup",
        404,
    )
    .await;
    assert!(
        !dir.path().join("metadata.db").exists(),
        "inspection created source history"
    );
    for (url, path) in [
        ("/assets/missing", "/assets/{name}"),
        ("/assets/missing/schema", "/assets/{name}/schema"),
        ("/status/missing", "/status/{run_id}"),
        ("/runs/missing", "/runs/{run_id}"),
        ("/runs/missing/events", "/runs/{run_id}/events"),
        ("/runs/missing/output", "/runs/{run_id}/output"),
        ("/events/missing", "/events/{run_id}"),
        ("/stats/missing", "/stats/{name}"),
        ("/nodes?targets=missing", "/nodes"),
    ] {
        checked(&router, "GET", url, path, 404).await;
    }
    checked(&router, "GET", "/runs?limit=invalid", "/runs", 400).await;
    checked(
        &router,
        "GET",
        "/materializations?limit=invalid",
        "/materializations",
        400,
    )
    .await;
    // Nothing has run: no views, and every node names the command that produces it.
    let catalog = checked(&router, "GET", "/sql/views", "/sql/views", 200).await;
    assert_eq!(catalog["views"], json!([]));
    assert!(
        catalog["missing"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["name"] == "second" && m["command"] == "barca get second"),
        "{catalog}"
    );
    let steps = checked(
        &router,
        "GET",
        "/materializations",
        "/materializations",
        200,
    )
    .await;
    assert_eq!(steps["total"], 0);
    assert_eq!(steps["limit"], 1000);
    checked(&router, "GET", "/nodes?state=failed", "/nodes", 400).await;
    let (status, _) = request_json(
        &router,
        "POST",
        "/publish",
        json!({"deployment":"1:test","node_id":"first","value":1,"imports":{}}),
    )
    .await;
    assert_eq!(status, 403);
    for (method, url, path) in [
        ("POST", "/run", "/run"),
        ("POST", "/run/publish", "/run/{target}"),
        ("POST", "/get/first", "/get/{target}"),
        ("DELETE", "/run/missing", "/run/{target}"),
        ("DELETE", "/runs/missing", "/runs/{run_id}"),
        ("POST", "/runs/missing/replay", "/runs/{run_id}/replay"),
        ("POST", "/schedule/missing/pause", "/schedule/{id}/pause"),
        ("POST", "/schedule/missing/resume", "/schedule/{id}/resume"),
        ("POST", "/state/reset", "/state/reset"),
    ] {
        checked(&router, method, url, path, 403).await;
    }
    assert!(
        !dir.path().join("metadata.db").exists(),
        "a read-only reset touched history"
    );
    let refused = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command":"get","targets":["first"]}),
    )
    .await;
    assert_eq!(refused.0, 403);
    validate(
        &contract()["paths"]["/runs"]["post"]["responses"]["403"]["content"]["application/json"]["schema"],
        &refused.1,
    );
    for path in ["/", "/ui"] {
        checked(&router, "GET", path, path, 303).await;
        checked(&router, "HEAD", path, path, 303).await;
    }
    let index_status = request(&router, "GET", "/ui/").await.status().as_u16();
    assert!(matches!(index_status, 200 | 404));
    let index = checked(&router, "GET", "/ui/", "/ui/", index_status).await;
    checked(&router, "HEAD", "/ui/", "/ui/", index_status).await;
    if index_status == 200 {
        for asset in index
            .as_str()
            .unwrap()
            .split('"')
            .filter_map(|value| value.strip_prefix("./"))
        {
            let url = format!("/ui/{asset}");
            checked(&router, "GET", &url, "/ui/{path}", 200).await;
            checked(&router, "HEAD", &url, "/ui/{path}", 200).await;
            let response = request(&router, "GET", &url).await;
            assert_eq!(
                response.headers()["cache-control"],
                if asset.starts_with("assets/") {
                    "public, max-age=31536000, immutable"
                } else {
                    "no-cache"
                }
            );
        }
    }
    checked(&router, "GET", "/ui/no-such-asset.css", "/ui/{path}", 404).await;
    let fallback = request(&router, "GET", "/not-a-route").await;
    assert_eq!(fallback.status(), StatusCode::NOT_FOUND);
    assert_eq!(fallback.headers()["content-type"], "application/json");
    let body: Value =
        serde_json::from_slice(&to_bytes(fallback.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    validate(
        &contract()["x-fallback-responses"]["404"]["content"]["application/json"]["schema"],
        &body,
    );
}
async fn wait(router: &Router, handle: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = checked(
                router,
                "GET",
                &format!("/status/{handle}"),
                "/status/{run_id}",
                200,
            )
            .await;
            if ["success", "skipped", "failed", "cancelled", "interrupted"]
                .contains(&state["run"]["status"].as_str().unwrap())
            {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("run failed to terminate")
}
#[tokio::test]
async fn actual_runs_events_failure_cancel_and_restart_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), false);
    let router = app(cfg.clone());
    checked(&router, "POST", "/run/first", "/run/{target}", 400).await;
    checked(&router, "POST", "/get/publish", "/get/{target}", 400).await;
    checked(&router, "POST", "/get/missing", "/get/{target}", 404).await;
    let handle = checked(&router, "POST", "/get/second", "/get/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let events = request(&router, "GET", &format!("/events/{handle}")).await;
    assert_eq!(events.status(), StatusCode::OK);
    assert_eq!(events.headers()["content-type"], "text/event-stream");
    assert_eq!(events.headers()["x-accel-buffering"], "no");
    let mut stream = events.into_body().into_data_stream();
    let frame = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&frame).unwrap();
    let data = text
        .lines()
        .find_map(|s| s.strip_prefix("data: "))
        .expect("SSE data frame");
    validate(
        &contract()["components"]["schemas"]["RunEvent"],
        &serde_json::from_str(data).unwrap(),
    );
    drop(stream);
    let complete = wait(&router, &handle).await;
    assert_eq!(complete["run"]["status"], "success");
    checked(&router, "GET", "/state", "/state", 200).await;
    checked(
        &router,
        "GET",
        "/assets/second/schema",
        "/assets/{name}/schema",
        200,
    )
    .await;
    checked(&router, "GET", "/assets/second", "/assets/{name}", 200).await;
    let durable = complete["run"]["run_id"].as_str().unwrap();
    checked(
        &router,
        "GET",
        &format!("/runs/{handle}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    checked(
        &router,
        "DELETE",
        &format!("/run/{handle}"),
        "/run/{target}",
        409,
    )
    .await;
    let task = checked(&router, "POST", "/run/publish", "/run/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(wait(&router, &task).await["run"]["status"], "success");
    let logs = checked(
        &router,
        "GET",
        &format!("/logs/{task}"),
        "/logs/{run_id}",
        200,
    )
    .await;
    assert!(!logs["logs"].as_array().unwrap().is_empty());
    // The route `barca logs` reads: the run's status and lines, filtered by step and stream.
    let run_logs = checked(
        &router,
        "GET",
        &format!("/runs/{task}/logs"),
        "/runs/{run_id}/logs",
        200,
    )
    .await;
    assert_eq!(run_logs["status"], "success");
    assert_eq!(run_logs["logs"], logs["logs"]);
    let stdout = checked(
        &router,
        "GET",
        &format!("/runs/{task}/logs?step=publish&stream=stdout"),
        "/runs/{run_id}/logs",
        200,
    )
    .await;
    assert!(
        stdout["logs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|l| l["stream"] == "stdout" && l["ts"].is_string())
    );
    for (query, status) in [("?stream=both", 400), ("?step=invented", 400)] {
        checked(
            &router,
            "GET",
            &format!("/runs/{task}/logs{query}"),
            "/runs/{run_id}/logs",
            status,
        )
        .await;
    }
    checked(
        &router,
        "GET",
        "/runs/unknown/logs",
        "/runs/{run_id}/logs",
        404,
    )
    .await;
    let broken = checked(&router, "POST", "/get/broken", "/get/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(wait(&router, &broken).await["run"]["status"], "failed");
    // The run list names the failed step, and the node's row says how late it is.
    let runs = checked(&router, "GET", "/runs", "/runs", 200).await;
    let rows = runs["runs"].as_array().unwrap();
    let failure = &rows
        .iter()
        .find(|r| r["run_id"] == broken.as_str())
        .unwrap()["failure"];
    assert!(failure["node"].as_str().unwrap().ends_with(":broken"));
    assert_eq!(failure["error"], "ValueError: expected contract failure");
    // The activity is counted over the window, whatever `limit` lists (#991).
    let one = checked(&router, "GET", "/runs?limit=1", "/runs", 200).await;
    assert_eq!(one["runs"].as_array().unwrap().len(), 1);
    assert_eq!(one["activity"]["total"]["runs"], runs["total"]);
    assert_eq!(one["activity"]["hours"].as_array().unwrap().len(), 24);
    assert_eq!(one["activity"]["hours"][23]["runs"], runs["total"]);
    assert!(one["activity"]["total"]["not_successful"].as_u64().unwrap() >= 1);
    // These runs were asked for over HTTP: none is the schedule's.
    let scheduled = checked(&router, "GET", "/runs?triggered_by=schedule", "/runs", 200).await;
    assert_eq!(scheduled["total"], 0);
    assert_eq!(scheduled["activity"]["total"]["runs"], 0);
    assert_eq!(scheduled["activity"]["triggered_by"], json!(["schedule"]));
    let others = checked(
        &router,
        "GET",
        "/runs?triggered_by=manual,api,client",
        "/runs",
        200,
    )
    .await;
    assert_eq!(others["total"], runs["total"]);
    assert_eq!(
        others["activity"]["total"]["by_trigger"]["api"],
        runs["total"]
    );
    checked(&router, "GET", "/runs?triggered_by=cron", "/runs", 400).await;
    // #969: the filters are the server's. Leaving the schedule's runs out keeps these, and
    // says what it left out; a status, a search and a window each count the runs they keep.
    let kept = checked(
        &router,
        "GET",
        "/runs?not_triggered_by=schedule",
        "/runs",
        200,
    )
    .await;
    assert_eq!(kept["total"], runs["total"]);
    assert_eq!(kept["activity"]["not_triggered_by"], json!(["schedule"]));
    assert_eq!(kept["activity"]["excluded"]["runs"], 0);
    assert!(runs["activity"]["excluded"].is_null());
    let failed = checked(
        &router,
        "GET",
        "/runs?status=not_successful&search=BROKEN",
        "/runs",
        200,
    )
    .await;
    assert_eq!(failed["total"], 1);
    assert_eq!(failed["runs"][0]["run_id"], broken.as_str());
    assert_eq!(failed["activity"]["total"]["runs"], 1);
    assert_eq!(failed["activity"]["search"], "BROKEN");
    assert_eq!(
        failed["activity"]["hours"][23]["failure"],
        json!({"text": "broken: ValueError: expected contract failure", "runs": 1})
    );
    assert!(failed["activity"]["hours"][23]["median_seconds"].is_number());
    // The current hour lists every run; the hour before the window's first lists none.
    let hour = &runs["activity"]["hours"][23];
    let window = format!(
        "/runs?since={}&until={}",
        hour["at"].as_str().unwrap(),
        hour["until"].as_str().unwrap()
    );
    assert_eq!(
        checked(&router, "GET", &window, "/runs", 200).await["total"],
        runs["total"]
    );
    let before = format!(
        "/runs?until={}",
        runs["activity"]["since"].as_str().unwrap()
    );
    let none = checked(&router, "GET", &before, "/runs", 200).await;
    assert_eq!(none["total"], 0);
    assert_eq!(none["activity"]["total"]["runs"], runs["total"], "{none}");
    for bad in ["not_triggered_by=cron", "status=broken", "until=soon"] {
        checked(&router, "GET", &format!("/runs?{bad}"), "/runs", 400).await;
    }
    let history = checked(
        &router,
        "GET",
        "/history?not_triggered_by=schedule&search=broken&until=2999-01-01",
        "/history",
        200,
    )
    .await;
    assert_eq!(history["total"], 1);
    let state = checked(&router, "GET", "/state?targets=broken", "/state", 200).await;
    let node = &state.as_array().unwrap()[0];
    assert!(node["last_success_at"].is_null());
    assert!(node["failing_since"].is_string());
    assert_eq!(node["consecutive_failures"], 1);
    // Its newest run as a whole: one row, failed, with no time recorded.
    assert_eq!(node["last_run"]["run_id"], broken.as_str());
    assert_eq!(node["last_run"]["keys"], 1);
    assert_eq!(node["last_run"]["failed"], 1);
    assert!(node["last_run"]["elapsed_seconds"].is_null());
    // Its root is itself, and the rollup is the rows of `GET /state` summed: the same health
    // word per node, in nodes and in assets, with the failure as the one root.
    assert_eq!(
        node["root"]["id"],
        format!("failure:{}", node["id"].as_str().unwrap())
    );
    let rows = checked(&router, "GET", "/state", "/state", 200).await;
    let rows = rows.as_array().unwrap();
    let rollup = checked(&router, "GET", "/state/rollup", "/state/rollup", 200).await;
    let entries = rollup["entries"].as_array().unwrap();
    let root = &entries[0];
    assert_eq!(
        (&root["id"], &root["kind"]),
        (&json!("root"), &json!("root"))
    );
    assert_eq!(root["nodes"], rows.len());
    let assets = rows.iter().filter(|r| r["kind"] == "asset").count();
    assert_eq!(root["assets"], assets);
    assert!(assets < rows.len(), "tasks are nodes, not assets");
    for word in [
        "failing",
        "blocked",
        "suspect",
        "behind",
        "undecided",
        "never_run",
        "ok",
    ] {
        let of = |asset_only: bool| {
            rows.iter()
                .filter(|r| r["health"] == word && (!asset_only || r["kind"] == "asset"))
                .count()
        };
        assert_eq!(root["health"][word], of(false), "{word} nodes");
        assert_eq!(root["asset_health"][word], of(true), "{word} assets");
    }
    for row in rows {
        let entry = entries.iter().find(|e| e["id"] == row["id"]).unwrap();
        assert_eq!(entry["kind"], "node");
        assert_eq!(entry["health"][row["health"].as_str().unwrap()], 1);
        let file = row["id"].as_str().unwrap().rsplit_once(':').unwrap().0;
        assert_eq!(entry["parent"], format!("file:{file}"));
    }
    assert_eq!(root["children"].as_array().unwrap().len(), 1);
    assert_eq!(rollup["data_coverage"], root["data_coverage"]);
    // Every row that is not fresh is under exactly one root (INV-HEALTH-04), and the cause
    // counts, the gap and the nodes with no estimate add up from the rows (INV-HEALTH-03).
    let roots = rollup["roots"].as_array().unwrap();
    let behind: Vec<_> = rows.iter().filter(|r| !r["cause"].is_null()).collect();
    for row in rows {
        let fresh = row["health"] == "ok" || row["health"] == "suspect";
        assert_eq!(row["cause"].is_null(), fresh, "{}", row["id"]);
        assert_eq!(row["root"].is_null(), fresh, "{}", row["id"]);
    }
    for row in &behind {
        let held = roots
            .iter()
            .filter(|r| r["id"] == row["root"]["id"])
            .count();
        assert_eq!(held, 1, "{}", row["id"]);
    }
    let sum = |key: &str| roots.iter().map(|r| r[key].as_u64().unwrap()).sum::<u64>();
    assert_eq!(sum("nodes"), behind.len() as u64);
    assert_eq!(sum("gap_seconds"), root["gap_seconds"].as_u64().unwrap());
    assert_eq!(sum("unbounded"), root["unbounded"].as_u64().unwrap());
    assert_eq!(
        root["gap_seconds"].as_i64().unwrap(),
        rows.iter()
            .map(|r| r["gap_seconds"].as_i64().unwrap())
            .sum::<i64>()
    );
    for cause in [
        "catching_up",
        "queued",
        "no_refresh_path",
        "overdue",
        "failing",
        "undecided",
    ] {
        let of = rows.iter().filter(|r| r["cause"] == cause).count();
        assert_eq!(root["causes"][cause], of, "{cause}");
    }
    let failure = roots.iter().find(|r| r["kind"] == "failure").unwrap();
    assert_eq!(failure["id"], node["root"]["id"]);
    assert_eq!(failure["detail"], "ValueError: expected contract failure");
    assert_eq!(failure["nodes"], 1);
    assert_eq!(failure["action"]["kind"], "fix_failure");
    assert!(
        failure["action"]["command"]
            .as_str()
            .unwrap()
            .ends_with(" --server")
    );
    let slow = checked(&router, "POST", "/run/slow", "/run/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    // While it runs: `running` on /state and the node detail, and /runs?status=running.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = checked(&router, "GET", "/state", "/state", 200).await;
            let node = state
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["name"] == "slow")
                .unwrap()
                .clone();
            if node["running"]["step"] == "running" {
                assert_eq!(node["running"]["run_id"], slow.as_str());
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the slow run shows as running");
    let detail = checked(&router, "GET", "/assets/slow", "/assets/{name}", 200).await;
    assert_eq!(detail["running"]["run_id"], slow.as_str());
    let in_flight = checked(&router, "GET", "/runs?status=running", "/runs", 200).await;
    assert_eq!(in_flight["runs"][0]["run_id"], slow.as_str());
    assert!(in_flight["runs"][0]["active_steps"].is_array());
    assert_eq!(in_flight["activity"]["statuses"], json!(["running"]));
    assert_eq!(in_flight["activity"]["total"]["in_progress"], 1);
    let line = in_flight["runs"][0]["now"]["line"].as_str().unwrap();
    assert_eq!(line, "executing 1: slow");
    // `barca history --status running` reads the same `now` from /history (#991).
    let history = checked(&router, "GET", "/history?status=running", "/history", 200).await;
    let listed = history["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["run_id"] == slow.as_str())
        .expect("the run in flight is in the history");
    assert_eq!(listed["now"], in_flight["runs"][0]["now"]);
    // Not asked for the runs in progress: no `now`.
    let all = checked(&router, "GET", "/history", "/history", 200).await;
    assert!(
        all["runs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r.get("now").is_none())
    );
    checked(&router, "GET", "/runs?status=finished", "/runs", 400).await;
    checked(
        &router,
        "DELETE",
        &format!("/run/{slow}"),
        "/run/{target}",
        200,
    )
    .await;
    assert_eq!(wait(&router, &slow).await["run"]["status"], "cancelled");
    // The run contract: POST /runs, its stream, its outcome, its output.
    for (body, status) in [
        (json!({"command":"get","targets":["missing"]}), 404),
        (json!({"command":"get","targets":["publish"]}), 400),
        (json!({"command":"run","targets":[]}), 400),
        (json!({"command":"get","invented":true}), 400),
    ] {
        let (got, error) = request_json(&router, "POST", "/runs", body.clone()).await;
        assert_eq!(got, status, "{body}: {error}");
        validate(
            &contract()["paths"]["/runs"]["post"]["responses"][status.to_string()]["content"]["application/json"]
                ["schema"],
            &error,
        );
    }
    let (got, dry) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command":"get","targets":["second"],"dry_run":true}),
    )
    .await;
    assert_eq!(got, 200);
    validate(&contract()["components"]["schemas"]["Explain"], &dry);
    let (got, accepted) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command":"get","targets":["second"]}),
    )
    .await;
    assert_eq!(got, 202);
    validate(
        &contract()["components"]["schemas"]["RunAccepted"],
        &accepted,
    );
    let run_id = accepted["run_id"].as_str().unwrap().to_owned();
    let events = request(&router, "GET", &format!("/runs/{run_id}/events")).await;
    assert_eq!(events.status(), StatusCode::OK);
    assert_eq!(events.headers()["x-accel-buffering"], "no");
    let text = String::from_utf8(
        to_bytes(events.into_body(), 8 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let mut finished = Value::Null;
    for frame in text.split("\n\n").filter(|f| f.contains("data: ")) {
        assert!(
            frame.lines().any(|l| l.starts_with("id: ")),
            "every event has an id: {frame}"
        );
        let data: Value = serde_json::from_str(
            frame
                .lines()
                .find_map(|l| l.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        validate(&contract()["components"]["schemas"]["RunEvent"], &data);
        if data["type"] == "run_finished" {
            finished = data;
        }
    }
    assert_eq!(finished["outcome"]["status"], "success", "{text}");
    let view = checked(
        &router,
        "GET",
        &format!("/runs/{run_id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(view["run"]["outcome"], finished["outcome"]);
    checked(
        &router,
        "GET",
        &format!("/runs/{run_id}/output"),
        "/runs/{run_id}/output",
        200,
    )
    .await;
    checked(
        &router,
        "HEAD",
        &format!("/runs/{run_id}/output"),
        "/runs/{run_id}/output",
        200,
    )
    .await;
    checked(
        &router,
        "DELETE",
        &format!("/runs/{run_id}"),
        "/runs/{run_id}",
        409,
    )
    .await;
    checked(
        &router,
        "GET",
        &format!("/runs/{broken}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    checked(
        &router,
        "GET",
        &format!("/runs/{broken}/output"),
        "/runs/{run_id}/output",
        404,
    )
    .await;
    checked(
        &router,
        "GET",
        &format!("/runs/{slow}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    // `second` and its input ran: each is a view at the result the ledger records, and a step
    // row; `broken` failed, so it has a step row and no view.
    let catalog = checked(&router, "GET", "/sql/views", "/sql/views", 200).await;
    let view = |name: &str| {
        catalog["views"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == name)
            .cloned()
    };
    let second = view("second").expect("a view of second");
    assert_eq!(second["format"], "json");
    assert_eq!(second["stale"], false);
    let path = second["files"][0]["path"].as_str().unwrap();
    assert!(Path::new(path).is_file(), "{path}");
    assert!(view("broken").is_none());
    let steps = checked(
        &router,
        "GET",
        "/materializations?limit=100",
        "/materializations",
        200,
    )
    .await;
    let rows = steps["materializations"].as_array().unwrap();
    assert_eq!(steps["total"].as_u64().unwrap() as usize, rows.len());
    assert!(
        rows.iter()
            .any(|r| r["artifact"] == path && r["status"] == "success")
    );
    assert!(rows.iter().any(|r| r["status"] == "failed"));
    let page = checked(
        &router,
        "GET",
        "/materializations?limit=1&offset=1",
        "/materializations",
        200,
    )
    .await;
    assert_eq!(page["materializations"].as_array().unwrap().len(), 1);
    assert_eq!(page["materializations"][0], rows[1]);
    // The query route: one SELECT over barca's tables, answered as `barca sql --json` prints
    // it (`503` where the Python these tests run has no DuckDB); anything else is a `400`.
    let operation = &contract()["paths"]["/sql/query"]["post"];
    let answer = |status: u16| {
        operation["responses"][status.to_string()]["content"]["application/json"]["schema"].clone()
    };
    let query = json!({
        "query": "select status, count(*) as n from barca.runs group by all order by status",
        "limit": 10,
    });
    validate(
        &operation["requestBody"]["content"]["application/json"]["schema"],
        &query,
    );
    let (status, body) = request_json(&router, "POST", "/sql/query", query).await;
    assert!(matches!(status, 200 | 503), "{status}: {body}");
    validate(&answer(status), &body);
    if status == 200 {
        assert_eq!(body["columns"], json!(["status", "n"]));
        assert!(body["total"].as_u64().unwrap() >= 1, "{body}");
        assert_eq!(body["truncated"], false);
        let view = json!({"query": "select * from second"});
        let (status, body) = request_json(&router, "POST", "/sql/query", view).await;
        assert_eq!(status, 400, "{body}");
        validate(&answer(400), &body);
        assert_eq!(body["kind"], "usage");
    }
    let (status, body) = request_json(&router, "POST", "/sql/query", json!({"query": 1})).await;
    assert_eq!(status, 400, "{body}");
    validate(&answer(400), &body);
    checked(&router, "GET", "/sql/query", "/sql/query", 405).await;
    for url in ["/history", "/list", "/nodes", "/stats/second"] {
        let path = if url.starts_with("/stats") {
            "/stats/{name}"
        } else {
            url
        };
        checked(&router, "GET", url, path, 200).await;
    }
    let restarted = app(cfg);
    let detail = checked(
        &restarted,
        "GET",
        &format!("/runs/{durable}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(detail["run"]["status"], "success");
    assert_eq!(
        detail["run"]["outcome"]["status"], "success",
        "the outcome survives a restart"
    );
    assert!(!detail["steps"].as_array().unwrap().is_empty());
    checked(
        &restarted,
        "GET",
        &format!("/runs/{run_id}/output"),
        "/runs/{run_id}/output",
        200,
    )
    .await;
    checked(
        &restarted,
        "GET",
        &format!("/runs/{run_id}/events"),
        "/runs/{run_id}/events",
        404,
    )
    .await;
    checked(
        &restarted,
        "GET",
        &format!("/status/{handle}"),
        "/status/{run_id}",
        200,
    )
    .await;
    checked(&restarted, "GET", "/runs?limit=10000", "/runs", 200).await;
}

#[tokio::test]
async fn ambiguous_targets_and_snapshot_failure_keep_error_envelopes() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), false);
    let other = dir.path().join("other.py");
    std::fs::write(
        &other,
        "from barca import asset\n@asset()\ndef first() -> dict:\n    return {}\n",
    )
    .unwrap();
    cfg.files.push(other.display().to_string());
    let router = app(cfg.clone());
    checked(&router, "GET", "/assets/first", "/assets/{name}", 409).await;
    checked(&router, "POST", "/get/first", "/get/{target}", 409).await;
    let not_a_database = dir.path().join("database-is-a-directory");
    std::fs::create_dir(&not_a_database).unwrap();
    cfg.resolved.db_path = not_a_database.display().to_string();
    let broken_store = app(cfg);
    let error = checked(&broken_store, "GET", "/runs", "/runs", 500).await;
    assert_eq!(error["reason"], "metadata_unusable", "{error}");
    let health = checked(&broken_store, "GET", "/health", "/health", 200).await;
    assert!(health["metadata_error"].is_string(), "{health}");
}

#[tokio::test]
async fn partial_and_empty_graph_health_and_run_admission_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), false);
    let source = dir.path().join("pipeline.py");
    let broken = dir.path().join("broken.py");
    std::fs::write(&source, "from barca import asset, asset_ref\n@asset(inputs={'value': asset_ref('broken.py:bad')})\ndef blocked(value): return value\n@asset()\ndef safe(): return 7\n").unwrap();
    std::fs::write(
        &broken,
        "from barca import asset\n@asset()\ndef bad(: pass\n",
    )
    .unwrap();
    cfg.files.push(broken.display().to_string());
    let router = app(cfg.clone());
    let assets = checked(&router, "GET", "/assets", "/assets", 200).await;
    assert_eq!(assets.as_array().unwrap().len(), 1);
    assert!(assets[0]["id"].as_str().unwrap().ends_with(":safe"));
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    let errors = health["load_errors"].as_array().unwrap();
    assert!(errors.iter().any(
        |error| error["file"].as_str().unwrap().ends_with("broken.py")
            && error["affected_nodes"].as_array().unwrap().is_empty()
    ));
    assert!(errors.iter().any(|error| {
        error["affected_nodes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str().unwrap().ends_with(":blocked"))
    }));
    let handle = checked(&router, "POST", "/run", "/run", 200).await;
    assert_eq!(
        wait(&router, handle["run_id"].as_str().unwrap()).await["run"]["status"],
        "success"
    );
    std::fs::write(&source, "def broken(: pass\n").unwrap();
    let empty = app(cfg.clone());
    assert_eq!(
        checked(&empty, "GET", "/assets", "/assets", 200).await,
        json!([])
    );
    assert_eq!(
        checked(&empty, "GET", "/state", "/state", 200).await,
        json!([])
    );
    let health = checked(&empty, "GET", "/health", "/health", 200).await;
    assert_eq!(health["load_errors"].as_array().unwrap().len(), 2);
    let refusal = checked(&empty, "POST", "/run", "/run", 400).await;
    assert!(
        refusal["error"]
            .as_str()
            .unwrap()
            .contains("no loaded assets or sensors")
    );
    std::fs::write(
        &source,
        "from barca import task\n@task()\ndef healthy(): pass\n",
    )
    .unwrap();
    cfg.files = vec![source.display().to_string()];
    let tasks_only = app(cfg);
    let assets = checked(&tasks_only, "GET", "/assets", "/assets", 200).await;
    assert_eq!(assets.as_array().unwrap().len(), 1);
    assert_eq!(assets[0]["kind"], "task");
    let health = checked(&tasks_only, "GET", "/health", "/health", 200).await;
    assert_eq!(health["load_errors"], json!([]));
    checked(&tasks_only, "POST", "/run", "/run", 400).await;
}

/// A server whose environment does not write sinks as declared (#1389) says so on `/health`
/// and on each run, as the contract describes them; once its barca.toml says another mode
/// than the one it started with, it starts no run.
#[tokio::test]
async fn a_server_with_sinks_off_reports_the_mode_and_starts_no_run_once_it_changed() {
    let dir = tempfile::tempdir().unwrap();
    let toml = dir.path().join("barca.toml");
    std::fs::write(&toml, "[env.default]\nsinks = \"off\"\n").unwrap();
    let cfg = config(dir.path(), false);
    assert_eq!(
        cfg.resolved.sinks,
        barca_service::sinks_mode::SinksMode::Off
    );
    let router = app(cfg);
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["sinks_mode"], json!({"mode": "off"}));
    let handle = checked(&router, "POST", "/get/first", "/get/{target}", 200).await;
    let state = wait(&router, handle["run_id"].as_str().unwrap()).await;
    assert_eq!(state["run"]["status"], "success", "{state}");
    assert_eq!(
        state["run"]["outcome"]["sinks_mode"],
        json!({"mode": "off"}),
        "{state}"
    );
    // `barca history --server` reads it from the history.
    let runs = checked(&router, "GET", "/history", "/history", 200).await;
    assert!(
        runs.to_string().contains(r#""sinks_mode":{"mode":"off"}"#),
        "{runs}"
    );

    std::fs::write(&toml, "").unwrap();
    let handle = checked(&router, "POST", "/get/second", "/get/{target}", 200).await;
    let state = wait(&router, handle["run_id"].as_str().unwrap()).await;
    assert_eq!(state["run"]["status"], "failed", "{state}");
    let text = state.to_string();
    assert!(
        text.contains("started with sinks off") && text.contains("now say as declared"),
        "{text}"
    );
    // The mode it reports is still the one it runs with.
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["sinks_mode"], json!({"mode": "off"}));
}

#[tokio::test]
async fn run_loader_infrastructure_failure_matches_contract() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), false);
    std::fs::write(dir.path().join("pipeline.py"), "from barca import asset, partitions\n@asset(partitions={'x': partitions(list(range(2)))})\ndef value(x): return x\n").unwrap();
    cfg.python = dir.path().join("unavailable-python");
    let body = checked(&app(cfg), "POST", "/run", "/run", 500).await;
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains("cannot evaluate partitions(list(range(2))) of ")
            && error.contains("pipeline.py:value: cannot run"),
        "{error}"
    );
}

#[tokio::test]
async fn declared_asset_name_matches_schema_state_and_get_target() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), false);
    std::fs::write(
        dir.path().join("pipeline.py"),
        "from barca import asset\n@asset(name='published')\ndef implementation(): return 7\n@asset()\ndef ordinary(): return 8\n",
    )
    .unwrap();
    let router = app(cfg);
    let asset = checked(&router, "GET", "/assets/published", "/assets/{name}", 200).await;
    let id = asset["asset"]["id"].as_str().unwrap();
    assert_eq!(id, "published");
    let schema = checked(
        &router,
        "GET",
        "/assets/published/schema",
        "/assets/{name}/schema",
        200,
    )
    .await;
    assert_eq!(schema[0]["id"], id);
    assert_eq!(schema[0]["name"], "published");
    let state = checked(&router, "GET", "/state", "/state", 200).await;
    let named = state
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["id"] == id)
        .unwrap();
    assert_eq!(named["name"], "published");
    let ordinary = state
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["name"] == "ordinary")
        .unwrap();
    assert!(
        ordinary["id"]
            .as_str()
            .unwrap()
            .ends_with("pipeline.py:ordinary")
    );
    let handle = checked(&router, "POST", "/get/published", "/get/{target}", 200).await;
    assert_eq!(
        wait(&router, handle["run_id"].as_str().unwrap()).await["run"]["status"],
        "success"
    );
}

#[tokio::test]
async fn a_draining_server_queues_runs_for_the_next_start_and_says_so_on_health() {
    let dir = tempfile::tempdir().unwrap();
    let router = draining_app(config(dir.path(), false));
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["status"], "draining");
    // The older trigger routes are accepted: the runs wait in the queue.
    for (url, path) in [
        ("/run", "/run"),
        ("/run/publish", "/run/{target}"),
        ("/get/first", "/get/{target}"),
    ] {
        let body = checked(&router, "POST", url, path, 200).await;
        assert!(body["run_id"].is_string(), "{body}");
    }
    // So is `POST /runs`: 202, pending, with its place in the queue.
    let (status, body) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["first"]}),
    )
    .await;
    assert_eq!(status, 202, "{body}");
    validate(
        &contract()["paths"]["/runs"]["post"]["responses"]["202"]["content"]["application/json"]["schema"],
        &body,
    );
    assert_eq!(body["status"], "pending");
    assert_eq!(body["position"], 4);
    // It says it waits for the next server, not for the runs ahead of it (#1011).
    assert_eq!(body["waiting_for"], "restart");
    let queue = checked(&router, "GET", "/queue", "/queue", 200).await;
    assert_eq!(queue["draining"], true);
    for entry in queue["queued"].as_array().unwrap() {
        assert_eq!(entry["waiting_for"], "restart", "{entry}");
    }
    let id = body["run_id"].as_str().unwrap();
    let waiting = checked(
        &router,
        "GET",
        &format!("/runs/{id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(
        (&waiting["run"]["status"], &waiting["run"]["waiting_for"]),
        (&json!("pending"), &json!("restart"))
    );
    assert_eq!(queue["running"], json!([]));
    let ids: Vec<_> = queue["queued"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["position"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, [1, 2, 3, 4]);
    assert_eq!(queue["queued"][3]["run_id"], body["run_id"]);
    // Recorded: the next server resumes them.
    let recorded = barca_service::serve::run_queue::list(
        &dir.path().join("metadata.db").display().to_string(),
    )
    .await
    .unwrap();
    assert_eq!(recorded.len(), 4);
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["queue"]["queued"], 4);
    assert_eq!(health["queue"]["running"], 0);
    // A reset of the metadata database is still refused.
    let resp = request(&router, "POST", "/state/reset").await;
    assert_eq!(resp.headers()["retry-after"].to_str().unwrap(), "30");
    checked(&router, "POST", "/state/reset", "/state/reset", 503).await;
    // Reads stay available while the runs in flight finish.
    checked(&router, "GET", "/runs?limit=0", "/runs", 200).await;
    // A queued run can be cancelled: it leaves the queue and ends cancelled.
    let cancelled = checked(
        &router,
        "DELETE",
        &format!("/runs/{id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(cancelled["status"], "cancelled");
    let run = checked(
        &router,
        "GET",
        &format!("/runs/{id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(run["run"]["status"], "cancelled", "{run}");
    assert_eq!(
        run["run"]["waiting_for"],
        Value::Null,
        "an ended run waits for nothing"
    );
    let queue = checked(&router, "GET", "/queue", "/queue", 200).await;
    assert_eq!(queue["queued"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn queue_pause_and_resume_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    let queue = checked(&router, "GET", "/queue", "/queue", 200).await;
    assert_eq!(queue["paused"], false);
    assert_eq!(queue["paused_at"], Value::Null);
    checked(&router, "HEAD", "/queue", "/queue", 200).await;
    let paused = checked(&router, "POST", "/queue/pause", "/queue/pause", 200).await;
    assert_eq!(paused["paused"], true);
    assert!(paused["paused_at"].is_string());
    // Pausing again changes nothing.
    let again = checked(&router, "POST", "/queue/pause", "/queue/pause", 200).await;
    assert_eq!(again["paused_at"], paused["paused_at"]);
    // While paused a run is accepted and waits.
    let (status, body) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["first"]}),
    )
    .await;
    assert_eq!((status, body["status"].as_str()), (202, Some("pending")));
    assert_eq!(body["position"], 1);
    // Held by the pause, which the queue says, not by a restart.
    assert_eq!(body["waiting_for"], Value::Null);
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["queue"]["paused"], true);
    // A server started on the same database keeps the pause and the queued run.
    let db = dir.path().join("metadata.db").display().to_string();
    assert!(
        barca_service::serve::run_queue::paused_at(&db)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        barca_service::serve::run_queue::list(&db)
            .await
            .unwrap()
            .len(),
        1
    );
    let resumed = checked(&router, "POST", "/queue/resume", "/queue/resume", 200).await;
    assert_eq!(resumed["paused"], false);
    assert!(
        barca_service::serve::run_queue::paused_at(&db)
            .await
            .unwrap()
            .is_none()
    );
    let done = wait(&router, body["run_id"].as_str().unwrap()).await;
    assert_eq!(done["run"]["status"], "success", "{done}");
    assert!(
        barca_service::serve::run_queue::list(&db)
            .await
            .unwrap()
            .is_empty(),
        "a finished run leaves the queue"
    );
    checked(&router, "POST", "/queue/resume", "/queue/resume", 200).await;
    checked(&router, "GET", "/queue/pause", "/queue/pause", 405).await;
    // A read-only server refuses both and shows what the database records.
    let read_only = app(config(dir.path(), true));
    checked(&read_only, "POST", "/queue/pause", "/queue/pause", 403).await;
    checked(&read_only, "POST", "/queue/resume", "/queue/resume", 403).await;
    let view = checked(&read_only, "GET", "/queue", "/queue", 200).await;
    assert_eq!(view["queued"], json!([]));
}

/// `queue: "last"` of `POST /runs` (experimental): the answer, `GET /queue` and
/// `GET /runs/{run_id}` say so, and the run waits behind a request accepted after it.
#[tokio::test]
async fn a_run_queued_last_matches_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    checked(&router, "POST", "/queue/pause", "/queue/pause", 200).await;
    let accepted = &contract()["components"]["schemas"]["RunAccepted"];
    let (status, last) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["first"], "queue": "last"}),
    )
    .await;
    assert_eq!(status, 202, "{last}");
    validate(accepted, &last);
    assert_eq!(
        (&last["queue"], &last["position"]),
        (&json!("last"), &json!(1))
    );
    let (status, next) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["second"], "queue": "next"}),
    )
    .await;
    assert_eq!(status, 202, "{next}");
    validate(accepted, &next);
    assert_eq!(
        (&next["queue"], &next["position"]),
        (&Value::Null, &json!(1))
    );
    let queue = checked(&router, "GET", "/queue", "/queue", 200).await;
    let ids: Vec<&Value> = queue["queued"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["run_id"])
        .collect();
    assert_eq!(ids, [&next["run_id"], &last["run_id"]]);
    assert_eq!(queue["queued"][0]["queue"], Value::Null);
    assert_eq!(queue["queued"][1]["queue"], "last");
    let id = last["run_id"].as_str().unwrap();
    let run = checked(
        &router,
        "GET",
        &format!("/runs/{id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(run["run"]["queue"], "last");
    // The description the metadata DB keeps says so, and nothing for the default.
    let db = dir.path().join("metadata.db").display().to_string();
    let rows = barca_service::serve::run_queue::list(&db).await.unwrap();
    let specs: Vec<Value> = rows
        .iter()
        .map(|r| serde_json::from_str(&r.spec).unwrap())
        .collect();
    assert_eq!(specs[0]["queue"], "last");
    assert_eq!(specs[1].get("queue"), None);
    // A place that is none of the three is 400; `first` is one, and this server does not
    // give it (`[server] queue_first`): 403, naming the setting.
    let (status, refused) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["first"], "queue": "front"}),
    )
    .await;
    assert_eq!(status, 400, "{refused}");
    validate(&contract()["components"]["schemas"]["Error"], &refused);
    let (status, refused) = checked_json(
        &router,
        "POST",
        "/runs",
        "/runs",
        json!({"command": "get", "targets": ["first"], "queue": "first"}),
    )
    .await;
    assert_eq!(status, 403, "{refused}");
    assert_eq!(
        (&refused["kind"], &refused["code"]),
        (&json!("usage"), &json!(2))
    );
    assert!(
        refused["remediation"]
            .as_str()
            .unwrap()
            .contains("queue_first = true"),
        "{refused}"
    );
    // A dry run for a place the server refuses is refused too, not predicted.
    let (status, refused) = checked_json(
        &router,
        "POST",
        "/runs",
        "/runs",
        json!({"command": "get", "targets": ["first"], "queue": "first", "dry_run": true}),
    )
    .await;
    assert_eq!(status, 403, "{refused}");
    let queue = checked(&router, "GET", "/queue", "/queue", 200).await;
    assert_eq!(queue["queued"].as_array().unwrap().len(), 2, "{queue}");
    checked(&router, "POST", "/queue/resume", "/queue/resume", 200).await;
    for run in [&next, &last] {
        let done = wait(&router, run["run_id"].as_str().unwrap()).await;
        assert_eq!(done["run"]["status"], "success", "{done}");
    }
    // Not recorded with the finished run.
    let run = checked(
        &router,
        "GET",
        &format!("/runs/{id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(run["run"]["queue"], Value::Null);
}

/// `queue: "first"` of `POST /runs` (experimental, #1434), on a server that gives it
/// (`[server] queue_first = true`): the answer, `GET /queue` and `GET /runs/{run_id}` say so,
/// the run is ahead of the requests accepted before it, the capacity reports the headroom,
/// and a replay keeps the place.
#[tokio::test]
async fn a_run_queued_first_matches_contract() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), false);
    cfg.resolved.server_queue_first = true;
    cfg.resolved.server_capacity = Some((2, "[server] capacity"));
    cfg.resolved.server_first_headroom = Some(1);
    let router = app(cfg);
    checked(&router, "POST", "/queue/pause", "/queue/pause", 200).await;
    let accepted = &contract()["components"]["schemas"]["RunAccepted"];
    let mut post = Vec::new();
    for (target, place) in [
        ("second", json!("next")),
        ("first", json!("last")),
        ("first", json!("first")),
        ("second", json!("first")),
    ] {
        let (status, run) = request_json(
            &router,
            "POST",
            "/runs",
            json!({"command": "get", "targets": [target], "queue": place, "refresh_all": true}),
        )
        .await;
        assert_eq!(status, 202, "{run}");
        validate(accepted, &run);
        post.push(run);
    }
    let [next, last, first, first_2] = &post[..] else {
        unreachable!()
    };
    assert_eq!(
        (&first["queue"], &first["position"]),
        (&json!("first"), &json!(1))
    );
    assert_eq!(
        (&first_2["queue"], &first_2["position"]),
        (&json!("first"), &json!(2))
    );
    let queue = checked(&router, "GET", "/queue", "/queue", 200).await;
    let order: Vec<(&Value, &Value)> = queue["queued"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (&e["run_id"], &e["queue"]))
        .collect();
    assert_eq!(
        order,
        [
            (&first["run_id"], &json!("first")),
            (&first_2["run_id"], &json!("first")),
            (&next["run_id"], &Value::Null),
            (&last["run_id"], &json!("last")),
        ]
    );
    assert_eq!(queue["capacity"]["first_headroom"], 1, "{queue}");
    assert_eq!(queue["capacity"]["total"], 2, "{queue}");
    let id = first["run_id"].as_str().unwrap();
    let run = checked(
        &router,
        "GET",
        &format!("/runs/{id}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(run["run"]["queue"], "first");
    let db = dir.path().join("metadata.db").display().to_string();
    let rows = barca_service::serve::run_queue::list(&db).await.unwrap();
    let places: Vec<Value> = rows
        .iter()
        .map(|r| serde_json::from_str::<Value>(&r.spec).unwrap()["queue"].clone())
        .collect();
    assert_eq!(
        places,
        [Value::Null, json!("last"), json!("first"), json!("first")]
    );
    checked(&router, "POST", "/queue/resume", "/queue/resume", 200).await;
    for run in &post {
        let done = wait(&router, run["run_id"].as_str().unwrap()).await;
        assert_eq!(done["run"]["status"], "success", "{done}");
    }
    // A replay keeps the recorded place.
    checked(&router, "POST", "/queue/pause", "/queue/pause", 200).await;
    let (status, replay) = checked_json(
        &router,
        "POST",
        &format!("/runs/{id}/replay"),
        "/runs/{run_id}/replay",
        json!({}),
    )
    .await;
    assert_eq!(status, 202, "{replay}");
    assert_eq!(replay["queue"], "first", "{replay}");
    checked(&router, "POST", "/queue/resume", "/queue/resume", 200).await;
    let done = wait(&router, replay["run_id"].as_str().unwrap()).await;
    assert_eq!(done["run"]["status"], "success", "{done}");
}

#[tokio::test]
async fn schedule_pause_and_resume_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), false);
    std::fs::write(
        &cfg.files[0],
        "from barca import asset, Schedule\n@asset(freshness=Schedule('0 5 * * *'))\ndef daily() -> int:\n    return 1\n",
    )
    .unwrap();
    let router = app(cfg);
    let paused = checked(
        &router,
        "POST",
        "/schedule/daily/pause",
        "/schedule/{id}/pause",
        200,
    )
    .await;
    assert_eq!(paused["paused"], true);
    // `GET /nodes` carries the schedule; a paused one is a problem.
    let nodes = checked(&router, "GET", "/nodes?problems=1", "/nodes", 200).await;
    let daily = &nodes["nodes"][0];
    assert_eq!(daily["schedule"]["paused"], true, "{nodes}");
    assert_eq!(daily["schedule"]["cron"], "0 5 * * *");
    assert_eq!(nodes["filter"]["problems"], true);
    checked(
        &router,
        "POST",
        "/schedule/daily/pause?until=2999-01-01T00:00:00Z",
        "/schedule/{id}/pause",
        200,
    )
    .await;
    // A duration from now is a time too (`barca pause --schedule daily --until 2h`), and
    // `GET /pauses` lists the paused schedule beside the paused nodes.
    let timed = checked(
        &router,
        "POST",
        "/schedule/daily/pause?until=2h",
        "/schedule/{id}/pause",
        200,
    )
    .await;
    let until = chrono::DateTime::parse_from_rfc3339(timed["paused_until"].as_str().unwrap())
        .unwrap()
        .timestamp();
    let now = chrono::Utc::now().timestamp();
    assert!((7190..=7210).contains(&(until - now)), "{timed}");
    let pauses = checked(&router, "GET", "/pauses", "/pauses", 200).await;
    assert_eq!(
        pauses["schedules"][0]["until"], timed["paused_until"],
        "{pauses}"
    );
    assert!(
        pauses["schedules"][0]["id"]
            .as_str()
            .unwrap()
            .ends_with(":daily")
    );
    checked(
        &router,
        "POST",
        "/schedule/daily/pause?until=yesterday",
        "/schedule/{id}/pause",
        400,
    )
    .await;
    checked(
        &router,
        "POST",
        "/schedule/missing/pause",
        "/schedule/{id}/pause",
        404,
    )
    .await;
    let resumed = checked(
        &router,
        "POST",
        "/schedule/daily/resume",
        "/schedule/{id}/resume",
        200,
    )
    .await;
    assert_eq!(resumed["paused"], false);
    checked(
        &router,
        "GET",
        "/schedule/daily/pause",
        "/schedule/{id}/pause",
        405,
    )
    .await;
    checked(&router, "PUT", "/runs", "/runs", 405).await;
    checked(&router, "PUT", "/runs/x", "/runs/{run_id}", 405).await;
}

#[tokio::test]
async fn ledger_lookup_and_post_match_contract() {
    use sha2::Digest;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path(), false);
    config.resolved.artifact_root = dir
        .path()
        .join("store/default/artifacts")
        .display()
        .to_string();
    config.resolved.local_artifact_dir = dir.path().join("local").display().to_string();
    let router = barca_server::app(config.clone());
    let response = |path: &str, status: u16| {
        contract()["paths"][path]["post"]["responses"][status.to_string()]["content"]["application/json"]
            ["schema"]
            .clone()
    };
    let lookup = json!({"hashes": [{"node_id": "pipeline.py:first", "run_hash": "h1"}]});
    validate(
        &contract()["paths"]["/ledger/lookup"]["post"]["requestBody"]["content"]["application/json"]
            ["schema"],
        &lookup,
    );
    let (status, body) = request_json(&router, "POST", "/ledger/lookup", lookup.clone()).await;
    assert_eq!(status, 200, "{body}");
    validate(&response("/ledger/lookup", 200), &body);
    let (status, body) =
        request_json(&router, "POST", "/ledger/lookup", json!({"hashes": 1})).await;
    assert_eq!(status, 400);
    validate(&response("/ledger/lookup", 400), &body);

    let bytes = br#"{"n": 1}"#;
    let object = Path::new(&config.resolved.artifact_root).join("first/h1.json");
    let (_, head) = request_json(&router, "POST", "/ledger/lookup", json!({"hashes":[]})).await;
    let post = json!({
        "run": {"graph_digest":head["graph_digest"],"run_id": "c-1", "command": "get", "files": ["pipeline.py"], "target": "first",
                "status": "success", "steps_total": 1, "steps_executed": 1, "steps_cached": 0,
                "started_at": "2026-10-20 12:00:00", "finished_at": "2026-10-20 12:00:01",
                "elapsed_seconds": 1.0, "host": "laptop"},
        "steps": [{"node_id": "pipeline.py:first", "run_hash": "h1", "status": "success",
                   "path": object.display().to_string(), "format": "json",
                   "size_bytes": bytes.len(), "digest": barca_service::hash::hex(&sha2::Sha256::digest(bytes)),
                   "elapsed_seconds": 0.1, "attempts": 1, "error": null}]
    });
    validate(
        &contract()["paths"]["/ledger/runs"]["post"]["requestBody"]["content"]["application/json"]
            ["schema"],
        &post,
    );
    let (status, body) = request_json(&router, "POST", "/ledger/runs", post.clone()).await;
    assert_eq!(status, 409, "{body}");
    validate(&response("/ledger/runs", 409), &body);
    std::fs::create_dir_all(object.parent().unwrap()).unwrap();
    std::fs::write(&object, bytes).unwrap();
    let (status, body) = request_json(&router, "POST", "/ledger/runs", post.clone()).await;
    assert_eq!(status, 201, "{body}");
    validate(&response("/ledger/runs", 201), &body);
    let (status, body) = request_json(&router, "POST", "/ledger/lookup", lookup).await;
    assert_eq!(status, 200);
    validate(&response("/ledger/lookup", 200), &body);
    assert_eq!(body["results"][0]["exists"], true);
    let (status, body) = request_json(&router, "POST", "/ledger/runs", json!([])).await;
    assert_eq!(status, 400);
    validate(&response("/ledger/runs", 400), &body);
    // History rows carry client_run_id.
    let history = checked(&router, "GET", "/history?limit=5", "/history", 200).await;
    assert_eq!(history["runs"][0]["client_run_id"], "c-1");
    assert_eq!(history["runs"][0]["triggered_by"], "client");

    // One request of a run sent in parts, and a body over the limit health reports (#1343).
    let mut part = post.clone();
    part["run"]["run_id"] = json!("c-2");
    part["partial"] = json!(true);
    validate(
        &contract()["paths"]["/ledger/runs"]["post"]["requestBody"]["content"]["application/json"]
            ["schema"],
        &part,
    );
    let (status, body) = request_json(&router, "POST", "/ledger/runs", part).await;
    assert_eq!(status, 201, "{body}");
    validate(&response("/ledger/runs", 201), &body);
    let history = checked(&router, "GET", "/history?limit=5", "/history", 200).await;
    assert_eq!(history["total"], 1, "a partial request records no run");
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    let limit = health["capabilities"]["ledger_post_bytes"]
        .as_u64()
        .unwrap() as usize;
    // The last request of a run in numbered parts, without the ones before it (#1357).
    let mut last = post.clone();
    last["run"]["run_id"] = json!("c-3");
    last["part"] = json!(3);
    validate(
        &contract()["paths"]["/ledger/runs"]["post"]["requestBody"]["content"]["application/json"]
            ["schema"],
        &last,
    );
    let (status, body) = request_json(&router, "POST", "/ledger/runs", last).await;
    assert_eq!(status, 409, "{body}");
    validate(&response("/ledger/runs", 409), &body);
    assert_eq!(body["reason"], "ledger_parts_missing");
    for route in ["/ledger/runs", "/ledger/lookup", "/ledger/refresh"] {
        let over = json!({"padding": "x".repeat(limit)});
        let (status, body) = request_json(&router, "POST", route, over).await;
        assert_eq!(status, 413, "{body}");
        validate(&response(route, 413), &body);
    }

    let identity_lookup = json!({"hashes": [], "nodes": ["pipeline.py:first"]});
    let (status, body) = request_json(&router, "POST", "/ledger/lookup", identity_lookup).await;
    assert_eq!(status, 200);
    validate(&response("/ledger/lookup", 200), &body);
    assert!(body["identities"].is_array());
    let refresh = json!({"graph_digest":head["graph_digest"],"run_id": "refresh-client", "accepted_at": 2_000_000_000.0, "nodes": ["pipeline.py:first"]});
    validate(
        &contract()["paths"]["/ledger/refresh"]["post"]["requestBody"]["content"]["application/json"]
            ["schema"],
        &refresh,
    );
    for _ in 0..2 {
        let (status, body) =
            request_json(&router, "POST", "/ledger/refresh", refresh.clone()).await;
        assert_eq!(status, 200, "{body}");
        validate(&response("/ledger/refresh", 200), &body);
        assert_eq!(body["run_id"], "refresh-client");
    }
    let (_, body) = request_json(
        &router,
        "POST",
        "/ledger/lookup",
        json!({"hashes": [{"node_id": "pipeline.py:first", "run_hash": "h1"}]}),
    )
    .await;
    assert_eq!(body["results"][0]["exists"], false);
    let (status, body) = request_json(
        &router,
        "POST",
        "/ledger/refresh",
        json!({"graph_digest":head["graph_digest"],"run_id": "", "accepted_at": 0, "nodes": []}),
    )
    .await;
    assert_eq!(status, 400);
    validate(&response("/ledger/refresh", 400), &body);
    checked(&router, "GET", "/ledger/refresh", "/ledger/refresh", 405).await;

    let (status, body) = request_json(
        &draining_app(config.clone()),
        "POST",
        "/ledger/refresh",
        refresh.clone(),
    )
    .await;
    assert_eq!(status, 503);
    validate(&response("/ledger/refresh", 503), &body);

    let mut read_only = config.clone();
    read_only.read_only = true;
    let (status, body) = request_json(
        &barca_server::app(read_only.clone()),
        "POST",
        "/ledger/refresh",
        refresh,
    )
    .await;
    assert_eq!(status, 403);
    validate(&response("/ledger/refresh", 403), &body);
    let (status, body) =
        request_json(&barca_server::app(read_only), "POST", "/ledger/runs", post).await;
    assert_eq!(status, 403);
    validate(&response("/ledger/runs", 403), &body);
    checked(&router, "GET", "/ledger/runs", "/ledger/runs", 405).await;
}

/// The files in `dir` whose name starts with `metadata.db.reset-`.
fn moved_aside(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.starts_with("metadata.db.reset-"))
        .collect();
    names.sort();
    names
}

async fn run_count(router: &Router) -> usize {
    checked(router, "GET", "/runs?limit=100", "/runs", 200).await["runs"]
        .as_array()
        .unwrap()
        .len()
}

#[tokio::test]
async fn state_reset_moves_the_database_aside_refuses_during_a_run_and_mends_a_broken_one() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), false);
    let router = app(cfg.clone());
    let handle = checked(&router, "POST", "/get/first", "/get/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(wait(&router, &handle).await["run"]["status"], "success");
    assert_eq!(run_count(&router).await, 1);

    // Refused while a run is in flight; nothing moves.
    let slow = checked(&router, "POST", "/run/slow", "/run/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let refused = checked(&router, "POST", "/state/reset", "/state/reset", 409).await;
    assert!(
        refused["error"].as_str().unwrap().contains(&slow),
        "the error names the run: {refused}"
    );
    assert!(moved_aside(dir.path()).is_empty());
    checked(
        &router,
        "DELETE",
        &format!("/runs/{slow}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(wait(&router, &slow).await["run"]["status"], "cancelled");

    // The database moves aside and the next request sees an empty history.
    let reset = checked(&router, "POST", "/state/reset", "/state/reset", 200).await;
    let moved = reset["moved_to"].as_str().unwrap().to_owned();
    assert!(Path::new(&moved).is_file(), "{reset}");
    assert_eq!(reset["database"], cfg.resolved.db_path.as_str());
    assert!(
        reset["undo"]
            .as_str()
            .unwrap()
            .starts_with("barca state restore --from "),
        "{reset}"
    );
    assert_eq!(
        moved_aside(dir.path()).first().map(String::as_str),
        Path::new(&moved).file_name().and_then(|n| n.to_str())
    );
    assert_eq!(run_count(&router).await, 0);
    let state = checked(&router, "GET", "/state", "/state", 200).await;
    let first = state
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["name"] == "first")
        .unwrap();
    assert!(first["last_materialization"].is_null(), "{first}");
    assert_eq!(barca_service::db::count_runs(&moved).await.unwrap(), 2);

    // The moved file restores (with the server stopped, as the CLI says).
    let restored = barca_service::backup::restore(&cfg.python, &cfg.resolved, Some(moved.as_str()))
        .await
        .unwrap();
    assert_eq!(restored.from, "file");
    assert_eq!(run_count(&router).await, 2);

    // A database that cannot be read: `/state` fails, a reset mends it.
    std::fs::write(&cfg.resolved.db_path, b"this is not a database").unwrap();
    let _ = std::fs::remove_file(format!("{}-wal", cfg.resolved.db_path));
    let broken = request(&router, "GET", "/runs?limit=1").await;
    assert_eq!(broken.status().as_u16(), 500);
    let reset = checked(&router, "POST", "/state/reset", "/state/reset", 200).await;
    let moved = reset["moved_to"].as_str().unwrap();
    assert_eq!(std::fs::read(moved).unwrap(), b"this is not a database");
    assert_eq!(run_count(&router).await, 0);
    checked(&router, "GET", "/state", "/state", 200).await;
    checked(&router, "GET", "/state/reset", "/state/reset", 405).await;
}

/// `Cache.reason` lists exactly what barca-service writes ([`CACHE_REASONS`], which a
/// barca-service test checks against `status.rs` itself); `Cache.state` is checked against the
/// `CacheState` enum in `cache_state_enum_matches_the_rust_enum`.
#[test]
fn cache_reason_enum_matches_the_code() {
    use barca_service::status::CACHE_REASONS;
    let props = &contract()["components"]["schemas"]["Cache"]["properties"];
    let listed = |key: &str| -> Vec<String> {
        props[key]["enum"]
            .as_array()
            .unwrap_or_else(|| panic!("Cache.{key} has no enum"))
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(listed("reason"), CACHE_REASONS, "Cache.reason");
}

#[tokio::test]
async fn gc_matches_contract_and_a_read_only_server_refuses_it() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    // No body: the configured limit, files deleted (there is nothing to delete).
    let plain = checked(&router, "POST", "/gc", "/gc", 200).await;
    assert_eq!(plain["dry_run"], false);
    let (status, dry) = checked_json(
        &router,
        "POST",
        "/gc",
        "/gc",
        json!({"dry_run": true, "max_size": "1GB", "env": null}),
    )
    .await;
    assert_eq!(status, 200, "{dry}");
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["limit_bytes"], 1_000_000_000u64);
    for (body, says) in [
        (json!({"max_size": "lots"}), "max_size"),
        (json!({"env": "elsewhere"}), "serves environment"),
    ] {
        let (status, refused) = checked_json(&router, "POST", "/gc", "/gc", body).await;
        assert_eq!(status, 400, "{refused}");
        assert!(
            refused["error"].as_str().unwrap().contains(says),
            "{refused}"
        );
    }
    checked(&router, "GET", "/gc", "/gc", 405).await;

    let read_only = app(config(dir.path(), true));
    let refused = checked(&read_only, "POST", "/gc", "/gc", 403).await;
    assert!(refused["error"].as_str().unwrap().contains("read-only"));
}

/// `POST /evaluate` (experimental): each refusal that needs no project is the contract's, in
/// the order the contract gives, and a request body the contract accepts is the one read.
#[tokio::test]
async fn evaluate_refusals_match_the_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    let good = json!({"targets": ["first"], "given": {"first": 1}, "timeout_seconds": 5});
    validate(
        &contract()["paths"]["/evaluate"]["post"]["requestBody"]["content"]["application/json"]["schema"],
        &good,
    );
    for (body, says) in [
        (json!({"targets": ["first"]}), "given"),
        (json!({"targets": [], "given": {"first": 1}}), "target"),
        (json!({"targets": ["first"], "given": {}}), "given"),
        (
            json!({"targets": ["first"], "given": {"first": 1}, "extra": 1}),
            "extra",
        ),
        (
            json!({"targets": ["first"], "given": {"first": 1}, "queue": "last"}),
            "last",
        ),
        (
            json!({"targets": ["first"], "given": {"first": 1}, "timeout_seconds": 0}),
            "timeout_seconds",
        ),
    ] {
        let (status, refused) =
            checked_json(&router, "POST", "/evaluate", "/evaluate", body.clone()).await;
        assert_eq!(status, 400, "{body}: {refused}");
        assert_eq!(refused["kind"], "usage", "{refused}");
        assert!(
            refused["error"].as_str().unwrap().contains(says),
            "{body}: {refused}"
        );
    }
    // Nothing may be given until `[server] given` lists it.
    let (status, refused) =
        checked_json(&router, "POST", "/evaluate", "/evaluate", good.clone()).await;
    assert_eq!(status, 403, "{refused}");
    let error = refused["error"].as_str().unwrap();
    assert!(
        error.contains("first") && error.contains("[server] given"),
        "{refused}"
    );
    // Queue first is refused before the given nodes are looked at.
    let mut first = good.clone();
    first["queue"] = json!("first");
    let (status, refused) = checked_json(&router, "POST", "/evaluate", "/evaluate", first).await;
    assert_eq!(status, 403, "{refused}");
    assert!(
        refused["remediation"]
            .as_str()
            .unwrap()
            .contains("queue_first"),
        "{refused}"
    );
    checked(&router, "GET", "/evaluate", "/evaluate", 405).await;

    let read_only = app(config(dir.path(), true));
    let (status, refused) = checked_json(&read_only, "POST", "/evaluate", "/evaluate", good).await;
    assert_eq!(status, 403, "{refused}");
    assert!(refused["error"].as_str().unwrap().contains("read-only"));
    // Before the body is read: a body that is not the request is refused for the server it
    // was sent to, not for what it holds.
    let (status, refused) = checked_json(
        &read_only,
        "POST",
        "/evaluate",
        "/evaluate",
        json!({"targets": []}),
    )
    .await;
    assert_eq!(status, 403, "{refused}");
    assert!(refused["error"].as_str().unwrap().contains("read-only"));
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["capabilities"]["evaluate"], true);
}

/// `request_json`, with the status and body checked against the contract's operation.
async fn checked_json(
    router: &Router,
    method: &str,
    url: &str,
    path: &str,
    body: Value,
) -> (u16, Value) {
    let (status, answer) = request_json(router, method, url, body).await;
    let spec = &contract()["paths"][path][method.to_lowercase()]["responses"][status.to_string()];
    assert!(
        !spec.is_null(),
        "undocumented {method} {path} {status}: {answer}"
    );
    validate(&spec["content"]["application/json"]["schema"], &answer);
    (status, answer)
}

#[tokio::test]
async fn pin_versions_and_unpin_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    let pins = checked(&router, "GET", "/pins", "/pins", 200).await;
    assert_eq!(pins["pins"], json!([]));
    checked(&router, "HEAD", "/pins", "/pins", 200).await;
    let (status, body) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["second"]}),
    )
    .await;
    assert_eq!(status, 202, "{body}");
    let done = wait(&router, body["run_id"].as_str().unwrap()).await;
    assert_eq!(done["run"]["status"], "success", "{done}");
    let url = "/assets/first/versions";
    let versions = checked(&router, "GET", url, "/assets/{name}/versions", 200).await;
    assert_eq!(versions["pinnable"], true);
    assert_eq!(versions["pin"], Value::Null);
    let list = versions["versions"].as_array().unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["current"], true);
    let hash = list[0]["run_hash"].as_str().unwrap().to_string();
    checked(&router, "HEAD", url, "/assets/{name}/versions", 200).await;
    checked(
        &router,
        "GET",
        "/assets/nope/versions",
        "/assets/{name}/versions",
        404,
    )
    .await;
    // One version: there is no previous one.
    let pin = "/assets/{name}/pin";
    let (status, _) = checked_json(
        &router,
        "POST",
        "/assets/first/pin",
        pin,
        json!({"previous": true}),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = checked_json(&router, "POST", "/assets/first/pin", pin, json!({})).await;
    assert_eq!(status, 400);
    let (status, _) = checked_json(
        &router,
        "POST",
        "/assets/publish/pin",
        pin,
        json!({"previous": true}),
    )
    .await;
    assert_eq!(status, 400, "a task cannot be pinned");
    let (status, pinned) = checked_json(
        &router,
        "POST",
        "/assets/first/pin",
        pin,
        json!({"run_hash": &hash[..8], "reason": "freeze"}),
    )
    .await;
    assert_eq!(status, 200, "{pinned}");
    assert_eq!(pinned["pin"]["run_hash"], hash.as_str());
    assert_eq!(pinned["pin"]["reason"], "freeze");
    assert_eq!(pinned["pin"]["pinned_by"], Value::Null);
    let versions = checked(&router, "GET", url, "/assets/{name}/versions", 200).await;
    assert_eq!(versions["pin"]["run_hash"], hash.as_str());
    assert_eq!(versions["versions"][0]["pinned"], true);
    let pins = checked(&router, "GET", "/pins", "/pins", 200).await;
    assert_eq!(pins["pins"].as_array().unwrap().len(), 1);
    // A refresh of the pinned asset does not compute it.
    let (_, body) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["first"], "refresh": ["first"]}),
    )
    .await;
    let done = wait(&router, body["run_id"].as_str().unwrap()).await;
    assert_eq!(done["run"]["status"], "success", "{done}");
    let detail = checked(
        &router,
        "GET",
        &format!("/runs/{}", body["run_id"].as_str().unwrap()),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(detail["run"]["steps_executed"], 0, "{detail}");
    assert_eq!(
        detail["run"]["outcome"]["steps"][0]["reason"], "pinned",
        "{detail}"
    );
    // A read-only server refuses both writes.
    let read_only = app(config(dir.path(), true));
    let (status, _) = checked_json(
        &read_only,
        "POST",
        "/assets/first/pin",
        pin,
        json!({"previous": true}),
    )
    .await;
    assert_eq!(status, 403);
    let resp = request(&read_only, "DELETE", "/assets/first/pin").await;
    assert_eq!(resp.status().as_u16(), 403);
    let resp = request(&router, "DELETE", "/assets/first/pin").await;
    assert_eq!(resp.status().as_u16(), 200);
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let removed: Value = serde_json::from_slice(&bytes).unwrap();
    validate(
        &contract()["paths"][pin]["delete"]["responses"]["200"]["content"]["application/json"]["schema"],
        &removed,
    );
    assert_eq!(removed["removed"]["run_hash"], hash.as_str());
    let again = checked(&router, "DELETE", "/assets/first/pin", pin, 200).await;
    assert_eq!(again["removed"], Value::Null);
    checked(&router, "GET", "/assets/first/pin", pin, 405).await;
}

#[tokio::test]
async fn asset_pauses_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    let schema = json!({"$ref": "#/components/schemas/Pauses"});
    let none = checked(&router, "GET", "/pauses", "/pauses", 200).await;
    assert_eq!(none["total"], 0);
    assert!(none.get("covers").is_none(), "{none}");
    checked(&router, "HEAD", "/pauses", "/pauses", 200).await;
    // What a pause would cover: asked with `target`, and nothing is paused by asking.
    let would = checked(
        &router,
        "GET",
        "/pauses?target=first&downstream=true",
        "/pauses",
        200,
    )
    .await;
    let names = |ids: &Value| -> Vec<String> {
        ids.as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().rsplit(':').next().unwrap().to_string())
            .collect()
    };
    assert_eq!(names(&would["covers"]["targets"]), ["first"], "{would}");
    let below = names(&would["covers"]["downstream"]);
    assert_eq!(below.len(), 2, "{would}");
    assert!(below.contains(&"second".to_string()) && below.contains(&"publish".to_string()));
    assert!(would["covers"]["schedules"].is_array(), "{would}");
    assert_eq!(would["total"], 0, "{would}");
    let alone = checked(&router, "GET", "/pauses?target=first", "/pauses", 200).await;
    assert_eq!(alone["covers"]["downstream"], json!([]), "{alone}");
    checked(&router, "GET", "/pauses?target=nope", "/pauses", 404).await;
    // It pauses nothing, so a read-only server answers it.
    let read_only = app(config(dir.path(), true));
    checked(&read_only, "GET", "/pauses?target=first", "/pauses", 200).await;
    let (status, paused) = request_json(
        &router,
        "POST",
        "/pauses",
        json!({"target": "first", "downstream": true}),
    )
    .await;
    assert_eq!(status, 200, "{paused}");
    validate(&schema, &paused);
    let added: Vec<&str> = paused["added"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().rsplit(':').next().unwrap())
        .collect();
    assert_eq!(added.len(), 3);
    for name in ["first", "second", "publish"] {
        assert!(added.contains(&name), "{added:?}");
    }
    // A request naming a paused node is refused unless it says it means it.
    let (status, refused) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["second"]}),
    )
    .await;
    assert_eq!(status, 400, "{refused}");
    assert!(
        refused["error"].as_str().unwrap().contains("is paused"),
        "{refused}"
    );
    let (status, _) = request_json(
        &router,
        "POST",
        "/runs",
        json!({"command": "get", "targets": ["second"], "allow_paused": true}),
    )
    .await;
    assert_eq!(status, 202);
    let (status, bad) = request_json(&router, "POST", "/pauses", json!({"target": "nope"})).await;
    assert_eq!(status, 404, "{bad}");
    let (status, file) =
        request_json(&router, "POST", "/pauses", json!({"target": "pipeline.py"})).await;
    assert_eq!((status, file["total"].as_u64()), (200, Some(5)), "{file}");
    let (status, resumed) = request_json(
        &router,
        "POST",
        "/pauses/resume",
        json!({"target": "second"}),
    )
    .await;
    assert_eq!(status, 200);
    validate(&schema, &resumed);
    assert_eq!(resumed["removed"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["total"], 4);
    let (_, all) = request_json(&router, "POST", "/pauses/resume", json!({"all": true})).await;
    assert_eq!(all["total"], 0);
    let read_only = app(config(dir.path(), true));
    let (status, _) = request_json(&read_only, "POST", "/pauses", json!({"target": "first"})).await;
    assert_eq!(status, 403);
}

async fn upload(router: &Router, url: &str, body: &'static [u8]) -> (u16, Value) {
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(url)
                .header("content-type", "application/octet-stream")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let answer: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let spec =
        &contract()["paths"]["/assets/{name}/pin/upload"]["post"]["responses"][status.to_string()];
    assert!(!spec.is_null(), "undocumented upload status {status}");
    if !answer.is_null() {
        validate(&spec["content"]["application/json"]["schema"], &answer);
    }
    (status, answer)
}

#[tokio::test]
async fn pin_upload_matches_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    let url = "/assets/first/pin/upload?file_name=fix.json&reason=hotfix";
    let (status, pinned) = upload(&router, url, br#"{"n": 41}"#).await;
    assert_eq!(status, 200, "{pinned}");
    assert_eq!(pinned["version"]["upload"]["file_name"], "fix.json");
    assert_eq!(pinned["version"]["upload"]["reason"], "hotfix");
    assert_eq!(pinned["version"]["pinned"], true);
    let versions = checked(
        &router,
        "GET",
        "/assets/first/versions",
        "/assets/{name}/versions",
        200,
    )
    .await;
    assert_eq!(versions["pin"]["run_hash"], pinned["pin"]["run_hash"]);
    let (status, _) = upload(&router, "/assets/first/pin/upload?format=json", b"nope").await;
    assert_eq!(status, 400);
    let (status, _) = upload(&router, "/assets/first/pin/upload", b"{}").await;
    assert_eq!(status, 400);
    let (status, _) = upload(&router, "/assets/publish/pin/upload?format=json", b"{}").await;
    assert_eq!(status, 400, "a task cannot be pinned");
    let read_only = app(config(dir.path(), true));
    let (status, _) = upload(&read_only, "/assets/first/pin/upload?format=json", b"{}").await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn partition_grid_and_key_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), false);
    std::fs::write(
        dir.path().join("pipeline.py"),
        r#"
from barca import asset, partitions, partitions_from
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"])})
def base(k: str) -> dict:
    if k == "b":
        raise ValueError(f"no rows for {k}")
    return {"k": k, "n": len(k)}
@asset(partitions={"k": partitions_from(base)})
def follow(k: str, base: dict) -> dict:
    return {"k": k, "seen": base["n"]}
@asset()
def plain() -> dict:
    return {}
"#,
    )
    .unwrap();
    let router = app(cfg);
    // Before any run: every key never ran.
    let grid = checked(
        &router,
        "GET",
        "/assets/base/partitions/grid",
        "/assets/{name}/partitions/grid",
        200,
    )
    .await;
    assert_eq!(grid["states"], "nnn");
    let names = |ids: &Value| -> Vec<String> {
        ids.as_array()
            .unwrap()
            .iter()
            .map(|v| {
                let id = v.as_str().or_else(|| v["id"].as_str()).unwrap();
                let state = v["state"]
                    .as_str()
                    .map(|s| format!("={s}"))
                    .unwrap_or_default();
                format!("{}{state}", id.rsplit(':').next().unwrap())
            })
            .collect()
    };
    assert_eq!(names(&grid["chain"]), ["base", "follow"]);
    assert_eq!(
        grid["dimensions"],
        json!([{"name": "k", "values": ["a", "b", "c"]}])
    );
    let handle = checked(&router, "POST", "/get/follow", "/get/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    wait(&router, &handle).await;
    let url = "/assets/base/partitions/grid";
    let grid = checked(&router, "GET", url, "/assets/{name}/partitions/grid", 200).await;
    assert_eq!(grid["states"], "cfc");
    assert_eq!(grid["counts"]["failed"], 1);
    assert_eq!(grid["error"], json!({"1": 0}));
    assert_eq!(grid["errors"][0]["error"], "ValueError: no rows for <k>");
    assert_eq!(grid["runs"], json!([handle]));
    not_modified(&router, url, "/assets/{name}/partitions/grid").await;
    checked(&router, "HEAD", url, "/assets/{name}/partitions/grid", 200).await;
    checked(&router, "PUT", url, "/assets/{name}/partitions/grid", 405).await;
    // The same keys a page at a time, filtered and ordered by the server (#1036).
    let keys = "/assets/{name}/partitions/keys";
    let page = checked(&router, "GET", "/assets/base/partitions/keys", keys, 200).await;
    assert_eq!(page["total"], 3);
    assert_eq!(page["needs_run"], 1);
    assert_eq!(page["keys"][0]["values"], json!(["a"]));
    let failed = checked(
        &router,
        "GET",
        "/assets/base/partitions/keys?state=failed&error=0&q=B&sort=attempted&limit=5",
        keys,
        200,
    )
    .await;
    assert_eq!(failed["total"], 1);
    assert_eq!(failed["keys"][0]["key"], "k=b");
    assert_eq!(failed["keys"][0]["error"], "ValueError: no rows for <k>");
    assert_eq!(failed["selection"], r#"{"k":["b"]}"#);
    let paged = checked(
        &router,
        "GET",
        "/assets/base/partitions/keys?value=k=a,c&range=k=a..c&limit=1&offset=1",
        keys,
        200,
    )
    .await;
    assert_eq!(paged["total"], 2);
    assert_eq!(paged["offset"], 1);
    assert_eq!(paged["truncated"], false);
    assert_eq!(paged["keys"][0]["key"], "k=c");
    for bad in [
        "value=zone=a",
        "range=k=a..z",
        "error=7",
        "state=cached",
        "sort=newest",
        "limit=many",
    ] {
        let url = format!("/assets/base/partitions/keys?{bad}");
        checked(&router, "GET", &url, keys, 400).await;
    }
    not_modified(&router, "/assets/base/partitions/keys?state=failed", keys).await;
    checked(&router, "HEAD", "/assets/base/partitions/keys", keys, 200).await;
    checked(&router, "GET", "/assets/plain/partitions/keys", keys, 400).await;
    checked(&router, "GET", "/assets/missing/partitions/keys", keys, 404).await;
    let overview_path = "/assets/{name}/partitions/overview";
    let url = "/assets/base/partitions/overview";
    let overview = checked(&router, "GET", url, overview_path, 200).await;
    assert_eq!(overview["along"], "k");
    assert_eq!(
        overview["rows"],
        json!([{"label": "", "values": [], "states": "cfc"}])
    );
    assert_eq!(overview["issues"][0]["state"], "failed");
    assert_eq!(
        overview["issues"][0]["places"],
        json!([{"dimension": "k", "words": "b"}])
    );
    assert_eq!(overview["needs_run"], 1);
    not_modified(&router, url, overview_path).await;
    checked(&router, "HEAD", url, overview_path, 200).await;
    checked(&router, "PUT", url, overview_path, 405).await;
    checked(
        &router,
        "GET",
        "/assets/plain/partitions/overview",
        overview_path,
        400,
    )
    .await;
    // The same key downstream waits on the failed one.
    let follow = checked(
        &router,
        "GET",
        "/assets/follow/partitions/grid",
        "/assets/{name}/partitions/grid",
        200,
    )
    .await;
    assert_eq!(follow["states"], "cbc");
    assert_eq!(follow["counts"]["blocked"], 1);
    let path = "/assets/{name}/partitions/key";
    let failed = checked(
        &router,
        "GET",
        "/assets/follow/partitions/key?key=k=b",
        path,
        200,
    )
    .await;
    assert_eq!(failed["state"], "b");
    assert_eq!(names(&failed["chain"]), ["base=f", "follow=b"]);
    assert_eq!(failed["output"], Value::Null);
    let fresh = checked(
        &router,
        "GET",
        "/assets/follow/partitions/key?key=k=a&sample=2",
        path,
        200,
    )
    .await;
    assert_eq!(fresh["state"], "c");
    assert_eq!(fresh["attempts"][0]["status"], "success");
    assert!(
        fresh["output"]["step"]
            .as_str()
            .unwrap()
            .ends_with(":follow[k=a]")
    );
    assert!(
        fresh["inputs"][0]["step"]
            .as_str()
            .unwrap()
            .ends_with(":base[k=a]")
    );
    assert!(fresh["inputs"][0]["shape"].is_object());
    checked(
        &router,
        "GET",
        "/assets/follow/partitions/key?key=k=zzz",
        path,
        404,
    )
    .await;
    checked(
        &router,
        "GET",
        "/assets/plain/partitions/grid",
        "/assets/{name}/partitions/grid",
        400,
    )
    .await;
    checked(
        &router,
        "GET",
        "/assets/missing/partitions/grid",
        "/assets/{name}/partitions/grid",
        404,
    )
    .await;
}

#[tokio::test]
async fn replay_request_and_recorded_scope_match_contract() {
    let dir = tempfile::tempdir().unwrap();
    let router = app(config(dir.path(), false));
    let handle = checked(&router, "POST", "/get/second", "/get/{target}", 200).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    wait(&router, &handle).await;
    let body = json!({"cache": "cached"});
    validate(&contract()["components"]["schemas"]["ReplayRequest"], &body);
    let (status, accepted) =
        request_json(&router, "POST", &format!("/runs/{handle}/replay"), body).await;
    assert_eq!(status, 202, "{accepted}");
    validate(
        &contract()["components"]["schemas"]["RunAccepted"],
        &accepted,
    );
    let replay = accepted["run_id"].as_str().unwrap();
    wait(&router, replay).await;
    let view = checked(
        &router,
        "GET",
        &format!("/runs/{replay}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert!(!view["run"]["scope"]["files"].as_array().unwrap().is_empty());
    assert_eq!(view["run"]["scope"]["refresh_all"], false);
}

/// `with_upstream` of `POST /runs` (#1390): the server decides as a local run does. A target
/// below a fan-in whose upstream is not cached is refused with the count unless the request
/// has the flag; the dry run agrees; the recorded scope keeps the flag and a replay runs
/// with it.
#[tokio::test]
async fn with_upstream_is_carried_by_a_run_its_dry_run_its_scope_and_its_replay() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), false);
    std::fs::write(
        dir.path().join("pipeline.py"),
        r#"
from barca import asset, collect, partitions
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"])})
def base(k: str) -> int:
    return len(k)
@asset(inputs={"values": collect(base)})
def total(values: list) -> int:
    return sum(values)
@asset(partitions={"k": partitions(["a", "b", "c"])}, inputs={"b": base, "t": total})
def share(k: str, b: int, t: int) -> str:
    return f"{k}: {b} of {t}"
"#,
    )
    .unwrap();
    let router = app(cfg);
    let health = checked(&router, "GET", "/health", "/health", 200).await;
    assert_eq!(health["capabilities"]["with_upstream"], true);

    let select = |with_upstream: bool, dry_run: bool| {
        let mut body = json!({"command": "get", "targets": ["share"], "partition": "k=a"});
        if with_upstream {
            body["with_upstream"] = json!(true);
        }
        if dry_run {
            body["dry_run"] = json!(true);
        }
        validate(&contract()["components"]["schemas"]["RunRequest"], &body);
        body
    };
    // The nodes computed whole, by name (the test's files are absolute paths).
    let upstream = |result: &Value| -> Vec<String> {
        result["partition_selection"]["upstream_nodes"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|id| id.as_str().unwrap().rsplit(':').next().unwrap().to_owned())
            .collect()
    };
    let refusal = "--partition: the selected keys read 'base', 'total' whole, and bringing them \
                   up to date would run 2 steps outside the selection (base: 2 keys), and what total would run is not known before the run.";
    let envelope = &contract()["components"]["schemas"]["Error"];

    // The flag where it has nothing to apply to is refused, as the CLI refuses it.
    for body in [
        json!({"command": "get", "targets": ["share"], "with_upstream": true}),
        json!({"command": "get", "partition": "k=a", "with_upstream": true}),
    ] {
        let (status, error) = request_json(&router, "POST", "/runs", body).await;
        assert_eq!(status, 400, "{error}");
        validate(envelope, &error);
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("`with_upstream` needs")
        );
    }

    // The dry run: refused with the count, or the steps the flag lets run.
    let (status, error) = request_json(&router, "POST", "/runs", select(false, true)).await;
    assert_eq!(status, 400, "{error}");
    validate(envelope, &error);
    assert_eq!(error["error"], refusal);
    assert_eq!(error["kind"], "usage");
    assert!(
        error["remediation"]
            .as_str()
            .unwrap()
            .contains("--with-upstream")
    );
    let (status, plan) = request_json(&router, "POST", "/runs", select(true, true)).await;
    assert_eq!(status, 200, "{plan}");
    assert_eq!(upstream(&plan), ["base", "total"]);

    // The run: without the flag it ends as the same usage error and computes nothing.
    let (status, accepted) = request_json(&router, "POST", "/runs", select(false, false)).await;
    assert_eq!(status, 202, "{accepted}");
    let refused = accepted["run_id"].as_str().unwrap().to_owned();
    wait(&router, &refused).await;
    let view = checked(
        &router,
        "GET",
        &format!("/runs/{refused}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(view["run"]["outcome"]["envelope"]["error"], refusal);
    assert_eq!(view["run"]["outcome"]["envelope"]["code"], 2);
    assert!(view["run"]["scope"].get("with_upstream").is_none());

    // With it: the fan-in over every key, then the selected key only.
    let (status, accepted) = request_json(&router, "POST", "/runs", select(true, false)).await;
    assert_eq!(status, 202, "{accepted}");
    let run = accepted["run_id"].as_str().unwrap().to_owned();
    wait(&router, &run).await;
    let view = checked(
        &router,
        "GET",
        &format!("/runs/{run}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(view["run"]["status"], "success", "{view}");
    assert_eq!(view["run"]["outcome"]["steps_executed"], 5, "{view}");
    assert_eq!(upstream(&view["run"]["outcome"]), ["base", "total"]);
    assert_eq!(view["run"]["scope"]["with_upstream"], true);

    // Cached now: no flag is needed.
    let (status, accepted) = request_json(&router, "POST", "/runs", select(false, false)).await;
    assert_eq!(status, 202, "{accepted}");
    let cached = accepted["run_id"].as_str().unwrap().to_owned();
    wait(&router, &cached).await;
    let view = checked(
        &router,
        "GET",
        &format!("/runs/{cached}"),
        "/runs/{run_id}",
        200,
    )
    .await;
    assert_eq!(view["run"]["status"], "success", "{view}");
    assert_eq!(view["run"]["outcome"]["steps_executed"], 0, "{view}");

    // A replay that recomputes: the run with the flag runs again, the one without is refused
    // again (every step outside the selection would run).
    for (original, status) in [(&run, "success"), (&cached, "failed")] {
        let (code, accepted) = request_json(
            &router,
            "POST",
            &format!("/runs/{original}/replay"),
            json!({"cache": "refresh_all"}),
        )
        .await;
        assert_eq!(code, 202, "{accepted}");
        let replay = accepted["run_id"].as_str().unwrap().to_owned();
        wait(&router, &replay).await;
        let view = checked(
            &router,
            "GET",
            &format!("/runs/{replay}"),
            "/runs/{run_id}",
            200,
        )
        .await;
        assert_eq!(view["run"]["status"], status, "{view}");
    }
}
