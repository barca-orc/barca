use super::follow::dropped;
use super::*;
use barca_service::cache_state::CacheState;
use serde_json::json;

#[test]
fn a_newer_servers_unknown_cache_state_still_parses() {
    // Enum values are additive (contract): a state this CLI does not know is `unknown`,
    // with the server's reason and detail kept.
    let body = json!({
        "target": null,
        "nodes": [{
            "id": "p.py:a", "name": "a", "kind": "asset", "inputs": [],
            "partitioned": false,
            "cache": {"state": "future_state", "reason": "future_reason", "detail": "why"},
            "last_materialization": null, "shape": null
        }],
        "summary": {"cached": 0, "unsynced": 0, "stale": 0, "never_run": 0, "partial": 0,
                    "blocked": 0, "unknown": 1, "always_runs": 0}
    });
    let result: barca_service::status::StatusResult = serde_json::from_value(body).unwrap();
    let cache = &result.nodes[0].cache;
    assert_eq!(cache.state, CacheState::Unknown);
    assert_eq!(
        (cache.reason.as_str(), cache.detail.as_str()),
        ("future_reason", "why")
    );
}

#[test]
fn unexpected_answers_and_dropped_streams_keep_credentials_out_of_every_error_field() {
    let server = Server::new("http://alice:secret@host/proxy".into(), None, false).unwrap();
    for error in [
        server.unexpected("GET /health", "HTTP 404"),
        dropped(&server, "run", "the stream closed"),
    ] {
        let json = serde_json::to_string(&error).unwrap();
        assert!(!json.contains("secret"));
        assert!(!json.contains("alice"));
        assert!(json.contains("http://host/proxy"));
    }
    assert_eq!(
        server
            .http
            .request(reqwest::Method::GET, "/health")
            .unwrap()
            .build()
            .unwrap()
            .url()
            .as_str(),
        "http://host/proxy/health"
    );
    assert_eq!(
        barca_service::ledger::LedgerTransport::url(&server),
        "http://alice:secret@host/proxy"
    );
}

fn argv(s: &str) -> Vec<String> {
    s.split_whitespace().map(String::from).collect()
}

#[test]
fn bare_server_before_a_positional_is_the_configured_server() {
    assert_eq!(
        bare_server_flags(argv("barca get --server total p.py")),
        argv("barca get --server= total p.py")
    );
    assert_eq!(
        bare_server_flags(argv("barca get total --server")),
        argv("barca get total --server=")
    );
    assert_eq!(
        bare_server_flags(argv("barca get total --server https://h/x --json")),
        argv("barca get total --server https://h/x --json")
    );
    assert_eq!(
        bare_server_flags(argv("barca get total --server --json")),
        argv("barca get total --server= --json")
    );
    assert_eq!(
        bare_server_flags(argv("barca get total --server ftp://x")),
        argv("barca get total --server ftp://x")
    );
    assert_eq!(
        bare_server_flags(argv("barca get -- --server")),
        argv("barca get -- --server")
    );
}

#[test]
fn node_ids_are_filtered_by_file_and_encoded() {
    let files = vec!["a.py".to_string()];
    assert!(in_files("a.py:x", &files));
    assert!(in_files("a.py:x[k=1]", &files));
    assert!(!in_files("b.py:x", &files));
    assert!(in_files("b.py:x", &[]));
    assert_eq!(encode("sub/a.py:x y"), "sub%2Fa.py:x%20y");
}

/// A server that accepts the connection and never answers (#1082): the request gives up after
/// `[server] request_timeout_seconds`, and the error says the server did not answer within
/// that many seconds, that it may be slow rather than down, and which setting waits longer.
/// The project server's health check gives up after `health_timeout_seconds` the same way.
#[tokio::test]
async fn a_server_that_does_not_answer_is_given_the_configured_wait() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    // Hold every connection open without a byte of answer.
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let waits = barca_service::config::ClientWaits {
        request_secs: 1,
        health_secs: 1,
    };
    let server = Server {
        http: transport::Http::new(&url, None, Duration::from_secs(waits.request_secs)).unwrap(),
        url: url.clone(),
        shown_url: url,
        source: None,
        implicit: false,
        project: false,
        waits,
    };
    let started = std::time::Instant::now();
    let Err(err) = server.health(None).await else {
        panic!("a server that never answers cannot be healthy")
    };
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(900) && waited < Duration::from_secs(10),
        "{waited:?}"
    );
    assert_eq!(err.code(), 3, "the server, not the command, failed");
    let text = err.render(false);
    assert!(text.contains("did not answer within 1 s"), "{text}");
    assert!(text.contains("slow rather than down"), "{text}");
    assert!(text.contains("BARCA_SERVER_REQUEST_TIMEOUT"), "{text}");
    assert!(text.contains("[server] request_timeout_seconds"), "{text}");
    let why = server.answers().await.unwrap_err();
    assert!(why.contains("within 1 s"), "{why}");
    assert!(why.contains("[server] health_timeout_seconds"), "{why}");
    task.abort();
}

/// `--with-upstream` is sent only to a server that says it takes it (#1390): one that does
/// not would run the request without the flag. Without the flag nothing is asked of it.
#[test]
fn with_upstream_is_refused_for_a_server_that_does_not_take_it() {
    let server = Server::new("http://host:8400".into(), None, false).unwrap();
    let new =
        json!({"version": "0.65.0", "capabilities": {"event_resume": 1, "with_upstream": true}});
    let old = json!({"version": "0.64.0", "capabilities": {"event_resume": 1}});
    assert!(runs::takes_with_upstream(&server, &new, true).is_ok());
    assert!(runs::takes_with_upstream(&server, &new, false).is_ok());
    assert!(runs::takes_with_upstream(&server, &old, false).is_ok());
    assert!(runs::takes_with_upstream(&server, &json!({}), false).is_ok());
    for health in [
        old,
        json!({"capabilities": {"with_upstream": false}}),
        json!({}),
    ] {
        let err = runs::takes_with_upstream(&server, &health, true).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Usage);
        let text = err.render(false);
        assert!(
            text.contains("--with-upstream is not taken by the barca server at http://host:8400"),
            "{text}"
        );
        assert!(text.contains("pass --local"), "{text}");
    }
    let err = runs::takes_with_upstream(&server, &json!({"version": "0.64.0"}), true).unwrap_err();
    assert!(err.render(false).contains("(barca 0.64.0)"));
}
