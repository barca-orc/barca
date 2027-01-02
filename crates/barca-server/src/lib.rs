//! `barca-server` — the long-running HTTP API for the barca orchestrator.
//!
//! Layering: this crate depends on `barca-service` (pure planning/execution logic)
//! and exposes it over an axum JSON API. The CLI's `barca serve` subcommand is a
//! thin caller of [`serve`]. A future UI is a separate package that consumes this
//! same HTTP API as its contract.
//!
//! Runs are async: `POST /runs` answers with the run's database id at once, the run joins the
//! durable run queue (`queue`) and the work happens in a background task; clients stream `GET /runs/{run_id}/events`, read
//! `GET /runs/{run_id}`, and can cancel with `DELETE /runs/{run_id}`. Core commands are
//! async-native, so handlers `.await` them directly on the server's runtime — no
//! `spawn_blocking`, and every run future is genuinely cancellable.

// Print with `barca_service::outln!` / `errln!`, which cannot panic on a closed pipe (#286).
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod asset_pauses;
mod assets;
pub mod auth;
mod auth_http;
mod cached;
mod config;
mod dynamic;
mod error;
mod evaluate;
mod fallback;
mod gc;
mod guards;
mod health_view;
mod host_guard;
mod inspect;
mod ledger;
mod pins;
mod progress;
mod project_socket;
mod publication;
mod queue;
mod queue_routes;
mod queue_view;
mod read_cache;
mod replay;
mod reset;
mod resolve;
mod respond;
mod revision;
mod routes;
mod run_model;
mod running;
mod runs;
mod schedule_routes;
mod schedule_view;
mod scheduler;
mod scheduler_progress;
mod snapshot;
mod sources;
mod sql_helper;
mod sql_query;
mod state;
mod state_routes;
mod telemetry;
mod ui;
mod views;
mod watch;
mod watch_budget;

#[cfg(test)]
mod layering_tests;

#[cfg(test)]
pub(crate) mod test_support {
    use std::time::Duration;

    /// Move this test process out of the crate's source directory, once, into a directory of
    /// its own under the build directory. `.barca` is created in the working directory whatever
    /// `db_path` says (`barca_service::db::ensure_env_dirs`), so a test that opens metadata, starts
    /// the scheduler or executes a run used to create `crates/barca-server/.barca`. Every unit
    /// test's state comes from `AppState::new`, which calls this first, so no test reads the
    /// working directory before it has moved.
    pub fn leave_source_tree() {
        static LEFT: std::sync::Once = std::sync::Once::new();
        LEFT.call_once(|| {
            // `<target>/<profile>/deps/<test binary>`: beside `deps`, removed with the build.
            let dir = std::env::current_exe()
                .ok()
                .and_then(|exe| Some(exe.parent()?.parent()?.join("barca-server-test-cwd")))
                .unwrap_or_else(|| std::env::temp_dir().join("barca-server-test-cwd"));
            std::fs::create_dir_all(&dir).expect("a working directory for the tests");
            std::env::set_current_dir(&dir).expect("the tests' working directory");
        });
    }

    /// How long a bounded test may take.
    pub const LIMIT: Duration = Duration::from_secs(30);

    /// Run the async test `body` on a runtime of its own thread, and fail when it has not
    /// finished (runtime shutdown included) within [`LIMIT`]. A deadlock then fails the test
    /// instead of hanging CI (#637): `tokio::time::timeout` cannot interrupt a thread blocked
    /// on a lock.
    pub fn bounded<F>(body: impl FnOnce() -> F + Send + 'static)
    where
        F: std::future::Future<Output = ()> + 'static,
    {
        let (done, finished) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a test runtime")
                .block_on(body());
            let _ = done.send(());
        });
        match finished.recv_timeout(LIMIT) {
            Ok(()) => thread.join().expect("the test thread finished"),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                if let Err(panic) = thread.join() {
                    std::panic::resume_unwind(panic);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!(
                "the test did not finish within {LIMIT:?}: a deadlock or a wait without a \
                 deadline"
            ),
        }
    }
}

pub use config::ServeConfig;
pub use views::{NodeRunning, NodeState, PartitionProgress, RunningStep};

use state::AppState;

/// Errors raised while starting or running the server (not per-request errors).
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("server I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// `ServeConfig::timezone` is not a zone the scheduler knows.
    #[error("{0}")]
    Timezone(String),
    #[error("source loading failed: {0}")]
    Load(#[from] barca_service::BarcaError),
    /// A writer server could not set up its metadata DB; nothing was bound. `barca serve`
    /// exits 3 with this error's envelope.
    #[error("{0}")]
    Metadata(barca_service::BarcaError),
}

/// Check a `--timezone` value: `local`, `utc`, or an IANA name such as `America/New_York`.
/// The error names the value and shows valid ones.
pub fn check_timezone(value: &str) -> Result<(), String> {
    scheduler::Zone::parse(value).map(|_| ())
}

/// Build the API router over a fresh [`AppState`] for the given config.
///
/// Exposed for tests and for embedding the API into another server; does not
/// start a watcher or bind a socket.
pub fn app(config: ServeConfig) -> axum::Router {
    routes::router(AppState::new(config))
}

/// [`app`] on a server that is draining (as after SIGTERM): runs are queued for the next start,
/// nothing starts, and `/health` says `draining`. For conformance tests; not part of the API.
#[doc(hidden)]
pub fn draining_app(config: ServeConfig) -> axum::Router {
    let state = AppState::new(config);
    state.lifecycle.draining.cancel();
    routes::router(state)
}

/// [`app`], plus a function that starts the cron scheduler on the same state. For tests that
/// must send requests before the first tick; not part of the API.
#[doc(hidden)]
pub fn app_with_scheduler(
    config: ServeConfig,
) -> (axum::Router, impl FnOnce() -> tokio::task::JoinHandle<()>) {
    let state = AppState::new(config);
    let router = routes::router(state.clone());
    (router, move || scheduler::spawn(state))
}

/// How [`serve`] ended. `queued` is how many runs wait in the run queue for the next start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stopped {
    /// Every run in flight finished during the drain (or there was none). `barca serve` exits 0.
    Drained { queued: usize },
    /// The drain timeout passed while runs were still in flight: that many were stopped and put
    /// back at the head of the queue, to start again from the beginning after the restart.
    /// Nothing accepted is lost; `barca serve` exits 0.
    Requeued { requeued: usize, queued: usize },
    /// A second SIGTERM/SIGINT came while runs were still in flight: that many runs were
    /// cancelled with reason `server shutdown`. `barca serve` exits 1.
    Forced { cancelled: usize, queued: usize },
}

/// Start the server on the caller's runtime: bind and serve until SIGTERM or SIGINT, then
/// drain (#190).
///
/// At startup the runs the last server left queued are resumed, in order, under their ids.
///
/// The first signal starts the drain: the queue stops starting runs (new ones are still
/// accepted and recorded, for the next server), the scheduler stops, `/health` reports
/// `draining`, and the runs in flight finish, uploads included, for at most `[server]
/// drain_timeout` seconds (`--drain-timeout`, 30 by default). When the deadline passes, the
/// runs still going are stopped and put back in the queue ([`Stopped::Requeued`]); when a
/// second signal comes first, they are cancelled (workers terminated, runs recorded
/// `cancelled` with reason `server shutdown`) and [`Stopped::Forced`] is returned.
pub async fn serve(config: ServeConfig) -> Result<Stopped, ServeError> {
    if config.resolved.server_auth == barca_service::serve::AuthMode::Token {
        auth::Store::open(&config.resolved.project_root).map_err(|error| {
            ServeError::Load(barca_service::BarcaError::Other(error.to_string()))
        })?;
        barca_service::errln!(
            "[barca] token authentication enabled; run `barca tokens bootstrap` on this host to connect"
        );
    }
    // Before anything starts: an unknown zone must not become local time (#289).
    check_timezone(&config.timezone).map_err(ServeError::Timezone)?;
    // Before the address is announced, so a signal sent as soon as the server is seen to be
    // up is already handled (a signal that arrives before it is awaited is kept).
    let mut signals = StopSignals::install()?;
    let addr = std::net::SocketAddr::new(config.host, config.port);
    let n_files = config.files.len();
    let watch = config.watch;
    // A read-only server never runs anything, so it never schedules either.
    let schedule = config.schedule && !config.read_only;
    let read_only = config.read_only;
    // Before anything is dispatched or spawned: a run restored at startup ends with a trim, and
    // a trim inside a server never waits on a lock or runs a VACUUM (`barca_store::gc::serving`).
    if !read_only {
        barca_service::gc::serving();
    }

    // `barca state restore` refuses to replace the database under a running server.
    // A `--read-only` server says so: it holds no run queue, so a writer started beside it
    // still resumes its predecessor's ([`writes`]).
    let named = format!(
        "http://{addr}{}",
        if read_only { READ_ONLY_HOLDER } else { "" }
    );
    use barca_service::backup::{NotLocked, Presence, ServeLock};
    let serve_lock = ServeLock::acquire(&config.resolved, &named);
    if let Err(NotLocked::Unavailable(why)) = &serve_lock {
        barca_service::errln!(
            "[barca] warning: could not take {} ({why}); a second server in this project is \
             not detected, and barca state restore and barca state reset do not see this one",
            ServeLock::path(&config.resolved).display()
        );
    }
    // This writing server among the project's (#1358): a file of its own, locked while it
    // lives, which the rows it accepts name. Another server leaves the rows of a live one alone.
    let presence = if read_only {
        None
    } else {
        match Presence::enter(&config.resolved, &format!("http://{addr}")) {
            Ok(presence) => Some(std::sync::Arc::new(presence)),
            Err(why) => {
                barca_service::errln!(
                    "[barca] warning: this server is not recorded among the project's servers \
                     ({why}); another writing server in this project cannot tell that it is \
                     running and can take over the runs it has queued"
                );
                None
            }
        }
    };
    let me = presence.as_ref().map(|p| p.id().to_string());
    // Whether the lock this server took is a file created again under a live holder.
    let mut replaced = false;
    // A writing server that holds the environment: the run queue is its own while it lives.
    let neighbour = match &serve_lock {
        Err(NotLocked::Held(holder)) if !read_only && writes(holder) => {
            barca_service::errln!(
                "[barca] warning: another server holds this environment ({holder}); the run \
                 queue is its own, so this server resumes none of its queued runs and \
                 interrupts none of its running ones until that server exits. Run one \
                 writing server per project; start a second one with --read-only"
            );
            true
        }
        // The lock was taken, and a live server says it holds it: the file was deleted or
        // replaced under that server, so having it proves nothing.
        Ok(_) => match live_holder(&config.resolved, me.as_deref()) {
            Some(holder) => {
                barca_service::errln!("{}", replaced_line(&config.resolved, &holder));
                replaced = true;
                true
            }
            None => false,
        },
        _ => false,
    };
    // Held from here to the end, by this function or by [`neighbours`] once it has it.
    let serve_lock = std::sync::Arc::new(std::sync::Mutex::new(serve_lock.ok()));
    let holds_environment = serve_lock.lock().unwrap().is_some() && !neighbour;
    if holds_environment && let Some(presence) = &presence {
        presence.holds_environment();
    }
    // The project socket belongs to the server that holds the environment: a second server
    // on it (a read-only one beside a writer) leaves the first one's alone, and a server
    // that takes the environment over opens it then.
    let mut project_socket = if holds_environment {
        match project_socket::ProjectSocket::open(&config.resolved.db_path) {
            Ok(socket) => Some(socket),
            Err(why) => {
                barca_service::errln!("{}", no_socket_line(&why, addr));
                None
            }
        }
    } else {
        None
    };
    let backups = (!read_only && config.resolved.backup_uri.is_some())
        .then(|| (config.python.clone(), config.resolved.clone()));

    let state = AppState::new(config);
    if let Some(me) = &me {
        state.runs.queue.set_owner(me);
    }
    // Before the sources load and before anything binds: a writer whose metadata DB cannot be
    // set up stops here (exit 3), instead of serving with its scheduler off (#513).
    metadata_startup(&state).await?;
    state.reads.loaded_dag().await?;
    // Sent when this server takes the environment over, later: it opens the project socket.
    let (took_over, taken_over) = tokio::sync::oneshot::channel();
    // The runs the last server accepted and did not start, in their order. Before the
    // scheduler's catch-up, which skips a job whose node has one.
    if !read_only {
        if std::path::Path::new(&state.config.resolved.db_path).exists() {
            state.record_writer().await.map_err(ServeError::Metadata)?;
        }
        // The queue the metadata DB records is a dead predecessor's only when no server
        // holds the environment. One that does is alive: the queued runs are its to start
        // and the running ones are executing there (#1324). They become a predecessor's when
        // it exits, which [`neighbours`] waits for. Meanwhile the pause is the project's.
        let mut beside = Neighbours {
            state: state.clone(),
            named,
            held: serve_lock.clone(),
            presence,
            waiting: neighbour,
            took_over: neighbour.then_some(took_over),
            left: Vec::new(),
            claim: false,
            reported: None,
            replaced,
        };
        if neighbour {
            runs::sync_pause(&state)
                .await
                .map_err(ServeError::Metadata)?;
        } else {
            beside.reconcile().await.map_err(ServeError::Metadata)?;
        }
        tokio::spawn(beside.run());
    }

    // Routine timers and served-run ends share the configured backup policy (RFC-0015).
    // The last one is taken after the runs have stopped and recorded themselves.
    let backup_stop = barca_service::CancellationToken::new();
    let mut stop = StopBudget::of(
        state.config.resolved.drain_timeout_secs,
        backups.is_some(),
        false,
    );
    let backup_task = backups.map(|(python, resolved)| {
        tokio::spawn(routine_backups(
            python,
            resolved,
            backup_stop.clone(),
            stop.backup,
        ))
    });

    // Evict completed/failed runs older than 1 hour, checking every 5 minutes.
    tokio::spawn(runs::evict_finished_runs(
        state.clone(),
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(3600),
    ));

    // The cache size limit (RFC-0012): every run checks it when it ends; this checks it once a
    // minute as well, so a server whose runs are rare still stays under its limit. A read-only
    // server deletes nothing.
    if !read_only {
        tokio::spawn(cache_checkpoint(state.clone()));
    }

    if read_only {
        barca_service::errln!(
            "[barca] read-only: runs are refused and the metadata DB is only read from snapshots"
        );
    }

    // Fire `Schedule(...)` assets on their cron ticks (local time). On by default.
    if schedule {
        scheduler::spawn(state.clone());
    }

    // Dev-mode hot reload. The watcher must be held for the server's lifetime.
    let _watcher = if watch {
        match watch::spawn(state.clone()) {
            Ok(w) => Some(w),
            Err(e) => {
                barca_service::errln!("{}", watch::disabled_line(&e));
                None
            }
        }
    } else {
        None
    };

    // `GET /state` computed ahead of the web UI's polls (`read_cache`).
    tokio::spawn(health_view::keep_warm(state.clone()));

    let app = routes::router(state.clone());

    let listener = tokio::net::TcpListener::bind(addr).await?;
    // Cancelled once the runs are over: the listener closes and the connections end.
    let stopping = barca_service::CancellationToken::new();
    let mut telemetry = telemetry::ServerTelemetry::start(state.clone(), stopping.clone());
    barca_service::errln!(
        "[barca] serving on http://{addr}  ({n_files} file{}{})",
        if n_files == 1 { "" } else { "s" },
        if watch { " · watch" } else { "" },
    );
    if let Some(socket) = &project_socket {
        barca_service::errln!("{}", socket_line(socket));
    }
    if let Some(line) = sinks_line(&state.config.resolved) {
        barca_service::errln!("{line}");
    }
    if telemetry.is_some() {
        stop.telemetry = Some(telemetry::FINISH_LIMIT);
    }
    if let Some(supervisor) = supervisor() {
        barca_service::errln!("{}", stop.grace_line(supervisor));
    }
    if !addr.ip().is_loopback() {
        barca_service::errln!(
            "[barca] warning: listening on {} with no authentication — anyone who can reach \
             port {} can trigger runs",
            addr.ip(),
            addr.port()
        );
    }

    // The listener keeps serving through the drain (status polls, event streams, /health,
    // the 503s). Once the runs are over the server stops accepting connections and waits
    // for the open ones, for at most [`CONNECTION_GRACE`].
    use futures::FutureExt;
    // The same API on the project socket; a request over it is marked, so it needs no token.
    let on_socket = project_socket
        .as_mut()
        .and_then(project_socket::ProjectSocket::listener)
        .map(|listener| {
            let app = app
                .clone()
                .layer(axum::Extension(project_socket::ViaProjectSocket));
            axum::serve(listener, app).with_graceful_shutdown(stopping.clone().cancelled_owned())
        });
    // The same, on the server that takes the environment over after it started (#1358): the
    // socket a dead holder left refuses connections, and is replaced.
    let late_socket = std::sync::Arc::new(std::sync::Mutex::new(None));
    tokio::spawn({
        let app = app
            .clone()
            .layer(axum::Extension(project_socket::ViaProjectSocket));
        let stopping = stopping.clone();
        let slot = late_socket.clone();
        let db_path = state.config.resolved.db_path.clone();
        async move {
            if taken_over.await.is_err() {
                return;
            }
            match project_socket::ProjectSocket::open(&db_path) {
                Ok(mut socket) => {
                    barca_service::errln!("{}", socket_line(&socket));
                    let listener = socket.listener();
                    *slot.lock().unwrap() = Some(socket);
                    if let Some(listener) = listener {
                        let _ = axum::serve(listener, app)
                            .with_graceful_shutdown(stopping.cancelled_owned())
                            .await;
                    }
                }
                Err(why) => barca_service::errln!("{}", no_socket_line(&why, addr)),
            }
        }
    });
    let on_tcp =
        axum::serve(listener, app).with_graceful_shutdown(stopping.clone().cancelled_owned());
    let server = async move {
        use std::future::IntoFuture;
        match on_socket {
            Some(on_socket) => {
                tokio::try_join!(on_tcp.into_future(), on_socket.into_future()).map(|_| ())
            }
            None => on_tcp.await,
        }
    };
    let lifecycle = {
        let state = state.clone();
        let stopping = stopping.clone();
        async move {
            let first = signals.recv().await;
            let stopped = drain_then_stop(&state, first, signals.recv(), stop).await;
            stopping.cancel();
            // Dropping the channels closes the event streams once each has delivered what
            // its run emitted, the final `run_finished` included. A `GET /events/{run_id}`
            // response stays open after its run finished (a browser tab on a run page holds
            // one), and the server waits for open connections: one such stream used to
            // keep a stopped server alive for ever.
            state.runs.events.clear();
            stopped
        }
    }
    .boxed()
    .shared();
    tokio::select! {
        // Every connection closed (often there is none to wait for).
        served = server => served?,
        // Connections still open once the runs are over and the grace period has passed
        // are dropped with the server.
        _ = async {
            lifecycle.clone().await;
            tokio::time::sleep(stop.connections).await;
        } => {}
    }
    let stopped = lifecycle.await;
    // No longer answering: a command run from here on finds no server.
    drop(project_socket);
    drop(late_socket.lock().unwrap().take());
    backup_stop.cancel();
    if let Some(task) = backup_task {
        let _ = tokio::time::timeout(stop.backup + barca_service::backup::SLACK, task).await;
    }
    if let Some(telemetry) = telemetry.as_mut() {
        telemetry.finish().await;
    }
    Ok(stopped)
}

/// How a `--read-only` server ends what it writes in `serve.lock`.
const READ_ONLY_HOLDER: &str = " (read-only)";

/// How often a writing server looks at the other servers of its project ([`Neighbours`]): one
/// non-blocking `flock` on `serve.lock` while it waits for it, one on each other server's file.
const TAKE_OVER_EVERY: std::time::Duration = std::time::Duration::from_secs(2);

/// The startup line of a server whose runs do not write their `@sink`s as declared (#1389):
/// `None` when they do.
fn sinks_line(cfg: &barca_service::config::ResolvedConfig) -> Option<String> {
    (!cfg.sinks.is_declared()).then(|| {
        format!(
            "[barca] sinks: {} for every run of this server ({}); no @sink writes its declared \
             destination. The setting is read now: after a change the server starts no run \
             until it is restarted",
            cfg.sinks.describe(),
            cfg.sinks_source.describe()
        )
    })
}

/// The line that names the project socket this server answers on.
fn socket_line(socket: &project_socket::ProjectSocket) -> String {
    format!(
        "[barca] project socket {} (barca commands in this project use this server; --local \
         runs them here)",
        socket.path().display()
    )
}

/// The warning of a server that holds the environment and could not open its socket.
fn no_socket_line(why: &str, addr: std::net::SocketAddr) -> String {
    format!(
        "[barca] warning: no project socket ({why}); barca commands run in this project will \
         not find this server and will open its database beside it. Pass them --server \
         http://{addr}, or serve the project from a shorter path"
    )
}

/// A live writing server that says it holds the environment, other than this one (`me`).
fn live_holder(
    cfg: &barca_service::config::ResolvedConfig,
    me: Option<&str>,
) -> Option<barca_service::backup::OtherServer> {
    barca_service::backup::Presence::others(cfg, me)
        .into_iter()
        .find(|other| other.alive && other.holds)
}

/// The warning of a server that took `serve.lock` while the server that held it lives.
fn replaced_line(
    cfg: &barca_service::config::ResolvedConfig,
    holder: &barca_service::backup::OtherServer,
) -> String {
    format!(
        "[barca] warning: {} was removed or replaced while the server that held it is still \
         running ({}); this server holds the new file, which proves nothing: it resumes none of \
         that server's queued runs, interrupts none of its running ones and opens no project \
         socket until that server exits. Run one writing server per project",
        barca_service::backup::ServeLock::path(cfg).display(),
        holder.text
    )
}

/// A writing server and the other servers of its project, looked at every
/// [`TAKE_OVER_EVERY`] until the server drains.
///
/// **Waiting.** A server that started beside the holder of the environment tries for
/// `serve.lock`. The lock goes with its holder's process, so taking it proves the holder is
/// gone, and only one of the servers waiting takes it, unless the file was deleted meanwhile:
/// a lock taken on a file created again proves nothing, so the server also requires that no
/// live server says it holds the environment (`barca_service::backup::Presence`). Then it
/// does what a server started after the holder does: the project socket, and the recorded
/// queue ([`runs::resume_at_startup`]). Without this the holder's runs would wait until some
/// server was next started on the project (#1324).
///
/// **Acting as the holder**, from the start or since it took over. The rows of a server that
/// is alive were left to it; when a server of the project is gone, its rows are a dead
/// server's and the queue is reconciled again.
///
/// **Both.** The queue's pause is one recorded value for the project. While another writing
/// server runs on it, this server's copy is brought to the recorded value every time
/// ([`runs::sync_pause`]); a server alone is the only one that writes it.
///
/// The scheduler needs no catch-up at a takeover: it has run here since this server started,
/// so no tick elapsed unseen. A server that is draining starts nothing and takes nothing over;
/// the next one started reads the queue.
struct Neighbours {
    state: AppState,
    /// What this server writes in `serve.lock`.
    named: String,
    held: std::sync::Arc<std::sync::Mutex<Option<barca_service::backup::ServeLock>>>,
    presence: Option<std::sync::Arc<barca_service::backup::Presence>>,
    /// Not acting as the holder yet.
    waiting: bool,
    took_over: Option<tokio::sync::oneshot::Sender<()>>,
    /// The live servers whose rows the last reconciliation left to them.
    left: Vec<String>,
    /// The queue must be reconciled: this server just took over, or the last try failed.
    claim: bool,
    /// The last reason `serve.lock` could not be tried for, already reported.
    reported: Option<String>,
    /// [`replaced_line`] was printed.
    replaced: bool,
}

impl Neighbours {
    fn me(&self) -> Option<&str> {
        self.presence.as_ref().map(|p| p.id())
    }

    async fn run(mut self) {
        let mut every = tokio::time::interval_at(
            tokio::time::Instant::now() + TAKE_OVER_EVERY,
            TAKE_OVER_EVERY,
        );
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The last error of a pause read, already reported.
        let mut unread: Option<String> = None;
        loop {
            tokio::select! {
                _ = every.tick() => {}
                _ = self.state.lifecycle.draining.cancelled() => return,
            }
            if self.waiting {
                self.try_for_the_environment();
            }
            let cfg = &self.state.config.resolved;
            let others = barca_service::backup::Presence::others(cfg, self.me());
            if self.waiting || others.iter().any(|other| other.alive) {
                match runs::sync_pause(&self.state).await {
                    Ok(()) => unread = None,
                    Err(e) => {
                        let e = e.to_string();
                        if unread.as_ref() != Some(&e) {
                            barca_service::errln!(
                                "[barca] warning: could not read whether the run queue is \
                                 paused ({e}); trying again every {} s",
                                TAKE_OVER_EVERY.as_secs()
                            );
                            unread = Some(e);
                        }
                    }
                }
            }
            if self.waiting {
                continue;
            }
            let gone = others.iter().any(|other| !other.alive)
                || self
                    .left
                    .iter()
                    .any(|id| !barca_service::backup::Presence::alive(cfg, id));
            if self.claim || gone {
                // Tried again on the next turn when the queue could not be read: what was
                // resumed before the error is known by then and is not resumed twice.
                if let Err(e) = self.reconcile().await {
                    self.claim = true;
                    barca_service::errln!(
                        "[barca] warning: could not read the run queue another server left \
                         ({e}); trying again in {} s",
                        TAKE_OVER_EVERY.as_secs()
                    );
                }
            }
        }
    }

    /// One try for `serve.lock`, and for what holding it means.
    fn try_for_the_environment(&mut self) {
        use barca_service::backup::{NotLocked, ServeLock};
        let cfg = &self.state.config.resolved;
        if self.held.lock().unwrap().is_none() {
            match ServeLock::acquire(cfg, &self.named) {
                Ok(lock) => *self.held.lock().unwrap() = Some(lock),
                Err(NotLocked::Held(_)) => self.reported = None,
                Err(NotLocked::Unavailable(why)) => {
                    if self.reported.as_ref() != Some(&why) {
                        barca_service::errln!(
                            "[barca] warning: could not take {} ({why}) while waiting for the \
                             server that holds it; whether that server still runs is not \
                             known, so nothing is taken over. Trying again every {} s",
                            ServeLock::path(cfg).display(),
                            TAKE_OVER_EVERY.as_secs()
                        );
                        self.reported = Some(why);
                    }
                }
            }
        }
        if self.held.lock().unwrap().is_none() {
            return;
        }
        if let Some(holder) = live_holder(cfg, self.me()) {
            if !self.replaced {
                barca_service::errln!("{}", replaced_line(cfg, &holder));
                self.replaced = true;
            }
            return;
        }
        self.waiting = false;
        self.claim = true;
        if let Some(presence) = &self.presence {
            presence.holds_environment();
        }
        barca_service::errln!(
            "[barca] the server that held this environment has exited; this server holds \
             it now and takes over the run queue it left"
        );
        if let Some(took_over) = self.took_over.take() {
            let _ = took_over.send(());
        }
    }

    /// Reconcile the recorded queue as a server that starts does, and forget the servers that
    /// were gone before it was read: their rows are dealt with.
    async fn reconcile(&mut self) -> Result<(), barca_service::BarcaError> {
        use barca_service::backup::Presence;
        let cfg = &self.state.config.resolved;
        let gone: Vec<_> = Presence::others(cfg, self.me())
            .into_iter()
            .filter(|other| !other.alive)
            .collect();
        let resumed = runs::resume_at_startup(&self.state).await?;
        self.claim = false;
        self.left = resumed.left;
        for other in gone {
            Presence::forget(cfg, &other.id);
        }
        runs::dispatch(&self.state);
        Ok(())
    }
}

/// Whether the server that wrote `holder` in `serve.lock` holds a run queue: any but a
/// `--read-only` one.
fn writes(holder: &str) -> bool {
    !holder.trim_end().ends_with(READ_ONLY_HOLDER)
}

/// Set up (writer, when the file exists) or check (read-only) the metadata DB, and print the startup line naming it
/// and its format. A writer that cannot use its database fails with [`ServeError::Metadata`];
/// a read-only server keeps serving and reports the error on `/health` (`metadata_error`).
async fn metadata_startup(state: &AppState) -> Result<(), ServeError> {
    use barca_service::{BarcaError, db};
    let cfg = &state.config.resolved;
    let path = cfg.db_path.clone();
    let format = if state.config.read_only {
        db::probe_metadata(&path).await
    } else if !std::path::Path::new(&path).exists() {
        // Nothing to check: the first run (or the scheduler) creates it, as before.
        Ok(None)
    } else {
        let set_up = match db::ensure_env_dirs(&cfg.env) {
            Ok(_) => db::init_db_as(&path, &path).await.map(Some),
            Err(e) => Err(e),
        };
        if set_up.is_ok() {
            // The step ids of refreshes whose runs never posted, once they are 30 days old
            // (#1381). A refresh request and a recorded post drop them too; this is for a
            // server that gets neither. Not dropping them costs only their rows.
            if let Err(e) = barca_service::ledger::prune_refreshes(cfg).await {
                barca_service::errln!("[barca] warning: {e}");
            }
        }
        // A lock or I/O failure names the database too.
        set_up.map_err(|e| match e {
            BarcaError::Db(msg) => {
                BarcaError::Db(format!("cannot set up the metadata DB {path}: {msg}"))
            }
            BarcaError::Io(io) => {
                BarcaError::Db(format!("cannot set up the metadata DB {path}: {io}"))
            }
            e => e,
        })
    };
    barca_service::errln!(
        "{}",
        cfg.serve_startup_line(match &format {
            Ok(Some(n)) => Some(Ok(*n)),
            Ok(None) => None,
            Err(_) => Some(Err(())),
        })
    );
    stray_root_db_warning(cfg);
    match format {
        Ok(_) => Ok(()),
        Err(e) if !state.config.read_only => Err(ServeError::Metadata(e)),
        Err(e) => {
            let fix = match &e {
                BarcaError::MetadataUnusable { path, .. } => {
                    format!(" {}", barca_service::envelope::metadata_remediation(path))
                }
                _ => String::new(),
            };
            barca_service::errln!(
                "[barca] warning: {e}; serving read-only without its history (GET /health \
                 metadata_error).{fix}"
            );
            *state.reads.metadata_error.write().unwrap() = Some(e.to_string());
            Ok(())
        }
    }
}

/// Warn when this server uses a named environment's database and the default environment's
/// `.barca/metadata.db` is there but empty or not a database: a stray file, often left by a
/// container that started once without `--env`, that is easy to mistake for this one.
fn stray_root_db_warning(cfg: &barca_service::config::ResolvedConfig) {
    let root = barca_service::db::env_local_paths(barca_service::config::DEFAULT_ENV).db_path;
    if cfg.db_path == root {
        return;
    }
    if let Some(why) = barca_service::db::unusable_file(&root) {
        barca_service::errln!(
            "[barca] warning: {root} is not this server's metadata DB (env {} uses {}) and \
             cannot be used ({why}); remove it if nothing else needs it",
            cfg.env,
            cfg.db_path
        );
    }
}

/// Once a minute, evict if `.barca/` is over its size limit ([`barca_service::gc::checkpoint`]).
/// What runs in flight in this process hold is left alone.
async fn cache_checkpoint(state: AppState) {
    // tests/simulation compresses long use, so it cannot wait a real minute per check.
    let secs = barca_service::test_hooks::cache_checkpoint_secs().unwrap_or(60);
    let mut every = tokio::time::interval(std::time::Duration::from_secs(secs));
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = every.tick() => {}
            _ = state.lifecycle.shutdown.cancelled() => return,
        }
        let path = state.config.resolved.db_path.clone();
        let maintenance = crate::read_cache::off_the_workers(move || async move {
            barca_service::db::maintain_wal(&path, barca_service::db::WAL_THRESHOLD_BYTES).await
        })
        .await;
        match maintenance {
            Ok(report) => {
                if let Some(wal) = report.as_ref().filter(|w| w.over_threshold) {
                    barca_service::errln!(
                        "[barca] metadata WAL exceeded {} bytes: {} ({} bytes remain)",
                        wal.threshold_bytes,
                        wal.blocker.as_deref().unwrap_or("checkpoint complete"),
                        wal.wal_bytes
                    );
                }
                *state.reads.metadata_wal.write().unwrap() = report;
            }
            Err(e) => barca_service::errln!("[barca] metadata WAL checkpoint: {e}"),
        }
        barca_service::gc::checkpoint(&state.config.resolved).await;
    }
}

/// Back the database up every [`barca_service::backup::interval`] (RFC-0009; none when it is
/// off) until `stopping`, then once more. Each routine backup gets
/// [`barca_service::backup::BUDGET`]. A copy identical to the newest one is not taken. Three
/// failures in a row are reported once, until a backup succeeds again.
async fn routine_backups(
    python: std::path::PathBuf,
    cfg: barca_service::config::ResolvedConfig,
    stopping: barca_service::CancellationToken,
    last_budget: std::time::Duration,
) {
    let mut tick = barca_service::backup::interval(&cfg).map(|every| {
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick
    });
    let mut failures = 0u32;
    loop {
        let last = tokio::select! {
            _ = async { tick.as_mut().expect("guarded").tick().await }, if tick.is_some() => false,
            _ = stopping.cancelled() => true,
        };
        let budget = if last {
            last_budget
        } else {
            barca_service::backup::BUDGET
        };
        let until = barca_service::helper_proc::Until {
            cancel: None,
            deadline: Some(std::time::Instant::now() + budget),
        };
        let request = if last {
            barca_service::backup::Request::Final
        } else {
            barca_service::backup::Request::Routine
        };
        let failed = match barca_service::backup::take_requested(
            &python, &cfg, None, request, until,
        )
        .await
        {
            Ok(taken) if taken.skipped => continue,
            Ok(taken) => match taken.upload {
                Some(Err(why)) => Some(why),
                Some(Ok(at)) if taken.name.is_some() => {
                    barca_service::errln!("[barca] backed up the metadata DB to {at}");
                    None
                }
                _ => None,
            },
            Err(e) => Some(e.to_string()),
        };
        match failed {
            None => failures = 0,
            Some(why) => {
                failures += 1;
                if failures == 3 || last {
                    barca_service::errln!(
                        "[barca] warning: the metadata backup failed{} ({why}); the next one \
                         tries again",
                        if failures > 1 {
                            format!(" {failures} times in a row")
                        } else {
                            String::new()
                        }
                    );
                }
            }
        }
        if last {
            return;
        }
    }
}

/// What a stopping server may take after its drain: the time it gives the runs it stops to
/// terminate their workers and record themselves, open connections to finish, the last
/// metadata backup (with a store) and the telemetry flush (with telemetry). The supervisor's
/// grace period must cover the drain timeout plus all of it (#628).
///
/// With a drain timeout of 10 s or more: 10 s for the runs, 2 s for connections, 30 s (+1) for
/// the backup. Below that each part shrinks with it, so a server asked to stop quickly fits a
/// short grace period: the runs get half the drain timeout (at least 2 s), connections 1 s,
/// the backup the drain timeout (at least 5 s). Stopping runs takes well under a second unless
/// a step ignores SIGTERM; a run that has not recorded itself when its time is up is found
/// `draining` by the next server and put back in the queue.
///
/// When the drain timeout passes, the first half of the runs' part is `finish` (#951): no step
/// starts, and the steps running get that long to finish before the runs are stopped. It
/// comes out of the runs' part, so the grace period a supervisor must give is unchanged, and
/// it leaves the runs at least the 2 s to stop they have at the smallest budget (no `finish`
/// with a drain timeout of 4 s or less).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopBudget {
    pub drain: std::time::Duration,
    pub runs: std::time::Duration,
    /// The part of `runs` the steps running get to finish after the drain timeout.
    pub finish: std::time::Duration,
    pub connections: std::time::Duration,
    /// The last backup's budget; it counts only with a store.
    pub backup: std::time::Duration,
    pub with_backup: bool,
    /// The telemetry flush (3 s), when telemetry is on.
    pub telemetry: Option<std::time::Duration>,
}

impl StopBudget {
    pub fn of(drain_secs: u64, with_backup: bool, telemetry: bool) -> Self {
        use std::time::Duration;
        let drain = Duration::from_secs(drain_secs);
        let runs = (drain / 2).clamp(Duration::from_secs(2), Duration::from_secs(10));
        let connections = if drain_secs >= 10 {
            Duration::from_secs(2)
        } else {
            Duration::from_secs(1)
        };
        let backup = drain.clamp(Duration::from_secs(5), barca_service::backup::BUDGET);
        // The steps running get half of the runs' part, and the runs keep at least the 2 s
        // they have at the smallest budget to stop and record themselves (#951).
        let finish = (runs / 2).min(runs.saturating_sub(Duration::from_secs(2)));
        Self {
            drain,
            runs,
            finish,
            connections,
            backup,
            with_backup,
            telemetry: telemetry.then_some(telemetry::FINISH_LIMIT),
        }
    }

    /// Everything after the drain, in whole seconds rounded up.
    pub fn after_drain_secs(&self) -> u64 {
        let mut total = self.runs + self.connections;
        if self.with_backup {
            total += self.backup + barca_service::backup::SLACK;
        }
        if let Some(t) = self.telemetry {
            total += t;
        }
        total.as_millis().div_ceil(1000) as u64
    }

    /// The least grace period a supervisor must give between SIGTERM and SIGKILL, in seconds.
    pub fn grace_secs(&self) -> u64 {
        self.drain.as_secs() + self.after_drain_secs()
    }

    /// The startup line under a supervisor.
    pub fn grace_line(&self, supervisor: Supervisor) -> String {
        let mut parts = vec!["stopping runs and closing connections"];
        if self.with_backup {
            parts.push("the last metadata backup");
        }
        if self.telemetry.is_some() {
            parts.push("the telemetry flush");
        }
        format!(
            "[barca] stop grace: {} must allow at least {}s between SIGTERM and SIGKILL (drain \
             timeout {}s + {}s for {}); {}",
            supervisor.name(),
            self.grace_secs(),
            self.drain.as_secs(),
            self.after_drain_secs(),
            parts.join(", "),
            supervisor.setting(),
        )
    }
}

/// What stops this server, when it runs under something that does (#628).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Supervisor {
    /// Process 1: a container's entrypoint.
    Container,
    Kubernetes,
    Systemd,
}

impl Supervisor {
    fn name(self) -> &'static str {
        match self {
            Supervisor::Container => "the container runtime",
            Supervisor::Kubernetes => "Kubernetes",
            Supervisor::Systemd => "systemd",
        }
    }

    fn setting(self) -> &'static str {
        match self {
            Supervisor::Container => {
                "set docker stop -t or stop_grace_period (Docker's default is 10s)"
            }
            Supervisor::Kubernetes => "set terminationGracePeriodSeconds (default 30)",
            Supervisor::Systemd => "set TimeoutStopSec= (default 90s)",
        }
    }
}

/// The supervisor this process runs under: Kubernetes (`KUBERNETES_SERVICE_HOST`), systemd
/// (`INVOCATION_ID`, set for every unit it starts), or a container when this is process 1.
fn supervisor() -> Option<Supervisor> {
    let set = |name: &str| std::env::var_os(name).is_some_and(|v| !v.is_empty());
    if set("KUBERNETES_SERVICE_HOST") {
        Some(Supervisor::Kubernetes)
    } else if set("INVOCATION_ID") {
        Some(Supervisor::Systemd)
    } else if std::process::id() == 1 {
        Some(Supervisor::Container)
    } else {
        None
    }
}

/// The reason a run cancelled by a stopping server records, in its logs and on its
/// `barca.run` span.
pub const SHUTDOWN_REASON: &str = "server shutdown";

/// The reason a run the stopping server put back in the queue records on its stopped attempt.
pub const REQUEUE_REASON: &str = "server restart (requeued)";

/// Runs executing now.
fn runs_in_flight(state: &AppState) -> usize {
    state
        .runs
        .registry
        .iter()
        .filter(|r| r.status == run_model::RunStatus::Running)
        .count()
}

/// Returns once no run in flight has a step running on a worker (checked every 20 ms).
async fn no_step_running(state: &AppState) {
    loop {
        let running = state.runs.registry.iter().any(|r| {
            r.status == run_model::RunStatus::Running
                && !state.runs.shared_steps.executing(&r.handle).is_empty()
        });
        if !running {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Runs waiting in the queue.
fn runs_queued(state: &AppState) -> usize {
    // Waiting in the queue, or put back in it by this drain.
    state
        .runs
        .registry
        .iter()
        .filter(|r| r.status == run_model::RunStatus::Pending)
        .count()
}

fn runs(n: usize) -> String {
    format!("{n} run{}", if n == 1 { "" } else { "s" })
}

/// The evaluations (`POST /evaluate`) among the runs in flight.
fn evaluations_in_flight(state: &AppState) -> usize {
    state
        .runs
        .registry
        .iter()
        .filter(|r| r.status == run_model::RunStatus::Running && r.evaluation.is_some())
        .count()
}

/// What a drain past its timeout does to the `runs` and the `evaluations` still in flight:
/// a run goes back in the queue and starts again on the next server; an evaluation is
/// cancelled, because its given values are in this server's memory only.
fn stopping_line(runs_stopped: usize, evaluations: usize) -> String {
    let mut parts = Vec::new();
    if runs_stopped > 0 || evaluations == 0 {
        parts.push(format!(
            "stopping {} and putting {} back in the queue; {} again from the beginning when \
             the server restarts (matching completed assets are reused; tasks may repeat)",
            runs(runs_stopped),
            if runs_stopped == 1 { "it" } else { "them" },
            if runs_stopped == 1 {
                "it starts"
            } else {
                "they start"
            },
        ));
    }
    if evaluations > 0 {
        parts.push(format!(
            "cancelling {evaluations} evaluation{}, which {} not started again (the given \
             values are kept only in this server's memory)",
            if evaluations == 1 { "" } else { "s" },
            if evaluations == 1 { "is" } else { "are" },
        ));
    }
    parts.join("; ")
}

/// Record the runs in flight as draining (#628): if whatever sent the stop signal kills the
/// server before the drain ends, the next server puts them back in the queue instead of
/// recording them interrupted.
async fn mark_flying_draining(state: &AppState) {
    if state.config.read_only {
        return;
    }
    let flying: Vec<String> = state
        .runs
        .registry
        .iter()
        .filter(|r| r.status == run_model::RunStatus::Running)
        .map(|r| r.handle.clone())
        .collect();
    if let Err(e) =
        barca_service::serve::run_queue::mark_draining(&state.config.resolved.db_path, &flying)
            .await
    {
        barca_service::errln!("[barca] warning: could not mark the runs in flight draining: {e}");
    }
}

/// The drain, after the first stop signal (`first`). Stop starting runs and stop the scheduler
/// ([`AppState::draining`]); runs that are accepted meanwhile join the queue. Then wait until
/// every run task has ended, for at most the drain timeout. If the deadline passes first, stop
/// the runs still in flight and put them back in the queue ([`REQUEUE_REASON`]); if `again`
/// (the next stop signal) comes first, cancel them ([`SHUTDOWN_REASON`]). Either way wait, for
/// at most [`RUN_STOP_LIMIT`], until they have terminated their workers and recorded
/// themselves.
async fn drain_then_stop(
    state: &AppState,
    first: &str,
    again: impl std::future::Future<Output = &'static str>,
    budget: StopBudget,
) -> Stopped {
    let secs = state.config.resolved.drain_timeout_secs;
    // The runs in flight are marked draining on disk before the server says it is draining
    // (`GET /health`): whoever sees that and kills the server finds them requeued by the next
    // one, not recorded interrupted. They are marked again below, for a run that started in
    // between.
    mark_flying_draining(state).await;
    state.lifecycle.draining.cancel();
    state.runs.tasks.close();
    // The evaluations still queued end now: the next server could not start them.
    runs::end_queued_evaluations(state).await;
    if state.runs.writer_recorded.get().is_some()
        && let Err(e) = barca_service::liveness::record_stopped(
            &state.config.resolved.db_path,
            chrono::Utc::now().timestamp(),
        )
        .await
    {
        barca_service::errln!("[barca] could not record server stop: {e}");
    }
    mark_flying_draining(state).await;
    let in_flight = runs_in_flight(state);
    let waiting = runs_queued(state);
    let kept = if waiting > 0 {
        format!("; {} queued for the next start", runs(waiting))
    } else {
        String::new()
    };
    if in_flight > 0 {
        barca_service::errln!(
            "[barca] {first} received: draining — the queue is paused and new runs are queued \
             for the next start; waiting up to {secs}s for {} in flight (then {} back in the \
             queue; send {first} again to cancel {} now){kept}",
            runs(in_flight),
            if in_flight == 1 { "it goes" } else { "they go" },
            if in_flight == 1 { "it" } else { "them" },
        );
    } else {
        barca_service::errln!("[barca] {first} received: no run in flight{kept}; shutting down");
    }
    enum Stop {
        Requeue,
        Cancel(String),
    }
    tokio::pin!(again);
    let mut stop = tokio::select! {
        _ = state.runs.tasks.wait() => None,
        _ = tokio::time::sleep(std::time::Duration::from_secs(secs)) => Some(Stop::Requeue),
        name = &mut again => Some(Stop::Cancel(format!("{name} received again"))),
    };
    // Past the deadline the runs start no new step, and the steps they are running get
    // `budget.finish` to finish: a step that does is kept, and not computed again after the
    // restart (#951). It ends early when no run has a step running.
    let mut finishing = std::time::Duration::ZERO;
    if matches!(stop, Some(Stop::Requeue)) && !budget.finish.is_zero() {
        // Closed before the line is printed: whoever reads it finds no step starting.
        state
            .lifecycle
            .stop_starting
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if runs_in_flight(state) > 0 {
            barca_service::errln!(
                "[barca] the drain timeout ({secs}s) passed: no new step starts; waiting up to \
                 {}s for the steps running to finish",
                budget.finish.as_secs_f64(),
            );
        }
        let began = tokio::time::Instant::now();
        stop = tokio::select! {
            _ = state.runs.tasks.wait() => None,
            _ = tokio::time::sleep(budget.finish) => stop,
            _ = no_step_running(state) => stop,
            name = &mut again => Some(Stop::Cancel(format!("{name} received again"))),
        };
        finishing = began.elapsed();
    }
    let stopped = match stop {
        None => {
            if in_flight > 0 {
                barca_service::errln!("[barca] drained: every run finished; shutting down");
            }
            let queued = runs_queued(state);
            if queued > 0 {
                barca_service::errln!(
                    "[barca] {} wait in the queue for the next start",
                    runs(queued)
                );
            }
            return Stopped::Drained { queued };
        }
        Some(Stop::Requeue) => {
            let n = runs_in_flight(state);
            // An evaluation is not put back: the next server could not start it.
            let evaluations = evaluations_in_flight(state);
            barca_service::errln!(
                "[barca] the drain timeout ({secs}s) passed: {}",
                stopping_line(n - evaluations.min(n), evaluations)
            );
            state
                .runs
                .queue
                .requeue
                .store(true, std::sync::atomic::Ordering::SeqCst);
            state.lifecycle.cancel_reason.set(REQUEUE_REASON);
            n
        }
        Some(Stop::Cancel(why)) => {
            let n = runs_in_flight(state);
            if n > 0 {
                barca_service::errln!("[barca] {why}: cancelling {} ({SHUTDOWN_REASON})", runs(n));
            }
            state.lifecycle.cancel_reason.set(SHUTDOWN_REASON);
            n
        }
    };
    state.lifecycle.shutdown.cancel();
    let _ = tokio::time::timeout(
        budget.runs.saturating_sub(finishing),
        state.runs.tasks.wait(),
    )
    .await;
    let queued = runs_queued(state);
    if queued > 0 {
        barca_service::errln!(
            "[barca] {} wait in the queue for the next start",
            runs(queued)
        );
    }
    if state
        .runs
        .queue
        .requeue
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        Stopped::Requeued {
            requeued: stopped,
            queued,
        }
    } else if stopped > 0 {
        Stopped::Forced {
            cancelled: stopped,
            queued,
        }
    } else {
        Stopped::Drained { queued }
    }
}

/// The signals that stop the server: SIGINT (Ctrl-C) and SIGTERM (`docker stop`, `kill`,
/// systemd). Both do the same: the first starts the drain, the next one ends it.
///
/// A handler is installed for each. That matters for a server that is process 1 of a
/// container: the kernel delivers to process 1 only the signals it has a handler for, so
/// without one SIGTERM was discarded and `docker stop` waited out its timeout and killed
/// the server (#289).
///
/// SIGHUP and SIGQUIT keep their default action: they end the process at once (as process 1
/// they are discarded), and `nohup barca serve` keeps ignoring SIGHUP.
struct StopSignals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

impl StopSignals {
    fn install() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    /// Wait for the first of them and return its name.
    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The line of a drain past its timeout says what happens to an evaluation: it is
    /// cancelled, never put back in the queue.
    #[test]
    fn a_drain_past_its_timeout_says_an_evaluation_is_cancelled_not_put_back() {
        let only = stopping_line(0, 1);
        assert!(only.starts_with("cancelling 1 evaluation, which is not started again"));
        assert!(!only.contains("back in the queue"), "{only}");
        let both = stopping_line(2, 3);
        assert!(both.starts_with("stopping 2 runs and putting them back in the queue; they start"));
        assert!(both.ends_with(
            "; cancelling 3 evaluations, which are not started again (the given values are \
             kept only in this server's memory)"
        ));
        let runs_only = stopping_line(1, 0);
        assert!(
            runs_only.starts_with("stopping 1 run and putting it back in the queue; it starts")
        );
        assert!(!runs_only.contains("evaluation"));
    }

    #[test]
    fn only_a_writing_holder_of_the_lock_owns_the_recorded_queue() {
        // What `ServeLock::acquire` writes for each kind of server.
        assert!(writes("barca serve, pid 7 on host, http://127.0.0.1:8274"));
        assert!(!writes(&format!(
            "barca serve, pid 7 on host, http://127.0.0.1:8274{READ_ONLY_HOLDER}"
        )));
        // A holder whose file could not be read is named only `barca serve`: it may write.
        assert!(writes("barca serve"));
    }

    #[test]
    fn the_stop_budget_shrinks_with_a_short_drain_timeout() {
        // The default drain: 30 s + 10 s for runs + 2 s for connections.
        let default = StopBudget::of(30, false, false);
        assert_eq!(default.after_drain_secs(), 12);
        assert_eq!(default.grace_secs(), 42);
        // With a store, the last backup gets up to 30 s (+1).
        assert_eq!(StopBudget::of(30, true, false).grace_secs(), 73);
        // drain_timeout = 5 fits Docker's default 10 s: 5 + 2.5 + 1, rounded up.
        let short = StopBudget::of(5, false, false);
        assert_eq!(short.after_drain_secs(), 4);
        assert_eq!(short.grace_secs(), 9);
        assert_eq!(StopBudget::of(5, true, false).grace_secs(), 15);
        // 0 stops at once: 2 s for runs and 1 for connections.
        assert_eq!(StopBudget::of(0, false, false).grace_secs(), 3);
        // Telemetry adds its 3 s flush.
        assert_eq!(StopBudget::of(0, false, true).grace_secs(), 6);
        // Long drains keep the full budgets.
        assert_eq!(StopBudget::of(300, false, false).after_drain_secs(), 12);
    }

    #[test]
    fn the_steps_running_finish_within_the_runs_part_of_the_budget() {
        use std::time::Duration;
        let parts = |drain| {
            let b = StopBudget::of(drain, false, false);
            (b.finish, b.runs - b.finish)
        };
        // Half of the runs' part, so the grace period a supervisor gives is unchanged.
        let secs = Duration::from_secs;
        assert_eq!(parts(30), (secs(5), secs(5)));
        assert_eq!(
            parts(10),
            (Duration::from_millis(2500), Duration::from_millis(2500))
        );
        // The runs keep 2 s to stop, as at the smallest budget.
        assert_eq!(parts(6), (secs(1), secs(2)));
        assert_eq!(parts(5), (Duration::from_millis(500), secs(2)));
        assert_eq!(parts(4), (Duration::ZERO, secs(2)));
        assert_eq!(parts(0), (Duration::ZERO, secs(2)));
    }

    #[test]
    fn the_grace_line_names_the_supervisor_setting() {
        let line = StopBudget::of(5, false, false).grace_line(Supervisor::Container);
        assert_eq!(
            line,
            "[barca] stop grace: the container runtime must allow at least 9s between SIGTERM \
             and SIGKILL (drain timeout 5s + 4s for stopping runs and closing connections); set \
             docker stop -t or stop_grace_period (Docker's default is 10s)"
        );
        let line = StopBudget::of(30, true, true).grace_line(Supervisor::Systemd);
        assert!(line.contains("at least 76s"), "{line}");
        assert!(line.contains("TimeoutStopSec="), "{line}");
    }
}
