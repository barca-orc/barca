//! Who is running a `running` run: the rows whose owner is gone (recorded `interrupted` as
//! a run starts), alive here ([`alive_running_runs`]) or unknowable from this machine
//! ([`crate::run_owner`] judges the owners).

use super::*;
#[cfg(test)]
use barca_model::process::local_host;
use barca_model::process::pid_alive;

/// The `running` runs whose process is known to be gone (killed, out of memory, power loss):
/// they will never record an outcome themselves.
///
/// A run that recorded who started it is judged by [`crate::run_owner::judge`], which says
/// "gone" only when this process can establish it, also in a container, where the pid is 1
/// on every start and the host name changes. When it cannot (a run on another machine, in
/// another container whose marker cannot be consulted, on the host of this container) the
/// run is not listed: it may be going.
///
/// A run that recorded nothing of the kind (an older barca) is judged as before: gone when
/// it was started on this host and its pid does not exist. Best effort: empty when nothing
/// can be read.
pub(super) async fn interrupted_runs(conn: &libsql::Connection, db_path: &str) -> Vec<String> {
    let on = crate::run_owner::System::for_db(db_path);
    interrupted_among(&running_runs(conn).await, &on, pid_alive)
}

/// A `running` row, as much of it as says who is running it and what.
#[derive(Debug, Clone)]
struct RunningRun {
    run_id: String,
    pid: Option<i64>,
    host: String,
    /// The `owner` column: empty on rows from older versions.
    owner: String,
    command: String,
    /// The `job` column: empty on rows from older versions.
    job: String,
}

async fn running_runs(conn: &libsql::Connection) -> Vec<RunningRun> {
    // A database this version has not migrated (history read from one an older barca wrote)
    // has no `owner` or `job` column yet. `idx_runs_status` serves the filter.
    let with_owner = "SELECT run_id, pid, COALESCE(host, ''), COALESCE(owner, ''), command, COALESCE(job, '') FROM runs WHERE status = 'running' ORDER BY id";
    let without = "SELECT run_id, pid, COALESCE(host, ''), '', command, '' FROM runs WHERE status = 'running' ORDER BY id";
    let mut rows = match conn.query(with_owner, ()).await {
        Ok(rows) => rows,
        Err(_) => match conn.query(without, ()).await {
            Ok(rows) => rows,
            Err(_) => return Vec::new(),
        },
    };
    let mut running = Vec::new();
    while let Ok(Some(row)) = rows.next().await {
        if let Ok(run_id) = row.get::<String>(0) {
            running.push(RunningRun {
                run_id,
                pid: row.get::<i64>(1).ok(),
                host: row.get::<String>(2).unwrap_or_default(),
                owner: row.get::<String>(3).unwrap_or_default(),
                command: row.get::<String>(4).unwrap_or_default(),
                job: row.get::<String>(5).unwrap_or_default(),
            });
        }
    }
    running
}

/// [`interrupted_runs`] with what it asks of the machine passed in.
fn interrupted_among(
    running: &[RunningRun],
    on: &dyn crate::run_owner::Observer,
    pid_alive: impl Fn(i64) -> bool,
) -> Vec<String> {
    use crate::run_owner::{Owner, judge_json};
    let this_host = on.here().host;
    running
        .iter()
        .filter(|run| {
            if run.owner.is_empty() {
                let on_this_host = !this_host.is_empty() && run.host == this_host;
                on_this_host && run.pid.is_some_and(|pid| !pid_alive(pid))
            } else {
                judge_json(run.pid, &run.owner, on) == Owner::Gone
            }
        })
        .map(|run| run.run_id.clone())
        .collect()
}

/// Record [`interrupted_runs`] as `interrupted`. Their `finished_at` and `elapsed_seconds`
/// stay NULL, since nobody saw them end. Only a run does this (it writes anyway, and with
/// shared state pushes what it wrote); reading history reports the same status without
/// writing it (see [`get_recent_runs`]). Both go by the same rule: a run is recorded as
/// interrupted only by a process that has established that its owner is gone.
///
/// Afterwards the markers that no `running` row names any more are removed
/// ([`crate::run_owner::sweep`]).
pub(super) async fn mark_interrupted_runs(conn: &libsql::Connection, db_path: &str) {
    for run_id in interrupted_runs(conn, db_path).await {
        conn.execute(
            "UPDATE runs SET status = 'interrupted' WHERE run_id = ?1 AND status = 'running'",
            [run_id],
        )
        .await
        .ok();
    }
    let named = running_runs(conn)
        .await
        .iter()
        .filter_map(|run| crate::run_owner::token_of(&run.owner))
        .collect();
    crate::run_owner::sweep(db_path, &named, SystemTime::now());
}

/// The `running` runs whose owner is not known to be gone: in progress, here or elsewhere, or
/// unknowable (see [`interrupted_runs`]). Best effort: empty when nothing can be read.
pub async fn live_runs(conn: &libsql::Connection, db_path: &str) -> Vec<String> {
    let running = running_runs(conn).await;
    let gone: std::collections::HashSet<String> = interrupted_among(
        &running,
        &crate::run_owner::System::for_db(db_path),
        pid_alive,
    )
    .into_iter()
    .collect();
    running
        .into_iter()
        .map(|run| run.run_id)
        .filter(|id| !gone.contains(id))
        .collect()
}

/// Every run recorded as `running`, oldest first, whoever owns it: what `barca history
/// --reconcile all` goes through (#1082). Best effort: empty when nothing can be read.
pub async fn running_run_ids(db_path: &str) -> Vec<String> {
    let _g = db_guard_for(db_path).await;
    let Ok((_db, conn)) = open_conn(db_path).await else {
        return Vec::new();
    };
    running_runs(&conn)
        .await
        .into_iter()
        .map(|run| run.run_id)
        .collect()
}

/// The `running` runs whose owner this process can see is alive: on this machine, a process
/// that exists. A run whose owner cannot be judged from here (another machine, an older row
/// from another host) is not listed: unlike [`live_runs`], which keeps those, this is for a
/// refusal that must not hold forever because of a row nobody will finish (`barca state
/// reset`, and the scheduler's skip of a node a CLI run covers). Best effort: empty when
/// nothing can be read.
pub async fn runs_alive_here(conn: &libsql::Connection, db_path: &str) -> Vec<String> {
    alive_here(running_runs(conn).await, db_path)
        .into_iter()
        .map(|run| run.run_id)
        .collect()
}

/// The rows of `running` whose owner this process can see is alive (see [`runs_alive_here`]).
fn alive_here(running: Vec<RunningRun>, db_path: &str) -> Vec<RunningRun> {
    use crate::run_owner::{Owner, judge_json};
    let on = crate::run_owner::System::for_db(db_path);
    let this_host = crate::run_owner::Observer::here(&on).host;
    running
        .into_iter()
        .filter(|run| {
            if run.owner.is_empty() {
                !this_host.is_empty()
                    && run.host == this_host
                    && run.pid.is_some_and(|pid| pid > 0 && pid_alive(pid))
            } else {
                judge_json(run.pid, &run.owner, &on) == Owner::Alive
            }
        })
        .collect()
}

/// A `running` run of another process whose owner is alive, and what it runs: see
/// [`alive_running_runs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliveRun {
    pub run_id: String,
    /// `get` or `run`.
    pub command: String,
    /// The canonical job id (`all`, or the resolved node ids joined by `,`); empty when the
    /// run was started by a barca that wrote it only at the end.
    pub job: String,
}

/// The `running` runs of other processes whose owner this process can see is alive
/// ([`runs_alive_here`]), oldest first: a `barca get` or `barca run` in progress on this
/// machine. `barca serve` skips a tick of a node one of them covers (#479).
///
/// This process's own rows are left out: the server knows its runs from memory, and a row of
/// its own left `running` (its outcome could not be written) must not hold a schedule back.
/// A row whose owner cannot be judged from here (another machine's, restored from a backup)
/// is left out too, so it never holds a schedule back for ever. One query of the `running`
/// rows (`idx_runs_status`); best effort: empty when nothing can be read.
pub async fn alive_running_runs(db_path: &str) -> Vec<AliveRun> {
    alive_running_runs_in(db_path, db_path).await
}

/// [`alive_running_runs`], with the `running` rows read from `read_path`: a snapshot of the
/// metadata database at `db_path` ([`DbSnapshot`]), so a polled reader (`GET /state`) never
/// opens the real one. The owners are judged against `db_path`'s marker directory.
pub async fn alive_running_runs_in(read_path: &str, db_path: &str) -> Vec<AliveRun> {
    let running = {
        let _g = db_guard_for(db_path).await;
        let Ok((_db, conn)) = open_conn(read_path).await else {
            return Vec::new();
        };
        running_runs(&conn).await
    };
    let others = running
        .into_iter()
        .filter(|run| !crate::run_owner::is_this_process(run.pid, &run.host, &run.owner))
        .collect();
    alive_here(others, db_path)
        .into_iter()
        .map(|run| AliveRun {
            run_id: run.run_id,
            command: run.command,
            job: run.job,
        })
        .collect()
}

#[cfg(test)]
mod tests;
