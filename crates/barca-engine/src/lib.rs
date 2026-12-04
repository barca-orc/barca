//! The engine layer of barca (#905): plan in, results out. The coordinator's ready queue, the
//! worker pool and its I/O loop, the wire tables, batched calls, measured cost, dataset sinks
//! and the trace context each step carries. It depends on `barca-model`, `barca-compile` (the
//! plan) and `barca-proc` (processes and the socket protocol); never on the Python frontend (a
//! batched step's labels are evaluated by a function its caller hands it, `batch::Labels`) or
//! the metadata database. `barca-run` drives it.
//!
//! The coordinator schedules work it does not read (#1205): it asks an item's work for its
//! weight, retry budget and backoff through [`coordinator::Schedulable`] and carries the rest
//! (`coordinator::ItemSpec`: the step's invocation, which is a runtime name and content no
//! code here reads, its sinks, a sensor's last output) to `step_json` and the worker pool,
//! which build what a Python worker is sent.

// Everything barca prints goes through `term` (`outln!` / `errln!`), which cannot panic.
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

pub mod batch;
#[doc(hidden)]
pub mod coordinator;
#[doc(hidden)]
pub mod cost;
#[doc(hidden)]
pub mod dataset_sinks;
pub mod interrupt;
#[doc(hidden)]
pub mod io_loop;
#[doc(hidden)]
pub mod observation;
#[doc(hidden)]
pub mod result_journal;
#[doc(hidden)]
pub mod run_host;
mod step_json;
#[doc(hidden)]
pub mod step_trace;
#[doc(hidden)]
pub mod wire;

/// Move this test process out of the crate's source directory, once, into a directory of its
/// own under the build directory. A step batch's result journal is created under `.barca/staging` of the working
/// directory (`result_journal`), so a test that assigned steps used to create
/// `crates/barca-engine/.barca`.
/// Cargo runs a test binary in its package's directory, so a test that gets there calls this
/// first; it reads nothing relative to the working directory afterwards.
#[cfg(test)]
pub(crate) fn leave_source_tree() {
    static LEFT: std::sync::Once = std::sync::Once::new();
    LEFT.call_once(|| {
        // `<target>/<profile>/deps/<test binary>`: beside `deps`, removed with the build.
        let dir = std::env::current_exe()
            .ok()
            .and_then(|exe| Some(exe.parent()?.parent()?.join("barca-engine-test-cwd")))
            .unwrap_or_else(|| std::env::temp_dir().join("barca-engine-test-cwd"));
        std::fs::create_dir_all(&dir).expect("a working directory for the tests");
        std::env::set_current_dir(&dir).expect("the tests' working directory");
    });
}
