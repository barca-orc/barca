//! `barca-store`: the storage layer (#1056, C6). What is kept on disk, in the artifact store and
//! in the tables one feature owns: artifact transfer (`transfer`, `store_sync`,
//! `verified_copies`), what the store and this machine hold at a path (`store_inspect`), the
//! cache limit and what `.barca/` may drop (`gc`), metadata backups (`backup`), a server's
//! ledger and the reader a cache decision asks (`ledger`), pinned inputs (`pins`), pauses
//! (`pauses`) and the run queue's rows (`run_queue`).
//!
//! With them, the leaf types every layer above shares: the result types a run and a plan return
//! (`results`), the error envelope and the API version (`envelope`), text formatted one way
//! (`text`) and the HTTPS client (`http`). They are here and not in `barca-model` because they
//! name the graph's and the plan's types and the HTTP client.
//!
//! It sits above `barca-db` and `barca-proc` and never names `barca-engine`: a helper is started
//! through `barca_proc::helper_proc`. Its modules are in rows (`layering_tests.rs`).

// Everything barca prints goes through `term` (`outln!` / `errln!`), which cannot panic.
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

pub mod backup;
#[doc(hidden)]
pub mod bit_positions;
#[doc(hidden)]
pub mod digest_slots;
pub mod envelope;
pub mod gc;
pub mod http;
#[cfg(test)]
mod layering_tests;
pub mod ledger;
pub mod mirror_packs;
pub mod pauses;
pub mod pins;
#[doc(hidden)]
pub mod poll_replay;
pub mod results;
#[doc(hidden)]
pub mod run_outputs;
pub mod run_queue;
#[doc(hidden)]
pub mod sorted_tokens;
#[doc(hidden)]
pub mod source_domain;
#[doc(hidden)]
pub mod source_index;
#[doc(hidden)]
pub mod store_inspect;
#[doc(hidden)]
pub mod store_sync;
pub mod text;
#[doc(hidden)]
pub mod text_slots;
pub mod transfer;
#[doc(hidden)]
pub mod verified_copies;

/// Move this test process out of the crate's source directory, once, into a directory of its
/// own under the build directory. `.barca` is created in the working directory whatever `db_path` says
/// (`barca_model::layout::ensure_env_dirs`), so a test that opened metadata through
/// `barca_db::open::open_metadata` used to create `crates/barca-store/.barca`.
/// Cargo runs a test binary in its package's directory, so a test that gets there calls this
/// first; it reads nothing relative to the working directory afterwards.
#[cfg(test)]
pub(crate) fn leave_source_tree() {
    static LEFT: std::sync::Once = std::sync::Once::new();
    LEFT.call_once(|| {
        // `<target>/<profile>/deps/<test binary>`: beside `deps`, removed with the build.
        let dir = std::env::current_exe()
            .ok()
            .and_then(|exe| Some(exe.parent()?.parent()?.join("barca-store-test-cwd")))
            .unwrap_or_else(|| std::env::temp_dir().join("barca-store-test-cwd"));
        std::fs::create_dir_all(&dir).expect("a working directory for the tests");
        std::env::set_current_dir(&dir).expect("the tests' working directory");
    });
}
