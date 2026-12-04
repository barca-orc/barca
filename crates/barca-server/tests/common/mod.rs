//! Shared by the integration tests of this crate (`mod common;` in each).

/// Move this test process out of the crate's source directory, once, into a directory of its
/// own under the build directory: the one the unit tests use (`test_support::leave_source_tree`
/// in `src/lib.rs`). `.barca` is created in the working directory whatever `db_path` says
/// (`barca_service::db::ensure_env_dirs`), and cargo runs a test binary in its package's
/// directory, so a test that executed a run or started the scheduler used to create
/// `crates/barca-server/.barca`. Every function here that builds a `ServeConfig` calls this
/// first, so no test reads the working directory before it has moved.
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
