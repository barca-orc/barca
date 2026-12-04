use super::*;

pub(crate) const T: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// A machine whose answers are given.
#[derive(Clone)]
pub(crate) struct Fake {
    pub here: Here,
    pub process: Process,
    pub marker: Marker,
}

impl Observer for Fake {
    fn here(&self) -> Here {
        self.here.clone()
    }
    fn process(&self, _pid: i64) -> Process {
        self.process
    }
    fn marker(&self, _token: &str) -> Marker {
        self.marker.clone()
    }
}

/// A Linux reader in the owner's kernel and pid namespace.
fn here() -> Here {
    Here {
        boot: "boot-1".into(),
        machine: "machine-1".into(),
        host: "host-1".into(),
        pidns: "pid:[1]".into(),
        timens: "time:[1]".into(),
        handles: true,
    }
}

/// A run started by pid 7, started at tick 500, in `here()`, holding marker `T` on a
/// local disk.
pub(crate) fn identity() -> Identity {
    Identity {
        boot: "boot-1".into(),
        machine: "machine-1".into(),
        pidns: "pid:[1]".into(),
        timens: "time:[1]".into(),
        start: Some(500),
        fifo: Some(FifoId {
            token: T.into(),
            dev: 10,
            ino: 20,
            handle: Some("1:abcd".into()),
            fs: "fs-1".into(),
            local: true,
        }),
    }
}

/// The owner's marker as a reader on the owner's kernel sees it.
pub(crate) fn marker(reader: Option<bool>) -> Marker {
    Marker::Present {
        dev: 10,
        ino: 20,
        handle: Some("1:abcd".into()),
        reader,
        fs: "fs-1".into(),
        local: true,
    }
}

/// `marker(reader)` with one thing about it changed.
fn marker_but(reader: Option<bool>, change: impl Fn(&mut MarkerParts)) -> Marker {
    let mut parts = MarkerParts {
        dev: 10,
        ino: 20,
        handle: Some("1:abcd".into()),
        fs: "fs-1".into(),
        local: true,
    };
    change(&mut parts);
    Marker::Present {
        dev: parts.dev,
        ino: parts.ino,
        handle: parts.handle,
        reader,
        fs: parts.fs,
        local: parts.local,
    }
}

struct MarkerParts {
    dev: u64,
    ino: u64,
    handle: Option<String>,
    fs: String,
    local: bool,
}

fn fake(process: Process, marker: Marker) -> Fake {
    Fake {
        here: here(),
        process,
        marker,
    }
}

fn verdict(id: &Identity, on: &Fake) -> Owner {
    judge(Some(7), id, on)
}

const ABSENT: Process = Process::Absent;
const SAME: Process = Process::Present(Some(500));
const REUSED: Process = Process::Present(Some(900));

// ─── rule 1: the owner's kernel and pid namespace ─────────────────────────

#[test]
fn in_the_same_pid_namespace_the_process_table_decides() {
    let id = identity();
    // Whatever the marker says. A marker that is held although the process is gone has
    // another holder: on a macOS host, Docker Desktop's file sharing keeps a marker
    // open once a container has looked at it.
    for m in [
        marker(Some(false)),
        marker(Some(true)),
        marker(None),
        Marker::Missing,
    ] {
        assert_eq!(verdict(&id, &fake(ABSENT, m.clone())), Owner::Gone);
        // The pid belongs to a later process: in a container, the next pid 1.
        assert_eq!(verdict(&id, &fake(REUSED, m.clone())), Owner::Gone);
        assert_eq!(verdict(&id, &fake(SAME, m)), Owner::Alive);
    }
}

#[test]
fn machines_resumed_from_one_memory_snapshot_are_one_machine_to_this_rule() {
    // (e) The limit, pinned down so that it is not mistaken for a guarantee. Two
    // machines resumed from the same snapshot have the same boot id, pid namespace
    // numbers and processes. If the run's process is killed on one and they share the
    // project directory over a network mount, that one sees: no such process, and no
    // reader on a marker whose readers its own kernel counts. Every observation it can
    // make says gone, while the process lives on the other machine.
    let id = identity();
    let seen = marker_but(Some(false), |m| m.local = false);
    assert_eq!(verdict(&id, &fake(ABSENT, seen)), Owner::Gone);
}

#[test]
fn a_pid_whose_start_time_cannot_be_compared_does_not_decide() {
    let mut id = identity();
    let present = Process::Present(None);
    assert_eq!(
        verdict(&id, &fake(present, Marker::Missing)),
        Owner::Unknown
    );
    assert_eq!(
        verdict(&id, &fake(present, marker(Some(true)))),
        Owner::Alive
    );
    assert_eq!(
        verdict(&id, &fake(present, marker(Some(false)))),
        Owner::Gone
    );
    // A run that recorded no start time (macOS) is alive as far as its pid goes.
    id.start = None;
    assert_eq!(verdict(&id, &fake(REUSED, Marker::Missing)), Owner::Unknown);
    assert_eq!(verdict(&id, &fake(ABSENT, Marker::Missing)), Owner::Gone);
}

#[test]
fn unknown_time_namespaces_do_not_make_a_live_process_gone() {
    // Failure to read both time namespace identities does not prove that their
    // clock offsets match. A start-time mismatch must fall back to the marker.
    for (owner_time, reader_time) in [("", ""), ("", "time:[1]"), ("time:[1]", "")] {
        let mut id = identity();
        id.timens = owner_time.into();
        let mut on = fake(REUSED, marker(Some(true)));
        on.here.timens = reader_time.into();
        assert_eq!(verdict(&id, &on), Owner::Alive);
        on.marker = Marker::Missing;
        assert_eq!(verdict(&id, &on), Owner::Unknown);
        on.process = SAME;
        assert_eq!(verdict(&id, &on), Owner::Unknown);
    }
}

#[test]
fn a_missing_pid_is_gone_even_with_unknown_or_different_time_namespace() {
    for (owner_time, reader_time) in [("", ""), ("time:[1]", ""), ("time:[1]", "time:[2]")] {
        let mut id = identity();
        id.timens = owner_time.into();
        let mut on = fake(ABSENT, marker(Some(true)));
        on.here.timens = reader_time.into();
        assert_eq!(verdict(&id, &on), Owner::Gone);
    }
}

// ─── rule 2: the owner's kernel, another pid namespace ────────────────────

#[test]
fn in_another_pid_namespace_only_the_marker_can_decide() {
    // (d) Two containers on one kernel and one volume, or a container and its Linux
    // host. The pid means nothing here, whatever the lookup would say.
    for other in ["pid:[2]", ""] {
        for process in [ABSENT, SAME, REUSED] {
            let mut on = fake(process, marker(Some(true)));
            on.here.pidns = other.into();
            let id = identity();
            assert_eq!(verdict(&id, &on), Owner::Alive);
            on.marker = marker(Some(false));
            assert_eq!(verdict(&id, &on), Owner::Gone);
            on.marker = marker(None);
            assert_eq!(verdict(&id, &on), Owner::Unknown);
            on.marker = Marker::Missing;
            assert_eq!(verdict(&id, &on), Owner::Unknown);
        }
    }
    // A reader and a run that both failed to read their namespace are not thereby in
    // the same one.
    let mut unread = identity();
    unread.pidns = String::new();
    let mut on = fake(ABSENT, Marker::Missing);
    on.here.pidns = String::new();
    assert_eq!(verdict(&unread, &on), Owner::Unknown);
    // Another time namespace shows other start ticks: those ticks cannot be compared.
    let mut on = fake(REUSED, Marker::Missing);
    on.here.timens = "time:[2]".into();
    assert_eq!(verdict(&identity(), &on), Owner::Unknown);
}

#[test]
fn the_marker_counts_only_when_it_is_the_inode_the_owner_held() {
    let id = identity();
    let next_door = |marker: Marker| {
        let mut on = fake(ABSENT, marker);
        on.here.pidns = "pid:[2]".into();
        on
    };
    assert_eq!(verdict(&id, &next_door(marker(Some(false)))), Owner::Gone);
    // Another device, another inode number, another handle: another file.
    for other in [
        marker_but(Some(false), |m| m.dev = 11),
        marker_but(Some(false), |m| m.ino = 21),
        marker_but(Some(false), |m| m.handle = Some("1:ffff".into())),
        // No handle on the reader's side, even on a disk it calls local.
        marker_but(Some(false), |m| m.handle = None),
    ] {
        assert_eq!(verdict(&id, &next_door(other)), Owner::Unknown);
    }

    // An owner that had no handle either (Docker Desktop's bind mounts): on a system
    // with handles the same numbers are not proof...
    let mut bare = identity();
    bare.fifo.as_mut().unwrap().handle = None;
    let no_handle = marker_but(Some(false), |m| m.handle = None);
    assert_eq!(
        verdict(&bare, &next_door(no_handle.clone())),
        Owner::Unknown
    );
    // ...and on a system without them (macOS) they are, on a local disk only.
    let mut mac = next_door(no_handle);
    mac.here.handles = false;
    assert_eq!(verdict(&bare, &mac), Owner::Gone);
    mac.marker = marker_but(Some(false), |m| (m.handle, m.local) = (None, false));
    assert_eq!(verdict(&bare, &mac), Owner::Unknown);
    let mut network_owner = bare.clone();
    network_owner.fifo.as_mut().unwrap().local = false;
    mac.marker = marker_but(Some(false), |m| m.handle = None);
    assert_eq!(verdict(&network_owner, &mac), Owner::Unknown);
}

// ─── rule 3: another kernel ───────────────────────────────────────────────

/// A reader on another kernel: a later boot of the same machine unless changed.
fn after_reboot(process: Process, marker: Marker) -> Fake {
    let mut on = fake(process, marker);
    on.here.boot = "boot-2".into();
    on
}

#[test]
fn a_restarted_machine_sees_that_the_owners_kernel_is_gone() {
    // (a) The same machine, restarted, the project on its local disk. The device number
    // may have changed; filesystem, inode and handle have not, and nobody holds the
    // marker.
    let id = identity();
    let seen = marker_but(Some(false), |m| m.dev = 99);
    for process in [ABSENT, SAME, REUSED] {
        assert_eq!(
            verdict(&id, &after_reboot(process, seen.clone())),
            Owner::Gone
        );
    }
    // A container restarted with the machine has no machine id and a new host name:
    // neither is needed, the observation is the marker's.
    let mut container = after_reboot(ABSENT, seen.clone());
    container.here.machine = String::new();
    container.here.host = "5142bad76cd8".into();
    assert_eq!(verdict(&id, &container), Owner::Gone);
    // Each part of the observation is needed.
    for (what, other) in [
        ("somebody holds it", marker_but(Some(true), |_| {})),
        ("it could not be asked", marker_but(None, |_| {})),
        (
            "the reader's mount is not local",
            marker_but(Some(false), |m| m.local = false),
        ),
        (
            "another filesystem",
            marker_but(Some(false), |m| m.fs = "fs-2".into()),
        ),
        (
            "a filesystem with no id",
            marker_but(Some(false), |m| m.fs = String::new()),
        ),
        ("another inode", marker_but(Some(false), |m| m.ino = 21)),
        (
            "another handle",
            marker_but(Some(false), |m| m.handle = Some("1:ffff".into())),
        ),
        ("no handle", marker_but(Some(false), |m| m.handle = None)),
        ("no marker", Marker::Missing),
    ] {
        assert_eq!(
            verdict(&id, &after_reboot(ABSENT, other)),
            Owner::Unknown,
            "{what}"
        );
    }
    // The owner's own mount was not local, or it recorded no filesystem id.
    let mut shared = id.clone();
    shared.fifo.as_mut().unwrap().local = false;
    assert_eq!(
        verdict(&shared, &after_reboot(ABSENT, seen.clone())),
        Owner::Unknown
    );
    let mut unnamed = id.clone();
    unnamed.fifo.as_mut().unwrap().fs = String::new();
    let blank = marker_but(Some(false), |m| m.fs = String::new());
    assert_eq!(
        verdict(&unnamed, &after_reboot(ABSENT, blank)),
        Owner::Unknown
    );
    // Two machines that name themselves differently do not share a local disk.
    let mut other = after_reboot(ABSENT, seen);
    other.here.machine = "machine-2".into();
    assert_eq!(verdict(&id, &other), Owner::Unknown);
}

#[test]
fn who_the_reader_says_it_is_never_makes_a_run_gone() {
    // The review's attack. (b) Two virtual machines cloned from one image, with the
    // same machine id and host name, share the project over NFS or SMB; the owner is
    // alive on the other one. (c) A container started with its host's machine id and
    // host name on a bind mount of the project; either side has the live run. In each
    // the reader is "the same machine" by every name, its process table has no such
    // pid, and the marker has no reader on its kernel. None of that is an observation
    // of the owner.
    let id = identity();
    // (b), and (c) read from the container: the reader's mount is not a local disk.
    for seen in [
        marker_but(Some(false), |m| m.local = false),
        marker_but(Some(false), |m| (m.local, m.handle) = (false, None)),
        marker_but(Some(false), |m| {
            (m.local, m.dev, m.ino) = (false, 50, 33454)
        }),
        marker_but(Some(false), |m| (m.local, m.fs) = (false, String::new())),
    ] {
        for process in [ABSENT, REUSED, Process::Present(None)] {
            assert_eq!(
                verdict(&id, &after_reboot(process, seen.clone())),
                Owner::Unknown
            );
        }
    }
    // (b) seen from the owner's side of the clone pair, and (c) read from the host
    // while the run is in the container: the owner's mount was not local, whatever
    // the reader's is.
    let mut over_the_network = id.clone();
    over_the_network.fifo.as_mut().unwrap().local = false;
    for reader in [Some(false), Some(true), None] {
        let seen = marker_but(reader, |_| {});
        let on = after_reboot(ABSENT, seen);
        assert_eq!(verdict(&over_the_network, &on), Owner::Unknown);
    }
}

#[test]
fn a_directory_copied_to_another_machine_leaves_its_runs_running() {
    // (f) A project copied or restored from a backup, `running` row and all. The
    // marker is missing, or a regular file, or a new FIFO: another inode on another
    // filesystem, with nobody holding it.
    let id = identity();
    let not_a_fifo = Marker::Present {
        dev: 10,
        ino: 20,
        handle: None,
        reader: None,
        fs: String::new(),
        local: false,
    };
    for seen in [
        Marker::Missing,
        not_a_fifo,
        marker_but(Some(false), |m| (m.fs, m.ino) = ("fs-9".into(), 4711)),
        marker_but(Some(false), |m| m.fs = "fs-9".into()),
        marker_but(Some(false), |m| {
            (m.ino, m.handle) = (4711, Some("1:0001".into()))
        }),
    ] {
        let mut on = after_reboot(ABSENT, seen);
        assert_eq!(verdict(&id, &on), Owner::Unknown);
        on.here.machine = "machine-2".into();
        on.here.host = "host-2".into();
        assert_eq!(verdict(&id, &on), Owner::Unknown);
    }
}

#[test]
fn a_reader_or_a_run_that_cannot_name_its_kernel_knows_nothing() {
    let mut blind = fake(ABSENT, marker(Some(false)));
    blind.here.boot = String::new();
    assert_eq!(verdict(&identity(), &blind), Owner::Unknown);
    let mut anonymous = identity();
    anonymous.boot = String::new();
    assert_eq!(
        verdict(&anonymous, &fake(ABSENT, marker(Some(false)))),
        Owner::Unknown
    );
}

#[test]
fn an_owner_value_that_is_not_an_identity_is_unknown() {
    let on = fake(ABSENT, marker(Some(false)));
    for junk in ["", "{", "[]", "\"x\"", "{}", "{\"boot\":\"\"}"] {
        assert_eq!(judge_json(Some(7), junk, &on), Owner::Unknown, "{junk}");
        assert_eq!(token_of(junk), None);
    }
    let json = serde_json::to_string(&identity()).unwrap();
    assert_eq!(judge_json(Some(7), &json, &on), Owner::Gone);
    assert_eq!(token_of(&json).as_deref(), Some(T));
    // A token that is not one names no file.
    let mut odd = identity();
    odd.fifo.as_mut().unwrap().token = "../../etc/passwd".into();
    assert_eq!(token_of(&serde_json::to_string(&odd).unwrap()), None);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("metadata.db").display().to_string();
    assert_eq!(System::for_db(&db).marker("../x"), Marker::Missing);
}

// ─── the real marker ──────────────────────────────────────────────────────

fn db_in(dir: &tempfile::TempDir) -> String {
    dir.path().join("metadata.db").display().to_string()
}

/// Wait until `seen` holds. A child that another test is starting at this instant holds
/// a copy of every open file for the moment before it becomes its own program, so "the
/// last holder closed it" can lag by that moment.
pub(crate) fn eventually(what: &str, seen: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !seen() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Another process's marker in the directory of `db_path`: the returned file is that
/// process, alive until it is dropped.
pub(crate) fn other_process(db_path: &str) -> (FifoId, File) {
    hold_marker(&dir_for(db_path)).expect("a marker FIFO")
}

#[test]
fn a_marker_has_a_reader_while_its_owner_lives_and_none_afterwards() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_in(&dir);
    let system = System::for_db(&db);
    assert_eq!(system.marker(T), Marker::Missing);

    let (id, process) = other_process(&db);
    let seen = |want: bool| {
        matches!(
            system.marker(&id.token),
            Marker::Present { dev, ino, reader: Some(r), ref fs, local, .. }
                if dev == id.dev && ino == id.ino && r == want && *fs == id.fs && local == id.local
        )
    };
    assert!(seen(true));
    assert!(seen(true), "asking changes nothing");
    // The process ends: the kernel closes its files, which is all that happens here.
    drop(process);
    eventually("the marker has no reader", || seen(false));
    assert!(
        marker_path(&dir_for(&db), &id.token).exists(),
        "asking removes nothing"
    );
    // Something else under the marker's name answers nothing.
    let path = marker_path(&dir_for(&db), T);
    fs::write(&path, "a copy").unwrap();
    assert!(matches!(
        system.marker(T),
        Marker::Present {
            reader: None,
            local: false,
            ..
        }
    ));
}

#[test]
fn this_process_is_alive_to_itself_and_removes_its_marker_when_its_runs_end() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_in(&dir);
    let system = System::for_db(&db);
    let owner = claim(&db, "r1");
    assert_eq!(claim(&db, "r2"), owner, "one marker for the runs in flight");
    let pid = Some(i64::from(std::process::id()));
    assert_eq!(judge_json(pid, &owner, &system), Owner::Alive);
    let token = token_of(&owner).expect("a marker");
    let path = marker_path(&dir_for(&db), &token);
    assert!(path.exists());

    release(&db, "r1");
    assert!(path.exists(), "r2 is still going");
    release(&db, "r1");
    assert!(path.exists(), "releasing twice counts once");
    release(&db, "r2");
    assert!(!path.exists());
    assert_eq!(fs::read_dir(dir_for(&db)).unwrap().count(), 0);
    // The next run starts over.
    let again = claim(&db, "r3");
    assert_ne!(token_of(&again), Some(token));
    release(&db, "r3");
}

#[test]
fn sweep_removes_only_old_markers_that_no_running_row_names() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_in(&dir);
    let (named, _a) = other_process(&db);
    let (unnamed, b) = other_process(&db);
    let (live_unnamed, _c) = other_process(&db);
    drop(b);
    fs::write(dir_for(&db).join("notes.txt"), "not ours").unwrap();
    let names = || {
        let mut names: Vec<String> = fs::read_dir(dir_for(&db))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let all = names();
    assert_eq!(all.len(), 4);
    let keep = HashSet::from([named.token.clone()]);

    // Just created (a marker exists an instant before its row): nothing goes.
    sweep(&db, &keep, SystemTime::now());
    assert_eq!(names(), all);
    // Two hours on, the ones no running row names go, whether or not somebody holds
    // them (a holder with no running row has no run to protect).
    sweep(&db, &keep, SystemTime::now() + Duration::from_secs(7200));
    let mut want = vec![format!("{}.fifo", named.token), "notes.txt".to_string()];
    want.sort();
    assert_eq!(names(), want);
    let _ = (unnamed, live_unnamed);
}
