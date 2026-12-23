# Artifact upload receipts

Specification version: 5. Status: implemented. Version 5 (#1323) uploads the results earlier
runs left pending beside the next run's steps instead of ahead of them, and records a retried
upload only while the pending row is still the retrying run's ("Earlier pending uploads"). Version 4 (0.49.0, #1006) records a step when it is
computed instead of when its upload is confirmed. This boundary covers atomic producer
publication, upload source ownership, and confirmed receipt persistence. It preserves the
existing computation-hash artifact paths and sensor content identities. It does not define
immutable historical objects or isolation of concurrent readers of the shared local path.

Conformance: [earlier pending uploads beside a run](../../python/tests/test_pending_uploads_beside_runs.py),
[with a server, beside the run that holds them](../../python/tests/test_server_ledger_held_uploads.py),
[the claim of pending uploads](../../crates/barca-db/src/pending_uploads.rs),
[a killed run keeps its computed steps](../../python/tests/test_drain_keeps_computed_steps.py),
[the ledger reports confirmed results only](../../crates/barca-store/src/ledger.rs),
[controlled CLI overlap, primitive storage and cleanup tests](../../python/tests/test_upload_snapshot_receipts.py),
[transfer lifecycle tests](../../python/tests/test_remote_cancel.py),
[drain/requeue with an upload in flight](../../python/tests/test_drain_keeps_computed_steps.py),
[transfer confirmation tests](../../crates/barca-store/src/transfer/tests.rs), and
[checkpoint/terminal persistence](../../crates/barca-run/src/persist.rs).

## Successful uploads

A successful receipt's SHA-256 and byte count describe the exact bytes uploaded by that
request. An atomic replacement of the reusable local artifact path, before the helper opens
its source or after the SDK copies it, cannot change those bytes or the receipt.

For remote-backed plan steps the serializer pins its completed staging file **before**
renaming that file to the reusable artifact path. It sends the private `upload_snapshot`
source alongside the ordinary artifact reference. The coordinator selects the remote
location from the ordinary artifact path and uploads from the snapshot. The snapshot is
never a persisted artifact identity or a public output field. Parallel branches stay local
and do not create upload snapshots.

Pinning uses a hard link where possible. When linking is unavailable, including different
filesystems, it copies the still-owned serializer staging file. This adds one artifact-sized
copy on that path. Same-filesystem pinning uses no additional data copy; replacing a shared
artifact retains the earlier inode until its pending upload is confirmed or abandoned.

The helper also pins the request source for SDKs that reopen filenames. Upload and receipt
hashing/size observation use that one stable snapshot, not the producer's live pathname.
Legacy/unversioned callers lacking a producer snapshot get a truthful receipt for the bytes
opened by the helper, but cannot obtain the earlier producer-ownership guarantee.

## Lifetime and persistence

Snapshots live in a coordinator-PID staging directory under `.barca/staging`, with a unique
run prefix. Confirmation removes the producer snapshot after handing its receipt to the
recorder. The run guard removes its remaining snapshots on cancellation, failure and normal
exit, after workers and the transfer owner are finished. It removes only its own prefix;
another server run may not have serialized anything yet, so an empty live-PID directory is
retained. The existing dead-PID staging cleanup removes it on a later worker startup.

The transfer helper removes its run's snapshots on SIGTERM, socket closure and coordinator
lifeline EOF. Its existing staged-file registry cleans SDK stages on shutdown. If both
coordinator and helper are killed outright, the next worker's dead-PID cleanup is the crash
backstop.

**Computed, then confirmed (version 4, #1006).** When a remote-backed plan step finishes and
its upload is queued, the coordinator's recorder writes, in this order, a `pending_uploads`
row for the store location (`error`: `the upload has not been confirmed yet`, the run's id,
the reusable local artifact path) and the step's checkpoint materialization row at the store
location with the producer's digest. The successful receipt deletes the pending row and fills
a missing `output_hash`. Each receipt is settled once: the recorder counts the ones it
wrote, and the end of the run settles those after them, so one the recorder had not written
is not lost and the others are not written twice (#1192). An unconfirmed or abandoned upload supplies no receipt:
its pending row stays, replaced at the end of the run by the failure's or the cancellation's
error as described next (#390, #1002). A sensor poll whose bytes the store already holds
(#554) uploads nothing and is recorded with no pending row.

- A run killed outright leaves its computed steps recorded and their uploads pending. The
  next command that opens the store takes the steps as cache hits and uploads them from the
  reusable local path beside its own work ("Earlier pending uploads").
- A pending row with that `error` whose run is alive on this machine (its owner process
  exists) is an upload in flight: no other command retries it, counts it in its `uploads`
  report or starts the transfer helper for it (`pending_uploads::retryable`). The run that
  owns it, and a requeued run with the same id, do.
- A reader that needs the store to hold an object treats any pending row as "not known to be
  there": the sensor shortcut of #554, a laptop's held ledger post, cache eviction, and a
  server's `POST /ledger/lookup`, which answers `exists: false` for a result whose upload is
  pending.

A request that failed after its step succeeded (#390) does not fail the step. The terminal
ledger records the success row at the store location with the worker's producer digest, and the
upload is kept in the `pending_uploads` table (see [metadata-schema.md](metadata-schema.md)).

A request abandoned because the run was cancelled after its step succeeded (#1002) is treated
the same way, whoever cancelled: one cancelled-run path handles every cancellation, and the
conformance exercises a user's Ctrl-C to a CLI run and a server's drain deadline that requeues
the run. The step is computed;
only its publication is unfinished. When its reusable local artifact path is a file, the
terminal ledger of the cancelled run records its success row at the store location with the
worker's producer digest, and the pending row's `error` is `the run was cancelled before the
upload was confirmed`. The pending row is written before the materialization row. A step whose
function was interrupted has no artifact and is not recorded. A requeued server run, or the
next command, takes the step as a cache hit and retries the pending upload beside its own work
("Earlier pending uploads").
The run's upload snapshots are still removed on cancellation: the retry does not need them.
The retry re-uploads the reusable local artifact path; a confirmed retry removes the pending
row and fills a missing `output_hash` from its
receipt. A retry has no producer snapshot: a later refresh of the same path between the failure
and the retry is uploaded instead, the same read-isolation limit described below.

Checkpoint and terminal materializations preserve the sensor's worker-reported semantic
content hash. Ordinary asset rows use the confirmed upload digest as their output-hash
fallback. No hash/path format changes, new flags, configuration or output keys are introduced.

## Earlier pending uploads

Version 5 (#1323). A pending row that is not an upload in flight by a live run (above) is an
earlier pending upload: a failed one, an abandoned one, or one of a run that was killed.

**No step waits for one.** A run that opens the store with earlier pending uploads on this
host checks the store as before (within the startup check's limit), then takes them and
starts its workers. Up to version 4 it uploaded them and awaited every reply first, with no
limit: a slow store held the run, and on a server every run, for as long as the backlog took.

**Taking is a claim.** In one transaction the run rewrites each such row to `error`: `the
upload has not been confirmed yet` and `run_id`: its own (`pending_uploads::claim`). The row
is then an upload in flight by a live run, so the rules above apply: no other command on the
machine, and no other run of the same server, retries it, counts it in its `uploads` report
(or its dry run's) or starts a transfer helper for it. The same pending row is therefore
uploaded by one run at a time. That is a statement about rows, not about store locations: a
second run that computes the result of a claimed row again uploads to the same location
beside the claiming run ("Replaced while in flight" below). If the claiming run is killed,
its rows are those of a run that is not alive and the next command claims them. A row whose local file is gone, or whose store location is not in
the configured store, is dropped at the claim as before.

**One helper.** The claimed uploads are queued on the run's own transfer helper when its step
recorder is up; a run still starts at most one helper. Each request carries `earlier: true`
([worker-protocol.md](worker-protocol.md)). The helper keeps large earlier uploads in a queue
of their own, `max(1, transfer_concurrency / 2)` at a time, so they are never ahead of a
fetch or an upload of the run in the queue of `transfer_concurrency`. Small earlier uploads
(up to 8 MiB) share the small-upload queue with the run's, in arrival order. The
coordinator sends one upload per store location at a time, in the order queued: when the run
computes a location again while its earlier upload is in flight (a sensor poll, a refresh),
the run's upload follows it and the store ends with the run's bytes. That earlier upload's
answer is then ignored; the run's own receipt settles the row. The order holds within one
run's helper, not across runs.

**Settled like the run's own, if the row still is the run's.** A confirmation is handed to
the step recorder as it arrives. It deletes the pending row, filling a missing `output_hash`,
only where the row still has the claiming run's `run_id` and the in-flight `error`
(`Settled::Retried`).

**Replaced while in flight.** Where the row is another run's, or gone, another run computed
the result again after the claim and recorded or uploaded it: the confirmed bytes are the
earlier copy, and the two uploads to that location were not ordered. The claiming run then
records nothing as uploaded. It writes the row back with `error`: `another run computed this
result again while its earlier copy was being uploaded; the store may hold the earlier copy`,
does not count the result among the ones it uploaded, warns, and does not post the laptop
runs it held. A run's confirmation of a step it computed leaves a row with that `error` in
place. The row is not in flight: `barca status` shows the node `unsynced`, the `uploads`
report counts it, and the next command claims it and uploads the reusable local path, which
holds what was computed last. Conformance:
`test_an_earlier_copy_uploaded_after_another_run_computed_the_result_is_not_recorded`.

**What the end of the run waits for.** When the steps are done the run
waits for every upload it queued, earlier ones included, each attempt within
`transfer_timeout`; the whole wait has no limit. It says how many of the uploads are earlier
ones and, on the progress interval, how many and how many bytes are confirmed; the first
line's count and size are of the uploads with no answer yet. An earlier
upload that fails again keeps its row with the new error. When the run is cancelled, each
earlier upload the store had not confirmed keeps its row with `error`: `the run was cancelled
before the upload was confirmed`, and a warning counts them. A run whose step failed waits
for its own uploads and not for the earlier ones: each earlier upload without an answer at
that moment keeps its row with `error`: `the run failed and did not wait for the upload to be
confirmed`, the same warning counts them, and the helper is stopped at the end of the run
without waiting for them. In all three cases the row is no longer
in flight and the next command claims it. `attempts` rises by one when a row is recorded
with an answer or released this way, not when an upload is queued (a row written as in
flight) or claimed. The run's `uploads` report counts what is left as
before. With a server, the laptop runs those results held back are posted to its ledger when
the claiming run has settled them, before that run's own post (the results of nodes the run
plans go first; next paragraph).

**A command that needs an object** uploads it and waits for it, and for nothing else, each
attempt within `transfer_timeout`, printing what it waits for on the progress interval.
`barca get -o url`, which signs only stored objects, does so for the earlier pending uploads
of the node it returns: its run claims those rows and no others
(`ResolvedConfig::returned_uploads_only`), uploads them after the claim and before its
workers start, and leaves every other row as it was for the next command. A row a live run
holds is not taken, whether its upload is in flight there or has already failed there (the
holder settles its rows when it ends): the command exits 3 naming that run, and says to
retry when it has ended. A result whose upload fails in that command's own run is uploaded
once more before signing; those rows are claimed under an id no live run has, so the
identity check above applies, but a run that starts meanwhile may claim and upload the same
row too. A run with a server configured does so,
after the claim and before its workers start, for the claimed uploads of the nodes its plan
contains: the server's ledger decides that run's cache hits and reports a result only once
its upload is confirmed, so the run would otherwise compute those results again. It then
posts the laptop runs they held back, and uploads the rest of what it claimed beside its
steps as above.

**With a server, a run waits for the planned results another run holds.** The claim leaves
out the rows a live run holds, so a run that planned a node whose row another run had claimed
could not upload it, found no ledger hit and computed the result again, beside the upload of
the earlier copy. Before it opens the store, a run with a server configured waits for the
rows a live run on this host holds that are of nodes its plan contains and that either a
held post of this host carries or the run itself refreshes. No other row is waited for: not
the rest of the holder's backlog, and not a step the holder computed itself, whose run is
posted when the holder ends. It prints `[barca] waiting for pending uploads to <store>: <n>
pending results this run plans, held by run <id> on this machine`, and the same after
`[barca] still waiting for pending uploads to <store> (<secs>s):` on the progress interval.
The wait ends when no such row is held:

- The rows the holder uploaded are gone. The laptop runs they held back are posted by
  whichever of the two runs gets there first, and the waiting run asks the ledger again
  about what it had answered `exists: false`; its steps are then hits.
- The rows the holder released (it was cancelled, it failed, or it was killed and is no
  longer alive) are claimed and uploaded by the waiting run, as in the paragraph above.

It gives up when the holding runs have settled no row at all for `transfer_timeout`, the
limit of one upload attempt (any row they hold counts, since the awaited ones may be behind
others in the holder's queue). The run then warns, `[barca] warning: no longer waiting for
<n> pending results this run plans, held by run <id> on this machine: nothing was confirmed
for <secs>s (transfer_timeout); what the server does not have is computed again`, and goes
on: "Replaced while in flight" applies to what it computes again. A cancelled wait ends the
run as cancelled. A run without a server does not wait: this machine's own record is its
cache, and a pending result is a hit there.

**Held posts and a result computed again.** A held post names the digest of the copy its run
computed. Two rules keep it from naming a copy the store will not hold:

- A run with `--refresh` takes the steps of the pending rows in its refresh scope out of
  this host's held posts before it tells the server of the refresh; a post with no step
  left is removed. The server revokes the earlier results of those nodes for the refresh, so
  a held post that arrived afterwards would record the earlier copy as computed since, and
  the copy the run computes, at the same store location, would be the one the ledger does
  not hold. The pending row stays and its object is uploaded as before.
- When a held post is about to be sent, a step whose store location has a later successful
  row of another run of this host with another digest is taken out of it (`[barca] run <id>:
  <step ids> left out of its post to the server: it was computed again since with other
  bytes, and the store holds the later copy`), and a post with no step left is removed.
  Before this the server refused such a post on every later command (`the object at <path>
  has digest <a>, the post says <b>`), with nothing that cleared it. The later run's own
  post carries the result.

Known limits: the end of a claiming run whose steps succeeded waits for the whole backlog, so
that run stays `running` until the store has answered for each upload; two runs can upload to
one store location at once, and the earlier bytes can land last ("Replaced while in flight"
says what is recorded then): without a server, or for a step the holding run computed itself,
or when the wait above gave up. Until the next command on this host uploads the current
file, the store holds the earlier bytes at that location. A second machine that fetches the
result then gets the value in the store, exit 0, with `[barca] warning: <node>: the copy at
<path> is not the one this result was recorded with (another run overwrote it, or it was
changed). Using it. Recompute with --refresh <node>.` when the digest the server recorded is
the later one. A run that waits for a result another run holds waits for that row only, but a
held post is sent once none of its results is pending: when it also carries a result of a
node the waiting run does not plan, still pending, the post stays held and the planned
result is computed again (from the code; not run). A row the store refuses every time is
retried by every claim, with no limit. A backlog of small earlier uploads is
ahead of the run's own small uploads; nothing uploads pending results while no command or
server run opens the store.

## Concurrent readers remain a separate boundary

The controlled overlap also demonstrates a distinct read-isolation defect: A serializes `11`,
B atomically installs `222` at the same local computation-hash path, and A's later
`final_output` read can return `222` even while A's upload and confirmed row correctly
identify `11`. This specification and its receipt fix do not claim to repair that read.
A second event-controlled CLI probe uses a pandas-parquet sensor and a Polars consumer.
A uploads a frame holding `11`; its consumer waits at `consume-input` before deserialization.
B replaces the shared local parquet with a frame holding `222`, while B's upload waits at
`upload-open`. Releasing A makes its consumer read `222`, although A's sensor uploaded `11`.
The different frame readers ensure this exercises a real disk read, not the worker's LRU.
The probe used unchanged source, bounded events and joined processes, and removed its
throwaway project. This is an observed downstream read-isolation defect.

Consumers reading the reusable path require a separate ownership design; historical remote objects may also be overwritten by later refreshes.
