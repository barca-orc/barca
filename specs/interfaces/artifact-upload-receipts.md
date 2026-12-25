# Artifact upload receipts

Specification version: 9. Status: implemented. Version 9 (#1364) moves an awaited row of a
step the holding run computed itself as well, and answers a `get -o url` with a server from
this host's record of the result it waited for ("Earlier pending uploads"). Version 8
(#1364) has the run that holds
rows another command waits for upload those next ("Earlier pending uploads"). Version 7
(#1371) restarts the limit of a
wait for another run's rows the first time an awaited row changes holder ("Earlier pending
uploads"). Version 6 (#1364) has a run give back the rows
it claimed to upload beside its steps before it waits for another run's, and restarts the
limit of that wait only on progress towards the awaited rows ("Earlier pending uploads").
Version 5 (#1323) uploads the results earlier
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

**Awaited rows go next (version 8, #1364).** A command that waits for rows a live run holds
("Before a run that asks a server's ledger" below) writes the time into `awaited_at` of each
such row (`pending_uploads::ask_first`: only a row whose `error` is the in-flight marker,
and only once), and again for a row it sees held by another run than when it asked. A run
with a store, while its helper has an upload without an answer, reads its awaited rows every
500 ms (`pending_uploads::asked_first`: the rows it claimed from earlier runs and, from
version 9, the steps it computed and is still uploading) and sends its helper `first` with
their store locations ([worker-protocol.md](worker-protocol.md)). It names every row
awaited at that look; the helper moves an upload once. A run whose helper has answered
every upload reads nothing: the task waits until an upload is queued, and a run without a
store has no such task. The helper serves
each such upload that no thread has started on threads of their own, 4 at a time, ahead of
the queues of large uploads and of the small-upload queue and its budget of bytes, and in
addition to their limits (a process: up to 68 small uploads at once and 160 MiB of them; up
to 10 large uploads at once); the thread
whose turn comes later finds the request taken, so the object is uploaded once and gets one
reply. An upload that has started is not sent again, and one waiting behind another upload
to the same store location has not been sent to the helper and is not moved. The mark stays
when another run claims the row, so the run that takes a dead holder's rows over finds them
awaited at its first look; it goes with the row, and `RecordPending` clears it when a run
records the location again (the waiting command marks a row again only when another run
holds it, so a row its holder computes again while it is awaited goes in its turn). It is
never cleared when the waiting command stops waiting: a
row stays ahead of the others for no one. Up to version 7 the holder was not told, and the
wait lasted as long as its queue in front of the awaited rows; in version 8 only a run that
had queued earlier uploads looked, and only those were moved, so a `get -o url` that waited
for a step the holding run had computed waited behind the uploads that run had queued
before it. A holding run of an earlier release does not move what it does not know: the
command waits for that run's queue, as before.

Conformance: `test_the_run_that_holds_a_backlog_uploads_first_what_another_command_waits_for`
(320 rows of one run ahead of the three a command needs, each upload 2 s: the command had its
hits after 2.7 s with 257 rows still held, and after 12.3 s with none held in version 7),
`test_the_run_uploads_first_a_step_it_computed_that_another_command_waits_for` and
`test_get_o_url_of_a_step_the_holding_run_computed_does_not_wait_for_its_backlog` (a step
the run computed behind 320 of its own uploads, each 2 s: `get -o url` printed the link
after 3.2 to 3.4 s with 191 rows still held, and after 10.1 s with none held in version 8),
`TestEarlierUploads::test_an_upload_asked_for_first_goes_ahead_of_the_ones_queued_before_it`,
`transfer::tests::the_helper_is_asked_to_send_the_awaited_uploads_next`,
`pending_uploads::tests::a_holding_run_reads_which_of_its_uploads_a_command_waits_for`.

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
upload that fails again keeps its row with the new error, written when the helper answers
and not when the run ends, and only where the row is still the run's claim: from then the
row is not in flight, another command may claim it while the run goes on, and the run's own
settlement of the same failure at its end changes nothing. Conformance:
`test_a_failed_upload_is_given_back_while_the_run_that_took_it_goes_on`. When the run is cancelled, each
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
needs go first; next paragraph).

**A command that needs an object** uploads it and waits for it, and for nothing else, each
attempt within `transfer_timeout`, printing what it waits for on the progress interval.
`barca get -o url`, which signs only stored objects, does so for the earlier pending uploads
of the node it returns: its run claims those rows and no others
(`ResolvedConfig::returned_uploads_only`), uploads them after the claim and before its
workers start, and leaves every other row as it was for the next command. A row a live run
holds is not taken: the command waits for that run's upload of it, with a server or
without, as a run with a server waits for a needed row (below), and signs when the row is
gone. When that wait gives up, the command without a server exits 3 naming that run, and
says to retry when it has ended. With a server it goes on as any run with a server does
then: the ledger does not have the result, so it computes it again, uploads that copy and
signs it (exit 0), and "Replaced while in flight" applies to the holder's upload of the
earlier copy (`test_get_o_url_with_a_server_waits_for_the_run_that_uploads_its_result`,
`test_get_o_url_with_a_server_computes_again_when_the_holding_run_settles_nothing`).
Conformance:
`test_get_o_url_beside_the_run_that_uploads_its_result_waits_for_that_run`. A result whose upload fails in that command's own run is uploaded
once more before signing; those rows are claimed under an id no live run has, so the
identity check above applies, but a run that starts meanwhile may claim and upload the same
row too. A run with a server configured does so, after the claim and before its workers start, for
the rows it needs: the server's ledger decides that run's cache hits, and reports a result
only once its upload is confirmed and the run that computed it is posted. A held post is
sent when none of its results is pending. The rows the run needs are therefore

- every pending row of each held post of this host that carries a successful result of a
  node the run's plan contains, also the rows of nodes it does not plan (with one of them
  pending the post stays held, and the planned node is computed again);
- the pending rows of the nodes its plan contains (a step it computes again must not upload
  beside the earlier copy);
- for `get -o url`, the rows of the node it returns.

It uploads the ones it claimed, posts the laptop runs they held back, and uploads the rest
of what it claimed beside its steps as above. Invariant: with a server, a run computes no
result that a run uploading every pending row before its steps (version 4) would have found
in the ledger. Conformance: `test_a_command_uploads_the_whole_held_post_of_a_node_it_plans`,
`test_a_command_leaves_the_held_posts_of_other_nodes_beside_its_steps`.

**With a server, a run waits for the needed rows another run holds.** A needed row that a
live run on this host holds (it claimed it, and uploads it beside its steps) cannot be
claimed. The run waits for the ones a held post carries, by the first rule above, and the
ones of planned nodes it refreshes. A step the holder computed itself is in no held post and
is not waited for: its run is posted when the holder ends.

What to wait for is decided by the claim, not before it. `pending_uploads::claim_or_held`
reads every pending row of the host in the claim's transaction (`BEGIN IMMEDIATE`) and puts
each in exactly one set: claimed by this run (or already its own), in flight by another live
run, or not taken by this run. A needed row is in the first or the second, so it is
uploaded here or waited for; no command can claim a row between the look and the claim,
because they are one transaction, and the commands' transactions are serialized. When a wait
ends the claim is made again, and takes the rows the holder gave back; that repeats until no
needed row is in the second set. The held posts are read before the claim and again after
it; when the second read names a location the first did not (a run ended in between), the
claim is made again with it.

Those claims take needed rows only. The rows the run uploads beside its steps are claimed
once, afterwards: when no needed row is in the second set, or the wait gave up. Invariant: a
run that waits holds no row it is not uploading. A run that claimed the other rows before it
waited kept them in flight and idle for the whole wait, and two runs that each held, that
way, a row the other needed waited for each other until `transfer_timeout` and then both
computed.

The held posts are read once more after the claim of the other rows. When that read names a
new location (a run ended between the two) the run gives the rows of that claim back and
claims the needed rows again (version 6, #1364). `pending_uploads::give_back` writes, in one
transaction, each row that is still the run's claim back to the `run_id` and `error` it had
before the claim, and counts no attempt; a row that was the run's own in flight before the
claim (a requeued run's first attempt left it) gets the error `the run that had this upload
gave it back while it waited for another run's uploads` instead, so that no row stays in
flight by a run that is not uploading it. The rows are claimed again by the claims that
follow, by this run or another. Up to version 5 the run kept them, and a wait that followed
found it holding them: two runs in that state waited for each other until
`transfer_timeout` and then both computed (reproduced with each command stopped before and
after its claim of the other rows while two other runs ended; not seen without the stops).
Conformance: `test_a_command_that_waits_holds_no_result_it_uploads_beside_its_steps`,
`workers::runtime_tests::a_command_that_waits_gives_back_what_it_took_to_upload_beside_its_steps`,
`pending_uploads::tests::a_claim_given_back_is_as_it_was_and_is_held_by_no_run`.

Two further rules close what the claim cannot see:

- The run records, before it asks the ledger, whether this host had any pending row. If it
  had, then after the claim it sends the held posts those rows were in (another run may have
  uploaded the row and not posted yet) and asks the ledger again about what it answered
  `exists: false`: a row uploaded and posted by another run between the lookup and the
  claim is then a hit.
- A run whose store was checked in the last five minutes starts its transfer helper, and
  claims, when one read of the rows shows one it would take or one it would wait for.

Conformance: `test_two_commands_started_together_compute_nothing` (the second command is
stopped between its lookup and its claim until the first has claimed),
`test_a_result_another_run_uploaded_after_the_lookup_is_a_hit`,
`test_three_commands_started_together_compute_nothing`,
`pending_uploads::tests::a_claim_names_what_another_live_run_holds_and_a_released_upload_is_not_held`.

It prints `[barca] waiting for pending uploads to <store>: <n> pending results this run
needs, held by run <id> on this machine, which has <m> left to upload`, and the same after
`[barca] still waiting for pending uploads to <store> (<secs>s):` on the progress interval;
`<m>` is every row that run holds. When another run takes an awaited row over (the first
holder was killed and a third command claimed the row before this one looked again) the
line names that run from then on
(`test_the_wait_names_the_run_that_took_the_results_over`); the limit below starts again
for it once (version 7). The wait ends when no awaited
row is held:

- The rows the holder uploaded are gone. The laptop runs they held back are posted by
  whichever of the two runs gets there first, and the waiting run asks the ledger again
  about what it had answered `exists: false`; its steps are then hits.
- The rows the holder gave back (an upload failed, it was cancelled, it failed, or it was
  killed and is no longer alive) are claimed and uploaded by the waiting run.

The holder uploads the awaited rows next ("Awaited rows go next" above), so the wait lasts
as long as their own uploads and the ones the holder had started, not its whole backlog (up
to version 7: with 304 rows held and uploads that take seconds each, a command that needed
the last three waited for nearly all of them). It gives up when there was no progress towards the awaited rows for
`transfer_timeout`, the limit of one upload attempt. Progress is an awaited row that is no
longer held, or a row settled by a run that held awaited rows at the last look and still
holds some (any row that run held counts, since the awaited ones may be behind others in
its queue). Nothing else restarts the limit (version 6, #1364): not a row settled or
claimed by a run that holds none of the awaited rows, not a row a holder adds (a step it
computed). Up to version 5 any change in the number of rows held on the host, and every
change of holder, restarted it. Conformance:
`workers::runtime_tests::only_progress_towards_the_awaited_results_restarts_the_limit_of_the_wait`,
`workers::runtime_tests::the_wait_gives_up_on_a_run_that_settles_nothing_while_another_run_uploads`.

A change of holder of an awaited row is not progress, and restarts the limit once for that
row (version 7, #1371): the first look at which the row is held by a run other than the one
that held it at the look before. The run that took it over starts its upload from nothing,
and has `transfer_timeout` for it. In version 6 no change of holder restarted the limit, so
the waiting run had only what the first holder left of it: with `transfer_timeout` 10, a
holder killed 7 s into the wait and an upload by the run that took the row over that
needed 6 s, a second waiting command gave up 3 s after the takeover and computed the
result, and the run that had taken the row over, its upload replaced, computed it too. A
second and later change of holder of the same row does not restart the limit, so runs that
take a row over from each other cannot keep a command waiting without end; the consequence
is that after the first takeover of a row a waiting run can still give up and compute the
result while a later holder is uploading it, when nothing was settled for what is left of
the limit. The first time a row is seen held starts the limit as well. The limit belongs
to the command, not to one wait: when a wait ends with no awaited row held and the claim
that follows finds one held again (a third run claimed it first), the next wait goes on
with what the earlier one left of the limit, less the time between them, and the same rule
decides whether that holder restarts it. Conformance:
`workers::runtime_tests::a_change_of_holder_restarts_the_limit_of_the_wait_once_for_each_result`,
`workers::runtime_tests::a_later_wait_of_the_command_goes_on_with_what_is_left_of_the_limit`,
`test_a_run_that_takes_the_results_over_late_has_the_whole_limit_for_its_upload`.
The run then warns, `[barca] warning: no longer
waiting for <n> pending results this run needs, held by run <id> on this machine, which has
<m> left to upload: nothing was confirmed for <secs>s (transfer_timeout); what the server
does not have is computed again`, and goes on: "Replaced while in flight" applies to what it
computes again, and the invariant above does not hold for that run. A cancelled wait ends
the run as cancelled. A run without a server, `get -o url` apart, does not wait and uploads
nothing before its steps: this machine's own record is its cache, and a pending result is
a hit there. A `get -o url` without a server that gives up prints the warning ending
`...; the command goes on without them`, and exits 3 as above; with a server it computes
the result again, as above.

**A `get -o url` with a server, after the wait (version 9, #1364).** A step is recorded on
this host when it is computed and reaches the server with its run's post, when that run
ends. So the ledger has no answer for a step of a run that is still going, and a `get -o
url` that had waited for that run's upload of the result it returns got no hit, computed
the step again and uploaded a second copy to the location the run had just filled. For
each row of a returned node the command waited for whose upload is no longer pending, this
host's record of that step and run hash at that store location now answers where the ledger
said `exists: false` (`Ledger::computed_here`): the command signs the object the run
uploaded and runs no step. A row that is still pending (the wait gave up) and a pair the
ledger was not asked about are left to the ledger. Only `get -o url` and only what it
waited for: a result of a run still going whose upload was confirmed before the command
started is not waited for, and the command computes it again, as any command with a server
does. Conformance:
`test_get_o_url_with_a_server_beside_the_run_that_computes_its_target`,
`workers::runtime_tests::an_awaited_result_a_live_run_uploaded_is_a_hit_before_its_run_is_posted`.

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
the later one. An upload of a step the holding run computed itself that fails stays that
run's until the run ends (a failed earlier upload is given back at once): a command that
waits for it goes on waiting while that run settles other rows, and gives up when it has
settled nothing for `transfer_timeout`. The small uploads of a helper with more than one process are
moved by the process that has them; no test in the suite runs that path (run by hand in
review: 3 processes, 1,700 small uploads, each uploaded once with one reply). A
`--refresh` that reaches the server while another run on this host is sending a held post
that still names the refreshed result is not ordered against that post (from the code; not
run). A row the store refuses every time is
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
