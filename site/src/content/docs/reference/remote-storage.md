---
title: "Remote Storage"
description: "Keep results and backups of the run history in S3, GCS, Azure or Cloudflare R2, configured with environment variables; restore the history with one command."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/remote.md
---

<!-- Generated from crates/barca-cli/docs/remote.md (barca docs remote). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

Point barca at a bucket and every result is uploaded there, and the metadata database (run
history and what is cached) is backed up there. The store is this machine's backup and
read-through cache: a lost laptop or a wiped container gets everything back with
`barca state restore`. Configuration is one variable plus the credentials your cloud's tools
already use. No `barca.toml` is needed.

```bash
pip install "barca[s3]"                      # or barca[gcs], barca[azure], barca[remote] (all)
export BARCA_REMOTE_URI=s3://my-bucket/barca/my-project
barca get total                              # results and a history backup go to the bucket
```

Sharing state between machines means a server (RFC-0007), not a shared bucket. Up to 0.25,
`optimistic` mode pulled a shared history from the bucket before each run and pushed it after;
barca 0.26.0 removed it ([Metadata Backups: Upgrading from the shared history](/reference/backup/#upgrading-from-the-shared-history)).

| To | Sections |
|---|---|
| Set it up | "Each cloud", "Any other storage option", "Check that it works", "In barca.toml instead" |
| Know what it does during a run | "What barca keeps in the bucket", "What happens during a run", "How steps read inputs from the store" |
| Read `barca status` with a store | "`cached` and `unsynced` with a store", "How often the store is checked" |
| Fix a problem | "Failures", "When an upload fails after the steps succeeded", "Diagnose configuration", "Limitations" |
| Use results in the bucket | "Looking at results in the bucket", "Sharing a result: signed URLs" |

## Each cloud

Amazon S3, and S3-compatible stores (Cloudflare R2, MinIO):

```bash
export BARCA_REMOTE_URI=s3://my-bucket/barca/my-project
export AWS_ACCESS_KEY_ID=...                 # or AWS_PROFILE, or the machine's instance role
export AWS_SECRET_ACCESS_KEY=...
export FSSPEC_S3_ENDPOINT_URL=https://<account-id>.r2.cloudflarestorage.com   # R2/MinIO only
```

Google Cloud Storage:

```bash
export BARCA_REMOTE_URI=gs://my-bucket/barca/my-project
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json   # or: gcloud auth application-default login
```

To give barca its own key instead of the machine's default credentials, use
`FSSPEC_GCS_TOKEN=/path/to/key.json` (and `FSSPEC_GCS_PROJECT=my-project` if the key does not
name one). Results and backups always use the same credentials.

Azure Blob Storage / ADLS Gen2:

```bash
export BARCA_REMOTE_URI=abfs://my-container/barca/my-project
export AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=https;AccountName=myaccount;AccountKey=...;EndpointSuffix=core.windows.net"
```

Instead of a connection string: `AZURE_STORAGE_ACCOUNT_NAME` with `AZURE_STORAGE_ACCOUNT_KEY` or
`AZURE_STORAGE_SAS_TOKEN`; or `AZURE_STORAGE_ACCOUNT_NAME` alone, which signs in with
`DefaultAzureCredential` (`az login`, a managed identity, or `AZURE_CLIENT_ID` /
`AZURE_CLIENT_SECRET` / `AZURE_TENANT_ID`). `abfss://my-container@myaccount.dfs.core.windows.net/...`
names the account in the URI instead.

## Any other storage option

Every option of the underlying filesystem (s3fs, gcsfs, adlfs) can be set as an environment
variable, `FSSPEC_<PROTOCOL>_<OPTION>=<value>`, with protocol `S3`, `GCS` or `ABFS`:
`FSSPEC_S3_ENDPOINT_URL`, `FSSPEC_GCS_PROJECT`, `FSSPEC_ABFS_ACCOUNT_NAME`. This is fsspec's own
convention, so other fsspec tools on the machine read the same settings.

## Check that it works

1. `barca get <asset>`, then `barca status <asset> --json`: each `cache.artifact` starts with
   your URI.
2. `barca state backups` lists the history backup the run took, in `both` places.
3. In a fresh clone with no `.barca/`, `barca state restore` fetches that backup from the bucket;
   the same `barca get` then reports `steps_executed: 0`, served from the bucket.

Every execution checks the artifact store before starting workers, including runs triggered
through `barca serve`, unless the store was checked in the last 5 minutes (see "How often the
store is checked"). The read-only startup
probe is limited to 10 seconds, or `transfer_timeout` when shorter. Cloud stores
must allow listing the bucket/container root and its backend's existence check;
object read/write access or prefix-only listing is insufficient. This check
verifies reachability, not upload permission. A new directory store checks its
existing ancestor; the probe creates nothing.
Before the end-of-run upload wait, barca reports the artifact count, destination
and per-attempt timeout; longer waits report progress every 10 seconds. Failed
uploads report their attempt count and remain unrecorded.

A failure to reach the bucket stops the run before any step: exit 3, naming the location, with
the cloud's own error (expired login, access denied, a bucket that does not exist), and the
remediation lists what to check: the URI, that the bucket exists (barca never creates it), the
endpoint, the credentials, and `BARCA_REMOTE=off` to run one command without the store. A missing extra says which one to install.

A warning that a storage library repeats on every operation (aiohttp's `Could not parse .netrc
file` under adlfs, when `~/.netrc` is malformed) is printed once per run, then counted:
`[barca] 79 more: Could not parse .netrc file`. This applies while logging is unconfigured; if
the project configures logging, every record is printed. See [Scripts and AI Agents: Repeated warnings](/reference/agents/#repeated-warnings).

## In barca.toml instead

The same settings can live in the project, so everyone who clones it gets them:

```toml
[remote]
uri = "s3://my-bucket/barca/my-project"

[remote.storage_options.s3]       # any s3fs option; [...gcs] for gcsfs, [...abfs] for adlfs
endpoint_url = "https://<account-id>.r2.cloudflarestorage.com"
```

Keep secrets out of it: credentials still come from the environment. Precedence, highest first:
`BARCA_REMOTE_URI` over `[remote].uri`; `BARCA_STORAGE_OPTIONS` (JSON keyed by protocol) over
`[remote.storage_options.*]` over `FSSPEC_*` variables. Every key is in the configuration
reference: [Configuration](/reference/config/)

## Storage for one process

Set `BARCA_REMOTE=off` to use local artifacts and local history without editing
`barca.toml`. It overrides configured artifact URIs and remote options, including environment
overrides, and no backup is taken. `--env` still selects the local environment. Unset or empty
values keep the configured storage; other values are usage errors.

```bash
BARCA_REMOTE=off barca get total pipeline.py
BARCA_REMOTE=off barca run deploy pipeline.py
BARCA_REMOTE=off barca serve pipeline.py
```

Existing history is kept. Remote results recorded in that history are not fetched or inspected
while off. Barca uses a previously recorded local result when available, otherwise computes one
locally; subsequent runs reuse it. `barca status --json` reports local cache paths. Historical
materialization paths still describe where those earlier results were stored. User code can
still perform its own network I/O. Empty URI overrides remain unset; `BARCA_REMOTE_URI=` does
not turn off a TOML remote root.

## What barca keeps in the bucket

```
<uri>/<env>/artifacts/<asset>/<hh>/<run_hash>.<ext>   one file per result
<uri>/<env>/state/backups/<name>.db              the five newest backups of the metadata DB
<uri>/<env>/state/backups/<name>.json            what each backup holds (its sidecar)
```

`<env>` is `default` unless you pass `--env` ([The Cache](/reference/cache/)). Barca reads and writes
objects and reads their metadata. It lists the bucket before it recomputes a result whose
artifact is missing (see "Failures") and when it lists or prunes backups, and it deletes only
backups older than the five newest. In practice that is `s3:GetObject`, `s3:PutObject`,
`s3:DeleteObject` and `s3:ListBucket` on S3, the Storage Object User role on GCS, and Storage
Blob Data Contributor on Azure.

The store always holds one object per result, also with `[cache] pack_small = true`: packing
([Disk Use: With an artifact store](/reference/disk/#with-an-artifact-store)) moves only this machine's copies of results the
store already holds into pack files under `.barca/artifacts/<asset>/packs/`. Barca uploads no
pack, and deletes and rewrites nothing in the bucket for it.

A `{uri}/{env}/state/metadata.db` object left by barca 0.25 or earlier (the shared history) is
ignored: never read, never deleted. Remove it yourself once you no longer need it.

## Backups and restore

With a store, the metadata database is backed up to it on a cadence and at run end, five copies
rotating, and `barca state backups` / `barca state restore` list and put one back. The whole
of it, including what a backup contains, the cadence settings and a server's backups, is
[Metadata Backups](/reference/backup/).

## What happens during a run

- Nothing is downloaded before the run: the local metadata DB is used as it is.
- Steps always read and write local files under `.barca/artifacts/`. A helper process
  uploads each artifact in the background as soon as its step finishes. A sensor that returned
  what the store already holds at that location, by this machine's record of a confirmed upload
  (its data did not change), is not uploaded again; an asset is uploaded whenever it runs.
- How many at once: artifacts of up to 8 MiB are uploaded 64 at a time, since each is one
  request that mostly waits for the store, with at most 128 MiB of them in flight together
  (16 of the largest); larger ones `transfer_concurrency` (4) at a time beside them. Up to
  0.47 every upload shared the 4, and up to 0.53 small ones went 16 at a time, of which an S3
  store saw 10 (the client's connection pool; it is now sized to the uploads). Each small
  upload is one request: whether the bucket or container is there is asked once per run, and
  again after an upload to it fails.
- More processes for a backlog: one Python process signs and sends several hundred small
  requests a second and no more. When 512 uploads of up to 256 KiB each are waiting, the
  helper starts another process of itself and shares the small uploads with it, up to
  `BARCA_TRANSFER_PROCESSES` in all (default: a quarter of the cores, at most 4; `1` keeps
  one process). Each sends up to 64 at once, so a store sees up to 256 requests from a run of
  many small artifacts. A run with few or large artifacts never starts a second process. The
  processes end with the helper, and when barca is killed. An upload a process had not
  answered when it died is reported as failed and stays a pending upload.
- Results an earlier run left pending ("When an upload fails after the steps succeeded") are
  uploaded by the same helper while the run's steps execute. The larger ones wait in a queue
  of their own, half of `transfer_concurrency` (2) at a time, so they are never in front of a
  fetch a step waits for or of an upload of the run; they share the connection to the store
  with the run's transfers. The small ones go with the run's small uploads, in the order they
  were queued, so a backlog of them is ahead of the run's own small uploads. The uploads another
  command on the machine waits for, these and the run's own, go next, up to 4 at a time,
  ahead of every queue and in addition to their limits: with awaited uploads a process sends up to 68 small ones at once
  and up to 160 MiB of them, a store sees up to 272 requests from a run with 4 processes, and
  up to 10 large uploads go at once ("When an
  upload fails after the steps succeeded"). Two uploads to
  the same store location by one run are sent one after the other, in the order queued.
- How a file is uploaded: to S3, a file of 10 MiB or more goes as a multipart upload of 5 to
  50 MiB parts, 10 at a time (a file up to 500 MiB goes in one round of parts); a smaller one
  is one request. To Azure, a file over 64 MiB goes as 4 MiB blocks, 64 at a time, and a
  smaller one is one request; the large files of a `@sink` share the 64 between them, so an
  upload holds at most 256 MiB of blocks in memory. A `max_concurrency` in the storage options
  replaces the 10 or 64. GCS uploads go as gcsfs sends them, one chunk after another.
- A cache hit whose file is only in the store is downloaded just before the first step that
  reads it eagerly. Cached intermediates nothing reads are never downloaded, and neither are
  parquet results that are only read lazily (below).
- Before results are recorded, barca waits for every upload: the run's own, and the ones it
  took from earlier runs. A result whose upload failed is still recorded, and kept on this
  machine as a pending upload (see "When an upload fails after the steps succeeded"); every
  other row points at an object that is in the store.
- The metadata DB is backed up on the minute checkpoint, once more when the last step has
  finished and many uploads are still unconfirmed, and at the end, unless the run
  recorded no new result ([Metadata Backups](/reference/backup/)).
- Within 5 minutes of a successful startup check of the same store, a run that uploads and
  fetches nothing starts no transfer helper at all (next section).

stderr reports each part, so remote cost is visible. The first line names the environment
and the store, printed once at startup by `get`, `run` and `serve` whenever a store is
configured ([The Cache: Environments](/reference/cache/#environments)):

```
[barca] env default (built-in default); artifact store s3://bucket/proj/default/artifacts
[barca] fetched 1 cached artifact (688.9 KB) in 0.1s
[barca] uploaded 2 artifacts (688.9 KB); waited 0.0s at end of run
[barca] backed up the metadata DB (49.2 KB) to s3://my-bucket/barca/my-project/default/state/backups/2026-10-14T18-02-11.482Z-3f9a1c2e.db in 0.31s
```

## How often the store is checked

A run checks the store at startup (`[barca] checking artifact store`), and a `get` asks it about
each cached target ("`cached` and `unsynced` with a store"). Both need the transfer helper,
whose start costs a few hundred milliseconds even when nothing moves. A successful startup
check is remembered for 5 minutes, per store URI and environment, in `.barca/gc-state.json`. A
`get` or `run` within that window:

- prints no `checking artifact store` line, and starts no transfer helper until it has
  something to upload or fetch. A warm `get` whose targets are cached here, or whose sensors
  returned what the store already holds, starts none and does not ask the store about its
  targets;
- once it uploads or fetches, starts the helper then, and a `get` asks the store about its
  cached targets as usual. Before its first fetch it makes the startup check (the `checking
  artifact store` line), so a store that is gone fails the run (exit 3) rather than reading as
  missing results to compute again. Uploads do not wait for a check: a failed one is kept
  pending ("When an upload fails after the steps succeeded").

These always check the store at startup: the first run after the window ends, a different
store URI, environment or storage options, a run with results pending upload from an earlier
run, `--refresh`, `--refresh-all` and `get -o url`. `barca doctor` and `barca gc` look at the
store whenever they run. A failed transfer ends the window, so the next run checks. Only a
startup check starts a window; runs within it do not extend it.

So a store object deleted or changed behind barca's back is noticed within 5 minutes, by the
first run that checks, rather than by the very next run. `barca state reset` and
`barca state restore` end the window too (they clear `.barca/gc-state.json`).

## When an upload fails after the steps succeeded

The work is done when the steps are. If every step succeeded and only an upload to the store
failed (permission denied, an expired token, a store that went away mid-run), or only the
upload of the history backup did, the run is a success (an upload a cancel stopped, by Ctrl-C or
a server's drain timeout, is kept pending the same way; the run is then `cancelled`):

- it exits 0 with the usual result, and stderr has one warning naming what was not published
  and why:
  `[barca] warning: 2 results not uploaded to s3://my-bucket/barca/my-project/default/artifacts
  (pipeline.py:numbers, pipeline.py:total): upload to ... failed (1 attempt): PermissionError: ...;
  every step succeeded, the results are kept on this machine (`unsynced`, local only) and the
  next command that uses the store uploads them`.
  A failed backup upload prints `[barca] warning: the metadata backup was not uploaded: ...`;
  the next backup uploads it;
- the JSON result gains `"uploads": {"pending": 2, "error": "...", "nodes": [...]}` (absent
  when nothing is pending);
- the results are recorded, with their store locations, and are cache hits on this machine,
  served from `.barca/artifacts/`. `barca status` shows them `unsynced` with WHY `local only`
  (`"state": "unsynced"` and `"cache": {"reason": "local_only"}` in JSON), and
  `barca get --dry-run` lists them;
- the next `barca get` or `barca run` that opens the store uploads them while its own steps
  run: `[barca] uploading 2 pending results to <store> from an earlier run (688.9 KB), beside
  this run's steps` when it starts, and `[barca] uploaded 2 pending results` when it ends. If
  they fail again the run still exits 0 if its steps succeed, and reports them again.
  Afterwards `barca status` shows them `cached`.

No step waits for these uploads (up to 0.63.6 a run uploaded them and waited for all of them
before it started a worker, so a slow store held every run that long). What waits is the end of
the run, as it does for the run's own uploads:

```
[barca] uploading 264 artifacts to <store> (timeout 600s per attempt), 262 of them from an earlier run; waiting for confirmation of 201 (1.4 GB)
[barca] still waiting for artifact uploads to <store> (15s): 70 of 264 confirmed (412 MB of 1.8 GB)
```

The run that takes them holds each until the store has answered for it, or until the run
ends: a second command started meanwhile on this machine leaves them alone, and so does a
second run of a server, so the same pending result is uploaded by one run at a time. One
whose upload fails is given back when it fails. If the run is cancelled (Ctrl-C, a server's drain timeout) the
ones the store had not confirmed stay pending (`[barca] warning: 2 pending results from an
earlier run still not uploaded to <store> (0 uploaded): the run was cancelled before the upload
was confirmed; ...`), and if it is killed outright the next command takes them. A run whose
step failed does not wait for them either: it waits for its own uploads, leaves the earlier
results the store has not answered for pending with the same warning (`...: the run failed and
did not wait for the upload to be confirmed; ...`), and exits 1. Each attempt is bounded by
`transfer_timeout`; the wait as a whole is not, so a run that takes a large backlog over a slow
link and whose steps succeed ends only when the backlog is uploaded or has failed. Its steps
and results are not held back by that; its status stays `running`, and on a server a scheduled
tick of a node it covers is skipped until it ends.

A pending row counts one attempt for each upload the store answered or the run abandoned
(`attempts` in `.barca/metadata.db`); queueing an upload and taking one over count nothing.

Two runs can still upload to the same store location at once when the second computes a
result again while the first is uploading the pending copy of it: a `--refresh`, or a step
whose output is not a function of its inputs. (With a server configured the second run waits
for the first instead; see below.) The run that took the pending copy checks, when
the store confirms it, that the pending upload is still its own. If another run has recorded
the result since, it does not count the result as uploaded and keeps the upload pending:
`[barca] warning: 1 pending result (pipeline.py:reading) was computed again by another run
while this one uploaded the earlier copy: the store may hold the earlier copy; it is kept
pending and the next command that uses the store uploads the current file`. Until then
`barca status` shows the node `unsynced` and the run JSON has it in `uploads`; the next command
that opens the store uploads the file this machine has. (Run on a directory store with the
first run's copy held before its rename: the store held the earlier bytes, and the next `get`
replaced them.) Until that next command, another machine that fetches the result gets the
bytes the store holds. Where a server recorded the later copy's digest, that machine's `get`
exits 0 with the earlier value and `[barca] warning: pipeline.py:noisy: the copy at <path> is
not the one this result was recorded with (another run overwrote it, or it was changed). Using
it. Recompute with --refresh pipeline.py:noisy.`

A command that needs an object in the store waits for that object only, each attempt within
`transfer_timeout`, and says so: `[barca] uploading 1 pending result to <store> from an earlier
run`, then `[barca] still waiting for pending uploads to <store> (15s): ...` on the progress
interval. There are two. `barca get -o url` takes the pending results of the node it returns,
uploads them before its steps and signs them; it takes no other pending result, so the rest
stay pending for the next command (they are in the run JSON's `uploads`, and its dry run
counts only the ones it would take). A `get` or `run` with a server configured (`barca docs
server-mode`) is the other: the server's ledger decides its cache hits, and reports a result
only once its object is in the store and the run that computed it is recorded on the server.
A run whose uploads failed is recorded there (posted) when none of its results is pending
any more. So before its steps are decided the command uploads every pending result of each
such run that has a result of a node it plans, and the pending results of the nodes it plans;
it then posts those runs, and its steps are hits. The other pending results go beside its
steps. With `base`, `middle` and `report` pending from one `get report`, a later `get base`
prints `[barca] uploading 3 pending results to <store> from an earlier run`, `[barca] uploaded
3 pending results`, `[barca] recorded run <id> on the server (run <id>)`, and computes
nothing; with a pending `noisy` from another run as well, that one is uploaded beside the
steps.

When another run alive on this machine holds one of the results the command needs, the
command waits for that run's upload of them, and of no other result:

```
[barca] waiting for pending uploads to <store>: 3 pending results this run needs, held by run 02fa13b57938 on this machine, which has 304 left to upload
[barca] still waiting for pending uploads to <store> (15s): 3 pending results this run needs, held by run 02fa13b57938 on this machine, which has 305 left to upload
```

The command takes what it can and looks at what is held in one step, so two or three
commands started at the same moment do not each find the results free: one takes them, the
others wait for it. (Two `get noisy` with `noisy` pending, one stopped at its store check
until the other had taken the upload: the stopped one printed the first line above and ran no
step. Three `get report` started together with three results pending: none ran a step.) When
that run has uploaded them the command's steps are cache hits. A command also asks the
server again, once, when a result was pending at the time it first asked: another run may
have uploaded it in between.

The holding run uploads the awaited results next, ahead of the rest of what it has queued,
the results it took from earlier runs and the steps it computed itself: it looks for them
twice a second while the store has not answered for all its uploads, and an upload it has
already started is not sent again. So
the wait lasts about as long as the uploads of those results, not as long as that run's
whole backlog. (A run holding 323 pending results, the three a `get report` needed queued
last, against a store that took 2 s an upload: the `get report` had its hits after 2.7 s,
with 257 results still to upload. Through 0.63.9 it waited 12.3 s, until the last one.) The
count at the end of the line is how many results that run still holds (the awaited ones
included, and its own steps' uploads in flight). A step that run computed itself is moved
the same way. (A run that had computed `total` behind 320 results of its own, each upload
2 s: `get total -o url` printed the link after 3.3 s, with 191 results still to upload.
Through 0.63.9 it waited 10.1 s, until the last one.) A holding run of an earlier release
does not read the mark: the command waits for that run's queue, as before, and each result
it uploads restarts the limit below. If that run's upload of a result it took from an
earlier run fails, it gives the result back at
once, with the error, while it goes on with its steps, and the waiting command takes and
uploads it. A step it computed itself whose upload fails stays that run's until it ends. (A `get slow` that took three pending results while the store refused uploads,
then the store made writable: a `get report` started during the slow step uploaded the three
and ran no step, and `get slow` ended later with `...; all answered, 3 failed` on its
`uploading 4 artifacts` line and no line about the three: a run's `<n> pending results still
not uploaded` counts the ones that are still pending and that no other run has taken.) If
that run is cancelled, fails or is killed, the command takes the results over and uploads
them itself, and the `still waiting` line names the run that holds them now when another
command took them first. It stops waiting when the runs that hold them have settled nothing
they held for `transfer_timeout` (`[barca] warning: no longer waiting for 3 pending results this
run needs, held by run <id> on this machine, which has 4 left to upload: nothing was
confirmed for 600s (transfer_timeout); what the server does not have is computed again`) and
goes on as a run without the wait: it computes them. Only those runs count: a result
another run on the machine uploads and a result a holding run adds (a step it computed) do
not restart that limit. (With the awaited
result held by a run that uploaded nothing and a second run that recorded and settled a
result of its own every 0.3 s, `transfer_timeout` 1: the wait ended after 1 s. Up to 0.63.7
it went on for as long as the second run did.) Another run taking an awaited result over
restarts the limit the first time it happens to that result, so that run's upload has the
whole `transfer_timeout`; a later change of holder of the same result does not, and the
command then gives up once nothing was settled for what is left of the limit, and computes
the result while the run that holds it may still be uploading it. (`transfer_timeout` 10,
two commands waiting for a run that uploaded nothing: that run was killed 7 s into the wait,
one command took the result over and its upload took 6 s. The other command waited for it
and neither ran a step. In 0.63.9 the other command gave up 10 s into its wait, 3 s after
the takeover, and computed the result again.) The limit is one for the whole
command: a wait that follows another, because a third command claimed a result first, goes
on with what the earlier one left of it. Without a server only `get -o url`
waits (below); for any other command there is no wait and nothing is uploaded before the
steps: this machine's own record is the cache, and a pending result is a hit.

A command that waits holds no result it is not uploading: it takes the results it uploads
beside its steps after the wait, when nothing it needs is held by another run. When another
run ends between that claim and the command's next look at what earlier runs left, and the
command has to wait after all, it first gives back the results it had just taken; they are
as they were before, and the next claim, its own or another command's, takes them. (Up to
0.63.7 it kept them. With two commands each stopped before and after that claim while two
other runs ended with their uploads refused, each held the results the other needed: both
printed `still waiting` for the whole `transfer_timeout`, 8 s in that run, and each then
computed its node again. Now the first to look takes and uploads them, 0.2 s after both
were let go, and neither runs a step. Without the stops this was not seen.) (Up to 0.63.6
it took them before it waited. With `noisy` held by a run W, a `get noisy` that
waited for W held the pending `feed` and `from_feed` meanwhile; W was killed and a
`get from_feed` started before the first command looked again: it took `noisy` and waited
for the first command, which then waited for it. Both printed `still waiting` for the whole
`transfer_timeout`, 8 s in that run, and `get noisy` then computed `noisy` again. Now the
`get from_feed` uploads the three results and ends without waiting, and `get noisy` runs no
step.)

A pending result that a run alive on this machine holds is that run's until the store has
answered for it or that run ends. `get -o url` of it waits for that run's upload, with a
server or without, with the lines above, and then signs the object: it takes nothing from
that run and uploads nothing, so the object is uploaded once. That run uploads it next,
whether it took the result from an earlier run or computed it in this run (above). If that
run is killed, the command takes the result over, uploads it and prints the link. (With `total` pending and held by a `get sales` whose uploads the store did not
answer, `get total -o url` printed `[barca] waiting for pending uploads to <store>: 1 pending
result this run needs, held by run <id> on this machine, which has 3 left to upload`, and
printed the link when the store answered.) When that run has settled nothing for
`transfer_timeout` the command stops waiting. Without a server the warning ends
`...; the command goes on without them` and the command
is exit 3, `the result of pipeline.py:total is not in the store yet: run <id>, still running
on this machine, has its upload`, which says to retry when that run has ended. With a server
it goes on as any command with a server does then: the server does not have the result, so
the command computes it again, uploads that copy and prints its link, exit 0. (With `total`
pending, held by a `get sales` whose uploads the store did not answer, a server configured
and `transfer_timeout` 3: `get total -o url` printed the `no longer waiting` warning ending
`what the server does not have is computed again`, ran `total` and printed the link; the
`get sales`, let go afterwards, warned that `total` `was computed again by another run while
this one uploaded the earlier copy` and kept that upload pending. When the store answered
instead, `get total -o url` printed the link without running a step.) A result the
holding run computed itself is not on the server until that run ends. Once its upload is
confirmed the command signs it from this machine's record of it and runs no step. (A `get
archive total` still uploading, `get total -o url` beside it with a server: the link came
while more than half of that run's 321 uploads were left, `total` ran once and was uploaded
once.
Through 0.63.9 the command waited for the upload, then ran `total` again and uploaded a
second copy to the same location.) That holds for the result the command waited for: one
whose upload that run had finished before the command started is computed again, as by any
command with a server. A result
whose upload fails in the `-o url` command's own run is uploaded again before signing,
outside a run: a run that starts at that moment may take the same pending result and upload
the same file too.

A step is recorded when it is computed, not when its upload is confirmed (0.49.0, #1006).
While a run goes on, each step that finished is in the metadata database at its store
location with its upload pending; the store's confirmation clears that. So during a run
`barca status` can show a just-computed node `unsynced` (`local only`) until its object is in
the store, and a run that is killed outright (no cleanup, no end recorded) has lost nothing it
computed: the next command that opens the store uploads those results from this machine and
runs only what the killed run had not finished. A command started while that run is still
alive leaves its uploads to it.

Pending uploads are kept in the metadata database, so they survive the process and a reboot;
only the machine that computed them retries them, from its own `.barca/artifacts/`. There is no flag to give up on one. A pending result whose local file was
deleted is dropped with a warning (nothing is left to upload); its result is then missing like
any deleted artifact and is computed again when something needs it.

A store that fails before any step runs is still an error, exit 3: the startup check
(`[barca] checking artifact store`), a cached artifact that cannot be fetched. Nothing has been computed then, so there is nothing to keep.

## `cached` and `unsynced` with a store

With a store, `barca status` calls an unpartitioned node `cached` only when this machine's copy,
the store's object and the digest recorded with the result all agree. It asks the store about
every such node with one `python -m barca._state stat`. Anything else is `unsynced`, with the
reason in `cache.reason` (WHY in the table): `local_only`, `store_only` or `mismatch`. The
states and reasons, what each means and what `get` does about it are owned by
[barca status: Cache state](/reference/cli/status/#cache-state); the repair of a `mismatch` is "Checking a local copy against
the store" below. A result in neither place is `stale` with reason `artifact_missing`. A store
that cannot be asked leaves the states as they are, with a note in `cache.detail`.

`barca get` repairs an `unsynced` target without running a step and without changing the exit
code (a `get` within 5 minutes of a store check that transfers nothing does not ask; see "How
often the store is checked"). For each unpartitioned target served from cache whose local copy has the recorded digest,
the transfer helper asks the store for the object: when it is missing, stderr says
`[barca] pipeline.py:total: not in the artifact store; uploading this machine's copy to <path>`;
when it has another size (or other bytes, for a store that is a plain directory),
`[barca] pipeline.py:total: the artifact store holds different bytes; uploading ...`, followed by
`[barca] warning: pipeline.py:total produced different bytes for the same code and inputs; the
function is not deterministic` and `steps[].bytes_changed: true` on that step. A `store_only`
target is fetched as its output is returned. A local copy that is not the recorded one is
replaced by the store's when it is read ("Checking a local copy against the store"). A repair
upload that fails is a pending upload like any other.

Known limits: object stores give no content checksum, so a store object of the same size with
other bytes is not detected there (a plain-directory store is compared by SHA-256). A partitioned
node is `unsynced` only when one of its keys has a pending upload. `get` repairs its targets,
not their whole upstream cone.

## How steps read inputs from the store

A result produced on this machine is already on disk, and steps read that file. For a cache hit
whose file is only in the store, the input's annotation decides how many bytes move
([Output Formats and Types](/reference/types/)):

- A parquet input annotated `duckdb.DuckDBPyRelation` or `pl.LazyFrame` is read in place:
  only the byte ranges the step's query touches are fetched, and nothing is downloaded. A query
  over one column of eight fetches about that column's share of the object; a selective filter
  skips row groups. This also applies to batched calls. Every reader of the result in the
  phase must use one of these two types.
  The ranges fetched are kept in `.barca/range-cache/<run_hash>-<version>/`, so a later run on
  this machine that reads the same ranges fetches nothing, and one that reads more fetches only
  the ranges no earlier read fetched. The directory is keyed by the result's run hash and the
  store object's version (its ETag or generation, size and modified time), so a rewritten
  object is never served from the old one's ranges. The cache size limit counts these
  directories and evicts them first, least recently used first ([The Cache: Disk use](/reference/cache/#disk-use)); a range that is gone is fetched again.
- Every other input (no annotation, `pd.DataFrame`, `pl.DataFrame`, `pyarrow.Table`, `pyarrow.dataset.Dataset`, json,
  pickle) is downloaded once into `.barca/artifacts/` and read from there by this run and
  later ones. A Dataset remains a Dataset over those local files; it is not converted to a
  Polars LazyFrame.

A local copy that `barca gc` packed (`[cache] pack_small`, new with a store in 0.60) is read
from its pack like the file it was, and nothing is fetched. Once it is evicted, or on a machine
that does not have the pack, the result is downloaded as a file again.

For a large upstream that a step filters, projects or aggregates, annotate the input as lazy.
DuckDB reads barca's artifacts through a `barca<protocol>://` filesystem registered on its
connection, so `s3://`, `abfss://` and `gs://` URLs in your own SQL keep using DuckDB's own
extensions and credentials.

## Checking a local copy against the store

When an artifact is uploaded, the SHA-256 of the local file is recorded with it in the
metadata DB. Barca uses that hash to decide whether a local copy is current:

- A copy already in `.barca/artifacts/` is hashed the first time a run reads it. If it does not
  match (edited by hand, or left from before a refresh), it is
  replaced by the store's copy and reported as a fetch. A `barca serve` remembers the copies it
  found to match, by path, device, inode, size, mtime and ctime (to the nanosecond), and does not
  hash an unchanged one again in later runs: any write, truncation, replacement or `touch`
  changes one of them, and a copy written less than 2 seconds before its check is checked again
  next time rather than remembered. A restarted server remembers nothing, and each `barca get`
  hashes the copies it reads once. Not detected: bytes changed below the file system, or a clock
  set back by more than 2 seconds; the step's own read of the file is not hashed either.
- A downloaded artifact is hashed too. If the store's copy does not match the recorded hash,
  the run still uses it and prints a warning naming the step:
  `[barca] warning: pipeline.py:total: the copy at <location> is not the one this result was
  recorded with (another run overwrote it, or it was changed). Using it. Recompute with
  --refresh pipeline.py:total.` This is not an error and the exit code does not change: an
  artifact's path is `<asset>/<hh>/<run_hash>`, which identifies the computation and not the bytes,
  so a `--refresh`, or another project writing to the same store, overwrites the object.
  Without a server, the run then records the store copy's hash as the result's: the store's
  copy wins, so the warning is printed by this run only, and the next `barca get` and
  `barca status` find the result `cached`. That is also how a `--refresh` killed after its
  upload and before its result was recorded settles: the store and this machine hold the new
  bytes, the record names the old ones, and the next `get` that returns or reads the result
  records the new ones. `--refresh <file.py:name>` recomputes the step instead, uploads the new
  bytes over the object and records their hash. With a server, its ledger keeps its record
  ([Server Mode: a Shared Ledger and --server](/reference/server-mode/)).

The JSON result carries the same finding, so a script or agent does not have to read stderr:

```bash
barca get total --json --fields id,status,artifact_mismatch
```

```json
{"steps": [{"id": "pipeline.py:numbers", "status": "cached", "artifact_mismatch": true},
           {"id": "pipeline.py:total", "status": "ran", "artifact_mismatch": true}], "...": "..."}
```

`steps[].artifact_mismatch` is `true` on the step the artifact belongs to and on every step that
read it as an input in this run; on every other step the key is absent. `steps[].warning` has
the text. It is reported per step and not in the top-level `warnings` array, which holds plan
warnings only ([CLI Contract](/reference/cli-contract/)).

A mismatch and a missing object are different findings and never stand in for each other: a
copy with other bytes is used and flagged, as above; an object that is not in the store at all
is computed again with `reason: "artifact_missing"` (see "Failures").

Only artifacts a run reads are hashed, once per run. Not checked: a parquet input that is read
in place (only byte ranges are fetched), and results recorded before barca stored a hash. A
`--dry-run` does not contact the store, so it never reports a mismatch.

## Ctrl-C

Ctrl-C cancels a `barca get` or `barca run` at any point: while steps run, and while barca is
uploading, downloading, or backing up the history. The command exits 130 with the
`cancelled` error. It makes no difference whether the terminal sent the signal to every process
of the job or something sent SIGINT to barca alone. Barca, its workers and its helper processes
print no traceback, with or without a store and from the first moment of a run: a Ctrl-C while
the workers are still starting exits as promptly as any other.

SIGTERM, which a supervisor, a CI timeout or `docker stop` sends, does what Ctrl-C does:
everything below holds for it, a second SIGTERM counts as a second Ctrl-C, and the exit code
is 130, not 143.

1. **The first Ctrl-C cancels the run.** Steps and transfers in flight are stopped, what
   finished is recorded in this machine's history, the run as `cancelled`, and the run wraps
   up: with a store, it backs that history up.
2. **The wrap-up takes at most 10 seconds.** With a store that answers it takes a fraction of
   a second. If the backup has not finished by then (a slow, stalled or unreachable store) it
   is stopped, and stderr says so:
   `[barca] the metadata backup did not finish (not within 10s); the run is recorded on this
   machine and the next backup takes it`.
3. **A second Ctrl-C abandons the wrap-up at once** (the same line, with `stopped by a second
   interrupt`, whichever signal it was). A third changes nothing.

Stopping a helper process can take up to 2 seconds, so the command ends within a few seconds of
the last of these. The exit code is 130 in every case, never 3: a backup that fails during the
wrap-up is reported on stderr, not as an error.

What is left behind is always consistent:

- A recorded step's artifact is in the store, or on this machine with its upload pending. A
  step that finished while its upload was still in flight is recorded, and the upload kept
  pending, as a failed upload is ("When an upload fails after the steps succeeded"): stderr has
  `[barca] warning: 1 result not uploaded to <store> (pipeline.py:numbers): the run was
  cancelled before the upload was confirmed; those steps finished, the results are kept on this
  machine ...`, and the next command that opens the store uploads it beside its own work and
  does not run the step again. A step stopped in the middle of its function is not recorded, and
  runs again next time.
- No partial file is left. A download, and an upload into a store that is a directory, is
  written to a temp file beside its destination and renamed when whole; the temp file is
  removed when the transfer is stopped. An object store shows an object only once its upload
  has completed, so an interrupted upload leaves the previous object, or none. A local backup is
  written beside its final name and renamed when whole.
- Nothing is lost when the wrap-up does not finish. The record is in this machine's history,
  and the next `barca get` or `barca run` serves the finished steps from cache and backs the
  history up.

**What the run's record says.** `cancelled`, whenever the interrupt arrived before the run
ended. That includes a Ctrl-C during the end-of-run backup, when every step had finished: the
steps are recorded as finished and the run as `cancelled`. A Ctrl-C that arrives once the backup
has completed is too late to cancel anything: the run is `success` and the command exits 0.
A run with a failed step is recorded as `failed`, and may then still download an earlier output
to return; interrupted during that download, the command exits 130 and the record stays `failed`.

The end-of-run line (`[barca] <n>/<total> steps | done in <secs>s`) is about the steps. A Ctrl-C
that arrives after the last step finished, while artifacts upload or the history is backed up,
therefore follows a `done` line; the exit code and the error still say `cancelled`.

Workers are part of the terminal's job, so a Ctrl-C reaches them too. A worker acts on it only
while it runs a step: the step's code gets a `KeyboardInterrupt`, and the step is left out of
the cancelled run (it is neither recorded nor reported as failed). Barca stops the worker
right after, so do not rely on a step's `except KeyboardInterrupt` or `finally` code having
run. While a worker imports a step's module or waits for its next step, a Ctrl-C does nothing
in it, and barca stops it. While a worker is still starting it is not in the terminal's job at
all (it joins once it is ready), so a Ctrl-C does not reach it.

If barca itself was started with SIGINT ignored (`nohup barca ...`, a background job of a
script, cron, some process supervisors), its workers inherit that and keep it: a step does not
get a `KeyboardInterrupt`, as in any Python program started that way. A SIGINT sent to barca
still cancels the run, with exit 130, and barca stops the workers.

Barca's helper processes (the one that moves artifacts and the one that uploads backups) do
not act on Ctrl-C themselves. They are started outside the terminal's job (in a process group
of their own), so the terminal's Ctrl-C reaches barca only, which decides what it means and
stops them. If barca itself is killed (`kill -9`, out of memory), nobody is left to stop them,
so they watch for that: each exits on its own, at once and without output, and removes the temp
file it was writing.

## Settings

| `[remote]` key | Env var | Default | Meaning |
|---|---|---|---|
| `transfer_concurrency` | `BARCA_TRANSFER_CONCURRENCY` | 4 | Downloads, and uploads over 8 MiB, in flight at once. Uploads of up to 8 MiB go 64 at once beside them ("What happens during a run") |
| `transfer_timeout` | `BARCA_TRANSFER_TIMEOUT` | 600 | Seconds one transfer attempt may run (counted from when it starts) |
| `backup_interval` | `BARCA_BACKUP_INTERVAL` | `"1m"` | Routine metadata backup cadence; `off` disables routine work, final backups remain |
| `defer_backup` | `BARCA_DEFER_BACKUP` | `false` | Experimental: a successful local run leaves its final metadata backup to the next local pipeline command; artifacts still upload before return. See [Metadata Backups](/reference/backup/) |

## Failures

Transfers are retried up to 3 times (0.5s, 1s, 2s backoff) when the error looks transient:
dropped connections, timeouts, 5xx, 408 and 429. Missing objects, permission and
authentication errors, and other 4xx responses fail on the first attempt. An attempt that
exceeds `transfer_timeout` fails as stalled and is not retried.

- **Upload failed** after the step succeeded: a warning, not a failed run (exit 0). The result
  is recorded and kept here as a pending upload, and the next command that opens the store
  uploads it (see "When an upload fails after the steps succeeded"). Versions before this
  one recorded a `failed` row with `error_type = 'UploadError'` and exited 3.
- **Cached artifact missing from the store** (the object was deleted, and there is no copy in
  `.barca/artifacts/` either): if something needs to read it, its step is computed again and
  uploaded, with `reason: "artifact_missing"` and a warning on stderr; the run does not fail.
  If nothing reads it, it stays cached and is not recomputed ([Run Reports and Missing Artifacts: A cached result whose artifact is missing](/reference/artifacts/#a-cached-result-whose-artifact-is-missing)). A local copy is enough: a store that is unavailable does
  not lose a cache hit whose file is in `.barca/artifacts/`.
- **The store itself is gone** (the bucket or container was deleted, its name is misspelled,
  the directory is not mounted, or the endpoint answers "not found" to everything): every
  object then looks missing, so before computing anything again barca lists the bucket,
  container or store directory, once per run. If that fails the run exits 3 with
  `could not fetch N cached artifact(s) from the artifact store: the store at <uri> is not
  there or cannot be listed`. Nothing is recomputed, nothing is uploaded, and no bucket,
  container or directory is created.
- **Credentials that can read and write but not list**: that listing is refused, and the same
  error says so instead of "not found": `listing '<bucket>' is not permitted ... barca needs
  s3:ListBucket on the bucket` (on GCS `storage.objects.list`, on Azure the Storage Blob Data
  Reader or Contributor role). Exit 3; grant the permission, or recompute with `--refresh-all`.
- **Cached artifact that cannot be fetched** for any other reason (permission or
  authentication errors, a store that cannot be reached, a stalled transfer): the run exits 3
  with `could not fetch ... cached artifact(s)`, naming each one and the store's error. Fix
  the access, or recompute with `barca get target pipeline.py --refresh-all`.
- **How long an unreachable store takes to fail.** A refused or dropped connection counts as
  transient, so a transfer gets up to 4 attempts, and inside each attempt the cloud SDK
  retries on its own first: measured with default settings, about 12 seconds per attempt for
  S3, 90 seconds for Azure and 4 minutes for GCS. An attempt that reaches `transfer_timeout`
  (default 600 seconds) is abandoned and not retried. So the wait is at most 4 times the
  smaller of those two, and never unbounded; with `transfer_timeout = 5` an unreachable store
  fails a run in about 5 seconds on every backend. Lower it where a fast failure matters.
- **Stalled store**: lower `transfer_timeout` to fail faster; raise it if single artifacts
  legitimately take longer than 10 minutes to move.

- **A directory where a local copy belongs**: not a store problem and not an error. The store's
  copy is fetched and the directory is moved aside, never deleted ([Run Reports and Missing Artifacts: A directory at an artifact's path](/reference/artifacts/#a-directory-at-an-artifacts-path)). If barca may not rename it (no write permission on the
  directory that holds it), the run exits 3 and says so, naming the path.
- **A directory at an object's path in the store** (a store that is a shared directory): barca
  changes nothing in a store but its own objects, so the transfer fails with
  `IsADirectoryError`, naming the path, and the message says what works: remove or rename the
  directory there. A fetch that meets one exits 3. An upload that meets one is a pending
  upload like any other (exit 0, a warning with the same advice), uploaded by the next command
  once the directory is gone. Recomputing with `--refresh-all` does not help; the upload meets
  the same directory.

`.barca/artifacts/` doubles as a local cache of the store, bounded by the cache size limit
(`[cache] max_size`, default 10% of the filesystem; [Disk Use](/reference/disk/)). Past the
limit, local copies of results the store holds are evicted before any result that would have to
be computed again, and are downloaded again when something reads them. Deleting the directory by
hand is safe too (anything needed later is downloaded again, or computed again if it is no
longer in the store); the directories barca moved out of an artifact's way (`*.moved-aside*`)
go with it. The store itself is never pruned by barca: bound it with your bucket's lifecycle
rules.

Using a GCS emulator (e.g. fake-gcs-server) with gcsfs 2026.10 or later: set
`GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT=false`. gcsfs's experimental mode calls a gRPC API the
emulator doesn't serve, and transfers stall until `transfer_timeout`.

## Looking at results in the bucket

Nothing has to be downloaded by hand or re-run to inspect a remote result:

```bash
barca status total --json --sample 2     # rows, columns and sample rows, read from the bucket
barca sql "select * from total"          # downloads `total` into .barca/sql-cache/ and queries it
```

`barca status` reads a parquet footer by ranged requests and downloads json or pickle results of
up to 16 MB; a store it cannot read is a `note` on each shape, not a failed command
([barca status](/reference/cli/status/)). `barca sql` downloads the artifacts of the views a query names and reuses
the copies while the objects are unchanged ([barca sql](/reference/cli/sql/)).

## Sharing a result: signed URLs

Experimental. A signed URL is a time-limited HTTPS link to one object in the bucket. Anyone who
has it can download the object, without cloud credentials, until it expires: a stakeholder who
wants the CSV, a BI tool that loads parquet over HTTPS, a link in a chat message.

```bash
barca get total pipeline.py -o url                    # one link per result, valid for 1 hour
barca get total pipeline.py -o url --expires 7d       # 30m, 12h, 7d or seconds; at most 7d
barca get sales pipeline.py -o url --partition region=emea   # one link per selected key
barca get total pipeline.py -o url --json             # each _barca_artifact gains url, url_expires_at
```

`-o url` resolves results exactly as `-o path` (the target is brought up to date first) and
prints one URL per line, in the same order. The link downloads as `<node>.<ext>` (it sets
`Content-Disposition: attachment; filename="total.json"`). In Python, any object can be signed,
not only results:

```python
import barca

url = barca.signed_url("s3://reports/weekly/2026-10-19.csv")                 # 1 hour
url = barca.signed_url("abfss://out@acct.dfs.core.windows.net/x.parquet", expires=86400)
```

`expires` is seconds or a `datetime.timedelta`. `barca.signed_url` checks that the object
exists and raises `barca.BarcaError` naming the URI and the reason. It needs the store's extra,
not the barca binary.

Signing uses the credentials barca already uses for the store. What each cloud needs:

| Cloud | How the link is signed | What the identity needs |
|---|---|---|
| S3, R2, MinIO | SigV4 presigned GET; R2 and MinIO through the `endpoint_url` in the s3 storage options | `s3:GetObject` on the object. A link signed with temporary credentials (SSO, an instance role) stops working when they expire; `url_expires_at` then reports the earlier time |
| GCS | V4 signed URL. With a service-account key it is signed locally; with workload identity or the metadata server, through IAM `signBlob` as that service account | without a key: `iam.serviceAccounts.signBlob` on the service account (`roles/iam.serviceAccountTokenCreator`). User credentials (`gcloud auth application-default login`) cannot sign: log in with `--impersonate-service-account=SA_EMAIL` |
| Azure | with an account key or connection string, a service SAS; otherwise a user delegation SAS from `DefaultAzureCredential` | without a key: `Microsoft.Storage/storageAccounts/blobServices/generateUserDelegationKey/action` (in Storage Blob Delegator and Storage Blob Data Contributor) and read access to the blob. A SAS token in the storage options cannot sign new links |

Know before sharing:

- **A link cannot be revoked before it expires**, except by rotating the key that signed it (an
  S3 access key, an Azure account key) or revoking the Azure user delegation keys. That is why
  the default is one hour and the maximum is 7 days.
- **An old link keeps serving the old bytes.** Artifacts are stored as `{asset}/{hh}/{run_hash}{ext}`,
  so a newer result is a new object. A link made before a refresh still downloads the result it
  was made for, until it expires.
- **The URL is printed to stdout only.** It is a bearer credential: barca does not write it to
  stderr, the metadata database, run history, `barca logs` or telemetry.
- `-o url` needs a cloud store. With no store, a shared directory or `file://`, it is a usage
  error (exit 2), as is `--expires` over 7d or without `-o url`. A `local only` result (its
  upload failed after the step succeeded) is uploaded before it is signed, and a cached result
  missing from the store is uploaded from this machine's copy. A result that still is not in the
  store, or credentials that cannot sign, is exit 3 naming the node; `barca doctor` shows which
  identity barca uses.
- Sinks are not signed by `-o url`; sign the URI a sink wrote with `barca.signed_url`.

## Inspection cost and observation window

Status inspection reuses bounded evidence instead of re-reading unchanged artifact bytes.
Local file identities include device, inode, size, mtime and ctime; changed or missing local
copies and directory-store objects are checked again immediately. Cloud availability and
remote shape observations can be up to five minutes old; cache hits do not extend that
window. Local materialization changes, confirmed transfers, credential changes and Python
import-environment changes invalidate the affected evidence. Inspection prefers an already
verified local copy for shape. This is availability
and shape evidence, not a new freshness proof. Required reads, transfers and server ledger
publication keep their direct verification paths.

Local inspection evidence is reusable only after the file's change timestamp is at least
one second old. Recently changed files are read directly without retaining evidence, so
inode reuse within a filesystem timestamp tick cannot preserve an old observation.

The disposable inspection cache is limited to 8 MiB and 8192 entries per environment, with
at most 64 KiB per value. Corruption, eviction or an unwritable cache causes another check;
a busy cache-write lock is skipped. Cold inspection still hashes selected local copies and
plain-directory store objects once, so its cost grows with their bytes. These limits do not
resolve the broader cold/per-key planning and inspection gaps (#655 and #656).

## Limitations

- Backups are this machine's: two machines on one store without a server interleave them, with
  a warning ([Metadata Backups](/reference/backup/)). Sharing state means a server (RFC-0007). A machine is
  its host name and project directory: a container whose host name changes at every start is a
  new machine each time.
- Retention is fixed at five backups in each place. A backup is a whole copy of the database,
  so the store holds up to five times its size.
- With `BARCA_ARTIFACT_URI` or `[remote] artifacts_uri` alone (no `[remote] uri`), results go to
  the store but no backup is taken.
- `barca status` compares a store object's size, not its bytes, except in a store that is a
  plain directory; partitioned nodes are checked only for pending uploads.
- A store object deleted behind barca's back is noticed within 5 minutes, not by the next run
  (see "How often the store is checked").
- `barca status` does not describe a remote json or pickle result larger than 16 MB, and
  `barca sql` downloads a whole artifact before querying it.
- Packing (`[cache] pack_small`) reduces the files on this machine only: the store still gets
  one upload and holds one object per result, and a result fetched from it arrives as one file.
  Pack files as store objects are not built.
- `.barca/artifacts/` is subject to the project cache budget ([The Cache](/reference/cache/)). Recognized
  local metadata backups are reported outside that budget and retained by their five-copy
  rotation. Physical totals and filesystem free space still include them.

## Diagnose configuration

Run `barca doctor --pretty` before a run to check configured stores and credential identity.
See [barca doctor](/reference/cli/doctor/) for check limits and a copyable local-only debugging profile.

See also: [Metadata Backups](/reference/backup/), [The Cache](/reference/cache/), [Server Mode: a Shared Ledger and --server](/reference/server-mode/), [barca doctor](/reference/cli/doctor/).

---

*The same text is in your terminal: `barca docs remote`.*
