---
title: "Server Mode: a Shared Ledger and --server"
description: "One barca serve as the team's ledger: laptops read its cache hits and post their runs, and --server runs a command on it."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/server-mode.md
---

<!-- Generated from crates/barca-cli/docs/server-mode.md (barca docs server-mode). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

One `barca serve` can do two things for a team. It runs commands on its own deployed copy of
the project (`--server`, first below), and it can be the ledger every laptop reads cache hits
from and records its runs in ("Local computation with shared results"). Opt-in project tokens
protect both ("Opt-in project tokens").

This is the reference. To set a team up in three steps: [Share Results With a Team](/team-server/). To run
the server as a service: [Deploying barca serve](/deploying/).

To execute a deployed project remotely, start `barca serve` there and use an explicit URL:

```bash
barca get daily_report --server http://barca.internal:8274
barca run deploy --server http://barca.internal:8274
barca history --server http://barca.internal:8274
```

This runs the server's code and keeps history there; it does not upload local edits.
No shared artifact store is needed for this path. Turn on project tokens ("Opt-in project
tokens" below), or keep the server on a private network or behind an authenticating proxy
([Deploying barca serve](/deploying/)).

## In the server's own project: the project socket

A `barca` command typed in the project directory a `barca serve` is running in goes to that
server. Nothing is configured: the server listens on a Unix socket beside its metadata
database, `.barca/serve.sock` (`.barca/envs/<env>/serve.sock` for `--env <env>`), and a
command finds it there. The server says so when it starts, and the command says so once on
stderr:

```
[barca] project socket .barca/serve.sock (barca commands in this project use this server; --local runs them here)
[barca] server .barca/serve.sock (this project's barca serve; --local runs on this machine)
```

Why: the server is the one process that writes this project's metadata database. A second
process beside it has to wait for the database's lock each time the server writes, and behind
a server that is recording runs that wait can end after 60 seconds in
`timed out ... waiting for .barca/metadata.db.lock` (the error names the process holding the
lock: its pid and command line, on Linux).

These routes apply when the project server is running and no server URL or routing flag is set.

| Command | What happens |
|---|---|
| `status`, `history`, `stats`, `logs`, `queue`, `pause`, `resume`, `pin`, `unpin`, `cancel` | answered by, or sent to, the server, as with `--server` |
| `sql` | a query over barca's own tables is answered by the server; a query over results runs here, over the artifacts in `.barca/` |
| `get`, `run` | join the server's run queue; the command follows the run and prints its result, as with `--server` |
| `evaluate` | sent to the server (`POST /evaluate`), which must list each given node under `[server] given`; the command waits for the answer ([barca evaluate](/reference/cli/evaluate/)) |
| `gc` | run by the server (`POST /gc`), between its own writes |
| `state restore`, `state reset` | refused (exit 3), naming the server: stop it first, or for a reset use `POST /state/reset` or the web UI |
| `list`, `plan`, `graph`, `doctor`, `docs`, `tokens`, `state backups`, `history --reconcile`, `history --keys` | run here, as without a server |

```bash
barca get daily_report            # queued on this project's server; its result prints here
barca status                      # the server's answer
barca gc                          # the server evicts, between its own writes
barca get daily_report --local    # run in this process instead, beside the server
barca gc --local --dry-run        # this process measures and plans the eviction itself
```

What that means for `get` and `run`:

- **The server runs its deployed files**, the ones it loaded when it started (or reloaded with
  `--watch`), not an edit it has not loaded. A node one of them takes as an input or names in
  a group is deployed with it, from whichever file under the project root defines it; that
  file's other nodes are not ([Discovery](/reference/discovery/)). A command that names no file uses all of them; a
  file the server did not deploy is a usage error listing the deployed files. To run an edit
  the server has not loaded, pass `--local`.
- Work requiring execution waits for a run slot (`barca queue`), and Ctrl-C cancels it on the
  server. Like every requested run it starts ahead of the scheduled runs that wait; `--queue
  last` puts it behind them instead, and `--queue first` ahead of every waiting run where the
  server allows it ([Operating barca serve: Queue a run last](/reference/serve-ops/#queue-a-run-last---queue-last), "Queue a run first").
- `-o url` is not available on a server yet; pass `--local` for it.
- A command a step starts (`barca.get(...)` inside a task) does not go to the server: it runs
  in the step's own process, as it did before the socket, so it never waits for a run slot its
  caller holds.

`--local` runs any of these in the command's own process, as before the socket existed. It
still shares the database lock with the server, so behind a busy server it can wait.
`--server URL` names a server explicitly and is unchanged. For `get`, `run` and `evaluate`, a configured server (`BARCA_SERVER`, then `[server] url`) takes precedence over the socket. Other socket-aware commands check the socket first.

**No token.** The socket is owner-only (mode `0600`). A command sent over it needs no `BARCA_SERVER_TOKEN`, even when the server has project
tokens on, because a user who can open the socket can already write the database beside it.
The server's TCP address asks for a token as before.

**A read-only server** (`barca serve --read-only`) opens the socket too. Reads are answered by
it; a write (`get`, `run`, `gc`, `pause`, `pin`, ...) is refused with its read-only error and a
pointer to `--local`. Nothing falls back to this machine on its own.

**No socket, or a dead one.** With no server there is no socket file and the check costs one
or two `stat` calls. A server that was killed (SIGKILL, a crash, a power cut) leaves its
socket file behind; nothing listens on it, so a command ignores it and runs here, and the next
server on the project replaces it. A socket that accepts a connection but does not answer
`GET /health` within 5 seconds is ignored with a warning, and the command runs here; set
`[server] health_timeout_seconds` (or `BARCA_SERVER_HEALTH_TIMEOUT`) to wait longer for a busy
server. A server stopped normally removes its socket.

Limits: only the server that holds the environment (the first one started on it) opens the
socket, so a second server on the same environment is reachable by its URL only. A second
server that is not `--read-only` leaves the first one's run queue alone, warns at startup and,
when the first one exits, takes the queue over and opens the socket
([Operating barca serve](/reference/serve-ops/)); run one writing server per project. A project
path so long that the socket path exceeds what the system allows (107 bytes on Linux, 103 on
macOS) leaves the server without a socket; it warns at startup, and commands then behave as
before. Not run so far: a second user of the machine, another container sharing the project
directory, a network filesystem, and macOS. There is no route for taking a metadata backup on
request; the server takes its own ([Metadata Backups](/reference/backup/)).

## Local computation with shared results

Use `barca get daily_report --ledger` or `barca run deploy --ledger` to opt in.
Without this flag a configured server runs its deployed code. Python `barca.get` and
`barca.run` follow that default. Pass `server=False` for `--local`. An unreachable
configured server fails the command. Local edits are never uploaded automatically.

Sharing results between machines means one `barca serve` that everyone points at. **The server
is the ledger**: it holds the one record of which results exist (run hashes, artifact paths, run
history) and it is the only process that writes it. The artifact bytes stay in the store
(`[remote]`, [Remote Storage](/reference/remote-storage/)); the server never moves them. Server mode is experimental
([CLI Contract](/reference/cli-contract/)). To set it up in three steps, see
[Share Results With a Team](/team-server/).

Server mode remains experimental after 0.36.0. Runs of one server compute a matching asset step
once, experimentally since 0.39.4 ([Operating barca serve: Runs share the steps they have in common](/reference/serve-ops/#runs-share-the-steps-they-have-in-common)): a cancelled run goes on with a step only for the runs already waiting for it. A stable
designation also requires closing what is left of that (#654), bounded cold/full-domain planning and
inspection (#655, #656), and sustained multi-host proxy/store validation at the supported
scale. Opt-in tokens, bounded event replay and configurable backups address deployment
capabilities; they do not establish those remaining properties. Tokens grant full project
access, without accounts, roles or tenant isolation.

Packing small results (`[cache] pack_small`, [Disk Use](/reference/disk/)) does not change what is shared.
With a store, each machine, the server included, packs only its own copies of results; the
ledger records and answers with the store's one object per result, and a machine that takes a
hit fetches that object as a file. An environment configured with a server URL and no artifact store is not packed;
its ledger can name files on the server’s own disk.

With a server configured, a command does one of the following:

| You type | `get` / `run` | `status` / `history` / `stats` | `sql` |
|---|---|---|---|
| nothing extra | run deployed code on the server | answered by the server | views from the server's ledger, query run here |
| `--server [<url>]` | run on the server, printed here | answered by the server | views from that server, query run here |
| `--ledger` | compute here with the server’s ledger and shared store | unavailable | unavailable |
| `--local` | run on this machine against its own ledger; nothing is read from or sent to the server | answered from this machine's records | this machine's results |

```bash
barca get daily_report --ledger               # here; cache hits come from the server's ledger
barca get daily_report --ledger --dry-run     # what would run, decided against the ledger
barca run deploy --ledger                     # a task, run here, recorded on the server
barca get daily_report --server               # run it on the configured server
barca get daily_report --server https://barca.internal.example.com
barca run deploy --server --agent             # a task on the server, with the agent lines
barca status                                  # the server's ledger, and what is here
barca history -l 20                           # the server's runs
barca stats daily_report                      # timings from the server
barca sql "select * from daily_report"        # the team's result, queried here
barca sql "select * from barca.runs" --local  # this machine's own runs
barca status --problems                       # what needs attention on the server
barca doctor                                  # this machine and the server: version, store, load errors, schedules
barca list --server --json                    # the deployed nodes
barca get daily_report --local                # this machine only; the server is not touched
```

## Which server

Configure it once in `barca.toml`, with the store the server uses:

```toml
# barca.toml on a laptop
[server]
url = "https://barca.internal.example.com"

[remote]
uri = "s3://team-bucket/barca"     # the store the server uses
```

or per shell with `export BARCA_SERVER=https://barca.internal.example.com`. `BARCA_SERVER`
beats `[server] url`; an empty `BARCA_SERVER=` counts as unset. `--server <url>` names a server
for one command. The URL is `http://` or `https://`, with any path prefix a proxy adds
(`https://host.example.com/barca`).

The server is an ordinary `barca serve` of the project with the same `[remote]` and no
`[server]` section ([Scheduling With Cron](/scheduling/), "Calling the server").

- A command that uses the configured server prints `[barca] server <url> (<where it came
  from>)` once on stderr. A URL typed after `--server` is not announced.
- `--server` with no URL uses the configured server. With nothing configured it is a usage
  error (exit 2).
- `--server` followed by a target or a flag is bare `--server`: `barca get --server total` gets
  `total` from the configured server. A word with `://` after it is its URL, which must start
  with `http://` or `https://`.
- `--local` ignores the configured server for one command; `--local` with `--server` is a usage
  error.
- `--server` and `--local` apply to `get`, `run`, `status`, `list`, `history`, `stats`, `logs`,
  `sql`, `queue`, `pause`, `resume`, `cancel`, `pin`, `unpin`, `gc`, `evaluate` and `doctor`. `plan`, `graph`,
  `state`, `serve`, `tokens`, `docs` and `version` always run on this machine;
  `--server` or `--local` on them is a usage error. `barca list` shows the configured
  server’s nodes by default. Use `barca list --local` for this machine’s files. `barca sql` runs a query over results on this machine: a server only says
  which results its views read ([barca sql: With a server](/reference/cli/sql/#with-a-server)). The server never runs SQL
  over results or files; a query over barca's own tables alone it answers itself.
  `doctor` runs its checks here and, with a server (configured, or `--server`), checks the
  server too; `--local` leaves it out ([barca doctor: Checking a server](/reference/cli/doctor/#checking-a-server)).

A refresh with `--ledger` first invalidates the results in its planned scope on the server
(`POST /ledger/refresh`). The client obtains historical partition identities through
`POST /ledger/lookup` when needed, and waits for the server's acknowledgement before running
workers. An unavailable, read-only or older server cannot silently fall back to local
invalidation. A subsequent verified post may replace an invalidated result under the same
run hash; ordinary conflicting posts retain the existing non-determinism checks.

The server invalidates every success it holds for the named step ids when the request
arrives, whenever each was recorded: the refreshing machine is about to compute those steps
again and overwrite their objects in the store, so a row the server holds then does not
describe the object the store will hold. There is no cutoff, and that has three consequences:

- A result another machine posted after the refresh command started, and before the request
  arrived, is invalidated too.
- A refresh does not always compute its whole scope. A run that is killed or fails leaves
  steps uncomputed, and a step is satisfied without computing by a result recorded after the
  refresh was accepted (`refreshed_by_this_run`, [Forcing a Recompute](/reference/refresh/)). What the request
  invalidated for a step the run did not compute stays invalidated: the next machine that
  needs the step computes it.
- A refresh request sent again before its run is recorded (the command was retried with the
  same run) invalidates again, results recorded since the first request included. A request
  of a run that is already recorded changes nothing.

The server also keeps the ids (the `ledger_refreshes` table) until that run is recorded. A
result of one of them that reaches the ledger in between (a post that was waiting on some
machine, another machine's run) is recorded as usual. What the refresh run's post then does
with it depends on what the store could tell the server about the object:

- **A store that reports a digest** (a local directory). The post is accepted only when the
  object in the store has the post's SHA-256, and it replaces the result recorded in between:
  the row the ledger answers with afterwards carries the digest of the object the store holds.
- **An object store** (S3, GCS, Azure) reports a size and no digest, so the check says that
  the object is there and as long as the post's result, not that it is the post's bytes. If
  the other run wrote the object after the refresh run did, the refresh run's post still
  passes. So it replaces nothing: the result recorded in between and the refresh run's own
  are both invalidated, the ledger answers with neither, and the next machine that needs the
  step computes it and overwrites the object. Guaranteed there: such a step is never left with
  a digest the server did not verify. Not guaranteed: that a row's digest is the stored
  object's in general, because every post to an object store is accepted on existence and
  size (two machines that overwrite each other's object with results of the same length are
  told apart only by the machine that reads the copy, with the warning
  `the copy at <path> is not the one this result was recorded with`).

The poster gets the step in `bytes_changed` in both cases. A step the refresh did not name is
an ordinary conflicting post. A refresh whose run is never recorded (it was killed, or its
post is refused every time) leaves its ids for 30 days: the server drops older ones when it
starts, with each refresh request and with each run it records.

Up to 0.63.9 the server invalidated only the rows it had recorded before `accepted_at`, the
time the refresh command started by the client's clock. The command sends this machine's
waiting posts before the refresh, so their rows were recorded after that time and stayed
valid; the refresh run's rows for the same run hashes were then left out as held with other
bytes, and the ledger answered with digests the store no longer had (another machine got a
hit and the warning `the copy at <path> is not the one this result was recorded with`). A
few keys were posted within the same second and did not show it; a 4,500-key post did, for
every key. A client from this release on sends the time of the request as `accepted_at`, so
a refresh against a server of 0.63.9 or earlier invalidates its own waiting posts' results
too; such a server still keeps a result another machine posts between the refresh and the
refresh run's post.

`POST /ledger/refresh` reads a body of at most 2 MiB, like the other ledger routes, and answers
`413` with the error envelope to a larger one (up to 0.63.7 the limit was the same and the
answer plain text, so `--refresh-all` over about 70,000 keys failed). The client sends the step
ids of a larger refresh in several requests, each of at most 20,000 ids and 1,000,000 bytes of
them, with the same `run_id`; each request invalidates the ids it names, and
the run starts only after every one is acknowledged. A request that is not acknowledged ends
the command before it runs anything; the ids of the requests acknowledged before it stay
invalidated, so the next run that needs those results computes them.

## A local run against the server's ledger

With `--ledger`, `barca get` and `barca run` use this machine’s code and the configured
server’s record of results. The command follows these steps.

1. The command prints `[barca] server <url> (<source>)` and asks `GET /health`. The server must
   speak this barca's API version and write to the same store as this project's `[remote]`.
2. Runs this machine could not post before are posted again (below).
3. `POST /ledger/lookup` asks about every run hash of the plan that is known before anything
   runs, at most 4,000 pairs a request. A step downstream of a sensor (its output is part of
   the hash) is asked about when its phase is decided.
4. A hit is a cache hit as usual: its artifact is fetched from the store when something reads
   it. A local copy whose SHA-256 differs from the digest the server recorded is replaced by the
   store's copy. A miss runs here.
5. After the run's uploads are confirmed, `POST /ledger/runs` sends the run and its step rows
   (store paths and digests). The server checks that every object exists in its store with that
   digest (an object store, which has no content checksum to compare, by size) before it records
   anything, and records the run with `triggered_by: client` and this machine's run id as
   `client_run_id` (`barca history --json` shows both). A run of more than 2,000 steps, or
   1,000,000 bytes of step rows, is sent in several requests (below).

`--dry-run` is decided against the ledger and posts nothing. Only assets are posted: tasks and
sensors run here and stay in this machine's history.

The ledger answers with a result only once its object is in the store. A result the server
itself computed whose upload is still pending, in flight or failed, is a miss for another
machine until the upload is confirmed (0.49.0, #1006); the server's own runs read it from the
server's disk meanwhile.

The lookup is by run hash only. Two people with the same code share results; a person who edited
`report.py` gets misses for the nodes the edit changed and hits for the rest, and the rows they
post are keyed by their own hashes.

### A run in several requests

The server reads a ledger request of at most 2 MiB (2,097,152 bytes; `GET /health` reports it
as `capabilities.ledger_post_bytes`) and answers `413` to a larger one. A step row is some 400
to 700 bytes (the node id, two 64-character hashes and the store path, which holds a third), so
2 MiB is 3,000 to 5,000 steps, and a lookup's 2 MiB about 17,000 pairs. A run with more is
sent as several `POST /ledger/runs`, each with the run row and a consecutive slice of
the step rows, at most 1,000,000 bytes and 2,000 rows of them, `"partial": true` on every
request but the last, and its number in `"part"`, counted from 1. A 50,000-step run is 25 to
35 requests. The server takes numbers up to 1,000,000 (two billion steps at 2,000 a request)
and answers `400` to 0 or a larger one, before it reads its database.

- Each request is checked against the store and recorded on its own, in one transaction. The
  results of a request the server accepted are in the ledger from then on, and other machines
  get hits for them.
- The run itself is recorded by the last request. Until then the server's `history` and
  `GET /runs` do not show it, and `GET /assets/{name}` does not list its step rows among the
  asset's recent runs or count them in its `total_runs`: they appear there with the run.
- The server refuses the last request (`409`, `reason` `ledger_parts_missing`) unless it holds
  every numbered request before it, so a run is not recorded with some of its steps. The error
  names the lowest missing requests, five at most, and how many there are. A client
  of 0.63.7 or earlier does not number its requests, and the server cannot count them: it
  records such a run from whatever requests arrived, as before.
- If a request is refused or does not arrive, the command stops sending, prints the warning
  below with `request <n> of the run failed (<why>)`, and keeps the post `unsynced` with how
  many requests the server acknowledged. Nothing of the refused request is recorded, and what
  the requests before it recorded stays.
- The next command sends the run from the request that failed: the acknowledged ones are not
  sent again. A request the server already recorded (its answer was lost) adds nothing, so
  sending it twice leaves one row a step. If the server no longer holds the acknowledged
  requests (its database was replaced), it says so and the command sends the run from its
  first request.
- Until the run is recorded, a request that names a step the run already recorded with another
  outcome, run hash or digest is refused (`409`). A request for a run that is already recorded
  is refused (`409`) when it names a step that is not one of the run's. Nothing of such a
  request is recorded. Up to 0.63.7 the first was answered `201` and the earlier row kept, and
  the second was answered `201` and nothing recorded.
- A request for a run that is already recorded that names only steps of the run is answered
  `201` with the run's id and records nothing, whatever it says of those steps: another
  outcome, run hash or digest for a step is refused only before the last request. A recorded
  digest can change after the run (a machine that finds other bytes at the result's store
  location records theirs), so a request sent again after a lost answer may differ from the
  row; refusing it would keep that machine's post `unsynced` for good.
- Two machines that post the same result are handled as for a run in one request (below):
  the first one recorded stays, and the other is told if its bytes differ.

A client that never sends the last request leaves the results of its earlier requests in the
ledger: they are verified objects, and other machines keep getting hits for them. They belong
to no run, so no run view shows them, and nothing removes them or the server's record of the
unfinished post (the `ledger_parts` table).

Memory: the server holds one request at a time (a 400,000-step run sent as 200 requests
peaked at 81 MiB resident on one laptop). The posting machine keeps a run that needs several
requests as the run row and where its step rows are (under 1 KB in `ledger_posts`, whatever
the run's size), and reads the step rows from its own database for the request it is sending
and the one after it. A command that computed and posted a 50,000-step run peaked at 349 MiB
resident on one laptop, 33 MiB above the same run with `--local`; with 0.63.7, which read the
whole post into memory, it peaked at 480 MiB. What remains is one cache answer a step, kept
for the rest of the command. A run that fits one request is kept and sent with its step rows,
as before. `barca status` and a run that first uploads the results of a waiting post still
read every step row of that post.

A server of 0.63 or earlier takes a run in one request only: it would record the first of
several as the whole run. Against such a server (no `capabilities.ledger_post_bytes`) a run
that fits 2 MiB is sent whole, as before, and a larger one is not sent: the warning says
`this server does not take a run in several requests (barca 0.63 or earlier): upgrade the
server`, and the run waits `unsynced` until a command finds a newer server at that URL. A
client of 0.63 or earlier sends every run whole and gets `413` for a large one from any
server; after it is upgraded, its next command sends the runs that waited.

A reverse proxy in front of the server must allow a request body of 1 MB (nginx's default,
`client_max_body_size 1m`, does). If it answers `413` the warning reads `the server answered
413: the request (<n> bytes) is larger than the server, or a proxy in front of it, accepts`.
The same answer to `POST /ledger/lookup` ends the command before it runs anything (exit 3).

### When the post does not go through

The run is a success here whatever happens to its post: the exit code and the output do not
change. If the server refuses the post (`409`: an object is missing, outside its store, or does
not have the posted digest; `413`: a request is too large), or cannot be reached, the command
prints

```
[barca] warning: run <id> was not recorded on the server <url>: <why>; it stays on this machine (unsynced) and the next command against the server sends it again
```

and keeps the post in this machine's database (the `ledger_posts` table, state `unsynced`).
`barca status` shows such a result as `unsynced` with `cache.reason: "not_in_ledger"` (below).
The next `get` or `run` against the server posts it before its own lookup and prints
`[barca] recorded run <id> on the server (run <server id>)`, or
`[barca] warning: run <id> is still not recorded ...` if it is refused again. A result whose
object went missing is a miss on the ledger, so the next `get` that needs it computes and posts
it again, after which the refused post is accepted too.

The server cannot tell an object that will never arrive from one that has not arrived yet: it
answers `409` each time. A post whose object stays missing and is not computed again stays
`unsynced`, and each command sends one request of it (the one that is refused) and prints the
warning.

Only successful runs are posted. A run that failed keeps the steps that succeeded on this
machine; they are computed again by the next machine that needs them. A run some of whose
results could not be uploaded to the store (their upload is pending, [Remote Storage](/reference/remote-storage/)) is
held: it prints `[barca] warning: run <id> is not recorded on the server <url> yet: some of its
results are not in the artifact store yet ...`, and its post is kept `unsynced` (`barca status`
shows its results `not_in_ledger`) without being sent, since the server would refuse it. The
next command that opens the store and plans a node of that run uploads all of the run's
pending results first, also those of nodes it does not plan (the post is sent only when none
is pending), and then posts the run (`[barca] recorded run <id> on the server ...`), before it
decides its own steps, which are then hits; other machines get hits from then on. It waits
for those uploads only, each attempt within `transfer_timeout`, and prints `[barca] still
waiting for pending uploads to <store> (15s): ...` on the progress interval. Pending results
of held runs none of whose nodes it plans are uploaded while its steps run (`barca docs
remote`), and those runs are posted when it ends. A pending result whose local file is gone is
dropped ([Remote Storage](/reference/remote-storage/)) and taken out of the post, and the rest of the run is posted.

When another run alive on this machine holds pending results the command needs for that (it
took them and is uploading them beside its steps), the command waits for that run's upload
of those results, prints `[barca] waiting for pending uploads to <store>: 3 pending results
this run needs, held by run <id> on this machine, which has 4 left to upload`, and its steps
are then hits; it does not compute them again. That holds for commands started at the same
moment: one takes the results and the others wait for it. That run uploads the awaited
results next, ahead of the rest of its backlog, so the wait lasts about as long as their own
uploads. A `get -o url` waits the same way for a result that run computed itself and is
still uploading, and then signs it from this machine's record: the server has that result
only when that run ends, and the command does not compute it again. The command takes a result over
when that run's upload of it fails or that run dies, and stops waiting when that run has
settled nothing for `transfer_timeout` ([Remote Storage: When an upload fails after the steps succeeded](/reference/remote-storage/#when-an-upload-fails-after-the-steps-succeeded)).

A held post names the digest of the copy its run computed. When a later run on this machine
computed the same result again with other bytes (two `get noisy` while the store refused
uploads, `noisy` returning a random number), the object that is uploaded is the later copy,
and the server would refuse the earlier run's post each time it was sent (`the object at
<path> has digest <a>, the post says <b>`). The step is taken out of that post instead:
`[barca] run <id>: pipeline.py:noisy left out of its post to the server: it was computed again
since with other bytes, and the store holds the later copy; nothing of that run is left to
record`, and the later run's post records the result. A `--refresh` of a node whose earlier
result is still pending takes that result out of its held post before the server is told of
the refresh, so the earlier copy is not recorded after it.

A server that is draining before it stops (SIGTERM, [Scheduling With Cron](/scheduling/)) refuses posts with
`503`; the run stays `unsynced` here and the next command against the server sends it again.

### Backups

The server backs up its database to the store; the machines that use it take no backups. What
a restore on the server takes, and the client backups older barca versions left in the store,
are in [Metadata Backups: With a server](/reference/backup/#with-a-server).

### Two machines, same run hash, different bytes

When the ledger already holds a run hash with another digest (a function that is not
deterministic, computed twice), it keeps its row and tells the poster, which prints

```
[barca] warning: <node> produced different bytes for the same code and inputs; the function is not deterministic
```

once, and marks the step `bytes_changed: true` in its `--json` output. Artifacts are addressed
by run hash, so the second machine's upload has replaced the object in the store; a later fetch
of that result notes the mismatch and uses the store's copy.

## status, history, stats, logs and sql with a server

With a server configured, `barca status`, `barca history`, `barca stats` and `barca logs` answer
from the server, as `--server` does, after printing `[barca] server <url> (<source>)`. The server
answers for its deployed code. `barca logs` reads the server's runs (`GET /runs/{run_id}/logs`,
and `-f` its event stream); the lines of a run this machine ran against the ledger stay here,
with `--local` ([barca logs: Debugging a live pipeline](/reference/cli/logs/#debugging-a-live-pipeline)). Nothing falls back to this
machine, but `barca logs RUN_ID` for a run only this machine has fails (exit 2) with the
remediation `this run is on this machine: barca logs RUN_ID --local`, and `barca logs` without a
run id adds `[barca] note: this machine has a newer run <id> (...); barca logs --local reads it`
on stderr when this machine's newest run is newer than the server's.

`barca history`'s filters (`--status`, `--target`, `--triggered-by`, `--not-triggered-by`,
`--since`, `--until`, `--search`) are applied by the server
(`GET /history?status=...&target=...&triggered_by=...&not_triggered_by=...&since=...&until=...&search=...`;
a relative `--since` or `--until` counts back from the server's clock). With `--status running`
the server adds `now` to each run in flight, the nodes it is executing and how many wait, the
same object as on `GET /runs?status=running` ([barca status: Runs in progress and the last day's activity](/reference/cli/status/#runs-in-progress-and-the-last-days-activity)). `barca history --activity` reads `activity` of `GET /runs`: the runs
started in the last 24 hours counted by hour, status and trigger over every run the server
recorded in the window, which the web UI's Runs page draws as its strip.
`GET /runs` takes the same filters as query parameters (all but `target`), and its `runs`,
`total` and `activity` are of the runs they keep; its runs in progress come first, whatever
`limit` lists. `--not-triggered-by schedule`
(`GET /runs?not_triggered_by=schedule`, the page's "Hide schedule runs") leaves a
schedule's runs out of the list, its `total` and the activity. `barca history RUN_ID` reads
the `{run, steps, steps_page, explanation}` envelope from `GET /runs/{run_id}`.
Execution fields are under `run` (for example `run.status`, `run.outcome`, and
`run.control`), and run timestamps are RFC 3339 UTC strings. The deprecated
`GET /status/{run_id}` alias and Python `Client.status()` / `Run.wait()` return
the same envelope, including after a server restart; successful runs use `success`.
The detail includes the run, its steps with their attempts, run hashes, artifacts, errors and
tracebacks (at most 1000 steps unless `--limit N` or `--all` asks for more; `steps_page` says how
many there are). For a finished run whose plan the server can still rebuild from the sources,
`steps_page.nodes` lists every planned node in plan order with a `status`: `ran`, `cached`, or
`skipped` with `blocked_by` naming the failed node upstream of it (experimental; the local
`barca history RUN_ID` lists only the nodes with recorded steps). The run also says why it
executed what it did (`run.plan_reasons`: never run, new keys, a failed last attempt, which
code, input or env component changed, a refresh, a missing artifact), who asked for it
(`principal`, the token of its request) and why (`trigger_reason`, the `reason` its
`POST /runs` gave), and for a cancelled run who cancelled it and whether it had started
(`cancellation`; [CLI Contract: history](/reference/cli-contract/#history)). `explanation` says the same in words, as
`barca history RUN_ID` prints it: the steps grouped by the reason they ran (`why`), the
retries apart from the first attempts, the targets as a list and what became of each, and for
a run in progress how far it is and an ETA at the rate so far. `GET /runs/{run_id}?offset=N` pages through
the steps (`steps_page.next_offset`), and while a run goes it shows its newest 5,000 spooled
lines in `logs`.

Two identical requests are two runs: the server does not deduplicate them. With a free run slot
the second starts at once and waits on the steps the first is computing (it takes their
results as cache hits); otherwise it waits in the queue. A run cancelled while it waits
(`DELETE /runs/{run_id}`, which the first Ctrl-C of a `--server` client sends) ends `cancelled`
with no steps, and its `cancellation` says so: `started: false`, the runs it waited behind, and
`same_as`, the one doing the same work. A run only this machine has (a failed run against the ledger is never posted) fails
(exit 2) with the remediation `this run is on this machine: barca history RUN_ID --local`.

`barca status` (without `--server`) also says what this machine holds. Each node in `--json`
gets `local`: `true` when this machine has a copy of the result the server would serve (its
mirror of the store object exists under this machine's artifact directory), else `false`.
`barca sql` queries the server's result either way, read from the store. A node the server does
not have a result for, whose result
this machine computed and could not post yet, is `unsynced` with `cache.reason:
"not_in_ledger"` and `local: true`; the table prints `unsynced  not in ledger`, and
`summary.unsynced` counts it. A result is matched by node and run hash, so one computed here
with code the server does not run keeps the server's state. A partitioned node has no single
artifact, so its `local` is `false`.

`barca sql` asks the server which result each view reads (`GET /sql/views`) and reads barca's
tables (`barca.runs`, `barca.materializations`, `barca.nodes`, `barca.schedules`, `barca.ticks`,
`barca.queue`) from its records, then runs the
query here over the store. `barca.resolutions` (which result a run read) is not one of them:
it is read from the metadata database of the machine the query is typed on, and a query that
names it with a server is a usage error that says `--local`; the server never runs SQL over results or files ([barca sql](/reference/cli/sql/),
"With a server"). A query that names only barca's tables is sent to the server instead (`POST
/sql/query`, below). An unsynced result is not mixed into a view: the error or note says so and
names `--local`.

`barca status --problems` (or `--state <states>`) keeps the nodes that need attention, the
server's failures, stale results and failing or paused schedules among them, plus this
machine's `not_in_ledger` results; each scheduled node carries the server scheduler's view in
`schedule` ([barca status: Schedules](/reference/cli/status/#schedules)). `barca doctor` checks the server itself.

`barca history --reconcile` writes this machine's history and runs here, and
`barca history RUN_ID --keys` reads this machine's metadata database: a run recorded only on
the server is an unknown run id to it. Add `--local` to see
this machine's own runs, statuses and timings.

## Running a command on the server: `--server`

The server runs its deployed files. Files on the command line are optional: without them the
server uses every deployed file; with them it reads only those, as a local command does, and a
directory selects the deployed files under it. A file the deployment does not have is a usage
error listing the deployed files. When a file you named differs from the deployed one, barca
prints one note and continues:

```
[barca] note: pipeline.py differs from the deployment; the server runs the deployed version
```

Your edits run only on this machine (leave out `--server`), or after you deploy them.

`--env` must name the server's environment; another is a usage error naming the server's.

`--queue last` (experimental) joins the server's run queue behind every waiting run, scheduled
ones included, instead of ahead of the scheduled ones: `barca get sales --server --queue last`
([Operating barca serve: Queue a run last](/reference/serve-ops/#queue-a-run-last---queue-last)). `--queue first` (experimental) asks for the front
instead, ahead of every waiting run, on a server whose barca.toml sets `[server] queue_first =
true`; any other server refuses it (`403`, exit 2) ([Operating barca serve: Queue a run first](/reference/serve-ops/#queue-a-run-first---queue-first)). Either is a usage error on a command that runs on this machine.

### What prints

For every command the client prints what a local run against the same project and history
prints: the stdout JSON key for key (built by the same functions), the stderr lines in the same
order, the exit codes 0, 1, 2, 3 and 130. `--json`, `--pretty`, `-o path`, `-o value` and `-o
json|pretty` on `run`, `--fields`, `--limit` and `--agent` apply here as they do locally. A
`get` prints the server's artifact paths (paths by default, as `barca get --help` says): its
`--json` `final_output` is the server's `_barca_artifact` pointer. With `-o value` the server
reads the values (`RunRequest.values`) and they print as locally, partitioned targets included.
`--partition` selects keys across the cone as locally, on `get` and `run` (`RunRequest.partition`).
`--with-upstream` goes with it (`RunRequest.with_upstream`, experimental): the server refuses
or runs the steps outside the selection as a local run does, from its own cache, and a server
that does not take the flag (no `capabilities.with_upstream` in `GET /health`: 0.64.0 and
earlier) is a usage error on the client ([Partitions: Selecting keys](/reference/partitions/#selecting-keys)).
`get -o url` is a usage error
(exit 2) with `--server`: run the command with `--local`. A step's own output (`[node] line`) is
printed on stderr as a local run prints it.

The declared differences:

- `root`, artifact paths, `artifact_dir` and traceback file names are the server's.
- `triggered_by` in `barca history --json` is `api` for a run started with `--server` (a
  command typed here records `manual`).
- The command of a root's action in `barca status --rollup` (`roots[].action.command`) ends
  in `--server`, so that the run it starts joins the server's queue.
- The "no .py files" usage error does not occur: the server has its files.
- A local run in a terminal shows a progress bar. The client prints the lines a bar leaves
  behind (warnings, notes, the end-of-run line) and, with `--agent`, the agent lines.
- Lines the Python workers write to stderr themselves (`[barca] importing <module>`, and
  anything a step writes to stderr directly) stay on the server's stderr. A step's printed
  output (stdout) is streamed and printed here as `[node] line`.
- The `[barca] env <env> (...); artifact store <store>` startup line describes this machine's
  configuration and is not printed for a `--server` command.
- In human mode an error's text is rebuilt from the envelope's fields; in JSON mode the
  envelope is the same.
- `barca status --server` has no `local` key: it reports the server alone.
- Status `disk_usage` describes the storage and cache budget of the machine serving the
  request, across all of its project environments. A local project copy can have different
  budgeted, backup and physical byte counts, limits or unmeasured values while its graph and
  cached results are equivalent. The accounting relationship and JSON fields stay the same.

The parity suite (`python/tests/test_server_mode_parity.py`) runs the contract's case table
once locally and once through `barca serve` on a copy of the same project and compares the
normalized output with exactly these differences.

The key explorer also accepts `empty=1` on this HTTP route: only keys whose latest attempt
succeeded with zero recorded rows match. Unknown row counts are excluded.

`barca status NODE --keys --server` sends its filters, order and page to the server
(`GET /assets/{name}/partitions/keys?state=failed,blocked&needs_run=1&value=region=apac,emea&range=day=2026-01-01..2026-01-31&error=0&q=text&sort=attempted&limit=200&offset=0`;
`value` repeats, one per dimension), which filters, orders and counts the keys with the
function a local `--keys` uses, and prints the same text and JSON. The server lists at most
1000 keys a request: `--all`, or a `--limit` past that, reads page after page and prints one
list. A filter the node does not have (a dimension, a range value, an error number) is a `400`
with the usage error a local command prints. `--overview` reads
`GET /assets/{name}/partitions/overview?limit=N`. The suite compares each filter, order and
page, as text and as JSON, both ways ([Partitions: Listing keys](/reference/partitions/#listing-keys-barca-status-node---keys---overview---grid---key)).

`run -o value` on a parquet or pickle result prints the pointer, as locally. `barca.get(...,
server=True)` streams the artifact from `GET /runs/{run_id}/output`. For a
partitioned result it requests each listed key with `?partition=region%3Demea`
and returns a mapping of keys to decoded values. Keyed reads require the run
to remain in server memory. For large domains select a subset.
With `partition=` it asks for the values instead (`-o value`): the selected keys' values read on
the server, as JSON (a table as a list of row objects).

A draining server (one that is restarting) accepts a new `--server` run into its run queue
and says that the run waits for the next server, not for the runs ahead of it: `POST /runs`,
`GET /queue` and `GET /runs/{run_id}` carry `waiting_for: "restart"` (`null` otherwise;
experimental), and the client prints `[barca] run RUN_ID is queued behind a restart (position
N): the server at URL is draining and starts no run; it starts when the next server is up` on
stderr, in every mode. The wait lasts the whole drain (until the runs in flight finish, at most
`[server] drain_timeout`) plus the restart. With no next server the run stays queued in the
metadata DB and starts whenever a server next starts on it. The client keeps following it:
when the stream breaks it waits up to 60 seconds
(`BARCA_SERVER_RECONNECT`) for the server to come back and follows the same run id there, and
only then exits 3 ([Operating barca serve: Restarting without losing work](/reference/serve-ops/#restarting-without-losing-work)). On servers
advertising event resume in `/health`, reconnects send the last successfully processed
`Last-Event-ID`; older servers retain replay-count fallback. An attempt change resets live
presentation while following the same run ID, without submitting another run.

Replay is bounded to 65,536 events or 16 MiB per attempt and 64 MiB across the server. If
required events have expired, execution commands warn that their live transcript is incomplete
and poll the recorded outcome every two seconds. A healthy pending/running response can be
followed longer than `BARCA_SERVER_RECONNECT`; that setting limits transport outages, not run
duration. Ctrl-C still cancels the existing server run during polling. `barca logs -f --server`
requires a complete transcript and instead exits 3 on an unfillable replay gap, naming the
recorded-log command. The browser also marks incomplete replay and follows the outcome.
Nothing runs here either way.

`barca cancel RUN_ID --server` requests cancellation of a queued or running run.
Use `--json` for the server acknowledgement.

Ctrl-C (or SIGTERM) asks the server to cancel the run (`DELETE /runs/<run_id>`) and keeps
printing until the run has stopped; it then exits 130. A second Ctrl-C exits 130 at once, and
the server still stops the run.

## How long the client waits

Each request to a server (the health and version check before a run is submitted, the submit,
an inspection command) gets 30 seconds, connection included. A server that answers slowly, for
example over a large metadata database or while `barca gc` holds its lock, can take longer
without being down. Give it longer in `barca.toml` or the environment (a whole number of
seconds, at least 1; anything else is a usage error, exit 2):

```toml
[server]
url = "https://barca.internal.example.com"
request_timeout_seconds = 120   # BARCA_SERVER_REQUEST_TIMEOUT wins; default 30
health_timeout_seconds = 15     # this project's own barca serve, GET /health; default 5
```

A request with no answer in time exits 3 with `error: the barca server at URL did not answer
within N s`, says it may be slow rather than down, and names `BARCA_SERVER_REQUEST_TIMEOUT` and
`[server] request_timeout_seconds`. The settings do not change how long a client following a
run waits for a restarting server (`BARCA_SERVER_RECONNECT`), or the 120 seconds a ledger post
gets.

## Errors

| Situation | Exit | Message names |
|---|---|---|
| a request gets no answer within `[server] request_timeout_seconds` (default 30) | 3 | the server URL, the seconds waited, and the setting |
| the server cannot be reached, answers with something that is not barca, or speaks another API version | 3 | the server URL (and the request); remediation `--local` for a configured server |
| this project's own server (the project socket) stops answering mid-command, or is `--read-only` and the command writes | 3 (unreachable), 2 (read-only) | the socket path; remediation `--local` |
| a command waits 60 seconds for the metadata database's lock (`--local` beside a busy server) | 3 | the lock file and the process holding it (pid and command line, Linux only) |
| the server writes to another store (or another environment) than this project's `[remote]` (a local run) | 2 | both stores |
| a server is configured and the project has no `[remote]` (a local run) | 2 | the missing `[remote]` section |
| the post after a local run is refused (`409`, `413`), does not arrive, or cannot be sent to a server of 0.63 or earlier (too large for one request) | 0 (the run's own code) | the run id and why, on stderr; with several requests, which one failed |
| `POST /ledger/lookup` is answered `413` (a proxy that allows less than 1 MB) | 3 | the request's size |
| an error the server answers with (an unknown target, a task given to `get`) | as locally | as the local command prints it |
| a stream transport outage exceeds `BARCA_SERVER_RECONNECT` | 3 | the run id |
| `logs -f --server` cannot recover a complete replay | 3 | the run id and recorded-log command |

There is no silent fallback to this machine's ledger: two people who stop agreeing without
noticing is what the server exists to prevent. To run without the server, pass `--local`. A
`--server` run whose stream dropped continues on the server: `barca history --server` shows how
it ended, and `GET <url>/runs/<run_id>` has its full outcome.

## Python

```python
import barca

barca.get("daily_report", server=True)                      # the configured server
barca.get("daily_report", server="https://barca.example.com")
barca.run("deploy", server=True)
```

`barca.api` runs the binary. A configured server executes the request by default.
Use `server=False` for independent local execution. `barca.Client` is deprecated in favour of it.
Constructing one warns. There is no scheduled removal; a removal lands as a breaking change
in a minor release.

## Deploying and the HTTP routes

Run `barca serve --host 0.0.0.0` behind a private network or an authenticating, TLS-terminating
proxy; authentication defaults off ([Deploying barca serve](/deploying/)). Point clients at the
proxy's URL, prefix included; `https://` works for every request, ledger ones included.
Server URL userinfo is omitted from printed addresses in errors, announcements, ledger
warnings, stream-drop messages, SQL provenance and doctor output, including JSON. For example,
`https://user:password@host/barca` prints as `https://host/barca`. Requests retain the configured
credentials; the display change does not change authentication or pending-post matching.

For a bearer-authenticated proxy, set `BARCA_SERVER_TOKEN` in the client environment.
The CLI and deprecated Python `Client` send it as `Authorization: Bearer` on every server
request, including ledger requests, event streams and cancellation. URL userinfo instead
sends Basic credentials. Combining userinfo with `BARCA_SERVER_TOKEN` is a usage error
(exit 2); an empty value counts as unset, and any other token must be ASCII without whitespace or control characters.
These rules apply to URLs from `--server`, `BARCA_SERVER` and `[server] url` alike.
Redirects must stay within the configured origin and proxy path. Known credentials reflected
in HTTP errors are redacted. The reserved `BARCA_SERVER_TOKEN` variable is removed from
Python worker and transfer-helper environments.

### Loopback Host protection

A server bound to a loopback IP accepts HTTP Host names `localhost`, loopback IPs
(`127.0.0.1`, `[::1]`, with an optional port), and explicitly listed proxy names.
A foreign Host is refused with HTTP 403 before any route, including the UI and health.
This prevents a foreign website from using DNS rebinding to reach an unauthenticated
local server. The check applies with token authentication on or off.

For a reverse proxy that preserves its public Host header, list that exact DNS name:

```toml
[server]
allowed_hosts = ["barca.example.com"]
```

Names are case-insensitive; omit the scheme, port and path. Wildcards are not accepted.
Alternatively, configure the proxy to send `Host: localhost` to its loopback upstream.
The owner-only project socket is exempt. A non-loopback bind accepts any Host and keeps
its startup warning; restrict network access or enable tokens for that deployment.
HTTP/2 authority is checked too; a header-less HTTP/1.0 request has no Host to check.

### Opt-in project tokens

Set `[server] auth = "token"` in `barca.toml`, `BARCA_SERVER_AUTH=token`, or
`barca serve --auth token` (flag beats environment, environment beats TOML). The default
is `off`; only `off` and `token` are valid. Use TLS at the proxy for remote connections.
In token mode every API request, including health probes and event streams, needs a bearer
credential. The exact static UI files and `GET /auth/status` remain public.

On the deployed host, inside the deployed project, run:

```bash
barca tokens bootstrap
```

This local-only command prints one secret code to stdout. It replaces the previous
unconsumed code and expires after 15 minutes. `POST /auth/bootstrap` with JSON
`{"code":"<bootstrap code>"}` consumes it once and returns a connection token expiring
in 12 hours. Use that token as a bearer credential to create a named API token with
`POST /auth/tokens`, JSON `{"name":"laptop"}`. An optional future UTC `expires_at` sets
an expiry; omitted or null means **no expiry**. Creation returns the secret once.
The UI Connect screen accepts either a bootstrap code or an existing API token. Open
**API tokens** in the sidebar to create named tokens, copy each secret once, list metadata,
and revoke credentials. Tokens have no expiry unless you choose one; the creation form
states this explicitly. A bootstrap connection expires after 12 hours.

The browser keeps its connection in memory and tab-scoped session storage, keyed by server
origin and project prefix. Reloading retains the connection; **Disconnect** clears it and
the UI data cache without revoking the token. Authentication failure returns to Connect.
Token-mode requests, including fetch-based event streams, omit cookies and reject redirects.
No credential goes into a URL or localStorage. A script running in the same origin can read
tab storage: host untrusted projects on separate origins, and use TLS for remote access.

Every token grants the server's full capabilities, including token management. There are
no accounts or roles. Read-only mode still prevents pipeline writes but allows token
administration. `GET /auth/tokens` lists metadata; `DELETE /auth/tokens/{id}` revokes
idempotently. Losing every token is recoverable with a new local bootstrap. A reserved
bootstrap connection slot remains available at the 1000 ordinary token limit.

Auth state lives in owner-only `.barca/auth/`, shared across project environments and
separate from metadata backups. Preserve it separately when migrating; restoring metadata
cannot resurrect a revoked token. Unreadable/corrupt auth state fails closed. Secrets never
belong in URLs, logs, committed configuration or shell arguments. URL Basic credentials
and barca bearer mode cannot share one Authorization header; a layered proxy must forward
bearer credentials and use another mechanism for its own outer authentication.

Missing, invalid, revoked or expired tokens return 401 with `WWW-Authenticate: Bearer` and
the infra/exit-3 envelope. Token responses use `Cache-Control: no-store`. Revocation closes
local event streams; external changes and expiry are checked within one second even when
streams are idle. Auth-off mode rejects token administration.

| Route | Body | Answer |
|---|---|---|
| `POST /ledger/lookup` | `{"hashes": [{"node_id", "run_hash"}]}`, at most 2 MiB | `{"results": [{"node_id", "run_hash", "exists", "path", "format", "size_bytes", "digest"}]}`, one per pair, in order; only `exists: false` for a miss; `413` with the error envelope for a larger body |
| `GET /sql/views?files=a.py` | - | `{"views": [{"name", "node", "kind", "partitioned", "format", "files": [{"path", "partition", "content_hash"}], "stale", "run_hash", "fallback_keys"?, "absent_keys"?}], "missing": [{"name", "node", "command", ...}], "duplicates": [{"name", "ids"}]}`: which result each `barca sql` view reads. A partitioned asset's key is read at the result for the run hash the deployed code gives it; `fallback_keys` counts the files that are a key's latest successful result instead, `absent_keys` the current keys with no result |
| `GET /materializations?limit=N&offset=M` | - | `{"materializations": [...], "total", "limit", "offset"}`: step results, newest first (`barca.materializations`); `limit` defaults to 1000, at most 10000 |
| `POST /sql/query` | `{"query": "select ...", "limit": 1000}` | `{"columns", "rows", "total", "truncated", "hint"?, "notes"?}`: the document `barca sql --json` prints without its `view_notes` (the route reads no result view) and with `notes` (strings, which `barca sql` prints on stderr), for one `SELECT` over barca's tables (`barca.runs`, `barca.materializations`, `barca.nodes`, `barca.schedules`, `barca.ticks`, `barca.queue`); `400` for anything else or rows past 4MB, `408` past 5 seconds, `429` beyond four queries at once, `503` without DuckDB |
| `POST /ledger/refresh` | `{"run_id", "accepted_at", "nodes": [...]}`: the step ids a refresh is about to compute, at most 2 MiB; a larger refresh in several requests with the same `run_id`. `accepted_at` (Unix seconds) is required and not read: every success held for those ids is invalidated | `200 {"run_id"}` once the successes held for those ids are invalidated; `413` with the error envelope for a larger body; `403` on a `--read-only` server, `503` while it shuts down |
| `POST /ledger/runs` | `{"run": {...}, "steps": [...]}`: the run row and its step rows, at most 2 MiB; with `"partial": true`, the run row and some of its step rows, more to follow; `"part"`: the request's number among those of its run, from 1 | `201 {"run_id", "bytes_changed"}`, or `409` with the error envelope naming the node and nothing of the request recorded; `413` for a larger body; `400` on a server with no store, `403` on a `--read-only` one, `503` while it shuts down |

A repeated post of a run the server already recorded (same `run.run_id`) answers `201` with the
run it recorded, unless it names a step that is not one of that run's (`409`). A `partial` request records its step rows and no run; `run_id` in its answer
is the id the run gets when the request without `partial` arrives ("A run in several
requests", above).

`POST /sql/query` is the one route on which the server runs SQL, and never over results or
files. It is a read: a `--read-only` server serves it, and with `--auth token` it needs a token
like every other route.

- The query is one `SELECT` (DuckDB dialect) over `barca.runs`, `barca.materializations`,
  `barca.nodes`, `barca.schedules`, `barca.ticks` and `barca.queue` ([barca sql: barca's own tables](/reference/cli/sql/#barcas-own-tables)). `barca.queue` is the queue of `GET /queue` at the time of the query. `limit` defaults to 1000 and is at
  most 10000; `total` counts every row, `truncated` says rows were cut and `hint` what to send.
  `notes` appears when a table holds more than the 100000 rows the server loads of it.
  An answer holds at most 4MB of rows: a query whose first `limit` rows are more is refused
  (`400`) before they are read to the end, so neither the helper nor the server holds them.
- `400` with the usage envelope for anything else: a result view or another relation, a file or
  URL (`read_parquet`, `read_csv`, `glob`, a quoted path), a statement that is not a `SELECT`
  (`COPY`, `ATTACH`, `INSTALL`, `LOAD`, `PRAGMA`, `SET`, any write), a second statement, a write
  inside a `SELECT`, a SQL error, rows past 4MB, a query that needs more memory than the 1GB
  DuckDB is given (the helper stays). `408` when the query has not finished within 5 seconds,
  waiting for the helper and loading tables included: it is cancelled, not left running.
  `429` with `Retry-After: 1` when four queries are admitted already (one running, three
  waiting): a client sending slow queries holds four requests, never all of them.
  `503` when the server's Python environment has no DuckDB (`uv add 'barca[sql]'` there) or the
  helper stopped under the query; send it again.
- The boundary: the query runs in a helper process of the server (`python -m
  barca._sql_server`, one per server, started by the first query, started again if it dies,
  gone with the server). Its in-memory DuckDB holds barca's tables and nothing else, with
  external access off (no file, no network, no extension, and no statement turns it back on),
  a memory limit of 1GB, nothing spilled to disk, and two threads; each query runs in a
  read-only transaction, as it was sent (never pasted inside another statement). The helper
  runs in an empty directory of its own that is also its `HOME` (not the project, which it
  cannot import from, and not the server user's home), with DuckDB's secret and extension
  directories unset, and is given the server's `PATH`, locale, `PYTHONPATH` and `PYTHONHOME`
  but no other environment variable (no store credentials, no tokens). The server hands it
  rows: it never opens `metadata.db`, an artifact or the store. The server's own paths (project
  root, home, Python environment) are removed from DuckDB's error messages before they are
  answered.
- What it does expose: the rows of barca's tables, to whoever may call the route. Those hold
  the error text of failed steps and runs (whatever the pipeline's code put in an exception)
  and artifact paths, as `GET /history`, `GET /runs/{run_id}` and `GET /materializations`
  do; DuckDB's version and platform can be read too. Run the server with `--auth token` where
  that is not for everyone who can reach it.
- A table is handed over when a query names it and the metadata database, or for `barca.nodes`
  the graph, changed since it was (and `barca.nodes` at least every 30 seconds). A query on an
  unchanged server reads no database and computes no status. A query that calls `query(...)`
  or `query_table(...)` can reach a table without naming it, so every table is handed over for
  it. The helper has 60 seconds to take a table; one that has not is replaced.

The inspection routes (`GET /state`, `/nodes`, `/history`, `/stats/{name}` and the others the
CLI and the web UI read) keep what they computed until the sources or the metadata DB change,
and answer a request whose `If-None-Match` names their last `ETag` with `304` and no body. So
`barca status --server` against an unchanged project answers in milliseconds, whatever the
number of partition keys; a finished run or an edit is in the next answer. When deciding the
cache states takes longer than a second (a graph with a million partition keys), a request
after a change waits that second and is answered with the last result meanwhile; what is
running is always current. The routes read the metadata DB in place, beside the runs that
write it, including under `--read-only`. A current WAL database is opened through read-only
connections: its rows are never written, migrated or checkpointed, although SQLite can create
`-wal` and `-shm` beside it. A database needing migration (or not in WAL mode) is copied
on the blocking pool and migrated privately. A missing database stays missing.
Read-only servers warm status once at startup even while another process writes the DB,
then again after settled changes while clients poll.
`GET /state?targets=first,second` (experimental) computes only those targets and their upstream
dependencies, including durations; use full node ids when names are ambiguous. A target may be
a group id (`group:FILE:NAME`), meaning every node in the group, and `files=a.py` adds every
node of a source file: the UI scopes a group or pipeline that way, one short URL at any size.
An absent or empty `targets` computes every node. Unknown targets, groups or files answer
`404`; ambiguous names answer `409`.
The UI renders the graph, groups and sidebar counts from `/assets` and `/groups` first,
shows cache states as checking while `/state` runs, then fills them in without moving the
graph. A selected pipeline or group requests only its upstream cone; All pipelines requests
the whole graph, and so does the sidebar, once a minute, for its per-pipeline health dots (a
dot appears only when all of its file's state is known). A status error leaves source metadata visible with the error above it.
The sidebar is the UI's one navigation: Search (Ctrl/Cmd-K), then Assets, Runs, Schedules,
Tasks and Sensors with how many each lists, then the pipelines, then the docs, the connection,
the time zone and the theme; collapsed, it keeps their icons. A pipeline's count and dot are of
the open page's kind (assets, except on Tasks and Sensors), with the same state its header in
the table shows.
On a project with groups, select a member node in either List or Graph to run it from its
details panel (or the command palette, Ctrl/Cmd-K). Assets and sensors use cache-aware `get`;
tasks use `run`. Groups organize nodes and are not run targets. Outside a group, the Run at the
end of each page's toolbar runs what is open: `Run billing.py` gets that file's assets and
sensors, and `Run all` gets every one after a confirmation; its tooltip gives the count
(`Run all 8,070 assets, 1 sensor`, which leaves out tasks, as they run only by name).
Read-only servers disable the actions.
The selected node shows as running as soon as the server accepts it; View run opens its
durable status, steps and logs. Ungrouped list panels offer the same action.
The full schemas are in `specs/interfaces/server-api.openapi.yaml`; every route is
described at [Server API Endpoints](/reference/server-api-endpoints/).

### Data health

Each row of `GET /state` and each node of `GET /nodes` carries what `barca status --json` does:
`health` and `health_reason` (whether something needs doing about the node, and the rule that
decided it), `cause` (why a node that is not fresh is so: `catching_up`, `queued`,
`no_refresh_path`, `overdue`, `failing` or `undecided`), `root` (the upstream fact that
explains it: a failing node, a sensor's new value, changed code, a missing or paused
schedule, a run queue that is behind) and `gap_seconds` (its freshness gap), `signals` (what
its recorded results say about its data: `empty`, `rows_changed`, `behind_input`), `measured`
(whether its rows were counted at all; `null` for a task or sensor), `last_check` (what the
newest tick that checked the node found, and when; `null` when no retained tick did) and
`refresh_path` (the schedule whose tick will bring it up to date, its next tick, and the ticks
that already missed it; `null` when none will), and the times: `stale_since` (since when it is
out of date), `expected_fresh_at` (when a run is expected to leave it fresh, an estimate) and
`recheck_at` (when a tick next looks at it, where no fresh time can be promised). They are
computed in barca from facts the metadata DB holds, never by reading an
artifact, and are the same on every surface: [barca status: Fields and JSON: Health](/reference/cli/status-fields/#health), "Cause",
"Root" and "Data signals and coverage", has the tables. `GET /nodes` also has
`data_coverage`, `as_of` and `rollup` (the scope summed) beside `summary`; its `as_of` is the
start of the current minute on the server's clock (the instant `gap_seconds` is read at), so
an unchanged poll within a minute is a `304`.

The server classifies per answer, on its clock and in its `--timezone`, so a schedule that
misses its slot turns its node `behind` (`health_reason: "schedule_late"`) without a change to
the database, and a paused schedule is never late. A node whose state the server cannot
decide (`unknown`) and that the last tick found up to date is `ok` with `health_reason:
"checked_up_to_date"`, on a `--read-only` server too: it reads the ticks the scheduling server
recorded, and the web UI's node panel reads "checked 3m ago, up to date". The check expires
when the next tick is overdue ([barca status: Fields and JSON: Last check](/reference/cli/status-fields/#last-check)); the tick record is
read once per change of the metadata database, not per poll. A `--read-only` server runs no
scheduler, so its `refresh_path.live` is `false`; for the cause it reads the same tick record:
a schedule that fired its newest slot proves a scheduler is running, and the node reads
`catching_up` or `queued` as on the scheduling server instead of `no_refresh_path` with the
root `scheduler_off` ([barca status: Fields and JSON: Cause](/reference/cli/status-fields/#cause)). It gives no `expected_fresh_at`.
An empty `signals` on a row with `measured:
false` says nothing was counted, not that the data is fine; the web UI states the coverage of
the open scope ("7 of 556 measured") beside its causes.

`GET /state/rollup` (experimental) is those rows summed: one tree of everything in scope, its
groups, the source files of the nodes in no group, and the nodes, each level the exact sum of
its children, in nodes (`nodes`, `health`, `causes`) and in assets (`assets`, `asset_health`,
`asset_causes`), with `gap_seconds` and `unbounded`, the scope's `data_coverage`, and `roots`:
what holds the nodes that are not fresh, ranked, each with the nodes it holds by cause, its
gap and the `action` that clears it (`wait`, `run`, `add_schedule`, `resume_schedule`,
`start_server`, `fix_failure`, `raise_max_runs`; a `command` that names `--server`, and the
typical compute time of what it holds). Every node that is not fresh is under one root. It
takes the scope of `GET /state` (`?targets=`, `?files=`), is the document `barca status
--rollup --json` prints ([barca status: Fields and JSON: The rollup](/reference/cli/status-fields/#the-rollup)), and is what the web UI's
health map, health bars, group rows, to-do list and failures list render, so the map, the bars
and the CLI state the same numbers. An entry's `not_fresh` and `held_by` say how many of its
nodes are not fresh and which roots hold them there, so the page's list for an open group is
that group's entry, not a filter in the browser. It sums the status result `GET /state` is built from: no
status is computed for it. Its `as_of` is the start of the current minute on the server's
clock, so an unchanged poll within a minute is a `304`; `gap_seconds` is read at the start
of the minute on every route for the same reason. Each row's `root` names what holds it; the
web UI reads it instead of walking the graph.

```bash
curl -s localhost:8274/state/rollup | jq '.entries[0] | {nodes, assets, health}'
curl -s 'localhost:8274/state/rollup?targets=total' | jq -r '.roots[] | [.nodes, .node, .detail] | @tsv'
curl -s localhost:8274/state/rollup | jq -r '.roots[] | [.nodes, .kind, .node, .action.kind, .action.command // "-"] | @tsv'
curl -s localhost:8274/state | jq -r '.[] | select(.cause) | [.cause, .root.id, .gap_seconds, .id] | @tsv'
curl -s localhost:8274/state | jq '.[] | select(.signals != []) | {id, signals}'
curl -s localhost:8274/state | jq 'map(select(.kind == "asset")) | {assets: length, measured: map(select(.measured)) | length}'
curl -s localhost:8274/nodes | jq '.data_coverage'
```

A scheduled node's row also has `prev_run`, the cron's most recent fire time at or before now,
beside `next_run` (RFC 3339 UTC, calculated in the server's `--timezone`), `late_since`: the first slot
after its schedule's newest recorded decision, when that slot has passed, and a
`schedule` block, the one `barca status --json` prints, whose `late` says whether the schedule
is late ([Scheduling With Cron](/scheduling/), "A schedule that missed its slot"). `late_since` is
`null` while on time, while the schedule is paused or held and when no tick is recorded. The web
UI shows a schedule as `late by 12m` when `schedule.late` is true and compares no times itself.
A `--read-only` server reads the same runs and run queue from the shared metadata, so its
answer is the scheduling server's, with slots in its own `--timezone`.


### Cached reads and execution capacity

Ordinary server `get` requests whose selected plan is provably cached use the same
retained-artifact read operation, under request freshness rules. They do not wait for a run
slot or allocate a pipeline worker. Four artifact reads may proceed at once per server,
shared with explicit cached-only reads and independent of execution capacity. Store fetches
count as reads and refresh their retention stamps; active reads pin their selected artifacts
and retain completed inodes in process-owned staging through concurrent GC.

A miss, stale result, explicit refresh, or a plan requiring sensor execution or dynamic key
resolution follows normal execution admission. Executable pickle reconstruction also follows
normal admission; the read path never imports project code. Static selections, including whole-file requests, traverse artifact metadata in pages of
128 keys with one retained inode at a time. The existing output listing limit affects only
presentation: a larger unselected cache hit returns its usual partition counts, while an
explicit selection returns every selected key. Freshness and selection semantics are unchanged. Cached-only reads continue to return latest successful
results even when stale.

Ordinary reads retain the run ID, event, history and output contracts; a cache hit can already
be complete when its accepted run handle is returned.


### Cancellation ownership

`GET /runs/{run_id}` includes `control`: `cancellable` is true only while the answering
server owns the pending or running run; `owner` describes who holds it and `reason` explains
why cancellation is unavailable. This is independent of authentication and read-only mode.
A CLI run on the same project is visible but must be stopped in its owning process. The server
never signals a PID read from history. DELETE of an unowned live run returns 409 with that
owner; an interrupted run points to `barca history --reconcile` instead. The UI displays the
reason instead of offering Cancel for these runs. The same `control` accompanies run-list rows,
queue entries, and each node's `running` badge. Cancel is reachable on these surfaces and on the
notice after starting a run, with the same confirmation dialog. While health or ownership is
unknown, Cancel stays visible but disabled and explains what is being checked.

## Ledger graph checks

A client using `--ledger` compares its graph digest with the server before
execution. An empty `POST /ledger/lookup` with `{"hashes":[]}` returns the
current `graph_digest`. Upgrade clients and the server together. A client refuses to run if the server
does not confirm the digest. Refresh requests and posted runs must carry their
original digest. A missing or stale digest on write returns HTTP 409. Sync
the sources and recompute, or use `--local` for independent work.

## Graph revisions

`GET /project/version` returns `number`, `digest` and `graph_digest`. A writable
server records a revision on the first stable load and whenever its graph or the
loaded Python and SQL sources change. Reverting a change gets a new number with
the earlier digest. The ledger uses `graph_digest` to compare definitions across
machines. Neither number enters the cache key of an individual step.

The server stores its receipts and snapshots under `metadata.db.graphs/` beside
the environment's database. These include source code. Protect them like the
checkout and retain them separately from database backups. Read-only servers
never allocate numbers. Their number is null if the current digest has no
matching current receipt. Managed release and patch numbers below name operator
activations and are scoped to their own store.

## Trusted operator deployments

Use `python -m barca.deploy` for a single POSIX host with a private store per
environment, outside the source checkout. Only operators trusted to execute
arbitrary Python on that host should receive write access. Review the code and
bundle before activation. Even verification can execute it with the operator's
filesystem, network and environment access. There is no sandbox or HTTP upload.
Keep receipts and bundles private because they can contain source and data.

```sh
python -m barca.deploy release /srv/store ./repo --reason "reviewed release"
python -m barca.deploy serve /srv/store --port 8274
```

From an operator machine, use an SSH alias with noninteractive access to the
host. Install Barca in the host interpreter. Use an absolute remote store path
and pass `--host-python /srv/venv/bin/python` if `python3` on that host does
not have Barca installed. The remote command uses isolated Python mode.
Project HTTP tokens grant no SSH access.

Pull the current sources and receipt together. Edit the checkout, build locally,
review the candidate and submit it for host verification.

```sh
python -m barca.deploy pull /srv/store checkout --host production > parent.json
# Edit checkout, then build and review patch.json before applying it.
python -m barca.deploy build checkout --parent parent.json --target report > patch.json
python -m barca.deploy patch /srv/store patch.json --host production --restart --reason "incident 123"
python -m barca.deploy current /srv/store --host production
```

The bundle travels on SSH standard input. The host verifies the original
parent, replays results and allocates the deployment number. If the connection
drops, check the current receipt and retry the identical patch file and reason.
A source edit inside the active generation blocks graph loads, pull and activation until the
operator restores the recorded files. `python -m barca.deploy snapshot /srv/store`
exports the receipt and recorded manifest from a consistent deployment.

For manual transfer, export the active source and receipt on the host, then
transfer both to the client through a trusted channel. Edit and build there.

```sh
python -m barca.deploy pull /srv/store checkout > parent.json
python -m barca.deploy build checkout --parent parent.json --target report > patch.json
```

Add `--server http://localhost:8274 --input source` to fetch upstream artifacts
for local computation. Repeat `--target` or `--input` as needed. JSON, CSV and
Parquet inputs can be scalar or partitioned. Pickle inputs require
`--trust-pickle` because loading them can run code on the client. Use this only
with a trusted server. Local builds suppress sinks unless you pass
`--publish-local DIR`.

For example, `--input sales --partition region=eu` imports the selected sales
keys and computes that slice of the target. The client reads each artifact
from the same run and pins it in a temporary workspace. If a pin needs
a runtime list of keys, the client imports that source first. Each input
can contain up to 32 MiB of artifact bytes. The bundle carries
input digests and versions. Patch replay verifies them before activation.
For partitioned inputs, upgrade the server and client together. The server
must list the requested keys. Select a smaller slice for large inputs.

To publish a result on the running host without deploying your code, use the
following commands with an active `barca.deploy serve` instance.

```sh
python -m barca.deploy build checkout --parent parent.json --target report --server https://barca.example.com --input source > result.json
python -m barca.deploy publish /srv/store result.json --host production
```

The SSH command sends the parent, imported versions and computed results. The
host uses its owner-only project socket. HTTP tokens cannot authorize this write.
The host trusts the operator's result and checks its digest, deployment,
imported run hashes and pauses. The server supplies the destinations, including
server-only sinks. Build includes every result key by default. Add
`--partition region=eu` to the build command to update only that selection.
The host checks each key against the deployed partition dimensions and static
values before writing. JSON, Parquet and CSV use the regular file and dataset
writers. Pickle artifacts can only be copied to matching files. The host never
unpickles them. The 32 MiB bundle limit includes base64 encoding and source.
Publication leaves pins, deployed code and cached asset values unchanged.
An ordinary get can publish the deployed result again. Targets and destinations
are written separately, so a failure can leave some destinations updated.

For a code change, the operator transfers the reviewed bundle back, drains and stops the managed
server, then runs these commands on the host.

```sh
python -m barca.deploy patch /srv/store patch.json --reason "incident 123"
python -m barca.deploy current /srv/store
python -m barca.deploy serve /srv/store --port 8274
```

To automate the stop and start, add `--restart` to `patch` or `release` while
the managed launcher is running. The launcher drains its child and starts the
active generation when the operator releases the lock. Expect downtime during
verification and startup. On rejection the previous generation remains active.

Activation serializes version allocation, checks the complete parent receipt,
replays submitted results with sinks disabled and rejects changed inputs or
values. On a stale parent, pull again, reapply the edit and rebuild. Retrying
the identical request returns its original receipt. A patch must preserve node
IDs and kinds. The next release replaces the patch. Pins survive both operations.
Server publication follows the next eligible get or automatic refresh. With
`--no-schedule`, request the asset explicitly. Managed servers reject ledger
writes and dynamic submissions.

The snapshot includes Python files and helpers, excluding hidden directories,
build outputs and virtual environments. Install dependencies separately on both
machines. Generations use an empty project configuration and local storage.
Allow space for a copy of state and relative outputs per generation. Paths
inside a generation change on activation. Old generations are retained.
The bundle limit is 32 MiB. Use the launcher for all access to this store.

## Submitted graphs

Experimental. A running server also takes nodes as JSON. List the files whose functions a
submission may call in the server's `barca.toml`:

```toml
[server]
operations = ["ops.py"]
```

`ops.py` is ordinary Python, with or without decorators:

```python
def iris():
    return [{"species": s} for s in ("setosa", "versicolor", "virginica") for _ in range(50)]


def counts(rows):
    return {s: sum(r["species"] == s for r in rows) for s in {r["species"] for r in rows}}
```

Start the server (`barca serve ops.py --auth token`) and send it a graph document
([barca graph](/reference/cli/graph/) has the format; no `code_digest` is needed here):

```json
{
  "schema_version": 1,
  "graph_id": "flowers",
  "nodes": [
    {"id": "raw", "kind": "asset", "runtime": "python", "output_format": "json",
     "content": {"source_file": "ops.py", "function_name": "iris"}},
    {"id": "species", "kind": "asset", "runtime": "python", "output_format": "json",
     "content": {"source_file": "ops.py", "function_name": "counts"},
     "inputs": {"rows": {"node": "raw"}}}
  ]
}
```

```sh
barca graph flowers.json --submit=https://barca.example.com
# Or with curl
curl -H "Authorization: Bearer $BARCA_SERVER_TOKEN" -H 'Content-Type: application/json' \
  --data-binary @flowers.json https://barca.example.com/dynamic
```

The answer is `{"graph_id": ..., "revision": ..., "nodes": 2}`, 201 the first time and 200 on a
retry. From then on `species` is a node like any other:

```python
barca.get("species", server="https://barca.example.com")
```

- The server keeps one graph: its project's nodes and one document per `graph_id`. Submitting a
  `graph_id` again replaces its nodes; submitting it with `"nodes": []` removes it. Node ids are
  shared: a document cannot use another's, or the name of a project node.
- A document is accepted or refused as a whole (400, naming the node). Nothing changes on a
  refusal.
- A document can call public top-level Python functions (no leading `_`) from listed files.
  It can also name a listed `.sql` file with `runtime: "duckdb"` and
  `"content":{"source_file":"approved.sql"}`. The server supplies the code in both cases.
  Submissions cannot declare sinks.
- Anyone who can submit can call any of them with arguments of their choosing: static partition
  keys are passed to the function as written in the document, and any node's output can be wired
  into any parameter. List only files written for that, and require a token.
- Editing an operation, or the project code it uses, makes its results stale like any edit.
- A queued or running run keeps the revision it was accepted with.
- Schedules, partitions, batching and `collect` work as in Python. Project Python reads a
  submitted node with `asset_ref("species")`; `partitions_from()` cannot name one.
- Submissions are kept in `.barca/dynamic/` and survive restarts. They are not in the artifact
  store's backup, so keep `.barca/` on a disk that outlives the server, or submit again.
- Commands that load files on their own machine (`list`, `plan`, `get --local`) do not see
  submitted nodes. If a later edit stops a document linking (a renamed operation), `/health`
  reports it in `load_errors` as `graph:<graph_id>` and the rest keeps working.

## Manual and paused inputs of server runs

`POST /runs` is cache-aware by default. `include_manual: true` brings Manual assets up to
date and runs Manual upstream tasks; current assets still use the cache. `refresh_all: true`
is a hard refresh of the cone, including Manual nodes. Paused inputs remain held in both
cases. A paused input without a readable result fails the run. `allow_paused: true` permits
paused targets only; it does not resume or recompute their paused inputs. Whole-file/project
requests skip paused targets unless overridden. Prediction and queue recovery preserve these rules.


### Replaying a recorded request

`POST /runs/{run_id}/replay` accepts `{"cache":"original"}` to replay the recorded
request, `{"cache":"cached"}` to reuse successful work, or `{"cache":"refresh_all"}`
to recompute the selected cone. All three preserve the original partition selection (with its
`with_upstream`), batch
settings, Manual/pause overrides and tick rules. Add `"step":"pipeline.py:node[region=emea]"`
to narrow to one recorded step. A task follower is retried as a task. The new request uses
the current caller's identity and a new refresh cutoff. Older runs with no recorded scope
return 409; start a new request with explicit targets and options instead.

See also: [Scheduling With Cron](/scheduling/), [Remote Storage](/reference/remote-storage/), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs server-mode`.*
