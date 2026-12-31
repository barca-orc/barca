---
title: "barca pause and resume"
description: "Containing an incident: barca pause and barca resume, and what scheduled runs and requests do with a paused asset."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/incidents.md
---

<!-- Generated from crates/barca-cli/docs/incidents.md (barca docs incidents). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

To hold the entire graph, run `barca pause '*' --server`. Quote the star so the shell
passes it literally. A server `get` reads the existing asset even after a code change or
a refresh request. A missing value cannot be computed while paused. Scheduled work
skips its targets. `barca resume '*' --server` lifts the graph pause and preserves
individual pauses. The wildcard survives restarts and covers new definitions too.


When an asset is failing or producing bad data, an operator holds it back on the server so that
scheduled runs stop computing it (and what reads it) until it is fixed. A pause names a node, a
node and everything below it, or every node of a file. Pauses are experimental (new in 0.41).

```bash
barca pause clean --server                 # scheduled runs skip clean until it is resumed
barca pause clean --downstream --server    # clean and every node below it
barca pause pipeline.py --server           # every node defined in pipeline.py
barca pause clean --downstream --dry-run --server   # pauses nothing: what the pause would cover
barca pause --server --json                # {total, paused: [{id, paused_at, via}], schedules: [{id, paused_at, until}]}
barca resume clean --server                # the next tick computes clean again
barca resume clean --downstream --server   # clean, and the nodes below it that its pause holds
barca resume --all --server                # every paused node
```

`barca pause` and `barca resume` act on the server named by `--server`, `BARCA_SERVER` or
`[server] url`; without one they are a usage error (exit 2), because only a server runs anything
on a schedule. The same is `GET /pauses`, `POST /pauses` (`{"target", "downstream"}`) and
`POST /pauses/resume` (`{"target", "downstream"}` or `{"all": true}`). A target is named as for
`barca get` (a name, or the full id when the name is ambiguous); one that ends in `.py` names
every node of that file. A `--read-only` server refuses both with `403`.

## What a pause would cover

`barca pause TARGET [--downstream] --dry-run` pauses nothing and prints what the pause would
cover; with `--json`, the answer of `barca pause --json` plus `covers` (`GET
/pauses?target=TARGET&downstream=true`, which a `--read-only` server answers too):

```json
{
  "total": 0,
  "paused": [],
  "schedules": [],
  "covers": {
    "targets": ["pipeline.py:clean"],
    "downstream": ["pipeline.py:report"],
    "schedules": [{"id": "pipeline.py:inbox", "relation": "target"}]
  }
}
```

`targets` are the nodes the target names (one node, or every node of a file) and `downstream`
every node below them, both in dependency order; `downstream` is empty without `--downstream`.
`schedules` are the schedules whose ticks reach a covered node, sorted by id, each with how its
ticks touch what the pause names, the first that applies:

| `relation` | The schedule |
|---|---|
| `self` | is of a node the pause names |
| `target` | has a named node as a target of its ticks: every tick brings that node up to date |
| `input` | reads a named node in its ticks (a target of the tick is below it) |
| `downstream` | reaches none of the named nodes, only nodes below them |

The schedules are found by the scheduler's own walk of the graph ([Scheduling With Cron](/scheduling/)), so
one is listed exactly when a tick of it would plan a covered node: a schedule above a `Manual`
asset does not reach that asset, only the `Always` nodes below it. It is read from the graph
alone. A node that is pinned or already paused stops a tick's walk at run time, and that is not
accounted for: the list can name a schedule whose ticks are already held back by another pause.
The web UI's "Blast radius" and its incident controls show this answer.

## What a pause does

Pauses are rows of the metadata DB (`asset_pauses`), so a restart or a deploy keeps them.

- **A scheduled tick** does not compute a paused node. When the tick's scheduled node, or one of
  the other `Always` nodes the tick reconciles, is paused, its step is `skipped` with reason
  `paused` and a detail naming the command that resumes it. A paused node upstream of a
  node the tick computes is read as it is, like a `Manual` node: its last result is used, and
  it is not recomputed. When a paused node upstream has never been computed, the node that reads
  it cannot run and is skipped with reason `paused` too. A sensor-driven tick is a tick of the
  sensor's schedule and follows the same rule.
- **A request** (`barca get`, `barca run`, `POST /runs`, the web UI's Run button) that names a
  paused node as a target is refused (exit 2, `400` over HTTP) unless it says it means it:
  `--allow-paused` on the command line, `"allow_paused": true` in the body, a confirmation in the
  web UI. A local `barca get` checks the pauses of this machine's metadata DB.
- **After `barca resume`**, the next tick that reaches the node decides it as any other node:
  it is computed when its inputs or code changed while it was paused, and then so are the
  `Always` nodes below it that the tick reconciles. When nothing changed, nothing is
  recomputed. A node read while paused is never recorded as proven fresh, and resuming forgets
  the recorded freshness proofs, so the first run afterwards checks every node against the
  cache once.

```bash
barca get clean pipeline.py --allow-paused   # run it by hand even though it is paused
```

Resuming lets the next tick compute the node again. The ticks it skipped while paused are not
caught up. A pause is separate from a schedule's pause (`barca pause --schedule NODE`, `POST
/schedule/{id}/pause`: it holds back one scheduled job's ticks, [Scheduling With Cron](/scheduling/), "Pausing
one schedule"; `barca pause` with no target lists both kinds) and from the run queue's pause (`barca queue pause`, which holds
back every queued run); the web UI's asset panel offers all three in one place.

## Overlapping pauses

A node has one pause, recorded with the target that paused it (`via` in `barca pause --json`).
A pause that names a node takes it over from an earlier pause; a `--downstream` pause leaves a
node below its target that is already paused with the pause it had. `barca resume TARGET
--downstream` resumes the nodes `TARGET` names, whatever paused them, and below them only the
nodes whose `via` is `TARGET` (another spelling of it counts: `clean` and `pipeline.py:clean`
are one target). So a hold set on its own outlives the resume of an incident's `--downstream`
pause above it:

```bash
barca pause report --server                # an operator holds report
barca pause clean --downstream --server    # an incident: report already paused, keeps via report
barca resume clean --downstream --server   # resumes clean; report stays paused
```

Known limitation: when two `--downstream` pauses overlap, the nodes below both keep the first
one's `via`. Resuming the first with `--downstream` lifts them, and only the inner target stays
paused; pause it with `--downstream` again afterwards to hold them. `barca resume --all` lifts
every pause.

## Known limitations

- A request that does not name the paused node (`barca get` with no target, a run of a file, or
  a run of a node downstream of a paused one) computes it as usual: only scheduled ticks skip a
  paused node that is not a target.
- `--downstream` pauses the nodes below the target when the pause is made. A node added below it
  later is not paused.

See also: [Operating barca serve](/reference/serve-ops/) (the run queue), [Scheduling With Cron](/scheduling/) (schedules and their pause), [Server Mode: a Shared Ledger and --server](/reference/server-mode/).

---

*The same text is in your terminal: `barca docs incidents`.*
