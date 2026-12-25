---
title: "Discovery"
description: "Which files make up a barca project: the root, tree walks, [discovery] in barca.toml, and node ids."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/discovery.md
---

<!-- Generated from crates/barca-cli/docs/discovery.md (barca docs discovery). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

A barca project is a directory tree. Every command reads the `.py` files in it that import
barca and builds one DAG from all their `@asset`, `@task` and `@sensor` functions. You do not
pass the file list: `barca list`, `barca run validate`, `barca get total` work from anywhere in
the project.

```bash
barca list                       # every node in the project
barca run validate               # the task `validate`, wherever it is defined
barca get total pipelines/       # only files under pipelines/
barca get total pipeline.py      # this file, plus the files it imports inputs from
```

## The project root

The root is the nearest directory at or above the current one that holds a `barca.toml`;
without one, the current directory is the root. Barca changes into the root before it does
anything, so `.barca/`, node ids and the working directory of your steps are the same wherever
you run it ([Where Things Live](/reference/layout/)). Put an empty `barca.toml` at the top of a
project to anchor it.

## What a walk finds

With no file arguments, barca walks the whole root. A directory argument walks that directory.
A walk keeps a `.py` file only if a line starts with `from barca` or `import barca`, or if the
file star-imports a project module with such a line (`from common import *`, where `common.py`
has `from barca import asset`), directly or through that module's own star imports, and has
something that can be barca's: a line that starts with `@` (a decorator) or the word `group`.
Such a file gets barca's names through the star import, so the walk reads it as it is read
when named: its nodes are listed, or an error says why barca cannot tell what the star import
binds ([Assets, Sensors and Inputs](/reference/assets/)). The modules are found without importing anything, on the import
path a step of the file would have. Helper modules, notebooks exported to `.py` and scratch
scripts are never parsed as pipelines (they are still read when a step imports them, for
cache hashing).

Both tests read the text of the file and parse nothing. A star import is found at the start
of a line, after a `;` or a `:` (`import os; from common import *`, `try: from common import
*`), written with tabs, continued with a backslash (`from common \` / `import *`) and after
a byte order mark; a byte order mark before a first line `from barca import asset` is not
part of the line either. Text of that shape inside a string or a comment counts too: such a
file is read and has no nodes.

A walk does not read:

- a file whose star imports reach only modules that are not the project's (installed,
  missing) or project modules without such a line;
- a file that reaches such a module and has no decorator line and no `group`: a settings
  module that star-imports another, the modules in the middle of a chain. (A `group(...)`
  declared under another name, `from barca import group as g` in the star-imported module,
  in a file with no decorator is the one thing this leaves out.)

Its decorated functions are not listed and nothing is reported. Name the file on the command
line, or give it an import line of its own.

A file kept for its star import is read like any other, and one file that cannot be read
fails the command (exit 2, no nodes printed; a server reports it in `load_errors` and keeps
the rest). That includes layouts a walk passed over up to 0.63.9, each with its example and
its fix in [Assets, Sensors and Inputs](/reference/assets/): a chain of star imports two or more deep (`leaf.py`: `from m1
import *`, `m1.py`: `from m0 import *`, `m0.py`: `from barca import asset`; also `from pkg
import *` where `pkg/__init__.py` has `from .common import *`), a sibling module in a
directory that is not a package (`jobs/use.py`: `from common import *` with `jobs/common.py`
a pipeline file), a syntax error in the file, and a file that is not a pipeline whose bare
`@task` only a star import of a project module barca does not read can bind. To pass over
such a file again, exclude it:

```toml
[discovery]
exclude = ["leaf.py", "jobs/use.py"]
```

A walk skips:

- directories whose name starts with `.` (`.venv`, `.git`, ...), and `__pycache__`, `venv`,
  `node_modules`, `site-packages`, `build`, `dist`, `tests`, `test`;
- files named `test_*.py`, `*_test.py`, `conftest.py`, `setup.py`.


Directory symlinks are followed only when their resolved target stays inside the resolved
project root; ancestor loops, dangling links and links to outside directories are skipped.
Include and exclude patterns match the symlink path, and built-in directory exclusions still
apply. Per-file `.py` symlinks and explicitly named files may point outside the root.

One-shot commands report a file that imports barca and fails to parse as an error
(exit 2) naming that file. `barca serve` keeps healthy definitions loaded and excludes
invalid sources and graph-dependent definitions, including dependents in otherwise
valid files. Unrelated definitions in those files remain available. Startup stderr,
`GET /health`'s `load_errors` and the UI identify unloaded sources and affected node
IDs. `/state` remains an array of loaded node states. With `--watch`, repairing or
removing configured source refreshes these diagnostics and schedules; newly added
files still need a restart, except for what a loaded file names in them (below).
Arbitrary Python import failures remain run errors:
static loading does not import modules to prove they execute successfully.

The server keeps its graph until a file it was loaded from changes: the files it was
started with, the helper modules its steps import, a pipeline file read because a loaded
file takes an input from it or names one of its nodes in a `group(...)`, and each path
where such a module was looked for and not found. A request that reads the graph loads it
again when one of them changed, appeared or was deleted, so a file that did not load
because a module it names was missing loads once the module is there. `GET /health`
reports the last load and starts none.

Whether a file changed is read from its size, its times and its inode, as they were just
before the load read the file and as they are afterwards; the clock is not consulted, so a
file dated in the future is not a changed file. A graph answers requests without being loaded
again once its files have been still for two seconds. A file the server was started with
whose modification time is in the future never has been, and each request that reads the
graph loads it. `GET /state` reads through a cache of its own with the same rule for
every file the load read, so a helper module dated in the future costs each `GET /state` a
load too (seen: 2 to 3 s a request with a helper dated one hour ahead, as on 0.63.5).

When a file changes, appears or is deleted while the graph is being loaded, the server
loads once more before it answers, so the request sees the files as they are. It does that
once. If a file changed during the second load too, or during the load before this request,
the request is answered with the graph it has, which may be the one from before the last
change. Nothing keeps such a graph: the next request loads again, on every route, and the
scheduler reads its jobs again every five seconds until a load ends with its files as it
found them. A read of the jobs that fails changes nothing: the scheduler keeps the jobs it
has, prints `[barca] scheduler load failed: ...` once for as long as the failure stays the
same, and reads again every five seconds until a load succeeds. With `--watch`, the watcher loads again once such files have been quiet for a
moment, and after one second when they are not: while a file keeps changing it loads, waits
a second and loads again, so a change to another file shows on `GET /health` after about two
loads and that second (`graph_stale` stays `true` until the files are still). Files that are
rewritten all the time (a generated module, a sync tool) therefore cost each request one
load, not several.

With `--watch` those files are watched too, and a change to one reloads the graph and the
schedule without a request. Outside the directories of the files the server was started
with, a write to any other file loads nothing. After each load the server watches the
directories of the files that load read and stops watching the ones no file was read from
any more; once they are watched it looks at the files again, so an edit made between the
load and that moment is loaded too. For a directory that did not exist at the last load it
watches the nearest directory above it that does, up to the project root: when the missing
directory is made the graph loads again, and its files are watched like the others. Deleting
a watched directory, or renaming it away or back, reloads too. The directory of a file the
server was started with is watched for in the same way when that file is outside the
project root (`barca serve ../ext/base.py --watch`): deleting the directory and making it
again each reload.

A file event is a hint the system may not give, so the watcher also looks at the files for
itself. Every five seconds it asks for the state of each file the graph was loaded from
(one `stat` each; nothing is read) and loads when one of them changed, appeared or was
deleted. With 200 followed directories on macOS a look takes about 2.5 ms of CPU: an idle
server used 0.27 s of CPU in five minutes, against 0.12 s without the look. It looks at once when the system says that events were lost (macOS when its
event queue overflows, Linux at `fs.inotify.max_queued_events`). So a change no event
reported is loaded within about five seconds, where it used to wait for the next request:

- macOS drops file events while the machine is busy and says nothing. Seen at a load
  average of 25 to 60 (other builds running): the watcher missed edits in watched
  directories, and a second listener on the same directories, independent of the server,
  missed the same ones. At a load of 25 and below neither missed any in 75 runs.
- A directory that is not watched reports nothing (the limits below).
- A filesystem that reports no events at all (a network mount, a directory shared into a
  container) is covered by the same look. That case was not run.

After a load that fails outright (`[barca] source reload failed: ...`) the watcher does not
look again by itself, since each look would start the same load: the next event, the next
request or the next load does.

`GET /health` says how much the watcher watches: `"watch": {"directories": 32,
"unwatched": 25}` is the number of directories it needs to watch for the loaded graph and
how many of those it does not watch. `unwatched` above 0 is the state the stderr line
below reports. The field is absent from a server without a watcher: one started without
`--watch`, or one that printed `[barca] watch disabled: ...`. Experimental.

Limits of `--watch`. In each case the next request that reads the graph sees the files as
they are; what is late is the watcher's own reload, and with it the schedule and
`GET /health`, by up to about five seconds (the watcher's look at the files) where no
event comes:

- A missing directory outside the project root is watched for only when it is the directory
  of a file the server was started with. Other files are not read from outside the root at
  all by a server: an input or a group member that leads there is reported as not loaded.
- A directory the graph is read from that is a symlink, pointed at another directory later,
  has no event the watcher takes for a change: its look at the files loads it within five
  seconds. Edits to the files behind the link are loaded at once.
- On macOS each watched directory holds one open file descriptor for itself, one for each
  directory above it and two more: 17 for a directory 14 levels below `/` (measured on
  macOS 26). A process started by launchd may open 256 files (soft limit; the hard limit
  is usually unlimited there). When `--watch` starts on macOS the server raises its own
  soft limit to the hard limit, and to 8192 at most, and says so:
  `[barca] watch: open file limit raised from 256 to 8192`. macOS itself then adds 2304 to
  the soft limit of a process when it starts its first file-event stream, up to the hard
  limit, whatever the limit was: such a server ends at 10496, and one started at 20000 at
  22304. The workers the server starts inherit that limit (through 0.63.9 they inherited
  2560 under `--watch`, and 256 without it).
  Watching uses at most half the limit, and no more than leaves 32 descriptors free beside
  what else is open. The directories that do not fit are not watched: the directories of
  the files the server was started with come first, then the others in the order of their
  paths. One line on stderr says how many are not watched, names three of them and gives
  the reason; it is printed again only when the directories that are not watched change,
  and `[barca] watch: every directory is watched again` when none is left:

  ```
  [barca] watch: 25 of 32 directories are not watched: h14, h15, h16 and 22 more (open file limit 256: raise it with `ulimit -n` before starting the server). Edits there are loaded within 5 s, or by the next request.
  ```

  That is what a server prints whose hard limit is 256 too (`ulimit -n 256`), with 30
  followed directories 14 levels deep: 7 of 32 directories watched, 144 descriptors open.
  0.63.9 exited there on SIGSEGV or SIGBUS after its first load with nothing on stderr
  (issue #1380): asked for more descriptors than the process may open, macOS makes no event
  stream, and the file-watching library (notify 9.0.0 and 9.0.1) then frees the stream's
  memory twice. The server counts the descriptors and does not ask. A stream that macOS
  refuses for another reason would still end the server that way.
- On Linux a watch costs no descriptor, and the limits are the kernel's on inotify. At the
  limit on watches (`fs.inotify.max_user_watches`) the directories the kernel refuses are
  not watched and the same line names them, with
  `(the system's limit on watches is reached: raise fs.inotify.max_user_watches)`; which
  ones they are depends on the order they were first watched in. At the limit on instances
  (`fs.inotify.max_user_instances`) no watcher can be made: the server prints
  `[barca] watch disabled: Too many open files (os error 24) ...` and runs as it does
  without `--watch`. Both seen with the limits lowered to 12 watches and to 0 instances;
  before, a refused directory was dropped without a message.

A walk finding no file importing barca remains an error (exit 2).

Files you name explicitly are always read, whatever their name or location, and need not import
barca. A named file that takes an input from another pipeline file (`from pipelines.transforms
import daily_revenue` used in `inputs=`, or `asset_ref("pipelines/transforms.py:daily_revenue")`)
brings that file along, and the files it takes inputs from in turn: `barca run notify
pipelines/reports.py` works without naming `pipelines/transforms.py`. Only the nodes the named
files need are taken from such a file, so `barca get pipelines/reports.py` does not run
`transforms.py`'s other assets. Node ids and cache entries are the same as with the whole project
read. A `group(...)` in a named file brings along the file that defines an imported member or
output the same way: `barca list pipelines/groups.py --groups` works without naming the
members' files, and lists the members with what they depend on.

`barca serve` reads the files it was started with like named files. A pipeline file it was
not started with (one added later, or one left out of `barca serve <files>`) is read for
the nodes a loaded file takes as inputs or names in a group, and for what those depend on.
Such a node is a node of the server's graph like any other: `barca list` and the UI show it,
a run can target it, and its `Schedule(...)` or sensor runs. The scheduler takes its jobs at
startup and, with `--watch`, when a watched file changes: without `--watch` a node read from
a file added after startup is listed and can be run, and `GET /schedule` does not list it
until a restart. The other nodes of that file are
not loaded, scheduled or not, until a restart. With `pipelines/reports.py` served and
`pipelines/transforms.py` defining a scheduled `daily_revenue` that `reports.py` takes as an
input and a scheduled `audit` that nothing names, the server schedules `daily_revenue` and
does not list `audit`.

A server follows only to files under its project root, with `..` and symlinks resolved. An
input or a member whose file is outside it (`asset_ref("../shared/x.py:up")`, an absolute
path, a relative import that climbs above the root) is reported as not loaded, and the
message says the file is outside the project root. A one-shot command follows it. A file
outside the root that the server is started with is read as before.

An input that only the whole project can resolve stops with exit 2 and says so: a bare name with
no import (`inputs={"x": daily_revenue}`) or a name re-exported through a package `__init__.py`.
Name the defining file too, or drop the file arguments. `barca serve <files>` reads only the
files named.

## Shaping discovery: `[discovery]` in barca.toml

```toml
[discovery]
exclude = ["scratch/**", "notebooks/**"]   # skipped in addition to the built-in list
include = ["pipelines/**/*.py"]            # only these files (replaces the walk)
```

Patterns are relative to the root and use `/`. `*` and `?` match within one path segment, `**`
matches any number of segments (`scratch/**` is everything under `scratch/`). With `include`,
only matching files are discovered and the built-in skip list does not apply; `exclude` still
does. Unknown keys are an error (exit 2).

## Arguments: target, then files or directories

The first positional is a file argument if it ends in `.py`, ends in `/`, is `.` or `..`, or is
an existing directory written with a `/` in it (`pipelines/sub`). Otherwise it is a target name,
even when a directory has that name: `barca get reconciled` gets the asset `reconciled`;
`barca list reconciled/` lists the directory.

```bash
barca list .                     # the current directory and below
barca list pipelines/ jobs/      # two directories
barca run validate pipelines/    # target first, then the scope
```

## Node ids

An explicit `name=` is the node’s stable id. Otherwise, its id is `<file>:<function>` with
`<file>` relative to the root (`pipelines/sources.py:ibp_model`), however you named the file:
`../sources.py` from a subdirectory or an absolute path give the same id, and so share the
cache. A bare function name (`ibp_model`) selects the node when exactly one file defines it;
when two do, the error lists both full ids.

Two files may share a name in different directories (`east/assets.py`, `west/assets.py`):
use their qualified module names when importing them. Workers share imported modules for
one process lifetime, so imports that bind the same ordinary name to different project
files, or to a project file in one context and an external/unavailable module in another,
are rejected with exit 2 before user imports and run metadata. For example, replace
`from helpers import value` with `from east.helpers import value` or
`from west.helpers import value`. An unrelated off-path file does not outlaw an installed
or standard-library import. With `serve`, the same validation isolates affected
project source definitions into `/health` load errors; unrelated valid definitions
remain inspectable, runnable and scheduled. Qualified-import repair restores those
definitions on reload. One-shot commands remain strict and exit 2.

Unambiguous root and sibling helper imports still work. Each task uses its own import
path; another pipeline's directory does not become implicitly available after that
worker runs it. Explicit node inputs that rely on off-path stem imports must use a
qualified import such as `from pipelines.sources import seed`. Otherwise unavailable
helper-only imports fail like ordinary Python.

## Cross-file inputs

Import the upstream function the way Python would, and name it in `inputs=`. Barca reads the
import statically (it never runs it) and wires the input to that file's node:

```python
# file: pipelines/__init__.py
```

```python
# file: pipelines/sources.py
from barca import asset


@asset()
def ibp_model() -> dict:
    return {"rows": 3}
```

```python
# file: pipelines/reconcile.py
from barca import asset

from .sources import ibp_model


@asset(inputs={"m": ibp_model})
def reconciled(m: dict) -> dict:
    return {"rows": m["rows"]}
```

```python
# file: pipelines/validate.py
from barca import task

import pipelines.sources as sources
from pipelines.reconcile import reconciled


@task(inputs={"r": reconciled, "m": sources.ibp_model})
def validate(r: dict, m: dict) -> dict:
    assert r["rows"] == m["rows"]
    return {"status": "PASS"}
```

```bash
barca run validate               # from the root or any directory below it
```

Use ordinary imports that preserve the producer pipeline's root-relative module identity:
`from pipelines.sources import ibp_model`, `from .sources import ibp_model` inside its
package, `... import ibp_model as model`, or `module.ibp_model` after
`import pipelines.sources [as module]`; also inside `collect(...)` and
`partitions_from(...)`. A root `sources.py` uses `from sources import ibp_model`.
For a pipeline under a subdirectory, use its qualified or package-relative name
instead of a second bare-stem identity. Unambiguous non-pipeline sibling helper
imports retain ordinary lookup.

How a name in `inputs=` is resolved, most specific first:

1. a function defined in the same file;
2. for an imported name, the function in the file the import points at (a relative import from
   the file's package; an absolute one from the root when the file is inside a package, every
   directory down to it holding an `__init__.py`, otherwise from the file's directory, then from
   the root);
3. otherwise the one function with that name in the project (this also covers a name re-exported
   through a package `__init__.py`).

When none of these picks exactly one node, barca stops with exit 2 instead of guessing: a bare
name defined in several other files lists every candidate id, and an imported name that is not
an `@asset`/`@task`/`@sensor` in its module says so (`'close' is imported from pipelines.common
(pipelines/common.py), but no @asset/@task/@sensor named 'close' is defined there`).

`asset_ref("<file>:<function>")` names a node without importing it (for example, to avoid an
import cycle). The path is relative to the root, or to the referencing file's directory.

Ordinary importable pipeline files use their normal root-relative identity (`p` for
`p.py`, `pipelines.reconcile` for `pipelines/reconcile.py`, including namespace packages).
Executing a pipeline and importing it by that identity share the same module, classes
and import-time setup. A fully packaged file searches the root; other files keep
sibling-first imports. Files without an ordinary importable identity retain path loading.
Use one qualified identity when importing a pipeline under a subdirectory rather than
mixing its bare stem with its qualified name.

Old `_barca_*` pickle references are read through a bounded compatibility lookup. It
examines all possible historical path encodings without walking the project and loads a
source only after proving one match. Missing, ambiguous or excessively costly lookups
preserve the artifact and history and report explicit refresh guidance. Normal pickle
module references keep ordinary Python import behavior. Compatibility loading can run
the producer module's import-time setup once; it does not execute the producer asset.

## Known limitations

- Import validation examines literal imports, including inactive branches and unused
  functions. Such imports may conservatively require qualification; dynamic `importlib`
  calls and user mutations of `sys.path`/`sys.modules` are not statically proven.
- This import-policy change requires a minor release: implicit cross-directory stem
  imports and conflicting project import identities need ordinary qualified imports.

- `barca serve --watch` re-reads the files it found at start; a file added later needs a restart.
  The exception is a node a loaded file takes as an input or names in a group: its file is read
  for that node and what it depends on, and the node is listed and scheduled like any other.
  The file's other nodes are not loaded until a restart.
- A server does not follow an input or a group member to a file outside its project root; a
  one-shot command does.
- A run request to a server is checked against its files read as a one-shot command reads
  them. A request that names a node the server did not load for the reason above is accepted,
  and the run fails with `Asset '<name>' not found` without running anything.
- Ids changed in 0.13: before, an id kept the spelling you typed (`./p.py:f`, an absolute path).
  Cache entries recorded under another spelling are not found once; the first run recomputes them.

See also: [Assets, Sensors and Inputs](/reference/assets/), [The Cache](/reference/cache/), [barca doctor](/reference/cli/doctor/).

---

*The same text is in your terminal: `barca docs discovery`.*
