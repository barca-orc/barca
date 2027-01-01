---
title: "Assets, Sensors and Inputs"
description: "@asset and @sensor: inputs, freshness, retries, environment variables, heavy steps and how a node is identified."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/assets.md
---

<!-- Generated from crates/barca-cli/docs/assets.md (barca docs assets). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

An asset is a pure Python function. The decorator returns the function unchanged, so you
can call it directly in a test. `barca get` caches its output. Declare changing external
data with `@sensor` and publish through a sink. Use `@task` for arbitrary effects.
Barca does not inspect asset bodies for I/O. A file read inside an asset can therefore
leave an apparently fresh result stale.

```python
from barca import asset, Always, Manual, Schedule


@asset()                                   # freshness=Always (default)
def raw() -> dict:
    return {"x": 1}


@asset(inputs={"data": raw}, retries=3, retry_backoff=2.0, timeout_seconds=600)
def clean(data: dict) -> dict:
    return {"x": data["x"] + 1}


@asset(freshness=Manual)                   # computed only when named in --refresh
def pinned() -> dict:
    return {"x": 0}


@asset(freshness=Schedule("0 5 * * *"))    # fires daily at 05:00 under `barca serve`
def daily() -> dict:
    return {"x": 2}
```

## Qualified and aliased imports

Barca recognizes top-level imports such as `import barca`, `import barca as b`
and `from barca import asset as a`, for decorators and their helpers:

```python
import barca as b

@b.asset(partitions={"key": b.partitions(["a", "b"])})
def rows(key):
    return {"key": key}
```

Planning reads these bindings statically and never imports your module. A name
reassigned or imported from another library does not define a barca node; local
parameters or assignments also shadow task-body helpers such as `parallel`.
Dynamic alias assignments and conditional imports are not resolved. Explicit writes to a barca module export
conservatively disable recognition of that export through every module alias and
direct import, including earlier copies; unaffected exports remain available.

If a foreign decorator previously became a node merely because it was named
`asset`, `sensor` or `task`, import the actual barca decorator instead. To keep a
foreign wrapper on a node, stack it with a genuine barca decorator (qualified or
aliased imports work). Bare names with no competing binding retain legacy
source-snippet recognition. Namespace reflection retains conservative discovery,
but disables provenance-based validation and uses conservative hashing.

A `from shared import *` below the import from barca is read without running it when
`shared` is a project module that either never mentions `__all__` or sets it once to a
literal list or tuple of strings, and that uses none of the following anywhere in its
source:

- a star import of its own (a top-level `from barca import *` aside);
- the names `globals`, `locals`, `vars`, `exec`, `eval`, `setattr`, `delattr` or
  `__builtins__`, called or not, or imported (`from builtins import exec`);
- an attribute named `globals`, `locals`, `vars`, `exec`, `setattr`, `delattr`, `__dict__`
  or `__builtins__` on anything (`self.__dict__`, `cursor.exec(...)`), or `builtins.eval`;
- `sys.modules`: `modules` as an attribute of `sys` or of a name `sys` is imported as
  (`import sys as s`), or `from sys import modules`;
- `builtins` or `sys` reached under another name. The module is one of them when an import
  in `shared` binds the name (`import builtins as b`, `from os import sys as s`), or as
  `sys` on a name `os` or `importlib` is imported as (`os.sys`), or on `os.path` or
  `importlib.util` imported by name (`from os import path`; `path.sys`). What counts:
  - `eval` or `modules` as an attribute of it (`b.eval`, `s.modules`, `os.sys.modules`);
  - the module bound to another name: as the value of an assignment or a walrus, alone or
    in a list, tuple, set, dict, conditional or `or` / `and` expression, as what a `for`
    or a comprehension iterates over, as a parameter's default, as what
    `with nullcontext(...) as` hands back, or as the subject of a `match` with a case that
    captures (`B = builtins`, `s = os.sys`, `for s in [sys]`, `def f(s=sys)`,
    `mods = {"sys": sys}`, `x or sys`, `with contextlib.nullcontext(sys) as s`,
    `match sys:` / `case s:`). barca does not follow the name, so this counts in a module
    that never rebinds anything. Move the star import above the import from barca in the
    file that has it (one line), or do not bind the module (`sys.stderr` where it is used);
  - `getattr` of it with a string literal: `"modules"` for `sys`; `"eval"`, `"exec"`,
    `"globals"`, `"locals"`, `"vars"`, `"setattr"`, `"delattr"` or `"__dict__"` for
    `builtins` (`getattr(builtins, "exec")`);
- a dynamic import of `builtins`, `sys` or the module itself: `__import__`, a name
  `import_module` or `__import__` is imported as, an attribute of either name
  (`importlib.import_module`), or `getattr` of anything with either name as a string
  literal (`getattr(builtins, "__import__")`), called with a string literal that names
  `builtins` or `sys` as the module, or as `package=` of a relative name
  (`importlib.import_module(".", package="sys")`), or called with `__name__`
  (`importlib.import_module(__name__)`). One use of a call with the literal `"sys"` or
  `"builtins"` does not count: an attribute taken from it at once that would be read on
  the module's own name (`__import__("sys").stdout.write(...)` is `sys.stdout.write(...)`,
  `importlib.import_module("sys").platform` is `sys.platform`). The call bound to a name,
  passed on, subscripted or left as a statement counts, and so does `.modules` on `sys`
  or `.eval`, `.exec` and the other names above on `builtins`
  (`__import__("builtins").eval(...)`);
- the string `"__all__"`.

What does not count, and loads as it did up to 0.63.7:

- a method `eval` or an attribute `modules` of another object (`model.eval()`,
  `model.modules()`), and `sys.argv`, `builtins.len` or any other attribute of the two;
- `getattr` or `hasattr` of `sys` or `builtins` with any other string literal
  (`getattr(sys, "frozen", False)`, `hasattr(sys, "ps1")`,
  `getattr(builtins, "__import__")`, which is `builtins.__import__`), and `hasattr` with
  any name;
- the module passed as an argument or compared (`mock.patch.object(sys, "argv", [])`,
  `mock.patch.object(builtins, "open")`, `print(sys)`, `type(sys)`, `if sys is not None`),
  also to a context manager other than `nullcontext`
  (`with mock.patch.object(sys, "argv", []) as m`), and `match sys.platform:`;
- a name `sys` or `builtins` that no import in `shared` binds (`sys = control.tf(...)`), a
  parameter of that name, and an attribute of that name on anything but `os` or `importlib`
  (`cfg.sys`);
- a dynamic import of any other literal name (`importlib.import_module("json")`) or of a
  name computed at run time (`importlib.import_module(f"plugins.{name}")`,
  `__import__(name)`, `load = importlib.import_module`), and a method named
  `import_module` of the module's own class.

With a literal `__all__`, `__dict__`, `sys.modules` and the other ways to `sys` (a dynamic
import of `__name__` included) do not count either; the ways to `builtins` do. The error
names the line of the construct; for `__all__`, the line of the first statement that
mentions it.

The names the module binds are its `__all__`, or without one its public top-level
names. barca uses the same package and sibling import paths as its workers. A function or
group the module binds can be named as an input or a group member, as if imported by name.
The module is read once per load for the pipeline files of one directory, however many
of them star-import it.

A file with no import from barca of its own gets barca's names through such a star import:
with `common.py` holding `from barca import asset, partitions` (with or without a literal
`__all__` listing them) and a file that has `from common import *` and `@asset` functions,
those functions are nodes; with `import barca` in `common.py`, so are functions decorated
`@barca.asset`. Up to 0.63.6 such a file listed no nodes, so its nodes appear on upgrade.

A barca name that the file itself never binds, and that only a star import barca cannot
answer for can bind, is an error, exit 2, where a node uses it: barca cannot tell whether
the name is barca's, and does not read the node without it. The name is a node decorator
(`@asset`, `@sensor`, `@task`, bare or called, or `@barca.asset` in a file that never
imports barca), or a helper: `partitions(...)`, `collect(...)`, `Schedule(...)` and the
other helpers in a decorator's arguments, `@sink` or `@unsafe` stacked on a node,
`parallel()` in a node's body, a `group(...)` declaration. The star imports that leave the
doubt are:

- one of a project module barca does not read (one of the constructs above, or a syntax
  error);
- one inside a block of the file (`try: from common import *` / `except ImportError:
  pass`) whose module binds the name to barca's: barca does not decide whether the block
  runs;
- beside either of those, one of a module that is not the project's, installed or missing,
  which may bind anything.

The error names the file and the line of the use, each such star import with its line, and
for a project module its file with the construct and its line
(`... this file does not import `asset`, only `from common import *` (line 1) can bind it,
and barca cannot read what it binds: common.py (line 3) uses `globals``; with several,
`... only its star imports can bind it, and barca cannot tell what they bind: `from
os.path import *` (line 1): it is not a module of this project (an installed or a missing
one); `from common import *` (line 2): common.py (line 3) uses `globals``). Import the
name from barca in the file, below the star imports, or by name from the module that
defines it when it is not barca's (`from invoke import task`).

Star imports of modules that are not the project's, with no such project module beside
them, are not an error: the name is taken for that module's, as it always was, and nothing
is printed. A file with `from invoke import *` or `from fabric.api import *` and a bare
`@task`, `from celery import *` with a bare `@task` or a module-level `job = group(...)`,
`from dagster import *` with `@sensor`, an installed library's `parallel(...)` in a node's
body: none of these is barca's, the file's own nodes (those whose names it imports from
barca) are listed, and a repository that keeps such files beside its pipelines loads. The
other side of it: a bare `@asset` whose only possible source is `from some_library import
*` is not a node and nothing says so. Import barca's names from barca.

Up to 0.63.9 only a decorator with a single star import of a project module that is not
read was reported, and only for a file named on the command line. A helper was read as the
module's own function: `@asset(partitions={"k": partitions([...])})` in a file that imports
`asset` from barca and takes `partitions` through such a star import was planned as one
step without its partitions, exit 0, and `barca get` then failed in the step. A file with
a star import of an installed or missing module beside the one of the project module, or
with the star import in a block, listed no nodes without a message. Each is now the error,
so a file that loaded that way stops until the name is imported.

A walk (`barca list`, `barca list .`, `barca plan`, `barca status` or `barca serve` with no
file) reads a file that has a line starting `from barca` or `import barca`, and a file
that has none, has a decorator line or the word `group`, and star-imports a project module
that has such a line, directly or through that module's own star imports (`barca docs
discovery`). So a file whose only way to barca's names is `from common import *` is read
by a walk as it is when named: its nodes are listed, or the error above is reported. Up to
0.63.9 a walk never read such a file: its nodes were not listed and nothing was reported,
exit 0. A walk still does not read a file whose star imports reach no project module with
such a line (only a module that is not the project's, or one that gets barca another way,
as `asset = __import__("barca").asset`): name the file, or give it an import line of its
own (`from barca import asset`).

One file that stops fails the whole command: `barca list`, `barca plan` and `barca status`
exit 2 and print no nodes (a server keeps the other files and reports the file in
`load_errors`). A walk that reads these files therefore stops on layouts it passed over in
silence up to 0.63.9, with their nodes missing:

- A chain of star imports two or more deep. `leaf.py` has `from m1 import *` and an
  `@asset`, `m1.py` has `from m0 import *`, `m0.py` has `from barca import asset`. barca
  reads a star import one module deep, and `m1.py` has a star import of its own:
  `leaf.py:own (line 4): ... only `from m1 import *` (line 1) can bind it, and barca cannot
  read what it binds: m1.py (line 1) uses a star import of its own`. A package that
  re-exports is the same chain: `pkg/__init__.py` with `from .common import *` and `use.py`
  with `from pkg import *`. Write `from barca import asset` in `leaf.py`, below the star
  import. (`from m0 import asset` does not do it: a name imported from a module that
  imported it from barca is read as that module's own, and the function is not a node.)
- A sibling module in a directory that is not a package, when that module is itself read
  as a pipeline file: `jobs/common.py` with `from barca import asset` and `jobs/use.py`
  with `from common import *` and an `@asset` is `project source '.../jobs/common.py' has
  conflicting import identities 'jobs.common' and 'common' from '.../jobs/use.py'`, as it
  is for a `jobs/use.py` with a barca line of its own. Write `from jobs.common import *`.
- A file that does not parse. It is reported as a file with a barca line is (`syntax error
  in <file>`).
- A file that is not a pipeline, has a decorator the file never binds and star-imports a
  project module barca does not read: `fabfile.py` with `from common import *` and a bare
  `@task`, where `common.py` has `import barca` and `from fabric.api import *`. Python has
  `task` fabric's; barca cannot tell. Write `from fabric.api import task` in `fabfile.py`.
  Likewise `from common import *` and then `from invoke import *` above a bare `@task`
  when `common.py` imports `task` from barca: the later star import may bind it again (the
  error a named file already had).

Where the file is not to be changed, leave it out of the walk: `[discovery]` `exclude =
["leaf.py"]` in `barca.toml` ([Discovery](/reference/discovery/)). The walk then does not read it, and
naming it on the command line still does.

A file is read as before, without its decorated functions and without a message, when
`common.py` binds the name to something of its own, by a statement at its top level or
inside a `try` (with its `except`, `else` and `finally`), an `if` or a `with` there, and no
such statement binds barca's (`def asset`, `from invoke import task`, or
`try: from invoke import task` / `except ImportError: task = None`); when a star import
that is read binds the name to something of its module's own, or only may bind it; when
the file binds the name itself (`from invoke import task`); and when no node uses the
name.

What the star import does to a name imported from barca depends on how `shared` binds it:

- **Not at all, or to the same barca export** (`from barca import task`, also when followed
  by `task = task`; a top-level `from barca import *`): the name stays barca's. A name bound
  and then deleted at the top level (`del task`, `del (task, other)`) and a bare annotation
  (`task: int`) are not bindings.
- **At its top level, outside any block**, by a `def`, a `class`, an assignment or an import
  (the last such statement decides): the name is `shared`'s, and the file behaves exactly
  as after `from shared import task`. A function decorated with it is not a barca node and
  nothing is printed. This holds for imported aliases and `group` too.
- **Only perhaps**: inside an `if`, a `try`, a loop, a `with` or a `match`, as a loop variable
  or an `except ... as` name, by a walrus, by a `global` in a function, or by an attribute
  assignment (`task.retries = 3`), when no top-level statement binds the name afterwards
  (for a function or class body: wherever it is). Also a submodule or subpackage of the
  package `shared` with that name (`shared/task.py`): Python binds it on the package once any
  module has imported it. A use of such a name where barca reads it is an error naming the
  file, the line of the use, the star import's line and the line of `shared` (or the
  submodule's file), exit 2. barca reads a name in a node decorator (`@asset`, `@sensor`,
  `@task`), anywhere in a node decorator's arguments (`partitions(...)`, `partitions_from`,
  `collect`, `asset_ref`, `batches`, `batches_by`, `Schedule`, `Always`, `Manual`), in a
  decorator stacked on a node (`@sink`, `@unsafe`), in a `group(...)` declaration and in a
  `parallel()` or `parallel_map()` call in a node's body. Import the name from barca again
  below the star import, or under another name (`from barca import partitions as
  barca_partitions`) and use that. A name the file uses in none of those places is not
  reported.

A star import inside a block of the pipeline file (`if TYPE_CHECKING:`, `try` / `except
ImportError`) may not run. When its module binds the name to something else, or only
perhaps, a use of the name is the same error; when it does neither, the star import changes
nothing.

Any other star import below the import from barca (a missing or installed module, a computed,
conditional or mutated `__all__`, a module with its own star import or namespace reflection)
is not followed: a use of a name it may bind again is an error naming the file, the line of
the use and the star import's line (exit 2); for a project module that is not read for one
of the constructs listed above, also the module's file, the construct and its line
(`... barca cannot read what it binds: shared.py (line 12) uses `self.__dict__``); for a
module that does not parse, the module's file and the line of the syntax error. Move the
star import above the import from barca or import the names by name. This includes the two idioms `try: from shared import
*` / `except ImportError: pass` and `if TYPE_CHECKING: from shared import *` around such a
module: up to 0.63.6 the file's decorated functions were left out without a message, and the
load now stops. A file whose helper (not its decorator) a star import may bind loaded up
to 0.63.6 where the module set a literal `__all__`, with the helper read as the module's
(`partitions=` not read, so an unpartitioned asset); it is now the error. An input or group member the file does not define and no readable star
import binds is an error that names the star imports that could supply it. An `inputs=`
value written `collect(upstream)` or `asset_ref(...)` where the star import made `collect`
or `asset_ref` the module's own is refused as a value that names no step; the error says
whose the name is and names the star import's line.

Limits. Only the module's own source is read: a name another module sets on it
(`shared.task = ...`) is not seen. A module that binds one of its names through something
the list above does not name is read, and the name is taken as what its statements say: a
module that imports itself by name and sets an attribute (`import shared` then
`shared.task = ...`, or `importlib.import_module("shared").task = ...`); a dynamic import
whose module name is not a string literal (`name = "sys"` then
`importlib.import_module(name)`), and `getattr(builtins, name)` with a name that is not
one; the function that imports bound to a name and called (`load = importlib.import_module`
then `load("sys")`); `builtins` or `sys` passed as an argument to a function that uses it
(`def f(s): s.modules[...]` then `f(sys)`) or returned from one; the module in a list or
tuple that is subscripted without being bound (`[sys][0].modules[...]`); `sys` as an
attribute of a module other than `os` or `importlib` (`logging.sys.modules`); an import in
a class body used through the class (`class K: import sys as s` then
`K.s.modules[...]`); `builtins` or `sys` fetched by a string (`getattr(os, "sys")`,
`b.__getattribute__("exec")`, `operator.attrgetter`, `pkgutil.resolve_name("sys")`); a
function's `__globals__` (`f.__globals__["task"] = ...`);
a frame's `f_globals` (`sys._getframe()`, `inspect.currentframe()`). A name the module binds to barca's own export other
than by importing it from barca is read as the module's own, although Python keeps barca's:
`import barca` then `task = barca.task`; `from barca import task as t` then `task = t`;
`x = task = task`; `from helper import task` where `helper` imports it from barca. The
decorated function is then not a node and nothing is printed, for the star import as for
`from shared import task`. A package whose `__init__.py` imports its submodule `task` and
then imports `task` from barca is the submodule error above, although the later import
decides in Python. Three more layouts are the "only perhaps" error although Python has one
answer: a name bound under `if __name__ == "__main__":` in the module (Python does not bind
it on import); a directory of the package named like a barca name and holding no Python
(`shared/partitions/` with data files), which counts as a namespace subpackage; and a
package whose `__init__.py` imports its own submodule of that name (`from .sink import
write` with `shared/sink.py`), where the name is the submodule in Python.
In a file with no import from barca of its own, two layouts list no nodes and print
nothing: the star-imported module has `import barca.api` rather than `import barca` and
the file decorates with `@barca.asset`; and the star-imported module, which barca reads,
only may bind the name to barca's (`if FLAG: from barca import asset`).
A function defined
in the pipeline file wins over a later star import of the same name when it is named as an
input or a group member, as it does over a later import by name: the file's function is
the node that is listed, and the worker calls what the name is bound to once the file is
imported, which is the star import's. `barca serve` loads a file again when a module read for one of its star imports
changes: on the next request that reads the graph and, with `--watch`, without a request,
as for any other file the graph was read from ([Discovery](/reference/discovery/)).
Star-import dependency hashing remains conservative.

## Options on `@asset`

| Option | Meaning |
|---|---|
| `inputs={"param": upstream}` | Wire upstream nodes to parameters. The param name must match a function parameter; barca checks this when it reads the file ("Inputs and parameters" below). `collect(upstream)` as the value is the list of every partition of `upstream`, whatever the asset's own partitions ([Partitions](/reference/partitions/)). |
| `name="..."` | Explicit node name (the default is the function name). |
| `freshness=` | `Always` (default), `Manual`, or `Schedule("<cron>", max_failures=5, timeout_seconds=3600)`. See [Scheduling With Cron](/scheduling/). |
| `serializer=` | Force `"json"`, `"pickle"`, `"parquet"` or `"csv"`. See [Output Formats and Types](/reference/types/). |
| `partitions=` | Fan one asset out over keys. See [Partitions](/reference/partitions/). |
| `timeout_seconds=` | Per-attempt time limit (default 300). |
| `retries=` | Total attempts on failure; 1 means no retry. |
| `retry_backoff=` | Base delay in seconds; the delay grows linearly with the attempt number. |
| `env=["NAME", ...]` | Environment variables the function reads. Their values are part of the cache key and are reported per step. See below. |
| `weight=` | How much of the pool's capacity the step takes while it runs (default 1). Experimental. See "Heavy steps" below. |
| `deterministic=False` | `@asset` only: new bytes for the same code and inputs are expected, so barca does not warn that the function is not deterministic. Caching is unchanged. See [Run Reports and Missing Artifacts: Recompute byte checks](/reference/artifacts/#recompute-byte-checks). |
| `cutoff=True` (default) | Consumers depend on output bytes. Use `cutoff=False` to depend on the producer run hash. `@asset` only. See [External Data and Early Cutoff: Early cutoff](/reference/external-data/#early-cutoff-assetcutofftrue). |
| `batch=` | On partitioned assets and tasks, group stale keys into calls: a positive integer, `"all"`, `batches([...])` or `batches_by(fn)`. The function receives lists of keys; caching stays per key. See [Partitions: Processing many keys per call](/reference/partitions/#processing-many-keys-per-call). |
| `sort_by=["col", ...]` | Sort a returned table by these columns before it is stored. See "Row order: `sort_by=`" below. |
| `description=`, `tags=` | Metadata. |

Declare a sink after an asset with `sink("path", asset=report)`. Add `server_only=True`
to skip local publication. Stacked `@sink("path")` is shorthand. A trailing slash in
`sink("prefix/", asset=report, partition_by=[...], rows_per_file=N)` selects a
Hive-partitioned dataset with one directory level per partition dimension of the asset. Sinks
are published after the step, while the run goes on; one that cannot be published is owed and
fails nothing. See [Sinks](/reference/sinks/).

`inputs=`, `serializer=` and the dimension names in `partitions=` are part of the asset's run
hash: changing one runs the asset again. Declared environment variables and output
ordering also affect computation. Changing publication settings, the partition key list
or decorator formatting preserves the cache for otherwise unchanged keys. [The Run Hash: Which decorator arguments count](/reference/hashing/#which-decorator-arguments-count) has the full list and the reason for each.

A step that raises an exception fails without stopping its worker: the same Python process
runs the next step, or the retry, so module-level state carries over from a failed attempt. A
worker is replaced by a fresh one only when the step called `sys.exit()`, raised `MemoryError`,
was still running at its `timeout_seconds`, failed while its module was imported, or crashed
the interpreter.

These are the only options: any other is an error ("Accepted arguments" below).

## Accepted arguments

These are all the arguments barca's decorators and helpers take:

| Call | Positional arguments | Keyword arguments |
|---|---|---|
| `group()` | one | `members`, `output`, `description` |
| `@asset` | none | `name`, `inputs`, `partitions`, `serializer`, `freshness`, `timeout_seconds`, `retries`, `retry_backoff`, `description`, `tags`, `env`, `weight`, `deterministic`, `cutoff`, `batch`, `extra_keys`, `sort_by` |
| `@sensor` | none | `name`, `partitions`, `serializer`, `freshness`, `timeout_seconds`, `retries`, `retry_backoff`, `description`, `tags`, `env`, `weight` |
| `@task` | none | `name`, `inputs`, `partitions`, `serializer`, `freshness`, `timeout_seconds`, `retries`, `retry_backoff`, `description`, `tags`, `env`, `weight`, `batch`, `extra_keys`, `sort_by` |
| `@sink` | one | `asset`, `server_only`, `serializer`, `partition_by`, `rows_per_file` |
| `partitions()` | one | none |
| `partitions_from()` | one | none |
| `batches()` | one | `strict` |
| `batches_by()` | one | `max_size` |
| `collect()` | one | none |
| `asset_ref()` | one | none |
| `Schedule()` | one | `max_failures`, `timeout_seconds`, `batch` |

Every argument in the table does something, on each decorator it is listed for: on `@task` and
`@sensor`, `partitions=` runs the function once per key and `serializer=` forces the format its
value is stored in, as on `@asset`.

Any other argument is an error when barca reads the file, before anything runs: exit 2, `kind`
`usage`. Up to 0.18.1 such an argument was ignored without a message, so `@asset(after=other)`
or a misspelt `input=` planned, ran and did nothing. Only arguments that had no effect are
rejected: a pipeline whose arguments all did something plans exactly as before.

After `from barca import asset`:

```python
@asset(input={"raw": raw})          # `input` for `inputs`
def report(raw: dict) -> int:
    return raw["n"]
```

```
$ barca list pipeline.py --pretty
Parse error: pipeline.py:report (line 9): `input` is not an argument of @asset. Did you mean `inputs`? @asset accepts: name, inputs, partitions, serializer, freshness, timeout_seconds, retries, retry_backoff, description, tags, env, weight, deterministic, cutoff, batch, extra_keys, sort_by
Rename `input` to `inputs`, or remove it. See `barca docs assets`.
```

In JSON mode the first line is the envelope's `error` and the second its `remediation`
([CLI Contract](/reference/cli-contract/)).

- The error names the node (`file.py:function`), the line of the argument, the argument and
  everything the call accepts. "Did you mean" names the closest accepted argument within one
  edit of what was written (two edits for a name longer than four characters), or two that
  tie: `input`, `partition`, `serialiser`. `after` or `when` get the list and no guess. It is
  the rule every mistyped name follows ([Scripts and AI Agents](/reference/agents/)).
- The helpers and `@sink` take exactly one argument by position. Passing it by keyword
  (`partitions(values=[...])`, `collect(asset_fn=x)`, `Schedule(cron="...")`,
  `@sink(path="...")`) is rejected, and the error says to pass the value as the first argument.
  Before, these were read as "no keys", "no input", "an empty cron" and "no sink". A call with
  none or with two (`@sink()`, `partitions(a, b)`, `@sink("out.txt", "json")`: write
  `serializer="json"`) is rejected too; Python refuses those calls as well.
- `@sink`'s `partition_by=` (a list of column names) and `rows_per_file=` (a whole number)
  apply to a dataset sink, a path ending in `/`; on a file sink, or written as anything but
  literals, they are rejected when the file is read, exit 2 ([Sinks](/reference/sinks/)).
- `@asset`, `@sensor` and `@task` take keyword arguments only. `@asset(**options)`,
  `@asset(*args)` and `@asset("x")` are rejected: barca reads the arguments from the source
  without running it and cannot see what a `**` or `*` holds.
- `@sensor(inputs=...)` keeps its own error (`sensor '...' cannot have inputs`, exit 2).
- **Which commands fail.** The check is made per file, like the check for a syntax error: a
  command fails if it reads a file with such an argument, whatever its target. `list`, `plan`,
  `status`, `get`, `run` (with or without `--dry-run`), `stats` and `sql` exit 2 and run
  nothing. With no file arguments barca reads every pipeline file of the project
  ([Discovery](/reference/discovery/)), so one such argument anywhere stops all of them until it is
  corrected; `barca get report good.py` reads `good.py` only. `barca serve` starts, and
  answers `400` with the same message on the routes that read the pipeline.
- Only the first such argument in a file is reported. Fix it and run the command again.
- The Python signatures in `barca/__init__.py` take the same arguments and no others, so a
  type checker and an IDE flag the argument, and importing the module (`python pipeline.py`)
  raises `TypeError: asset() got an unexpected keyword argument 'after'`.

Not checked:

- A decorator or helper that is not positively barca's. Qualified and aliased top-level
  barca imports are checked. Assignments, foreign imports, `def`, `class`, loop or `with`
  targets and `global` writes disable recognition of the affected name. A later star import
  disables recognition only when its module binds that local name to something else at its
  top level; one barca cannot read, or whose module only may bind the name, is an error.
  Celery's or Prefect's `@task(bind=True)` stays untouched. Namespace reflection retains
  conservative discovery but disables argument checks.
- What a helper receives through `*` or `**` (`partitions(*keys)`).
- The values: they are checked next ("Values barca reads").
- `parallel()` and `parallel_map()`: their arguments are your own.

## Values barca reads

Barca reads each argument's value from the source, so it has to be written in a form barca can
read without running the file. Any other value is an error when barca reads the file: exit 2,
`kind` `usage`, naming the argument, the file and line, and the form to write. Up to 0.33.1
most of these were read as if the argument were not written: no inputs, no tags, the default
timeout, and no sink at all for a `@sink` path that was not a string literal.

| Argument | Form |
|---|---|
| `name=`, `description=` | a string literal |
| the path of `@sink` | a string literal (`@sink("exports/report.parquet")`) |
| `inputs=` | a dict literal: keys are string literals, each value names a step (`upstream`, `module.upstream`, `collect(upstream)`, `asset_ref("file.py:upstream")`) |
| `partitions=` | a dict literal: keys are string literals, each value is `partitions(<keys>)` or `partitions_from(upstream)`. The keys inside `partitions(...)` may be any expression ("Static analysis" below) |
| `serializer=` | a string literal: `"json"`, `"pickle"`, `"parquet"` or `"csv"` (on `@sink` too) |
| `freshness=` | `Always`, `Manual` or `Schedule("<cron>", ...)`, written in the decorator |
| `timeout_seconds=`, `retries=` | a whole-number literal |
| `retry_backoff=` | a number literal (`2` or `2.0`) |
| `tags=` | a dict literal whose keys and values are string literals |
| `env=` | a list of string literals |
| `weight=` | a whole-number literal of at least 1 |
| `deterministic=`, `cutoff=` | `True` or `False` |

`None` reads as "not written" for `name=`, `description=`, `inputs=`, `partitions=`,
`serializer=` and `tags=`. A module constant, an f-string, a call or `**` in any of these is an
error, even when the constant holds a literal:

```python
TAGS = {"team": "growth"}

@asset(tags=TAGS)
def report() -> int:
    return 1
```

```text
Parse error: pipeline.py:report (line 3): `tags=` must be a dict literal, got `TAGS`; barca reads decorator arguments from the source without running it, so it cannot see what this is
Write it like `tags={"team": "growth"}`: a dict literal whose keys and values are string literals. See `barca docs assets`.
```

Not checked:

- A call barca cannot identify as its own helper because the name is rebound or comes from
  another library (`partitions = load_partitions`, `cron_lib.Schedule(...)`), or because the
  file reassigns barca's export (`barca.partitions = other`), as a partition dimension or as
  `freshness=`: the value is left unread, as its arguments are. In `inputs=` such a call names
  no step and is an error.

## Inputs and parameters

Barca calls a step with one keyword argument per `inputs=` key and per partition dimension. Both
sides are in the source, so a mismatch is an error when barca reads the file, before any step
runs: exit 2, `kind` `usage`, on the same commands and with the same scope as an argument barca
does not define (above).

- An `inputs=` key (or a `partitions=` dimension) that is not a parameter of the function:

  ```python
  @asset(inputs={"row": raw})        # the parameter is `rows`
  def amounts(rows: list) -> list:
      return rows
  ```

  ```
  Parse error: pipeline.py:amounts (line 9): the inputs= key `row` is not a parameter: amounts() takes `rows`. Did you mean `rows`?
  Rename the key to `rows`, or add a parameter `row` to amounts(). Barca passes each inputs= key to the function as a keyword argument. See `barca docs assets`.
  ```

- A parameter with no default that is neither an `inputs=` key, a partition dimension nor the
  upstream of a `partitions_from(...)` (passed under its name, [Partitions](/reference/partitions/)). The
  line is the parameter's:

  ```
  Parse error: pipeline.py:amounts (line 10): the parameter `rows` of amounts() has no input and no default: barca passes it no arguments, so calling it would fail.
  Wire it with `inputs={"rows": <upstream>}`, give it a default (`rows=...`), or remove it. See `barca docs assets`.
  ```

- A function with `**kwargs` takes any key; a parameter with a default may be left unfilled.
- A `@task`'s parameters are not reported missing: a task with parameters is how a `parallel()`
  branch receives its arguments ([Tasks](/reference/tasks/)). Its `inputs=` keys are checked.
- When `inputs=` or `partitions=` is not a dict literal with string keys, which arguments
  arrive cannot be known, and no parameter is reported missing.

Up to 0.28 both mistakes failed only when the step ran, as a `TypeError` from the worker after
every upstream had run.

## Environment variables: `env=`

An asset that reads an environment variable (a source path, a region, a model name) should
declare it. Barca reads the declared variables when it plans the run (from its environment, else from the
project's `.env`), folds each name and value
into the run hash, and reports the values each step used.

```python
import os

from barca import asset


@asset(env=["SOURCE_CSV", "API_TOKEN"])
def raw() -> dict:
    return {"source": os.environ.get("SOURCE_CSV", "default.csv")}


@asset(inputs={"data": raw})
def summary(data: dict) -> dict:
    return {"from": data["source"]}
```

```bash
export SOURCE_CSV=a.csv
barca get summary pipeline.py --agent     # raw and summary run
barca get summary pipeline.py --agent     # both cached
export SOURCE_CSV=b.csv
barca get summary pipeline.py --agent     # raw and summary run again
```

- Changing a declared variable re-materializes the asset. By default downstream
  steps rerun only when its bytes change.
  Unset is its own value, distinct from an empty string. Variables that are not declared are
  not part of the cache key.
- A declared variable that is not set in barca's environment is read from the project's `.env`
  (in the project root, next to `barca.toml`), so a pipeline that loads `.env` at import
  (`load_dotenv()`, before a settings class reads the environment) is hashed with the value it
  runs with: editing `SOURCE_CSV=b.csv` in `.env` re-runs `raw` like an `export` does. The
  environment wins over the file, as with `load_dotenv()`'s default. Barca reads the file
  without importing anything, understands `KEY=VALUE` lines, `export `, `#` comments, single and
  double quotes and `${NAME}` / `${NAME:-default}`, and does not set its values for the step:
  a pipeline that uses them loads the file itself. Another dotenv file (`.env.local`, a path
  given to `load_dotenv(...)`) is not read; declare such variables by exporting them.
- The JSON result's `steps` entry for the node carries `"env": {"API_TOKEN": null,
  "SOURCE_CSV": "b.csv"}` (`null` = unset), and `--agent` step lines end with
  `env API_TOKEN=<unset> SOURCE_CSV=b.csv`.
- Names ending in `_TOKEN`, `_SECRET`, `_KEY` or `_PASSWORD` (any case, or the bare word) are
  hashed like any other but shown as `<redacted>` in all output.
- `barca list` shows the declared names in an ENV column (`env` in `--json`).
- `env=` must be a literal list of string literals; anything else (a variable, a tuple, a
  computed name) is a parse error. It is also accepted on `@task` and `@sensor`, which always
  run: there it only records the values used.

**Undeclared reads are reported, not hashed.** A variable your code reads without declaring it
is not part of the cache key, so changing it does not re-run anything. Barca finds such reads
statically, in the function and in the project helpers it reaches (`os.environ["NAME"]`,
`os.environ.get("NAME")`, `os.getenv("NAME")`, pydantic settings fields), and prints one
line for the command before anything runs:

```text
[barca] warning: 1 step reads environment variables not declared in env=: REGION; barca status lists them
```

The JSON result lists them per step as `undeclared_env` (also in `--dry-run` and in
`barca status --json`), and the `warnings` array has one `undeclared_env` item per variable.
Declare the variable to make it count, or ignore the warning if the value never changes the
result. [The Cache: Environment variables](/reference/cache/#environment-variables), has the exact rules and what is not seen.

## Row order: `sort_by=`

barca stores a table in the order the step returned its rows. It does not sort them: a step
that ends in `ORDER BY`, a top-N or a time series keeps its order in the artifact and in its
sinks. The file is hashed as written, so the same rows in another order are other bytes.

A DuckDB relation with no final `ORDER BY` can return its rows in an order that depends on the
thread count and on how its inputs arrive. Such a step writes other bytes for the same code
and inputs from one run to the next: barca warns that the function is not deterministic
([Run Reports and Missing Artifacts: Recompute byte checks](/reference/artifacts/#recompute-byte-checks)), an artifact store gets the file again, a
`@sink` is rewritten, and what reads a `cutoff=True` asset runs again for nothing. Either end
the query in an `ORDER BY` on columns that order the rows completely, or declare the order on
the step:

```python
import duckdb
from barca import asset


@asset
def orders() -> duckdb.DuckDBPyRelation:
    return duckdb.sql(
        "SELECT 'r' || (i % 3) AS region, i % 5 AS day, i AS amount FROM range(60) t(i)"
    )


@asset(inputs={"orders": orders}, sort_by=["region", "day"], cutoff=True)
def totals(orders: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    return duckdb.sql("SELECT region, day, sum(amount) AS amount FROM orders GROUP BY ALL")


@asset(inputs={"totals": totals})
def report(totals: duckdb.DuckDBPyRelation) -> list:
    return totals.limit(3).fetchall()
```

`totals` is stored as 15 rows ordered by region, then day, whatever order the `GROUP BY`
produced them in. `barca get totals --refresh totals` computes it again and writes the same
bytes, so `report` stays cached.

- **What is sorted.** A pandas or polars frame (a LazyFrame too), an Arrow table or a DuckDB
  relation the step returns, by the named columns in that order, ascending, nulls last. The
  artifact holds the rows in that order, and so does a file `@sink`; the files of a dataset `@sink` (a path ending in `/`)
  are not written in that order and can differ from run to run. Each library sorts its own
  table (a relation by DuckDB when the artifact is written, within its memory limit; a
  LazyFrame when it is collected for the write), so the format and the schema are what they
  are without `sort_by=`. A column the library cannot order fails the step: a
  dictionary-encoded or list column of an Arrow table, or a pandas column of lists, dicts or
  mixed types. Anything else the
  step returns (a list, a dict, a scalar) is stored as returned.
- **The columns are your promise of a total order.** Two rows that are equal in every named
  column can be stored in either order, so the same rows can still give other bytes. Name
  enough columns to tell any two rows apart; rows equal in every column are no problem. Values
  that sort as equal and are stored differently are not told apart by naming more columns:
  `0.0` and `-0.0`, or strings under a DuckDB collation you set that ignores case.
- **It replaces the step's own order.** A step that declares `sort_by=` is stored in that
  order whatever its query ended in.
- **Without `batch=`** it applies to the one table of the step, or to each key's table of a
  partitioned step. With `batch=` it sorts each key's rows of the call's table, where a pandas
  frame is not sorted ([Batched Partitions](/reference/batched-partitions/)).
- A column the table does not have fails the step (`sort_by= names the column ...`). The
  argument is a list of string literals and part of the run hash: adding or changing it runs
  the step again.
- A step that reads the artifact gets the rows as the file holds them. DuckDB and polars keep a
  file's order when they scan it, and no longer once a query joins, groups or runs in
  parallel without an `ORDER BY`: order that a later step needs belongs in that step's query.
- Until this release `sort_by=` on a step without `batch=` was accepted and did nothing. Such
  a step's cached result is still used; it is stored sorted the next time it is computed.

The order is not the only cause of new bytes for the same rows: `sum()` over a `DOUBLE` adds
in the order rows arrive, so its last bits can move between runs. `sum(x ORDER BY x)`, or a
`DECIMAL`, does not.

## Heavy steps: `weight=`

Experimental. Each step runs in its own worker process, and independent steps run at the same
time, up to one per worker. Under a hard memory limit (a container's `mem_limit`), several heavy
steps that become ready together can add up past it, and the kernel kills one: the step fails
with `worker for pipeline.py:train exited with SIGKILL (possibly the OOM killer)`. The same step
succeeds alone. `weight=` limits how many such steps run at once without slowing the rest.

```python
from barca import asset


@asset(weight=2)
def embed_a() -> dict:
    return {"rows": 1}


@asset(weight=2)
def embed_b() -> dict:
    return {"rows": 2}


@asset(weight=2)
def embed_c() -> dict:
    return {"rows": 3}
```

- The weights of the steps running at once add up to at most the **capacity**. It is the pool
  size unless `[execution] capacity` in barca.toml or `BARCA_CAPACITY` sets it; the environment
  variable wins. With a capacity of 4, the three steps above run two at a time, and two
  weight-1 steps can run beside one of them.
- The **pool size** is how many worker processes a run starts at most: `BARCA_POOL_SIZE`, else
  `[execution] pool_size` in barca.toml, else the available cores, or the capacity when it is
  smaller (every asset and task weighs at least 1, so no more than `capacity` of them ever run
  at once, and a worker past that would only start and import the project). Under `barca serve` with a
  server capacity (below), that bounds it too. Weights above 1 do not shrink the pool further:
  workers start only for the steps the capacity admits. With `capacity = 1` and nothing else
  set, a run starts one worker.
- **Sensors are not counted.** A sensor is a poll, not a load: one that declares no `weight=`
  above 1 takes nothing of the capacity, a run's or a server's. With `capacity = 1` a run
  still polls its sensors together, on as many workers as the machine has cores (or the pool
  size, when `BARCA_POOL_SIZE` or `[execution] pool_size` sets it); the workers over the pool
  size stop when the sensors are done. `@sensor(weight=2)` or more counts as any step does.
  A sensor queued behind a heavy step that is waiting for room waits with it. Before 0.49.0 a
  sensor counted 1, so `capacity = 1` polled them one at a time. Sensors that answered in
  milliseconds last time are sent to a worker several at once, at most four: one that takes
  far longer this time holds up at most three others (before 0.57.0, up to half of them).
- `weight=` is a whole number of at least 1; anything else is a parse error (exit 2). It is
  accepted on `@asset`, `@task` and `@sensor`. It is not part of the run hash: changing it
  re-runs nothing and outputs and cache decisions are the same at any weight or capacity.
- A step whose weight is above the capacity runs alone, with nothing beside it, rather than
  never. Every command that plans it prints a warning on stderr:
  `[barca] warning: 'embed_a' has weight=8, more than the capacity 4 (pool size); it runs alone`.
- Steps start in the order they become ready. A heavy step waiting for room is not overtaken:
  steps that become ready after it wait until it has started, so a stream of light steps
  cannot hold it back for the rest of the run.
- Every partition key of a partitioned node takes the node's weight, and so does every
  `parallel()` branch, which takes the weight of the step that called `parallel()`. While that
  step waits for its branches it is not counted (the branches carry its weight), so its own
  memory is not limited then.
- The capacity is per run: each run has its own pool of workers. Two runs at the same time
  (two `barca get` commands) each fill their own capacity. Under `barca serve`, `--capacity N`
  or `[server] capacity = N` adds one capacity that every run of the server shares (experimental,
  [Operating barca serve: A capacity shared by every run](/reference/serve-ops/#a-capacity-shared-by-every-run)): a step starts only when it fits
  both its run's capacity and the server's.
- `barca plan` shows `pool_size` and `pool_source` (where the pool size came from:
  `BARCA_POOL_SIZE`, `[execution] pool_size`, `cores`, or the capacity setting that bounded the
  cores), `capacity`, `capacity_source` and `weights` (the planned nodes with a weight above 1);
  `--dry-run` shows `capacity` and a `weight` on each such step; `barca doctor` has a `capacity`
  check naming both, and a `server_capacity` check when `[server] capacity` is set.

```toml
# barca.toml
[execution]
capacity = 1     # one step at a time: the pool is one worker
pool_size = 2    # or set the pool yourself (BARCA_POOL_SIZE wins over it)
```

```bash
barca plan pipeline.py
barca get pipeline.py --dry-run --json
barca doctor pipeline.py
```

## Memory: estimates and a budget

The coordinator and each worker have a soft process budget of 2 GB by default. Configure it
with `[execution] process_memory_budget` or `BARCA_PROCESS_MEMORY_BUDGET`, which takes
precedence. Use a byte count, a size such as `512MiB`, or `off`. When the coordinator crosses
the threshold, it writes completed partition references with no remaining readers to
temporary storage even for small groups. It can reload them for recovery. At a step or batched call
boundary, a worker at or above the threshold drops cached artifact values and keyed-source
snapshots. Later reads can load the same artifacts from disk or the configured store. On Linux
a worker can resume caching when its next step starts below the threshold. On platforms with
only a lifetime peak, it conservatively leaves caching disabled after crossing the threshold.
An active step can use more memory for its inputs, computation, and result.

Experimental (#1152). Every step a worker runs reports its peak resident memory, the worker's
own baseline (Python, imports, a DuckDB connection) included. From those peaks barca keeps a
**memory estimate** per node, and per partition key: the first peak, then a higher peak at
once, while a lower peak lowers it by at most a tenth. One small run does not erase a known
peak, and a peak that is not seen again halves in about seven runs of the step (the recorded
`max_rss_bytes` of `barca stats` is the highest peak ever and never falls). A key with no
peak of its own takes the largest estimate of its node's other keys.

`barca get pipeline.py --dry-run --json` shows it on each step that has one:
`"memory": {"bytes": 2147483648, "observations": 5, "source": "node"}`, the estimate, how many
recorded peaks it rests on, and `node` (the node's or the key's own peaks; `siblings` is the
other keys' peaks). A node with no recorded peak has no `memory`, unless `memory_default`
(below) is set: then it has `"source": "default"`, that size and 0 observations.

Where the peak is known: on **Linux** every step's own peak (the worker resets its high-water
mark when a step starts). On **macOS and elsewhere** only a step that raised its worker's
lifetime peak has a known peak, so a light step that runs after a heavy one on the same worker
records none: estimates are partial there, and a node can have none.

The estimate does nothing unless a **memory budget** is set:

```toml
# barca.toml
[execution]
memory_budget = "12GB"   # or "12GiB", a number of bytes, or "off" (the default)
```

`BARCA_MEMORY_BUDGET` wins over it. With a budget, a step starts only when its estimate fits
what the running steps' estimates leave of the budget, as well as its weight fitting the
capacity. The rules:

- **No estimate:** a step with no recorded peak reserves nothing and is never held back by
  memory. Its first run records one. `memory_default` (below) makes it reserve a size you
  choose instead.
- **Larger than the budget:** it counts as the whole budget, so it starts once no running step
  holds any memory and runs alone among the steps that have an estimate, rather than never.
  Nothing is guaranteed to fit: the budget is a sum of estimates, not a limit on memory.
- **First come, first served:** a step whose estimate does not fit waits at the head of the
  ready queue, and the steps behind it wait too, as for weights. When it waits, the run says
  once per node on stderr:
  `[barca] train waits for memory: estimated 6 GB, 8 GB of the 12 GB memory budget in use`.
- **Batched calls** (`batch=`): a call is one function call with one peak, which every key of
  the call records. The call counts once, at the largest estimate of its keys, never once per
  key. A key's estimate is the peak of the calls it ran in, so a smaller call is estimated as
  large as the larger calls before it.
- **`parallel()`:** a step that calls `parallel()` keeps its memory counted while it waits for
  its branches, which count their own. Memory held only by such waiting steps never holds a
  step back, since it comes back only when their branches run.
- A sensor that is not counted against the capacity (no `weight=` above 1) reserves no memory.
- The budget changes when steps run, never what they compute: outputs and cache decisions are
  the same with or without it.

Under `barca serve`, `[server] memory_budget` (or `BARCA_SERVER_MEMORY_BUDGET`) is one budget
every run of the server shares, beside `[server] capacity` (it needs one): `barca docs
serve-ops`, "A capacity shared by every run".

### A step that has never been measured: `memory_default`

Experimental (#1152). A new step, and on macOS a light step whose peak is not known, has no
estimate, so a budget does not count it: several of them can start beside steps that fill the
budget. `memory_default` is what such a step reserves instead of nothing:

```toml
# barca.toml
[execution]
memory_budget = "10GB"
memory_default = "6GB"   # or "6GiB", a number of bytes, or "off" (the default)
```

`BARCA_MEMORY_DEFAULT` wins over it. It is off unless set, and does nothing without a memory
budget (the run's, or its server's `[server] memory_budget`, which counts each step at what
its run reserves for it).

- A step with an estimate is counted at the estimate, whether that is below the default or
  above it. Once a step's first run has recorded a peak, the default no longer applies to it.
- A default above the budget counts as the whole budget, like an estimate above it: steps with
  no estimate then run one at a time, rather than never.
- A sensor that is not counted against the capacity reserves nothing, as without the default.
- Not tested yet: how a batched call and a `parallel()` branch with no estimate are counted
  under the default.
- When such a step waits, the run says:
  `[barca] mem_a waits for memory: no estimate, the default 6 GB, 6 GB of the 10 GB memory budget in use`.
- `barca get pipeline.py --dry-run --json` has `memory_default` (bytes; absent when not set)
  beside `memory_budget`, and the steps that would reserve it have
  `"memory": {"bytes": 6000000000, "observations": 0, "source": "default"}`.
- Like the budget, it changes when steps run, never what they compute.

In a project nothing has run in, with two independent steps that each take 0.8 s, the first
run with `BARCA_MEMORY_BUDGET=10GB` runs them together; with `BARCA_MEMORY_DEFAULT=6GB` as
well, one after the other; with `BARCA_MEMORY_DEFAULT=4GB`, together again.

```bash
BARCA_MEMORY_BUDGET=10GB BARCA_MEMORY_DEFAULT=6GB barca get pipeline.py
```

## How a node is identified

A node id is `<file>:<function>` (for example `pipeline.py:clean`), or the explicit `name=`.
Targets on the command line can use the bare function name (`barca get clean pipeline.py`).
Several targets come before the files, separated by commas or spaces (`barca get clean,report
pipeline.py` and `barca get clean report pipeline.py` are the same run): their
upstream cones are planned together, so an asset both need materializes once, and the JSON
output is keyed by target ([Scripts and AI Agents](/reference/agents/)).
With no target, `barca get pipeline.py` materializes every asset and sensor in the file and skips
tasks (previously it ran them too); run a task with `barca run <task> pipeline.py`.
An input defined in another file is imported like any Python name (`from pipelines.sources
import raw`, then `inputs={"r": raw}`); barca resolves the import statically. Use
`asset_ref("other/file.py:raw")` to name one without importing it. See [Discovery](/reference/discovery/).

## Naming

An asset is an ordinary Python function, so its name is an ordinary Python name. If a file
imports a module (`import carry_forward_registry`) and also defines an asset with the same
name, the `def` rebinds the name and shadows the module for the rest of the file. Give the
import an alias (`import carry_forward_registry as cf_registry`) or rename the asset. Barca does
not warn about this; Python simply uses the later definition.

## Static analysis

Static extraction reads source without importing user code. Literal partition key lists
need no resolver import; a nonliteral `partitions(<expression>)` imports the pipeline
module to evaluate its keys; so does a list with an element that is not a string or integer
literal (`partitions(["us", OTHER_REGION])`). The other decorator arguments must be written in
the forms of "Values barca reads" above; any other value is an error. Dynamic decorator construction
(building `inputs` in a loop, calling a decorator through a variable) is not visible to the
planner. An argument barca does not define, and `**options` in a decorator call, are errors
("Accepted arguments" above). `@unsafe` is a marker with no runtime effect.

## Unused inputs

A declared input costs something even when the function ignores it: the upstream is
materialized first, its value is loaded and passed, and it is part of the step's cache key. At
plan time barca reads each function body (statically: nothing is imported or run) and warns
about an input the function never uses:

```python
from barca import asset


@asset()
def raw() -> list:
    return [1, 2, 3]


@asset(inputs={"raw": raw})
def report(raw: list) -> int:      # `raw` is never used
    return 42
```

```
[barca] warning: pipeline.py:report never uses its input `raw`. It is still loaded in full each time the step runs, and it counts toward the step's cache key. Use it, remove it from inputs=, or rename the parameter `_raw` if it is there for ordering only (a `_` input is not loaded and never flagged)
```

**The rule.** An input is reported when its parameter name does not start with `_` and the
function body never mentions the name, or mentions it only as `del name`. A mention is the name
in code, anywhere in the body (reading it, passing it to a helper, a nested function, a
comprehension, an f-string, assigning to it), or the name as a whole word inside any string in
the body: `duckdb.sql("select * from orders")`, `pl.sql("... from orders")` and
`df.query("amount > @threshold")` read variables by name, so `orders` and `threshold` are used
there. The check is deliberately conservative, so a warning means the input really is unused;
when barca cannot tell, it says nothing.

When a local name shadows an imported module, calls through that name may resolve SQL or
expression inputs dynamically. This includes names captured by `match` and names bound by
nested `def`, `async def` or `class` definitions. Such calls are treated conservatively;
a module import alone does not prove the receiver still refers to that module.

The string match is on whole identifiers and is case-sensitive: `orders` is not found in
`reorders`, `orders_v2` or `Orders`. Every string and bytes literal in the body counts,
multi-line, concatenated and the text of f-strings included, except a string that is a statement
on its own: a docstring that describes an input does not use it. Comments never count.

**Never reported:**

- an input whose name starts with `_`. This is the way to say "unused on purpose": the step
  still runs after the upstream and still re-runs when the upstream changes, but nothing is
  loaded and the parameter is `None` ([Tasks](/reference/tasks/)). Rename both
  the key in `inputs=` and the parameter;
- a function whose body is only a docstring, `pass`, `...` or `raise`: a stub, or a gate that
  only raises, uses nothing by definition;
- a function that takes `**kwargs`, or whose body mentions a name through which Python can
  reach a parameter without naming it, as a bare name or as an attribute
  (`builtins.locals()`, `inspect.currentframe().f_locals`, `sys._getframe()`, `**locals()`).
  Then no input of that function is reported.
  Dynamic access names: `locals`, `vars`, `eval`, `exec`, `currentframe`, `_getframe`, `f_locals`, `f_back`, `getargvalues`, `inspect.stack`.
- a function that passes text barca cannot read to a call that resolves names from text: an
  argument is a variable, a module constant, an f-string or a concatenation rather than a
  literal (`duckdb.sql(QUERY)`, `con.execute(q)`, `duckdb.table(name)`, `pl.sql(q)`,
  `pl.SQLContext(frames)`, `df.query(expr)`; `df.eval(expr)` is covered by `eval` above). Then
  no input of that function is reported. The call is recognised by its name alone, as a method
  or attribute of anything, or as a bare name, also under an import alias
  (`from duckdb import sql as dsql`); any argument that is not a literal makes it unreadable.
  Using such a call as a value instead of calling it (`q = duckdb.sql`,
  `map(con.execute, queries)`) silences the function too. The one exception: a call on a name
  that `import` binds to a module of the Python standard library or to one of the packages
  listed below, and that the function never rebinds, is not a query entry point
  (`pa.table(d)`, `np.view(...)`, `json.query(...)`). A call on any other module stays silent:
  it may be your own (`mylib.sql(QUERY)` where `mylib` does `from duckdb import sql`, a `db`
  helper wrapping a connection) or a package barca does not know.
  Unrelated packages: `pyarrow`, `numpy`, `matplotlib`, `scipy`, `sklearn`, `requests`, `httpx`, `aiohttp`, `urllib3`, `yaml`, `orjson`, `torch`, `tensorflow`, `xgboost`, `lightgbm`, `statsmodels`, `seaborn`, `plotly`, `networkx`, `sympy`, `boto3`, `botocore`, `fsspec`, `tqdm`, `pydantic`, `click`, `rich`, `PIL`, `cv2`, `jinja2`, `dateutil`, `pytz`, `barca`.
  Query entry points: `sql`, `execute`, `executemany`, `query`, `from_query`, `table`, `view`, `read_sql`, `read_sql_query`, `SQLContext`.
- an input annotated `duckdb.DuckDBPyRelation`: barca binds it as a view named after the
  parameter, so SQL in a helper function, which this check does not read, can use it without
  the step's body naming it at all ([Output Formats and Types](/reference/types/));
- an input that comes from a `@sensor`: depending on a sensor without reading its value is how
  a step is made to re-run when outside state changes ([The Cache](/reference/cache/)).

**Where it appears.** `barca plan`, `barca get`, `barca run` and `get|run --dry-run` report the
same warnings in the same two places: one `[barca] warning: ...` line per unused input on
stderr, in every output mode (`--pretty`, `--json`, `--agent`), printed before any step runs; and
the `warnings` array of the JSON output, `[]` when there are none:

```json
{"kind": "unused_input", "node": "pipeline.py:report", "param": "raw", "message": "pipeline.py:report never uses its input `raw`. ..."}
```

Only the steps the command plans are checked: `barca get report pipeline.py` warns about
`report` and what is upstream of it, not about other steps in the file; `barca plan` and
`barca get` with no target cover the whole file. A step is reported once per unused input, however
many partition keys it has, and whether or not it is served from cache: the list depends on the
source and the target only. `barca list` and `barca status` do not report it. A warning never
changes the exit code or the cache.

For an input annotated `pl.LazyFrame` the message says, instead of "loaded in full", that a
parquet artifact is opened but not read.

**Limitations.** The check works on names, in one function body, and prefers silence to a wrong
warning. That costs missed warnings:

- It does not follow the value. An input that is only assigned to (`raw = None`) or only passed
  to a helper that ignores it is not reported.
- A string that happens to contain the input's name counts as a use, whatever the string is
  for: `return {"orders": 1}` or a log message naming `orders` hides an unused `orders`.
- Any call named like a query entry point with an argument that is not a literal silences the
  whole function, SQL or not, unless it is a call on a standard-library module or one of the
  listed packages: `client.query(params)`, `cursor.execute(statement, values)`,
  `tensor.view(n, -1)` and `mylib.table(name)` silence, because a local variable or a module
  barca does not know may hold anything. So does any use of such an attribute as a value
  (`request.query`, `self.table`), and any mention of a dynamic access name.
- An unused `duckdb.DuckDBPyRelation` input and an unused sensor input are never reported.

And one wrong warning it cannot avoid: a function whose input is read only from somewhere this
check does not look. That is a helper function that inspects its caller's frame, DuckDB with
`python_scan_all_frames` reading a caller's variable from SQL inside a helper, or an alias made
outside the body (`grab = locals` at module level, then `grab()`), or a file of your own that
is named like a standard-library module or a listed package and re-exports a query entry point
(a project `json.py` doing `from duckdb import sql`). Mention the input by name
in the body, or `_`-prefix it, to say otherwise. There is no flag or configuration key that
turns the warning off.

## Sensors

`@sensor` observes external state and has no inputs. It is polled whenever a run needs
it, including with its default `Manual` freshness. Use `Schedule(...)` for its own ticks
under `barca serve`. `Always` is also accepted; sensors are polled either way. Under `barca
serve` with the scheduler running, a request reads a sensor the scheduler polled since its last
tick was due instead of polling it again ([Scheduling With Cron](/scheduling/), "A request reads what the
scheduler polled").

| Return | Meaning |
| --- | --- |
| `False` or `(False, value)` | No change. Retain the previous observation and its value. On the first poll, initialize from the supplied value or `None`. |
| `True` or `(True, value)` | Changed. Advance freshness even if the value is absent or equal to the previous value. Without a value, downstream receives `None` and can fetch or generate the data. |
| A value other than a boolean/two-item tuple | Compare its content with the previous value. For example, return an mtime, ETag, or a dictionary of key versions. |

Consumers receive the optional value, never the change flag. Assets follow normal freshness
rules; tasks follow their normal execution rules. A dictionary used by `partitions_from`
is compared per key, so a snapshot reporting changes updates only the affected chains.
A source defining dynamic partition keys must supply a list or dictionary when it changes.

**Migration:** the change flag was ignored through 0.32.0. A sensor that always returned
`(True, etag)` to request comparison should now return `etag` alone. A boolean payload can
be wrapped in a dictionary for content-based comparison.

A sensor returning `(True, value)` with a non-`None` value prints a warning once per node
per CLI or server process: it always counts as changed. Return the value alone to compare
its content, or `(True, None)` to signal a change without data and silence this warning.
Successive server polls and replacement workers do not repeat it.

`barca get <sensor> pipeline.py` observes one sensor. `barca get pipeline.py` (no target) observes
every sensor, including one nothing depends on: a sensor is something `get` can target, and
observing is read-only. Tasks are the only nodes a bare `get` skips.

Explicit references to `globals`, `locals`, `vars`, `exec`, `eval` or `__builtins__` make imported barca
names uncertain, even when the reference is aliased, qualified or shadowed. Such names are
left to Python's argument checks and their nodes conservatively hash the whole module
([The Cache](/reference/cache/)). The static checks do not resolve arbitrary reflective indirection
or runtime side effects.

See also: [Tasks](/reference/tasks/), [The Cache](/reference/cache/), [Scheduling With Cron](/scheduling/).

---

*The same text is in your terminal: `barca docs assets`.*
