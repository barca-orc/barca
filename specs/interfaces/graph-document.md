# Graph document, version 1

The experimental Rust entry point is `barca_model::graph_document::parse_json`. It
accepts one complete JSON document and returns a validated DAG. A caller supplies
the document text after reading its transport. This parser has no working-directory
or file-resolution behavior. Runtime payloads travel as JSON values. Any runtime
references to local files are resolved by the runtime and its host.

```json
{
  "schema_version": 1,
  "graph_id": "reports",
  "nodes": [{
    "id": "total",
    "kind": "asset",
    "runtime": "python",
    "content": {
      "source_file": "pipeline.py",
      "function_name": "total",
      "param_types": {},
      "return_type": null
    },
    "code_digest": "total-v1",
    "output_format": "json"
  }]
}
```

The version must be the integer `1`. The graph ID is a nonblank string. The
nodes array may be empty. Node IDs must be unique within a document. All
references are exact node IDs within that document and may point forward.
The DAG orders nodes by ID independently of submission order.

## Nodes

| Field | Shape and default |
| --- | --- |
| `id`, `kind` | Required. The ID uses ASCII letters, digits, underscores and hyphens. Kind is `asset`, `sensor` or `task`. |
| `runtime`, `content` | Required. The runtime name uses the same characters as a node ID. The JSON content is defined by the named runtime. |
| `code_digest` | Optional nonblank producer digest. Supply it for file references and other external code. Update it when referenced code, constants, or helpers that affect results change. A server fingerprints the operations a submitted node calls itself, so a submission needs none. |
| `description`, `tags` | Optional string and string-to-string object. |
| `inputs`, `partitions` | Objects keyed by input and dimension name, both empty by default. Names use the same characters as node IDs. |
| `output_format` | Optional explicit serializer. The names are `json`, `parquet`, `csv`, `pickle`, `text` and `yaml`. Omission delegates serialization to the runtime. |
| `freshness` | `{"type":"Always"}`, `{"type":"Manual"}` or `{"type":"Schedule","value":"* * * * *"}`. All three node kinds default to `Always`. |
| `schedule` | Optional for Schedule freshness. Fields are `max_failures` (positive 32-bit integer), `timeout_seconds` (unsigned 64-bit integer, zero means unlimited) and `batch` (the per-run batch override string). Omitted values use scheduler defaults. |
| `batch` | `{"type":"size","size":64}`, `{"type":"all"}` or `{"type":"groups","groups":[["delivery=A","delivery=B"]],"strict":false}`. Sizes are positive. Groups contain distinct key labels. Omission gives one key per call. |
| `sinks` | Array of objects with `path` and optional `server_only` (default false), `serializer`, `partition_by` (column names) and `rows_per_file` (positive integer). Dataset paths end in `/` and use Parquet. The model fills dataset dimension order alphabetically. |
| `env` | List of declared environment names, empty by default. The run hash incorporates resolved values. |
| `execution` | Object with `weight` (default 1), `retries` (total attempts, default 1), `retry_backoff_seconds` (default 0), `timeout_seconds` (default 0). Weight and attempts are positive integers. Retry backoff is a nonnegative number whose attempt-scaled delay must fit a duration. Timeout is a nonnegative integer in seconds. |
| `deterministic`, `cutoff` | Booleans, both default `true` for assets. An asset cannot set `cutoff` to `false`. The DAG applies the existing determinism warning and downstream content-cutoff policy. |
| `drop_extra_keys` | Batched output control, default `false`. It requires `batch`. |
| `sort_by` | List of column names a returned table is sorted by before it is written, empty by default: each key's rows of a batched call's table, or the one table of a node without `batch`. |

## Inputs and partitions

An input value has a `node` ID, an optional `mode` (default `direct`), and
an optional `format` that must equal the upstream's explicit output format.
Cross-runtime inputs require an explicit upstream format of JSON or Parquet.

- `direct` reads one artifact, using the matching partition for a partitioned
  producer. A direct binding to an unpartitioned source from a node that does
  not derive its dimension from that source reads the whole mapping.
- `keyed` names the parameter for one value from a mapping that defines a
  dimension on this consumer. The dimension uses `{"type":"source","node":"manifest"}`.
  Declare at most one keyed binding per source. Without one, the planner uses
  the source ID as the implicit parameter when the artifact is a mapping.
  A source can also return a list of keys. With a list, the existing planner
  leaves any explicit input binding as an ordinary artifact read.
- `collect` uses the existing fan-in edge. The summary in the example consumes
  all applicable current keys of its upstream.

An unpartitioned asset or sensor with `output_format: "json"` can supply a
`source` dimension. A partitioned producer can supply a dimension through
`{"type":"inherited","node":"decode"}`. Both nodes must have a single dimension
with the same name, and the consumer must declare a direct input to that
producer. The consumer inherits the key domain and reads the producer's
per-key artifact. It receives the root mapping's values only through an
explicit whole-mapping binding.

Multiple axes compose as a Cartesian product. For example, these declarations
give four coordinates with names `month` and `tier`:

```json
{
  "month": {"type": "static", "values": ["2026-11", "2026-12"]},
  "tier": {"type": "static", "values": [1, 2]}
}
```

Static values are strings or signed 64-bit integers. Keys must be distinct after
stringification. Multiple source axes are supported when each has a distinct
unpartitioned producer. Mixing static and source axes and inheriting multiple
axes are unsupported by the existing planner. Submit resolved static keys and
resolved groups for computed partition and batching rules. Python expressions
are outside the document grammar.

## Terminal sinks

The envelope accepts `sinks` entries such as
`{"asset":"summary","destination":{"path":"report.json","server_only":true}}`.
The asset belongs to this document. The compiler lowers this edge to the same
publication plan as a node’s nested `sinks` array. Sink settings are separate
from computation identity. A cache hit can publish a new destination. The
dynamic HTTP endpoint refuses both forms of sink declarations.

## Fingerprints and runtime capabilities

Barca hashes canonical JSON for the definition fingerprint. It includes the
document version domain, graph ID, kind, runtime, payload, producer code digest,
declared input bindings and partition definitions, output format and
sort columns. Object key order and graph node order do not affect the hash.
Array order is significant. Changing batch size, retries, backoff, timeouts,
weight, or freshness keeps the definition hash stable. Upstream results and
environment values contribute through the existing run-hash protocol.

The parser validates structural rules, including duplicate names, missing
references, cycles, invalid cron expressions, and incompatible explicit formats.
The caller must check runtime availability, the runtime's payload contract,
and whether its features implement the accepted structure. Graph ID contributes
to the definition fingerprint. Node IDs still address the existing DAG and
its storage. Revision pinning, graph ID scoping, and submission ownership
remain open interface decisions.

## Local DuckDB runtime

For local execution, `runtime` can be `duckdb`. The payload is an object with
one nonempty string field `sql` containing a query.

Use one trusted query per asset. Each Parquet input becomes a temporary view.
Partitioned steps read their key with `getvariable('barca_area')` for a dimension
named `area`. Use `mode: "collect"` to read all selected input partitions together.
`sort_by` orders the output. File sinks support Parquet, including a separate
file per key. Each batch uses one DuckDB process and executes the query once
per selected key, with a separate cached output for each. The query can read
the number of selected keys in its batch with `getvariable('barca_batch_size')`.

A destination ending in `/` writes a Hive-partitioned Parquet dataset. Asset
dimensions precede `partition_by` columns. Full runs over static domains prune
obsolete key directories. Subset runs and disappearing upstream keys preserve
other directories. Remote artifact storage and redirected publication can
require Python helpers.

Local SQL runs with your account’s access to files and services. For submission,
list a trusted query file such as `approved.sql` in `[server] operations` and use
`"content":{"source_file":"approved.sql"}`. The server rejects inline SQL and
reads the query from its own deployment. Submitted nodes cannot declare sinks.

## Deliveries example

The [five-node JSON fixture](../../crates/barca-model/src/graph_document/fixture.json)
declares a scheduled manifest, keyed decode, cross-runtime scoring on an
inherited delivery domain, collection, and a publish task. Its runtime
payloads illustrate the contract. It is exercised as a document-to-DAG fixture
by the [Rust model tests](../../crates/barca-model/src/graph_document/tests.rs).

In decorated Python, the same dependencies use
`partitions_from(manifest)` with an aliased input for decode,
`partitions_from(decode)` with a direct input and `batch=64` for score, and
`collect(score)` for summary. The planner and runtime remain responsible for
membership changes, reuse, and the effects of running the publish task.

## Submitting a document to a server

Send the entire version 1 document as the body of `POST /dynamic`. For example:

    curl -H 'Content-Type: application/json' --data-binary @graph.json http://localhost:8274/dynamic

A successful response contains the graph ID, node count and revision (SHA-256 of
the exact submitted bytes). First submission returns 201 and a byte-identical
retry returns 200. Retrieve the original document with `GET /dynamic/{revision}`.
Whitespace or node reordering creates a distinct document revision; node computation
fingerprints still follow the rules above. Revisions survive server restart.

An accepted document joins the server's active graph and runs; which documents are
refused, what code they may call and which revision a run uses is owned by
[submitted graphs](../behavior/submitted-graphs.md). The project authentication policy applies
to both routes. A read-only server can retrieve existing revisions and accepts none. Documents
use the standard 2 MiB request limit.

The optional top-level `groups` array preserves organizational groups in the
resolved IR. Each group has a unique `id`, human-readable `name` and
`description`, ordered `members` (node or group IDs), and an `output` ID
among its members or descendants. Each member has at most one parent. Group
membership is independent of dataflow and computation fingerprints.
