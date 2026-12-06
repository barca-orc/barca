---
pagefind: false
title: 'RFC-0017: One Artifact per Batched Call'
description: 'A batched call writes one sorted parquet file for all its keys, and each key is a row range of that file with its own hash, instead of one file per key. Draft: a design to review, not a commitment.'
---

- **Status:** Draft
- **Date:** 2026-12-02
- **Touches:** barca-core | python/barca | HTTP server
- **Supersedes / Related:** Builds on [RFC-0013](/rfcs/0013-batched-partitions/) (batched partitions) and [RFC-0012](/rfcs/0012-cache-size-limit/) (cache eviction). Asked for by #1104, whose owner decision (2026-11-22) scopes the release to this document and does not commit to building it.

---

## 1. Summary

A batched call (`batch=`) that returns a table writes one parquet file per key today. This RFC
proposes that it writes **one file per call**, sorted by partition key only, and that
each key's result is **a row range of that file with a hash of its own**. Run hashes, cache
decisions, per-key invalidation and what a consumer receives do not change. What changes is
where a key's bytes are and how they are found: the artifact reference gains a range, and
readers, eviction and remote reads have to honour it.

Nothing here is implemented. The sections below state what would have to be true before it is.

## 2. Motivation

#1104 measured where a batched call's time goes after the function returns, on 0.46.2 with
1,209 keys and `batch=50` (synthetic data, a loaded laptop; the shape of the cost, not absolute
numbers):

- **Split**, 0.5 to 2.3 ms per key: DuckDB writes one parquet file per key, each sorted by every
  column (`COPY ... PARTITION_BY ... ORDER_BY`). Writing the same rows as one sorted file took
  0.07 to 0.38 ms per key.
- **Write**, 0.4 to 2.9 ms per key: for each key, a temporary file and two renames, a second
  read of the file to hash it, a footer read for the row count, and a report to the coordinator.

Both costs are per file, and the number of files is the number of keys. Two byte-preserving
changes shipped in 0.51.0 (a call's keys with no rows are encoded once; the split reports its
parts), and #1104 found that the other things it tried either changed bytes or were unsafe with
more than one DuckDB thread. The file count is also what `barca gc`, the store upload and the
object store's request count scale with: a full build writes one file for every key of every
partitioned node.

One file per call removes the per-key file from the split and most of the per-key work from the
write. It is the only option #1104 found that could remove most of both.

## 3. Guide-Level Explanation

### 3.1 What a user sees

Nothing in a pipeline changes. `@asset(batch=50)` still returns a table with the dimension
column, each key still has its own run hash, `barca status` still counts keys, a consumer of one
key still receives that key's rows, and refreshing one key still recomputes that key.

`barca get -o value` of one key and `barca.get()` return the same rows as before. The
`_barca_artifact` reference of a key gains two fields when the key lives in a call file:

```json
{"_barca_artifact": {"path": ".barca/artifacts/p.py--scored/calls/9f2c….parquet",
                     "format": "parquet", "size_bytes": 1840,
                     "rows": [1200, 1252], "key": {"retailer": "r7"}}}
```

`path` is then a file that holds other keys too. A script that opens `path` directly and expects
only one key's rows is the one thing that breaks; `rows` says which rows are the key's.

### 3.2 Opting in

Proposed as an opt-in per node while it is experimental, not a new default:
`@asset(batch=50, batch_artifact="call")`. Without it a node keeps one file per key. The run hash
does not include it: the same ordered rows are the same result either way.

## 4. Reference-Level Explanation

### 4.1 The call file

- One parquet file per call, at `{artifacts}/{node}/calls/{call_hash}.parquet`. `call_hash` is
  the SHA-256 of the sorted list of the run hashes of the keys the call wrote, so two calls that
  compute the same keys with the same inputs write to the same path, as two runs of one key do
  today.
- Rows sorted by the dimension columns only, with explicit `sort_by=` ordering within
  each key when requested. Each key is one or more whole row groups: a row group never holds two keys, so a key
  can be read by row group without decoding its neighbours.
- A key with no rows has no row group. Its artifact is the file's schema and a zero-length
  range.

### 4.2 A key's reference and hash

A key's materialization row keeps `artifact_path` (the call file) and gains `row_start`,
`row_end` and the row groups' ordinal range. Its `output_hash` is **not** the file's SHA-256,
which would change whenever a neighbouring key changes. It is the SHA-256 of the key's row
groups as encoded (the column chunks' bytes, in order, and the schema), read back from the file
once after it is written. That preserves what the per-key hash is used for:

- **Early cutoff** (`cutoff=True`) and the "new bytes for the same run hash" warning compare a
  key's hash across runs. Equal ordered rows must give an equal hash whatever else is in the call. This
  is the property that has to be proven before anything is built: DuckDB's encoding of a row
  group must not depend on the row groups around it. #1104's finding that a single sorted
  write is not byte-stable across thread counts is a warning that it may not hold as it is.
- **Store verification** compares a digest of what was uploaded. The upload receipt stays the
  file's SHA-256; the key's hash is a second, narrower digest.

### 4.3 Readers

Every place that turns an artifact reference into rows has to honour the range:

- **Worker inputs.** A consumer of one key reads the key's row groups. A lazy table input over
  many keys (`duckdb.DuckDBPyRelation`, `pyarrow.dataset.Dataset`) is a scan of the distinct
  call files with a filter on the dimension column, which is what a Hive-partitioned scan does
  today with one more level of pruning lost: the key is found by row-group statistics, not by
  file name.
- **`barca get -o value`, `barca.get()`, `barca sql`.** The same read, by range.
- **Inspection.** `barca status` reads row counts from the range, not from the file's footer.
- **Sinks.** A file sink of one key copies the artifact's bytes today (#1005). A range is not a
  file: the sink is encoded from the key's rows instead, which gives up byte-equality between
  sink and artifact for these nodes.

### 4.4 Eviction and supersession

A call file is live while **any** key's current materialization points into it. That changes
`barca gc` in two ways:

- A key that is recomputed alone (one key refreshed, or a call that failed for one key and was
  retried smaller) writes a new, smaller call file, and its old rows stay in the old file for as
  long as the other keys of that file are current. Space is reclaimed per file, not per key. A
  node whose keys are refreshed one at a time accumulates files that are mostly dead rows; a
  compaction step (rewrite the live keys of sparse files into one) would be needed, and is not
  designed here.
- "Least recently read" is per file. One hot key keeps a whole call's rows.

### 4.5 The artifact store

- **Upload:** one object per call instead of one per key. Fewer requests; an upload that fails
  now owes every key of the call.
- **Fetch:** a consumer of one key needs a range of an object. The range-read cache
  (`_range_cache.py`) already reads parquet row groups by range from a store; a cache hit that
  must be local as a file (a pandas input) would fetch the whole call object for one key.
- **A server's ledger** reports a key with its object and its range. Two machines that batch
  the same node differently (`--batch` is not part of the run hash) produce different objects
  for the same keys; the ledger keeps whichever was recorded last, as it does for files today.

### 4.6 What does not change

Run hashes, plan decisions, `--partition`, `--refresh` by key, partial failure (`barca.Failed`,
a missing key), retries of failed keys in smaller calls, and the per-key rows of
`materializations`. A dict result and a pandas result keep one file per key: only a table that
DuckDB splits is affected.

## 5. Alternatives

- **Keep one file per key and cut the per-file cost.** Done as far as bytes allow (0.51.0);
  #1104's measurements say what is left is mostly the file itself.
- **One file per call, plus one small index file per key.** Keeps every reader that wants a
  path per key working, and keeps the file count, which is the cost.
- **A dataset directory per node** (Hive-partitioned, as dataset sinks are). That is the current
  layout seen from the reader's side, with the same number of files.
- **Write per key from a thread pool.** Measured in #1104: faster in a quiet round, slower in a
  loaded one, and no change to the number of files.

## 6. Open Questions

1. Is a row group's encoding independent of its neighbours for every type DuckDB writes, at
   every thread count? If not, the key's hash has to be over decoded rows, which costs a read
   and a canonical encoding of its own.
2. Compaction of call files whose keys were mostly recomputed elsewhere: when, and how it is
   kept from fighting with runs that read the file.
3. Whether file sinks of these nodes may differ in bytes from the artifact.
4. Whether a consumer that needs a local file should get a per-key file extracted on first
   read, and whether that file is then a cache entry of its own.
5. The opt-in's name, and whether it could ever become the default while scripts that open
   `path` directly exist.

## 7. Evidence it would need

- The same ordered rows give the same key hash across runs, call sizes, thread counts and DuckDB 1.x
  and 2.x, for every column type the split supports today.
- Split and write time per key on the #1104 fixtures, before and after.
- A one-key refresh, a one-key failure with retry, `cutoff=True` below a batched node, and a
  one-key read through the store, each with the same results as one file per key.
- `barca gc` on a node refreshed one key at a time: what it reclaims and what it cannot.
