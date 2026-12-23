# ready_order

Ready order and backfill against first in, first out, for [#1152](https://github.com/barca-orc/barca/issues/1152)
item 4, which asks for this comparison before any change. Nothing here changes barca.

barca starts ready steps first in, first out: the step at the head of the ready queue starts
when its `weight=` fits what is left of the capacity, and nothing behind it starts first. The
alternatives exist nowhere in barca, so the comparison is a simulation of one run (`sim.py`,
standard library only), and `bench.sh` then checks the simulation of first in, first out
against a real `barca get`.

```bash
benchmarks/ready_order/bench.sh                    # the tables, then the check (about 20 s)
BARCA=/path/to/barca benchmarks/ready_order/bench.sh
python3 benchmarks/ready_order/sim.py              # the tables alone
```

## Policies

| Policy | What it does |
|---|---|
| `fifo` | barca today |
| `fifo+backfill` | while the head does not fit, a later step that fits starts if, by its duration estimate, it ends before the head could start, or uses weight the head will not need then. Estimates are the true durations |
| `fifo+backfill~` | the same with every estimate off by a random factor (log-normal, sigma 0.5: two thirds of them within 0.6 to 1.65 times the truth) |
| `longest` | ready steps ordered by duration estimate, longest first; the head still blocks |
| `critical` | ordered by estimated remaining critical path (the step and the longest chain of steps that read it), longest first |
| `critical+backfill` | both |

## Results

Simulated, 2026-12-23. Step mix of the first two workloads: 85% weight 1 and about 2 s, 10%
weight 4 and about 10 s, 5% weight 8 (the whole capacity) and about 20 s, durations
log-normal around those. Columns: a step's wait is from ready to started; "longest heavy wait"
is over steps that take half the capacity or more; "unused while waiting" is capacity left
free while some step was ready, as a share of capacity times total; "longest delay of a head"
is, for a step that reached the head and did not fit, how long after the running steps would
have made room for it it started (0 under `fifo`).

### independent: 300 steps, capacity 8

| policy | total s | vs fifo | mean wait s | p95 wait s | longest heavy wait s | unused while waiting | longest delay of a head s |
|---|---:|---:|---:|---:|---:|---:|---:|
| fifo | 780.1 | +0.0% | 434.1 | 755.9 | 760.9 | 8.8% | 0.0 |
| fifo+backfill | 713.2 | -8.6% | 350.1 | 685.7 | 694.0 | 0.5% | 0.0 |
| fifo+backfill~ | 723.8 | -7.2% | 331.9 | 692.0 | 704.6 | 1.7% | 7.4 |
| longest | 731.4 | -6.2% | 658.6 | 728.8 | 669.4 | 3.5% | 0.0 |
| critical | 731.4 | -6.2% | 658.6 | 728.8 | 669.4 | 3.5% | 0.0 |
| critical+backfill | 706.3 | -9.5% | 619.6 | 704.2 | 647.5 | 0.1% | 0.0 |

### layered: 6 layers of 40, each step reads 1-3 of the layer before, capacity 8

| policy | total s | vs fifo | mean wait s | p95 wait s | longest heavy wait s | unused while waiting | longest delay of a head s |
|---|---:|---:|---:|---:|---:|---:|---:|
| fifo | 523.5 | +0.0% | 65.9 | 151.4 | 175.4 | 9.5% | 0.0 |
| fifo+backfill | 475.9 | -9.1% | 52.9 | 124.7 | 201.6 | 0.9% | 0.0 |
| fifo+backfill~ | 495.3 | -5.4% | 40.7 | 126.3 | 219.0 | 4.1% | 13.4 |
| longest | 509.7 | -2.6% | 40.5 | 187.1 | 76.2 | 7.3% | 79.9 |
| critical | 518.2 | -1.0% | 94.7 | 386.7 | 390.6 | 9.3% | 84.1 |
| critical+backfill | 472.6 | -9.7% | 83.5 | 297.3 | 352.8 | 0.5% | 73.2 |

### chain: 300 steps of 2 s, then a chain of 30 steps of 5 s, capacity 8

| policy | total s | vs fifo | mean wait s | p95 wait s | longest heavy wait s | unused while waiting | longest delay of a head s |
|---|---:|---:|---:|---:|---:|---:|---:|
| fifo | 224.0 | +0.0% | 33.4 | 70.0 | 0.0 | 0.0% | 0.0 |
| fifo+backfill | 224.0 | +0.0% | 33.4 | 70.0 | 0.0 | 0.0% | 0.0 |
| fifo+backfill~ | 224.0 | +0.0% | 33.4 | 70.0 | 0.0 | 0.0% | 0.0 |
| longest | 150.0 | -33.0% | 38.1 | 80.0 | 0.0 | 0.0% | 2.0 |
| critical | 150.0 | -33.0% | 38.1 | 80.0 | 0.0 | 0.0% | 2.0 |
| critical+backfill | 150.0 | -33.0% | 38.1 | 80.0 | 0.0 | 0.0% | 2.0 |

### independent: the first 60 steps, capacity 1

| policy | total s | vs fifo | mean wait s | p95 wait s | longest heavy wait s | unused while waiting | longest delay of a head s |
|---|---:|---:|---:|---:|---:|---:|---:|
| fifo | 334.1 | +0.0% | 144.9 | 317.9 | 332.2 | 0.0% | 0.0 |
| fifo+backfill | 334.1 | +0.0% | 144.9 | 317.9 | 332.2 | 0.0% | 0.0 |
| fifo+backfill~ | 334.1 | +0.0% | 144.9 | 317.9 | 332.2 | 0.0% | 0.0 |
| longest | 334.1 | +0.0% | 259.7 | 330.7 | 333.3 | 0.0% | 0.0 |
| critical | 334.1 | +0.0% | 259.7 | 330.7 | 333.3 | 0.0% | 0.0 |
| critical+backfill | 334.1 | +0.0% | 259.7 | 330.7 | 333.3 | 0.0% | 0.0 |

Check against a real run (macOS, 16 cores, other work running; barca 0.63.1): the `real`
workload is 40 steps of 0.1 to 1.6 s at weights 2, 8 and 16 and a capacity of 16.

| | |
|---|---|
| real run, first step start to last step end | 15.7 to 16.6 s over 4 runs |
| simulated first in, first out, in the real run's queue order | 15.5 s |
| difference in when a step started | median 0.11 to 0.60 s, largest 0.22 to 1.09 s |

## What the numbers say

- With weights that differ, `fifo` leaves about 9% of the capacity unused while steps wait.
  Backfill takes total time down 9% with exact estimates and 5 to 7% with estimates off by
  the factor above, and then delays a waiting head by up to 7 to 13 s (a third to two thirds
  of a heavy step), because a backfilled step outran its estimate. Nothing bounds that delay
  except the length of the backfilled step: a limit on it has to be a limit on which steps
  may be backfilled, not a promise about the head.
- Ordering alone, with the head still blocking, gives 1 to 6% on the mixed workloads and
  moves the wait onto short steps: mean wait rises by half or more on the independent
  workload. In the layered workload `critical` more than doubles the longest wait of a
  heavy step (175 s to 391 s): a newly ready step with a longer path goes ahead of a heavy
  step already at the head, again and again. Reordering needs a rule that a step that has
  reached the head keeps it.
- Ordering pays where the graph has one long chain behind many short independent steps:
  33% there (the chain is 150 s; first in, first out starts it after 75 s of queue).
- At a capacity of 1 no policy changes total time; ordering only changes which results come
  first.

## Limits

- One run. Not simulated: several runs of a server sharing a capacity, the memory budget,
  `parallel()`, batched calls, retries, steps leased several to a worker.
- The duration estimate of the noisy policy is one random factor per step. barca's estimate
  is a moving average per node, and a step with no history has none: no fallback is modelled.
- The workloads are made up. The mix is in `mix()` and `workloads()` in `sim.py`; a recorded
  run's steps (weights, durations, inputs) can be put in their place.
- The check takes the queue order from the real run: the planner's order of independent steps
  is not their order in the file. It checks the model of weights and head-of-line blocking,
  not the order.
