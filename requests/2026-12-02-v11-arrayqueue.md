# ArrayQueue beside v11's queues, and batches of 8,192, on Grace and MareNostrum 5 (the sixth issue of the v11 request, 2026-12-02)

> **When to reply.** Send one reply for each cluster, through the person who gave you this request, as soon as that cluster is complete (step 5): do not hold one cluster's results for the other's. Message earlier only if something stops the request and you cannot repair it under "What you may change" below.

Read `README.md` in this directory first.

**This is a new request in the series of 2026-11-20, and it starts nothing over.** The fourth issue (`2026-12-01-v11-delays.md`, directory `ubq-v11-delays`) and the fifth (`2026-12-02-v11-between.md`, directory `ubq-v11-between`) stand as they are: leave their directories and their jobs alone, on both clusters, and complete and reply to each as it asks. This request has its own bundle, its own directory and its own plans, and its jobs do not wait for theirs: where several are in a queue, submit these beside them and cancel or reorder nothing.

## What this is

The earlier issues compared `ubq::v11`, version 11 of UBQ, with five other queues. This request adds a seventh queue to that comparison: **crossbeam's `ArrayQueue`**, a bounded multi-producer, multi-consumer FIFO whose one buffer is allocated when the queue is built. Every slot of the buffer holds an element beside a word that says whose turn the slot is, so for 8-byte elements it holds 16 bytes a slot, whatever is in the queue. It is the second bounded queue of the comparison, beside RBBQ, and it is given RBBQ's capacity (2^21 slots).

The source is **the fourth issue's frozen source with one arm added to the runner** (`sources/d0fe9a7f5df2…`, over the same vendored crates, which already held `crossbeam-queue`): the arm `arrayqueue`, in `src/bench_harness/hardware.rs`, with a unit test. No queue's code is changed, so v11 and the other queues are the fourth issue's.

It also adds **one batch size**. The fourth issue measured v11, BQ and the mutex over a deque in batches of 4 to 4,096, and the fifth the sizes between them. This request measures the next size, 8,192 elements a batch: half of one of v11's blocks of 16,384 slots.

The request asks four questions, one plan each:

- `correct`: does ArrayQueue deliver every element exactly once on these machines?
- `lines`: where does ArrayQueue stand along the three lines of shapes? This is ArrayQueue at every cell of the fourth issue's plan `lines`, each cell defined as the fourth issue defines its own, so that its results can be laid beside that plan's. v11 and RBBQ run beside it at fewer shapes, as a control of this build against the fourth issue's.
- `memory`: what does each queue hold when it is built, full, drained, and filled and drained again? This is the first issue's plan `memory` on this source, with ArrayQueue and every queue of the comparison in it, and the same at four smaller fills.
- `batch8k`: how does throughput go on past batches of 4,096? This is the fourth issue's plan `batches` at one more size, 8,192, at the same shapes, queues and delays, each cell defined as the fourth issue defines its batches of 4,096. The same queues run in batches of 4,096 with no delay beside it, as a control of this build against the fourth issue's.

**It is one build job and an array of ten tasks per cluster, as the fourth and fifth issues were, and shorter.** The build job builds the runner on a node, tests it, runs a smoke test and times GPFS once. Each task then has one node for at most an hour and a half and runs every cell of the four plans, in an order of its own. From a rehearsal of these plans on another machine, scaled by the earlier issues' trial times on these clusters, a task takes about 20 to 30 minutes: about 4 to 6 node-hours per cluster. The tasks start when the build has succeeded, as many at once as the scheduler allows. Each is a whole measurement on one node, so the order the tasks run in, and their nodes, do not matter.

A task keeps everything on its node's own disk (`$TMPDIR`) and writes to GPFS once, when it ends; the one exception is the runner the build job makes, which goes to GPFS as soon as it is built, so that the tasks can take it. While a task runs, `$ROOT/results` and its directory under `$ROOT/logs` are therefore empty, and its Slurm log holds a few lines: that is expected. Only the build job times GPFS against the node's disk (`probe.tsv`).

## What you may change, and what you may not

The person who sent this cannot reach these machines, and you can. **If something in this request's machinery does not work here, repair it and go on; do not stop and wait.** The fourth issue ran on Grace with its kit unchanged, and this kit is the fifth issue's with other plans: `make_plans.py` is new, `job.sh` and `summarize.py` know the new plans' names and ArrayQueue's, `job.sh` runs ArrayQueue's unit test beside v11's, and `drive.py` is the same file.

You may change:
- `kit/job.sh` and `kit/drive.py`: where files are kept, which directory is the node's own disk, module names, the memory-policy wrapper, time limits, anything about starting and collecting;
- the `sbatch` options of step 2 (account, partition, QOS, time, constraint, and a cap on the tasks that run at once, such as `--array=1-10%4`), if the scheduler refuses them or another choice starts sooner;
- in `kit/make_plans.py`, only what is needed for it to read the node's cores.

You may not change:
- the source and vendor trees inside the bundle, or the binaries: they are always built from the bundle by `job.sh`;
- what is measured: in `kit/make_plans.py` the queues, shapes, batch sizes, capacities, depths, delays, warm-up, durations and numbers of trials;
- a result file's contents.

A trial that crashes, hangs, is killed at its limit or miscounts is a **result**. It is recorded and reported, not repaired. The limit is 180 s a trial. A cell two of whose trials were killed at it is not run again in that task: its other trials are recorded as `not run`, so a result file still has one line for every trial of its plan. The same holds if the unit tests fail: report it in the reply and go on.

Before you change a kit file, copy it to `$ROOT/kit/orig/`. The reply carries `diff -u` of every changed file against its original, with a sentence saying why. A job already in the queue runs the `job.sh` it was submitted with: after a repair to `job.sh`, cancel the queued tasks and submit them again.

## 1. The bundle

Download `bundle.tar.gz` from the release https://github.com/Orkking2/UBQ/releases/tag/bsc-requests-2026-12-02b (direct link: https://github.com/Orkking2/UBQ/releases/download/bsc-requests-2026-12-02b/bundle.tar.gz) (sha256 `4ad90c47aa07643fa77de62c0070b1d35ec0f31611af268ddcaea2fd44ceb2a2`, 21.5 MB). The release `bsc-requests-2026-12-02` (without the `b`) is the fifth issue's, `bsc-requests-2026-12-01` the fourth's, and the earlier ones are older still: not those. Fetch it on a login node if it has outbound HTTPS, otherwise on another machine, and copy it over.

It goes into a new directory **beside the earlier issues'**: `PROJ` is the directory on the projects filesystem that holds the earlier issues' `ubq-v11-lines` and `ubq-v11-delays` (not scratch). Set it once in each login shell you use, on both clusters:

```sh
export PROJ=$(dirname "$(ls -d /gpfs/projects/*/$USER/ubq-v11-delays | head -1)")
echo "$PROJ"
```

If that prints nothing, set `PROJ` by hand to that directory. Then:

```sh
export ROOT=$PROJ/ubq-v11-arrayqueue
mkdir -p $ROOT && cd $ROOT
cp /path/to/bundle.tar.gz $ROOT/bundle.tar.gz
sha256sum $ROOT/bundle.tar.gz
tar xzf $ROOT/bundle.tar.gz kit
ls $ROOT/kit
```

Only `kit/` is extracted on GPFS: four files (`job.sh`, `drive.py`, `make_plans.py`, `summarize.py`). The source (`sources/d0fe9a7f5df2…`: the fourth issue's with one file changed, `src/bench_harness/hardware.rs`) and the vendored crates (`vendor/bfee5cfe2494…`, byte for byte the fourth issue's) stay inside `bundle.tar.gz`; the build job unpacks them onto its node's disk.

## 2. The build job and the array, submitted together

The jobs use the account, partition and QOS that the fourth issue's jobs used on the same cluster. This shows them:

```sh
sacct -X -u $USER -S 2026-12-01 -o jobid,jobname%16,account%14,partition%12,qos%14,elapsed,state -P | grep -E 'JobID|v11D-'
```

Set `ACCOUNT`, `P` (the partition) and `Q` (the QOS the measuring tasks ran in, or are waiting in) from it on each cluster, and `QA` to the QOS of the build job. Then, on the Grace login node, and on the MareNostrum 5 login node with the second line's values:

```sh
export ROOT=$PROJ/ubq-v11-arrayqueue
: ${ACCOUNT:?set ACCOUNT} ${P:?set P} ${Q:?set Q} ${QA:=$Q}
C=grace; N=144; M=--mem=0     # on MareNostrum 5: C=mn5; N=112; M=
mkdir -p $ROOT/logs/$C
S="--account=$ACCOUNT --partition=$P --nodes=1 --ntasks=1 --exclusive --cpus-per-task=$N --hint=nomultithread $M"
B=$(sbatch --parsable $S --qos=$QA --time=01:00:00 --job-name=v11A-build --output=$ROOT/logs/$C/build-%j.out $ROOT/kit/job.sh build $C $ROOT)
sbatch $S --qos=$Q --time=01:30:00 --array=1-10 --dependency=afterok:${B%%;*} --job-name=v11A-run --output=$ROOT/logs/$C/run-r%a-%A_%a.out $ROOT/kit/job.sh run $C $ROOT
squeue -u $USER -h -o '%i %j %T %M %r %N'
```

The ten tasks, `r1` to `r10`, are the same measurement in ten orders, on whatever nodes the scheduler gives them; they wait for the build job only, not for one another. If the build job fails, they never start (`squeue` shows them pending with `DependencyNeverSatisfied`): step 3 says what to do.

If the build job's QOS does not take a job of an hour with a node to itself, submit the build with `$Q`. If `$Q` takes fewer than ten jobs from one user (`maxsubmitpu`), submit the array in parts that it takes (`--array=1-5`, and later `--array=6-10` without `--dependency`). A limit on the jobs that run at once (`maxjobspu`) needs nothing: the scheduler holds the rest until there is room.

What the build job and each task do, on their node's disk:
1. **The runner.** The build job unpacks the bundle, builds the runner offline with the `gcc` and `rust` modules (`cargo build --offline --locked --release`, the flags of the fourth issue), runs v11's unit tests and ArrayQueue's, stores the runner under `$ROOT/builds/$C/` and runs the **smoke test**: one short trial of a few cells of each plan. It then times GPFS against the node's disk. Each task copies the runner that is there; a task that finds none (one submitted without the build) builds it itself, or waits for a build that is going on, thirty minutes at most. Every trial records the hash of the binary it ran.
2. **The plans, in order**, each to its own result file on the node, stored as `$ROOT/results/$C/<plan>-r<task>.jsonl` when the task ends:

| plan | the question | what it runs | trials per task |
|---|---|---|---|
| `correct` | does ArrayQueue deliver every element exactly once here? | ArrayQueue on single elements at the largest shape of each line on one socket and across both: with its buffer of 2^21 slots, and with a buffer of 8,192 slots, a sixteenth of a round, where its pushes must wait; a mutex over a deque as a control; and v11 and BQ in batches of 8,192 at the same shapes | 30 |
| `lines` | where does ArrayQueue stand along the three lines? | ArrayQueue on single elements at every shape of the fourth issue's `lines` (X producers and one consumer, X a side, one producer and X consumers, with X = 1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64 up to a socket and the socket's top, memory bound to the socket; and the largest of each line across both sockets, memory interleaved), with 0 and 50 ns a side, two trials of each; as a control, v11 and RBBQ with no delay at the shapes of the fourth issue's `sweep` (`1p1c`, X = 2, 4, 8, 16, 32, 64 and the tops), two trials of each | 248 on Grace, 224 on MareNostrum 5 |
| `memory` | what does each queue hold, built, full, drained, and filled and drained again? | the memory mode (fill with 2^20 elements, drain, wait a second, fill, drain; what the process and the queue hold is read at each point) at `16p16c` and at the socket's producers on one consumer (`71p1c`, `55p1c`): on single elements v11, ArrayQueue, RBBQ, SegQueue, LSCQ, BQ and the mutex over a deque, with v11 also flushed after each phase (keeping none of its free blocks, and keeping 8); in batches of 256, v11 in its three forms and the mutex; then at `16p16c`, single elements, the same with fills of 2^12, 2^14, 2^16 and 2^18 elements, for v11 (as it is, and flushed keeping none), ArrayQueue, RBBQ, SegQueue and the mutex | 50 |
| `batch8k` | how does throughput go on past batches of 4,096? | v11, BQ and the mutex over a deque in batches of 8,192 at the largest shape of each line on one socket (memory bound to the socket) and across both (memory interleaved), with 0, 2, 5, 10, 25 and 50 ns a side: the fourth issue's `batches` at one more size; as a control, the same queues in batches of 4,096 with no delay at the same shapes | 126 |

A shape such as `36p36c` is thirty-six producers and thirty-six consumers; the shapes are computed on the node from its cores. ArrayQueue's cells of `lines` are RBBQ's cells of the fourth issue with the queue's name changed: the same rounds (524,288 elements), the same capacity, the same warm-up of three rounds. A cell of `batch8k` has the round the fourth issue gives its batches of 1,024 and more, 64 batches for each producer: up to 75 million elements at `143p1c`. A trial may still be killed at 180 s, which is a result.

Over the ten tasks each cell of `lines` has twenty trials, as each cell of the fourth issue's `lines` has, and each cell of `correct`, of `memory` and of `batch8k` ten, as each cell of the fourth issue's `batches` has.

## 3. Wait, and read each job's last line

**Wait for them yourself.** Every ten minutes or so, run `squeue -u $USER -h -o '%i %j %T %M %r %N'` until none of the `v11A-` jobs is left on that cluster. Then:

```sh
export ROOT=$PROJ/ubq-v11-arrayqueue
C=grace   # on MareNostrum 5: C=mn5
tail -qn 1 $ROOT/logs/$C/build-*.out $ROOT/logs/$C/run-*.out
grep -h -E 'BUILD DONE|BUILD FAILED|SMOKE FAILED|smoke test:|unit tests ended' $ROOT/logs/$C/build-*.out
```

- `RUN DONE`: nothing more for that task.
- `RUN INCOMPLETE`: its time ended first, or Slurm ended it at its limit, or it was cancelled; it stored what it had measured before it ended. Submit that task again: the array's line of step 2 with `--array=<its number>` (the `r<number>` in its log's name; several as `--array=3,7`) and without `--dependency`. It copies the runner, starts from its result files and runs only what is missing. Up to three times per task.
- `BUILD FAILED`: the tasks never start; cancel them (`scancel <the array's job id>`). The last forty lines of the build are in the build job's log, the whole in `$ROOT/logs/$C/build-<job>/build.log`. Repair what belongs to the machinery (a module name, a directory) and submit step 2 again. If the source itself does not compile on this machine, stop for this cluster and say so in the reply, with the log.
- `SMOKE FAILED`: every cell of the smoke test failed, so the machinery is at fault, and the tasks never start; cancel them. `$ROOT/logs/$C/build-<job>/smoke.txt` says what each cell said. Repair and submit step 2 again.
- `BUILD DONE` with a unit-test status other than 0, or a smoke test with some failing cells: these are results. The tasks go on to the plans; report them.
- `RUN FAILED`, or a log that ends in anything else: the machinery. Read the log and the task's directory under `$ROOT/logs/$C/`, repair, and submit that task again.
- A task's log that stops in the middle, with no directory for it under `$ROOT/logs/$C/` and nothing new under `$ROOT/results/$C/`: the task died with no warning, and what it had measured was on the node. Submit that task again, and say so in the reply (`sacct -j <job> --format=jobid,state,exitcode,elapsed,nodelist` says how it ended).

## 4. Read the results

On each cluster's login node:

```sh
export ROOT=$PROJ/ubq-v11-arrayqueue
C=grace   # on MareNostrum 5: C=mn5
mkdir -p ~/v11-arrayqueue-2026-12-02-$C
python3 -I $ROOT/kit/summarize.py $ROOT/results/$C/*.jsonl > ~/v11-arrayqueue-2026-12-02-$C/summary-$C.txt
python3 -I $ROOT/kit/summarize.py --probes $ROOT/logs/$C/*/probe.tsv > ~/v11-arrayqueue-2026-12-02-$C/probes-$C.txt
python3 - $ROOT/results/$C/*.jsonl <<'PY'
import json, sys
for path in sys.argv[1:]:
    lines = [json.loads(l) for l in open(path) if l.strip()]
    bad = sum(1 for r in lines if r.get("error") or not r.get("result"))
    print(path.split("/")[-1], len(lines), "of", lines[0]["of"] if lines else "?", "trials,", bad, "failed")
PY
```

A cluster is complete when each of its forty result files (four plans, ten tasks) holds all of its trials. Trials that failed count as recorded: `summarize.py` lists them.

## 5. Pack and reply, for each cluster when it is complete

On that cluster's login node:

```sh
export ROOT=$PROJ/ubq-v11-arrayqueue
C=grace   # on MareNostrum 5: C=mn5
D=~/v11-arrayqueue-2026-12-02-$C
mkdir -p $D
cd $ROOT && tar czf $D/v11-arrayqueue-results-$C.tar.gz results/$C logs/$C builds/$C/build.json kit
cd $D && sha256sum v11-arrayqueue-results-$C.tar.gz > checksums.sha256
cd ~ && { zip -qr v11-arrayqueue-2026-12-02-$C.zip v11-arrayqueue-2026-12-02-$C || tar czf v11-arrayqueue-2026-12-02-$C.tar.gz v11-arrayqueue-2026-12-02-$C; }
ls -la ~/v11-arrayqueue-2026-12-02-$C.*
```

Then one reply for that cluster, through the person who gave you this request, with:
1. the last line of the build job's log and of each task's, and for each of the forty result files its count of trials and of failed trials;
2. **`summary-<cluster>.txt` and `probes-<cluster>.txt`** in full;
3. **every change you made** to the kit or to the `sbatch` options, as `diff -u` against `kit/orig/`, each with its reason; and which QOS each job ran in, with how long it waited, and how many tasks ran at once;
4. **the zip** (or the `.tar.gz`, where there is no `zip`) and `checksums.sha256`.
