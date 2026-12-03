# Benchmark requests for BSC

These files ask an agent with a shell on BSC's login nodes to run benchmarks on Grace and MareNostrum 5, and to send the results back through the person who gave it the request. The agent that runs them is a Claude Code session, so each request is written for it.

**This directory holds three requests.** `2026-12-01-v11-delays.md` is the fourth in the series that began on 2026-11-20: it is complete on Grace and still to be completed, and replied to, on MareNostrum 5, exactly as it says. `2026-12-02-v11-between.md` is the fifth, for both clusters. `2026-12-02-v11-arrayqueue.md` is the sixth, new, and for both clusters. None changes another: each has its own bundle and its own directory, and no request's jobs wait for another's. The earlier requests' files have been removed from this directory (they are in this branch's history), and nothing of them is to be run again.

## What is being measured

UBQ is a family of multi-producer, multi-consumer FIFO queues (this repository). v11 is version 11 of UBQ, the newest: producers reserve with one fetch-and-add, a queue is built for a capacity but holds memory only for what is in it, and blocks it is done with can be given back to the system. The fourth request uses the third one's frozen source with one change to v11 (the nonce of its consumers' head counts the blocks the queue has had, so that a flush is safe while consumers run) and asks four questions, one plan each: whether v11 and BQ deliver every element exactly once on these machines; how each queue's throughput goes along three lines of shapes (X producers and one consumer, X a side, one producer and X consumers), measured more densely than before, with no delay and with 50 ns of work on each side of every element; how it changes with the work an element carries, from 10 ns to 1 µs a side, at every shape the previous request measured; and how that work changes what batches buy, for the queues that take batches. The fifth request uses the fourth one's source unchanged and measures the batch sizes between the fourth's: where the fourth has batches of 4, 16, 64, 256, 1,024 and 4,096, the fifth has 2, 8, 32, 128, 512 and 2,048, for the same three queues at the same shapes and delays, so that the two together give every power of two from 2 to 4,096 (it also checks exactly-once delivery at the new sizes). The sixth request adds a queue to the comparison, crossbeam's `ArrayQueue`, a bounded queue whose buffer is allocated when it is built, and one batch size, 8,192. Its source is the fourth one's with one arm added to the runner, and it has four plans: whether ArrayQueue delivers every element exactly once; where it stands along the three lines, at every cell of the fourth request's plan `lines`, with v11 and RBBQ beside it at fewer shapes as a control of the build; and what each queue of the comparison holds in memory when it is built, full, drained, and filled and drained again; and how throughput goes on past batches of 4,096, with the fourth request's plan `batches` at 8,192 (it also checks exactly-once delivery at that size).

## How a request runs

Each has a kit of four files, as the earlier issues had:

```text
$ROOT/
  bundle.tar.gz         the frozen source of the crate, its vendored dependencies, and the kit
  kit/job.sh            the one job script: `build <cluster> <root>` builds and tests the binaries; `run <cluster> <root> [<rep>]` runs one replicate of every plan (in a task of a Slurm array the replicate is the task's number; a fifth word names the plans to run, if not all)
  kit/make_plans.py     writes the plans on the node, from the node's own cores
  kit/drive.py          runs one plan, a trial at a time, on the node's own disk
  kit/summarize.py      tables from the result files
  builds/<cluster>/     the runner (and, in the fourth request, the line benchmark), each stored under its hash, and build.json, which names them
  results/<cluster>/    one result file per plan and task, stored when the task ends: a JSON line per trial
  logs/<cluster>/       each job's log, and a directory per job, stored when the job ends (node.txt, probe.tsv, the plans as run)
```

A cluster has one build job and an array of ten tasks for a request, each with a node to itself. The build job builds the binaries on its node, tests the runner, runs a smoke test and times the shared filesystem. The tasks start when it has succeeded, copy the binaries, and each run the plans in order, every cell in an order of their own. Each keeps everything it writes on its node's own disk (`$TMPDIR`), its results and its logs alike, and stores them on GPFS once, when it ends; a job that Slurm ends at its limit stores what it has first. A job cut short by its time limit is submitted again and continues from its result files. A trial that has not ended after 180 s is killed and recorded; a cell two of whose trials were killed is not run again in that task, and its other trials are recorded as `not run`.

A **plan** is a list of cells (a queue, a shape such as `16p16c` for sixteen producers and sixteen consumers, a batch size, a delay) and a number of trials. Every (cell, trial) pair is one run of a binary, of about a second, in a shuffled order. The shapes are computed on the node: `S` is the cores of one socket and `N` those of both.

The jobs are submitted with the account, partitions and QOS that the issue before used; each request's step 2 shows how to read them from `sacct`.

## What comes back

For each request, one zip: the result files, the logs, the kit as it was run, and the summaries. Megabytes, not gigabytes.

## Rules for the agent

- **Reply when a request says to**: to the fourth as it asks, and to the fifth and to the sixth once for each cluster, as soon as that cluster is complete, without holding one cluster's results for the other's or one request's for another's. Send no progress messages. Message earlier only if something stops a request and you cannot repair it.
- **Repair the machinery, not the measurement.** The request says what you may change (the kit's handling of files, directories, modules and the scheduler) and what you may not (the source, the binaries, and what is measured). Record every change.
- **Get the jobs started by whatever QOS starts them soonest** among those your account may use for a one-node job of two hours or less.
- A queue that crashes, hangs or miscounts inside a trial is a result, not a failure of the request.
- Do not delete, move or change anything in the earlier requests' directories.
- Builds happen inside a Slurm job; nothing is compiled on a login node.
- Copy the final zip to `$HOME` before you send it; scratch may be purged.
