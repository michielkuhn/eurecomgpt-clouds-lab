# Phase 3 — Comparison Writeup

Copy this file to `submission/phase3_comparison.md`, fill in every answer slot, and commit it:

```bash
cp phase-3-mapreduce-spark/comparison_template.md submission/phase3_comparison.md
```

**How to fill it in.** Each answer sits between a pair of `<!--answer:...-->` markers. Replace
the `TODO` line with your answer — **leave the markers themselves untouched**, they are how the
grader finds your answers. Anything you write outside the markers is ignored, so add extra
prose, tables or images freely.

Numbers in section 1 must **match `submission/phase3_report.json`** — copy them across, do not
retype from memory; they are checked against it.

---

## 1. Facts from your runs

Numbers only (e.g. `12`, `20.3`, `0.041`).

| | Value |
|---|---|
| Map tasks in the cloud job (`mapreduce.num_splits`) | <!--answer:num_map_tasks-->12<!--/answer--> |
| Reduce tasks in the cloud job (`mapreduce.num_reducers`) | <!--answer:num_reduce_tasks-->4<!--/answer--> |
| Cloud MapReduce wall time, seconds (`mapreduce.cloud_elapsed_s`) | <!--answer:cloud_elapsed_s-->48.3<!--/answer--> |
| Local single-process wall time, seconds (`mapreduce.local_elapsed_s`) | <!--answer:local_elapsed_s-->0.02<!--/answer--> |
| Spark wall time for the `collect`, seconds (`tfidf.spark_elapsed_s`) | <!--answer:spark_elapsed_s-->8.5<!--/answer--> |
| Number of **stages** in the Spark job (read off notebook 2b / 3a) | <!--answer:num_stages-->4<!--/answer--> |
| Task **retries** you counted in your `--chaos` run (0 if none happened) | <!--answer:chaos_retries-->13<!--/answer--> |

**Explain the timings.** The three wall times above cover the same 60 documents, but not the
same job: the single-process run and the cloud MapReduce are *the same word count*; Spark's
time is for *TF-IDF*, which is more work (two `reduceByKey`s and a `join`). Rank the three and
explain what each is spending its time on. Say which comparison is like-for-like, and what the
Spark number — a heavier job, on one machine — tells you about where the cloud job's time goes.
(~80 words)

<!--answer:timing_explanation-->
The single-process word count is fastest at 0.02 s, Spark's TF-IDF comes second at 8.5 s and the cloud MapReduce is slowest at 48.3 s. Only the local run and the cloud run are like-for-like, since both compute the same word count with the same three primitives, so the 2,400-fold gap is pure distribution overhead. The local run only tokenizes and counts in memory. Spark spends its time on JVM task scheduling, Python worker start-up and serializing data across three shuffles, yet it still finishes a heavier job on one machine in a fraction of the cloud time. That shows the cloud job is not spending its time on computation at all. It goes on 16 HTTP function invocations with cold starts, about 65 Cloud Storage writes plus the matching reads for the shuffle, Workflows scheduling of the parallel branches, and in this chaos run the exponential backoff before each retry, which is why it took 48.3 s against 36.0 s for my clean run.
<!--/answer-->

**What the counts tell you.** From your stage count: how many shuffles did the Spark job have,
and which operations in `spark_tfidf.py` caused them? From your retry count: roughly what
fraction of the 16 task attempts was retried, and is that what `--chaos 0.3` should produce?
(~50 words)

<!--answer:counts_interpretation-->
Four stages means three shuffles. They come from the reduceByKey in term_freq, the reduceByKey in doc_freq and the join in build_tfidf_rdd, which shuffles both of its inputs across one boundary. The chaos run logged 13 crashes with HTTP 503, so the 16 tasks needed 29 attempts and about 45% of attempts failed, or 0.8 retries per task. With a 0.3 failure probability per attempt the expected number of retries is 16 × 0.3/0.7, about 7, so 13 is high. Part of that is chance on a small sample, and some 503s may also come from Cloud Run itself while it scales out instances that only accept one request at a time.
<!--/answer-->

---

## 2. Spark: transformations, actions, lineage

**Transformations vs actions.** Go through `spark_tfidf.py` and the notebook's Spark cells.
Name each RDD operation and say whether it is a transformation or an action. What happened
when you ran `build_tfidf_rdd` — and what happened when you ran `collect`? (~60 words)

<!--answer:transformations_vs_actions-->
In spark_tfidf.py, parallelize, flatMap, reduceByKey (twice), map (in doc_freq, in tf_by_term and to_row) and join are all transformations, which only describe a new RDD. The one action is collect in notebook cell 2c. Running build_tfidf_rdd returned instantly and nothing was computed, Spark only recorded the lineage that toDebugString printed. Running collect made Spark cut that lineage into stages at the shuffle boundaries, run 12 tasks over 4 stages and send the 5,975 rows back to the driver in 8.5 s.
<!--/answer-->

**Lineage and recovery.** Using the lineage you printed in 2b and the timeline in 3a: if the
worker holding one output partition of the *first* `reduceByKey` died, what would Spark have
to recompute, and what could it reuse? Name the stage or shuffle boundary where the recovery
starts. (~50 words)

<!--answer:lineage_recovery-->
The first reduceByKey is the shuffle boundary between stage 0 and stage 1 (ShuffledRDD[3] in the lineage). If the worker holding one of its output partitions died, Spark would use the lineage to rebuild only that partition. It re-reads the shuffle files that stage 0 wrote and re-runs the matching stage 1 task, then any later tasks that consumed it. Only if stage 0's map output was lost with the same worker would it re-run those stage 0 tasks from the ParallelCollectionRDD. The other partitions and the surviving shuffle files are reused, so nothing restarts from scratch.
<!--/answer-->

---

## 3. Your cloud MapReduce, mapped onto Hadoop

Name the GCP service or file that played each role (one line each):

- **JobTracker** (schedules tasks, waits for the map phase, retries failures):
  <!--answer:role_jobtracker-->Cloud Workflows, the mr-wordcount workflow defined in workflow.yaml<!--/answer-->
- **Workers** (run your map and reduce code):
  <!--answer:role_workers-->The mr-worker Cloud Run function (main.py), invoked once per map or reduce task<!--/answer-->
- **HDFS** (holds inputs, shuffle files, outputs):
  <!--answer:role_hdfs-->Cloud Storage, the eurecomgpt-clouds-2026-eurecomgpt bucket with the input, shuffle and output folders per job<!--/answer-->
- **Partitioner** (decides which reducer owns a key):
  <!--answer:role_partitioner-->partition() in mapreduce.py, a stable crc32 hash of the word modulo the 4 reducers<!--/answer-->

**The barrier.** There is no explicit "wait for all mappers" step in `workflow.yaml`. Where,
exactly, is the barrier between the map and reduce phases — which construct provides it?
(~30 words)

<!--answer:barrier_location-->
The barrier is the end of the map_phase step itself. A parallel step only completes when every branch in its for loop has finished, so the reduce_phase step cannot start until the last of the 12 map tasks has returned.
<!--/answer-->

**Idempotence.** The workflow retries a task that failed. Why is that safe with the worker as
written, and what would go wrong if `run_map` *appended* its pairs to the shuffle file instead
of overwriting it? (~60 words)

<!--answer:idempotence-->
Retrying is safe because every task is a pure function of its inputs. run_map reads a fixed input split and overwrites the same shuffle files every time, and run_reduce overwrites its single output file, so a second attempt produces exactly the same objects as the first. The simulated crash also happens before any work is done. If run_map appended its pairs instead, a map task that wrote its files and then failed would add its pairs again on retry, so those words would be double counted and the result would no longer match the local reference.
<!--/answer-->

**The chaos run.** What did you see in the execution log and in Logs Explorer when you ran
with `--chaos 0.3`? Did the job still succeed, and was the final answer still identical to the
local reference? (~50 words)

<!--answer:chaos_observations-->
In the execution log several map and reduce branches showed failed HTTP calls that Workflows retried after a backoff delay, and in Logs Explorer the mr-worker function had 13 requests that returned 503 with the simulated worker crash, 8 during the map phase and 5 during the reduce phase. The request log also shows the barrier, since the last of the 12 map tasks succeeded at 15:41:08 and the first reduce request only arrived at 15:41:16. The job still succeeded in 48.3 s against 36.0 s without chaos, and the result was identical to the local reference with 2,221 distinct words and matches_local true.
<!--/answer-->
