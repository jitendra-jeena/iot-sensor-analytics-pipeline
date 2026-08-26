# Level 1 - Topic 1: What is Apache Spark and What Problem Does It Solve?

**Project:** iot-sensor-analytics-pipeline
**Dataset used for example:** IoT sensor readings — `device_id, timestamp, temperature, location, sensor_type`

---

## The Problem (Before Spark)

Say our IoT platform ingests sensor readings and one day's file grows to **300 GB** (millions of devices reporting every few seconds).

Trying to process it with plain Pandas:

```python
import pandas as pd
df = pd.read_csv("sensor_data_2026_08_26.csv")
```

This tries to load the **entire file into the RAM of a single machine**. A typical machine has 16-64 GB RAM. 300 GB doesn't fit → `MemoryError`, process crashes.

Even with a giant machine (say 500 GB RAM), one CPU/few cores processing 300 GB row-by-row is slow — no parallelism.

### Old fix: Hadoop MapReduce

Split the file across multiple machines, process pieces in parallel (**Map** phase), then combine results (**Reduce** phase).

Problem: MapReduce wrote intermediate results **to disk after every single step**. A 5-step pipeline = 5 rounds of disk write/read. Disk I/O is roughly 100x slower than RAM. Reliable, but slow for multi-step/iterative work.

---

## Spark's Solution

Spark keeps the "distribute across machines" idea from Hadoop, but:

1. Keeps intermediate data **in memory (RAM)** between operations instead of writing to disk every step.
2. Builds a **DAG (Directed Acyclic Graph)** of the entire computation first, optimizes it, *then* executes — instead of running step-by-step blindly.
3. Falls back to disk only when memory isn't enough (**spill**), rather than always hitting disk like MapReduce.

**Result:** Same distributed, fault-tolerant processing as Hadoop, but typically 10-100x faster, especially for multi-step pipelines (filter → join → aggregate → write).

---

## Analogy: Kafka

Kafka topic → partitions → multiple consumers process partitions in parallel.

Spark: input file (300 GB) → split into **partitions** (e.g., 300 x 1GB chunks) → many **executors** (like Kafka consumers, but compute workers) each grab a partition and process it in parallel, in memory.

**Key difference:** Kafka partitions move *messages*. Spark tries to move *computation to where the data already sits* (data locality) and keeps working data in memory across multiple transformation steps instead of persisting after each one.

---

## Concrete Example (Our Project)

Pipeline: raw sensor files land daily →
1. Filter out faulty readings (temperature outliers)
2. Join with a device metadata table
3. Aggregate average temperature per location per hour
4. Write result

- **Pandas:** breaks at scale, single-threaded, no fault tolerance (one crash = start over).
- **Spark:** file split into partitions across executors, all 4 steps planned as one DAG, data stays in memory between steps as much as possible. If a worker dies mid-job, Spark **recomputes only the lost partition** using **lineage** (it remembers how each partition was derived) — not the whole job. This is different from Cassandra's fault tolerance, which relies on data replication.

---

## Fallback When Memory Isn't Enough: Spill to Disk

- Spark tries to keep partition/shuffle/cached data in memory (fast).
- If it exceeds available memory, Spark's memory manager writes the excess to local disk temporarily.
- Slower than RAM, but prevents job crash (OOM) — trades speed for reliability.
- Analogy: a Kafka consumer buffering more messages than it can hold in memory, paging some to disk instead of dropping them.
- **Performance impact:** shows up in Spark UI as long task times or "Spill (Memory)" / "Spill (Disk)" metrics on a stage. Key debugging skill for production Spark jobs — covered in depth in Level 11 (Memory Management).

---

## Interview Angle

**Q: Why Spark over Pandas or plain MapReduce?**

Weak answer: "It's faster."

Strong 6+ YOE answer:
- Distributed processing solves the "data doesn't fit on one machine" problem.
- In-memory DAG execution solves MapReduce's disk I/O overhead between stages.
- Lineage-based fault tolerance (not data replication) is cheaper and lets Spark recover by recomputing only lost partitions, not restarting the entire job.

---

## Key Terms Introduced
- **Partition** — a chunk of the dataset that gets processed independently
- **Executor** — a worker process that processes partitions in parallel
- **DAG** — the full planned computation graph, built before execution
- **Spill (to disk)** — fallback when in-memory data exceeds available memory
- **Lineage** — Spark's record of how each partition was derived, used for fault-tolerant recomputation
