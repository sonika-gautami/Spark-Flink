# Spark System Design Interview — Master Index

A source-grounded preparation pack. **Every quote, default, and recommendation in this pack comes from Apache Spark 4.1.1 official documentation** at `https://spark.apache.org/docs/latest/` — no third-party blogs, vendors, or articles.

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE — single-source policy</strong><br>
  Source URL for every claim: <a href="https://spark.apache.org/docs/latest/">https://spark.apache.org/docs/latest/</a> (Spark 4.1.1, latest at time of writing, May 2026). The seven pages relied on are: <code>cluster-overview.html</code>, <code>tuning.html</code>, <code>sql-performance-tuning.html</code>, <code>configuration.html</code>, <code>web-ui.html</code>, <code>rdd-programming-guide.html</code>, <code>hardware-provisioning.html</code>. Where the official docs do not say something (e.g. "salting", "Cosco", "RSS savings"), it is <b>not</b> in this pack. Topics not covered by Spark's own docs are explicitly flagged in blue NOTE callouts.
</div>

## Topic files

| File | Scope |
| --- | --- |
| [01-architecture.md](./01-architecture.md) | Driver / executor / cluster manager / task model |
| [02-memory-and-resources.md](./02-memory-and-resources.md) | Unified memory model + Spark's own hardware-provisioning advice |
| [03-shuffle-and-joins.md](./03-shuffle-and-joins.md) | Shuffle mechanics, broadcast/SMJ, AQE, Storage Partition Join |
| [04-debug-playbook.md](./04-debug-playbook.md) | Spark UI walkthrough, what each metric means, symptom → remedy |
| [05-skew-and-spill.md](./05-skew-and-spill.md) | AQE skew join, spill metrics, reduce-task OOM |
| [06-performance-tips.md](./06-performance-tips.md) | Kryo, caching, GC, broadcast, parallelism |
| [07-case-studies.md](./07-case-studies.md) | What Spark's own docs say about scale + uncovered topics |
| [08-interview-cheatsheet.md](./08-interview-cheatsheet.md) | Verified one-liners and defaults table |

## Convention

Every quote is inline like this:

> "spark.memory.fraction expresses the size of M as a fraction of the (JVM heap space - 300MiB) (default 0.6)." — Spark 4.1.1 tuning.html

If a claim doesn't have a quote next to it, it isn't in this pack.

## Source URLs

- https://spark.apache.org/docs/latest/cluster-overview.html
- https://spark.apache.org/docs/latest/tuning.html
- https://spark.apache.org/docs/latest/sql-performance-tuning.html
- https://spark.apache.org/docs/latest/configuration.html
- https://spark.apache.org/docs/latest/web-ui.html
- https://spark.apache.org/docs/latest/rdd-programming-guide.html
- https://spark.apache.org/docs/latest/hardware-provisioning.html
