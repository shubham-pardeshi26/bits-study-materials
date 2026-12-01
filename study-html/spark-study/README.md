# spark-study: one Spark program, three languages

The **same retail-analytics pipeline** written in **PySpark**, **Scala** and **Java** (Spark 4.0, Java 17, Scala 2.13).
Read the Python version first (shortest), then the Scala one, then the Java one and notice what changes.
Only the syntax changes; the Spark concepts and the output do not.

```
spark-study/
  python/retail_pipeline.py                         PySpark edition
  scala/build.sbt  scala/src/main/scala/study/RetailPipeline.scala
  java/pom.xml     java/src/main/java/study/RetailPipeline.java
  run.sh        build + run one or all editions locally, logs to output/logs/
  compare.sh    proves the three editions printed identical results
  visualize.py  turns a run log into output/report.html (charts, plan tree, skew view)
```

The companion theory page is `../spark.html` (architecture, configs, YARN vs EKS).

## Run it

```bash
pip install pyspark            # Spark 4.0.x (needs Java 17+ and Python 3.9+); or brew install apache-spark
./run.sh python                # ~1-2 min on a laptop; also: ./run.sh java | scala | all
./compare.sh                   # python == java, python == scala  -> OK
```

`run.sh` uses Maven / sbt if installed, otherwise compiles with `javac` and Spark's own bundled Scala compiler,
so `pip install pyspark` and a JDK 17 are enough. Manual commands:

```bash
spark-submit --master "local[*]" python/retail_pipeline.py [n_orders] [out_dir]
(cd java  && mvn -q package) && spark-submit --master "local[*]" --class study.RetailPipeline java/target/retail-pipeline-1.0.jar
(cd scala && sbt package)    && spark-submit --master "local[*]" --class study.RetailPipeline scala/target/scala-2.13/retail-pipeline_2.13-1.0.jar
```

Optional arguments: `n_orders` (default 600000; try 100000 for a fast run) and the Parquet output directory.
Nothing in the code hard-codes the master: `spark-submit --master` decides where it runs (see "Concepts" below).

> **Status note.** The Java and Scala sources were compiled against the real Spark 4.0.2 jars and the Python file was
> syntax-checked, but the author's environment blocks local sockets, so the programs were **not executed** there.
> If `./compare.sh` reports a difference or a step fails on your machine, that is a bug in this folder, not in you.

## See it visually

```bash
./run.sh python            # produces output/logs/python.log
python3 visualize.py       # -> output/report.html  (open it in a browser; no extra packages needed)
```

`visualize.py` reads the log of any edition (`python3 visualize.py output/logs/scala.log`) and draws: the data-cleaning funnel,
the **physical plan as a foldable tree** (shuffles and broadcasts highlighted), revenue charts, window-function results,
the **skew** (rows per partition, hot customer), UDF-vs-built-in timing, a real listing of the Parquet partition folders, and the self-checks.
All numbers come from your run.

## The story

An online shop has **customers**, a **product catalogue** and a stream of **orders**. All data is generated in memory
with deterministic expressions (`hash()` rather than `rand()`), so there are no input files and all three languages
must produce byte-identical numbers. The data is deliberately dirty and skewed:

* 1% of orders have a negative quantity, 1% a null quantity, every 50th order is delivered twice, ~10% are cancelled;
* **30% of all orders belong to customer 1** (data skew);
* money is stored as integer **cents**, so sums are exact and comparable across languages.

## What each step teaches

| # | Step | Spark idea | Where to look |
|---|------|-----------|---------------|
| 1 | Generate with `spark.range`, `when`, `hash`, `pmod`, `element_at`, `union` | Columns are *expressions*, not values; nothing runs yet (lazy) | `show()` of the data-quality table is the first action |
| 2 | `dropDuplicates`, `filter` | Narrow vs wide: `dropDuplicates` shuffles, `filter` does not | Spark UI: stage boundaries |
| 3 | Joins (one **broadcast** hint, one automatic), `withColumn`, `explain()`, `persist` | Physical plan, **Exchange = shuffle**, `BroadcastHashJoin`, caching | `explain()` output; UI Storage tab; the two `TIME\|` lines (compute vs cached) |
| 4 | `groupBy().agg()`, `pivot` | Aggregation = partial aggregate, shuffle, final aggregate | `HashAggregate` / `Exchange` pairs in the plan |
| 5 | **Window functions**: `row_number` (top-3 per category), `lag` + running `sum` (month-over-month, cumulative), `lag` per customer | Window = shuffle by `partitionBy` then per-group sort; no `partitionBy` = ONE partition | UI: the stage for customer gaps has one very long task (customer 1) |
| 6 | **Skew**: `spark_partition_id()` counts, then **salting** (two-stage aggregation) | One hot key makes one task do 30% of the work; salting spreads it, results must be identical | the partition-size table; `salted_equals_plain` |
| 7 | **UDF vs built-in** `when()` | UDFs are opaque to the optimiser; Python UDFs also cross a process boundary | `explain()`: `BatchEvalPython` (Python) / `UDF(...)` (JVM); the two `TIME\|` lines |
| 8 | **RDD** `aggregateByKey` | The low-level API under DataFrames; `seqOp` (within a partition) vs `combOp` (across partitions) | `rdd_equals_df` must be `true` |
| 9 | **Spark SQL** with a CTE over a temp view | SQL and DataFrame API compile to the same plan | compare its `explain()` to a DataFrame version |
| 10 | **Partitioned Parquet** write/read, filter on `month` | Partition pruning, small-files control with `repartition` before write | `explain()`: `PartitionFilters: [... month = 2024-03]`; look at `output/<lang>/enriched/` |

Lines starting with `RESULT|` are the machine-checkable facts (`compare.sh` diffs them); `TIME|` lines are timings; everything
else is for humans.

## Concepts you will meet (and where)

* **Driver / executors / cluster manager**: with `--master "local[*]"` all three live in one JVM (one executor thread per core).
  The same jar on YARN or EKS needs *no code change*, only `--master yarn` or `--master k8s://...` (section 12-13 of `spark.html`).
  That is why the code never calls `.master(...)`.
* **Lazy evaluation**: transformations (`select`, `filter`, `join`, `groupBy`, `withColumn`) build a plan; actions (`show`, `count`, `collect`, `write`) run it.
* **Job → stage → task**: each action is a job; every `Exchange` in the plan splits a stage; one task per partition.
  `spark.sql.shuffle.partitions=8` is set so you get 8 reduce tasks instead of the default 200.
* **Catalyst + AQE**: the plan you wrote is rewritten (filter pushdown, join choice, shuffle-partition coalescing).
  Run with `--conf spark.sql.adaptive.enabled=false` and compare plans and timings.
* **Time zone**: `spark.sql.session.timeZone=UTC` so `month` and `quarter` do not depend on your laptop.

## Syntax side by side

| Task | PySpark | Scala | Java |
|---|---|---|---|
| Types | `DataFrame` | `DataFrame` (= `Dataset[Row]`) | `Dataset<Row>` |
| Session | `SparkSession.builder.config(..).getOrCreate()` | `SparkSession.builder().config(..).getOrCreate()` | same as Scala, `.read()`, `.write()`, `.udf()` need `()` |
| Column | `F.col("a")` | `$"a"` or `F.col("a")` | `col("a")` |
| Compare / logic | `c > 0`, `c == 1`, `a & b` | `c > 0`, `c === 1`, `a && b` | `c.gt(0)`, `c.equalTo(1)`, `a.and(b)` |
| Arithmetic | `a * b + 1` | `a * b + 1` | `a.multiply(b).plus(1)` |
| Not equal | `c != "x"` | `c =!= "x"` | `c.notEqual("x")` |
| Conditional | `F.when(c, v).otherwise(w)` | `F.when(c, v).otherwise(w)` | `when(c, v).otherwise(w)` |
| Alias | `c.alias("x")` | `c.as("x")` | `c.as("x")` |
| Window | `Window.partitionBy("a").orderBy(F.desc("b"))` | same | same; `Window.unboundedPreceding()` has parentheses |
| UDF | `F.udf(fn, StringType())` | `F.udf((c: Long) => ...)` | `udf((UDF1<Long,String>) c -> ..., DataTypes.StringType)` |
| RDD pairs | tuples `(k, v)` | tuples `(k, v)` | `Tuple2`, `mapToPair`, `JavaPairRDD` |
| Multi-line SQL | `"""..."""` | `"""..."""` | `"""..."""` text block (Java 15+) |
| Entry point | `if __name__ == "__main__"` | `object X { def main(...) }` (not `extends App`) | `public static void main` |

## Things to try (this is where learning happens)

1. **Read the plans.** Find `BroadcastHashJoin`, `SortMergeJoin`, `Exchange hashpartitioning`, `AdaptiveSparkPlan`. Remove `F.broadcast(...)`/`broadcast(...)` from the products join and compare.
2. **Watch the UI.** Run with the event log, then start the History Server and open `http://localhost:18080`:
   ```bash
   mkdir -p /tmp/spark-events
   spark-submit --master "local[*]" --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=/tmp/spark-events python/retail_pipeline.py
   SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=/tmp/spark-events" $SPARK_HOME/sbin/start-history-server.sh
   ```
   In the Stages tab, find the window stage with one task far longer than the rest: that is customer 1.
3. **Shuffle partitions.** Change `spark.sql.shuffle.partitions` to 200 and then to 1; watch task counts and time.
4. **Turn AQE off** (`--conf spark.sql.adaptive.enabled=false`) and see how many tasks the aggregations now use.
5. **Scale up**: `./run.sh python 5000000`. Which steps grow the most? (Hint: the skewed window, and the Python UDF.)
6. **Break the cache**: delete the `persist` line and compare the `TIME|` lines and the number of jobs reading the source.
7. **Kryo**: run with `--conf spark.serializer=org.apache.spark.serializer.KryoSerializer`; step 8 (RDD) is the only place it matters. Why?
8. **Typed Datasets** (Scala/Java only): add `case class Order(...)` / a JavaBean and use `df.as[Order]` with `.filter(_.quantity > 3)`. Compare the plan with the `Column` version.
9. **Port it to a cluster**: build the jar and submit with `--master yarn --deploy-mode cluster` or the EKS command from `spark.html` section 13; only `--master`, the output path (`s3a://...`) and resource flags change.

## Version notes

* Built for **Spark 4.0.2 / Scala 2.13 / Java 17**. For Spark 3.5: use `spark-sql` 3.5.x, Scala 2.12.18 (or 2.13) and `_2.12` artifacts; the code uses only APIs available in 3.5 (`count_distinct` 3.2+, `timestamp_seconds` 3.1+, `pmod` in PySpark 3.4+).
* Spark 4.0 enables **ANSI mode** by default (overflow and bad casts raise errors instead of returning null). The code avoids relying on either behaviour.
* Running `main()` from an IDE: add the VM options `-Dspark.master=local[*]` plus Java 17's `--add-opens` flags that `spark-submit` normally adds (see `$SPARK_HOME/conf` / the `JavaModuleOptions` list in the Spark docs), and include `provided` dependencies in the run classpath.
