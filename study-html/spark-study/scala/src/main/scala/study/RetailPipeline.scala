// Retail analytics pipeline -- Scala edition.
//
// Same program as ../../../../python/retail_pipeline.py and ../../../../java/. Same step numbers, same RESULT lines.
// Scala is Spark's native language: DataFrame = Dataset[Row], $"col" syntax, closures are plain lambdas.
//
// Run:  sbt package
//       spark-submit --master "local[*]" --class study.RetailPipeline target/scala-2.13/retail-pipeline_2.13-1.0.jar [n_orders] [out_dir]
package study

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.{Column, DataFrame, SparkSession, functions => F}
import org.apache.spark.storage.StorageLevel

// Note: a plain `object` with main(), NOT `extends App` -- App's delayed initialisation breaks Spark closures.
object RetailPipeline {

  val NCustomers = 50000
  val NProducts = 200
  val BaseEpoch = 1704067200L           // 2024-01-01T00:00:00Z
  val SecondsInYear = 366 * 24 * 3600   // 2024 is a leap year
  val Salts = 8
  val Gold = 150000L
  val Silver = 80000L                   // lifetime spend thresholds, in cents

  val Countries = Seq("IN", "US", "DE", "GB", "BR", "JP")
  val Segments = Seq("consumer", "corporate", "home_office")
  val Categories = Seq("books", "electronics", "garden", "grocery", "home", "sports", "toys", "fashion")

  // ---------------------------------------------------------------- helpers

  /** Deterministic pseudo-random int in [0, mod). hash() is Spark's murmur3: the same in every language and
   *  for any partitioning (unlike rand(), which depends on how the data is split). */
  def rnd(id: Column, salt: Int, mod: Int): Column = F.pmod(F.hash(id, F.lit(salt)), F.lit(mod))

  /** Pick one of `options` per row: build a literal array column, then index it (element_at is 1-based). */
  def pick(options: Seq[String], id: Column, salt: Int): Column =
    F.element_at(F.array(options.map(F.lit): _*), rnd(id, salt, options.size) + 1)

  def banner(title: String): Unit = println(s"\n=== $title " + "=" * math.max(3, 70 - title.length))

  /** Print every row as `RESULT|tag|a|b|c`; formatting is done by Spark so all languages agree. */
  def emit(tag: String, df: DataFrame): Unit = {
    val cols = df.columns.toSeq.map(c => F.col(c).cast("string"))
    df.select(F.concat_ws("|", cols: _*)).collect().foreach(r => println(s"RESULT|$tag|${r.getString(0)}"))
  }

  def emitValue(tag: String, value: Any): Unit = println(s"RESULT|$tag|$value")

  def timed[T](label: String)(body: => T): T = {
    val t0 = System.nanoTime()
    val result = body
    println(f"TIME|$label|${(System.nanoTime() - t0) / 1e6}%.0f ms")
    result
  }

  // ---------------------------------------------------------------- main
  def main(args: Array[String]): Unit = {
    val nOrders = if (args.length > 0) args(0).toInt else 600000
    val outDir = if (args.length > 1) args(1) else "output/scala/enriched"

    val spark = SparkSession.builder().appName("RetailPipeline-scala")
      .config("spark.sql.shuffle.partitions", "8")      // default 200 is silly for a laptop
      .config("spark.sql.session.timeZone", "UTC")      // month/quarter must not depend on the machine's zone
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._                            // gives $"col" syntax and Encoders for tuples/case classes

    // ------------------------------------------------------------ 1. generate data
    banner("1. Generate synthetic data (spark.range + deterministic expressions)")
    val cid = F.col("id")
    val customers = spark.range(1, NCustomers + 1).select(
      cid.as("customer_id"),
      pick(Countries, cid, 1).as("country"),
      pick(Segments, cid, 2).as("segment"),
      F.date_add(F.lit("2022-01-01").cast("date"), rnd(cid, 3, 1000)).as("signup_date"))

    val products = spark.range(1, NProducts + 1).select(
      cid.as("product_id"),
      pick(Categories, cid, 11).as("category"),
      (F.lit(500) + rnd(cid, 12, 9500)).cast("long").as("price_cents"))   // money as integer cents: exact sums

    val i = F.col("id")
    val orders = spark.range(1, nOrders + 1).select(
      i.as("order_id"),
      // 30% of all orders belong to customer 1 -> deliberate DATA SKEW, used in step 6
      F.when(rnd(i, 21, 100) < 30, F.lit(1).cast("long"))
        .otherwise(rnd(i, 22, NCustomers).cast("long") + 1).as("customer_id"),
      (rnd(i, 23, NProducts).cast("long") + 1).as("product_id"),
      // dirty data: 1% negative quantity, 1% null quantity
      F.when(rnd(i, 25, 100) === 0, F.lit(-1))
        .when(rnd(i, 25, 100) === 1, F.lit(null).cast("int"))
        .otherwise(rnd(i, 24, 5) + 1).as("quantity"),
      (rnd(i, 26, 4) * 5).as("discount_pct"),
      F.timestamp_seconds(F.lit(BaseEpoch) + rnd(i, 27, SecondsInYear)).as("order_ts"),
      F.when(rnd(i, 28, 10) < 6, "PAID").when(rnd(i, 28, 10) < 8, "SHIPPED")
        .when(rnd(i, 28, 10) === 8, "RETURNED").otherwise("CANCELLED").as("status"))

    // dirty data again: every 50th order is delivered twice (union = append, no dedup)
    val raw = orders.union(orders.filter($"order_id" % 50 === 0))

    val dq = raw.agg(
      F.count(F.lit(1)).as("rows"),
      F.count_distinct($"order_id").as("distinct_orders"),
      F.sum(F.when($"quantity".isNull, 1).otherwise(0)).as("null_qty"),
      F.sum(F.when($"quantity" < 0, 1).otherwise(0)).as("negative_qty"),
      F.sum(F.when($"status" === "CANCELLED", 1).otherwise(0)).as("cancelled"))
    dq.show()
    emit("data_quality", dq)

    // ------------------------------------------------------------ 2. clean
    banner("2. Clean: dedup, drop bad quantities and cancelled orders")
    val clean = raw.dropDuplicates("order_id")                       // wide: shuffle on order_id
      .filter($"quantity".isNotNull && $"quantity" > 0)
      .filter($"status" =!= "CANCELLED")

    // ------------------------------------------------------------ 3. enrich + cache
    banner("3. Enrich with joins, look at the physical plan, cache")
    val enriched = clean
      .join(F.broadcast(products), "product_id")                     // hint: ship the 200-row table to every executor
      .join(customers, "customer_id")                                // no hint: Spark decides from size estimates
      .withColumn("net_cents", F.floor($"quantity" * $"price_cents" * (F.lit(100) - $"discount_pct") / 100))
      .withColumn("month", F.date_format($"order_ts", "yyyy-MM"))
      .withColumn("quarter", F.concat(F.lit("Q"), F.quarter($"order_ts")))
    enriched.explain()   // find: BroadcastHashJoin, Exchange (= shuffle), HashAggregate, AdaptiveSparkPlan

    enriched.persist(StorageLevel.MEMORY_AND_DISK)                   // lazy: nothing is cached until an action runs
    val nClean = timed("first count (computes + fills cache)")(enriched.count())
    timed("second count (served from cache)")(enriched.count())
    emitValue("raw_orders", raw.count())
    emitValue("clean_orders", nClean)
    emit("revenue_total", enriched.agg(F.sum("net_cents").as("revenue_cents")))

    // ------------------------------------------------------------ 4. aggregations
    banner("4. Aggregations: groupBy + agg, and pivot")
    val byCat = enriched.groupBy("category")
      .agg(F.sum("net_cents").as("revenue_cents"), F.count(F.lit(1)).as("orders"), F.sum("quantity").as("units"))
      .orderBy("category")
    byCat.show()
    emit("category", byCat)

    val pivot = enriched.groupBy("category").pivot("quarter", Seq("Q1", "Q2", "Q3", "Q4"))   // listing values avoids an extra job
      .agg(F.sum("net_cents")).orderBy("category")
    pivot.show()
    emit("pivot", pivot)

    // ------------------------------------------------------------ 5. window functions
    banner("5. Window functions: top-N per group, running total, lag")
    val prodRev = enriched.groupBy("category", "product_id").agg(F.sum("net_cents").as("revenue_cents"))
    val wTop = Window.partitionBy("category").orderBy(F.desc("revenue_cents"), F.asc("product_id"))   // product_id breaks ties
    val top3 = prodRev.withColumn("rank", F.row_number().over(wTop))
      .filter($"rank" <= 3).orderBy("category", "rank")
    top3.show(24)
    emit("top3_products", top3)

    // Window WITHOUT partitionBy pulls all rows into ONE partition (Spark warns). Fine here: only 12 rows.
    val wMonth = Window.orderBy("month")
    val monthly = enriched.groupBy("month").agg(F.sum("net_cents").as("revenue_cents"))
      .withColumn("prev", F.lag("revenue_cents", 1).over(wMonth))
      .withColumn("mom_pct", F.round(($"revenue_cents" - $"prev") * 100 / $"prev", 2))
      .withColumn("cumulative_cents",
        F.sum("revenue_cents").over(wMonth.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
      .select("month", "revenue_cents", "mom_pct", "cumulative_cents").orderBy("month")
    monthly.show()
    emit("monthly", monthly)

    // gap between consecutive orders of the same customer; customer 1 (30% of rows) lands in ONE task
    val wCust = Window.partitionBy("customer_id").orderBy("order_ts", "order_id")
    val ts = $"order_ts".cast("long")
    val gaps = enriched.select("customer_id", "country", "order_id", "order_ts")
      .withColumn("gap_s", ts - F.lag(ts, 1).over(wCust))
      .filter($"gap_s".isNotNull)
      .groupBy("country")
      .agg(F.round(F.avg("gap_s") / 3600, 2).as("avg_gap_hours"), F.count(F.lit(1)).as("gaps"))
      .orderBy("country")
    gaps.show()
    emit("order_gap", gaps)

    // ------------------------------------------------------------ 6. skew + salting
    banner("6. Data skew: see it, then fix it with a two-stage 'salted' aggregation")
    println("Rows per partition after repartition(8, customer_id) -- one partition holds customer 1:")
    enriched.repartition(8, $"customer_id")
      .groupBy(F.spark_partition_id().as("partition_id")).count().orderBy("partition_id").show()

    val plain = enriched.groupBy("customer_id")
      .agg(F.sum("net_cents").as("revenue_cents"), F.count(F.lit(1)).as("orders"))
    val salted = enriched.withColumn("salt", $"order_id" % Salts)     // spread one hot key over 8 sub-keys
      .groupBy("customer_id", "salt").agg(F.sum("net_cents").as("rev"), F.count(F.lit(1)).as("cnt"))
      .groupBy("customer_id")                                        // then merge the partial results
      .agg(F.sum("rev").as("revenue_cents"), F.sum("cnt").as("orders"))
    val same = plain.exceptAll(salted).count() == 0 && salted.exceptAll(plain).count() == 0
    emitValue("salted_equals_plain", same)
    emit("top_customers", plain.orderBy(F.desc("revenue_cents"), F.col("customer_id")).limit(3))

    // ------------------------------------------------------------ 7. UDF vs built-in
    banner("7. UDF vs built-in expression")
    // A Scala UDF runs inside the JVM (no Python hop) but is still a black box: Catalyst cannot optimise through it.
    val tierUdf = F.udf((cents: Long) => if (cents >= Gold) "gold" else if (cents >= Silver) "silver" else "bronze")
    val withUdf = plain.withColumn("tier", tierUdf($"revenue_cents"))
    val withBuiltin = plain.withColumn("tier",
      F.when($"revenue_cents" >= Gold, "gold").when($"revenue_cents" >= Silver, "silver").otherwise("bronze"))
    withUdf.explain()                      // look for UDF(...) in the Project: an opaque node for the optimiser
    timed("tiers via UDF")(withUdf.groupBy("tier").count().collect())
    timed("tiers via built-in when()")(withBuiltin.groupBy("tier").count().collect())
    emitValue("udf_equals_builtin", withUdf.exceptAll(withBuiltin).count() == 0 && withBuiltin.exceptAll(withUdf).count() == 0)
    emit("tiers", withBuiltin.groupBy("tier").count().orderBy("tier"))

    // ------------------------------------------------------------ 8. RDD API
    banner("8. Low-level RDD API: aggregateByKey (same numbers as the DataFrame groupBy)")
    // aggregateByKey(zero)(seqOp, combOp): seqOp folds a value into the per-partition accumulator,
    // combOp merges accumulators from different partitions after the shuffle. Accumulator = (n, revenue, units, max_order)
    val rddRows = enriched.select("category", "net_cents", "quantity").rdd
      .map(r => (r.getString(0), (r.getLong(1), r.getInt(2).toLong)))
      .aggregateByKey((0L, 0L, 0L, 0L))(
        (acc, v) => (acc._1 + 1, acc._2 + v._1, acc._3 + v._2, math.max(acc._4, v._1)),
        (a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3, math.max(a._4, b._4)))
      .collect()
      .map { case (cat, (n, rev, units, mx)) => (cat, n, rev, units, mx) }
      .sortBy(_._1)
    val dfRows = enriched.groupBy("category")
      .agg(F.count(F.lit(1)).as("n"), F.sum("net_cents").as("rev"), F.sum("quantity").as("units"), F.max("net_cents").as("mx"))
      .orderBy("category").collect()
      .map(r => (r.getString(0), r.getLong(1), r.getLong(2), r.getLong(3), r.getLong(4)))
    rddRows.foreach { case (cat, n, rev, units, mx) => println(s"RESULT|rdd_stats|$cat|$n|$rev|$units|$mx") }
    emitValue("rdd_equals_df", rddRows.toSeq == dfRows.toSeq)

    // ------------------------------------------------------------ 9. SQL
    banner("9. Spark SQL on a temp view (same engine, same optimizer)")
    enriched.createOrReplaceTempView("orders_enriched")
    val sqlDf = spark.sql(
      """
        WITH per_country AS (
            SELECT country,
                   COUNT(*)                                       AS orders,
                   SUM(CASE WHEN status = 'RETURNED' THEN 1 ELSE 0 END) AS returned,
                   SUM(net_cents)                                 AS revenue_cents
            FROM orders_enriched
            GROUP BY country)
        SELECT country, orders, returned,
               ROUND(returned * 100.0 / orders, 2) AS return_rate_pct,
               revenue_cents
        FROM per_country
        ORDER BY revenue_cents DESC, country""")
    sqlDf.show()
    emit("country_returns", sqlDf)

    // ------------------------------------------------------------ 10. parquet + partition pruning
    banner("10. Write partitioned Parquet, read back, partition pruning")
    enriched.repartition($"month")                       // one shuffle so each month is written by ~one task -> few files
      .write.mode("overwrite").partitionBy("month").parquet(outDir)
    val back = spark.read.parquet(outDir)
    val march = back.filter($"month" === "2024-03")
    march.explain()                                      // find: PartitionFilters: [... month = 2024-03]; only that folder is read
    emitValue("march_rows_from_parquet", march.count())
    emitValue("march_rows_from_memory", enriched.filter($"month" === "2024-03").count())

    banner("Done")
    enriched.unpersist()
    spark.stop()
  }
}
