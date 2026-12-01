#!/usr/bin/env python3
"""
Retail analytics pipeline -- PySpark edition.

The SAME program exists in java/ and scala/. Read this one first (shortest), then compare.
Everything is generated in-memory with deterministic expressions, so no input files are needed
and all three languages must print identical `RESULT|...` lines (see ../compare.sh).

Run:   spark-submit --master "local[*]" retail_pipeline.py [n_orders] [out_dir]
   or: python retail_pipeline.py            (PySpark defaults to local[*])
"""
import sys
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StringType

N_CUSTOMERS = 50_000
N_PRODUCTS = 200
BASE_EPOCH = 1_704_067_200            # 2024-01-01T00:00:00Z
SECONDS_IN_YEAR = 366 * 24 * 3600     # 2024 is a leap year
SALTS = 8
GOLD, SILVER = 150_000, 80_000        # lifetime spend thresholds, in cents

COUNTRIES = ["IN", "US", "DE", "GB", "BR", "JP"]
SEGMENTS = ["consumer", "corporate", "home_office"]
CATEGORIES = ["books", "electronics", "garden", "grocery", "home", "sports", "toys", "fashion"]


# ---------------------------------------------------------------- helpers
def rnd(id_col, salt, mod):
    """Deterministic pseudo-random int in [0, mod). hash() is Spark's murmur3, so every language
    and every partitioning gives the same value for the same id (unlike rand(), which depends on partitions)."""
    # explicit int: murmur3 hashes an int and a long differently, so the type must match Scala/Java
    return F.pmod(F.hash(id_col, F.lit(salt).cast("int")), F.lit(mod))


def pick(options, id_col, salt):
    """Pick one of `options` per row: build a literal array column, then index it (element_at is 1-based)."""
    arr = F.array(*[F.lit(o) for o in options])
    return F.element_at(arr, rnd(id_col, salt, len(options)) + 1)


def banner(title):
    print(f"\n=== {title} " + "=" * max(3, 70 - len(title)))


def emit(tag, df):
    """Print every row as `RESULT|tag|a|b|c`. Formatting is done by Spark (cast to string + concat_ws)
    so Python, Scala and Java cannot disagree about how a double or date is rendered."""
    cols = [F.col(c).cast("string") for c in df.columns]
    for (line,) in df.select(F.concat_ws("|", *cols)).collect():
        print(f"RESULT|{tag}|{line}")


def emit_value(tag, value):
    print(f"RESULT|{tag}|{str(value).lower() if isinstance(value, bool) else value}")


def timed(label, fn):
    t0 = time.perf_counter()
    result = fn()
    print(f"TIME|{label}|{(time.perf_counter() - t0) * 1000:.0f} ms")
    return result


# ---------------------------------------------------------------- main
def main():
    n_orders = int(sys.argv[1]) if len(sys.argv) > 1 else 600_000
    out_dir = sys.argv[2] if len(sys.argv) > 2 else "output/python/enriched"

    spark = (SparkSession.builder.appName("RetailPipeline-python")
             .config("spark.sql.shuffle.partitions", "8")      # default 200 is silly for a laptop
             .config("spark.sql.session.timeZone", "UTC")      # month/quarter must not depend on the machine's zone
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------------------ 1. generate data
    banner("1. Generate synthetic data (spark.range + deterministic expressions)")
    cid = F.col("id")
    customers = spark.range(1, N_CUSTOMERS + 1).select(
        cid.alias("customer_id"),
        pick(COUNTRIES, cid, 1).alias("country"),
        pick(SEGMENTS, cid, 2).alias("segment"),
        F.date_add(F.lit("2022-01-01").cast("date"), rnd(cid, 3, 1000)).alias("signup_date"))

    products = spark.range(1, N_PRODUCTS + 1).select(
        cid.alias("product_id"),
        pick(CATEGORIES, cid, 11).alias("category"),
        (F.lit(500) + rnd(cid, 12, 9500)).cast("long").alias("price_cents"))   # money as integer cents: exact sums

    i = F.col("id")
    orders = spark.range(1, n_orders + 1).select(
        i.alias("order_id"),
        # 30% of all orders belong to customer 1 -> deliberate DATA SKEW, used in step 6
        F.when(rnd(i, 21, 100) < 30, F.lit(1).cast("long"))
         .otherwise(rnd(i, 22, N_CUSTOMERS).cast("long") + 1).alias("customer_id"),
        (rnd(i, 23, N_PRODUCTS).cast("long") + 1).alias("product_id"),
        # dirty data: 1% negative quantity, 1% null quantity
        F.when(rnd(i, 25, 100) == 0, F.lit(-1))
         .when(rnd(i, 25, 100) == 1, F.lit(None).cast("int"))
         .otherwise(rnd(i, 24, 5) + 1).alias("quantity"),
        (rnd(i, 26, 4) * 5).alias("discount_pct"),
        F.timestamp_seconds(F.lit(BASE_EPOCH).cast("long") + rnd(i, 27, SECONDS_IN_YEAR)).alias("order_ts"),
        F.when(rnd(i, 28, 10) < 6, "PAID").when(rnd(i, 28, 10) < 8, "SHIPPED")
         .when(rnd(i, 28, 10) == 8, "RETURNED").otherwise("CANCELLED").alias("status"))

    # dirty data again: every 50th order is delivered twice (union = append, no dedup)
    raw = orders.union(orders.filter(F.col("order_id") % 50 == 0))

    dq = raw.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count_distinct("order_id").alias("distinct_orders"),
        F.sum(F.when(F.col("quantity").isNull(), 1).otherwise(0)).alias("null_qty"),
        F.sum(F.when(F.col("quantity") < 0, 1).otherwise(0)).alias("negative_qty"),
        F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled"))
    dq.show()
    emit("data_quality", dq)

    # ------------------------------------------------------------ 2. clean
    banner("2. Clean: dedup, drop bad quantities and cancelled orders")
    clean = (raw.dropDuplicates(["order_id"])                       # wide: shuffle on order_id
                .filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
                .filter(F.col("status") != "CANCELLED"))

    # ------------------------------------------------------------ 3. enrich + cache
    banner("3. Enrich with joins, look at the physical plan, cache")
    enriched = (clean
                .join(F.broadcast(products), "product_id")          # hint: ship the 200-row table to every executor
                .join(customers, "customer_id")                     # no hint: Spark decides from size estimates
                .withColumn("net_cents",
                            F.floor(F.col("quantity") * F.col("price_cents") * (100 - F.col("discount_pct")) / 100))
                .withColumn("month", F.date_format("order_ts", "yyyy-MM"))
                .withColumn("quarter", F.concat(F.lit("Q"), F.quarter("order_ts"))))
    enriched.explain()   # find: BroadcastHashJoin, Exchange (= shuffle), HashAggregate, AdaptiveSparkPlan

    enriched.persist(StorageLevel.MEMORY_AND_DISK)                  # lazy: nothing is cached until an action runs
    n_clean = timed("first count (computes + fills cache)", enriched.count)
    timed("second count (served from cache)", enriched.count)
    emit_value("raw_orders", raw.count())
    emit_value("clean_orders", n_clean)
    emit("revenue_total", enriched.agg(F.sum("net_cents").alias("revenue_cents")))

    # ------------------------------------------------------------ 4. aggregations
    banner("4. Aggregations: groupBy + agg, and pivot")
    by_cat = (enriched.groupBy("category")
              .agg(F.sum("net_cents").alias("revenue_cents"), F.count(F.lit(1)).alias("orders"),
                   F.sum("quantity").alias("units"))
              .orderBy("category"))
    by_cat.show()
    emit("category", by_cat)

    pivot = (enriched.groupBy("category").pivot("quarter", ["Q1", "Q2", "Q3", "Q4"])   # listing values avoids an extra job
             .agg(F.sum("net_cents")).orderBy("category"))
    pivot.show()
    emit("pivot", pivot)

    # ------------------------------------------------------------ 5. window functions
    banner("5. Window functions: top-N per group, running total, lag")
    prod_rev = enriched.groupBy("category", "product_id").agg(F.sum("net_cents").alias("revenue_cents"))
    w_top = Window.partitionBy("category").orderBy(F.desc("revenue_cents"), F.asc("product_id"))   # product_id breaks ties
    top3 = (prod_rev.withColumn("rank", F.row_number().over(w_top))
            .filter(F.col("rank") <= 3).orderBy("category", "rank"))
    top3.show(24)
    emit("top3_products", top3)

    # Window WITHOUT partitionBy pulls all rows into ONE partition (Spark warns). Fine here: only 12 rows.
    w_month = Window.orderBy("month")
    monthly = (enriched.groupBy("month").agg(F.sum("net_cents").alias("revenue_cents"))
               .withColumn("prev", F.lag("revenue_cents").over(w_month))
               .withColumn("mom_pct", F.round((F.col("revenue_cents") - F.col("prev")) * 100 / F.col("prev"), 2))
               .withColumn("cumulative_cents",
                           F.sum("revenue_cents").over(w_month.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
               .select("month", "revenue_cents", "mom_pct", "cumulative_cents").orderBy("month"))
    monthly.show()
    emit("monthly", monthly)

    # gap between consecutive orders of the same customer; customer 1 (30% of rows) lands in ONE task
    w_cust = Window.partitionBy("customer_id").orderBy("order_ts", "order_id")
    ts = F.col("order_ts").cast("long")
    gaps = (enriched.select("customer_id", "country", "order_id", "order_ts")
            .withColumn("gap_s", ts - F.lag(ts).over(w_cust))
            .filter(F.col("gap_s").isNotNull())
            .groupBy("country")
            .agg(F.round(F.avg("gap_s") / 3600, 2).alias("avg_gap_hours"), F.count(F.lit(1)).alias("gaps"))
            .orderBy("country"))
    gaps.show()
    emit("order_gap", gaps)

    # ------------------------------------------------------------ 6. skew + salting
    banner("6. Data skew: see it, then fix it with a two-stage 'salted' aggregation")
    print("Rows per partition after repartition(8, customer_id) -- one partition holds customer 1:")
    (enriched.repartition(8, "customer_id")
     .groupBy(F.spark_partition_id().alias("partition_id")).count().orderBy("partition_id").show())

    plain = (enriched.groupBy("customer_id")
             .agg(F.sum("net_cents").alias("revenue_cents"), F.count(F.lit(1)).alias("orders")))
    salted = (enriched.withColumn("salt", F.col("order_id") % SALTS)            # spread one hot key over 8 sub-keys
              .groupBy("customer_id", "salt").agg(F.sum("net_cents").alias("rev"), F.count(F.lit(1)).alias("cnt"))
              .groupBy("customer_id")                                            # then merge the partial results
              .agg(F.sum("rev").alias("revenue_cents"), F.sum("cnt").alias("orders")))
    same = plain.exceptAll(salted).count() == 0 and salted.exceptAll(plain).count() == 0
    emit_value("salted_equals_plain", same)
    emit("top_customers", plain.orderBy(F.desc("revenue_cents"), "customer_id").limit(3))

    # ------------------------------------------------------------ 7. UDF vs built-in
    banner("7. UDF vs built-in expression")

    def tier_py(cents):                       # runs in a Python worker process, row by row (slow path)
        return "gold" if cents >= GOLD else "silver" if cents >= SILVER else "bronze"

    tier_udf = F.udf(tier_py, StringType())
    with_udf = plain.withColumn("tier", tier_udf("revenue_cents"))
    with_builtin = plain.withColumn(
        "tier",
        F.when(F.col("revenue_cents") >= GOLD, "gold").when(F.col("revenue_cents") >= SILVER, "silver").otherwise("bronze"))
    with_udf.explain()                         # look for BatchEvalPython: rows leave the JVM
    timed("tiers via UDF", lambda: with_udf.groupBy("tier").count().collect())
    timed("tiers via built-in when()", lambda: with_builtin.groupBy("tier").count().collect())
    emit_value("udf_equals_builtin",
               with_udf.exceptAll(with_builtin).count() == 0 and with_builtin.exceptAll(with_udf).count() == 0)
    emit("tiers", with_builtin.groupBy("tier").count().orderBy("tier"))

    # ------------------------------------------------------------ 8. RDD API
    banner("8. Low-level RDD API: aggregateByKey (same numbers as the DataFrame groupBy)")
    # aggregateByKey(zero, seqOp, combOp): seqOp folds a value into the per-partition accumulator,
    # combOp merges accumulators from different partitions after the shuffle. Accumulator = (n, revenue, units, max_order)
    rdd_stats = (enriched.select("category", "net_cents", "quantity").rdd
                 .map(lambda r: (r["category"], (r["net_cents"], r["quantity"])))
                 .aggregateByKey((0, 0, 0, 0),
                                 lambda acc, v: (acc[0] + 1, acc[1] + v[0], acc[2] + v[1], max(acc[3], v[0])),
                                 lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2], max(a[3], b[3])))
                 .collect())
    rdd_rows = sorted((cat, *acc) for cat, acc in rdd_stats)
    df_rows = [(r["category"], r["n"], r["rev"], r["units"], r["mx"]) for r in
               enriched.groupBy("category")
               .agg(F.count(F.lit(1)).alias("n"), F.sum("net_cents").alias("rev"),
                    F.sum("quantity").alias("units"), F.max("net_cents").alias("mx"))
               .orderBy("category").collect()]
    for row in rdd_rows:
        print("RESULT|rdd_stats|" + "|".join(str(x) for x in row))
    emit_value("rdd_equals_df", rdd_rows == df_rows)

    # ------------------------------------------------------------ 9. SQL
    banner("9. Spark SQL on a temp view (same engine, same optimizer)")
    enriched.createOrReplaceTempView("orders_enriched")
    sql_df = spark.sql("""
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
    sql_df.show()
    emit("country_returns", sql_df)

    # ------------------------------------------------------------ 10. parquet + partition pruning
    banner("10. Write partitioned Parquet, read back, partition pruning")
    (enriched.repartition("month")                       # one shuffle so each month is written by ~one task -> few files
     .write.mode("overwrite").partitionBy("month").parquet(out_dir))
    back = spark.read.parquet(out_dir)
    march = back.filter(F.col("month") == "2024-03")
    march.explain()                                      # find: PartitionFilters: [... month = 2024-03]; only that folder is read
    emit_value("march_rows_from_parquet", march.count())
    emit_value("march_rows_from_memory", enriched.filter(F.col("month") == "2024-03").count())

    banner("Done")
    enriched.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
