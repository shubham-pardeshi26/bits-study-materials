// Retail analytics pipeline -- Java edition.
//
// Same program as ../../../../python/retail_pipeline.py and ../../../../scala/. Same step numbers, same RESULT lines.
// Differences you will notice vs Scala/Python: Dataset<Row> instead of DataFrame, Column methods instead of
// operators (gt, plus, equalTo, and), read()/write()/udf() need parentheses, tuples are scala.Tuple2, and
// lambdas passed to Spark need a functional interface type.
//
// Run:  mvn -q package
//       spark-submit --master "local[*]" --class study.RetailPipeline target/retail-pipeline-1.0.jar [n_orders] [out_dir]
package study;

import static org.apache.spark.sql.functions.*;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;

public class RetailPipeline {

  static final int N_CUSTOMERS = 50_000;
  static final int N_PRODUCTS = 200;
  static final long BASE_EPOCH = 1_704_067_200L;          // 2024-01-01T00:00:00Z
  static final int SECONDS_IN_YEAR = 366 * 24 * 3600;     // 2024 is a leap year
  static final int SALTS = 8;
  static final long GOLD = 150_000L, SILVER = 80_000L;    // lifetime spend thresholds, in cents

  static final String[] COUNTRIES = {"IN", "US", "DE", "GB", "BR", "JP"};
  static final String[] SEGMENTS = {"consumer", "corporate", "home_office"};
  static final String[] CATEGORIES = {"books", "electronics", "garden", "grocery", "home", "sports", "toys", "fashion"};

  // ---------------------------------------------------------------- helpers

  /** Deterministic pseudo-random int in [0, mod). hash() is Spark's murmur3: the same in every language and
   *  for any partitioning (unlike rand(), which depends on how the data is split). */
  static Column rnd(Column id, int salt, int mod) {
    return pmod(hash(id, lit(salt)), lit(mod));
  }

  /** Pick one of `options` per row: build a literal array column, then index it (element_at is 1-based). */
  static Column pick(String[] options, Column id, int salt) {
    Column[] lits = Arrays.stream(options).map(functions::lit).toArray(Column[]::new);
    return element_at(array(lits), rnd(id, salt, options.length).plus(1));
  }

  static void banner(String title) {
    System.out.println("\n=== " + title + " " + "=".repeat(Math.max(3, 70 - title.length())));
  }

  /** Print every row as `RESULT|tag|a|b|c`; formatting is done by Spark so all languages agree. */
  static void emit(String tag, Dataset<Row> df) {
    Column[] cols = Arrays.stream(df.columns()).map(c -> col(c).cast("string")).toArray(Column[]::new);
    for (Row r : df.select(concat_ws("|", cols)).collectAsList()) {
      System.out.println("RESULT|" + tag + "|" + r.getString(0));
    }
  }

  static void emitValue(String tag, Object value) {
    System.out.println("RESULT|" + tag + "|" + value);
  }

  static <T> T timed(String label, Callable<T> body) throws Exception {
    long t0 = System.nanoTime();
    T result = body.call();
    System.out.printf("TIME|%s|%.0f ms%n", label, (System.nanoTime() - t0) / 1e6);
    return result;
  }

  // ---------------------------------------------------------------- main
  public static void main(String[] args) throws Exception {
    long nOrders = args.length > 0 ? Long.parseLong(args[0]) : 600_000L;
    String outDir = args.length > 1 ? args[1] : "output/java/enriched";

    SparkSession spark = SparkSession.builder().appName("RetailPipeline-java")
        .config("spark.sql.shuffle.partitions", "8")      // default 200 is silly for a laptop
        .config("spark.sql.session.timeZone", "UTC")      // month/quarter must not depend on the machine's zone
        .getOrCreate();
    spark.sparkContext().setLogLevel("WARN");

    // ------------------------------------------------------------ 1. generate data
    banner("1. Generate synthetic data (spark.range + deterministic expressions)");
    Column cid = col("id");
    Dataset<Row> customers = spark.range(1, N_CUSTOMERS + 1).select(
        cid.as("customer_id"),
        pick(COUNTRIES, cid, 1).as("country"),
        pick(SEGMENTS, cid, 2).as("segment"),
        date_add(lit("2022-01-01").cast("date"), rnd(cid, 3, 1000)).as("signup_date"));

    Dataset<Row> products = spark.range(1, N_PRODUCTS + 1).select(
        cid.as("product_id"),
        pick(CATEGORIES, cid, 11).as("category"),
        lit(500).plus(rnd(cid, 12, 9500)).cast("long").as("price_cents"));   // money as integer cents: exact sums

    Column i = col("id");
    Dataset<Row> orders = spark.range(1, nOrders + 1).select(
        i.as("order_id"),
        // 30% of all orders belong to customer 1 -> deliberate DATA SKEW, used in step 6
        when(rnd(i, 21, 100).lt(30), lit(1).cast("long"))
            .otherwise(rnd(i, 22, N_CUSTOMERS).cast("long").plus(1)).as("customer_id"),
        rnd(i, 23, N_PRODUCTS).cast("long").plus(1).as("product_id"),
        // dirty data: 1% negative quantity, 1% null quantity
        when(rnd(i, 25, 100).equalTo(0), lit(-1))
            .when(rnd(i, 25, 100).equalTo(1), lit(null).cast("int"))
            .otherwise(rnd(i, 24, 5).plus(1)).as("quantity"),
        rnd(i, 26, 4).multiply(5).as("discount_pct"),
        timestamp_seconds(lit(BASE_EPOCH).plus(rnd(i, 27, SECONDS_IN_YEAR))).as("order_ts"),
        when(rnd(i, 28, 10).lt(6), "PAID").when(rnd(i, 28, 10).lt(8), "SHIPPED")
            .when(rnd(i, 28, 10).equalTo(8), "RETURNED").otherwise("CANCELLED").as("status"));

    // dirty data again: every 50th order is delivered twice (union = append, no dedup)
    Dataset<Row> raw = orders.union(orders.filter(col("order_id").mod(50).equalTo(0)));

    Dataset<Row> dq = raw.agg(
        count(lit(1)).as("rows"),
        count_distinct(col("order_id")).as("distinct_orders"),
        sum(when(col("quantity").isNull(), 1).otherwise(0)).as("null_qty"),
        sum(when(col("quantity").lt(0), 1).otherwise(0)).as("negative_qty"),
        sum(when(col("status").equalTo("CANCELLED"), 1).otherwise(0)).as("cancelled"));
    dq.show();
    emit("data_quality", dq);

    // ------------------------------------------------------------ 2. clean
    banner("2. Clean: dedup, drop bad quantities and cancelled orders");
    Dataset<Row> clean = raw.dropDuplicates("order_id")                       // wide: shuffle on order_id
        .filter(col("quantity").isNotNull().and(col("quantity").gt(0)))
        .filter(col("status").notEqual("CANCELLED"));

    // ------------------------------------------------------------ 3. enrich + cache
    banner("3. Enrich with joins, look at the physical plan, cache");
    Dataset<Row> enriched = clean
        .join(broadcast(products), "product_id")                              // hint: ship the 200-row table to every executor
        .join(customers, "customer_id")                                        // no hint: Spark decides from size estimates
        .withColumn("net_cents",
            floor(col("quantity").multiply(col("price_cents")).multiply(lit(100).minus(col("discount_pct"))).divide(100)))
        .withColumn("month", date_format(col("order_ts"), "yyyy-MM"))
        .withColumn("quarter", concat(lit("Q"), quarter(col("order_ts"))));
    enriched.explain();   // find: BroadcastHashJoin, Exchange (= shuffle), HashAggregate, AdaptiveSparkPlan

    enriched.persist(StorageLevel.MEMORY_AND_DISK());                         // lazy: nothing is cached until an action runs
    long nClean = timed("first count (computes + fills cache)", enriched::count);
    timed("second count (served from cache)", enriched::count);
    emitValue("raw_orders", raw.count());
    emitValue("clean_orders", nClean);
    emit("revenue_total", enriched.agg(sum("net_cents").as("revenue_cents")));

    // ------------------------------------------------------------ 4. aggregations
    banner("4. Aggregations: groupBy + agg, and pivot");
    Dataset<Row> byCat = enriched.groupBy("category")
        .agg(sum("net_cents").as("revenue_cents"), count(lit(1)).as("orders"), sum("quantity").as("units"))
        .orderBy("category");
    byCat.show();
    emit("category", byCat);

    Dataset<Row> pivot = enriched.groupBy("category").pivot("quarter", Arrays.<Object>asList("Q1", "Q2", "Q3", "Q4"))   // listing values avoids an extra job
        .agg(sum("net_cents")).orderBy("category");
    pivot.show();
    emit("pivot", pivot);

    // ------------------------------------------------------------ 5. window functions
    banner("5. Window functions: top-N per group, running total, lag");
    Dataset<Row> prodRev = enriched.groupBy("category", "product_id").agg(sum("net_cents").as("revenue_cents"));
    WindowSpec wTop = Window.partitionBy("category").orderBy(desc("revenue_cents"), asc("product_id"));   // product_id breaks ties
    Dataset<Row> top3 = prodRev.withColumn("rank", row_number().over(wTop))
        .filter(col("rank").leq(3)).orderBy("category", "rank");
    top3.show(24);
    emit("top3_products", top3);

    // Window WITHOUT partitionBy pulls all rows into ONE partition (Spark warns). Fine here: only 12 rows.
    WindowSpec wMonth = Window.orderBy("month");
    Dataset<Row> monthly = enriched.groupBy("month").agg(sum("net_cents").as("revenue_cents"))
        .withColumn("prev", lag("revenue_cents", 1).over(wMonth))
        .withColumn("mom_pct", round(col("revenue_cents").minus(col("prev")).multiply(100).divide(col("prev")), 2))
        .withColumn("cumulative_cents",
            sum("revenue_cents").over(wMonth.rowsBetween(Window.unboundedPreceding(), Window.currentRow())))
        .select("month", "revenue_cents", "mom_pct", "cumulative_cents").orderBy("month");
    monthly.show();
    emit("monthly", monthly);

    // gap between consecutive orders of the same customer; customer 1 (30% of rows) lands in ONE task
    WindowSpec wCust = Window.partitionBy("customer_id").orderBy("order_ts", "order_id");
    Column ts = col("order_ts").cast("long");
    Dataset<Row> gaps = enriched.select("customer_id", "country", "order_id", "order_ts")
        .withColumn("gap_s", ts.minus(lag(ts, 1).over(wCust)))
        .filter(col("gap_s").isNotNull())
        .groupBy("country")
        .agg(round(avg("gap_s").divide(3600), 2).as("avg_gap_hours"), count(lit(1)).as("gaps"))
        .orderBy("country");
    gaps.show();
    emit("order_gap", gaps);

    // ------------------------------------------------------------ 6. skew + salting
    banner("6. Data skew: see it, then fix it with a two-stage 'salted' aggregation");
    System.out.println("Rows per partition after repartition(8, customer_id) -- one partition holds customer 1:");
    enriched.repartition(8, col("customer_id"))
        .groupBy(spark_partition_id().as("partition_id")).count().orderBy("partition_id").show();

    Dataset<Row> plain = enriched.groupBy("customer_id")
        .agg(sum("net_cents").as("revenue_cents"), count(lit(1)).as("orders"));
    Dataset<Row> salted = enriched.withColumn("salt", col("order_id").mod(SALTS))   // spread one hot key over 8 sub-keys
        .groupBy("customer_id", "salt").agg(sum("net_cents").as("rev"), count(lit(1)).as("cnt"))
        .groupBy("customer_id")                                                    // then merge the partial results
        .agg(sum("rev").as("revenue_cents"), sum("cnt").as("orders"));
    boolean same = plain.exceptAll(salted).count() == 0 && salted.exceptAll(plain).count() == 0;
    emitValue("salted_equals_plain", same);
    emit("top_customers", plain.orderBy(desc("revenue_cents"), col("customer_id")).limit(3));

    // ------------------------------------------------------------ 7. UDF vs built-in
    banner("7. UDF vs built-in expression");
    // A Java UDF is a UDF1<InputType, OutputType> lambda plus an explicit Spark return type. The cast tells javac
    // which functional interface the lambda is (udf() is overloaded for UDF1, UDF2, ...).
    UserDefinedFunction tierUdf = udf(
        (UDF1<Long, String>) cents -> cents >= GOLD ? "gold" : cents >= SILVER ? "silver" : "bronze",
        DataTypes.StringType);
    Dataset<Row> withUdf = plain.withColumn("tier", tierUdf.apply(col("revenue_cents")));
    Dataset<Row> withBuiltin = plain.withColumn("tier",
        when(col("revenue_cents").geq(GOLD), "gold").when(col("revenue_cents").geq(SILVER), "silver").otherwise("bronze"));
    withUdf.explain();                     // look for UDF(...) in the Project: an opaque node for the optimiser
    timed("tiers via UDF", () -> withUdf.groupBy("tier").count().collectAsList());
    timed("tiers via built-in when()", () -> withBuiltin.groupBy("tier").count().collectAsList());
    emitValue("udf_equals_builtin", withUdf.exceptAll(withBuiltin).count() == 0 && withBuiltin.exceptAll(withUdf).count() == 0);
    emit("tiers", withBuiltin.groupBy("tier").count().orderBy("tier"));

    // ------------------------------------------------------------ 8. RDD API
    banner("8. Low-level RDD API: aggregateByKey (same numbers as the DataFrame groupBy)");
    // aggregateByKey(zero, seqOp, combOp): seqOp folds a value into the per-partition accumulator,
    // combOp merges accumulators from different partitions after the shuffle.
    // Accumulator = long[]{n, revenue, units, max_order}; new arrays are returned, never mutated.
    JavaPairRDD<String, long[]> rddStats = enriched.select("category", "net_cents", "quantity").javaRDD()
        .mapToPair(r -> new Tuple2<>(r.getString(0), new long[] {r.getLong(1), r.getInt(2)}))
        .aggregateByKey(new long[] {0, 0, 0, 0},
            (acc, v) -> new long[] {acc[0] + 1, acc[1] + v[0], acc[2] + v[1], Math.max(acc[3], v[0])},
            (a, b) -> new long[] {a[0] + b[0], a[1] + b[1], a[2] + b[2], Math.max(a[3], b[3])});
    List<Tuple2<String, long[]>> rddRows = rddStats.sortByKey().collect();
    List<Row> dfRows = enriched.groupBy("category")
        .agg(count(lit(1)).as("n"), sum("net_cents").as("rev"), sum("quantity").as("units"), max("net_cents").as("mx"))
        .orderBy("category").collectAsList();
    boolean rddEqualsDf = rddRows.size() == dfRows.size();
    for (int k = 0; k < rddRows.size(); k++) {
      String cat = rddRows.get(k)._1();
      long[] a = rddRows.get(k)._2();
      Row d = dfRows.get(k);
      System.out.println("RESULT|rdd_stats|" + cat + "|" + a[0] + "|" + a[1] + "|" + a[2] + "|" + a[3]);
      rddEqualsDf &= cat.equals(d.getString(0)) && a[0] == d.getLong(1) && a[1] == d.getLong(2)
          && a[2] == d.getLong(3) && a[3] == d.getLong(4);
    }
    emitValue("rdd_equals_df", rddEqualsDf);

    // ------------------------------------------------------------ 9. SQL
    banner("9. Spark SQL on a temp view (same engine, same optimizer)");
    enriched.createOrReplaceTempView("orders_enriched");
    Dataset<Row> sqlDf = spark.sql("""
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
        ORDER BY revenue_cents DESC, country""");
    sqlDf.show();
    emit("country_returns", sqlDf);

    // ------------------------------------------------------------ 10. parquet + partition pruning
    banner("10. Write partitioned Parquet, read back, partition pruning");
    enriched.repartition(col("month"))                   // one shuffle so each month is written by ~one task -> few files
        .write().mode("overwrite").partitionBy("month").parquet(outDir);
    Dataset<Row> back = spark.read().parquet(outDir);
    Dataset<Row> march = back.filter(col("month").equalTo("2024-03"));
    march.explain();                                     // find: PartitionFilters: [... month = 2024-03]; only that folder is read
    emitValue("march_rows_from_parquet", march.count());
    emitValue("march_rows_from_memory", enriched.filter(col("month").equalTo("2024-03")).count());

    banner("Done");
    enriched.unpersist();
    spark.stop();
  }
}
