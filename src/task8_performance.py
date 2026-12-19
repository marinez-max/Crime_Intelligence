
import csv
import time
import shutil
from pathlib import Path
from contextlib import redirect_stdout

import pandas as pd
import pyarrow.dataset as ds

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


# ============================================================
# 1. PATHS
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent

PARQUET_PATH = BASE_DIR / "results" / "cleaned_crimes.parquet"
CSV_PATH = BASE_DIR / "results" / "cleaned_crimes.csv"

PARTITIONED_PATH = BASE_DIR / "results" / "partitioned_by_year"

RESULTS_DIR = BASE_DIR / "results"
METRICS_PATH = RESULTS_DIR / "task8_performance_results.csv"
PLAN_PATH = RESULTS_DIR / "task8_execution_plan.txt"

RESULTS_DIR.mkdir(exist_ok=True)

metrics = []


# ============================================================
# 2. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("CrimeIntelligence_Task8_Performance")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ============================================================
# 3. SPARK QUERY
# ============================================================

def crime_query(df):
    return (
        df.filter(F.col("Year").cast("int") == 2025)
        .groupBy("Primary Type")
        .count()
        .orderBy(F.desc("count"))
    )


# ============================================================
# 4. SPARK BENCHMARK
# ============================================================

def benchmark(df, name, runs=3):

    times = []

    for i in range(runs):

        start = time.perf_counter()

        crime_query(df).collect()

        elapsed = time.perf_counter() - start
        times.append(elapsed)

    average = sum(times) / len(times)

    print(
        f"{name}: {average:.3f} seconds "
        f"(runs: {[round(t, 3) for t in times]})"
    )

    metrics.append({
        "Experiment": name,
        "Average_Time_Seconds": round(average, 3),
        "Runs": str([round(t, 3) for t in times])
    })

    return average


# ============================================================
# 5. PYARROW BENCHMARK FOR TEMPORAL PARTITIONING
# ============================================================

def arrow_query(dataset):

    table = dataset.to_table(
        columns=["Year", "Primary Type"],
        filter=ds.field("Year") == 2025
    )

    result = (
        table.to_pandas()
        .groupby("Primary Type")
        .size()
        .sort_values(ascending=False)
    )

    return result


def arrow_benchmark(dataset, name, runs=3):

    times = []

    for i in range(runs):

        start = time.perf_counter()

        arrow_query(dataset)

        elapsed = time.perf_counter() - start
        times.append(elapsed)

    average = sum(times) / len(times)

    print(
        f"{name}: {average:.3f} seconds "
        f"(runs: {[round(t, 3) for t in times]})"
    )

    metrics.append({
        "Experiment": name,
        "Average_Time_Seconds": round(average, 3),
        "Runs": str([round(t, 3) for t in times])
    })

    return average


# ============================================================
# 6. MAIN
# ============================================================

try:

    print("\n========== TASK 8: PERFORMANCE EXPERIMENTS ==========")

    # --------------------------------------------------------
    # LOAD DATA
    # --------------------------------------------------------

    print("\nLoading Parquet dataset...")

    parquet_df = spark.read.parquet(str(PARQUET_PATH))

    print("Loading CSV dataset...")

    csv_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(CSV_PATH))
    )

    print("Parquet records:", parquet_df.count())
    print("CSV records:", csv_df.count())


    # ========================================================
    # EXPERIMENT 1: CSV VS PARQUET
    # ========================================================

    print("\n========== EXPERIMENT 1: CSV VS PARQUET ==========")

    csv_time = benchmark(csv_df, "CSV")
    parquet_time = benchmark(parquet_df, "Parquet")

    if parquet_time > 0:
        print(
            "Parquet speed improvement:",
            round(csv_time / parquet_time, 2),
            "times faster"
        )


    # ========================================================
    # EXPERIMENT 2: TEMPORAL PARTITIONING
    # ========================================================

    print("\n========== EXPERIMENT 2: TEMPORAL PARTITIONING ==========")

    print("Creating Parquet files partitioned by Year...")

    if PARTITIONED_PATH.exists():
        shutil.rmtree(PARTITIONED_PATH)

    pandas_df = pd.read_parquet(PARQUET_PATH)

    pandas_df.to_parquet(
        PARTITIONED_PATH,
        engine="pyarrow",
        partition_cols=["Year"],
        index=False
    )

    del pandas_df

    print("Partitioned dataset created successfully.")

    # Read both datasets with PyArrow for a fair comparison
    normal_dataset = ds.dataset(
        str(PARQUET_PATH),
        format="parquet"
    )

    partitioned_dataset = ds.dataset(
        str(PARTITIONED_PATH),
        format="parquet",
        partitioning="hive"
    )

    normal_arrow_time = arrow_benchmark(
        normal_dataset,
        "Unpartitioned Parquet (PyArrow)"
    )

    partition_arrow_time = arrow_benchmark(
        partitioned_dataset,
        "Year-partitioned Parquet (PyArrow)"
    )

    if partition_arrow_time > 0:
        print(
            "Temporal partitioning speed improvement:",
            round(normal_arrow_time / partition_arrow_time, 2),
            "times"
        )


    # ========================================================
    # EXPERIMENT 3: CACHE
    # ========================================================

    print("\n========== EXPERIMENT 3: CACHE ==========")

    print("\nWithout cache:")

    without_cache = benchmark(
        parquet_df,
        "Without cache"
    )

    print("\nActivating cache...")

    cached_df = parquet_df.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    # Materialize cache
    cached_df.count()

    print("Cache successfully activated.")

    print("\nWith cache:")

    with_cache = benchmark(
        cached_df,
        "With cache"
    )

    if with_cache > 0:
        print(
            "Cache speed improvement:",
            round(without_cache / with_cache, 2),
            "times"
        )

    cached_df.unpersist()


    # ========================================================
    # EXPERIMENT 4: NUMBER OF PARTITIONS
    # ========================================================

    print("\n========== EXPERIMENT 4: NUMBER OF PARTITIONS ==========")

    for number in [2, 4, 8, 16]:

        print(f"\nTesting {number} partitions...")

        repartitioned_df = parquet_df.repartition(number)

        print(
            "Actual partitions:",
            repartitioned_df.rdd.getNumPartitions()
        )

        benchmark(
            repartitioned_df,
            f"{number} partitions"
        )


    # ========================================================
    # EXPERIMENT 5: EXECUTION PLAN
    # ========================================================

    print("\n========== EXECUTION PLAN ==========")

    query = crime_query(parquet_df)

    with open(PLAN_PATH, "w", encoding="utf-8") as file:
        with redirect_stdout(file):
            query.explain(mode="formatted")

    print("Execution plan saved:", PLAN_PATH)

    print("\nExecution plan preview:")

    query.explain(mode="simple")


    # ========================================================
    # SAVE RESULTS
    # ========================================================

    print("\n========== SAVING RESULTS ==========")

    with open(
        METRICS_PATH,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "Experiment",
                "Average_Time_Seconds",
                "Runs"
            ]
        )

        writer.writeheader()
        writer.writerows(metrics)

    print("Performance results saved:", METRICS_PATH)


    # ========================================================
    # FINAL SUMMARY
    # ========================================================

    print("\n========== TASK 8 SUMMARY ==========")

    for item in metrics:
        print(
            item["Experiment"],
            "->",
            item["Average_Time_Seconds"],
            "seconds"
        )

    print("\nALL TASK 8 EXPERIMENTS COMPLETED!")


finally:

    spark.stop()
    print("\nSpark session stopped.")
