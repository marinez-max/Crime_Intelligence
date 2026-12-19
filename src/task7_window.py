
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    year,
    when,
    lag,
    row_number,
    dense_rank,
    abs as spark_abs,
    round as spark_round
)
from pyspark.sql.window import Window

# ==========================================
# 1. PROJECT PATHS
# ==========================================

ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = ROOT / "results" / "cleaned_crimes.parquet"
OUTPUT_PATH = ROOT / "results"

# ==========================================
# 2. START SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("Crime_Intelligence_Task7")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # ==========================================
    # 3. LOAD DATA
    # ==========================================

    df = spark.read.parquet(str(DATA_PATH))

    print("Dataset loaded successfully.")
    print("Total records:", df.count())

    # ==========================================
    # ANALYSIS 1:
    # DOMINANT CRIME CATEGORIES PER DISTRICT
    # ==========================================

    print("\nANALYSIS 1 - DOMINANT CATEGORIES PER DISTRICT")

    category_counts = (
        df.filter(col("District").isNotNull())
        .groupBy("District", "Primary Type")
        .agg(count("*").alias("Total_Incidents"))
    )

    # Rank categories separately inside each district
    district_window = (
        Window
        .partitionBy("District")
        .orderBy(col("Total_Incidents").desc())
    )

    dominant_categories = (
        category_counts
        .withColumn(
            "Category_Rank",
            row_number().over(district_window)
        )
        .filter(col("Category_Rank") <= 5)
        .orderBy("District", "Category_Rank")
    )

    dominant_categories.show(100, truncate=False)

    dominant_categories.toPandas().to_csv(
        OUTPUT_PATH / "task7_dominant_categories.csv",
        index=False
    )

    # ==========================================
    # ANALYSIS 2:
    # COMPARE TWO TIME PERIODS USING LAG()
    # ==========================================

    print("\nANALYSIS 2 - CHANGES BETWEEN PERIODS")

    selected_data = (
        df.filter(
            (
                (year("Date") >= 2021) &
                (year("Date") <= 2022)
            ) |
            (
                (year("Date") >= 2024) &
                (year("Date") <= 2025)
            )
        )
        .filter(col("District").isNotNull())
        .withColumn(
            "Period_Order",
            when(year("Date") <= 2022, 1).otherwise(2)
        )
        .withColumn(
            "Period",
            when(
                col("Period_Order") == 1,
                "2021-2022"
            ).otherwise("2024-2025")
        )
    )

    period_counts = (
        selected_data
        .groupBy("District", "Period_Order", "Period")
        .agg(count("*").alias("Total_Incidents"))
    )

    # Compare each district with its previous period
    period_window = (
        Window
        .partitionBy("District")
        .orderBy("Period_Order")
    )

    changes = (
        period_counts
        .withColumn(
            "Previous_Period_Count",
            lag("Total_Incidents").over(period_window)
        )
        .filter(col("Period_Order") == 2)
        .withColumn(
            "Difference",
            col("Total_Incidents") - col("Previous_Period_Count")
        )
        .withColumn(
            "Percentage_Change",
            spark_round(
                (
                    col("Difference") /
                    col("Previous_Period_Count")
                ) * 100,
                2
            )
        )
        .select(
            "District",
            "Previous_Period_Count",
            col("Total_Incidents").alias("Incidents_2024_2025"),
            "Difference",
            "Percentage_Change"
        )
        .orderBy(col("Difference").desc())
    )

    changes.show(100, truncate=False)

    changes.toPandas().to_csv(
        OUTPUT_PATH / "task7_period_changes.csv",
        index=False
    )

    # ==========================================
    # ANALYSIS 3:
    # IDENTIFY THE LARGEST CHANGES
    # ==========================================

    print("\nANALYSIS 3 - LARGEST CHANGES BY DISTRICT")

    change_window = Window.orderBy(
        spark_abs(col("Difference")).desc()
    )

    largest_changes = (
        changes
        .withColumn(
            "Change_Rank",
            dense_rank().over(change_window)
        )
        .orderBy("Change_Rank")
    )

    largest_changes.show(100, truncate=False)

    largest_changes.toPandas().to_csv(
        OUTPUT_PATH / "task7_largest_changes.csv",
        index=False
    )

    # ==========================================
    # COMPLETION
    # ==========================================

    print("\n====================================")
    print("TASK 7 COMPLETED SUCCESSFULLY!")
    print("====================================")

    print("\nGenerated files:")
    print("- task7_dominant_categories.csv")
    print("- task7_period_changes.csv")
    print("- task7_largest_changes.csv")

finally:
    spark.stop()
