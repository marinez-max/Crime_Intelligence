
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pathlib import Path

# --------------------------------------------------
# 1. Spark configuration
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("CrimeIntelligence_Task9")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ROOT = Path(__file__).resolve().parent.parent
DATA_PATH = ROOT / "results" / "cleaned_crimes.parquet"
OUTPUT_DIR = ROOT / "results"

OUTPUT_DIR.mkdir(exist_ok=True)

print("\n========== TASK 9: INCIDENT PATTERN ANALYSIS ==========\n")

# --------------------------------------------------
# 2. Load data and prepare comparison periods
# --------------------------------------------------

df = spark.read.parquet(str(DATA_PATH))

df = (
    df.withColumn("District", F.col("District").cast("int"))
      .withColumn("Year", F.col("Year").cast("int"))
      .withColumn("Date", F.to_timestamp("Date"))
      .filter(
          F.col("District").isNotNull()
          & F.col("Date").isNotNull()
          & F.col("Primary Type").isNotNull()
      )
      .withColumn(
          "Period",
          F.when(F.col("Year").between(2021, 2022), "2021-2022")
           .when(F.col("Year").between(2024, 2025), "2024-2025")
      )
)

df = df.filter(F.col("Period").isNotNull())

df = (
    df.withColumn("Hour", F.hour("Date"))
      .withColumn("DayNumber", F.dayofweek("Date"))
      .withColumn(
          "Weekday",
          F.when(F.col("DayNumber") == 1, "Sunday")
           .when(F.col("DayNumber") == 2, "Monday")
           .when(F.col("DayNumber") == 3, "Tuesday")
           .when(F.col("DayNumber") == 4, "Wednesday")
           .when(F.col("DayNumber") == 5, "Thursday")
           .when(F.col("DayNumber") == 6, "Friday")
           .when(F.col("DayNumber") == 7, "Saturday")
      )
)

print("Records used:", df.count())
print("Comparison periods: 2021-2022 and 2024-2025")

# --------------------------------------------------
# Helper: export small aggregated Spark DataFrames
# --------------------------------------------------

def export_csv(dataframe, filename):
    pandas_df = dataframe.toPandas()
    pandas_df.to_csv(OUTPUT_DIR / filename, index=False)
    print(f"Saved: results/{filename}")
    return pandas_df

# --------------------------------------------------
# 3. Dominant categories by district and period
# --------------------------------------------------

print("\n--- 1. Dominant categories by district ---")

district_totals = (
    df.groupBy("District", "Period")
      .agg(F.count("*").alias("District_Total"))
)

category_counts = (
    df.groupBy("District", "Period", "Primary Type")
      .agg(F.count("*").alias("Incident_Count"))
)

category_shares = (
    category_counts
    .join(district_totals, ["District", "Period"])
    .withColumn(
        "Share_Percent",
        F.round(
            F.col("Incident_Count") / F.col("District_Total") * 100, 2
        )
    )
)

from pyspark.sql.window import Window

category_window = (
    Window.partitionBy("District", "Period")
          .orderBy(F.desc("Incident_Count"))
)

dominant_categories = (
    category_shares
    .withColumn("Rank", F.row_number().over(category_window))
    .filter(F.col("Rank") <= 5)
    .orderBy("Period", "District", "Rank")
)

export_csv(
    dominant_categories,
    "task9_dominant_categories.csv"
)

# --------------------------------------------------
# 4. Changes in category shares between periods
# --------------------------------------------------

print("\n--- 2. Changes in category profiles ---")

profiles = (
    category_shares
    .groupBy("District", "Primary Type")
    .pivot("Period", ["2021-2022", "2024-2025"])
    .agg(F.first("Share_Percent"))
    .fillna(0)
)

profile_changes = (
    profiles
    .withColumn(
        "Change_Percentage_Points",
        F.round(
            F.col("`2024-2025`") - F.col("`2021-2022`"), 2
        )
    )
    .withColumn(
        "Absolute_Change",
        F.abs(F.col("Change_Percentage_Points"))
    )
    .orderBy(F.desc("Absolute_Change"))
)

export_csv(
    profile_changes,
    "task9_category_share_changes.csv"
)

print("\nLargest category share changes:")
profile_changes.show(15, truncate=False)

# --------------------------------------------------
# 5. District volume changes between periods
# --------------------------------------------------

print("\n--- 3. District-level changes ---")

district_periods = (
    district_totals
    .groupBy("District")
    .pivot("Period", ["2021-2022", "2024-2025"])
    .agg(F.first("District_Total"))
    .fillna(0)
)

district_changes = (
    district_periods
    .withColumn(
        "Volume_Change",
        F.col("`2024-2025`") - F.col("`2021-2022`")
    )
    .withColumn(
        "Absolute_Change",
        F.abs(F.col("Volume_Change"))
    )
    .withColumn(
        "Percentage_Change",
        F.when(
            F.col("`2021-2022`") > 0,
            F.round(
                F.col("Volume_Change")
                / F.col("`2021-2022`") * 100, 2
            )
        )
    )
    .orderBy(F.desc("Absolute_Change"))
)

export_csv(
    district_changes,
    "task9_district_changes.csv"
)

print("\nDistricts with the largest absolute volume changes:")
district_changes.show(15, truncate=False)

# --------------------------------------------------
# 6. Hourly profiles by district and period
# --------------------------------------------------

print("\n--- 4. Hourly profiles ---")

hour_counts = (
    df.groupBy("District", "Period", "Hour")
      .agg(F.count("*").alias("Incident_Count"))
)

hour_totals = (
    df.groupBy("District", "Period")
      .agg(F.count("*").alias("District_Total"))
)

hour_profiles = (
    hour_counts
    .join(hour_totals, ["District", "Period"])
    .withColumn(
        "Share_Percent",
        F.round(
            F.col("Incident_Count") / F.col("District_Total") * 100, 2
        )
    )
    .orderBy("District", "Period", "Hour")
)

export_csv(
    hour_profiles,
    "task9_hourly_profiles.csv"
)

# --------------------------------------------------
# 7. Weekday profiles by district and period
# --------------------------------------------------

print("\n--- 5. Weekday profiles ---")

weekday_counts = (
    df.groupBy("District", "Period", "DayNumber", "Weekday")
      .agg(F.count("*").alias("Incident_Count"))
)

weekday_totals = (
    df.groupBy("District", "Period")
      .agg(F.count("*").alias("District_Total"))
)

weekday_profiles = (
    weekday_counts
    .join(weekday_totals, ["District", "Period"])
    .withColumn(
        "Share_Percent",
        F.round(
            F.col("Incident_Count") / F.col("District_Total") * 100, 2
        )
    )
    .orderBy("District", "Period", "DayNumber")
)

export_csv(
    weekday_profiles,
    "task9_weekday_profiles.csv"
)

# --------------------------------------------------
# 8. Overall volume vs relative share
# --------------------------------------------------

print("\n--- 6. Volume vs relative share ---")

overall_category = (
    df.groupBy("Primary Type")
      .agg(F.count("*").alias("Incident_Count"))
)

overall_total = df.count()

overall_category = (
    overall_category
    .withColumn(
        "Share_Percent",
        F.round(F.col("Incident_Count") / overall_total * 100, 2)
    )
    .orderBy(F.desc("Incident_Count"))
)

export_csv(
    overall_category,
    "task9_overall_category_shares.csv"
)

print("\nOverall category distribution:")
overall_category.show(10, truncate=False)

print("\n========== TASK 9 COMPLETED SUCCESSFULLY ==========")

spark.stop()
