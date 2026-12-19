
from pathlib import Path
import shutil

import matplotlib.pyplot as plt
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    year,
    month,
    hour,
    dayofweek,
    count
)

# ==========================================
# 1. PROJECT PATHS
# ==========================================

ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = ROOT / "results" / "cleaned_crimes.parquet"
RESULTS_PATH = ROOT / "results"
OUTPUT_PATH = ROOT / "output" / "figures"

OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

# ==========================================
# 2. START SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("Crime_Intelligence_Task6")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # ==========================================
    # 3. LOAD CLEANED DATA
    # ==========================================

    df = spark.read.parquet(str(DATA_PATH))

    print("Dataset loaded successfully.")
    print("Total records:", df.count())

    # ==========================================
    # 4. ANNUAL EVOLUTION
    # ==========================================

    annual_data = (
        df.groupBy(year("Date").alias("Year"))
        .agg(count("*").alias("Total_Incidents"))
        .orderBy("Year")
        .collect()
    )

    years = [row["Year"] for row in annual_data]
    annual_counts = [
        row["Total_Incidents"] for row in annual_data
    ]

    plt.figure(figsize=(10, 6))
    plt.plot(years, annual_counts, marker="o")
    plt.title("Annual Evolution of Crime Incidents")
    plt.xlabel("Year")
    plt.ylabel("Number of Incidents")
    plt.xticks(years)
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUTPUT_PATH / "crimes_by_year.png", dpi=150)
    plt.close()

    print("Annual visualization created.")

    # ==========================================
    # 5. MONTHLY EVOLUTION
    # ==========================================

    monthly_data = (
        df.groupBy(month("Date").alias("Month"))
        .agg(count("*").alias("Total_Incidents"))
        .orderBy("Month")
        .collect()
    )

    month_names = [
        "January", "February", "March", "April",
        "May", "June", "July", "August",
        "September", "October", "November", "December"
    ]

    monthly_counts = [0] * 12

    for row in monthly_data:
        monthly_counts[row["Month"] - 1] = row["Total_Incidents"]

    plt.figure(figsize=(12, 6))
    plt.plot(month_names, monthly_counts, marker="o")
    plt.title("Monthly Distribution of Crime Incidents")
    plt.xlabel("Month")
    plt.ylabel("Number of Incidents")
    plt.xticks(rotation=35)
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUTPUT_PATH / "crimes_by_month.png", dpi=150)
    plt.close()

    print("Monthly visualization created.")

    # ==========================================
    # 6. DISTRIBUTION BY HOUR
    # ==========================================

    hourly_data = (
        df.groupBy(hour("Date").alias("Hour"))
        .agg(count("*").alias("Total_Incidents"))
        .orderBy("Hour")
        .collect()
    )

    hours = [row["Hour"] for row in hourly_data]
    hourly_counts = [
        row["Total_Incidents"] for row in hourly_data
    ]

    plt.figure(figsize=(12, 6))
    plt.bar(hours, hourly_counts)
    plt.title("Distribution of Crime Incidents by Hour")
    plt.xlabel("Hour of Day")
    plt.ylabel("Number of Incidents")
    plt.xticks(range(24))
    plt.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUTPUT_PATH / "crimes_by_hour.png", dpi=150)
    plt.close()

    print("Hourly visualization created.")

    # ==========================================
    # 7. DISTRIBUTION BY DAY OF WEEK
    # ==========================================

    weekday_data = (
        df.groupBy(dayofweek("Date").alias("Day"))
        .agg(count("*").alias("Total_Incidents"))
        .orderBy("Day")
        .collect()
    )

    # Spark: Sunday = 1, Monday = 2, ..., Saturday = 7
    day_names = [
        "Sunday", "Monday", "Tuesday", "Wednesday",
        "Thursday", "Friday", "Saturday"
    ]

    weekday_counts = [0] * 7

    for row in weekday_data:
        weekday_counts[row["Day"] - 1] = row["Total_Incidents"]

    plt.figure(figsize=(10, 6))
    plt.bar(day_names, weekday_counts)
    plt.title("Distribution of Crime Incidents by Day of Week")
    plt.xlabel("Day of Week")
    plt.ylabel("Number of Incidents")
    plt.xticks(rotation=30)
    plt.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(OUTPUT_PATH / "crimes_by_weekday.png", dpi=150)
    plt.close()

    print("Weekday visualization created.")

    # ==========================================
    # 8. COPY OTHER EXISTING FIGURES
    # ==========================================

    existing_figures = [
        "top_crimes.png",
        "crimes_by_district.png",
        "arrest_analysis.png"
    ]

    for filename in existing_figures:

        source = RESULTS_PATH / filename
        destination = OUTPUT_PATH / filename

        if source.exists():
            shutil.copy2(source, destination)
            print(f"Copied existing figure: {filename}")
        else:
            print(f"Warning: {filename} was not found.")

    # ==========================================
    # 9. COMPLETION
    # ==========================================

    print("\n====================================")
    print("TASK 6 COMPLETED SUCCESSFULLY!")
    print("Figures saved in:", OUTPUT_PATH)
    print("====================================")

finally:
    spark.stop()
