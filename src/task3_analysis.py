
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, desc, dayofweek, month, year,
    sum as spark_sum, round as spark_round
)

# 1. Start Spark
spark = SparkSession.builder \
    .appName("Crime Intelligence - Task 3") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Load cleaned dataset
df = spark.read.parquet("results/cleaned_crimes.parquet")

total_records = df.count()

print("\nTOTAL RECORDS:", total_records)

# Function to calculate count and percentage
def calculate_distribution(data, column, title):
    print("\n" + title)

    result = data.groupBy(column) \
        .agg(count("*").alias("Total")) \
        .withColumn(
            "Percentage",
            spark_round(col("Total") / total_records * 100, 2)
        ) \
        .orderBy(desc("Total"))

    result.show(30, truncate=False)

    return result

# 3. Crime distribution by category
category_stats = calculate_distribution(
    df, "Primary Type", "CRIMES BY CATEGORY"
)

# 4. Crime distribution by district
district_stats = calculate_distribution(
    df, "District", "CRIMES BY DISTRICT"
)

# 5. Crime distribution by year
year_stats = calculate_distribution(
    df, "Year", "CRIMES BY YEAR"
)

# 6. Crime distribution by month
df_month = df.withColumn("Month", month(col("Date")))

month_stats = calculate_distribution(
    df_month, "Month", "CRIMES BY MONTH"
)

# 7. Crime distribution by day of week
df_weekday = df.withColumn(
    "Day_Number",
    dayofweek(col("Date"))
)

weekday_stats = df_weekday.groupBy("Day_Number") \
    .agg(count("*").alias("Total")) \
    .withColumn(
        "Percentage",
        spark_round(col("Total") / total_records * 100, 2)
    ) \
    .orderBy("Day_Number")

print("\nCRIMES BY DAY OF WEEK")
weekday_stats.show(7, truncate=False)

# 8. Overall indicators
print("\nOVERALL INDICATORS")

arrest_count = df.filter(col("Arrest") == True).count()
domestic_count = df.filter(col("Domestic") == True).count()

print("Total incidents:", total_records)
print(
    "Arrest percentage:",
    round(arrest_count / total_records * 100, 2), "%"
)
print(
    "Domestic incidents percentage:",
    round(domestic_count / total_records * 100, 2), "%"
)

# 9. Save summary tables
category_stats.toPandas().to_csv(
    "results/task3_by_category.csv", index=False
)

district_stats.toPandas().to_csv(
    "results/task3_by_district.csv", index=False
)

year_stats.toPandas().to_csv(
    "results/task3_by_year.csv", index=False
)

month_stats.toPandas().to_csv(
    "results/task3_by_month.csv", index=False
)

weekday_stats.toPandas().to_csv(
    "results/task3_by_weekday.csv", index=False
)

print("\nTASK 3 ANALYSIS COMPLETED SUCCESSFULLY!")

spark.stop()
