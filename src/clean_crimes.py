
import csv
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, lower, trim
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, BooleanType
)

# 1. Explicit raw schema
columns = [
    "ID", "Case Number", "Date", "Block", "IUCR",
    "Primary Type", "Description", "Location Description",
    "Arrest", "Domestic", "Beat", "District", "Ward",
    "Community Area", "FBI Code", "X Coordinate",
    "Y Coordinate", "Year", "Updated On",
    "Latitude", "Longitude", "Location"
]

crime_schema = StructType([
    StructField(name, StringType(), True) for name in columns
])

# 2. Start Spark
spark = (
    SparkSession.builder
    .appName("CrimeDataCleaning")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 3. Load dataset
df = (
    spark.read
    .option("header", True)
    .schema(crime_schema)
    .csv("data/chicago_crimes.csv")
)

original_count = df.count()
print("Original records:", original_count)

# 4. Missing-value profile
print("\nMISSING VALUES")
for name in df.columns:
    missing = df.filter(
        col(name).isNull() | (trim(col(name)) == "")
    ).count()
    if missing > 0:
        print(name, ":", missing)

# 5. Duplicate ID check
duplicate_count = (
    df.groupBy("ID")
    .count()
    .filter(
        (col("count") > 1) &
        col("ID").isNotNull() &
        (col("ID") != "")
    )
    .count()
)
print("\nDuplicate IDs:", duplicate_count)

# 6. Convert columns to appropriate types
df_clean = (
    df
    .withColumn(
        "Date",
        to_timestamp(col("Date"), "MM/dd/yyyy hh:mm:ss a")
    )
    .withColumn("Year", col("Year").cast(IntegerType()))
    .withColumn("District", col("District").cast(IntegerType()))
    .withColumn("Beat", col("Beat").cast(IntegerType()))
    .withColumn("Ward", col("Ward").cast(IntegerType()))
    .withColumn("Community Area", col("Community Area").cast(IntegerType()))
    .withColumn("X Coordinate", col("X Coordinate").cast(DoubleType()))
    .withColumn("Y Coordinate", col("Y Coordinate").cast(DoubleType()))
    .withColumn("Latitude", col("Latitude").cast(DoubleType()))
    .withColumn("Longitude", col("Longitude").cast(DoubleType()))
    .withColumn("Arrest", lower(trim(col("Arrest"))).cast(BooleanType()))
    .withColumn("Domestic", lower(trim(col("Domestic"))).cast(BooleanType()))
)

# 7. Validate dates
invalid_dates = df_clean.filter(col("Date").isNull()).count()

outside_period = df_clean.filter(
    (col("Date") < "2021-01-01") |
    (col("Date") >= "2026-01-01") |
    col("Date").isNull()
).count()

print("\nDATE VALIDATION")
print("Invalid dates:", invalid_dates)
print("Outside selected period:", outside_period)

# 8. Display converted schema
print("\nCONVERTED DATA TYPES")
df_clean.printSchema()

# 9. Verify converted values
df_clean.select(
    "Date", "Year", "District", "Arrest",
    "Domestic", "Latitude", "Longitude"
).show(5, truncate=False)

# 10. Export cleaned CSV
os.makedirs("results", exist_ok=True)
output_path = os.path.abspath("results/cleaned_crimes.csv")

with open(output_path, "w", newline="", encoding="utf-8") as file:
    writer = csv.writer(file)
    writer.writerow(df_clean.columns)

    for row in df_clean.toLocalIterator():
        writer.writerow(row)

print("\nFINAL SUMMARY")
print("Original records:", original_count)
print("Final records:", df_clean.count())
print("Columns:", len(df_clean.columns))
print("Duplicate IDs:", duplicate_count)
print("Invalid dates:", invalid_dates)
print("Outside period:", outside_period)
print("Saved:", output_path)

spark.stop()
print("\nCleaning process completed successfully!")
