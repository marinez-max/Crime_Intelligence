import builtins
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, desc, month, hour,
    to_timestamp, dayofweek, when, round
)

# =====================================================
# 1. START SPARK
# =====================================================

spark = SparkSession.builder \
    .appName("Crime Intelligence Analysis") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# =====================================================
# 2. LOAD CLEANED DATASET
# =====================================================

df = spark.read.parquet("results/cleaned_crimes.parquet")

# Convert Date from string to timestamp
df = df.withColumn(
    "Date",
    to_timestamp(col("Date"), "yyyy-MM-dd HH:mm:ss")
)

total_records = df.count()

print("\nTOTAL RECORDS:", total_records)
print("TOTAL COLUMNS:", len(df.columns))

# =====================================================
# TASK 1 - INITIAL DATA ANALYSIS
# =====================================================

# 1. Top 10 crime types
print("\n1. TOP 10 MOST COMMON CRIMES")

df.groupBy("Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10, truncate=False)


# 2. Crimes by year
print("\n2. CRIMES BY YEAR")

df.groupBy("Year") \
    .agg(count("*").alias("Total")) \
    .orderBy("Year") \
    .show()


# 3. Top 10 districts
print("\n3. TOP 10 DISTRICTS")

df.groupBy("District") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10)


# 4. Arrest analysis
print("\n4. ARREST ANALYSIS")

df.groupBy("Arrest") \
    .agg(count("*").alias("Total")) \
    .show()


# 5. Crimes by month
print("\n5. CRIMES BY MONTH")

df.groupBy(
    month(col("Date")).alias("Month")
).agg(
    count("*").alias("Total")
).orderBy("Month").show()


# =====================================================
# TASK 2 - DATA FILTERING AND EXPLORATION
# =====================================================

# Q1. Theft incidents
print("\nTASK 2 - Q1: THEFT INCIDENTS")

theft = df.filter(col("Primary Type") == "THEFT")

print("Total theft incidents:", theft.count())

theft.select(
    "ID", "Date", "Primary Type",
    "Description", "District"
).show(10, truncate=False)


# Q2. Battery incidents in 2025
print("\nTASK 2 - Q2: BATTERY IN 2025")

battery_2025 = df.filter(
    (col("Primary Type") == "BATTERY") &
    (col("Year") == 2025)
)

print("Total battery incidents in 2025:", battery_2025.count())


# Q3. Incidents in District 8
print("\nTASK 2 - Q3: DISTRICT 8")

district_8 = df.filter(col("District") == 8)

print("Total incidents in District 8:", district_8.count())

district_8.groupBy("Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10, truncate=False)


# Q4. Daytime incidents: 08:00 to 16:59
print("\nTASK 2 - Q4: DAYTIME INCIDENTS")

daytime = df.filter(
    (hour(col("Date")) >= 8) &
    (hour(col("Date")) < 17)
)

print("Total daytime incidents:", daytime.count())

daytime.groupBy(
    hour(col("Date")).alias("Hour")
).agg(
    count("*").alias("Total")
).orderBy("Hour").show()


# Q5. Incidents with an arrest
print("\nTASK 2 - Q5: ARREST ANALYSIS")

arrests = df.filter(col("Arrest") == True)

print("Total incidents with an arrest:", arrests.count())

arrests.groupBy("Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10, truncate=False)


# Q6. Weekdays versus weekends
print("\nTASK 2 - Q6: WEEKDAYS VS WEEKENDS")

weekend_analysis = df.withColumn(
    "Day Type",
    when(dayofweek(col("Date")).isin(1, 7), "Weekend")
    .otherwise("Weekday")
)

weekend_analysis.groupBy("Day Type") \
    .agg(count("*").alias("Total")) \
    .show()


# Q7. Nighttime incidents: 22:00 to 05:59
print("\nTASK 2 - Q7: NIGHTTIME INCIDENTS")

night_crimes = df.filter(
    (hour(col("Date")) >= 22) |
    (hour(col("Date")) < 6)
)

print("Total nighttime incidents:", night_crimes.count())

night_crimes.groupBy("Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10, truncate=False)


# Q8. Compare crime categories in 2021 and 2025
print("\nTASK 2 - Q8: COMPARISON BETWEEN 2021 AND 2025")

selected_years = df.filter(col("Year").isin(2021, 2025))

selected_years.groupBy("Year", "Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy("Year", desc("Total")) \
    .show(60, truncate=False)


# Q9. Records with missing geographical coordinates
print("\nTASK 2 - Q9: MISSING COORDINATES")

missing_coordinates = df.filter(
    col("Latitude").isNull() |
    col("Longitude").isNull()
)

missing_count = missing_coordinates.count()

print("Records with missing coordinates:", missing_count)

print(
    "Percentage with missing coordinates:",
    builtins.round((missing_count / total_records) * 100, 2),
    "%"
)


# Q10. Geographically unusual records
print("\nTASK 2 - Q10: GEOGRAPHIC VALIDATION")

# Approximate Chicago boundaries
unusual_locations = df.filter(
    col("Latitude").isNotNull() &
    col("Longitude").isNotNull() &
    (
        (~col("Latitude").between(41.6, 42.1)) |
        (~col("Longitude").between(-88.0, -87.4))
    )
)

print(
    "Records outside approximate Chicago boundaries:",
    unusual_locations.count()
)

unusual_locations.select(
    "ID", "Date", "Primary Type",
    "Latitude", "Longitude"
).show(20, truncate=False)


# =====================================================
# EXTREME CASES - TOP 20 BLOCKS
# =====================================================

print("\nTOP 20 BLOCKS BY RECORDED INCIDENT COUNT")

df.filter(
    col("Block").isNotNull()
).groupBy("Block") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(20, truncate=False)


# =====================================================
# COMPARISON BETWEEN TWO PERIODS
# =====================================================

print("\nCOMPARISON BETWEEN 2021-2022 AND 2024-2025")

period_comparison = df.withColumn(
    "Period",
    when(
        col("Year").isin(2021, 2022),
        "2021-2022"
    ).when(
        col("Year").isin(2024, 2025),
        "2024-2025"
    )
)

# Total records in each period
print("\nTOTAL INCIDENTS BY PERIOD")

period_comparison.filter(
    col("Period").isNotNull()
).groupBy("Period") \
    .agg(count("*").alias("Total")) \
    .orderBy("Period") \
    .show()


# Top 10 categories in the first period
print("\nTOP 10 CRIME TYPES: 2021-2022")

period_comparison.filter(
    col("Period") == "2021-2022"
).groupBy("Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10, truncate=False)


# Top 10 categories in the second period
print("\nTOP 10 CRIME TYPES: 2024-2025")

period_comparison.filter(
    col("Period") == "2024-2025"
).groupBy("Primary Type") \
    .agg(count("*").alias("Total")) \
    .orderBy(desc("Total")) \
    .show(10, truncate=False)


# =====================================================
# FINISH
# =====================================================

print("\nTASK 1 AND TASK 2 ANALYSES COMPLETED!")

spark.stop()
