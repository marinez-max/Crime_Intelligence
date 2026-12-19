
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc

# 1. Start Spark
spark = SparkSession.builder \
    .appName("Crime Intelligence - Task 5 SQL") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Load enriched crime dataset
crimes = spark.read.parquet("results/cleaned_crimes.parquet")

# Register SQL table
crimes.createOrReplaceTempView("crimes")

print("\nTOTAL RECORDS:", crimes.count())

# --------------------------------------------------
# QUERY 1: TOP 10 DISTRICTS
# --------------------------------------------------

print("\nQUERY 1 - TOP 10 DISTRICTS")

query1 = spark.sql("""
    SELECT
        District,
        COUNT(*) AS Total_Incidents
    FROM crimes
    WHERE District IS NOT NULL
    GROUP BY District
    ORDER BY Total_Incidents DESC
    LIMIT 10
""")

query1.show(truncate=False)

# --------------------------------------------------
# QUERY 2: TOP 5 CRIME CATEGORIES PER DISTRICT
# Minimum 1000 incidents per category and district
# --------------------------------------------------

print("\nQUERY 2 - TOP CRIME CATEGORIES PER DISTRICT")

query2 = spark.sql("""
    WITH CrimeCounts AS (
        SELECT
            District,
            `Primary Type` AS Crime_Category,
            COUNT(*) AS Total_Incidents
        FROM crimes
        WHERE District IS NOT NULL
        GROUP BY District, `Primary Type`
        HAVING COUNT(*) >= 1000
    ),
    RankedCrimes AS (
        SELECT
            District,
            Crime_Category,
            Total_Incidents,
            ROW_NUMBER() OVER (
                PARTITION BY District
                ORDER BY Total_Incidents DESC
            ) AS Crime_Rank
        FROM CrimeCounts
    )
    SELECT
        District,
        Crime_Category,
        Total_Incidents,
        Crime_Rank
    FROM RankedCrimes
    WHERE Crime_Rank <= 5
    ORDER BY District, Crime_Rank
""")

query2.show(100, truncate=False)

# --------------------------------------------------
# QUERY 3: COMPARE TWO PERIODS BY DISTRICT
# --------------------------------------------------

print("\nQUERY 3 - DISTRICT COMPARISON")

query3 = spark.sql("""
    WITH PeriodCounts AS (
        SELECT
            District,
            CASE
                WHEN Year IN (2021, 2022) THEN '2021-2022'
                WHEN Year IN (2024, 2025) THEN '2024-2025'
            END AS Period,
            COUNT(*) AS Total_Incidents
        FROM crimes
        WHERE Year IN (2021, 2022, 2024, 2025)
          AND District IS NOT NULL
        GROUP BY District,
            CASE
                WHEN Year IN (2021, 2022) THEN '2021-2022'
                WHEN Year IN (2024, 2025) THEN '2024-2025'
            END
    )
    SELECT
        District,
        SUM(CASE WHEN Period = '2021-2022'
            THEN Total_Incidents ELSE 0 END) AS Incidents_2021_2022,
        SUM(CASE WHEN Period = '2024-2025'
            THEN Total_Incidents ELSE 0 END) AS Incidents_2024_2025,
        SUM(CASE WHEN Period = '2024-2025'
            THEN Total_Incidents ELSE 0 END)
        -
        SUM(CASE WHEN Period = '2021-2022'
            THEN Total_Incidents ELSE 0 END) AS Difference
    FROM PeriodCounts
    GROUP BY District
    HAVING SUM(CASE WHEN Period = '2021-2022'
        THEN Total_Incidents ELSE 0 END) >= 1000
       AND SUM(CASE WHEN Period = '2024-2025'
        THEN Total_Incidents ELSE 0 END) >= 1000
    ORDER BY Difference DESC
""")

query3.show(30, truncate=False)

# --------------------------------------------------
# DATAFRAME API COMPARISON WITH QUERY 1
# --------------------------------------------------

print("\nDATAFRAME API - TOP 10 DISTRICTS")

dataframe_result = crimes.filter(
    col("District").isNotNull()
).groupBy("District").agg(
    count("*").alias("Total_Incidents")
).orderBy(desc("Total_Incidents")).limit(10)

dataframe_result.show(truncate=False)

print("\nTASK 5 SQL ANALYSIS COMPLETED!")

spark.stop()
