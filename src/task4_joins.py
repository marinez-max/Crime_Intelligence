
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc

# 1. Start Spark
spark = SparkSession.builder \
    .appName("Crime Intelligence - Task 4 Joins") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Load the cleaned crime dataset
crimes = spark.read.parquet("results/cleaned_crimes.parquet")

# 3. Load reference datasets
districts = spark.read.option("header", True) \
    .option("inferSchema", False) \
    .csv("data/reference/police_districts.csv")

communities = spark.read.option("header", True) \
    .option("inferSchema", False) \
    .csv("data/reference/community_areas.csv")

# Clean possible spaces or UTF-8 BOM in column names
districts = districts.toDF(
    *[c.replace("\ufeff", "").strip() for c in districts.columns]
)

communities = communities.toDF(
    *[c.replace("\ufeff", "").strip() for c in communities.columns]
)

print("\nREFERENCE DATASET SCHEMAS")
districts.printSchema()
communities.printSchema()

# 4. Prepare district reference table
district_ref = districts.select(
    col("DIST_NUM").cast("int").alias("District"),
    col("DIST_LABEL").alias("District Name")
).filter(col("District").isNotNull()) \
 .dropDuplicates(["District"])

# 5. Prepare community reference table
community_ref = communities.select(
    col("AREA_NUMBE").cast("int").alias("Community Area"),
    col("COMMUNITY").alias("Community Area Name")
).filter(col("Community Area").isNotNull()) \
 .dropDuplicates(["Community Area"])

print("\nDISTRICT REFERENCE COUNT:", district_ref.count())
print("COMMUNITY REFERENCE COUNT:", community_ref.count())

# 6. Join crimes with district names
district_join = crimes.join(
    district_ref,
    on="District",
    how="left"
)

print("\nDISTRICT JOIN RESULTS")
print("Original records:", crimes.count())
print("Joined records:", district_join.count())

# 7. Join crimes with community area names
enriched_df = district_join.join(
    community_ref,
    on="Community Area",
    how="left"
)

print("\nCOMMUNITY AREA JOIN RESULTS")
print("Final joined records:", enriched_df.count())

# 8. Check unmatched district codes
unmatched_districts = enriched_df.filter(
    col("District").isNotNull() &
    col("District Name").isNull()
)

print("\nUNMATCHED DISTRICT RECORDS:",
      unmatched_districts.count())

print("UNMATCHED DISTRICT CODES:")
unmatched_districts.select("District") \
    .distinct().orderBy("District") \
    .show(50, truncate=False)

# 9. Check unmatched community area codes
unmatched_communities = enriched_df.filter(
    col("Community Area").isNotNull() &
    col("Community Area Name").isNull()
)

print("\nUNMATCHED COMMUNITY AREA RECORDS:",
      unmatched_communities.count())

print("UNMATCHED COMMUNITY AREA CODES:")
unmatched_communities.select("Community Area") \
    .distinct().orderBy("Community Area") \
    .show(100, truncate=False)

# 10. Show enriched sample
print("\nENRICHED DATA SAMPLE")

enriched_df.select(
    "ID",
    "Date",
    "Primary Type",
    "District",
    "District Name",
    "Community Area",
    "Community Area Name"
).show(10, truncate=False)

# 11. Crime distribution by district name
district_summary = enriched_df.groupBy(
    "District", "District Name"
).agg(
    count("*").alias("Total Incidents")
).orderBy(desc("Total Incidents"))

print("\nCRIMES BY DISTRICT NAME")
district_summary.show(30, truncate=False)

# 12. Crime distribution by community area
community_summary = enriched_df.groupBy(
    "Community Area", "Community Area Name"
).agg(
    count("*").alias("Total Incidents")
).orderBy(desc("Total Incidents"))

print("\nCRIMES BY COMMUNITY AREA")
community_summary.show(30, truncate=False)

# 13. Save small summary tables
district_summary.toPandas().to_csv(
    "results/task4_district_summary.csv",
    index=False
)

community_summary.toPandas().to_csv(
    "results/task4_community_summary.csv",
    index=False
)

print("\nTASK 4 JOINS COMPLETED SUCCESSFULLY!")

spark.stop()
