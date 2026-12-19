
from pyspark.sql import SparkSession

# 1. Start Spark
spark = SparkSession.builder \
    .appName("ChicagoCrimeIntelligence") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Load the CSV dataset
file_path = "data/chicago_crimes.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(file_path)

# 3. Display dataset information
print("\n===== DATASET COLUMNS =====")
print(df.columns)

print("\n===== DATASET STRUCTURE =====")
df.printSchema()

# 4. Count actual records
print("\n===== TOTAL NUMBER OF RECORDS =====")
print("Total records:", df.count())

# 5. Display first 10 records
print("\n===== FIRST 10 RECORDS =====")
df.show(10, truncate=False)

spark.stop()
