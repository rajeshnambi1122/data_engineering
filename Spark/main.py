from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, count, round, desc

# ----------------------------
# 1. Start Spark Session
# ----------------------------
spark = SparkSession.builder \
    .appName("PySpark Cheatsheet - Myntra Sales") \
    .getOrCreate()

# ----------------------------
# 2. Load Dataset
# ----------------------------
df = spark.read.csv(r"C:\Users\nambi\Desktop\Data Engineering\Spark\myntra_sales_dataset.csv", header=True, inferSchema=True)

print("\n=== First 5 rows ===")
df.show(5, truncate=False)

print("\n=== Schema ===")
df.printSchema()

# ----------------------------
# 3. Basic Info
# ----------------------------
print("\n=== Number of Rows ===")
print(df.count())

print("\n=== Columns ===")
print(df.columns)

# ----------------------------
# 4. Select & Filter
# ----------------------------
print("\n=== Select brand_name, price, ratings ===")
df.select("brand_name", "price", "ratings").show(5)

print("\n=== Filter: Only Levis with rating >= 4 ===")
df.filter((col("brand_name") == "Levis") & (col("ratings") >= 4)).show()

# ----------------------------
# 5. Aggregations
# ----------------------------
print("\n=== Average Price per Brand ===")
df.groupBy("brand_name") \
  .agg(round(avg("price"), 2).alias("avg_price")) \
  .show()

print("\n=== Max Discount per Brand ===")
df.groupBy("brand_name") \
  .agg(max("discount_percent").alias("max_discount")) \
  .show()

# ----------------------------
# 6. Sorting
# ----------------------------
print("\n=== Top 5 Best Rated Pants ===")
df.orderBy(desc("ratings")).select("brand_name", "pants_description", "ratings").show(5, truncate=False)

print("\n=== Top 5 Most Rated Pants (number_of_ratings) ===")
df.orderBy(desc("number_of_ratings")).select("brand_name", "pants_description", "number_of_ratings").show(5, truncate=False)

# ----------------------------
# 7. SQL Style Queries
# ----------------------------
df.createOrReplaceTempView("pants")

print("\n=== SQL: Avg Rating by Brand ===")
spark.sql("""
    SELECT brand_name, ROUND(AVG(ratings),2) AS avg_rating, COUNT(*) AS total_items
    FROM pants
    GROUP BY brand_name
    ORDER BY avg_rating DESC
""").show()

# ----------------------------
# 8. Stop Session
# ----------------------------
spark.stop()
