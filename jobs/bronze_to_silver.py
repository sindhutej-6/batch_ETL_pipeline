import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import to_date, substring

def run_job(execution_date):
    print(f"Running Bronze to Silver for date: {execution_date}")
    
    spark = SparkSession.builder \
        .appName("BronzeToSilver") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()
        
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("price", DoubleType(), True)
    ])
    
    # Read Bronze
    input_path = f"s3a://bronze/events_{execution_date}.json"
    try:
        df = spark.read.schema(schema).json(input_path)
    except Exception as e:
        print(f"Error reading input path {input_path}: {e}")
        spark.stop()
        return

    # Transformations
    # Convert timestamp to date safely by extracting the first 10 chars (YYYY-MM-DD)
    clean_df = df.withColumn("event_date", to_date(substring(df.timestamp, 1, 10), "yyyy-MM-dd"))
    
    # Filter bad data
    clean_df = clean_df.filter(clean_df.user_id.isNotNull() & (clean_df.price >= 0))
    
    output_path = "s3a://silver/events_data/"
    
    # Write to Silver
    clean_df.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(output_path)
        
    print(f"Successfully processed Bronze data for {execution_date} and wrote to {output_path}")
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--execution-date":
        exec_date = sys.argv[2]
        run_job(exec_date)
    else:
        print("Usage: python bronze_to_silver.py --execution-date <date>")
        sys.exit(1)
