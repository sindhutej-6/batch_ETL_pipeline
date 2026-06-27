import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def run_job(execution_date):
    print(f"Running Silver to Gold for date: {execution_date}")
    
    spark = SparkSession.builder \
        .appName("SilverToGold") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()
        
    # Read Silver
    input_path = f"s3a://silver/events_data/event_date={execution_date}"
    try:
        df = spark.read.parquet(input_path)
    except Exception as e:
        print(f"Error reading input path {input_path}: {e}")
        spark.stop()
        return

    # Transformations
    agg_df = df.groupBy("event_type").agg(
        F.count("*").alias("count"),
        F.sum("price").alias("sum_revenue"),
        F.avg("price").alias("avg_revenue")
    )
    
    # We partition by event_date again when writing to Gold
    # Since we loaded just the one partition, the event_date column isn't present in the DF
    # We can add it back as a literal
    agg_df = agg_df.withColumn("event_date", F.lit(execution_date).cast("date"))
    
    output_path = "s3a://gold/daily_business_metrics/"
    
    # Write to Gold
    agg_df.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(output_path)
        
    print(f"Successfully processed Silver data for {execution_date} and wrote to {output_path}")
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--execution-date":
        exec_date = sys.argv[2]
        run_job(exec_date)
    else:
        print("Usage: python silver_to_gold.py --execution-date <date>")
        sys.exit(1)
