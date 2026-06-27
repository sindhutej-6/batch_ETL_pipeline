from pyspark.sql import SparkSession
from pyspark.sql.functions import to_date
import sys

spark = SparkSession.builder.appName("test").getOrCreate()
data = [("2023-10-20T14:30:00Z",)]
df = spark.createDataFrame(data, ["timestamp"])
df = df.withColumn("event_date", to_date(df.timestamp))
df.show()
spark.stop()
