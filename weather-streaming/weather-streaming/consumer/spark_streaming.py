from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, IntegerType

from processor import check_conditions
from alerts.alert import send_alert


# 1. Initialize Spark
spark = SparkSession.builder.appName("WeatherAlertSystem").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2. Schema for JSON data
schema = StructType([
    StructField("city", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("wind_speed", DoubleType(), True),
])

# 3. Read streaming data (socket example)
df = spark.readStream \
          .format("socket") \
          .option("host", "localhost") \
          .option("port", 9999) \
          .load()

# 4. Convert JSON string to columns
weather_df = df.select(from_json(col("value"), schema).alias("data")).select("data.*")

# 5. Process each row and trigger alert
def alert_function(row):
    record = row.asDict()
    conditions = check_conditions(record)

    for alert in conditions:
        send_alert(f"{alert} | City: {record['city']} | Temp: {record['temperature']}°C")


query = weather_df.writeStream \
    .foreach(alert_function) \
    .start()

query.awaitTermination()
