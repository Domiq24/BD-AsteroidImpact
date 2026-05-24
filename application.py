import requests
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType

KAFKA_TOPIC = 'impact_prediction'
SERVER = "localhost:9092"
PATH_IP = "/models/ip"
PATH_PS = "/models/ps"
IP_MAE = 0.7964122341145522
IP_RMSE = 1.0430064829735544
PS_MAE = 0.8286135448590145
PS_RMSE = 1.095526665071074

schema = StructType([
    StructField("time", StringType()),
    StructField("energy", FloatType()),
    StructField("moid", FloatType()),
    StructField("orbit_id", IntegerType()),
    StructField("e", FloatType()),
    StructField("n_imp", IntegerType()),
    StructField("h", FloatType()),
    StructField("condition_code", IntegerType()),
    StructField("ad", FloatType()),
])

def post_results(batch_df: DataFrame, batch_id):
    rows = batch_df.toPandas().to_dict(orient='records')
    data = {"data": rows}
    requests.post("http://localhost:8080/update", json=data)
    print(rows)

if __name__ == "__main__":

    session = SparkSession.builder \
        .master("local[*]") \
        .appName("Kafka Streaming") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0") \
        .getOrCreate()
#       .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0,org.slf4j:slf4j-api:2.0.7") \

    session.sparkContext.setLogLevel("WARN")

    ip_model = PipelineModel.load(PATH_IP)
    ps_model = PipelineModel.load(PATH_PS)

    kafka_df = session.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", SERVER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    parsed_df = kafka_df.selectExpr("CAST(value AS STRING) as json_string") \
        .select(F.from_json("json_string", schema).alias("data")) \
        .select("data.*")

    parsed_df = parsed_df.withColumn("energy_log", F.log10(F.col("energy") + 1e-5))
    parsed_df = parsed_df.withColumn("time", F.to_timestamp("time"))

    results_df = (ip_model.transform(parsed_df)
                  .withColumn("pred_ip", F.col("prediction"))
                  .withColumn("pred_ip_mae", F.col("pred_ip") + IP_MAE)
                  .withColumn("pred_ip_rmse", F.col("pred_ip") + IP_RMSE)
                 )
    results_df = results_df.drop("features", "features_scaled", "features_norm", "prediction")
    results_df = (ps_model.transform(results_df)
                  .withColumn("pred_ps", F.col("prediction"))
                  .withColumn("pred_ps_mae", F.col("pred_ps") + PS_MAE)
                  .withColumn("pred_ps_rmse", F.col("pred_ps") + PS_RMSE)
                 )
    results_df = results_df.select(
        F.col("time"),
        F.col("pred_ip"),
        F.col("pred_ip_mae"),
        F.col("pred_ip_rmse"),
        F.col("pred_ps"),
        F.col("pred_ps_mae"),
        F.col("pred_ps_rmse")
    )
    results_df = (results_df
                  .withColumn("pred_ip", F.pow(10, F.col("pred_ip")))
                  .withColumn("pred_ip_mae", F.pow(10, F.col("pred_ip_mae")))
                  .withColumn("pred_ip_rmse", F.pow(10, F.col("pred_ip_rmse")))
                 )

    results_df.groupBy(F.window("time", "30 seconds")).count()
    results_df = results_df.withColumn("time", F.unix_seconds(F.col("time")))

    query = (
        results_df.writeStream
            .format("console")
            .foreachBatch(post_results)
            .start()
    )

    query.awaitTermination()