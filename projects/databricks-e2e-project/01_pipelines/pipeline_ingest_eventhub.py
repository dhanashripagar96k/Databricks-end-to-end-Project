from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark import pipelines as dp

EH_NAMESPACE = spark.conf.get("eh.namespace")
EH_NAME      = spark.conf.get("eh.name")
EH_CONN_STR  = spark.conf.get("eh.connectionString")

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": f"{EH_NAMESPACE}.servicebus.windows.net:9093",
    "subscribe": EH_NAME,
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{EH_CONN_STR}";',
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "maxOffsetsPerTrigger": "50000",
    "failOnDataLoss": "false",
    "startingOffsets": "earliest",
}

@dp.table(name="orders", table_properties={"quality": "bronze"})
def orders():
    df_raw = (
        spark.readStream
        .format("kafka")
        .options(**KAFKA_OPTIONS)
        .load()
    )

    order_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("restaurant_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_type", StringType(), True),
        StructField("items", StringType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("payment_method", StringType(), True),
        StructField("order_status", StringType(), True),
    ])

    df_parsed = (
        df_raw
        .withColumn("value_str", col("value").cast("string"))
        .withColumn("data", from_json(col("value_str"), order_schema))
        .select("data.*")
        .withColumnRenamed("timestamp", "order_timestamp")
    )

    return df_parsed
