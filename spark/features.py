"""Phase 1 cleaning and feature engineering, written once for Spark.

The training job and the streaming job both call `prepare_features`, so the
model sees exactly the same features at training time and in real time.
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.simulator import SENSOR_COLUMNS

# Same feature list as Phase 1 (section 3).
FEATURES = [*SENSOR_COLUMNS, "temperature_above_reference_c"]

# Schema of one Kafka message (JSON) sent by the producer.
MESSAGE_SCHEMA = T.StructType([
    T.StructField("message_id", T.StringType()),
    T.StructField("reading_id", T.LongType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("group_id", T.IntegerType()),
    *[T.StructField(name, T.DoubleType()) for name in SENSOR_COLUMNS],
    T.StructField("label", T.IntegerType()),
])


def prepare_features(df):
    """Phase 1 rules: negative vibration is invalid (set to null), add the
    observation hour and the load-adjusted temperature feature
    (observed temperature minus 45 °C + 0.25 °C per % load)."""
    return (df
            .withColumn("vibration_mm_s",
                        F.when(F.col("vibration_mm_s") >= 0, F.col("vibration_mm_s")))
            .withColumn("hour", F.hour("event_time"))
            .withColumn("temperature_above_reference_c",
                        F.col("temperature_c") - (45 + 0.25 * F.col("load_pct"))))
