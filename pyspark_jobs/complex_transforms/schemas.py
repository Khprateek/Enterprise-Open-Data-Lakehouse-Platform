from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

SALES_RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("revenue", DoubleType(), True),
        StructField("units_sold", LongType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

INVENTORY_RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("quantity_change", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)
