import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

schema = T.StructType(
    [
        T.StructField(n, t, False)
        for n, t in [
            ("amount", T.LongType()),
            ("category", T.StringType()),
            ("currency", T.StringType()),
            ("event_id", T.StringType()),
            ("outcome", T.StringType()),
            ("receiver", T.StringType()),
            ("scenario", T.StringType()),
            ("schema_version", T.IntegerType()),
            ("sender", T.StringType()),
            ("timestamp", T.StringType()),
        ]
    ]
)
spark = SparkSession.builder.appName("liquiditygraph-bounded-delta").getOrCreate()
try:
    df = spark.read.schema(schema).json("/input/*.jsonl")
    metrics = (
        df.agg(
            F.count("*").alias("records"),
            F.countDistinct("event_id").alias("unique_ids"),
            F.sum("amount").alias("amount_total"),
        )
        .first()
        .asDict()
    )
    assert metrics["records"] == metrics["unique_ids"] and metrics["records"] > 0
    df.write.format("delta").mode("errorifexists").save("/data/" + sys.argv[1])
    read = spark.read.format("delta").load("/data/" + sys.argv[1])
    assert (
        read.schema == df.schema
        or read.schema.simpleString() == df.schema.simpleString()
    )
    back = (
        read.agg(
            F.count("*").alias("records"),
            F.countDistinct("event_id").alias("unique_ids"),
            F.sum("amount").alias("amount_total"),
        )
        .first()
        .asDict()
    )
    assert back == metrics
    result = {
        "status": "PASS",
        "input": metrics,
        "delta_readback": back,
        "schema": read.schema.jsonValue(),
        "spark_version": spark.version,
        "table": sys.argv[1],
    }
    Path("/data/" + sys.argv[1] + "-result.json").write_text(
        json.dumps(result, sort_keys=True)
    )
    print("LG_BATCH_RESULT " + json.dumps(result, sort_keys=True), flush=True)
finally:
    spark.stop()
