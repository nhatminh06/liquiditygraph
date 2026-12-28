import json
import os
import sys
from pathlib import Path


def s3a_options(env):
    """Return Spark Hadoop settings only when a complete MinIO credential set exists."""
    endpoint = env.get("LG_S3_ENDPOINT")
    access_key = env.get("LG_S3_ACCESS_KEY")
    secret_key = env.get("LG_S3_SECRET_KEY")
    if not any((endpoint, access_key, secret_key)):
        return {}
    if not all((endpoint, access_key, secret_key)):
        raise ValueError("incomplete S3A configuration")
    if not endpoint.startswith(("http://", "https://")):
        raise ValueError("S3A endpoint must use HTTP or HTTPS")
    return {
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": env.get("LG_S3_REGION", "us-east-1"),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(
            endpoint.startswith("https://")
        ).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.access.key": access_key,
        "spark.hadoop.fs.s3a.secret.key": secret_key,
        "spark.delta.logStore.s3a.impl": "io.delta.storage.S3SingleDriverLogStore",
    }


def main():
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
    builder = SparkSession.builder.appName("liquiditygraph-bounded-delta")
    for name, value in s3a_options(os.environ).items():
        builder = builder.config(name, value)
    spark = builder.getOrCreate()
    try:
        input_path = os.environ.get("LG_BATCH_INPUT", "/input/*.jsonl")
        output_path = os.environ.get("LG_BATCH_OUTPUT", "/data/" + sys.argv[1])
        result_path = os.environ.get(
            "LG_BATCH_RESULT_PATH", "/data/" + sys.argv[1] + "-result.json"
        )
        df = spark.read.schema(schema).json(input_path)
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
        df.write.format("delta").mode("errorifexists").save(output_path)
        read = spark.read.format("delta").load(output_path)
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
        Path(result_path).write_text(json.dumps(result, sort_keys=True))
        print("LG_BATCH_RESULT " + json.dumps(result, sort_keys=True), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
