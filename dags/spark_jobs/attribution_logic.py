from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, sum as _sum, count, first, lit
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType
import sys

# MinIO Interop
MINIO_ENDPOINT = "http://minio:9000"
AWS_ACCESS_KEY = "minioadmin"
AWS_SECRET_KEY = "minioadmin"

def create_spark_session():
    return SparkSession.builder \
        .appName("AdTech_Attribution_Job") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

def run_attribution_job():
    spark = create_spark_session()
    
    # Schemas
    imp_schema = StructType() \
        .add("impression_id", StringType()) \
        .add("user_id", StringType()) \
        .add("ad_id", StringType()) \
        .add("campaign_id", StringType()) \
        .add("timestamp", StringType()) \
        .add("ip_address", StringType()) \
        .add("os", StringType()) \
        .add("device_type", StringType())
        
    conv_schema = StructType() \
        .add("conversion_id", StringType()) \
        .add("user_id", StringType()) \
        .add("amount", DoubleType()) \
        .add("timestamp", StringType())

    # Read Data from Raw
    print("Reading Impressions...")
    df_imp = spark.read.json("s3a://raw/impressions/*.json", schema=imp_schema)
    df_imp = df_imp.withColumn("imp_time", to_timestamp(col("timestamp")))
    
    print("Reading Conversions...")
    df_conv = spark.read.json("s3a://raw/conversions/*.json", schema=conv_schema)
    df_conv = df_conv.withColumn("conv_time", to_timestamp(col("timestamp")))

    # --- Transformation 1: Data Quality ---
    # Deduplicate impressions based on ID
    df_imp_clean = df_imp.dropDuplicates(["impression_id"])

    # --- Transformation 2: Attribution Logic (Last Touch) ---
    # We join on user_id and ensure impression_time < conversion_time
    # In a real scenario, we'd use a window function to find the *latest* impression before conversion.
    # For this simplified Spark job, we'll do a join and then select the latest.

    joined = df_conv.alias("c").join(
        df_imp_clean.alias("i"),
        (col("c.user_id") == col("i.user_id")) & (col("i.imp_time") < col("c.conv_time")),
        "inner"
    )

    # Find the most recent impression for each conversion
    # We can group by conversion_id and take the max imp_time
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, desc
    
    window_spec = Window.partitionBy("c.conversion_id").orderBy(desc("i.imp_time"))
    
    attributed = joined.withColumn("rn", row_number().over(window_spec)) \
                       .filter(col("rn") == 1) \
                       .select(
                           col("c.conversion_id"),
                           col("c.amount").alias("revenue"),
                           col("i.campaign_id"),
                           col("i.ad_id"),
                           col("i.os"),
                           col("i.device_type")
                       )

    # --- Transformation 3: Aggregation ---
    roi_report = attributed.groupBy("campaign_id").agg(
        _sum("revenue").alias("total_revenue"),
        count("conversion_id").alias("conversion_count")
    )
    
    
    # Write output to S3 (Data Lake)
    print("Writing processed data to S3...")
    roi_report.write.mode("overwrite").parquet("s3a://processed/campaign_roi_report")
    attributed.write.mode("overwrite").partitionBy("campaign_id").parquet("s3a://processed/attributed_conversions")

    # Write output to Postgres (Serving Layer for BI)
    # Properties for the JDBC connection
    # Note: In a real env, use secrets. For this demo, hardcoding is acceptable as it matches docker-compose/k8s envs.
    db_properties = {
        "user": "postgres",
        "password": "mysecretpassword",
        "driver": "org.postgresql.Driver"
    }
    
    # K8s service name will be 'postgres-bi', port 5432
    # Docker Compose service name would have to be mapped or we use conditional logic.
    # For this task, we'll assume the K8s service name 'postgres-bi'.
    jdbc_url = "jdbc:postgresql://postgres-bi:5432/bi_db"
    
    print("Writing processed data to Postgres...")
    try:
        roi_report.write \
            .mode("overwrite") \
            .jdbc(url=jdbc_url, table="public.campaign_roi", properties=db_properties)
    except Exception as e:
        print(f"Warning: Could not write to Postgres. Check driver availability and network. Error: {e}")

    print("Job Finished Successfully.")
    spark.stop()


if __name__ == "__main__":
    run_attribution_job()
