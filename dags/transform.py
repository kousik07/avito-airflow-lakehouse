import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import count

spark = SparkSession.builder \
    .appName("AvitoPipeline") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.executor.memory", "2g") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

bronze_path = "/opt/airflow/bronze"
silver_path = "/opt/airflow/silver"
gold_path = "/opt/airflow/gold"


# SILVER TRANSFORMATION
def silver_transform():

    files = os.listdir(bronze_path)

    for file in files:

        if file.endswith(".tsv"):

            file_path = f"{bronze_path}/{file}"
            table_name = file.replace(".tsv","").lower()

            print(f"Processing {file}")

            df = spark.read \
                .option("delimiter","\t") \
                .option("header",True) \
                .csv(file_path)

            clean_df = df.dropDuplicates().dropna()

            clean_df.repartition(4).write \
                .mode("overwrite") \
                .parquet(f"{silver_path}/{table_name}")


# GOLD AGGREGATION
def gold_aggregation():

    ads = spark.read.parquet("/opt/airflow/silver/adsinfo")
    category = spark.read.parquet("/opt/airflow/silver/category")

    gold_df = ads.join(category, "categoryid")

    gold_df.groupBy("categoryid").count() \
        .repartition(2) \
        .write.mode("overwrite") \
        .parquet(f"{gold_path}/category_ads")