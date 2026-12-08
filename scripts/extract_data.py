
import os
import argparse
import logging
from pathlib import Path

from pyspark.sql import SparkSession


BASE_DIR = Path(__file__).resolve().parent.parent
parser = argparse.ArgumentParser()

parser.add_argument("--batch-date", required=True)

args = parser.parse_args()

RAW_DIR = BASE_DIR / "data" / "raw" / args.batch_date


TABLES = ["customers", "products", "orders"]


def create_spark():
    return (
        SparkSession.builder
        .appName("PostgreSQL-Data-Extraction")
        .getOrCreate()
    )


def read_table(spark, table):

    jdbc_url = (
        f"jdbc:postgresql://"
        f"{os.environ['DB_HOST']}:"
        f"{os.environ['DB_PORT']}/"
        f"{os.environ['DB_NAME']}"
    )

    return (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", f"public.{table}")
        .option("user", os.environ["DB_USER"])
        .option("password", os.environ["DB_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .load()
    )


def write_parquet(df, table):

    output_path = RAW_DIR / table

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    logging.info(
        "Parquet written: %s", output_path
    )


def extract_table(spark, table):

    logging.info("Extracting table: %s", table)

    df = read_table(spark, table)

    df.printSchema()

    write_parquet(df, table)

    saved_df = spark.read.parquet(
        str(RAW_DIR / table)
    )

    logging.info(
        "Table: %s | Saved records: %s",
        table,
        saved_df.count()
    )


def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    spark = None

    try:
        RAW_DIR.mkdir(parents=True, exist_ok=True)

        spark = create_spark()
        spark.sparkContext.setLogLevel("WARN")

        for table in TABLES:
            extract_table(spark, table)

        logging.info("All tables extracted successfully")

    except Exception:
        logging.exception("Data extraction failed")
        raise

    finally:
        if spark is not None:
            spark.stop()
            logging.info("Spark session stopped")


if __name__ == "__main__":
    main()
