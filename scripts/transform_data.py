
import argparse
import logging
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parent.parent

parser = argparse.ArgumentParser()

parser.add_argument("--batch-date", required=True)

parser.add_argument(
        "--hold-seconds",
        type=int,
        default=0
)

args = parser.parse_args()

RAW_DIR = BASE_DIR / "data" / "raw" / args.batch_date

PROCESSED_DIR = BASE_DIR / "data" / "processed" / args.batch_date

def create_spark():

    return (
        SparkSession.builder
        .appName("Sales-Data-Transformation")
        .getOrCreate()
    )


def write_output(df, name):

    output_path = PROCESSED_DIR / name

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    logging.info("Output saved: %s", output_path)


def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    spark = None
    enriched = None

    try:

        spark = create_spark()

        spark.sparkContext.setLogLevel("WARN")

        if args.hold_seconds > 0:

                logging.info(
                        "Holding Spark application for %s seconds",
                        args.hold_seconds
                )
                time.sleep(args.hold_seconds)

        # Step 1: Read raw datasets

        customers = spark.read.parquet(
            str(RAW_DIR / "customers")
        )

        products = spark.read.parquet(
            str(RAW_DIR / "products")
        )

        orders = spark.read.parquet(
            str(RAW_DIR / "orders")
        )

        order_count = orders.count()

        logging.info("Source orders: %s", order_count)

        # Step 2: Join and enrich orders

        enriched = (
            orders
            .join(customers, "customer_id", "inner")
            .join(products, "product_id", "inner")
            .withColumn(
                "revenue",
                F.col("quantity") * F.col("price")
            )
            .withColumn(
                "order_month",
                F.date_format("order_date", "yyyy-MM")
            )
            .cache()
        )

        # Step 3: Validate joined data

        joined_count = enriched.count()

        if joined_count != order_count:

            raise ValueError(
                f"Record count mismatch: "
                f"{order_count} != {joined_count}"
            )

        logging.info(
            "Joined records validated: %s",
            joined_count
        )

        # Step 4: City-wise sales

        city_sales = enriched.groupBy("city").agg(
            F.count("*").alias("total_orders"),
            F.sum("quantity").alias("units_sold"),
            F.sum("revenue").alias("total_revenue")
        )

        # Step 5: Category-wise sales

        category_sales = enriched.groupBy("category").agg(
            F.count("*").alias("total_orders"),
            F.sum("quantity").alias("units_sold"),
            F.sum("revenue").alias("total_revenue")
        )

        # Step 6: Monthly sales

        monthly_sales = enriched.groupBy("order_month").agg(
            F.count("*").alias("total_orders"),
            F.sum("quantity").alias("units_sold"),
            F.sum("revenue").alias("total_revenue")
        )

        # Step 7: Product-wise sales

        product_sales = enriched.groupBy(
            "product_id",
            "product_name"
        ).agg(
            F.sum("quantity").alias("units_sold"),
            F.sum("revenue").alias("total_revenue")
        )

        # Step 8: Overall summary

        sales_summary = enriched.agg(
            F.count("*").alias("total_orders"),
            F.countDistinct("customer_id").alias(
                "unique_customers"
            ),
            F.sum("quantity").alias("total_units"),
            F.sum("revenue").alias("total_revenue"),
            F.round(
                F.avg("revenue"), 2
            ).alias("average_order_value")
        )

        # Step 9: Display results

        print("\nCITY-WISE SALES")

        city_sales.orderBy(
            F.desc("total_revenue")
        ).show(truncate=False)

        print("\nCATEGORY-WISE SALES")

        category_sales.orderBy(
            F.desc("total_revenue")
        ).show(truncate=False)

        print("\nMONTHLY SALES")

        monthly_sales.orderBy(
            "order_month"
        ).show(truncate=False)

        print("\nTOP 10 PRODUCTS BY REVENUE")

        product_sales.orderBy(
            F.desc("total_revenue")
        ).show(10, truncate=False)

        print("\nOVERALL SALES SUMMARY")

        sales_summary.show(truncate=False)

        # Step 10: Save processed datasets

        outputs = {
            "enriched_orders": enriched,
            "city_sales": city_sales,
            "category_sales": category_sales,
            "monthly_sales": monthly_sales,
            "product_sales": product_sales,
            "sales_summary": sales_summary
        }

        for name, df in outputs.items():

            write_output(df, name)

        logging.info(
            "All transformations completed successfully"
        )

    except Exception:

        logging.exception("Transformation failed")

        raise

    finally:

        if enriched is not None:

            enriched.unpersist()

        if spark is not None:

            spark.stop()

            logging.info("Spark session stopped")


if __name__ == "__main__":

    main()
