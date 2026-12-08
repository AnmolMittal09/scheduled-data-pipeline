
import os
import logging
import random
from datetime import date, timedelta
from decimal import Decimal
import psycopg2
from psycopg2.extras import execute_values


def connect_db():
    return psycopg2.connect(
        host=os.environ["DB_HOST"],
        port=os.environ["DB_PORT"],
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        connect_timeout=5
    )


def generate_customers():
    cities = [
        "Gurgaon", "Delhi", "Noida",
        "Mumbai", "Pune", "Jaipur"
    ]

    customers = []

    for i in range(1, 1001):
        customers.append((
            i,
            f"Customer_{i}",
            random.choice(cities)
        ))

    return customers


def generate_products():
    categories = [
        "Electronics", "Clothing",
        "Grocery", "Furniture", "Sports"
    ]

    products = []

    for i in range(1, 501):
        price = Decimal(random.randint(10000, 500000)) / 100

        products.append((
            i,
            f"Product_{i}",
            random.choice(categories),
            price
        ))

    return products


def generate_orders():
    orders = []

    for i in range(1, 5001):
        order_date = date.today() - timedelta(
            days=random.randint(0, 365)
        )

        orders.append((
            i,
            random.randint(1, 1000),
            random.randint(1, 500),
            random.randint(1, 10),
            order_date
        ))

    return orders


def load_data(conn, customers, products, orders):
    with conn.cursor() as cursor:

        execute_values(
            cursor,
            """
            INSERT INTO customers
            (customer_id, name, city)
            VALUES %s
            ON CONFLICT (customer_id) DO NOTHING
            """,
            customers
        )

        logging.info("Customer insertion completed")

        execute_values(
            cursor,
            """
            INSERT INTO products
            (product_id, product_name, category, price)
            VALUES %s
            ON CONFLICT (product_id) DO NOTHING
            """,
            products
        )

        logging.info("Product insertion completed")

        execute_values(
            cursor,
            """
            INSERT INTO orders
            (order_id, customer_id, product_id,
             quantity, order_date)
            VALUES %s
            ON CONFLICT (order_id) DO NOTHING
            """,
            orders
        )

        logging.info("Order insertion completed")

    conn.commit()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    conn = None

    try:
        random.seed(42)

        customers = generate_customers()
        products = generate_products()
        orders = generate_orders()

        conn = connect_db()

        logging.info("Database connected")

        load_data(conn, customers, products, orders)

        logging.info("Data committed successfully")

    except Exception:
        if conn is not None:
            conn.rollback()

        logging.exception("Data generation failed")
        raise

    finally:
        if conn is not None:
            conn.close()
            logging.info("Database connection closed")


if __name__ == "__main__":
    main()
