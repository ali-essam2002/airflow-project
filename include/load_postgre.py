import pandas as pd
from psycopg2.extras import execute_values
from airflow.providers.postgres.hooks.postgres import PostgresHook


def incremental_load_sales(df):
    hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = hook.get_conn()

    try:
        cursor = conn.cursor()

        cursor.execute("SELECT sale_id FROM fact_sales")
        existing = {r[0] for r in cursor.fetchall()}

        new_df = df[~df["sale_id"].isin(existing)]

        if new_df.empty:
            print("[LOAD] No new sales rows to insert")
            return

        rows = [
            (
                row["sale_id"],
                row["product_id"],
                row["customer_id"],
                row["quantity"],
                row["price"],
                row["sale_date"]
            )
            for _, row in new_df.iterrows()
        ]

        execute_values(
            cursor,
            """
            INSERT INTO fact_sales (sale_id, product_id, customer_id, quantity, price, sale_date)
            VALUES %s
            """,
            rows
        )

        conn.commit()
        print(f"[LOAD] Inserted {len(new_df)} sales rows")

    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()


def incremental_load_products(df):
    hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = hook.get_conn()

    try:
        cursor = conn.cursor()

        df = df.rename(columns={"id": "product_id"})

        cursor.execute("SELECT product_id FROM dim_products")
        existing = {r[0] for r in cursor.fetchall()}

        new_df = df[~df["product_id"].isin(existing)]

        if new_df.empty:
            print("[LOAD] No new product rows to insert")
            return

        rows = [
            (
                row["product_id"],
                row["title"],
                row["category"],
                row["price"]
            )
            for _, row in new_df.iterrows()
        ]

        execute_values(
            cursor,
            """
            INSERT INTO dim_products (product_id, title, category, price)
            VALUES %s
            """,
            rows
        )

        conn.commit()
        print(f"[LOAD] Inserted {len(new_df)} product rows")

    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()