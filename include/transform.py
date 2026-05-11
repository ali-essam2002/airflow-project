import pandas as pd
import json


def transform_sales(df):
    df.columns = [c.lower().strip() for c in df.columns]
    df = df.drop_duplicates()
    df = df.dropna()

    df['sale_id'] = df['sale_id'].astype(int)
    df['product_id'] = df['product_id'].astype(int)
    df['customer_id'] = df['customer_id'].astype(int)
    df['quantity'] = df['quantity'].astype(int)
    df['price'] = df['price'].astype(float)
    df['sale_date'] = pd.to_datetime(df['sale_date'])

    return df


def transform_products(df):
    df.columns = [c.lower().strip() for c in df.columns]

    # Serialize nested dict/list columns to JSON strings before dedup/fill
    for col in df.columns:
        df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, (dict, list)) else x)

    df = df.fillna('unknown')   # fill nulls before dedup
    df = df.drop_duplicates()

    return df