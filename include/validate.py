def validate_sales(df):
    required = [
        "sale_id",
        "product_id",
        "customer_id",
        "quantity",
        "price",
        "sale_date"
    ]

    for col in required:
        if col not in df.columns:
            raise Exception(f"[VALIDATION ERROR] Missing column: {col}")

    if df.isnull().sum().sum() > 0:
        raise Exception("[VALIDATION ERROR] Null values found in sales data")

    if df["sale_id"].duplicated().any():
        raise Exception("[VALIDATION ERROR] Duplicate sale_id values found")

    if (df["quantity"] <= 0).any():
        raise Exception("[VALIDATION ERROR] Quantity must be greater than 0")

    if (df["price"] <= 0).any():
        raise Exception("[VALIDATION ERROR] Price must be greater than 0")

    print(f"[VALIDATION OK] Sales rows: {len(df)}")


def validate_products(df):
    required = ["id", "title", "category", "price"]

    for col in required:
        if col not in df.columns:
            raise Exception(f"[VALIDATION ERROR] Missing column: {col}")

    if df["id"].duplicated().any():
        raise Exception("[VALIDATION ERROR] Duplicate product id values found")

    if (df["price"] <= 0).any():
        raise Exception("[VALIDATION ERROR] Product price must be greater than 0")

    print(f"[VALIDATION OK] Products rows: {len(df)}")