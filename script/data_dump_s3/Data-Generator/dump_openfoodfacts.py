import requests
import json
import pandas as pd
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import FILES_DIR, load_settings

file_dir = FILES_DIR

# 1. Fetch all users (limit=0 retrieves all 208 users instead of default 30)
payload = requests.get("https://dummyjson.com/users?limit=0").json()
users_raw = payload["users"]

# 2. Flatten nested objects (hair, address, coordinates, bank, company, crypto)
df_users = pd.json_normalize(users_raw, sep="_")

# 3. Standardize primary key to match 'user_id' in carts.csv
df_users = df_users.rename(columns={"id": "user_id"})

# 4. Drop sensitive/auth mock fields if building a clean analytics dimension
cols_to_drop = ["password", "ein", "ssn", "crypto_wallet"]
df_users = df_users.drop(columns=[c for c in cols_to_drop if c in df_users.columns])

df_users.to_csv(f"{file_dir}/users.csv", index=False, encoding="utf-8")

# # 1. Fetch all carts (limit=0 retrieves all records instead of default 30)
# payload = requests.get("https://dummyjson.com/carts?limit=0").json()
# carts_raw = payload["carts"]

# # ---------------------------------------------------------
# # TABLE 1: Carts Header (1 row per cart)
# # ---------------------------------------------------------
# df_carts = pd.json_normalize(carts_raw).drop(columns=["products"])
# df_carts = df_carts.rename(columns={"id": "cart_id", "userId": "user_id"})

# df_carts.to_csv(f"{file_dir}/orders.csv", index=False, encoding="utf-8")

# # ---------------------------------------------------------
# # TABLE 2: Cart Line Items (1 row per product inside a cart)
# # ---------------------------------------------------------
# df_cart_items = pd.json_normalize(
#     carts_raw,
#     record_path="products",
#     meta=["id", "userId"],
#     meta_prefix="cart_",
# )

# df_cart_items = df_cart_items.rename(
#     columns={
#         "id": "product_id",
#         "cart_userId": "user_id",
#     }
# )

# # Generate a composite or surrogate line-item ID
# df_cart_items.insert(0, "cart_item_id", range(1, len(df_cart_items) + 1))

# cols = [
#     "cart_item_id",
#     "cart_id",
#     "user_id",
#     "product_id",
#     "title",
#     "price",
#     "quantity",
#     "total",
#     "discountPercentage",
#     "discountedTotal",
#     "thumbnail",
# ]
# df_cart_items = df_cart_items[cols]

# df_cart_items.to_csv(f"{file_dir}/order_items.csv", index=False, encoding="utf-8")


# # payload = requests.get("https://dummyjson.com/products?limit=0").json()
# # products_raw = payload["products"]
# # print(products_raw[0])
# # ---------------------------------------------------------
# # TABLE 1: Products (1 row per product)
# # ---------------------------------------------------------
# # Flattens top-level fields + nested 'dimensions' and 'meta' dicts
# # df_products = pd.json_normalize(products_raw, sep="_")

# # # Convert list columns ('tags', 'images') into pipe-delimited strings for clean CSV storage
# # df_products["tags"] = df_products["tags"].apply(
# #     lambda x: "|".join(x) if isinstance(x, list) else ""
# # )
# # df_products["images"] = df_products["images"].apply(
# #     lambda x: "|".join(x) if isinstance(x, list) else ""
# # )

# # # Drop the nested 'reviews' list column from the parent table
# # df_products = df_products.drop(columns=["reviews"])

# # df_products.to_csv(f"{file_dir}/products.csv", index=False, encoding="utf-8")

# # # ---------------------------------------------------------
# # # TABLE 2: Product Reviews (1 row per review, joined via product_id)
# # # ---------------------------------------------------------
# # df_reviews = pd.json_normalize(
# #     products_raw,
# #     record_path="reviews",
# #     meta=["id", "sku"],
# #     meta_prefix="product_",
# # )

# # # Add a surrogate review_id if needed
# # df_reviews.insert(0, "review_id", range(1, len(df_reviews) + 1))

# # df_reviews.to_csv(f"{file_dir}/product_reviews.csv", index=False, encoding="utf-8")