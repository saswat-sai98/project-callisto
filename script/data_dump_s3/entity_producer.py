import io
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
from botocore.client import Config
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import load_settings

SSOT_PREFIX = "source_csv"


class S3StateStore:
    """Reads and writes Single Source of Truth CSVs at s3://<ssot>/source_csv/<entity>.csv."""

    def __init__(self, s3_cfg: dict):
        self.bucket = s3_cfg["buckets"]["ssot"]
        self.client = boto3.client(
            "s3",
            endpoint_url=s3_cfg["endpoint_url"],
            aws_access_key_id=s3_cfg["access_key"],
            aws_secret_access_key=s3_cfg["secret_key"],
            region_name=s3_cfg.get("region", "us-east-1"),
            use_ssl=s3_cfg.get("use_ssl", False),
            config=Config(s3={"addressing_style": s3_cfg.get("url_style", "path")}),
        )

    def read_csv(self, entity: str) -> pd.DataFrame:
        key = f"{SSOT_PREFIX}/{entity}.csv"
        obj = self.client.get_object(Bucket=self.bucket, Key=key)
        df = pd.read_csv(io.BytesIO(obj["Body"].read()))

        if "is_deleted" not in df.columns:
            df["is_deleted"] = False
        else:
            df["is_deleted"] = df["is_deleted"].fillna(False).astype(bool)
        if "_op" not in df.columns:
            df["_op"] = "INITIAL"
        if "updated_at" not in df.columns:
            df["updated_at"] = datetime.now(timezone.utc).isoformat()
        return df

    def write_csv(self, entity: str, df: pd.DataFrame) -> None:
        key = f"{SSOT_PREFIX}/{entity}.csv"
        buffer = io.StringIO()
        df.to_csv(buffer, index=False)
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buffer.getvalue().encode("utf-8"),
            ContentType="text/csv",
        )


class RelationalCDCProducer:
    """Write-first to S3 SSOT (s3://files/source_csv), publish-second to Kafka for all 6 entities."""

    def __init__(self, store: S3StateStore, producer: Producer, kafka_cfg: dict):
        self.store = store
        self.producer = producer

        self.topics = {
            "users": kafka_cfg["topic_users"],
            "products": kafka_cfg["topic_products"],
            "product_categories": kafka_cfg["topic_product_categories"],
            "orders": kafka_cfg["topic_orders"],
            "order_items": kafka_cfg["topic_order_items"],
            "product_reviews": kafka_cfg["topic_product_reviews"],
        }
        self._ensure_topics(kafka_cfg["bootstrap_servers"], list(self.topics.values()))

        print(f"[INFO] Loading SSOT CSVs from s3://{store.bucket}/{SSOT_PREFIX}/ ...")
        self.state: dict[str, pd.DataFrame] = {
            entity: self.store.read_csv(entity) for entity in self.topics
        }
        for entity, df in self.state.items():
            print(f"  - {entity}: {len(df)} rows loaded")

    @staticmethod
    def _ensure_topics(bootstrap_servers: str, topics: list[str]) -> None:
        admin = AdminClient({
            "bootstrap.servers": bootstrap_servers,
            "broker.address.family": "v4",
        })
        existing = set(admin.list_topics(timeout=5).topics.keys())
        missing = [t for t in topics if t not in existing]
        if not missing:
            return
        futures = admin.create_topics([
            NewTopic(topic, num_partitions=1, replication_factor=1) for topic in missing
        ])
        for topic, fut in futures.items():
            try:
                fut.result()
                print(f"[INFO] Created Kafka topic '{topic}'")
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def _active(self, entity: str) -> pd.DataFrame:
        df = self.state[entity]
        return df[~df["is_deleted"]]

    @staticmethod
    def _clean_choices(df: pd.DataFrame, col: str) -> list:
        return df[col].dropna().tolist() if col in df.columns else []

    @staticmethod
    def _row_to_payload(row: pd.Series) -> dict:
        clean = {}
        for k, v in row.to_dict().items():
            if pd.isna(v):
                clean[k] = None
            elif hasattr(v, "item"):
                clean[k] = v.item()
            else:
                clean[k] = v
        return clean

    def _commit_and_publish(self, entity: str, pk_col: str, rows_to_emit: list[dict]) -> None:
        """1. Persist updated CSV to S3 SSOT. 2. Only if that succeeds, emit to Kafka."""
        self.store.write_csv(entity, self.state[entity])
        topic = self.topics[entity]

        for payload in rows_to_emit:
            key_bytes = str(payload[pk_col]).encode("utf-8")
            val_bytes = json.dumps(payload).encode("utf-8")
            self.producer.produce(
                topic=topic,
                key=key_bytes,
                value=val_bytes,
                callback=self._delivery_report,
            )

    @staticmethod
    def _delivery_report(err, msg) -> None:
        if err is not None:
            print(f"[ERROR] Kafka delivery failed: {err}")
        else:
            key_str = msg.key().decode("utf-8") if msg.key() else "None"
            print(f"[OK] Kafka -> {msg.topic()} [P{msg.partition()}@{msg.offset()}] key={key_str}")

    # ------------------------------------------------------------------
    # Entity Mutations (with referential integrity & soft deletes)
    # ------------------------------------------------------------------
    def _mutate_user(self, op: str) -> None:
        df = self.state["users"]
        active = self._active("users")

        if op == "INSERT" and not active.empty:
            row = active.sample(n=1).iloc[0].copy()
            new_id = int(df["user_id"].max()) + 1
            row["user_id"] = new_id
            for col in ["firstName", "lastName", "age", "bloodGroup", "role", "company_department", "bank_cardType"]:
                choices = self._clean_choices(df, col)
                if choices:
                    row[col] = random.choice(choices)
            if "email" in row.index:
                first = str(row.get("firstName", "user")).lower()
                last = str(row.get("lastName", "name")).lower()
                row["email"] = f"{first}.{last}{new_id}@dummyjson.com"
            row["is_deleted"] = False
            row["_op"] = "INSERT"
            row["updated_at"] = self._now_iso()

            self.state["users"] = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
            self._commit_and_publish("users", "user_id", [self._row_to_payload(row)])

        elif op == "UPDATE" and not active.empty:
            idx = active.sample(n=1).index[0]
            for col in ["bank_cardType", "crypto_coin", "company_department"]:
                choices = self._clean_choices(df, col)
                if choices:
                    df.at[idx, col] = random.choice(choices)
            df.at[idx, "_op"] = "UPDATE"
            df.at[idx, "updated_at"] = self._now_iso()
            self._commit_and_publish("users", "user_id", [self._row_to_payload(df.loc[idx])])

        elif op == "DELETE" and not active.empty:
            idx = active.sample(n=1).index[0]
            df.at[idx, "is_deleted"] = True
            df.at[idx, "_op"] = "DELETE"
            df.at[idx, "updated_at"] = self._now_iso()
            self._commit_and_publish("users", "user_id", [self._row_to_payload(df.loc[idx])])

    def _mutate_product_category(self, op: str) -> None:
        df = self.state["product_categories"]
        active = self._active("product_categories")
        pk = "category_id"

        if op == "INSERT" and not active.empty:
            row = active.sample(n=1).iloc[0].copy()
            nums = df[pk].astype(str).str.extract(r"(\d+)$")[0].dropna().astype(int)
            next_num = (int(nums.max()) + 1) if not nums.empty else (len(df) + 1)
            new_id = f"PCAT-{next_num:03d}"
            slug = f"category-{next_num}"
            row[pk] = new_id
            if "slug" in row.index:
                row["slug"] = slug
            if "name" in row.index:
                row["name"] = f"Category {next_num}"
            if "url" in row.index:
                row["url"] = f"https://dummyjson.com/products/category/{slug}"
            row["is_deleted"] = False
            row["_op"] = "INSERT"
            row["updated_at"] = self._now_iso()

            self.state["product_categories"] = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
            self._commit_and_publish("product_categories", pk, [self._row_to_payload(row)])

        elif op == "UPDATE" and not active.empty:
            idx = active.sample(n=1).index[0]
            if "name" in df.columns:
                base_name = str(df.at[idx, "name"]).split(" (Updated")[0]
                df.at[idx, "name"] = f"{base_name} (Updated)"
            df.at[idx, "_op"] = "UPDATE"
            df.at[idx, "updated_at"] = self._now_iso()
            self._commit_and_publish("product_categories", pk, [self._row_to_payload(df.loc[idx])])

        elif op == "DELETE" and not active.empty:
            idx = active.sample(n=1).index[0]
            df.at[idx, "is_deleted"] = True
            df.at[idx, "_op"] = "DELETE"
            df.at[idx, "updated_at"] = self._now_iso()
            self._commit_and_publish("product_categories", pk, [self._row_to_payload(df.loc[idx])])

    def _mutate_product(self, op: str) -> None:
        df = self.state["products"]
        active = self._active("products")
        active_cats = self._active("product_categories")
        pk = "id"

        if op == "INSERT" and not active.empty:
            now = self._now_iso()
            row = active.sample(n=1).iloc[0].copy()
            new_id = int(df[pk].max()) + 1 if not df.empty else 1
            row[pk] = new_id
            if "category" in row.index and not active_cats.empty and "slug" in active_cats.columns:
                row["category"] = active_cats.sample(n=1)["slug"].iloc[0]
            if "price" in row.index:
                row["price"] = round(random.uniform(10.0, 500.0), 2)
            if "stock" in row.index:
                stock = random.randint(5, 200)
                row["stock"] = stock
                if "availabilityStatus" in row.index:
                    row["availabilityStatus"] = "In Stock" if stock > 0 else "Out of Stock"
            if "sku" in row.index:
                row["sku"] = f"SKU-{new_id:05d}"
            if "meta_createdAt" in row.index:
                row["meta_createdAt"] = now
            if "meta_updatedAt" in row.index:
                row["meta_updatedAt"] = now
            row["is_deleted"] = False
            row["_op"] = "INSERT"
            row["updated_at"] = now

            self.state["products"] = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
            self._commit_and_publish("products", pk, [self._row_to_payload(row)])

        elif op == "UPDATE" and not active.empty:
            now = self._now_iso()
            idx = active.sample(n=1).index[0]
            if "price" in df.columns:
                df.at[idx, "price"] = round(float(df.at[idx, "price"]) * random.uniform(0.9, 1.1), 2)
            if "stock" in df.columns:
                stock = max(0, int(df.at[idx, "stock"]) + random.randint(-5, 10))
                df.at[idx, "stock"] = stock
                if "availabilityStatus" in df.columns:
                    df.at[idx, "availabilityStatus"] = "In Stock" if stock > 0 else "Out of Stock"
            if "meta_updatedAt" in df.columns:
                df.at[idx, "meta_updatedAt"] = now
            df.at[idx, "_op"] = "UPDATE"
            df.at[idx, "updated_at"] = now
            self._commit_and_publish("products", pk, [self._row_to_payload(df.loc[idx])])

        elif op == "DELETE" and not active.empty:
            idx = active.sample(n=1).index[0]
            df.at[idx, "is_deleted"] = True
            df.at[idx, "_op"] = "DELETE"
            df.at[idx, "updated_at"] = self._now_iso()
            self._commit_and_publish("products", pk, [self._row_to_payload(df.loc[idx])])

    def _mutate_order(self, op: str) -> None:
        orders_df = self.state["orders"]
        items_df = self.state["order_items"]
        active_orders = self._active("orders")
        active_users = self._active("users")
        active_products = self._active("products")

        if op == "INSERT" and not active_users.empty and not active_products.empty:
            now = self._now_iso()
            new_cart_id = int(orders_df["cart_id"].max()) + 1 if not orders_df.empty else 1
            user_id = int(active_users.sample(n=1)["user_id"].iloc[0])

            num_items = random.randint(1, min(3, len(active_products)))
            picked_products = active_products.sample(n=num_items)
            next_item_id = int(items_df["cart_item_id"].max()) + 1 if not items_df.empty else 1

            new_items = []
            total_amount = 0.0
            total_discounted = 0.0
            total_qty = 0
            for _, prod in picked_products.iterrows():
                qty = random.randint(1, 4)
                price = round(float(prod.get("price", 0.0)), 2)
                discount_pct = (
                    round(float(prod["discountPercentage"]), 2)
                    if "discountPercentage" in prod.index and pd.notna(prod["discountPercentage"])
                    else 0.0
                )
                line_total = round(price * qty, 2)
                line_discounted = round(line_total * (1.0 - discount_pct / 100.0), 2)
                total_amount += line_total
                total_discounted += line_discounted
                total_qty += qty

                item_row = items_df.iloc[0].copy() if not items_df.empty else pd.Series(dtype=object)
                item_row["cart_item_id"] = next_item_id
                item_row["cart_id"] = new_cart_id
                item_row["user_id"] = user_id
                item_row["product_id"] = int(prod["id"])
                item_row["title"] = str(prod.get("title", ""))
                item_row["price"] = price
                item_row["quantity"] = qty
                item_row["total"] = line_total
                item_row["discountPercentage"] = discount_pct
                item_row["discountedTotal"] = line_discounted
                item_row["thumbnail"] = str(prod.get("thumbnail", "")) if pd.notna(prod.get("thumbnail")) else ""
                item_row["is_deleted"] = False
                item_row["_op"] = "INSERT"
                item_row["updated_at"] = now

                new_items.append(item_row)
                next_item_id += 1

            order_row = orders_df.iloc[0].copy() if not orders_df.empty else pd.Series(dtype=object)
            order_row["cart_id"] = new_cart_id
            order_row["user_id"] = user_id
            order_row["total"] = round(total_amount, 2)
            order_row["discountedTotal"] = round(total_discounted, 2)
            order_row["totalProducts"] = len(new_items)
            order_row["totalQuantity"] = total_qty
            order_row["is_deleted"] = False
            order_row["_op"] = "INSERT"
            order_row["updated_at"] = now

            self.state["orders"] = pd.concat([orders_df, pd.DataFrame([order_row])], ignore_index=True)
            self.state["order_items"] = pd.concat([items_df, pd.DataFrame(new_items)], ignore_index=True)

            self._commit_and_publish("orders", "cart_id", [self._row_to_payload(order_row)])
            self._commit_and_publish(
                "order_items",
                "cart_item_id",
                [self._row_to_payload(r) for r in new_items],
            )

        elif op == "UPDATE" and not active_orders.empty:
            now = self._now_iso()
            idx = active_orders.sample(n=1).index[0]
            cart_id = orders_df.at[idx, "cart_id"]
            child_mask = (items_df["cart_id"] == cart_id) & (~items_df["is_deleted"])

            updated_items = []
            if child_mask.any():
                item_idx = items_df.loc[child_mask].sample(n=1).index[0]
                new_qty = max(1, int(items_df.at[item_idx, "quantity"]) + random.choice([-1, 1]))
                price = float(items_df.at[item_idx, "price"])
                discount_pct = float(items_df.at[item_idx, "discountPercentage"])
                line_total = round(price * new_qty, 2)
                line_discounted = round(line_total * (1.0 - discount_pct / 100.0), 2)

                items_df.at[item_idx, "quantity"] = new_qty
                items_df.at[item_idx, "total"] = line_total
                items_df.at[item_idx, "discountedTotal"] = line_discounted
                items_df.at[item_idx, "_op"] = "UPDATE"
                items_df.at[item_idx, "updated_at"] = now
                updated_items.append(self._row_to_payload(items_df.loc[item_idx]))

                active_children = items_df.loc[child_mask]
                orders_df.at[idx, "total"] = round(float(active_children["total"].sum()), 2)
                orders_df.at[idx, "discountedTotal"] = round(float(active_children["discountedTotal"].sum()), 2)
                orders_df.at[idx, "totalProducts"] = int(len(active_children))
                orders_df.at[idx, "totalQuantity"] = int(active_children["quantity"].sum())
            else:
                orders_df.at[idx, "discountedTotal"] = round(
                    float(orders_df.at[idx, "discountedTotal"]) * random.uniform(0.95, 1.0), 2
                )

            orders_df.at[idx, "_op"] = "UPDATE"
            orders_df.at[idx, "updated_at"] = now
            self._commit_and_publish("orders", "cart_id", [self._row_to_payload(orders_df.loc[idx])])
            if updated_items:
                self._commit_and_publish("order_items", "cart_item_id", updated_items)

        elif op == "DELETE" and not active_orders.empty:
            now = self._now_iso()
            idx = active_orders.sample(n=1).index[0]
            cart_id = orders_df.at[idx, "cart_id"]

            orders_df.at[idx, "is_deleted"] = True
            orders_df.at[idx, "_op"] = "DELETE"
            orders_df.at[idx, "updated_at"] = now

            child_mask = (items_df["cart_id"] == cart_id) & (~items_df["is_deleted"])
            items_df.loc[child_mask, "is_deleted"] = True
            items_df.loc[child_mask, "_op"] = "DELETE"
            items_df.loc[child_mask, "updated_at"] = now

            self._commit_and_publish("orders", "cart_id", [self._row_to_payload(orders_df.loc[idx])])
            if child_mask.any():
                child_payloads = [self._row_to_payload(r) for _, r in items_df.loc[child_mask].iterrows()]
                self._commit_and_publish("order_items", "cart_item_id", child_payloads)

    def _mutate_product_review(self, op: str) -> None:
        df = self.state["product_reviews"]
        active = self._active("product_reviews")
        active_users = self._active("users")
        active_products = self._active("products")
        pk = "review_id"

        if op == "INSERT" and not active_users.empty and not active_products.empty:
            now = self._now_iso()
            row = active.sample(n=1).iloc[0].copy() if not active.empty else df.iloc[0].copy()
            user = active_users.sample(n=1).iloc[0]
            prod = active_products.sample(n=1).iloc[0]

            row[pk] = int(df[pk].max()) + 1 if not df.empty else 1
            row["product_id"] = int(prod["id"])
            if "product_sku" in row.index:
                row["product_sku"] = str(prod.get("sku", ""))
            if "reviewerName" in row.index:
                row["reviewerName"] = f"{user.get('firstName', 'User')} {user.get('lastName', 'Name')}".strip()
            if "reviewerEmail" in row.index:
                row["reviewerEmail"] = str(user.get("email", ""))
            if "rating" in row.index:
                row["rating"] = random.randint(1, 5)
            if "comment" in row.index:
                row["comment"] = random.choice([
                    "Great product!",
                    "Works as expected.",
                    "Good value for money.",
                    "Could be better.",
                    "Highly recommended!",
                ])
            if "date" in row.index:
                row["date"] = now
            row["is_deleted"] = False
            row["_op"] = "INSERT"
            row["updated_at"] = now

            self.state["product_reviews"] = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
            self._commit_and_publish("product_reviews", pk, [self._row_to_payload(row)])

        elif op == "UPDATE" and not active.empty:
            now = self._now_iso()
            idx = active.sample(n=1).index[0]
            if "rating" in df.columns:
                df.at[idx, "rating"] = random.randint(1, 5)
            if "comment" in df.columns:
                df.at[idx, "comment"] = random.choice([
                    "Updated review: solid quality.",
                    "Updated review: still working well.",
                    "Updated review: decent overall.",
                ])
            if "date" in df.columns:
                df.at[idx, "date"] = now
            df.at[idx, "_op"] = "UPDATE"
            df.at[idx, "updated_at"] = now
            self._commit_and_publish("product_reviews", pk, [self._row_to_payload(df.loc[idx])])

        elif op == "DELETE" and not active.empty:
            idx = active.sample(n=1).index[0]
            df.at[idx, "is_deleted"] = True
            df.at[idx, "_op"] = "DELETE"
            df.at[idx, "updated_at"] = self._now_iso()
            self._commit_and_publish("product_reviews", pk, [self._row_to_payload(df.loc[idx])])

    def emit_random_event(self) -> None:
        entity = random.choices(
            ["users", "products", "product_categories", "orders", "product_reviews"],
            weights=[20, 20, 10, 35, 15],
            k=1,
        )[0]
        op = random.choices(["UPDATE", "INSERT", "DELETE"], weights=[50, 35, 15], k=1)[0]
        print(f"\n[EVENT] entity={entity} | op={op}")

        if entity == "users":
            self._mutate_user(op)
        elif entity == "products":
            self._mutate_product(op)
        elif entity == "product_categories":
            self._mutate_product_category(op)
        elif entity == "orders":
            self._mutate_order(op)
        elif entity == "product_reviews":
            self._mutate_product_review(op)


if __name__ == "__main__":
    cfg = load_settings()
    store = S3StateStore(cfg["s3"])
    kafka_producer = Producer({
        "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
        "broker.address.family": "v4",
    })

    cdc = RelationalCDCProducer(store, kafka_producer, cfg["kafka"])

    try:
        # Emit 10 events; switch to `while True:` for continuous streaming
        for _ in range(10):
            cdc.emit_random_event()
            kafka_producer.poll(0)
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n[INFO] Stopping producer...")
    finally:
        remaining = kafka_producer.flush(timeout=10)
        if remaining > 0:
            print(f"[WARN] {remaining} message(s) not delivered before timeout.")
        else:
            print("[OK] Producer flushed cleanly.")