import argparse
from datetime import datetime, timezone
import logging
import os
from sys import prefix
from typing import Any, Dict, List
import boto3
from botocore.client import Config
import clickhouse_connect

from src.common.serialization import deserialize_event
from src.common.validation import (
    ValidationError,
    validate_order_created,
    validate_product_viewed
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("warehouse_loader")


class WarehouseLoader:
    """Reads raw JSON objects from S3 Data Lake, validates schemas,

    and loads into ClickHouse analytical tables.
    """

    def __init__(
        self,
        s3_endpoint: str,
        bucket_name: str,
        clickhouse_host: str,
        clickhouse_port: int,
        clickhouse_db: str,
        clickhouse_user: str = "default",
        clickhouse_password: str = "",
        aws_access_key: str = "anykey",
        aws_secret_key: str = "anysecret",
    ):
        self.bucket_name = bucket_name
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
            region_name="us-east-1",
        )
        self.ch_client = clickhouse_connect.get_client(
            host=clickhouse_host,
            port=clickhouse_port,
            database=clickhouse_db,
            username=clickhouse_user,
            password=clickhouse_password,
        )

    
    def load_from_prefix(self, prefix: str = "raw/") -> Dict[str, int]:

    # 1. List S3 objects
        object_keys = []
        paginator = self.s3_client.get_paginator("list_objects_v2")

        for page in paginator.paginate(
            Bucket=self.bucket_name,
            Prefix=prefix
                ):
            for obj in page.get("Contents", []):
                object_keys.append(obj["Key"])

        logger.info(
                    f"Found {len(object_keys)} objects in S3 with prefix '{prefix}'"
            )

    # 2. Initialize batches and counters
        orders_batch = []
        product_views_batch = []

        stats = {
            "total_objects": len(object_keys),
            "orders": 0,
            "product_views": 0,
            "invalid_schema": 0
                }

    # 3. Process each S3 object
        for object_key in object_keys:

        # Read S3 object
            response = self.s3_client.get_object(
                Bucket=self.bucket_name,
                Key=object_key
                )

        # Read Kafka metadata
            metadata = response.get("Metadata", {})

            kafka_topic = metadata.get("kafka-topic")
            kafka_partition = metadata.get("kafka-partition")
            kafka_offset = metadata.get("kafka-offset")

            if not all([
                kafka_topic and kafka_topic.strip(),
                kafka_partition and kafka_partition.strip(),
                kafka_offset and kafka_offset.strip()
                ]):
                raise ValueError(
                        f"Missing or empty Kafka metadata: {object_key}"
                    )

            try:
                kafka_partition = int(kafka_partition)
                kafka_offset = int(kafka_offset)

                if kafka_partition < 0 or kafka_offset < 0:
                    raise ValueError("Partition and offset must be non-negative")

            except ValueError as e:
                raise ValueError(
                            f"Invalid Kafka metadata for object: {object_key}"
                            ) from e

        # Read and deserialize payload
            raw_bytes = response["Body"].read()
            event_data = deserialize_event(raw_bytes)

        # 4. Route and validate events
            if event_data["event_type"] == "OrderCreated":

                try:
                    validate_order_created(event_data)

                except ValidationError as e:
                    logger.warning(
                        f"Invalid OrderCreated event: {object_key} - {e.message}"
                    )
                    stats["invalid_schema"] += 1
                    continue

                mapped_row = [
                        event_data["event_id"],
                        event_data["event_time"],
                        event_data["order_id"],
                        event_data["customer_id"],
                        event_data["total_amount"],
                        event_data["currency"],
                        kafka_topic,
                        kafka_partition,
                        kafka_offset
                    ]

                orders_batch.append(mapped_row)
                stats["orders"] += 1

            elif event_data["event_type"] == "ProductViewed":

                try:
                    validate_product_viewed(event_data)

                except ValidationError as e:
                    logger.warning(
                        f"Invalid ProductViewed event: {object_key} - {e.message}"
                    )
                    stats["invalid_schema"] += 1
                    continue

                mapped_row = [
                                event_data["event_id"],
                                event_data["event_time"],
                                event_data["customer_id"],
                                event_data["product_id"],
                                event_data["session_id"],
                                event_data["device_type"],
                                kafka_topic,
                                kafka_partition,
                                kafka_offset
                                ]

                product_views_batch.append(mapped_row)
                stats["product_views"] += 1

            else:
                logger.warning(
                        f"Unsupported event_type in object: {object_key}"
                    )
                stats["invalid_schema"] += 1
                continue

    # 5. Insert orders batch
        if orders_batch:
            try:
                self.ch_client.insert(
                    table="analytics.orders",
                    column_names=[
                            "event_id",
                            "event_time",
                            "order_id",
                            "customer_id",
                            "total_amount",
                            "currency",
                            "kafka_topic",
                            "kafka_partition",
                            "kafka_offset"
                    ],
                    data=orders_batch
                )

                logger.info(
                    f"Inserted {len(orders_batch)} rows into analytics.orders"
                )

            except Exception:
                logger.exception("Failed to insert into analytics.orders")
                raise

    # 6. Insert product views batch
        if product_views_batch:
            try:
                self.ch_client.insert(
                    table="analytics.product_views",
                    column_names=[
                    "event_id",
                    "event_time",
                    "customer_id",
                    "product_id",
                    "session_id",   
                    "device_type",
                    "kafka_topic",
                    "kafka_partition",
                    "kafka_offset"
                    ],
                    data=product_views_batch
                )

                logger.info(
                        f"Inserted {len(product_views_batch)} rows "
                        "into analytics.product_views"
                    )

            except Exception:
                logger.exception(
                "Failed to insert into analytics.product_views"
            )
                raise

def main():
    default_s3 = os.getenv("S3_ENDPOINT_URL", "http://object-storage:8333")
    default_bucket = os.getenv("S3_BUCKET_NAME", "ecommerce-raw")
    default_ch_host = os.getenv("CLICKHOUSE_HOST", "localhost")
    default_ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    default_ch_db = os.getenv("CLICKHOUSE_DB", "analytics")
    default_ch_user = os.getenv("CLICKHOUSE_USER", "default")
    default_ch_password = os.getenv("CLICKHOUSE_PASSWORD", "analytics-dev")
    default_access = os.getenv("AWS_ACCESS_KEY_ID", "anykey")
    default_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "anysecret")

    parser = argparse.ArgumentParser(description="Load S3 raw events to ClickHouse.")
    parser.add_argument("--prefix", type=str, default="raw/")
    args = parser.parse_args()

    loader = WarehouseLoader(
        s3_endpoint=default_s3,
        bucket_name=default_bucket,
        clickhouse_host=default_ch_host,
        clickhouse_port=default_ch_port,
        clickhouse_db=default_ch_db,
        clickhouse_user=default_ch_user,
        clickhouse_password=default_ch_password,
        aws_access_key=default_access,
        aws_secret_key=default_secret,
    )
    loader.load_from_prefix(prefix=args.prefix)


if __name__ == "__main__":
    main()
