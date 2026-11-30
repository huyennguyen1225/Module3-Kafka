import argparse
import base64
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

from src.common.serialization import deserialize_event
from src.common.validation import ValidationError, validate_order_created

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("order_consumer")


class OrderConsumer:
    """Kafka Consumer implementing strict manual commit and quarantine envelope routing."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topic: str = "order-events",
        output_dir: str = "data",
        crash_after_write_event_id: Optional[str] = None,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic = topic
        self.output_dir = Path(output_dir)
        self.crash_after_write_event_id = crash_after_write_event_id

        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.processed_path = self.output_dir / "processed.jsonl"
        self.quarantine_path = self.output_dir / "quarantine.jsonl"

        self.conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        self.consumer = Consumer(self.conf)
        self.running = True

    def _append_to_file(self, file_path: Path, data: Dict[str, Any]) -> None:
        """Appends a single JSON envelope to JSONL and calls fsync for disk durability."""
        line = json.dumps(data, ensure_ascii=False) + "\n"
        with open(file_path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def process_message(self, msg: Any) -> bool:
        """Processes a single Kafka message.

        Returns True if offset should be committed, False if infrastructure error.
        """
        # TODO: Học viên hoàn thiện logic xử lý tin nhắn:
        # 1. Giải mã payload và validate (validate_order_created)
        # 2. Nếu hợp lệ: ghi vào processed.jsonl -> fsync
        # 3. Nếu sai schema: ghi vào quarantine.jsonl (bọc base64) -> commit offset
        # 4. Gọi commit offset đồng bộ: self.consumer.commit(message=msg, asynchronous=False)
        try:
        # 1. Decode payload
            raw_value = msg.value()
            payload = json.loads(raw_value.decode("utf-8"))

        # 2. Validate schema and business rules
            validate_order_created(payload)

        except Exception as exc:
        # 3. Invalid message -> quarantine
            try:
                quarantine_record = {
                                    "topic": msg.topic(),
                                    "partition": msg.partition(),
                                    "offset": msg.offset(),
                                    "error": str(exc),
                                    "payload_base64": base64.b64encode(
                                                                        raw_value if raw_value is not None else b""
                                                                        ).decode("ascii")
                                    }

                with open(self.quarantine_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(quarantine_record) + "\n")
                    f.flush()
                    os.fsync(f.fileno())

                logger.warning(
                                "Invalid message sent to quarantine: offset=%s",
                                msg.offset()
                                )

            except OSError as file_error:
                logger.exception("Failed to write quarantine file: %s", file_error)
                return False

        else:
        # 4. Valid message -> processed.jsonl
            try:
                with open(self.processed_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(payload) + "\n")
                    f.flush()
                    os.fsync(f.fileno())

                logger.info(
                            "Message processed successfully: offset=%s",
                            msg.offset()
                        )

            except OSError as file_error:
                logger.exception("Failed to write processed file: %s", file_error)
                return False

    # 5. Commit offset synchronously
        try:
            self.consumer.commit(
                                message=msg,
                                asynchronous=False
                    )

            logger.info("Offset committed: %s", msg.offset())
            return True

        except Exception as commit_error:
            logger.exception("Failed to commit offset: %s", commit_error)
            return False

    def start(self, max_records: Optional[int] = None, idle_timeout: float = 15.0) -> None:
        self.consumer.subscribe([self.topic])
        logger.info("Consumer group '%s' subscribed to topic '%s'. Listening...", self.group_id, self.topic)
        # TODO: Học viên hoàn thiện vòng lặp poll() và gọi process_message().
        # Nếu process_message() trả False, dừng consumer trước khi commit offset tiếp theo.
        processed_count = 0
        last_message_time = time.monotonic()

        try:
            while max_records is None or processed_count < max_records:

            # 1. Poll message from Kafka
                msg = self.consumer.poll(1.0)

            # 2. No message received
                if msg is None:
                    if time.monotonic() - last_message_time >= idle_timeout:
                        logger.info("Idle timeout reached. Stopping consumer.")
                        break

                    continue

                last_message_time = time.monotonic()

            # 3. Check Kafka message error
                if msg.error():
                    logger.error("Kafka consumer error: %s", msg.error())
                    break

            # 4. Process message
                success = self.process_message(msg)

            # 5. Stop if infrastructure error
                if not success:
                    logger.error(
                                "Message processing failed. Stopping consumer."
                                )
                    break

                processed_count += 1

            logger.info(
                        "Consumer stopped. Processed records: %s",
                        processed_count
                        )

        finally:
            self.consumer.close()
            logger.info("Kafka consumer closed.")


def main():
    parser = argparse.ArgumentParser(description="Consume OrderCreated events and append to JSONL.")
    parser.add_argument("--group", type=str, required=True)
    parser.add_argument("--output-dir", type=str, default="data")
    parser.add_argument("--topic", type=str, default="order-events")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    parser.add_argument("--crash-after-write-event-id", type=str, default=None)
    parser.add_argument("--max-records", type=int, default=None)

    args = parser.parse_args()
    consumer = OrderConsumer(
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group,
        topic=args.topic,
        output_dir=args.output_dir,
        crash_after_write_event_id=args.crash_after_write_event_id,
    )
    consumer.start(max_records=args.max_records)


if __name__ == "__main__":
    main()
