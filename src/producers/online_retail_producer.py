
import time
from decimal import Decimal
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError
from kafka.serializer import Serializer

from src.schemas.events import RetailEvent, EventType


DATASET_PATH = Path("data/raw/Online Retail.xlsx")

KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
KAFKA_TOPIC = "retail-events"


class UTF8Serializer(Serializer):
    def serialize(self, topic, headers, value):
        return value.encode("utf-8")

class OnlineRetailProducer:

    def __init__(self, events_per_second: float = 10):
        if events_per_second <= 0:
            raise ValueError("events_per_second must be positive")

        self.events_per_second = events_per_second
        self.delay = 1 / events_per_second

        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=UTF8Serializer(),
            key_serializer=UTF8Serializer(),
            acks="all",
            retries=5,
        )

    def load_dataset(self) -> pd.DataFrame:
        if not DATASET_PATH.exists():
            raise FileNotFoundError(DATASET_PATH)

        df = pd.read_excel(DATASET_PATH)

        df = df.sort_values(
            by="InvoiceDate",
            kind="stable"
        ).reset_index(drop=True)

        return df

    @staticmethod
    def classify_event(invoice_no: str, quantity: int) -> EventType:
        if invoice_no.startswith("C"):
            return EventType.CANCELLATION

        if quantity < 0:
            return EventType.RETURN

        return EventType.SALE

    @staticmethod
    def convert_row(row, sequence: int) -> RetailEvent:
        customer_id = (
            None if pd.isna(row["CustomerID"])
            else int(row["CustomerID"])
        )

        description = (
            None if pd.isna(row["Description"])
            else str(row["Description"])
        )

        invoice_no = str(row["InvoiceNo"]).strip()

        return RetailEvent(
            event_id=f"retail-{sequence:08d}",
            invoice_no=invoice_no,
            stock_code=str(row["StockCode"]),
            description=description,
            quantity=int(row["Quantity"]),
            unit_price=Decimal(str(row["UnitPrice"])),
            customer_id=customer_id,
            country=str(row["Country"]),
            event_time=row["InvoiceDate"].to_pydatetime(),
            event_type=OnlineRetailProducer.classify_event(
                invoice_no,
                int(row["Quantity"])
            )
        )

    def publish_event(self, event: RetailEvent):
        message = event.model_dump_json()

        future = self.producer.send(
            KAFKA_TOPIC,
            key=event.event_id,
            value=message
        )

        return future

    def start(self, max_events: int | None = None):
        published = 0

        try:
            df = self.load_dataset()

            print(f"Loaded {len(df)} source records.")
            print("Publishing events to Kafka...\n")

            for sequence, (_, row) in enumerate(df.iterrows(), start=1):

                if max_events is not None and published >= max_events:
                    break

                try:
                    event = self.convert_row(row, sequence)

                    future = self.publish_event(event)

                    # Wait for broker acknowledgement.
                    metadata = future.get(timeout=30)

                    published += 1

                    print(
                        f"Published {event.event_id} "
                        f"to {metadata.topic} "
                        f"[partition {metadata.partition}]"
                    )

                    time.sleep(self.delay)

                except (KafkaError, ValueError) as error:
                    print(f"Failed to publish row {sequence}: {error}")

            self.producer.flush()

            print(f"\nPublishing finished. Events published: {published}")

        finally:
            self.producer.close()


if __name__ == "__main__":
    producer = OnlineRetailProducer(events_per_second=10)
    producer.start(max_events=1000)
