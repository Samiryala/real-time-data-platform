
import sys
sys.path.insert(0, "/opt/flink/usrlib")

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal

from pydantic import ValidationError

from pyflink.common import (
    Duration,
    Time,
    WatermarkStrategy,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import (
    AggregateFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.data_stream import TimestampAssigner
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.window import TumblingEventTimeWindows

from src.schemas.events import RetailEvent
from src.processing.transformations import transform_event
from src.processing.parquet_writer import ParquetBatchWriter


KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "retail-events"
KAFKA_GROUP_ID = "flink-retail-parquet-writer-v2"

logger = logging.getLogger(__name__)


def parse_event(raw_event: str) -> dict:
    """Deserialize, validate and transform one Kafka JSON message."""

    try:
        payload = json.loads(raw_event)
        event = RetailEvent.model_validate(payload)

        return transform_event(event)

    except (json.JSONDecodeError, ValidationError, TypeError, ValueError) as exc:
        return {
            "status": "invalid",
            "raw_event": raw_event,
            "error": str(exc),
        }


class RetailTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, event, record_timestamp):
        event_time = datetime.fromisoformat(
            event["data"]["event_time"]
        )

        # Interpret timestamps without an explicit timezone as UTC.
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)

        return int(event_time.timestamp() * 1000)


class CountryMetricsAggregate(AggregateFunction):

    def create_accumulator(self):
        return {
            "country": None,
            "event_lines": 0,
            "sales_lines": 0,
            "items_sold": 0,
            "sales_revenue_cents": 0,
            "cancellation_lines": 0,
            "cancelled_items": 0,
            "cancelled_value_cents": 0,
            "return_lines": 0,
            "returned_items": 0,
            "returned_value_cents": 0,
        }

    def add(self, event, accumulator):

        data = event["data"]

        event_type = data["event_type"]
        quantity = int(data["quantity"])
        unit_price = Decimal(str(data["unit_price"]))

        amount_cents = int(
            unit_price * abs(quantity) * 100
        )

        accumulator["country"] = data["country"]
        accumulator["event_lines"] += 1

        if event_type == "SALE":
            accumulator["sales_lines"] += 1
            accumulator["items_sold"] += quantity
            accumulator["sales_revenue_cents"] += amount_cents

        elif event_type == "CANCELLATION":
            accumulator["cancellation_lines"] += 1
            accumulator["cancelled_items"] += abs(quantity)
            accumulator["cancelled_value_cents"] += amount_cents

        elif event_type == "RETURN":
            accumulator["return_lines"] += 1
            accumulator["returned_items"] += abs(quantity)
            accumulator["returned_value_cents"] += amount_cents

        return accumulator

    def get_result(self, accumulator):

        return {
            "country": accumulator["country"],
            "event_lines": accumulator["event_lines"],

            "sales_lines": accumulator["sales_lines"],
            "items_sold": accumulator["items_sold"],
            "sales_revenue": (
                f'{accumulator["sales_revenue_cents"] / 100:.2f}'
            ),

            "cancellation_lines": accumulator["cancellation_lines"],
            "cancelled_items": accumulator["cancelled_items"],
            "cancelled_value": (
                f'{accumulator["cancelled_value_cents"] / 100:.2f}'
            ),

            "return_lines": accumulator["return_lines"],
            "returned_items": accumulator["returned_items"],
            "returned_value": (
                f'{accumulator["returned_value_cents"] / 100:.2f}'
            ),
        }

    def merge(self, accumulator, other):

        for field in (
            "event_lines",
            "sales_lines",
            "items_sold",
            "sales_revenue_cents",
            "cancellation_lines",
            "cancelled_items",
            "cancelled_value_cents",
            "return_lines",
            "returned_items",
            "returned_value_cents",
        ):
            accumulator[field] += other[field]

        return accumulator


class ProductMetricsAggregate(AggregateFunction):

    def create_accumulator(self):
        return {
            "stock_code": None,
            "description": None,
            "event_lines": 0,
            "sales_lines": 0,
            "items_sold": 0,
            "sales_revenue_cents": 0,
            "cancellation_lines": 0,
            "cancelled_items": 0,
            "cancelled_value_cents": 0,
            "return_lines": 0,
            "returned_items": 0,
            "returned_value_cents": 0,
        }

    def add(self, event, accumulator):

        data = event["data"]

        event_type = data["event_type"]
        quantity = int(data["quantity"])
        unit_price = Decimal(str(data["unit_price"]))

        amount_cents = int(
            unit_price * abs(quantity) * 100
        )

        accumulator["stock_code"] = data["stock_code"]

        if data.get("description"):
            accumulator["description"] = data["description"]

        accumulator["event_lines"] += 1

        if event_type == "SALE":
            accumulator["sales_lines"] += 1
            accumulator["items_sold"] += quantity
            accumulator["sales_revenue_cents"] += amount_cents

        elif event_type == "CANCELLATION":
            accumulator["cancellation_lines"] += 1
            accumulator["cancelled_items"] += abs(quantity)
            accumulator["cancelled_value_cents"] += amount_cents

        elif event_type == "RETURN":
            accumulator["return_lines"] += 1
            accumulator["returned_items"] += abs(quantity)
            accumulator["returned_value_cents"] += amount_cents

        return accumulator

    def get_result(self, accumulator):

        return {
            "stock_code": accumulator["stock_code"],
            "description": accumulator["description"],
            "event_lines": accumulator["event_lines"],

            "sales_lines": accumulator["sales_lines"],
            "items_sold": accumulator["items_sold"],
            "sales_revenue": (
                f'{accumulator["sales_revenue_cents"] / 100:.2f}'
            ),

            "cancellation_lines": accumulator["cancellation_lines"],
            "cancelled_items": accumulator["cancelled_items"],
            "cancelled_value": (
                f'{accumulator["cancelled_value_cents"] / 100:.2f}'
            ),

            "return_lines": accumulator["return_lines"],
            "returned_items": accumulator["returned_items"],
            "returned_value": (
                f'{accumulator["returned_value_cents"] / 100:.2f}'
            ),
        }

    def merge(self, accumulator, other):

        for field in (
            "event_lines",
            "sales_lines",
            "items_sold",
            "sales_revenue_cents",
            "cancellation_lines",
            "cancelled_items",
            "cancelled_value_cents",
            "return_lines",
            "returned_items",
            "returned_value_cents",
        ):
            accumulator[field] += other[field]

        return accumulator


class AddWindowBounds(ProcessWindowFunction):

    def process(self, key, context, elements):

        window = context.window()

        window_start = datetime.fromtimestamp(
            window.start / 1000,
            tz=timezone.utc,
        ).isoformat()

        window_end = datetime.fromtimestamp(
            window.end / 1000,
            tz=timezone.utc,
        ).isoformat()

        for result in elements:
            yield {
                **result,
                "window_start": window_start,
                "window_end": window_end,
            }


def main():

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_events = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "retail-events-source",
    )

    # 1. Validate and transform incoming events.
    processed_events = raw_events.map(parse_event)

    valid_events = processed_events.filter(
        lambda event: event["status"] == "valid"
    )

    quarantine_events = processed_events.filter(
        lambda event: event["status"] == "quarantine"
    )

    invalid_events = processed_events.filter(
        lambda event: event["status"] == "invalid"
    )

    # 2. Generate event-time watermarks.
    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(10))
        .with_timestamp_assigner(RetailTimestampAssigner())
    )

    timed_events = valid_events.assign_timestamps_and_watermarks(
        watermark_strategy
    )

    # 3. Aggregate retail metrics by country every minute.
    country_metrics = (
        timed_events
        .key_by(lambda event: event["data"]["country"])
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .aggregate(
            CountryMetricsAggregate(),
            AddWindowBounds(),
        )
    )

    # 4. Aggregate retail metrics by product every minute.
    product_metrics = (
        timed_events
        .key_by(lambda event: event["data"]["stock_code"])
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .aggregate(
            ProductMetricsAggregate(),
            AddWindowBounds(),
        )
    )

    # 5. Write processed events to the new Parquet namespace.
    valid_events.key_by(
        lambda event: "all"
    ).process(
        ParquetBatchWriter("processed_v2/retail_events")
    ).print("PARQUET_RETAIL_EVENTS")

    # 6. Write quarantined events.
    quarantine_events.key_by(
        lambda event: "all"
    ).process(
        ParquetBatchWriter("processed_v2/quarantine")
    ).print("PARQUET_QUARANTINE")

    # 7. Write invalid events.
    invalid_events.key_by(
        lambda event: "all"
    ).process(
        ParquetBatchWriter("processed_v2/invalid_events")
    ).print("PARQUET_INVALID_EVENTS")

    # 8. Write country aggregations.
    country_metrics.key_by(
        lambda metric: "all"
    ).process(
        ParquetBatchWriter("processed_v2/country_metrics")
    ).print("PARQUET_COUNTRY_METRICS")

    # 9. Write product aggregations.
    product_metrics.key_by(
        lambda metric: "all"
    ).process(
        ParquetBatchWriter("processed_v2/product_metrics")
    ).print("PARQUET_PRODUCT_METRICS")

    # 10. Keep existing console output for monitoring.
    country_metrics.print("COUNTRY_METRICS_1M")
    product_metrics.print("PRODUCT_METRICS_1M")

    quarantine_events.print("QUARANTINE")
    invalid_events.print("INVALID")

    env.execute("online-retail-parquet-data-lake-v2")


if __name__ == "__main__":
    main()
