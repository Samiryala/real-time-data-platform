
import logging
import os
import uuid
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from pyflink.datastream.functions import KeyedProcessFunction


logger = logging.getLogger(__name__)


# SeaweedFS S3 configuration
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
S3_BUCKET = os.getenv("S3_BUCKET", "retail-data")

S3_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "admin")
S3_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "admin")


# Parquet batching configuration
BATCH_SIZE = 500
FLUSH_INTERVAL_MS = 30_000


class ParquetBatchWriter(KeyedProcessFunction):
    """
    Buffers incoming records and periodically writes them
    as compressed Parquet files to SeaweedFS S3 storage.

    Designed for a single key per writer with parallelism 1.
    """

    def __init__(self, output_prefix: str):
        self.output_prefix = output_prefix.rstrip("/")
        self.batch = []
        self.s3_client = None
        self.timer_registered = False

    def open(self, runtime_context):
        """Initialize the S3 client when the operator starts."""

        self.s3_client = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
            region_name="us-east-1",
        )

        logger.info(
            "Parquet writer initialized: bucket=%s, prefix=%s",
            S3_BUCKET,
            self.output_prefix,
        )

    def process_element(self, value, ctx):
        """Buffer records and flush when the batch reaches its limit."""

        self.batch.append(value)

        uploaded = None

        if len(self.batch) >= BATCH_SIZE:
            uploaded = self._flush()

        # Start a timer only when there are buffered records.
        if self.batch and not self.timer_registered:
            timer = (
                ctx.timer_service().current_processing_time()
                + FLUSH_INTERVAL_MS
            )

            ctx.timer_service().register_processing_time_timer(timer)
            self.timer_registered = True

        # Emit zero or one confirmation records.
        return [uploaded] if uploaded is not None else []

    def on_timer(self, timestamp, ctx):
        """Flush buffered records when the processing-time timer fires."""

        self.timer_registered = False

        uploaded = self._flush()

        return [uploaded] if uploaded is not None else []

    def _flush(self):
        """Convert the current batch to Parquet and upload it to S3."""

        if not self.batch:
            return None

        records = self.batch

        # Convert Python dictionaries into an Arrow table.
        table = pa.Table.from_pylist(records)

        # Serialize the table into an in-memory Parquet buffer.
        buffer = pa.BufferOutputStream()

        pq.write_table(
            table,
            buffer,
            compression="snappy",
        )

        parquet_bytes = buffer.getvalue().to_pybytes()

        # Generate a unique filename.
        timestamp = datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%S%fZ"
        )

        filename = f"{timestamp}-{uuid.uuid4().hex}.parquet"

        object_key = f"{self.output_prefix}/{filename}"

        # Upload the Parquet file to SeaweedFS.
        self.s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=object_key,
            Body=parquet_bytes,
            ContentType="application/vnd.apache.parquet",
        )

        record_count = len(records)

        # Clear the batch only after a successful upload.
        self.batch = []

        logger.info(
            "Uploaded Parquet file: s3://%s/%s (%s records)",
            S3_BUCKET,
            object_key,
            record_count,
        )

        return {
            "s3_uri": f"s3://{S3_BUCKET}/{object_key}",
            "records": record_count,
        }

    def close(self):
        """Attempt a final flush when the operator shuts down."""

        self._flush()
