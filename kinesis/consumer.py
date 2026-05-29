"""Kinesis DSM consumer -- reads events from a Kinesis stream, emits DSM trace spans,
and writes each event to a PostgreSQL events table.

Instrumented with Datadog Data Streams Monitoring (DSM) via dd-trace botocore patch.

DSM requirement: DD_DATA_STREAMS_ENABLED=true must be set before boto3 import.
DSM requirement: StreamARN must be passed to every GetRecords/ListShards/GetShardIterator call.

CONSUMER_LAG_SECONDS env var: set to 2-5 to simulate consumer lag for demo purposes.
PG_* env vars: if set, each consumed event is inserted into the PostgreSQL events table.
"""
import json
import logging
import os
import time
from typing import Any

import psycopg2
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

# Set DD env vars before importing boto3 -- dd-trace patches botocore on import
os.environ.setdefault('DD_DATA_STREAMS_ENABLED', 'true')
os.environ.setdefault('DD_SERVICE', 'kinesis-dsm-consumer')
os.environ.setdefault('DD_ENV', os.environ.get('DD_ENV', 'demo'))

import ddtrace  # noqa: E402 -- must follow env var setup
ddtrace.patch_all()

import boto3  # noqa: E402 -- must follow ddtrace.patch_all()

log = logging.getLogger(__name__)

STREAM_NAME = os.environ['KINESIS_STREAM_NAME']
# StreamARN required for DSM checkpoint propagation -- StreamName alone causes silent failures
STREAM_ARN = os.environ['KINESIS_STREAM_ARN']
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')
LAG_SECONDS = float(os.environ.get('CONSUMER_LAG_SECONDS', '0'))
POLL_INTERVAL = float(os.environ.get('POLL_INTERVAL_SECONDS', '0.5'))

PG_HOST = os.environ.get('PG_HOST')
PG_PORT = int(os.environ.get('PG_PORT', '5432'))
PG_DB = os.environ.get('PG_DB')
PG_USER = os.environ.get('PG_USER')
PG_PASSWORD = os.environ.get('PG_PASSWORD')

kinesis = boto3.client('kinesis', region_name=AWS_REGION)

_db_conn: psycopg2.extensions.connection | None = None


def _init_db() -> None:
    """Opens a persistent connection to PostgreSQL if PG_* env vars are configured."""
    global _db_conn
    if not all([PG_HOST, PG_DB, PG_USER, PG_PASSWORD]):
        log.warning("PG_HOST/PG_DB/PG_USER/PG_PASSWORD not set -- DB write disabled")
        return
    _db_conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    _db_conn.autocommit = True
    log.info("PostgreSQL connected: %s:%d/%s", PG_HOST, PG_PORT, PG_DB)


def write_to_db(event: dict[str, Any]) -> None:
    """Inserts a consumed event into the PostgreSQL events table.

    Args:
        event: The deserialized event payload from Kinesis.
    """
    if _db_conn is None:
        return
    try:
        with _db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO events (event_type, user_id, order_id, amount, event_timestamp)
                VALUES (%(event_type)s, %(user_id)s, %(order_id)s, %(amount)s, %(event_timestamp)s)
                """,
                event,
            )
    except psycopg2.Error as err:
        log.error("DB insert failed: %s", err)


def get_shards() -> list[str]:
    """Returns the list of shard IDs for the configured Kinesis stream.

    Returns:
        A list of shard ID strings.

    Raises:
        ClientError: If the Kinesis ListShards call fails.
    """
    try:
        response = kinesis.list_shards(
            StreamName=STREAM_NAME,
            StreamARN=STREAM_ARN,           # Required for DSM
        )
    except ClientError as err:
        log.error("Kinesis ListShards failed: %s", err)
        raise
    return [s['ShardId'] for s in response['Shards']]


def get_shard_iterator(shard_id: str) -> str:
    """Returns a LATEST shard iterator for the given shard ID.

    Args:
        shard_id: The Kinesis shard identifier.

    Returns:
        A shard iterator string pointing to the latest position in the shard.

    Raises:
        ClientError: If the Kinesis GetShardIterator call fails.
    """
    try:
        response = kinesis.get_shard_iterator(
            StreamName=STREAM_NAME,
            StreamARN=STREAM_ARN,           # Required for DSM
            ShardId=shard_id,
            ShardIteratorType='LATEST',
        )
    except ClientError as err:
        log.error("Kinesis GetShardIterator failed for shard %s: %s", shard_id, err)
        raise
    return response['ShardIterator']


def consume() -> None:
    """Polls all shards continuously, logs each event, and writes it to PostgreSQL.

    Reads from LATEST position on startup. Optionally sleeps LAG_SECONDS per
    record to simulate a slow consumer for DSM lag demo purposes.
    """
    _init_db()
    shard_ids = get_shards()
    iterators = {sid: get_shard_iterator(sid) for sid in shard_ids}
    log.info("Consumer starting -- stream: %s, shards: %d", STREAM_NAME, len(shard_ids))
    log.info("DSM enabled: %s", os.environ.get('DD_DATA_STREAMS_ENABLED'))
    if LAG_SECONDS > 0:
        log.info("LAG mode: sleeping %ss per record (simulating slow consumer)", LAG_SECONDS)

    count = 0
    while True:
        for shard_id in list(iterators.keys()):
            iterator = iterators[shard_id]
            if not iterator:
                continue
            try:
                response = kinesis.get_records(
                    ShardIterator=iterator,
                    StreamARN=STREAM_ARN,   # Required for DSM
                    Limit=10,
                )
            except ClientError as err:
                log.error("Kinesis GetRecords failed for shard %s: %s", shard_id, err)
                raise
            for record in response['Records']:
                event = json.loads(record['Data'].decode('utf-8'))
                count += 1
                log.info("[%d] Consumed %s user=%s", count, event['event_type'], event['user_id'])
                write_to_db(event)
                if LAG_SECONDS > 0:
                    time.sleep(LAG_SECONDS)
            iterators[shard_id] = response.get('NextShardIterator')
        time.sleep(POLL_INTERVAL)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    consume()
