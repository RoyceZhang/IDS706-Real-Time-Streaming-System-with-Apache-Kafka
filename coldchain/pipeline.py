"""Kafka producer and independent sink and processing consumer groups."""

import argparse
import json
import logging
import signal
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from threading import Event, Thread
from typing import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .events import ColdRooms, Reading
from .store import analyze_reading, connect, initialize, save_reading

TOPIC = "coldchain.telemetry.v1"
SINK_GROUP = "coldchain-sqlite-v1"
PROCESSOR_GROUP = "coldchain-anomaly-v1"
LOG = logging.getLogger(__name__)


def ensure_topic(bootstrap: str) -> None:
    client = AdminClient({"bootstrap.servers": bootstrap})
    topic = NewTopic(TOPIC, 3, 1, config={"retention.ms": "86400000"})
    result = client.create_topics([topic], operation_timeout=5, request_timeout=8)[TOPIC]
    try:
        result.result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def produce(bootstrap: str, stop: Event) -> None:
    source = ColdRooms()
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "message.timeout.ms": 8000,
        }
    )
    errors = []

    def delivered(error, _message):
        if error is not None:
            errors.append(error)

    try:
        while not stop.is_set():
            for reading in source.next_batch():
                producer.produce(
                    TOPIC,
                    key=reading.sensor_id,
                    value=json.dumps(asdict(reading)),
                    on_delivery=delivered,
                )
            producer.poll(0)
            if errors:
                raise KafkaException(errors[0])
            stop.wait(1)
    finally:
        undelivered = producer.flush(9)
        if undelivered:
            LOG.warning("%s readings remain unacknowledged", undelivered)


def consume(bootstrap: str, path: Path, stop: Event, group: str, write: Callable) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 200,
        }
    )
    try:
        consumer.subscribe([TOPIC])
        with closing(connect(path)) as db:
            while not stop.is_set():
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                try:
                    reading = Reading.decode(message.key(), message.value())
                except (TypeError, ValueError, OverflowError) as error:
                    LOG.warning("Skipping invalid reading at %s:%s: %s",
                                message.partition(), message.offset(), error)
                else:
                    write(db, reading)

                # Commit only after SQLite accepts the reading. On replay the
                # event ID protects both the row and the sequential model.
                committed = consumer.commit(message=message, asynchronous=False)
                for partition in committed:
                    if partition.error:
                        raise KafkaException(partition.error)
    finally:
        consumer.close()


def run_pipeline(bootstrap: str, path: Path, stop: Event) -> None:
    initialize(path)
    while not stop.is_set():
        try:
            ensure_topic(bootstrap)
            break
        except KafkaException as error:
            LOG.warning("Waiting for Kafka: %s", error)
            stop.wait(2)
    if stop.is_set():
        return

    def supervise(name: str, target: Callable, *args) -> None:
        while not stop.is_set():
            try:
                target(*args)
            except Exception:
                LOG.exception("%s failed; retrying in two seconds", name)
                stop.wait(2)

    roles = (
        ("producer", produce, (bootstrap, stop)),
        ("sqlite-sink", consume, (bootstrap, path, stop, SINK_GROUP, save_reading)),
        ("anomaly-processor", consume, (bootstrap, path, stop, PROCESSOR_GROUP, analyze_reading)),
    )
    workers = [
        Thread(name=name, target=supervise, args=(name, target, *args), daemon=True)
        for name, target, args in roles
    ]
    for worker in workers:
        worker.start()
    try:
        while not stop.wait(1):
            pass
    finally:
        for worker in workers:
            worker.join(timeout=12)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--db", type=Path, default=Path(".runtime/telemetry.sqlite3"))
    args = parser.parse_args()
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    run_pipeline(args.bootstrap, args.db, stop)
