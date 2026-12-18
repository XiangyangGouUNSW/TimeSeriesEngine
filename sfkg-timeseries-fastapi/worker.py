import argparse
import hashlib
import hmac
import json
import logging
import os

from confluent_kafka import Consumer

from catalog import ingest_for_task, task_for

from ingest import InvalidMessage, ServiceError, ingest, service_session


def consumer_config(task, task_id=None):
    prefix = f"TIMESERIES_KAFKA_{task_id}_" if task_id is not None else "TIMESERIES_KAFKA_"
    password = os.environ.get(prefix + "SECRET_KEY")
    if not password:
        group_secret = os.environ[prefix + "GROUP_SECRET"]
        password = hmac.new(group_secret.encode(), task.groupId.encode(), hashlib.sha256).hexdigest()
    return {
        "bootstrap.servers": ",".join(task.brokers),
        "security.protocol": task.securityProtocol,
        "sasl.mechanism": task.saslMechanism,
        "sasl.username": task.groupId,
        "sasl.password": password,
        "group.id": task.groupId,
        "auto.offset.reset": task.offset,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 900000,
    }


def consume(consumer, task, session_factory, task_id=None):
    consumer.subscribe([task.topic])
    try:
        with session_factory() as service:
            poll_records(consumer, task, service, task_id)
    finally:
        consumer.close()


def poll_records(consumer, task, service, task_id=None):
    while True:
        record = consumer.poll(1)
        if record is None:
            continue
        if record.error():
            raise ServiceError("Kafka poll failed")
        try:
            payload = json.loads(record.value())
            if not isinstance(payload, dict):
                raise InvalidMessage("Expected a Kafka JSON object")
            if task_id is None:
                ingest(service, task, payload)
            else:
                ingest_for_task(service, task, task_id, payload)
            committed = consumer.commit(message=record, asynchronous=False)
            if any(partition.error for partition in committed):
                raise ServiceError("Kafka offset commit failed")
        except Exception:
            logging.error("Kafka message failed at partition=%s offset=%s",
                          record.partition(), record.offset())
            raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-id")
    args = parser.parse_args()
    config = task_for(args.task_id)
    consume(Consumer(consumer_config(config, args.task_id)), config, service_session, args.task_id)
