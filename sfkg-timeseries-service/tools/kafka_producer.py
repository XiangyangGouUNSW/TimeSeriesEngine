"""Publish synthetic device measurements; no broker or package needed for --dry-run."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import os
import time


def connection(args):
    config = {
        "bootstrap.servers": args.brokers,
        "security.protocol": args.protocol,
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    }
    if args.protocol.startswith("SASL"):
        user = args.user
        secret = os.getenv("TIMESERIES_PRODUCER_SECRET_KEY")
        group_secret = os.getenv("TIMESERIES_PRODUCER_GROUP_SECRET")
        if not user or not (secret or group_secret):
            raise SystemExit("Set --user and TIMESERIES_PRODUCER_SECRET_KEY or TIMESERIES_PRODUCER_GROUP_SECRET")
        config.update({
            "sasl.mechanism": args.mechanism,
            "sasl.username": user,
            "sasl.password": secret or hmac.new(group_secret.encode(), user.encode(), hashlib.sha256).hexdigest(),
        })
    return config


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--brokers")
    p.add_argument("--topic")
    p.add_argument("--user")
    p.add_argument("--protocol", choices=["SASL_SSL", "SASL_PLAINTEXT"], default="SASL_SSL")
    p.add_argument("--mechanism", choices=["SCRAM-SHA-256", "SCRAM-SHA-512"], default="SCRAM-SHA-256")
    p.add_argument("--product", default="pump")
    p.add_argument("--device", default="p01")
    p.add_argument("--name", default="一号泵")
    p.add_argument("--values", type=json.loads, default={"pressure": 420.0, "flow": 12.0})
    p.add_argument("--count", type=int, default=1)
    p.add_argument("--interval-ms", type=int, default=1000)
    p.add_argument("--start", help="ISO 8601; if omitted use current UTC time")
    p.add_argument("--string-properties", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    if args.count < 1 or args.interval_ms < 1 or not isinstance(args.values, dict) or not args.values:
        p.error("count, interval-ms must be positive and values must be a non-empty JSON object")
    start = datetime.fromisoformat(args.start.replace("Z", "+00:00")) if args.start else datetime.now(timezone.utc)
    producer = None
    if not args.dry_run:
        if not args.brokers or not args.topic:
            p.error("--brokers and --topic are required unless --dry-run")
        from confluent_kafka import Producer
        producer = Producer(connection(args))

    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            print(f"ack topic={message.topic()} partition={message.partition()} offset={message.offset()}")

    for i in range(args.count):
        ts = (start + timedelta(milliseconds=i * args.interval_ms)).isoformat(timespec="milliseconds")
        props = [{"device.prop.key": k, "device.prop.ts": ts, "device.prop.value": v}
                 for k, v in args.values.items()]
        body = json.dumps({"productKey": args.product, "deviceKey": args.device, "deviceName": args.name,
                           "properties": json.dumps(props) if args.string_properties else props},
                          ensure_ascii=False, allow_nan=False)
        if producer is None:
            print(body)
        else:
            producer.produce(args.topic, key=args.device.encode(), value=body.encode(), on_delivery=delivered)
            producer.poll(0)
            if i + 1 < args.count:
                time.sleep(args.interval_ms / 1000)
    if producer is not None:
        pending = producer.flush(35)
        if pending or errors:
            raise SystemExit(f"pending={pending}, failures={errors}")


if __name__ == "__main__":
    main()
