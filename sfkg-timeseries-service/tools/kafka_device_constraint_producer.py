"""Publish one stage of the device-constraint integration test."""

import argparse
from pathlib import Path
import json
import subprocess
import sys


CASES = {
    "p01-normal": ("p01", {"pressure": 420, "flow": 12}),
    "p02-violation": ("p02", {"pressure": 560, "flow": 15}),
    "p01-special": ("p01", {"pressure": 470, "flow": 12}),
    "p03-pressure": ("p03", {"pressure": 350}),
    "p04-flow": ("p04", {"flow": 15}),
    "p03-flow": ("p03", {"flow": 15}),
    "p04-pressure": ("p04", {"pressure": 320}),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", required=True, choices=CASES)
    parser.add_argument("--brokers")
    parser.add_argument("--topic")
    parser.add_argument("--user")
    parser.add_argument("--protocol", choices=["SASL_SSL", "SASL_PLAINTEXT"], default="SASL_SSL")
    parser.add_argument("--mechanism", choices=["SCRAM-SHA-256", "SCRAM-SHA-512"], default="SCRAM-SHA-256")
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--interval-ms", type=int, default=1000)
    parser.add_argument("--start", help="Optional ISO 8601 timestamp; defaults to current UTC")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if not args.dry_run and not all((args.brokers, args.topic, args.user)):
        parser.error("--brokers, --topic and --user are required for real Kafka publishing")

    device, values = CASES[args.case]
    cmd = [
        sys.executable, str(Path(__file__).with_name("kafka_producer.py")),
        "--product", "pump", "--device", device, "--name", f"Pump {device}",
        "--values", json.dumps(values), "--count", str(args.count),
        "--interval-ms", str(args.interval_ms), "--protocol", args.protocol,
        "--mechanism", args.mechanism,
    ]
    for flag, value in (("--brokers", args.brokers), ("--topic", args.topic),
                        ("--user", args.user), ("--start", args.start)):
        if value:
            cmd.extend((flag, value))
    if args.dry_run:
        cmd.append("--dry-run")
    return subprocess.call(cmd)


if __name__ == "__main__":
    sys.exit(main())
