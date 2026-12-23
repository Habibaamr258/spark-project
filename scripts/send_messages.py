"""Send test messages to the Kafka topic, in the same format NiFi publishes.

For testing only: the project's real data comes from Open Library through NiFi.
Needs only Python and the running Kafka container (nothing to install).

    python scripts/send_messages.py                                  asks what to send
    python scripts/send_messages.py --kind edit-book --count 5
    python scripts/send_messages.py --kind add-book --minutes-ago 10   a late record
    python scripts/send_messages.py --bad                            broken records Spark must skip
"""
import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

CONTAINER = "openlibrary-kafka"
PRODUCER = "/opt/kafka/bin/kafka-console-producer.sh"


def build_messages(kind, count, minutes_ago):
    # Open Library timestamps are UTC with no time zone, so ours are too.
    when = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    stamp = when.strftime("%Y-%m-%dT%H:%M:%S.%f")
    run = int(time.time() * 1000)
    return [json.dumps({"id": f"test-{run}-{i}", "kind": kind, "timestamp": stamp})
            for i in range(1, count + 1)]


def bad_messages():
    return [
        "not json",
        json.dumps({"id": "bad-no-kind", "timestamp": "2026-12-09T17:03:40"}),
        json.dumps({"id": "bad-no-time", "kind": "add-book"}),
    ]


def send(messages, topic):
    """One line = one Kafka message."""
    cmd = ["docker", "exec", "-i", CONTAINER, PRODUCER,
           "--bootstrap-server", "localhost:9092", "--topic", topic]
    try:
        done = subprocess.run(cmd, input="\n".join(messages) + "\n",
                              capture_output=True, text=True, encoding="utf-8")
    except FileNotFoundError:
        sys.exit("Docker was not found. Is Docker Desktop installed?")
    # The producer can print an error and still exit with 0, so check both.
    if done.returncode != 0 or "ERROR" in done.stdout + done.stderr:
        sys.exit("Not sent. Is Kafka running? (scripts\\start-kafka.bat)\n" + done.stderr.strip())


def ask(question, default):
    return input(f"{question} [{default}]: ").strip() or default


def count_type(text):
    n = int(text)
    if n < 1:
        raise argparse.ArgumentTypeError("must be 1 or more")
    return n


def main():
    p = argparse.ArgumentParser(description="Send test messages to Kafka")
    p.add_argument("--kind", default="edit-book")
    p.add_argument("--count", type=count_type, default=1)
    p.add_argument("--minutes-ago", type=float, default=0, help="event time in the past = a late record")
    p.add_argument("--bad", action="store_true", help="send 3 broken records instead")
    p.add_argument("--topic", default="openlibrary-changes")
    args = p.parse_args()

    if len(sys.argv) == 1:
        try:
            args.kind = ask("Kind (add-book, edit-book, ... or 'bad' for broken records)", args.kind)
            args.bad = args.kind == "bad"
            if not args.bad:
                args.count = count_type(ask("How many", "1"))
                args.minutes_ago = float(ask("How many minutes ago did it happen (0 = now)", "0"))
        except (ValueError, argparse.ArgumentTypeError):
            sys.exit("Please type a number (1 or more messages).")

    messages = bad_messages() if args.bad else build_messages(args.kind, args.count, args.minutes_ago)
    send(messages, args.topic)
    print(f"Sent {len(messages)} message(s) to '{args.topic}':")
    for m in messages:
        print("  " + m)


if __name__ == "__main__":
    main()
