import csv
import json
import uuid


def read_csv(path):
    with open(path, newline="") as f:
        yield from csv.DictReader(f)


def read_kafka(server, topic, wait):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=server,
        group_id="ml-" + uuid.uuid4().hex[:8],     # new group: we reread everything from the start
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
        consumer_timeout_ms=wait * 1000,           # stop when nothing arrives anymore
    )
    for message in consumer:
        yield message.value


class Report:
    """Counts what a model got right or wrong."""

    def __init__(self, name):
        self.name = name
        self.detected = 0
        self.false_alarms = 0
        self.missed = 0

    def count(self, alert, truth):
        if truth == 1 and alert:
            self.detected += 1
        elif truth == 0 and alert:
            self.false_alarms += 1
        elif truth == 1 and not alert:
            self.missed += 1

    def show(self, label, n):
        d, f, m = self.detected, self.false_alarms, self.missed
        precision = d / (d + f) if d + f else 0
        recall = d / (d + m) if d + m else 0
        print(f"[{label}:{self.name}] n={n} detectees={d} fausses_alertes={f} "
              f"manquees={m} precision={precision:.2f} rappel={recall:.2f}", flush=True)
