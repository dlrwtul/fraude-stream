import csv
import json
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

FILE = Path(__file__).resolve().parent.parent / "data" / "transactions.csv"
PAUSE = float(sys.argv[1]) if len(sys.argv) > 1 else 0.002   # secondes entre deux envois

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
    acks="all",
)

total = 0
with open(FILE, newline="") as f:
    for row in csv.DictReader(f):
        row["amount"] = float(row["amount"])
        row["is_fraud"] = int(row["is_fraud"])
        # la carte sert de clé : ses paiements restent dans la même partition, dans l'ordre
        producer.send("transactions", key=row["card_id"], value=row)
        total += 1
        if total % 5000 == 0:
            print(total, "envoyées")
        time.sleep(PAUSE)

producer.flush()
print("terminé :", total, "transactions")
