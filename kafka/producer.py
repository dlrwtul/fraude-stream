import csv
import json
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

FICHIER = Path(__file__).resolve().parent.parent / "data" / "transactions.csv"
PAUSE = float(sys.argv[1]) if len(sys.argv) > 1 else 0.002   # secondes entre deux envois

producteur = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
    acks="all",
)

total = 0
with open(FICHIER, newline="") as f:
    for ligne in csv.DictReader(f):
        ligne["amount"] = float(ligne["amount"])
        ligne["is_fraud"] = int(ligne["is_fraud"])
        # la carte sert de clé : ses paiements restent dans la même partition, dans l'ordre
        producteur.send("transactions", key=ligne["card_id"], value=ligne)
        total += 1
        if total % 5000 == 0:
            print(total, "envoyées")
        time.sleep(PAUSE)

producteur.flush()
print("terminé :", total, "transactions")
