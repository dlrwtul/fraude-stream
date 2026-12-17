import argparse

import numpy as np
from capymoa.classifier import AdaptiveRandomForestClassifier, HoeffdingTree
from capymoa.core import LabeledInstance
from capymoa.stream import Schema

from features import FEATURE_NAMES, features
from stream import Report, read_csv, read_kafka

parser = argparse.ArgumentParser()
parser.add_argument("--csv", help="read a file instead of Kafka")
parser.add_argument("--threshold", type=float, default=0.5)
parser.add_argument("--wait", type=int, default=60, help="seconds without a message before stopping")
args = parser.parse_args()

# les colonnes : 6 nombres et la classe (0 = normale, 1 = fraude)
schema = Schema.from_custom(FEATURE_NAMES + ["class"], target="class", categories={"class": ["0", "1"]}, name="fraud")

models = {
    "HoeffdingTree": HoeffdingTree(schema),
    "AdaptiveRandomForest": AdaptiveRandomForestClassifier(schema),
}
reports = {name: Report(name) for name in models}

transactions = read_csv(args.csv) if args.csv else read_kafka("localhost:9092", "transactions", args.wait)
print("[CAPYMOA] démarré", flush=True)

n = 0
for tx in transactions:
    x = features(tx)
    truth = int(tx["is_fraud"])
    instance = LabeledInstance.from_array(schema, np.array(list(x.values())), truth)

    for name, model in models.items():
        proba = model.predict_proba(instance)                  # 1. il devine sans connaître la réponse
        score = proba[1] if proba is not None and len(proba) > 1 else 0
        reports[name].count(score > args.threshold, truth)     # 2. avait-il raison ?
        model.train(instance)                                  # 3. il apprend la vraie réponse

    n += 1
    if n % 10000 == 0:
        for report in reports.values():
            report.show("CAPYMOA", n)

print("[CAPYMOA] flux terminé", flush=True)
for report in reports.values():
    report.show("CAPYMOA", n)
