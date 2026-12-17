import argparse

from river import forest, tree

from features import features
from stream import Report, read_csv, read_kafka

parser = argparse.ArgumentParser()
parser.add_argument("--csv", help="read a file instead of Kafka")
parser.add_argument("--threshold", type=float, default=0.3, help="River gives lower scores than MOA")
parser.add_argument("--wait", type=int, default=60, help="seconds without a message before stopping")
args = parser.parse_args()

models = {
    "HoeffdingTree": tree.HoeffdingTreeClassifier(grace_period=200),
    "AdaptiveRandomForest": forest.ARFClassifier(n_models=10, seed=1),
}
reports = {name: Report(name) for name in models}

transactions = read_csv(args.csv) if args.csv else read_kafka("localhost:9092", "transactions", args.wait)
print("[RIVER] démarré", flush=True)

n = 0
for tx in transactions:
    x = features(tx)
    truth = int(tx["is_fraud"])

    for name, model in models.items():
        score = model.predict_proba_one(x).get(1, 0)           # 1. il devine sans connaître la réponse (vide tant qu'il n'a rien appris)
        reports[name].count(score > args.threshold, truth)     # 2. avait-il raison ?
        model.learn_one(x, truth)                              # 3. il apprend la vraie réponse

    n += 1
    if n % 10000 == 0:
        for report in reports.values():
            report.show("RIVER", n)

print("[RIVER] flux terminé", flush=True)
for report in reports.values():
    report.show("RIVER", n)
