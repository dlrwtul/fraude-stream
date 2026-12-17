import argparse

import numpy as np
from capymoa.classifier import AdaptiveRandomForestClassifier, HoeffdingTree
from capymoa.core import LabeledInstance
from capymoa.stream import Schema

from features import NOMS, features
from flux import Bilan, lire_csv, lire_kafka

parser = argparse.ArgumentParser()
parser.add_argument("--csv", help="lire un fichier au lieu de Kafka")
parser.add_argument("--seuil", type=float, default=0.5)
parser.add_argument("--attente", type=int, default=60, help="secondes sans message avant l'arrêt")
args = parser.parse_args()

# les colonnes : 6 nombres et la classe (0 = normale, 1 = fraude)
schema = Schema.from_custom(NOMS + ["class"], target="class", categories={"class": ["0", "1"]}, name="fraude")

modeles = {
    "HoeffdingTree": HoeffdingTree(schema),
    "AdaptiveRandomForest": AdaptiveRandomForestClassifier(schema),
}
bilans = {nom: Bilan(nom) for nom in modeles}

transactions = lire_csv(args.csv) if args.csv else lire_kafka("localhost:9092", "transactions", args.attente)
print("[CAPYMOA] démarré", flush=True)

n = 0
for tx in transactions:
    x = features(tx)
    vraie = int(tx["is_fraud"])
    instance = LabeledInstance.from_array(schema, np.array(list(x.values())), vraie)

    for nom, modele in modeles.items():
        proba = modele.predict_proba(instance)
        score = proba[1] if proba is not None and len(proba) > 1 else 0
        bilans[nom].compter(score > args.seuil, vraie)
        modele.train(instance)

    n += 1
    if n % 10000 == 0:
        for bilan in bilans.values():
            bilan.afficher("CAPYMOA", n)

print("[CAPYMOA] flux terminé", flush=True)
for bilan in bilans.values():
    bilan.afficher("CAPYMOA", n)
