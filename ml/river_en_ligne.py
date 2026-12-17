import argparse

from river import forest, tree

from features import features
from flux import Bilan, lire_csv, lire_kafka

parser = argparse.ArgumentParser()
parser.add_argument("--csv", help="lire un fichier au lieu de Kafka")
parser.add_argument("--seuil", type=float, default=0.3, help="River donne des scores plus bas que MOA")
parser.add_argument("--attente", type=int, default=60, help="secondes sans message avant l'arrêt")
args = parser.parse_args()

modeles = {
    "HoeffdingTree": tree.HoeffdingTreeClassifier(grace_period=200),
    "AdaptiveRandomForest": forest.ARFClassifier(n_models=10, seed=1),
}
bilans = {nom: Bilan(nom) for nom in modeles}

transactions = lire_csv(args.csv) if args.csv else lire_kafka("localhost:9092", "transactions", args.attente)
print("[RIVER] démarré", flush=True)

n = 0
for tx in transactions:
    x = features(tx)
    vraie = int(tx["is_fraud"])

    for nom, modele in modeles.items():
        score = modele.predict_proba_one(x).get(1, 0)    # dictionnaire vide tant que rien n'est appris
        bilans[nom].compter(score > args.seuil, vraie)
        modele.learn_one(x, vraie)

    n += 1
    if n % 10000 == 0:
        for bilan in bilans.values():
            bilan.afficher("RIVER", n)

print("[RIVER] flux terminé", flush=True)
for bilan in bilans.values():
    bilan.afficher("RIVER", n)
