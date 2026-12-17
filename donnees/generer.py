import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

NB_CARTES = 2000
NB_NORMALES = 50000
DEBUT = datetime(2026, 11, 1)
JOURS = 7

VILLES = ["Dakar", "Thies", "Saint-Louis", "Touba", "Kaolack", "Ziguinchor"]
MARCHANDS = ["Auchan", "Total Energies", "Orange Shop", "Pharmacie", "Restaurant", "Boutique", "Senelec", "Canal+"]
CANAUX = ["carte", "wave", "orange_money"]

# chaque carte a sa ville habituelle
ville_de = {f"C{i:05d}": random.choice(VILLES) for i in range(NB_CARTES)}
cartes = list(ville_de)
lignes = []


def ajouter(moment, carte, ville, montant, fraude=0, type_fraude=""):
    lignes.append({
        "ts": moment.strftime("%Y-%m-%dT%H:%M:%S"),
        "card_id": carte,
        "merchant": random.choice(MARCHANDS),
        "city": ville,
        "channel": random.choice(CANAUX),
        "amount": round(montant),
        "is_fraud": fraude,
        "fraud_type": type_fraude,
    })


def moment_au_hasard():
    return DEBUT + timedelta(seconds=random.randint(0, JOURS * 86400))


# paiements normaux
for _ in range(NB_NORMALES):
    carte = random.choice(cartes)
    moment = moment_au_hasard()
    ajouter(moment, carte, ville_de[carte], random.lognormvariate(8.5, 0.9))

# rafale : 6 paiements espacés de 8 secondes
for carte in random.sample(cartes, 25):
    debut = moment_au_hasard()
    for k in range(6):
        ajouter(debut + timedelta(seconds=k * 8), carte, ville_de[carte], random.randint(2000, 15000), 1, "rafale")

# deux micro-paiements puis un gros achat
for carte in random.sample(cartes, 25):
    debut = moment_au_hasard()
    ajouter(debut, carte, ville_de[carte], random.randint(100, 400), 1, "test_gros_achat")
    ajouter(debut + timedelta(seconds=25), carte, ville_de[carte], random.randint(100, 400), 1, "test_gros_achat")
    ajouter(debut + timedelta(seconds=70), carte, ville_de[carte], random.randint(400000, 900000), 1, "test_gros_achat")

# deux villes éloignées à 3 minutes d'intervalle
for carte in random.sample(cartes, 25):
    debut = moment_au_hasard()
    ville1 = ville_de[carte]
    ville2 = random.choice([v for v in VILLES if v != ville1])
    ajouter(debut, carte, ville1, random.randint(5000, 40000), 1, "voyage_impossible")
    ajouter(debut + timedelta(minutes=3), carte, ville2, random.randint(5000, 40000), 1, "voyage_impossible")

lignes.sort(key=lambda l: l["ts"])
for i, ligne in enumerate(lignes):
    ligne["tx_id"] = f"T{i:07d}"

dossier = Path(__file__).resolve().parent.parent / "data"
dossier.mkdir(exist_ok=True)
colonnes = ["tx_id", "ts", "card_id", "merchant", "city", "channel", "amount", "is_fraud", "fraud_type"]

with open(dossier / "transactions.csv", "w", newline="") as f:
    ecrivain = csv.DictWriter(f, fieldnames=colonnes)
    ecrivain.writeheader()
    ecrivain.writerows(lignes)

nb_fraudes = sum(l["is_fraud"] for l in lignes)
print(f"{len(lignes)} transactions dont {nb_fraudes} fraudes -> data/transactions.csv")
