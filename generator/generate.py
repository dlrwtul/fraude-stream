import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

N_CARDS = 2000
N_NORMAL = 50000
START = datetime(2026, 11, 1)
DAYS = 7

CITIES = ["Dakar", "Thies", "Saint-Louis", "Touba", "Kaolack", "Ziguinchor"]
MERCHANTS = ["Auchan", "Total Energies", "Orange Shop", "Pharmacie", "Restaurant", "Boutique", "Senelec", "Canal+"]
CHANNELS = ["carte", "wave", "orange_money"]

# chaque carte a sa ville habituelle
home_city = {f"C{i:05d}": random.choice(CITIES) for i in range(N_CARDS)}
cards = list(home_city)
rows = []


def add(when, card, city, amount, is_fraud=0, fraud_type=""):
    rows.append({
        "ts": when.strftime("%Y-%m-%dT%H:%M:%S"),
        "card_id": card,
        "merchant": random.choice(MERCHANTS),
        "city": city,
        "channel": random.choice(CHANNELS),
        "amount": round(amount),
        "is_fraud": is_fraud,
        "fraud_type": fraud_type,
    })


def random_time():
    return START + timedelta(seconds=random.randint(0, DAYS * 86400))


# paiements normaux
for _ in range(N_NORMAL):
    card = random.choice(cards)
    when = random_time()
    add(when, card, home_city[card], random.lognormvariate(8.5, 0.9))

# "rafale" : 6 paiements espacés de 8 secondes
for card in random.sample(cards, 25):
    start = random_time()
    for k in range(6):
        add(start + timedelta(seconds=k * 8), card, home_city[card], random.randint(2000, 15000), 1, "rafale")

# "test_gros_achat" : deux micro-paiements, puis un très gros
for card in random.sample(cards, 25):
    start = random_time()
    add(start, card, home_city[card], random.randint(100, 400), 1, "test_gros_achat")
    add(start + timedelta(seconds=25), card, home_city[card], random.randint(100, 400), 1, "test_gros_achat")
    add(start + timedelta(seconds=70), card, home_city[card], random.randint(400000, 900000), 1, "test_gros_achat")

# "voyage_impossible" : deux villes différentes, à 3 minutes d'intervalle
for card in random.sample(cards, 25):
    start = random_time()
    city1 = home_city[card]
    city2 = random.choice([c for c in CITIES if c != city1])
    add(start, card, city1, random.randint(5000, 40000), 1, "voyage_impossible")
    add(start + timedelta(minutes=3), card, city2, random.randint(5000, 40000), 1, "voyage_impossible")

rows.sort(key=lambda r: r["ts"])
for i, row in enumerate(rows):
    row["tx_id"] = f"T{i:07d}"

folder = Path(__file__).resolve().parent.parent / "data"
folder.mkdir(exist_ok=True)
columns = ["tx_id", "ts", "card_id", "merchant", "city", "channel", "amount", "is_fraud", "fraud_type"]

with open(folder / "transactions.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=columns)
    writer.writeheader()
    writer.writerows(rows)

n_fraud = sum(r["is_fraud"] for r in rows)
print(f"{len(rows)} transactions dont {n_fraud} fraudes -> data/transactions.csv")
