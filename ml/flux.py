import csv
import json
import uuid


def lire_csv(chemin):
    with open(chemin, newline="") as f:
        yield from csv.DictReader(f)


def lire_kafka(serveur, topic, attente):
    from kafka import KafkaConsumer

    consommateur = KafkaConsumer(
        topic,
        bootstrap_servers=serveur,
        group_id="ml-" + uuid.uuid4().hex[:8],     # groupe neuf : on relit tout depuis le début
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
        consumer_timeout_ms=attente * 1000,        # on s'arrête quand plus rien n'arrive
    )
    for message in consommateur:
        yield message.value


class Bilan:
    """Compte ce que chaque modèle a bien ou mal deviné."""

    def __init__(self, nom):
        self.nom = nom
        self.detectees = 0
        self.fausses_alertes = 0
        self.manquees = 0

    def compter(self, alerte, vraie):
        if vraie == 1 and alerte:
            self.detectees += 1
        elif vraie == 0 and alerte:
            self.fausses_alertes += 1
        elif vraie == 1 and not alerte:
            self.manquees += 1

    def afficher(self, etiquette, n):
        d, f, m = self.detectees, self.fausses_alertes, self.manquees
        precision = d / (d + f) if d + f else 0
        rappel = d / (d + m) if d + m else 0
        print(f"[{etiquette}:{self.nom}] n={n} detectees={d} fausses_alertes={f} "
              f"manquees={m} precision={precision:.2f} rappel={rappel:.2f}", flush=True)
