from datetime import datetime

NOMS = ["amount", "heure", "nb_60s", "nb_villes_5min", "ecart_s", "petit_precedent"]

# paiements récents de chaque carte : carte -> [(secondes, ville, montant), ...]
historique = {}


def features(tx):
    """Les 6 chiffres qui décrivent le comportement récent de la carte."""
    carte = tx["card_id"]
    montant = float(tx["amount"])
    moment = datetime.fromisoformat(tx["ts"])
    secondes = (moment - datetime(2000, 1, 1)).total_seconds()

    # on ne garde que les 5 dernières minutes
    recents = [p for p in historique.get(carte, []) if secondes - p[0] <= 300]

    nb_60s = 1 + sum(1 for p in recents if secondes - p[0] <= 60)
    villes = {p[1] for p in recents} | {tx["city"]}
    petit_precedent = 1 if any(secondes - p[0] <= 120 and p[2] < 500 for p in recents) else 0
    ecart = secondes - recents[-1][0] if recents else 300

    historique[carte] = recents + [(secondes, tx["city"], montant)]

    return {
        "amount": montant,
        "heure": moment.hour,
        "nb_60s": nb_60s,
        "nb_villes_5min": len(villes),
        "ecart_s": ecart,
        "petit_precedent": petit_precedent,
    }
