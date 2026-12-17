from datetime import datetime

FEATURE_NAMES = ["amount", "hour", "count_60s", "cities_5min", "gap_s", "small_before"]

# paiements récents de chaque carte : carte -> [(secondes, ville, montant), ...]
history = {}


def features(tx):
    """The 6 numbers that describe a card's recent behaviour."""
    card = tx["card_id"]
    amount = float(tx["amount"])
    moment = datetime.fromisoformat(tx["ts"])
    seconds = (moment - datetime(2000, 1, 1)).total_seconds()

    # on ne garde que les 5 dernières minutes
    recent = [p for p in history.get(card, []) if seconds - p[0] <= 300]

    count_60s = 1 + sum(1 for p in recent if seconds - p[0] <= 60)
    cities = {p[1] for p in recent} | {tx["city"]}
    small_before = 1 if any(seconds - p[0] <= 120 and p[2] < 500 for p in recent) else 0
    gap = seconds - recent[-1][0] if recent else 300

    history[card] = recent + [(seconds, tx["city"], amount)]

    return {
        "amount": amount,
        "hour": moment.hour,
        "count_60s": count_60s,
        "cities_5min": len(cities),
        "gap_s": gap,
        "small_before": small_before,
    }
