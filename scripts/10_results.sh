#!/bin/bash
# Résumé de ce que chaque détecteur a trouvé.
source "$(dirname "$0")/config.sh"

# compte les cartes distinctes dans les alertes qui correspondent au motif (la carte est le 4e mot de la ligne)
count_cards() {
    grep -ah "$1" "$FLINK_HOME"/log/*.out 2>/dev/null | awk '{print $4}' | sort -u | wc -l
}

echo "== Flink : cartes distinctes alertées (attendu : 25 par motif) =="
for rule in rafale test_gros_achat voyage_impossible; do
    echo "  $rule : CEP $(count_cards "ALERTE \[$rule\]"), Esper $(count_cards "ALERTE \[esper:$rule\]")"
done
echo "  seuil de montant : $(count_cards 'ALERTE \[seuil:') cartes"

for name in moa capymoa river; do
    echo "== $name =="
    grep -a "precision=" "$LOGS/$name.log" 2>/dev/null | tail -2
done
