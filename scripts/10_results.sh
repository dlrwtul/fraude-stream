#!/bin/bash
# Summary of what each detector found.
source "$(dirname "$0")/config.sh"

# counts the distinct cards in the alerts that match a pattern (the card is the 4th word of the line)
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
