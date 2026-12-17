#!/bin/bash
# Résumé de ce que chaque détecteur a trouvé.
source "$(dirname "$0")/config.sh"

echo "== Flink : cartes distinctes alertées (attendu : 25 par motif) =="
for r in rafale test_gros_achat voyage_impossible; do
    cep=$(grep -ah "ALERTE \[$r\]" "$FLINK_HOME"/log/*.out 2>/dev/null | awk '{print $4}' | sort -u | wc -l)
    esper=$(grep -ah "ALERTE \[esper:$r\]" "$FLINK_HOME"/log/*.out 2>/dev/null | awk '{print $4}' | sort -u | wc -l)
    echo "  $r : CEP $cep, Esper $esper"
done
echo "  seuil de montant : $(grep -ah 'ALERTE \[seuil:' "$FLINK_HOME"/log/*.out 2>/dev/null | awk '{print $4}' | sort -u | wc -l) cartes"

for fichier in moa capymoa river; do
    echo "== $fichier =="
    grep -a "precision=" "$LOGS/$fichier.log" 2>/dev/null | tail -2 || true
done
