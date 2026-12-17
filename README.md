# fraude-stream

Détection de fraude bancaire sur un flux de transactions, de bout en bout : Kafka, Flink, PostgreSQL, puis des modèles qui apprennent en continu avec MOA, CapyMOA et River.

Projet de M2 BI (UCAD). Les montants sont en FCFA, les villes sont sénégalaises, les données sont générées.

## Ce que fait le projet

Un script génère 50 275 transactions : 50 000 normales et 275 fraudes de trois types.

| Type de fraude | Ce qu'on voit |
| --- | --- |
| rafale | 6 paiements d'une même carte en 40 secondes |
| test_gros_achat | deux micro-paiements, puis un montant énorme dans les 2 minutes |
| voyage_impossible | deux villes différentes à 3 minutes d'intervalle |

Ces transactions sont envoyées dans Kafka, puis lues en parallèle par cinq détecteurs :

```
                                  PostgreSQL ── Debezium ──┐
                                  (seuils, règles Esper)   │ changements à chaud
                                                           ▼
 generer.py ──► producer.py ──► Kafka ──────────────────► Flink
  (CSV)                      topic "transactions"          ├─ motifs CEP
                                  │                        ├─ seuils de montant
                                  │                        └─ règles Esper (EPL)
                                  │
                                  ├────────────────────► MOA       (Java)
                                  ├────────────────────► CapyMOA   (Python)
                                  └────────────────────► River     (Python, alternative)
```

- **Flink** détecte avec des règles écrites à la main. Les seuils et les règles Esper sont dans PostgreSQL : on les change avec un `UPDATE`, sans relancer le job.
- **MOA, CapyMOA et River** apprennent seuls ce qu'est une fraude. Pour chaque transaction, le modèle donne d'abord son avis, on compte s'il avait raison, puis on lui montre la vraie réponse pour qu'il apprenne.
- Les trois modèles lisent le même topic mais ne parlent pas à Flink : ils affichent seulement leurs compteurs.

## Ce qu'il y a dans le dépôt

```
donnees/generer.py     génère data/transactions.csv
kafka/producer.py      envoie le CSV dans Kafka
flink-job/             le job Flink (Java, Maven)
ml/features.py         les 6 chiffres calculés pour chaque transaction
ml/MoaEnLigne.java     MOA
ml/capymoa_en_ligne.py CapyMOA
ml/river_en_ligne.py   River
sql/init.sql           tables seuils et regles_epl
connect/postgres.json  configuration de Debezium (le CDC)
scripts/               un script par étape, plus tout_lancer.sh
```

## Les 6 chiffres que les modèles regardent

Un paiement seul ne dit presque rien. Ce qui trahit un fraudeur, c'est son comportement des dernières minutes. `ml/features.py` calcule donc, pour chaque transaction :

| Chiffre | Sens | Fraude qu'il révèle |
| --- | --- | --- |
| `amount` | le montant | gros achat |
| `heure` | l'heure (0 à 23) | activité inhabituelle |
| `nb_60s` | paiements de la carte sur la dernière minute | rafale |
| `nb_villes_5min` | villes différentes sur 5 minutes | voyage impossible |
| `ecart_s` | secondes depuis le paiement précédent | rafale |
| `petit_precedent` | 1 si un paiement de moins de 500 dans les 2 dernières minutes | test avant gros achat |

Ces chiffres n'utilisent que le passé de la carte, comme en temps réel. Le fichier `MoaEnLigne.java` refait les mêmes calculs en Java.

## Installation

Pensé pour Ubuntu ou Debian (installation avec `apt`). Il faut un accès à Internet et les droits `sudo`.

```bash
git clone https://github.com/dlrwtul/fraude-stream.git
cd fraude-stream
./scripts/00_installer.sh
```

Le script installe ce qui manque et laisse le reste tranquille :

| Outil | Version | Où |
| --- | --- | --- |
| Java | 17 | `apt` |
| Maven, PostgreSQL | dernières | `apt` |
| Kafka | 4.0.0 | `~/kafka_2.13-4.0.0` |
| Flink | 2.3.0 | `~/flink-2.3.0` |
| Debezium (connecteur PostgreSQL) | 3.5.2.Final | `connect/plugins` |
| kafka-python et River | | `venv/` |
| CapyMOA | | `venv-capymoa/` |

Si tu as déjà Kafka ou Flink ailleurs, indique leur dossier :

```bash
export KAFKA_HOME=/chemin/vers/kafka
export FLINK_HOME=/chemin/vers/flink
```

Si une version n'existe plus au téléchargement, change-la de la même façon (`KAFKA_VERSION`, `FLINK_VERSION`, `DEBEZIUM_VERSION`). Pour le connecteur Kafka de Flink et Esper, les versions sont dans `flink-job/pom.xml`.

## Lancer tout d'un coup

```bash
./scripts/tout_lancer.sh
```

Après un redémarrage de l'ordinateur, c'est la seule commande à taper. Elle arrête ce qui traîne, enchaîne les étapes ci-dessous, attend la fin du calcul (environ 4 minutes) et affiche les résultats. Les journaux sont dans `logs/`.

## Lancer étape par étape

Chaque script fait une chose et s'arrête dès qu'il y a une erreur.

| Étape | Commande | Ce qui se passe |
| --- | --- | --- |
| 1 | `./scripts/01_postgres.sh` | démarre PostgreSQL, crée la base `fraude` et les deux tables de règles |
| 2 | `./scripts/02_kafka.sh` | démarre Kafka, recrée le topic `transactions` (3 partitions) |
| 3 | `./scripts/03_connect.sh` | démarre Kafka Connect et Debezium, qui recopient les tables dans Kafka |
| 4 | `./scripts/04_donnees.sh` | génère `data/transactions.csv` |
| 5 | `./scripts/05_flink.sh` | compile le job, démarre Flink et lance le job |
| 6 | `./scripts/06_moa.sh` | lance MOA en arrière-plan |
| 7 | `./scripts/07_capymoa.sh` | lance CapyMOA en arrière-plan |
| 8 | `./scripts/08_river.sh` | lance River en arrière-plan |
| 9 | `./scripts/09_producteur.sh` | envoie les transactions dans Kafka (environ 2 minutes) |
| 10 | `./scripts/10_resultats.sh` | affiche les résultats |

Les étapes 6 à 8 attendent les messages, donc lance-les avant l'étape 9. Pour suivre un modèle en direct : `tail -f logs/moa.log`.

Pour tout arrêter : `./scripts/arreter.sh`.

## Résultats attendus

Chaque modèle affiche : fraudes détectées, fausses alertes, fraudes manquées, précision et rappel.

Voici ce qu'on obtient sur ces données, avec le seuil de 0,5 (0,3 pour River, dont les scores sont plus bas) :

| Modèle | Détectées | Fausses alertes | Manquées | Précision | Rappel |
| --- | --- | --- | --- | --- | --- |
| MOA, arbre de Hoeffding | 164 | 23 | 111 | 0,88 | 0,60 |
| MOA, forêt adaptative | 185 | 9 | 90 | 0,95 | 0,67 |
| CapyMOA, arbre de Hoeffding | 171 | 16 | 104 | 0,91 | 0,62 |
| CapyMOA, forêt adaptative | 185 | 9 | 90 | 0,95 | 0,67 |
| River, arbre de Hoeffding | 4 | 5 | 271 | 0,44 | 0,01 |
| River, forêt adaptative | 135 | 20 | 140 | 0,87 | 0,49 |

Le rappel plafonne autour de 0,6 à 0,7 pour une raison simple : les premières transactions d'une fraude ressemblent à des transactions normales. Il faut quelques paiements avant que la rafale soit visible. L'arbre de River ne trouve presque rien ici : il n'arrive pas à isoler les fraudes, très rares dans ce flux. Sa forêt s'en sort mieux.

Côté Flink, `10_resultats.sh` doit montrer 25 cartes pour chacun des trois motifs, que ce soit en CEP ou en Esper. Le seuil de montant attrape les 25 gros achats.

## Le CDC avec Debezium : PostgreSQL vers Kafka

CDC veut dire « Change Data Capture ». C'est **Debezium** qui le fait : il lit le journal de PostgreSQL et chaque ligne modifiée devient un message Kafka. C'est ce qui permet de changer un seuil ou une règle avec un simple `UPDATE`, sans toucher à Flink.

```
UPDATE seuils ...  ──►  journal PostgreSQL  ──►  Debezium  ──►  topic bank.public.seuils      ──►  Flink
INSERT regles_epl  ──►  (wal_level=logical)      (dans Kafka     topic bank.public.regles_epl      (SeuilsFunction,
                                                  Connect)                                          EsperRegles)
```

Où est chaque morceau :

| Morceau | Fichier |
| --- | --- |
| les deux tables surveillées | `sql/init.sql` |
| le journal en mode `logical`, base `fraude` | `scripts/01_postgres.sh` |
| le connecteur Debezium (téléchargé par `00_installer.sh` dans `connect/plugins/`) | `connect/postgres.json` |
| démarrage de Kafka Connect et création du connecteur | `scripts/03_connect.sh` |
| la lecture des deux topics côté Flink | `FraudJob.java` |
| ce que Flink fait des seuils et des règles | `SeuilsFunction.java` et `EsperRegles.java` |

Les réglages importants de `connect/postgres.json` (le JSON n'accepte pas de commentaires, donc ils sont ici) :

| Réglage | Rôle |
| --- | --- |
| `connector.class` | le connecteur Debezium pour PostgreSQL |
| `table.include.list` | les tables surveillées : `seuils` et `regles_epl` |
| `topic.prefix` | préfixe des topics Kafka, d'où `bank.public.seuils` |
| `plugin.name` | `pgoutput`, le format de journal intégré à PostgreSQL |
| `slot.name`, `publication.name` | le « signet » de lecture que Debezium garde dans PostgreSQL |
| `snapshot.mode` | `initial` : au premier démarrage, Debezium envoie d'abord toutes les lignes existantes |
| `decimal.handling.mode` | `double` : sans cela les montants arrivent encodés en texte |
| `transforms.unwrap` | ne garde que la nouvelle valeur de la ligne, au lieu de l'enveloppe complète de Debezium |

Le fichier `connect/worker.properties` n'est pas dans le dépôt : `03_connect.sh` le recrée à chaque lancement avec le bon chemin vers `connect/plugins`.

Pour vérifier que le CDC marche :

```bash
# le connecteur doit être RUNNING
curl -s http://localhost:8083/connectors/fraude-cdc/status

# les lignes de la table apparaissent dans Kafka
$KAFKA_HOME/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic bank.public.seuils --from-beginning --timeout-ms 5000

# puis change le seuil et relance la commande précédente : une nouvelle ligne arrive
sudo -u postgres psql -d fraude -c "UPDATE seuils SET max_amount = 800000 WHERE rule_id = 1;"
```

## Changer les règles sans relancer Flink

Les règles sont dans PostgreSQL. Debezium envoie chaque modification dans Kafka, et Flink la prend en compte aussitôt.

```bash
# changer le seuil de montant
sudo -u postgres psql -d fraude -c "UPDATE seuils SET max_amount = 800000 WHERE rule_id = 1;"

# désactiver une règle Esper, puis la réactiver
sudo -u postgres psql -d fraude -c "UPDATE regles_epl SET active = FALSE WHERE rule_name = 'voyage_impossible';"
sudo -u postgres psql -d fraude -c "UPDATE regles_epl SET active = TRUE WHERE rule_name = 'voyage_impossible';"

# la rafale dès 3 paiements au lieu de 5
sudo -u postgres psql -d fraude -c "UPDATE regles_epl SET epl = 'select cardId, count(*) as nb from Transaction#time(60 sec) group by cardId having count(*) >= 3' WHERE rule_name = 'rafale';"

# ajouter une règle
sudo -u postgres psql -d fraude -c "INSERT INTO regles_epl (rule_id, rule_name, epl, active) VALUES (4, 'gros_montant', 'select cardId, ts from Transaction(amount > 300000)', TRUE);"
```

Les messages `[REGLE] déployée` apparaissent dans `$FLINK_HOME/log/*.out`.

## Essayer les modèles sans Kafka

Pour tester seulement l'apprentissage, il suffit de Python et de Java (CapyMOA en a besoin) :

```bash
python3 -m venv venv && venv/bin/pip install -r requirements.txt
python3 -m venv venv-capymoa && venv-capymoa/bin/pip install -r requirements-capymoa.txt
python3 donnees/generer.py
cd ml
../venv-capymoa/bin/python capymoa_en_ligne.py --csv ../data/transactions.csv
../venv/bin/python river_en_ligne.py --csv ../data/transactions.csv
```

Chaque script accepte `--seuil` pour changer le seuil d'alerte.

## Étiquettes et limites

Les étiquettes (`is_fraud`) sont posées par `generer.py` au moment de créer les données : toutes les transactions d'un scénario de fraude valent 1. Dans la vraie vie, l'étiquette arrive tard (réclamation du client) et n'est jamais parfaite. Ici, le modèle la reçoit tout de suite, ce qui rend les résultats plus favorables qu'en réel.

La colonne `heure` n'apporte rien sur ces données générées. Elle est gardée parce qu'elle est classique en détection de fraude.

## Si ça ne marche pas

| Symptôme | Piste |
| --- | --- |
| `Kafka ne démarre pas` | regarde `logs/kafka.log` ; un autre Kafka occupe peut-être le port 9092 |
| `le connecteur ne tourne pas` | regarde `logs/connect.log` ; vérifie que `wal_level` vaut `logical` (`sudo -u postgres psql -c "SHOW wal_level"`) |
| la compilation Maven échoue | regarde `logs/maven.log` ; une version du pom (`kafka.connector.version`, `esper.version`) n'existe peut-être pas |
| les chiffres des modèles sont trop grands | un ancien processus lit encore le topic : lance `./scripts/arreter.sh` puis recommence |
| `moa.jar introuvable` | `venv-capymoa` n'est pas installé : relance `00_installer.sh` |
