-- seuils de montant, modifiables pendant que le job tourne
CREATE TABLE IF NOT EXISTS thresholds (
  rule_id    INT PRIMARY KEY,
  rule_name  TEXT NOT NULL,
  max_amount NUMERIC NOT NULL,
  active     BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO thresholds VALUES (1, 'gros_montant', 300000, TRUE)
ON CONFLICT (rule_id) DO UPDATE
  SET rule_name = EXCLUDED.rule_name, max_amount = EXCLUDED.max_amount, active = EXCLUDED.active;

-- règles Esper (EPL), modifiables pendant que le job tourne
CREATE TABLE IF NOT EXISTS epl_rules (
  rule_id   INT PRIMARY KEY,
  rule_name TEXT NOT NULL,
  epl       TEXT NOT NULL,
  active    BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO epl_rules (rule_id, rule_name, epl, active) VALUES
(1, 'rafale',
 'select cardId, count(*) as nb from Transaction#time(60 sec) group by cardId having count(*) >= 5', TRUE),
(2, 'test_gros_achat',
 'select b.cardId as cardId, b.ts as ts from pattern [every a=Transaction(amount < 500) -> b=Transaction(cardId = a.cardId and amount > 300000) where timer:within(2 min)]', TRUE),
(3, 'voyage_impossible',
 'select b.cardId as cardId, b.ts as ts from pattern [every a=Transaction -> b=Transaction(cardId = a.cardId and city != a.city) where timer:within(5 min)]', TRUE)
ON CONFLICT (rule_id) DO UPDATE
  SET rule_name = EXCLUDED.rule_name, epl = EXCLUDED.epl, active = EXCLUDED.active;
