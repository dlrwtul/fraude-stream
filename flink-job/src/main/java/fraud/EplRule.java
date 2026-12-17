package fraud;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

// une ligne de la table PostgreSQL `epl_rules`
public class EplRule {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public int ruleId;
    public String ruleName;
    public String epl;
    public boolean active;

    public EplRule() {}

    public static EplRule fromJson(String json) throws Exception {
        JsonNode n = MAPPER.readTree(json);
        EplRule r = new EplRule();
        r.ruleId = n.get("rule_id").asInt();
        r.ruleName = n.get("rule_name").asText();
        r.epl = n.get("epl").asText();
        r.active = n.get("active").asBoolean();
        return r;
    }

    @Override
    public String toString() {
        return "EplRule{" + ruleId + ", " + ruleName + ", active=" + active + "}";
    }
}
