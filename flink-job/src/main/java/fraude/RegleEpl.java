package fraude;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

// une ligne de la table `regles_epl` de PostgreSQL
public class RegleEpl {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public int ruleId;
    public String ruleName;
    public String epl;
    public boolean active;

    public RegleEpl() {}

    public static RegleEpl fromJson(String json) throws Exception {
        JsonNode n = MAPPER.readTree(json);
        RegleEpl r = new RegleEpl();
        r.ruleId = n.get("rule_id").asInt();
        r.ruleName = n.get("rule_name").asText();
        r.epl = n.get("epl").asText();
        r.active = n.get("active").asBoolean();
        return r;
    }

    @Override
    public String toString() {
        return "RegleEpl{" + ruleId + ", " + ruleName + ", active=" + active + "}";
    }
}
