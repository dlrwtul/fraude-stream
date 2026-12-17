package fraude;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

// une ligne de la table `seuils` de PostgreSQL
public class Rule {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public int ruleId;
    public String name;
    public double maxAmount;
    public boolean active;

    public Rule() {}

    public static Rule fromJson(String json) throws Exception {
        JsonNode n = MAPPER.readTree(json);
        Rule r = new Rule();
        r.ruleId = n.get("rule_id").asInt();
        r.name = n.get("rule_name").asText();
        r.maxAmount = n.get("max_amount").asDouble();
        r.active = n.get("active").asBoolean();
        return r;
    }
}
