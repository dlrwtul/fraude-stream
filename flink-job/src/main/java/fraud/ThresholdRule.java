package fraud;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

// une ligne de la table PostgreSQL `thresholds`
public class ThresholdRule {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public int ruleId;
    public String name;
    public double maxAmount;
    public boolean active;

    public ThresholdRule() {}

    public static ThresholdRule fromJson(String json) throws Exception {
        JsonNode n = MAPPER.readTree(json);
        ThresholdRule r = new ThresholdRule();
        r.ruleId = n.get("rule_id").asInt();
        r.name = n.get("rule_name").asText();
        r.maxAmount = n.get("max_amount").asDouble();
        r.active = n.get("active").asBoolean();
        return r;
    }
}
