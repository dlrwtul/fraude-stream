package fraud;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

public class Transaction {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public String txId;
    public String cardId;
    public String merchant;
    public String city;
    public String channel;
    public String fraudType;
    public long ts;          // milliseconds
    public double amount;
    public int isFraud;

    public Transaction() {}

    public static Transaction fromJson(String json) throws Exception {
        JsonNode n = MAPPER.readTree(json);
        Transaction t = new Transaction();
        t.txId = n.get("tx_id").asText();
        t.cardId = n.get("card_id").asText();
        t.merchant = n.get("merchant").asText();
        t.city = n.get("city").asText();
        t.channel = n.get("channel").asText();
        t.fraudType = n.get("fraud_type").asText();
        t.amount = n.get("amount").asDouble();
        t.isFraud = n.get("is_fraud").asInt();
        t.ts = LocalDateTime.parse(n.get("ts").asText()).toInstant(ZoneOffset.UTC).toEpochMilli();
        return t;
    }

    // Esper reads the properties through these getters
    public String getTxId() { return txId; }
    public String getCardId() { return cardId; }
    public String getMerchant() { return merchant; }
    public String getCity() { return city; }
    public String getChannel() { return channel; }
    public String getFraudType() { return fraudType; }
    public long getTs() { return ts; }
    public double getAmount() { return amount; }
    public int getIsFraud() { return isFraud; }
}
