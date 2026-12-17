package fraude;

public class Alert {
    public String cardId;
    public String rule;
    public String detail;
    public long eventTs;

    public Alert() {}

    public Alert(String cardId, String rule, String detail, long eventTs) {
        this.cardId = cardId;
        this.rule = rule;
        this.detail = detail;
        this.eventTs = eventTs;
    }

    @Override
    public String toString() {
        return "ALERTE [" + rule + "] carte=" + cardId + " " + detail;
    }
}
