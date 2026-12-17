package fraude;

import java.util.Map;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

// compare chaque montant aux seuils venus de PostgreSQL
public class SeuilsFunction extends BroadcastProcessFunction<Transaction, Rule, Alert> {

    public static final MapStateDescriptor<Integer, Rule> REGLES =
            new MapStateDescriptor<>("regles", Integer.class, Rule.class);

    @Override
    public void processElement(Transaction t, ReadOnlyContext ctx, Collector<Alert> out) throws Exception {
        for (Map.Entry<Integer, Rule> e : ctx.getBroadcastState(REGLES).immutableEntries()) {
            Rule r = e.getValue();
            if (r.active && t.amount > r.maxAmount) {
                out.collect(new Alert(t.cardId, "seuil:" + r.name, "montant=" + t.amount + " > " + r.maxAmount, t.ts));
            }
        }
    }

    @Override
    public void processBroadcastElement(Rule r, Context ctx, Collector<Alert> out) throws Exception {
        ctx.getBroadcastState(REGLES).put(r.ruleId, r);
    }
}
