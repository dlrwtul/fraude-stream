package fraud;

import java.util.Map;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

// compares each amount with the thresholds coming from PostgreSQL
public class ThresholdFunction extends BroadcastProcessFunction<Transaction, ThresholdRule, Alert> {

    public static final MapStateDescriptor<Integer, ThresholdRule> RULES =
            new MapStateDescriptor<>("thresholds", Integer.class, ThresholdRule.class);

    @Override
    public void processElement(Transaction t, ReadOnlyContext ctx, Collector<Alert> out) throws Exception {
        for (Map.Entry<Integer, ThresholdRule> e : ctx.getBroadcastState(RULES).immutableEntries()) {
            ThresholdRule rule = e.getValue();
            if (rule.active && t.amount > rule.maxAmount) {
                out.collect(new Alert(t.cardId, "seuil:" + rule.name, "montant=" + t.amount + " > " + rule.maxAmount, t.ts));
            }
        }
    }

    @Override
    public void processBroadcastElement(ThresholdRule rule, Context ctx, Collector<Alert> out) throws Exception {
        ctx.getBroadcastState(RULES).put(rule.ruleId, rule);
    }
}
