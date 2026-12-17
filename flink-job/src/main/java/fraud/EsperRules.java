package fraud;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

// runs Esper inside Flink, with rules that come from PostgreSQL and change while the job runs
public class EsperRules extends KeyedBroadcastProcessFunction<String, Transaction, EplRule, Alert> {

    public static final MapStateDescriptor<Integer, EplRule> RULES =
            new MapStateDescriptor<>("epl-rules", Integer.class, EplRule.class);

    private transient ListState<Transaction> waiting;
    private transient EsperEngine engine;

    @Override
    public void open(OpenContext ctx) throws Exception {
        waiting = getRuntimeContext().getListState(new ListStateDescriptor<>("waiting", Transaction.class));
        engine = new EsperEngine("esper-" + UUID.randomUUID());
    }

    // keep the transaction, and release it when Flink's clock reaches its date
    @Override
    public void processElement(Transaction t, ReadOnlyContext ctx, Collector<Alert> out) throws Exception {
        waiting.add(t);
        ctx.timerService().registerEventTimeTimer(t.ts);
    }

    // a rule arrives or changes: deploy it again
    @Override
    public void processBroadcastElement(EplRule rule, Context ctx, Collector<Alert> out) throws Exception {
        ctx.getBroadcastState(RULES).put(rule.ruleId, rule);
        try {
            engine.remove(rule.ruleId);
        } catch (Exception ignore) {
            // not deployed yet, nothing to remove
        }
        if (!rule.active) {
            System.out.println("[REGLE] retirée : " + rule);
            return;
        }
        try {
            engine.deploy(rule.ruleId, rule.ruleName, rule.epl);
            System.out.println("[REGLE] déployée : " + rule);
        } catch (Exception e) {
            // a wrong EPL must not crash the job
            System.out.println("[REGLE] EPL invalide pour " + rule + " : " + e.getMessage());
        }
    }

    // the clock passed ts: hand to Esper, in order, everything that is ready
    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        // no rule yet: wait
        if (!ctx.getBroadcastState(RULES).immutableEntries().iterator().hasNext()) {
            ctx.timerService().registerEventTimeTimer(ts);
            return;
        }

        List<Transaction> ready = new ArrayList<>();
        List<Transaction> later = new ArrayList<>();
        for (Transaction t : waiting.get()) {
            if (t.ts <= ts) {
                ready.add(t);
            } else {
                later.add(t);
            }
        }
        ready.sort(Comparator.comparingLong((Transaction t) -> t.ts));
        for (Transaction t : ready) {
            for (Alert alert : engine.process(t)) {
                out.collect(alert);
            }
        }
        waiting.update(later);
    }

    @Override
    public void close() {
        if (engine != null) engine.close();
    }
}
