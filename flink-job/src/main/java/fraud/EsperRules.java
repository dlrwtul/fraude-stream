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

// fait tourner Esper dans Flink, avec des règles qui viennent de PostgreSQL et changent pendant que le job tourne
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

    // on garde la transaction, et on la rend quand l'horloge de Flink atteint sa date
    @Override
    public void processElement(Transaction t, ReadOnlyContext ctx, Collector<Alert> out) throws Exception {
        waiting.add(t);
        ctx.timerService().registerEventTimeTimer(t.ts);
    }

    // une règle arrive ou change : on la redéploie
    @Override
    public void processBroadcastElement(EplRule rule, Context ctx, Collector<Alert> out) throws Exception {
        ctx.getBroadcastState(RULES).put(rule.ruleId, rule);
        try {
            engine.remove(rule.ruleId);
        } catch (Exception ignore) {
            // pas encore déployée, rien à retirer
        }
        if (!rule.active) {
            System.out.println("[REGLE] retirée : " + rule);
            return;
        }
        try {
            engine.deploy(rule.ruleId, rule.ruleName, rule.epl);
            System.out.println("[REGLE] déployée : " + rule);
        } catch (Exception e) {
            // une EPL fausse ne doit pas faire tomber le job
            System.out.println("[REGLE] EPL invalide pour " + rule + " : " + e.getMessage());
        }
    }

    // l'horloge a dépassé ts : on passe à Esper, dans l'ordre, tout ce qui est prêt
    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        // aucune règle pour l'instant : on attend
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
