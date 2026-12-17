package fraude;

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

// fait tourner Esper dans Flink, avec des règles qui viennent de PostgreSQL et changent à chaud
public class EsperRegles extends KeyedBroadcastProcessFunction<String, Transaction, RegleEpl, Alert> {

    public static final MapStateDescriptor<Integer, RegleEpl> REGLES =
            new MapStateDescriptor<>("regles-epl", Integer.class, RegleEpl.class);

    private transient ListState<Transaction> tampon;
    private transient EsperMoteur moteur;

    @Override
    public void open(OpenContext ctx) throws Exception {
        tampon = getRuntimeContext().getListState(new ListStateDescriptor<>("tampon", Transaction.class));
        moteur = new EsperMoteur("esper-" + UUID.randomUUID());
    }

    // on garde la transaction, Flink la rendra quand son horloge aura atteint sa date
    @Override
    public void processElement(Transaction t, ReadOnlyContext ctx, Collector<Alert> out) throws Exception {
        tampon.add(t);
        ctx.timerService().registerEventTimeTimer(t.ts);
    }

    // une règle arrive ou change : on la redéploie
    @Override
    public void processBroadcastElement(RegleEpl r, Context ctx, Collector<Alert> out) throws Exception {
        ctx.getBroadcastState(REGLES).put(r.ruleId, r);
        try {
            moteur.retirer(r.ruleId);
        } catch (Exception ignore) {
            // pas encore déployée, rien à retirer
        }
        if (!r.active) {
            System.out.println("[REGLE] retirée : " + r);
            return;
        }
        try {
            moteur.deployer(r.ruleId, r.ruleName, r.epl);
            System.out.println("[REGLE] déployée : " + r);
        } catch (Exception e) {
            // une EPL fausse ne doit pas faire tomber le job
            System.out.println("[REGLE] EPL invalide pour " + r + " : " + e.getMessage());
        }
    }

    // l'horloge a dépassé ts : on passe à Esper, dans l'ordre, tout ce qui est prêt
    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        // tant qu'aucune règle n'est arrivée, on attend
        if (!ctx.getBroadcastState(REGLES).immutableEntries().iterator().hasNext()) {
            ctx.timerService().registerEventTimeTimer(ts);
            return;
        }

        List<Transaction> pretes = new ArrayList<>();
        List<Transaction> restantes = new ArrayList<>();
        for (Transaction t : tampon.get()) {
            if (t.ts <= ts) {
                pretes.add(t);
            } else {
                restantes.add(t);
            }
        }
        pretes.sort(Comparator.comparingLong((Transaction t) -> t.ts));
        for (Transaction t : pretes) {
            for (Alert a : moteur.traiter(t)) {
                out.collect(a);
            }
        }
        tampon.update(restantes);
    }

    @Override
    public void close() {
        if (moteur != null) moteur.fermer();
    }
}
