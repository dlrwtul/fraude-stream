package fraude;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.util.Collector;

// les trois motifs de fraude, écrits avec Flink CEP
public class Detections {

    // 5 paiements en moins de 60 secondes
    public static DataStream<Alert> rafale(KeyedStream<Transaction, String> parCarte) {
        Pattern<Transaction, ?> motif = Pattern
                .<Transaction>begin("tx", AfterMatchSkipStrategy.skipPastLastEvent())
                .where(SimpleCondition.<Transaction>of(t -> true))
                .times(5)
                .within(Duration.ofSeconds(60));

        return CEP.pattern(parCarte, motif).process(new PatternProcessFunction<Transaction, Alert>() {
            @Override
            public void processMatch(Map<String, List<Transaction>> match, Context ctx, Collector<Alert> out) {
                List<Transaction> liste = match.get("tx");
                Transaction derniere = liste.get(liste.size() - 1);
                out.collect(new Alert(derniere.cardId, "rafale", liste.size() + " paiements en moins de 60 s", derniere.ts));
            }
        });
    }

    // un micro-paiement, puis un très gros montant dans les 2 minutes
    public static DataStream<Alert> testPuisGrosAchat(KeyedStream<Transaction, String> parCarte) {
        Pattern<Transaction, ?> motif = Pattern
                .<Transaction>begin("petit", AfterMatchSkipStrategy.skipPastLastEvent())
                .where(SimpleCondition.<Transaction>of(t -> t.amount < 500))
                .followedBy("gros")
                .where(SimpleCondition.<Transaction>of(t -> t.amount > 300000))
                .within(Duration.ofMinutes(2));

        return CEP.pattern(parCarte, motif).process(new PatternProcessFunction<Transaction, Alert>() {
            @Override
            public void processMatch(Map<String, List<Transaction>> match, Context ctx, Collector<Alert> out) {
                Transaction gros = match.get("gros").get(0);
                out.collect(new Alert(gros.cardId, "test_gros_achat", "montant=" + gros.amount + " après un micro-paiement", gros.ts));
            }
        });
    }

    // deux villes différentes en moins de 5 minutes
    public static DataStream<Alert> voyageImpossible(KeyedStream<Transaction, String> parCarte) {
        Pattern<Transaction, ?> motif = Pattern
                .<Transaction>begin("a", AfterMatchSkipStrategy.skipPastLastEvent())
                .where(SimpleCondition.<Transaction>of(t -> true))
                .followedBy("b")
                .where(new IterativeCondition<Transaction>() {
                    @Override
                    public boolean filter(Transaction b, Context<Transaction> ctx) throws Exception {
                        for (Transaction a : ctx.getEventsForPattern("a")) {
                            if (!a.city.equals(b.city)) return true;
                        }
                        return false;
                    }
                })
                .within(Duration.ofMinutes(5));

        return CEP.pattern(parCarte, motif).process(new PatternProcessFunction<Transaction, Alert>() {
            @Override
            public void processMatch(Map<String, List<Transaction>> match, Context ctx, Collector<Alert> out) {
                Transaction a = match.get("a").get(0);
                Transaction b = match.get("b").get(0);
                out.collect(new Alert(b.cardId, "voyage_impossible", a.city + " puis " + b.city, b.ts));
            }
        });
    }
}
