package fraude;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

// Trois détecteurs sur le même flux : motifs CEP, seuils de montant, règles Esper.
// Les seuils et les règles Esper viennent de PostgreSQL (via Debezium) et se changent sans relancer.
public class FraudJob {

    static KafkaSource<String> lire(String topic, String groupe) {
        return KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics(topic)
                .setGroupId(groupe)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(3);   // une lecture par partition du topic

        // l'horloge de Flink = la date ts de la transaction
        WatermarkStrategy<String> horloge = WatermarkStrategy
                .<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((json, previous) -> {
                    try {
                        return Transaction.fromJson(json).ts;
                    } catch (Exception e) {
                        return 0L;
                    }
                })
                .withIdleness(Duration.ofMinutes(10));

        DataStream<Transaction> transactions = env
                .fromSource(lire("transactions", "fraude-flink"), horloge, "transactions")
                .map(Transaction::fromJson)
                .returns(Transaction.class);

        KeyedStream<Transaction, String> parCarte = transactions.keyBy(t -> t.cardId);

        // 1. motifs CEP
        DataStream<Alert> alertesCep = Detections.rafale(parCarte)
                .union(Detections.testPuisGrosAchat(parCarte))
                .union(Detections.voyageImpossible(parCarte));

        // 2. seuils de montant (table PostgreSQL `seuils`)
        BroadcastStream<Rule> seuils = env
                .fromSource(lire("bank.public.seuils", "fraude-flink-seuils"), WatermarkStrategy.noWatermarks(), "seuils")
                .setParallelism(1)
                .filter(s -> s != null && !s.isBlank())
                .map(Rule::fromJson)
                .returns(Rule.class)
                .broadcast(SeuilsFunction.REGLES);

        DataStream<Alert> alertesSeuil = transactions.connect(seuils).process(new SeuilsFunction());

        // 3. règles Esper (table PostgreSQL `regles_epl`)
        // la source se déclare inactive après 2 s pour ne pas bloquer l'horloge des timers
        BroadcastStream<RegleEpl> reglesEpl = env
                .fromSource(lire("bank.public.regles_epl", "fraude-flink-epl"),
                        WatermarkStrategy.<String>noWatermarks().withIdleness(Duration.ofSeconds(2)), "regles-epl")
                .setParallelism(1)
                .filter(s -> s != null && !s.isBlank() && s.contains("rule_id"))
                .map(RegleEpl::fromJson)
                .returns(RegleEpl.class)
                .broadcast(EsperRegles.REGLES);

        DataStream<Alert> alertesEsper = parCarte.connect(reglesEpl).process(new EsperRegles());

        alertesCep.union(alertesSeuil).union(alertesEsper).print();

        env.execute("fraude-stream");
    }
}
