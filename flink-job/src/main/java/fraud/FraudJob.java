package fraud;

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
// Les seuils et les règles Esper viennent de PostgreSQL (via Debezium) et changent sans redémarrer.
public class FraudJob {

    static KafkaSource<String> readTopic(String topic, String group) {
        return KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics(topic)
                .setGroupId(group)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(3);   // un lecteur par partition du topic

        // l'horloge de Flink = la date ts de la transaction
        WatermarkStrategy<String> clock = WatermarkStrategy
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
                .fromSource(readTopic("transactions", "fraud-flink"), clock, "transactions")
                .map(Transaction::fromJson)
                .returns(Transaction.class);

        KeyedStream<Transaction, String> byCard = transactions.keyBy(t -> t.cardId);

        // 1. motifs CEP
        DataStream<Alert> cepAlerts = Detections.burst(byCard)
                .union(Detections.testThenBigPurchase(byCard))
                .union(Detections.impossibleTravel(byCard));

        // 2. seuils de montant (table PostgreSQL `thresholds`)
        BroadcastStream<ThresholdRule> thresholds = env
                .fromSource(readTopic("bank.public.thresholds", "fraud-flink-thresholds"),
                        WatermarkStrategy.noWatermarks(), "thresholds")
                .setParallelism(1)
                .filter(s -> s != null && !s.isBlank())
                .map(ThresholdRule::fromJson)
                .returns(ThresholdRule.class)
                .broadcast(ThresholdFunction.RULES);

        DataStream<Alert> thresholdAlerts = transactions.connect(thresholds).process(new ThresholdFunction());

        // 3. règles Esper (table PostgreSQL `epl_rules`)
        // cette source se déclare inactive après 2 s, pour ne pas retenir l'horloge des timers
        BroadcastStream<EplRule> eplRules = env
                .fromSource(readTopic("bank.public.epl_rules", "fraud-flink-epl"),
                        WatermarkStrategy.<String>noWatermarks().withIdleness(Duration.ofSeconds(2)), "epl-rules")
                .setParallelism(1)
                .filter(s -> s != null && !s.isBlank() && s.contains("rule_id"))
                .map(EplRule::fromJson)
                .returns(EplRule.class)
                .broadcast(EsperRules.RULES);

        DataStream<Alert> esperAlerts = byCard.connect(eplRules).process(new EsperRules());

        cepAlerts.union(thresholdAlerts).union(esperAlerts).print();

        env.execute("fraud-stream");
    }
}
