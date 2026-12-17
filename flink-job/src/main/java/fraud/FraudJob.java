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

// Three detectors on the same stream: CEP patterns, amount thresholds, Esper rules.
// Thresholds and Esper rules come from PostgreSQL (through Debezium) and change without a restart.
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
        env.setParallelism(3);   // one reader per topic partition

        // Flink's clock = the ts date of the transaction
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

        // 1. CEP patterns
        DataStream<Alert> cepAlerts = Detections.burst(byCard)
                .union(Detections.testThenBigPurchase(byCard))
                .union(Detections.impossibleTravel(byCard));

        // 2. amount thresholds (PostgreSQL table `thresholds`)
        BroadcastStream<ThresholdRule> thresholds = env
                .fromSource(readTopic("bank.public.thresholds", "fraud-flink-thresholds"),
                        WatermarkStrategy.noWatermarks(), "thresholds")
                .setParallelism(1)
                .filter(s -> s != null && !s.isBlank())
                .map(ThresholdRule::fromJson)
                .returns(ThresholdRule.class)
                .broadcast(ThresholdFunction.RULES);

        DataStream<Alert> thresholdAlerts = transactions.connect(thresholds).process(new ThresholdFunction());

        // 3. Esper rules (PostgreSQL table `epl_rules`)
        // this source declares itself idle after 2 s, so it does not hold back the timers' clock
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
