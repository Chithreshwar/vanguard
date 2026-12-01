package com.vanguard.streams;

import com.vanguard.avro.FeatureAccumulator;
import com.vanguard.avro.Transaction;
import com.vanguard.avro.UserFeatures;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * The feature engine: reads raw transactions and emits per-user windowed aggregates.
 *
 * <pre>
 *   transactions.raw                     (keyed by userId at the producer)
 *        |
 *        +-- groupByKey -> windowedBy(1m) -> aggregate -> map -> transactions.features
 *        +-- groupByKey -> windowedBy(5m) -> aggregate -> map -> transactions.features
 *        +-- groupByKey -> windowedBy(1h) -> aggregate -> map -> transactions.features
 * </pre>
 *
 * <p><b>Why {@code groupByKey} and not {@code groupBy}:</b> the producer already keys every
 * record by {@code userId}, so all of a user's transactions land on one partition in order
 * and the aggregation is already co-partitioned. {@code groupBy} would re-key and force
 * Kafka Streams to insert a repartition topic — an extra network round trip per record for
 * no benefit. The cost of this choice is that a hot user is a hot partition; at real scale
 * you would salt the key and do a second aggregation pass.
 *
 * <p><b>Why tumbling and not hopping or sliding windows:</b> tumbling windows are cheap —
 * one open window per user per size. The tradeoff is the boundary reset: one second into a
 * new 5-minute window a user's count reads 1 even if they transacted 50 times in the previous
 * four minutes. Hopping windows (5m advancing by 1m) smooth that out but keep five windows
 * open per user per size, multiplying state and emitting five updates per record. The
 * {@code windowStart}/{@code windowEnd} fields are published so a consumer can see exactly
 * how far into a window a value sits, and the freshness gauge makes the reset observable
 * rather than hidden.
 */
@Configuration
public class TransactionTopology {

    private static final Logger log = LoggerFactory.getLogger(TransactionTopology.class);

    private static final List<WindowSpec> WINDOWS = List.of(
            new WindowSpec("1m", Duration.ofMinutes(1)),
            new WindowSpec("5m", Duration.ofMinutes(5)),
            new WindowSpec("1h", Duration.ofHours(1)));

    private final String schemaRegistryUrl;
    private final String rawTopic;
    private final String featuresTopic;
    private final Duration grace;

    public TransactionTopology(
            @Value("${vanguard.schema-registry-url}") String schemaRegistryUrl,
            @Value("${vanguard.topics.raw}") String rawTopic,
            @Value("${vanguard.topics.features}") String featuresTopic,
            @Value("${vanguard.features.grace-seconds:30}") long graceSeconds) {
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.rawTopic = rawTopic;
        this.featuresTopic = featuresTopic;
        this.grace = Duration.ofSeconds(graceSeconds);
    }

    @Bean
    public KStream<String, Transaction> transactionFeaturePipeline(StreamsBuilder builder) {
        return build(builder);
    }

    /** Package-private so {@code TopologyTestDriver} tests can build the identical graph. */
    KStream<String, Transaction> build(StreamsBuilder builder) {
        Serde<Transaction> txnSerde = SerdeFactory.specific(schemaRegistryUrl);
        Serde<FeatureAccumulator> accumulatorSerde = SerdeFactory.specific(schemaRegistryUrl);
        Serde<UserFeatures> featuresSerde = SerdeFactory.specific(schemaRegistryUrl);

        KStream<String, Transaction> transactions = builder.stream(
                rawTopic,
                Consumed.with(Serdes.String(), txnSerde)
                        .withTimestampExtractor(new TransactionTimestampExtractor())
                        .withName("transactions-source"));

        for (WindowSpec spec : WINDOWS) {
            aggregate(transactions, spec, txnSerde, accumulatorSerde, featuresSerde);
        }
        return transactions;
    }

    private void aggregate(KStream<String, Transaction> transactions,
                           WindowSpec spec,
                           Serde<Transaction> txnSerde,
                           Serde<FeatureAccumulator> accumulatorSerde,
                           Serde<UserFeatures> featuresSerde) {

        transactions
                .groupByKey(Grouped.with("group-" + spec.label(), Serdes.String(), txnSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(spec.size(), grace))
                .aggregate(
                        FeatureAccumulatorOps::empty,
                        (userId, txn, accumulator) -> FeatureAccumulatorOps.add(accumulator, txn),
                        Materialized.<String, FeatureAccumulator, WindowStore<Bytes, byte[]>>as(
                                        "vanguard-features-" + spec.label())
                                .withKeySerde(Serdes.String())
                                .withValueSerde(accumulatorSerde))
                .toStream()
                .map((windowedKey, accumulator) -> KeyValue.pair(
                        windowedKey.key(),
                        toUserFeatures(windowedKey, accumulator, spec.label())))
                .peek((userId, features) -> log.debug(
                        "feature userId={} window={} count={} sum={} avg={}",
                        userId, features.getWindow(), features.getTxnCount(),
                        features.getAmountSum(), features.getAmountAvg()))
                .to(featuresTopic, Produced.with(Serdes.String(), featuresSerde)
                        .withName("features-sink-" + spec.label()));
    }

    private UserFeatures toUserFeatures(Windowed<String> windowedKey,
                                        FeatureAccumulator accumulator,
                                        String windowLabel) {
        long count = accumulator.getCount();
        double sum = accumulator.getSum();

        return UserFeatures.newBuilder()
                .setUserId(windowedKey.key())
                .setWindow(windowLabel)
                .setWindowStart(windowedKey.window().startTime())
                .setWindowEnd(windowedKey.window().endTime())
                .setTxnCount(count)
                .setAmountSum(round2(sum))
                .setAmountAvg(count == 0L ? 0.0d : round2(sum / count))
                .setAmountMax(accumulator.getMax() == null ? 0.0d : round2(accumulator.getMax()))
                .setAmountMin(accumulator.getMin() == null ? 0.0d : round2(accumulator.getMin()))
                .setDistinctCurrencies(accumulator.getCurrencies().size())
                .setLastTxnAt(accumulator.getLastTxnAt())
                .setComputedAt(Instant.now())
                .build();
    }

    private static double round2(double value) {
        return Math.round(value * 100.0d) / 100.0d;
    }

    private record WindowSpec(String label, Duration size) {
    }
}
