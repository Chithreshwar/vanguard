package com.vanguard.streams;

import com.vanguard.avro.Transaction;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

@Configuration
public class TransactionTopology {

    private static final Logger log = LoggerFactory.getLogger(TransactionTopology.class);

    private SpecificAvroSerde<Transaction> transactionSerde() {
        var serde = new SpecificAvroSerde<Transaction>();
        serde.configure(Map.of("schema.registry.url", "http://localhost:8081"), false);
        return serde;
    }

    @Bean
    public KStream<String, Transaction> rawTransactionsStream(StreamsBuilder builder) {
        KStream<String, Transaction> stream = builder.stream(
                "transactions.raw",
                Consumed.with(Serdes.String(), transactionSerde()));
        stream.peek((key, value) -> log.info("STREAM saw txnId={} userId={} amount={}", value.getTxnId(), value.getUserId(), value.getAmount()));
        return stream;
    }
}
