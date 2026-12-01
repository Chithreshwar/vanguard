package com.vanguard.streams;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Routes records that fail to deserialize to a dead-letter topic and lets the stream continue.
 *
 * <p>Why this exists: the Kafka Streams default is {@code LogAndFailExceptionHandler}, so a
 * single malformed record kills the stream thread. On restart the same record is re-read and
 * kills it again — a permanent outage caused by one bad byte sequence. {@code LogAndContinue}
 * avoids that but silently discards the evidence. This keeps the raw bytes plus provenance
 * headers so a poison record can be inspected and replayed.
 *
 * <p>Instantiated reflectively by Kafka Streams from {@code default.deserialization.exception.handler},
 * so it needs a no-arg constructor and builds its own producer from the supplied configs.
 */
public class DlqDeserializationExceptionHandler implements DeserializationExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(DlqDeserializationExceptionHandler.class);
    private static final AtomicLong ROUTED = new AtomicLong();

    public static final String DLQ_TOPIC_CONFIG = "vanguard.dlq.topic";

    /** Exposed so the metrics layer can publish a counter without coupling to Kafka internals. */
    public static long routedCount() {
        return ROUTED.get();
    }

    private Producer<byte[], byte[]> producer;
    private String dlqTopic;

    @Override
    public void configure(Map<String, ?> configs) {
        // configs is Map<String, ?>, so getOrDefault cannot accept a String default:
        // its value type is an unknown capture. Read, then substitute.
        Object configuredTopic = configs.get(DLQ_TOPIC_CONFIG);
        this.dlqTopic = configuredTopic == null ? "transactions.dlq" : String.valueOf(configuredTopic);

        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, configs.get(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "vanguard-dlq-producer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        this.producer = new KafkaProducer<>(props);
        Runtime.getRuntime().addShutdownHook(new Thread(this::closeQuietly, "vanguard-dlq-closer"));
        log.info("DLQ deserialization handler active; poison records route to {}", dlqTopic);
    }

    @Override
    public DeserializationHandlerResponse handle(ProcessorContext context,
                                                 ConsumerRecord<byte[], byte[]> record,
                                                 Exception exception) {
        try {
            ProducerRecord<byte[], byte[]> dead =
                    new ProducerRecord<>(dlqTopic, record.key(), record.value());
            dead.headers()
                    .add("vanguard-origin-topic", bytes(record.topic()))
                    .add("vanguard-origin-partition", bytes(String.valueOf(record.partition())))
                    .add("vanguard-origin-offset", bytes(String.valueOf(record.offset())))
                    .add("vanguard-error", bytes(String.valueOf(exception.getMessage())));

            producer.send(dead);
            ROUTED.incrementAndGet();
            log.warn("Poison record from {}-{}@{} routed to {}: {}",
                    record.topic(), record.partition(), record.offset(), dlqTopic, exception.getMessage());
        } catch (Exception dlqFailure) {
            // Never let the DLQ path itself stop the stream.
            log.error("Could not route poison record to {}; dropping it", dlqTopic, dlqFailure);
        }
        return DeserializationHandlerResponse.CONTINUE;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private void closeQuietly() {
        try {
            if (producer != null) {
                producer.close();
            }
        } catch (Exception ignored) {
            // shutting down anyway
        }
    }
}
