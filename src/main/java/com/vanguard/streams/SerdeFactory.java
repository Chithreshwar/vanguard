package com.vanguard.streams;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.avro.specific.SpecificRecord;

import java.util.HashMap;
import java.util.Map;

/**
 * Builds Schema-Registry-aware Avro serdes for the topology.
 *
 * <p>Kafka Streams does not inherit Spring's Kafka configuration, so every serde used
 * inside a topology has to be constructed and configured explicitly. The registry URL is
 * injected rather than hardcoded so the same jar runs against any environment.
 */
public final class SerdeFactory {

    private SerdeFactory() {
    }

    /**
     * A value serde for a generated Avro class. Each call returns a fresh instance:
     * a serde holds a schema cache keyed by writer schema, so sharing one instance
     * across record types works but makes failures much harder to read.
     */
    public static <T extends SpecificRecord> SpecificAvroSerde<T> specific(String schemaRegistryUrl) {
        Map<String, Object> config = new HashMap<>();
        config.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        config.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
        serde.configure(config, false);
        return serde;
    }
}
