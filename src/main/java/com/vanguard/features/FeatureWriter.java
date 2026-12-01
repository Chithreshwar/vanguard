package com.vanguard.features;

import com.vanguard.avro.UserFeatures;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Moves computed features from the stream into the online store.
 *
 * <p>This is the bridge between the two halves of the system. Kafka Streams decides
 * <em>what</em> a feature is; this decides <em>where it can be read fast</em>. Keeping them
 * separate means the serving layer can be swapped (Redis for a KV store, or a second region
 * added) without touching the topology.
 *
 * <p>Runs in its own consumer group, so its read position is tracked independently of the
 * topology's. If it falls behind or is restarted, it resumes from its own offset without
 * affecting feature computation.
 */
@Component
public class FeatureWriter {

    private static final Logger log = LoggerFactory.getLogger(FeatureWriter.class);

    private final FeatureStore store;

    public FeatureWriter(FeatureStore store) {
        this.store = store;
    }

    @KafkaListener(topics = "${vanguard.topics.features}", groupId = "vanguard-feature-writer")
    public void onFeatures(UserFeatures features) {
        store.write(features);
        log.debug("online store updated: userId={} window={} count={}",
                features.getUserId(), features.getWindow(), features.getTxnCount());
    }
}
