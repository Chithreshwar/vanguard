package com.vanguard.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.time.Duration;

/**
 * Declares topics explicitly instead of relying on broker auto-creation.
 *
 * <p>Auto-created topics get the broker default of one partition, which caps the Streams
 * application at a single task forever — no amount of {@code num.stream.threads} helps,
 * because parallelism in Kafka Streams is bounded by partition count. Three partitions is
 * arbitrary but deliberate: enough to show real task parallelism on one laptop.
 *
 * <p>Spring's {@code KafkaAdmin} will increase the partition count of an existing topic to
 * match, but it will never decrease it and never changes other settings. Note that growing
 * partitions on a keyed topic re-maps keys to partitions, so previously-written records for
 * a user may sit on a different partition than new ones. That is harmless in dev and a
 * reprocessing job in production.
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public NewTopic rawTransactionsTopic(@Value("${vanguard.topics.raw}") String name) {
        return TopicBuilder.name(name)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", Long.toString(Duration.ofDays(7).toMillis()))
                .build();
    }

    /**
     * Not compacted. The key is {@code userId} but each user emits one record per window
     * size, so compaction would keep only the most recent window and silently drop the
     * other two. Compaction would require a composite {@code userId|window} key.
     */
    @Bean
    public NewTopic featuresTopic(@Value("${vanguard.topics.features}") String name) {
        return TopicBuilder.name(name)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", Long.toString(Duration.ofDays(7).toMillis()))
                .build();
    }

    @Bean
    public NewTopic deadLetterTopic(@Value("${vanguard.topics.dlq}") String name) {
        return TopicBuilder.name(name)
                .partitions(1)
                .replicas(1)
                .config("retention.ms", Long.toString(Duration.ofDays(30).toMillis()))
                .build();
    }
}
