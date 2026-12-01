package com.vanguard.config;

import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

/**
 * Enables the Kafka Streams runtime and gives it a survivable failure policy.
 *
 * <p>The topology itself lives in {@link com.vanguard.streams.TransactionTopology}.
 */
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaStreamsConfig.class);

    /**
     * {@code REPLACE_THREAD} restarts the dead thread and keeps the other partitions being
     * processed; the default ({@code SHUTDOWN_CLIENT}) takes the whole application down on
     * any uncaught error in any thread. Deserialization failures never reach here — they are
     * handled earlier by the DLQ handler — so what lands here is genuinely unexpected, and
     * the state listener makes rebalances and restores visible in the log.
     */
    @Bean
    public StreamsBuilderFactoryBeanConfigurer streamsResiliencyConfigurer() {
        return factoryBean -> {
            factoryBean.setStreamsUncaughtExceptionHandler(throwable -> {
                log.error("Uncaught exception on a Kafka Streams thread; replacing it", throwable);
                return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
            });
            factoryBean.setStateListener((newState, oldState) ->
                    log.info("Kafka Streams state {} -> {}", oldState, newState));
        };
    }
}
