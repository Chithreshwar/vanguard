package com.vanguard.kafka;

import com.vanguard.avro.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes transactions to the raw topic.
 *
 * <p><b>Keyed by {@code userId}, not {@code txnId}.</b> The partition is chosen by key hash,
 * so keying by user puts every one of a user's transactions on the same partition in the
 * order they were sent. That gives the Streams aggregation ordered input per user and lets
 * it group without a repartition step. Keying by {@code txnId} would spread one user's
 * events across all partitions and force a shuffle.
 *
 * <p>The returned future resolves only once the broker has acknowledged the write
 * ({@code acks=all}), so the caller can report real success instead of guessing.
 */
@Service
public class TransactionProducer {

    private static final Logger log = LoggerFactory.getLogger(TransactionProducer.class);

    private final KafkaTemplate<String, Transaction> kafkaTemplate;
    private final String topic;

    public TransactionProducer(KafkaTemplate<String, Transaction> kafkaTemplate,
                               @Value("${vanguard.topics.raw}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public CompletableFuture<SendResult<String, Transaction>> send(Transaction txn) {
        log.debug("publishing txnId={} userId={} amount={}",
                txn.getTxnId(), txn.getUserId(), txn.getAmount());
        return kafkaTemplate.send(topic, txn.getUserId(), txn);
    }
}
