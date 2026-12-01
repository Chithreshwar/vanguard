package com.vanguard.kafka;

import com.vanguard.avro.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Debug tap on the raw topic — kept deliberately, off by default.
 *
 * <p>This reads the same topic as the Streams topology but under its own consumer group
 * ({@code vanguard-debug-tap}), so Kafka tracks its offsets separately and it receives its
 * own full copy of every record. It computes nothing; it exists to prove ingestion
 * independently of the topology when something looks wrong.
 *
 * <p>Enable with {@code vanguard.debug-tap.enabled=true}.
 */
@Service
@ConditionalOnProperty(name = "vanguard.debug-tap.enabled", havingValue = "true")
public class TransactionConsumer {

    private static final Logger log = LoggerFactory.getLogger(TransactionConsumer.class);

    @KafkaListener(topics = "${vanguard.topics.raw}", groupId = "vanguard-debug-tap")
    public void consume(Transaction txn) {
        log.info("[debug-tap] txnId={} userId={} amount={} currency={} eventTime={}",
                txn.getTxnId(), txn.getUserId(), txn.getAmount(), txn.getCurrency(), txn.getTimestamp());
    }
}
