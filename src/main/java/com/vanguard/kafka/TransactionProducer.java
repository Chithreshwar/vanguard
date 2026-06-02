package com.vanguard.kafka;

import com.vanguard.avro.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class TransactionProducer {

    private static final Logger log = LoggerFactory.getLogger(TransactionProducer.class);
    private static final String TOPIC = "transactions.raw";

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    public TransactionProducer(KafkaTemplate<String, Transaction> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(String key, Transaction txn) {
        kafkaTemplate.send(TOPIC, key, txn);
        log.info("Sent Transaction to {}: txnId={}, amount={}",
                TOPIC, txn.getTxnId(), txn.getAmount());
    }
}