package com.vanguard.kafka;

import com.vanguard.avro.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class TransactionConsumer {

    private static final Logger log = LoggerFactory.getLogger(TransactionConsumer.class);

    @KafkaListener(topics = "transactions.raw", groupId = "vanguard-local")
    public void consume(Transaction txn) {
        log.info(">>> CONSUMED Transaction: txnId={}, userId={}, amount={}, currency={}, timestamp={}",
                txn.getTxnId(),
                txn.getUserId(),
                txn.getAmount(),
                txn.getCurrency(),
                txn.getTimestamp());
    }
}